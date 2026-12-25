'use strict';
// Public entry point. It listens on the single port supplied by the hosting
// platform, proxies HTTP to three internal chat servers, and tunnels each
// WebSocket to a healthy chat server (retrying another one if a connect fails).
const http = require('http');
const net = require('net');
const { URL } = require('url');
const UPGRADE_PATH = '/ws';
function createGateway({
  host = '0.0.0.0',
  port = 8080,
  backends = [],
  publicOrigin = '',
  healthIntervalMs = 1000,
  probeTimeoutMs = 800,
  upstreamTimeoutMs = 10_000,
  connectTimeoutMs = 1500,
  logger = console,
} = {}) {
  if (!Array.isArray(backends) || backends.length === 0) {
    throw new Error('Gateway needs at least one backend');
  }
  const nodes = backends.map((backend, index) => ({
    id: backend.id || String(index + 1),
    host: backend.host || '127.0.0.1',
    port: Number(backend.port),
    healthy: false,
  }));
  const allowedOrigins = String(publicOrigin || '')
    .split(',')
    .map(value => value.trim().replace(/\/+$/, ''))
    .filter(Boolean);
  let roundRobin = 0;
  let closing = false;
  let probeTimer = null;
  const tunnels = new Set();
  function setHealth(node, healthy, reason = '') {
    if (node.healthy === healthy) return;
    node.healthy = healthy;
    const detail = reason ? ` (${reason})` : '';
    if (healthy) logger.log(`[gateway] chat server ${node.id} is available${detail}`);
    else logger.warn(`[gateway] chat server ${node.id} is unavailable${detail}`);
  }
  function orderedNodes() {
    const start = roundRobin % nodes.length;
    roundRobin += 1;
    const rotated = [...nodes.slice(start), ...nodes.slice(0, start)];
    // Prefer known-healthy servers, but still try marked-down servers as a
    // fallback in case a health probe has not rediscovered them yet.
    return [...rotated.filter(node => node.healthy), ...rotated.filter(node => !node.healthy)];
  }
  function sendJson(res, status, payload) {
    if (res.headersSent || res.writableEnded) return;
    const body = JSON.stringify(payload);
    res.writeHead(status, {
      'Content-Type': 'application/json; charset=utf-8',
      'Content-Length': Buffer.byteLength(body),
      'Cache-Control': 'no-store',
    });
    res.end(body);
  }
  function handleHealth(res) {
    const healthy = nodes.some(node => node.healthy);
    sendJson(res, healthy ? 200 : 503, {
      ok: healthy,
      service: 'distchat',
      backends: nodes.map(node => ({ id: node.id, healthy: node.healthy })),
    });
  }
  function fetchNodeStats(node) {
    return new Promise(resolve => {
      const req = http.request({
        host: node.host,
        port: node.port,
        path: '/stats',
        method: 'GET',
        timeout: probeTimeoutMs,
        agent: false,
        headers: { host: `${node.host}:${node.port}` },
      });
      let body = '';
      let settled = false;
      const finish = value => {
        if (settled) return;
        settled = true;
        resolve(value);
      };
      req.on('response', res => {
        res.setEncoding('utf8');
        res.on('data', chunk => {
          body += chunk;
          if (body.length > 64 * 1024) req.destroy(new Error('Stats response too large'));
        });
        res.on('end', () => {
          if (res.statusCode !== 200) {
            finish({ id: node.id, healthy: node.healthy, reachable: false, error: `HTTP ${res.statusCode}` });
            return;
          }
          try {
            const stats = JSON.parse(body);
            finish({
              id: node.id,
              healthy: node.healthy,
              reachable: true,
              clients: Number(stats.clients) || 0,
              users: Array.isArray(stats.users) ? stats.users : [],
              messagesHandled: Number(stats.messagesHandled) || 0,
              historySize: Number(stats.historySize) || 0,
              brokerConnected: Boolean(stats.brokerConnected),
              broker: stats.broker && typeof stats.broker === 'object' ? stats.broker : null,
            });
          } catch {
            finish({ id: node.id, healthy: node.healthy, reachable: false, error: 'Invalid stats JSON' });
          }
        });
      });
      req.on('timeout', () => req.destroy(new Error('Stats request timed out')));
      req.on('error', err => finish({
        id: node.id,
        healthy: node.healthy,
        reachable: false,
        error: err.code || err.message,
      }));
      req.end();
    });
  }
  async function collectStats() {
    const nodeStats = await Promise.all(nodes.map(fetchNodeStats));
    const broker = nodeStats.map(item => item.broker).find(Boolean) || null;
    return {
      ok: true,
      service: 'distchat',
      gateway: {
        roundRobin,
        nodes: nodes.map(node => ({ id: node.id, healthy: node.healthy })),
      },
      broker,
      nodes: nodeStats.map(item => {
        const copy = { ...item };
        delete copy.broker;
        return copy;
      }),
    };
  }
  function proxyHttp(req, res, candidates, index) {
    if (index >= candidates.length) {
      sendJson(res, 502, { error: 'No chat server is currently reachable' });
      return;
    }
    const node = candidates[index];
    const headers = { ...req.headers };
    const remote = req.socket.remoteAddress || '';
    headers['x-forwarded-for'] = headers['x-forwarded-for'] ? `${headers['x-forwarded-for']}, ${remote}` : remote;
    headers['x-forwarded-proto'] = headers['x-forwarded-proto'] || 'http';
    headers['x-forwarded-host'] = headers['x-forwarded-host'] || req.headers.host || '';
    let responded = false;
    const upstream = http.request({
      host: node.host,
      port: node.port,
      method: req.method,
      path: req.url,
      headers,
      agent: false,
    });
    upstream.setTimeout(upstreamTimeoutMs, () => {
      upstream.destroy(Object.assign(new Error('Upstream timed out'), { code: 'ETIMEDOUT' }));
    });
    upstream.on('response', upstreamRes => {
      responded = true;
      setHealth(node, true, 'http response');
      const responseHeaders = { ...upstreamRes.headers };
      delete responseHeaders.connection;
      delete responseHeaders['keep-alive'];
      if (!res.headersSent) res.writeHead(upstreamRes.statusCode || 502, responseHeaders);
      upstreamRes.pipe(res);
      upstreamRes.on('error', () => res.destroy());
    });
    upstream.on('error', err => {
      const reason = err.code || err.message;
      setHealth(node, false, reason);
      if (responded) {
        res.destroy();
        return;
      }
      if (res.writableEnded) return;
      const idempotent = req.method === 'GET' || req.method === 'HEAD';
      if (idempotent && index + 1 < candidates.length) {
        proxyHttp(req, res, candidates, index + 1);
      } else {
        sendJson(res, 502, { error: 'Chat server is temporarily unavailable' });
      }
    });
    req.on('aborted', () => upstream.destroy());
    req.on('error', () => upstream.destroy());
    req.pipe(upstream);
  }
  function originAllowed(req) {
    const origin = req.headers.origin;
    if (!origin) return true; // Non-browser clients (tests, health tools) send no Origin.
    let parsed;
    try {
      parsed = new URL(origin);
    } catch {
      return false;
    }
    if (allowedOrigins.length > 0) return allowedOrigins.includes(origin.replace(/\/+$/, ''));
    const forwardedHost = String(req.headers['x-forwarded-host'] || '').split(',')[0].trim();
    const hostHeader = forwardedHost || req.headers.host || '';
    return parsed.host.toLowerCase() === hostHeader.toLowerCase();
  }
  function rejectUpgrade(socket, status, message) {
    if (socket.destroyed) return;
    const body = JSON.stringify({ error: message });
    socket.end(
      `HTTP/1.1 ${status} ${http.STATUS_CODES[status] || 'Error'}\r\n` +
        'Connection: close\r\n' +
        'Content-Type: application/json; charset=utf-8\r\n' +
        `Content-Length: ${Buffer.byteLength(body)}\r\n` +
        'Cache-Control: no-store\r\n\r\n' +
        body,
    );
  }
  function rawUpgradeRequest(req) {
    const lines = [`${req.method} ${req.url} HTTP/1.1`];
    for (let i = 0; i < req.rawHeaders.length; i += 2) {
      lines.push(`${req.rawHeaders[i]}: ${req.rawHeaders[i + 1]}`);
    }
    return `${lines.join('\r\n')}\r\n\r\n`;
  }
  function handleUpgrade(req, socket, head) {
    socket.on('error', () => {});
    tunnels.add(socket);
    socket.once('close', () => tunnels.delete(socket));
    let pathname;
    try {
      pathname = new URL(req.url, 'http://gateway.local').pathname;
    } catch {
      rejectUpgrade(socket, 400, 'Bad request');
      return;
    }
    if (pathname !== UPGRADE_PATH) {
      rejectUpgrade(socket, 404, 'WebSocket endpoint not found');
      return;
    }
    if (!originAllowed(req)) {
      rejectUpgrade(socket, 403, 'Origin not allowed');
      return;
    }
    if (closing) {
      rejectUpgrade(socket, 503, 'Gateway is shutting down');
      return;
    }
    const candidates = orderedNodes();
    let current = null;
    socket.once('close', () => {
      if (current) current.destroy();
    });
    function connectCandidate(index) {
      if (socket.destroyed) return;
      if (index >= candidates.length) {
        rejectUpgrade(socket, 503, 'No chat server is currently available');
        return;
      }
      const node = candidates[index];
      const upstream = net.connect({ host: node.host, port: node.port });
      current = upstream;
      let connected = false;
      upstream.setTimeout(connectTimeoutMs, () => {
        if (!connected) upstream.destroy(Object.assign(new Error('Connect timed out'), { code: 'ETIMEDOUT' }));
      });
      upstream.once('connect', () => {
        connected = true;
        upstream.setTimeout(0);
        setHealth(node, true, 'websocket connect');
        upstream.write(rawUpgradeRequest(req));
        if (head && head.length > 0) upstream.write(head);
        socket.pipe(upstream);
        upstream.pipe(socket);
      });
      upstream.on('error', err => {
        if (!connected) {
          setHealth(node, false, err.code || err.message);
          if (!socket.destroyed) connectCandidate(index + 1);
          return;
        }
        socket.destroy();
      });
      upstream.on('close', () => {
        if (connected) socket.destroy();
      });
    }
    connectCandidate(0);
  }
  const server = http.createServer({ reuseAddr: true }, (req, res) => {
    let pathname;
    try {
      pathname = new URL(req.url, 'http://gateway.local').pathname;
    } catch {
      sendJson(res, 400, { error: 'Bad request' });
      return;
    }
    if (pathname === '/healthz') {
      if (req.method !== 'GET' && req.method !== 'HEAD') {
        sendJson(res, 405, { error: 'Method not allowed' });
        return;
      }
      handleHealth(res);
      return;
    }
    if (pathname === '/stats') {
      if (req.method !== 'GET' && req.method !== 'HEAD') {
        sendJson(res, 405, { error: 'Method not allowed' });
        return;
      }
      collectStats()
        .then(payload => sendJson(res, 200, payload))
        .catch(() => sendJson(res, 500, { error: 'Could not collect cluster stats' }));
      return;
    }
    proxyHttp(req, res, orderedNodes(), 0);
  });
  server.on('upgrade', handleUpgrade);
  server.on('clientError', (err, socket) => {
    if (socket.writable) socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
  });
  server.on('error', err => logger.error(`[gateway] server error: ${err.message}`));
  let resolveReady;
  let rejectReady;
  const ready = new Promise((resolve, reject) => {
    resolveReady = resolve;
    rejectReady = reject;
  });
  server.once('listening', () => {
    const addr = server.address();
    const port = addr && typeof addr === 'object' ? addr.port : port;
    logger.log(`[gateway] listening on http://${host}:${port}`);
    probeAll();
    probeTimer = setInterval(probeAll, Math.max(100, healthIntervalMs));
    probeTimer.unref();
    resolveReady(port);
  });
  server.once('error', rejectReady);
  function probe(node) {
    if (closing) return;
    const req = http.request({
      host: node.host,
      port: node.port,
      path: '/health',
      method: 'GET',
      timeout: probeTimeoutMs,
      agent: false,
      headers: { host: `${node.host}:${node.port}` },
    });
    req.on('response', res => {
      res.resume();
      if (res.statusCode === 200) setHealth(node, true, 'health probe');
      else setHealth(node, false, `health probe HTTP ${res.statusCode}`);
    });
    req.on('timeout', () => req.destroy(new Error('Health probe timed out')));
    req.on('error', () => setHealth(node, false, 'health probe failed'));
    req.end();
  }
  function probeAll() {
    for (const node of nodes) probe(node);
  }
  async function close() {
    if (closing) return;
    closing = true;
    if (probeTimer) clearInterval(probeTimer);
    for (const socket of tunnels) socket.destroy();
    await new Promise(resolve => {
      server.close(() => resolve());
      if (typeof server.closeAllConnections === 'function') server.closeAllConnections();
    });
  }
  server.listen(port, host);
  return {
    server,
    nodes,
    ready,
    close,
    probeAll,
  };
}
module.exports = { createGateway, UPGRADE_PATH };
if (require.main === module) {
  const host = process.env.PORT ? '0.0.0.0' : (process.env.INTERNAL_HOST || '127.0.0.1');
  const port = Number(process.env.PORT || process.env.GATEWAY_PORT || 8080);
  const backendPorts = JSON.parse(process.env.BACKENDS || '[]');
  const backends = backendPorts.map(b => ({ id: b.id, host: b.host || '127.0.0.1', port: b.port }));
  const publicOrigin = process.env.PUBLIC_ORIGIN || '';
  createGateway({ host, port, backends, publicOrigin });
}
