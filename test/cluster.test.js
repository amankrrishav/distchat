'use strict';

const test = require('node:test');
const assert = require('node:assert');
const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');
const { createBroker } = require('../broker');
const { createChatServer } = require('../server');
const { createGateway } = require('../gateway');
const {
  quiet, sleep, waitUntil, startCluster, openSocket, authenticate, } = require('./helpers');
function getJson(url) {
  return new Promise((resolve, reject) => {
    http
      .get(url, res => {
        let body = '';
        res.setEncoding('utf8');
        res.on('data', chunk => {
          body += chunk;
        });
        res.on('end', () => {
          try {
            resolve({ status: res.statusCode, body: JSON.parse(body) });
          } catch {
            resolve({ status: res.statusCode, body });
          }
        });
      })
      .on('error', reject);
  });
}
function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
  });
}

test('gateway fails over to a healthy backend for WebSockets and HTTP', async () => {
  const broker = createBroker({ port: 0, logger: quiet });
  const brokerPort = await broker.ready;
  const server = createChatServer({ port: 0, brokerPort, serverId: 'chat-live', logger: quiet });
  const serverPort = await server.ready;
  const deadPort = await getFreePort();
  const gateway = createGateway({
    port: 0, backends: [
      { id: 'chat-dead', host: '127.0.0.1', port: deadPort }, { id: 'chat-live', host: '127.0.0.1', port: serverPort }, ], logger: quiet,
    healthIntervalMs: 60_000, });
  const gatewayPort = await gateway.ready;
  try {
    // Let the initial health probes settle, then pretend the dead node looked
    // healthy so round-robin picks it first and the gateway has to retry.
    await sleep(150);
    const deadNode = () => gateway.nodes.find(node => node.id === 'chat-dead');
    deadNode().healthy = true;
    // First upgrade rotates to chat-dead first, so it must retry chat-live.
    const client = await openSocket(gatewayPort);
    await authenticate(client, 'Asha');
    const welcome = client.welcome;
    assert.strictEqual(welcome.server, 'chat-live');
    client.ws.close();
    // Second HTTP request also starts at chat-dead and must fail over.
    deadNode().healthy = true;
    const first = await getJson(`http://127.0.0.1:${gatewayPort}/`);
    const second = await getJson(`http://127.0.0.1:${gatewayPort}/`);
    assert.strictEqual(first.status, 200);
    assert.strictEqual(second.status, 200);
    assert.match(second.body, /DistChat/);
    const stats = await getJson(`http://127.0.0.1:${gatewayPort}/stats`);
    assert.strictEqual(stats.status, 200);
    assert.strictEqual(stats.body.nodes.find(n => n.id === 'chat-dead').reachable, false);
    assert.strictEqual(stats.body.nodes.find(n => n.id === 'chat-live').reachable, true);
  } finally {
    await gateway.close();
    await server.close();
    await broker.close();
  }
});

test('clients on different servers share presence, history and cluster stats', async () => {
  const cluster = await startCluster();
  try {
    const [asha, ben] = await Promise.all([
      openSocket(cluster.gatewayPort), openSocket(cluster.gatewayPort), ]);
    await Promise.all([authenticate(asha, 'Asha'), authenticate(ben, 'Ben')]);
    const welcomeA = asha.welcome;
    const welcomeB = ben.welcome;
    assert.notStrictEqual(welcomeA.server, welcomeB.server);
    assert.strictEqual(welcomeA.channel, null);
    // One user starts a group; both enter it from their own replica.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'shared-room-1', channel: 'Lounge' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'channel' && m.channel === 'lounge'));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'lounge'));
    asha.ws.send(JSON.stringify({ type: 'enter', id: 'enter-lounge-asha', channel: 'lounge' }));
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-lounge-ben', channel: 'lounge', passkey: adminFrame.passkey }));
    for (const client of [asha, ben]) {
      await waitUntil(() => client.messages.some(m => m.type === 'channel-state' && m.channel === 'lounge'));
    }
    await waitUntil(() => {
      const frame = asha.messages.find(m => m.type === 'presence' && m.users.includes('Ben'));
      return frame && asha.messages.some(m => m.type === 'presence' && m.users.includes('Asha'));
    });
    asha.ws.send(JSON.stringify({ type: 'chat', id: 'shared-chat-1', text: 'hello cluster' }));
    const delivered = await waitUntil(() => ben.messages.find(m => m.type === 'chat' && m.id === 'shared-chat-1' && m.seq === 2), );
    assert.strictEqual(delivered.text, 'hello cluster');
    const stats = await waitUntil(async () => {
      const res = await getJson(`http://127.0.0.1:${cluster.gatewayPort}/stats`);
      return res.status === 200 && res.body.broker && res.body.broker.seq === 2 ? res : null;
    });
    assert.strictEqual(stats.body.nodes.length, 2);
    assert.ok(stats.body.nodes.every(node => node.reachable && node.clients === 1));
    assert.strictEqual(stats.body.broker.seq, 2);
    assert.strictEqual(stats.body.broker.historySize, 1);
    assert.strictEqual(stats.body.broker.totalMessages, 1);
    asha.ws.close();
    ben.ws.close();
  } finally {
    await cluster.close();
  }
});

test('chat server ignores duplicate history frames from the broker', async () => {
  const fakeBroker = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await new Promise(resolve => fakeBroker.once('listening', resolve));
  const fakeBrokerPort = fakeBroker.address().port;
  let serverSocket = null;
  fakeBroker.on('connection', ws => {
    serverSocket = ws;
    ws.send(JSON.stringify({ type: 'hello', epoch: 'test-epoch', seq: 0, history: [], channels: [] }));
  });
  const server = createChatServer({ port: 0, brokerPort: fakeBrokerPort, serverId: 'chat-dup', logger: quiet });
  const serverPort = await server.ready;
  try {
    await waitUntil(() => serverSocket !== null);
    const frame = {
      type: 'chat', id: 'duplicate-id-123', seq: 1, channel: 'dup-room', name: 'Asha', text: 'only once', server: 'chat-dup', lamport: 2,
      time: Date.now(), };
    serverSocket.send(JSON.stringify(frame));
    serverSocket.send(JSON.stringify({ ...frame, replay: true }));
    await sleep(200);
    const stats = await getJson(`http://127.0.0.1:${serverPort}/stats`);
    assert.strictEqual(stats.body.historySize, 1);
    assert.strictEqual(stats.body.messagesHandled, 1);
    assert.strictEqual(stats.body.brokerConnected, true);
  } finally {
    await server.close();
    await new Promise(resolve => fakeBroker.close(resolve));
  }
});

test('chat server rate limits a flooding client', async () => {
  const broker = createBroker({ port: 0, logger: quiet });
  const brokerPort = await broker.ready;
  const server = createChatServer({ port: 0, brokerPort, serverId: 'chat-rate', logger: quiet });
  const serverPort = await server.ready;
  try {
    const client = await openSocket(serverPort);
    await authenticate(client, 'Spammer');
    const { ws, messages } = client;
    ws.send(JSON.stringify({ type: 'channel', id: 'rate-room-1', channel: 'Rate Room' }));
    await waitUntil(() => messages.some(m => m.type === 'channel' && m.channel === 'rate-room'));
    ws.send(JSON.stringify({ type: 'enter', channel: 'rate-room' }));
    await waitUntil(() => messages.some(m => m.type === 'channel-state' && m.channel === 'rate-room'));
    for (let i = 0; i < 12; i += 1) {
      ws.send(JSON.stringify({ type: 'chat', id: `flood-msg-${String(i).padStart(2, '0')}`, text: 'spam' }));
    }
    const error = await waitUntil(() => messages.find(m => m.type === 'error' && m.code === 'RATE_LIMIT'));
    assert.strictEqual(error.code, 'RATE_LIMIT');
    const pending = messages.filter(m => m.type === 'chat' && m.pending);
    assert.ok(pending.length > 0 && pending.length <= 6);
    ws.close();
  } finally {
    await server.close();
    await broker.close();
  }
});