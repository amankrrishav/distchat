'use strict';
// Internal chat server: serves the website and handles its own WebSocket clients.
// It registers with the broker and relays messages to/from it.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocket, WebSocketServer } = require('ws');
const { randomUUID } = require('crypto');
const { normalizeName, normalizeChannel, normalizeText, isValidMessageId, isValidReaction, applyEvent, isReservedChannel, normalizePasskey, userKey, normalizeVectorClock,
  mergeVectorClocks, tickVectorClock, } = require('./lib/protocol');
const HISTORY_PER_CHANNEL = 50, MAX_SAVED_HISTORY = 2000, MAX_FRAME_BYTES = 16 * 1024;
const MAX_BUFFERED_BYTES = 1024 * 1024; // drop clients that stop reading (~1 MB queued)
const RECONNECT_BASE_MS = 500, RECONNECT_MAX_MS = 5000, HEARTBEAT_MS = 30_000, RATE_LIMIT_CAPACITY = 6, RATE_LIMIT_REFILL_PER_SEC = 2;
function createChatServer({ host = '127.0.0.1', port = 3100, brokerHost = '127.0.0.1', brokerPort = 4100, serverId = '', logger = console, } = {}) {
  const id = serverId || `chat-${port}`, publicDir = path.join(__dirname, 'public'), readPublic = name => fs.readFileSync(path.join(publicDir, name), 'utf8');
  const page = readPublic('index.html');
  const staticFiles = new Map([ ['/', { body: page, type: 'text/html; charset=utf-8' }], ['/index.html', { body: page, type: 'text/html; charset=utf-8' }],
    ['/style.css', { body: readPublic('style.css'), type: 'text/css; charset=utf-8' }],
    ['/app.js', { body: readPublic('app.js'), type: 'application/javascript; charset=utf-8' }], ]);
  const web = http.createServer({ reuseAddr: true }, (req, res) => { let pathname;
    try { pathname = new URL(req.url, 'http://local').pathname;
    } catch { res.writeHead(400, { 'Content-Type': 'text/plain' });
      return res.end('Bad request');
    }
    if (pathname === '/health') {
      if (req.method !== 'GET' && req.method !== 'HEAD') {
        res.writeHead(405, { 'Content-Type': 'text/plain' });
        return res.end('Method not allowed');
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ ok: true, server: id, broker: brokerConnected }));
    }
    if (pathname === '/stats') {
      if (req.method !== 'GET' && req.method !== 'HEAD') {
        res.writeHead(405, { 'Content-Type': 'text/plain' });
        return res.end('Method not allowed');
      }
      const body = JSON.stringify({ ok: true, id, clients: wss.clients.size, users: [...wss.clients].map(c => c.name).filter(Boolean), messagesHandled,
        historySize: history.length, clock, brokerConnected, broker: brokerStats, });
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body), 'Cache-Control': 'no-store', });
      return res.end(req.method === 'HEAD' ? undefined : body);
    }
    const file = staticFiles.get(pathname);
    if (!file) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      return res.end('Not found');
    }
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      res.writeHead(405, { 'Content-Type': 'text/plain' });
      return res.end('Method not allowed');
    }
    res.writeHead(200, { 'Content-Type': file.type, 'Content-Length': Buffer.byteLength(file.body), 'Cache-Control': 'no-cache', });
    return res.end(req.method === 'HEAD' ? undefined : file.body); });
  const wss = new WebSocketServer({ server: web, maxPayload: MAX_FRAME_BYTES });
  let broker = null, brokerConnected = false, brokerReconnectDelay = RECONNECT_BASE_MS, brokerStats = null, clock = 0;
  let history = []; // flat materialized window across channels, each capped at HISTORY_PER_CHANNEL
  let channels = []; // user-created groups synced from the broker directory
  let online = [], onlineStatuses = {};
  let onlineChannels = {}; // channel name -> online names (from broker presence)
  let currentEpoch = null, messagesHandled = 0, closing = false, reconnectTimer = null;
  const pendingAck = new Map(); // event id -> { sentAt, retries, payload, client, noRetry }
  const pendingEnter = new Map(); // broker enter request id -> { client, channel, clientRequestId }
  const pendingAuth = new Map(); // broker auth request id -> { client, clientRequestId, at }
  const seenEventIds = new Set(); // mutation event ids already applied to history
  const pendingAckTimer = setInterval(flushPendingAck, 1000);
  pendingAckTimer.unref();
  // Simple token bucket per client to stop message flooding.
  function allowRequest(client) {
    const now = Date.now();
    if (!client.bucket) client.bucket = { tokens: RATE_LIMIT_CAPACITY, at: now };
    const elapsed = Math.max(0, now - client.bucket.at) / 1000;
    client.bucket.tokens = Math.min( RATE_LIMIT_CAPACITY, client.bucket.tokens + elapsed * RATE_LIMIT_REFILL_PER_SEC, );
    client.bucket.at = now;
    if (client.bucket.tokens < 1) return false;
    client.bucket.tokens -= 1;
    return true;
  }
  function send(ws, data) {
    if (ws.readyState !== WebSocket.OPEN) return false;
    if (ws.bufferedAmount > MAX_BUFFERED_BYTES) {
      try { ws.terminate(); } catch { /* ignore */ }
      return false;
    }
    try { ws.send(JSON.stringify(data));
      return true; } catch { return false;
    }
  }
  function sendClientSafe(client, payload) {
    if (client.readyState !== WebSocket.OPEN || !client.name) return;
    if (client.bufferedAmount > MAX_BUFFERED_BYTES) {
      try { client.terminate(); } catch { /* ignore */ }
      return;
    }
    try { client.send(payload); } catch {
      // Client will fire close event
    }
  }
  // Clients that send their own vector clock are aware of what they have seen.
  // For simple/legacy clients that omit `vc`, the server tracks what it has
  // delivered on that connection and stamps outgoing frames with a local clock.
  function rememberDeliveredVc(client, vc) {
    if (!client || client.explicitVc) return;
    const incoming = normalizeVectorClock(vc);
    if (Object.keys(incoming).length === 0) return;
    client.fallbackVc = mergeVectorClocks(client.fallbackVc || {}, incoming);
  }
  function rememberHistoryVc(client, items) {
    if (!Array.isArray(items)) return;
    for (const item of items) rememberDeliveredVc(client, item && item.vc);
  }
  function vectorForClient(client, rawVc) {
    const incoming = normalizeVectorClock(rawVc);
    if (Object.keys(incoming).length > 0) {
      client.explicitVc = true;
      return { ...incoming };
    }
    if (!client.fallbackId) client.fallbackId = 's-' + randomUUID().slice(0, 12);
    client.fallbackVc = tickVectorClock(client.fallbackVc || {}, client.fallbackId);
    return { ...client.fallbackVc };
  }
  // Frames from the broker that carry an `audience` are only for clients with
  // one of those user keys (social snapshots, admin passkeys, DMs, DM history).
  // Routing metadata is stripped before the frame reaches a browser.
  function sendAudience(data) {
    const raw = data && data.audience, keys = (Array.isArray(raw) ? raw : [raw]).map(key => userKey(key)).filter(Boolean);
    if (keys.length === 0) return;
    const audience = new Set(keys);
    const { audience: _audience, ...visible } = data;
    const payload = JSON.stringify(visible);
    for (const client of wss.clients) {
      if (!client.name || !audience.has(userKey(client.name))) continue;
      if (visible.vc) rememberDeliveredVc(client, visible.vc);
      sendClientSafe(client, payload);
    }
  }
  function sendNackTo(entry, requestId, error, code) {
    const payload = { type: 'nack', id: requestId, error: error || 'Request rejected', server: id };
    if (code) payload.code = code;
    if (entry && entry.client) send(entry.client, payload);
    else sendClients(payload);
  }
  function sendClients(data) {
    const payload = JSON.stringify(data);
    for (const client of wss.clients) {
      if (data && data.vc) rememberDeliveredVc(client, data.vc);
      sendClientSafe(client, payload);
    }
  }
  // Channel-scoped fan-out: only members currently in that channel get the frame.
  function sendChannel(data, channel) {
    const target = normalizeChannel(channel);
    if (!target) return;
    const payload = JSON.stringify(data);
    for (const client of wss.clients) {
      if (client.channel !== target) continue;
      if (data && data.vc) rememberDeliveredVc(client, data.vc);
      sendClientSafe(client, payload);
    }
  }
function clientChannel(client) { return client.channel || ''; }
  function historyFor(channel) {
    const target = normalizeChannel(channel);
    if (!target) return [];
    return history.filter(item => item.channel === target);
  }
  function directorySnapshot() {
    return channels.map(entry => ({ ...entry }));
  }
  function sendChannelState(client, channel) {
    const stateHistory = historyFor(channel);
    rememberHistoryVc(client, stateHistory);
    send(client, { type: 'channel-state', server: id, channel, channels: directorySnapshot(), history: stateHistory, users: onlineChannels[channel] || [],
      epoch: currentEpoch, });
  }
  function sendWelcome(client) {
    if (!client || client.readyState !== WebSocket.OPEN || !client.name) return;
    send(client, { type: 'welcome', server: id, channel: null, channels: directorySnapshot(), history: [], channelUsers: [], online, statuses: onlineStatuses,
      epoch: currentEpoch, });
    if (broker && brokerConnected) send(broker, { type: 'sync-social', name: client.name });
    reportPresence();
  }
  function sortDirectory() {
    channels.sort((a, b) => (a.createdAt || 0) - (b.createdAt || 0) || (a.seq || 0) - (b.seq || 0) || a.name.localeCompare(b.name));
  }
  function setDirectory(list) {
    if (!Array.isArray(list)) return;
    const next = [];
    for (const raw of list.slice(0, 200)) {
      if (!raw || typeof raw !== 'object') continue;
      const name = normalizeChannel(raw.name);
      if (!name || isReservedChannel(name) || next.some(entry => entry.name === name)) continue;
      next.push({ name, createdBy: normalizeName(raw.createdBy) || 'someone', createdAt: Number.isFinite(raw.createdAt) ? Math.max(0, Math.floor(raw.createdAt)) : 0,
        seq: Number.isFinite(raw.seq) ? Math.max(0, Math.floor(raw.seq)) : 0, lamport: Number.isFinite(raw.lamport) ? Math.max(0, Math.floor(raw.lamport)) : 0,
        memberCount: Number.isFinite(raw.memberCount) ? Math.max(0, Math.floor(raw.memberCount)) : 0, });
    }
    channels = next;
    sortDirectory();
  }
  function rememberServerMessage(message) {
    const channel = normalizeChannel(message.channel);
    if (!channel) return;
    history.push(message);
    let count = 0;
    for (const item of history) if (item.channel === channel) count += 1;
    while (count > HISTORY_PER_CHANNEL) {
      const index = history.findIndex(item => item.channel === channel);
      if (index === -1) break;
      history.splice(index, 1);
      count -= 1;
    }
  }
  function rememberEvent(id) {
    seenEventIds.add(id);
    while (seenEventIds.size > 1000) seenEventIds.delete(seenEventIds.values().next().value);
  }
  function reportPresence() {
    if (broker && brokerConnected) {
      const users = [], statuses = {}, channelMap = {};
      for (const client of wss.clients) {
        if (!client.name) continue;
        users.push(client.name);
        const state = client.state === 'idle' ? 'idle' : 'online';
        if (statuses[client.name] !== 'online') statuses[client.name] = state;
        const channel = clientChannel(client);
        if (!channel) continue;
        if (!channelMap[channel]) channelMap[channel] = [];
        if (!channelMap[channel].includes(client.name)) channelMap[channel].push(client.name);
      }
      send(broker, { type: 'presence', users, statuses, channels: channelMap });
    }
  }
  function connectBroker() {
    if (broker && (broker.readyState === WebSocket.CONNECTING || broker.readyState === WebSocket.OPEN)) return;
    broker = new WebSocket(`ws://${brokerHost}:${brokerPort}`);
    broker.on('open', () => { brokerConnected = true;
      brokerReconnectDelay = RECONNECT_BASE_MS;
      currentEpoch = null;
      logger.log(`[${id}] connected to broker`);
      reportPresence(); });
    broker.on('message', raw => { let msg;
      try { msg = JSON.parse(raw.toString()); } catch { return;
      }
      if (!msg || typeof msg !== 'object') return;
      if (msg.type === 'auth-ok') {
        const pendingAuthEntry = msg.id ? pendingAuth.get(msg.id) : null;
        if (!pendingAuthEntry) return;
        pendingAuth.delete(msg.id);
        const client = pendingAuthEntry.client;
        if (!client || client.readyState !== WebSocket.OPEN) return;
        const name = normalizeName(msg.name);
        if (!name) {
          send(client, { type: 'auth-error', id: pendingAuthEntry.clientRequestId, code: 'AUTH_FAILED', error: 'Could not complete sign-in — try again', });
          return;
        }
        client.name = name;
        client.state = 'online';
        client.channel = null;
        send(client, { type: 'auth-ok', id: pendingAuthEntry.clientRequestId, name, token: typeof msg.token === 'string' ? msg.token : '', created: Boolean(msg.created),
          resumed: Boolean(msg.resumed), });
        sendWelcome(client); } else if (msg.type === 'auth-error') {
        const pendingAuthEntry = msg.id ? pendingAuth.get(msg.id) : null;
        if (!pendingAuthEntry) return;
        pendingAuth.delete(msg.id);
        const client = pendingAuthEntry.client;
        if (!client || client.readyState !== WebSocket.OPEN) return;
        send(client, { type: 'auth-error', id: pendingAuthEntry.clientRequestId, code: typeof msg.code === 'string' ? msg.code : 'AUTH_FAILED',
          error: typeof msg.error === 'string' ? msg.error : 'Could not sign in — try again', }); } else if (msg.type === 'logout-ok') {
        // Logout is best-effort; the browser closes its socket immediately.
      } else if (msg.type === 'hello') {
        // Broker (re)connected: sync the channel directory and history window.
        setDirectory(msg.channels);
        if (currentEpoch !== msg.epoch) {
          currentEpoch = msg.epoch;
          history = (Array.isArray(msg.history) ? msg.history.slice(-MAX_SAVED_HISTORY) : [])
            .filter(item => item && typeof item === 'object' && normalizeChannel(item.channel)) .map(item => ({ ...item, channel: normalizeChannel(item.channel) }));
          seenEventIds.clear();
          pendingEnter.clear();
          for (const client of wss.clients) {
            if (!client.name) continue;
            const channel = clientChannel(client), channelHistory = historyFor(channel);
            rememberHistoryVc(client, channelHistory);
            sendClientSafe(client, JSON.stringify({ type: 'reset', epoch: msg.epoch, channel, channels: directorySnapshot(), history: channelHistory, }));
          }
        }
        // Existing clients keep their social state across a broker reconnect.
        for (const client of wss.clients) {
          if (client.name) send(broker, { type: 'sync-social', name: client.name });
        }
        reportPresence(); } else if (msg.type === 'presence') {
        online = Array.isArray(msg.users) ? msg.users : [];
        onlineStatuses = msg.statuses && typeof msg.statuses === 'object' ? msg.statuses : {};
        onlineChannels = msg.channels && typeof msg.channels === 'object' ? msg.channels : {};
        sendClients({ ...msg, channels: onlineChannels }); } else if (msg.type === 'chat') {
        // Acknowledged or new message from broker
        msg.channel = normalizeChannel(msg.channel);
        if (!msg.channel) return;
        if (msg.id && pendingAck.has(msg.id)) {
          pendingAck.delete(msg.id);
          // Acknowledge the client
          sendClients({ type: 'ack', id: msg.id, server: id });
        }
        // Apply Lamport receive rule
        if (Number.isFinite(msg.lamport)) clock = Math.max(clock, msg.lamport) + 1;
        // Replayed messages may already be stored; never append duplicates.
        if (!history.some(item => item.id === msg.id)) {
          rememberServerMessage(msg);
          messagesHandled += 1;
          sendChannel(msg, msg.channel);
        } } else if (msg.type === 'stats') {
        brokerStats = msg; } else if (msg.type === 'channel') {
        // A user-named group was sequenced by the broker: replicate the
        // directory entry and tell every connected client about it once.
        if (msg.id && pendingAck.has(msg.id)) {
          pendingAck.delete(msg.id);
          sendClients({ type: 'ack', id: msg.id, server: id });
        }
        if (Number.isFinite(msg.lamport)) clock = Math.max(clock, msg.lamport) + 1;
        if (msg.id && seenEventIds.has(msg.id)) return;
        const name = normalizeChannel(msg.channel);
        if (!name || isReservedChannel(name)) return;
        if (!channels.some(entry => entry.name === name)) {
          channels.push({ name, createdBy: normalizeName(msg.createdBy) || 'someone', createdAt: Number.isFinite(msg.time) ? Math.floor(msg.time) : Date.now(),
            seq: Number.isFinite(msg.seq) ? Math.floor(msg.seq) : 0, lamport: Number.isFinite(msg.lamport) ? Math.floor(msg.lamport) : 0,
            memberCount: Number.isFinite(msg.memberCount) ? Math.max(0, Math.floor(msg.memberCount)) : 1, });
          sortDirectory();
        }
        if (msg.id) rememberEvent(msg.id);
        sendClients({ ...msg, channel: name }); } else if (msg.type === 'edit' || msg.type === 'delete' || msg.type === 'reaction' || msg.type === 'pin') {
        // Sequenced mutation event from the broker: acknowledge the origin,
        // apply it to the local materialized history once, then fan it out.
        if (msg.id && pendingAck.has(msg.id)) {
          pendingAck.delete(msg.id);
          sendClients({ type: 'ack', id: msg.id, server: id });
        }
        if (Number.isFinite(msg.lamport)) clock = Math.max(clock, msg.lamport) + 1;
        if (msg.id && seenEventIds.has(msg.id)) return;
        if (msg.dm) {
          // Private chat mutation: route only to the two participants; each
          // client applies it to its own DM store.
          if (msg.id) rememberEvent(msg.id);
          sendAudience(msg);
          return;
        }
        const target = history.find(item => item.id === msg.target);
        if (!target) return;
        applyEvent(target, msg);
        if (msg.id) rememberEvent(msg.id);
        sendChannel(msg, normalizeChannel(msg.channel) || target.channel); } else if (msg.type === 'channel-meta') {
        // Public directory fields changed (for example a member joined/left).
        // Passkeys never travel in this frame.
        const name = normalizeChannel(msg.channel);
        if (!name || isReservedChannel(name)) return;
        const entry = channels.find(item => item.name === name);
        if (entry) {
          if (Number.isFinite(msg.memberCount)) entry.memberCount = Math.max(0, Math.floor(msg.memberCount));
          if (Number.isFinite(msg.seq) && msg.seq > entry.seq) entry.seq = Math.floor(msg.seq);
          sortDirectory();
        }
        sendClients({ type: 'channel-meta', channel: name,
          memberCount: Number.isFinite(msg.memberCount) ? Math.max(0, Math.floor(msg.memberCount)) : (entry ? entry.memberCount : 0), });
      } else if (msg.type === 'channel-admin') {
        // Passkey + member list: only delivered to sessions with the admin key.
        sendAudience(msg); } else if (msg.type === 'channel-access') {
        const pending = pendingEnter.get(msg.id);
        if (!pending) return;
        pendingEnter.delete(msg.id);
        const client = pending.client;
        if (!client || client.readyState !== WebSocket.OPEN || !client.name) return;
        const channel = normalizeChannel(msg.channel);
        if (!channel) return;
        client.channel = channel;
        sendChannelState(client, channel);
        reportPresence(); } else if (msg.type === 'channel-removed') {
        // Admin removed a member: eject that user's live sessions from the
        // group immediately. They keep their account and can rejoin only with
        // the current passkey.
        const channel = normalizeChannel(msg.channel);
        const keys = new Set((Array.isArray(msg.audience) ? msg.audience : [msg.audience]).map(key => userKey(key)).filter(Boolean));
        if (!channel || keys.size === 0) return;
        let changed = false;
        for (const client of wss.clients) {
          if (!client.name || !keys.has(userKey(client.name)) || client.channel !== channel) continue;
          client.channel = null;
          changed = true;
          send(client, { type: 'channel-removed', channel, by: normalizeName(msg.by) || 'the admin' });
        }
        if (changed) reportPresence(); } else if (msg.type === 'channel-left') {
        // The broker removed this user's membership (self-leave or account
        // deletion): eject every live session of theirs viewing that group.
        const channel = normalizeChannel(msg.channel);
        const keys = new Set((Array.isArray(msg.audience) ? msg.audience : [msg.audience]).map(key => userKey(key)).filter(Boolean));
        if (!channel || keys.size === 0) return;
        const payload = { type: 'channel-left', channel, deleted: Boolean(msg.deleted), successor: typeof msg.successor === 'string' ? normalizeName(msg.successor) : null,
          reason: typeof msg.reason === 'string' ? msg.reason : 'leave', };
        let changed = false;
        for (const client of wss.clients) {
          if (!client.name || !keys.has(userKey(client.name)) || client.channel !== channel) continue;
          client.channel = null;
          changed = true;
          send(client, payload);
        }
        if (changed) reportPresence(); } else if (msg.type === 'channel-deleted') {
        // A group with no remaining members was deleted. Drop it from the
        // directory and close any stale group view, while leaving other
        // conversations untouched.
        const channel = normalizeChannel(msg.channel);
        if (!channel) return;
        channels = channels.filter(entry => entry.name !== channel);
        // The broker deleted the group's authoritative state (empty group).
        // Drop this replica's cached messages and pending requests too, so a
        // later group with the same name starts with fresh history.
        history = history.filter(item => normalizeChannel(item.channel) !== channel);
        for (const [ackId, entry] of [...pendingAck.entries()]) {
          const payload = entry.payload || {}, pendingChannel = normalizeChannel(payload.channel);
          if (pendingChannel === channel && ['chat', 'edit', 'delete', 'reaction', 'pin'].includes(payload.type)) pendingAck.delete(ackId);
        }
        let changed = false;
        for (const client of wss.clients) {
          const wasViewing = client.channel === channel;
          if (wasViewing) {
            client.channel = null;
            changed = true;
          }
          if (!client.name) continue;
          send(client, { type: 'channel-deleted', channel, wasViewing });
        }
        if (changed) reportPresence(); } else if (msg.type === 'account-deleted') {
        // Revoke every live session of the deleted account across replicas:
        // notify and close them after clearing pending request state.
        const keys = new Set((Array.isArray(msg.audience) ? msg.audience : [msg.audience]).map(key => userKey(key)).filter(Boolean));
        if (keys.size === 0) return;
        const label = normalizeName(msg.name);
        let changed = false;
        for (const client of [...wss.clients]) {
          if (!client.name || !keys.has(userKey(client.name))) continue;
          const clientName = client.name;
          for (const [ackId, entry] of pendingAck) if (entry.client === client) pendingAck.delete(ackId);
          for (const [enterId, entry] of pendingEnter) if (entry.client === client) pendingEnter.delete(enterId);
          for (const [authId, entry] of pendingAuth) if (entry.client === client) pendingAuth.delete(authId);
          client.name = '';
          client.channel = null;
          client.accountDeleted = true;
          send(client, { type: 'account-deleted', name: label || clientName });
          try { client.close(1000, 'account deleted'); } catch { try { client.terminate(); } catch { /* already gone */ }
          }
          changed = true;
        }
        if (changed) reportPresence(); } else if (msg.type === 'account-deleted-contact') {
        sendAudience(msg); } else if (msg.type === 'channel-join-result') {
        sendAudience(msg); } else if (msg.type === 'social') {
        sendAudience(msg); } else if (msg.type === 'action-ok') {
        if (msg.id && pendingAck.has(msg.id)) {
          const entry = pendingAck.get(msg.id);
          pendingAck.delete(msg.id);
          if (entry.client) send(entry.client, { type: 'ack', id: msg.id, server: id });
        } } else if (msg.type === 'dm') {
        if (msg.id && pendingAck.has(msg.id)) {
          const entry = pendingAck.get(msg.id);
          pendingAck.delete(msg.id);
          if (entry.client) send(entry.client, { type: 'ack', id: msg.id, server: id });
        }
        if (Number.isFinite(msg.lamport)) clock = Math.max(clock, msg.lamport) + 1;
        sendAudience(msg); } else if (msg.type === 'dm-history') {
        if (msg.id && pendingAck.has(msg.id)) pendingAck.delete(msg.id);
        sendAudience(msg); } else if (msg.type === 'vote') {
        history = history.map(item => (item.id === msg.id ? { ...item, votes: msg.votes } : item));
        if (msg.channel) sendChannel(msg, msg.channel);
        else sendClients(msg); } else if (msg.type === 'typing') {
        if (msg.channel) sendChannel(msg, msg.channel);
        else sendClients(msg); } else if (msg.type === 'error') {
        // Broker rejected something (e.g., bad passkey, friend gate or content).
        if (msg.id && pendingEnter.has(msg.id)) {
          const pending = pendingEnter.get(msg.id);
          pendingEnter.delete(msg.id);
          if (pending.client && pending.client.readyState === WebSocket.OPEN) {
            const payload = { type: 'nack', id: pending.clientRequestId || msg.id, error: msg.message || 'Could not enter that group', code: msg.code || 'BAD_CHANNEL',
              server: id, };
            send(pending.client, payload);
          }
          return;
        }
        if (msg.id && pendingAck.has(msg.id)) {
          const entry = pendingAck.get(msg.id);
          if (!entry.noRetry && entry.retries < 2) {
            entry.retries += 1;
            entry.sentAt = Date.now();
            send(broker, entry.payload); } else { pendingAck.delete(msg.id);
            sendNackTo(entry, msg.id, msg.message || 'Broker rejected message', msg.code);
          }
        }
      } });
    broker.on('error', () => {});
    broker.on('close', () => { if (brokerConnected) logger.warn(`[${id}] broker connection lost`);
      brokerConnected = false;
      brokerStats = null;
      if (closing) return;
      // Exponential backoff with jitter
      const delay = brokerReconnectDelay + Math.random() * 500;
      brokerReconnectDelay = Math.min(brokerReconnectDelay * 2, RECONNECT_MAX_MS);
      reconnectTimer = setTimeout(connectBroker, delay); });
  }
  function flushPendingAck() {
    const now = Date.now();
    for (const [authId, entry] of pendingAuth) {
      if (now - entry.at > 15000) {
        pendingAuth.delete(authId);
        if (entry.client && entry.client.readyState === WebSocket.OPEN) {
          send(entry.client, { type: 'auth-error', id: entry.clientRequestId, code: 'AUTH_TIMEOUT', error: 'Sign-in timed out — try again', });
        }
      }
    }
    if (!broker || !brokerConnected) return;
    for (const [requestId, entry] of pendingAck.entries()) {
      if (now - entry.sentAt > 10000) {
        // No ack after 10 seconds - retry transient frames, fail explicit ones.
        if (!entry.noRetry && entry.retries < 2) {
          entry.retries += 1;
          entry.sentAt = now;
          send(broker, entry.payload); } else { pendingAck.delete(requestId);
          sendNackTo(entry, requestId, 'No acknowledgement from broker', 'BROKER_TIMEOUT');
        }
      }
    }
  }
  wss.on('connection', client => { client.isAlive = true;
    client.on('pong', () => { client.isAlive = true; });
    client.on('message', raw => { let msg;
      try { msg = JSON.parse(raw.toString()); } catch { return;
      }
      if (!msg || typeof msg !== 'object') return;
      if (client.accountDeleted) return;
      if (msg.type === 'logout') {
        if (broker && brokerConnected) {
          send(broker, { type: 'auth', id: randomUUID(), mode: 'logout', token: typeof msg.token === 'string' ? msg.token : '', });
        }
        const wasNamed = Boolean(client.name);
        client.name = '';
        client.channel = null;
        for (const [authId, entry] of pendingAuth) if (entry.client === client) pendingAuth.delete(authId);
        if (wasNamed) reportPresence();
        return;
      }
      if (msg.type === 'auth') {
        if (client.name) {
          send(client, { type: 'auth-error', id: typeof msg.id === 'string' ? msg.id : '', code: 'ALREADY_AUTH', error: 'Already signed in', });
          return;
        }
        if (!allowRequest(client)) {
          send(client, { type: 'auth-error', id: typeof msg.id === 'string' ? msg.id : '', code: 'RATE_LIMIT', error: 'Slow down — too many attempts', });
          return;
        }
        const mode = msg.mode;
        if (!['register', 'login', 'resume'].includes(mode)) {
          send(client, { type: 'auth-error', id: typeof msg.id === 'string' ? msg.id : '', code: 'BAD_AUTH', error: 'Unknown sign-in request', });
          return;
        }
        if (!broker || !brokerConnected) {
          send(client, { type: 'auth-error', id: typeof msg.id === 'string' ? msg.id : '', code: 'BROKER_DOWN',
            error: 'The message service is reconnecting — try again in a moment', });
          return;
        }
        const authId = randomUUID();
        pendingAuth.set(authId, { client, clientRequestId: typeof msg.id === 'string' ? msg.id : '', at: Date.now(), });
        const payload = { type: 'auth', id: authId, mode };
        if (mode === 'resume') payload.token = typeof msg.token === 'string' ? msg.token : '';
        else { payload.name = typeof msg.name === 'string' ? msg.name : '';
          payload.password = typeof msg.password === 'string' ? msg.password : '';
        }
        send(broker, payload);
        return;
      }
      if (msg.type === 'join') {
        send(client, { type: 'auth-error', id: typeof msg.id === 'string' ? msg.id : '', code: 'AUTH_REQUIRED', error: 'Log in to continue', });
        return;
      }
      if (!client.name) return;
      if (msg.type === 'status') {
        client.state = msg.state === 'idle' ? 'idle' : 'online';
        reportPresence();
        return;
      }
      const mutationTypes = new Set(['edit', 'delete', 'reaction', 'pin']);
      const socialTypes = new Set([ 'friend', 'dm', 'dm-open', 'channel-key', 'channel-remove', 'channel-leave',
        'channel-join-request', 'channel-join-cancel', 'channel-join-decide', ]);
      const allowed = msg.type === 'typing' || msg.type === 'vote' || msg.type === 'chat' || msg.type === 'enter' || msg.type === 'leave' || msg.type === 'channel'
        || msg.type === 'account-delete' || mutationTypes.has(msg.type) || socialTypes.has(msg.type);
      if (!allowed) return;
      if (!allowRequest(client)) {
        send(client, { type: 'error', code: 'RATE_LIMIT', message: 'Slow down — too many requests' });
        return;
      }
      if (msg.type === 'enter') {
        const channel = normalizeChannel(msg.channel), clientRequestId = typeof msg.id === 'string' && msg.id ? msg.id : undefined;
        if (!channel || !channels.some(entry => entry.name === channel)) {
          send(client, { type: 'error', code: 'BAD_CHANNEL', message: 'That group is not available', id: clientRequestId, });
          return;
        }
        if (!broker || !brokerConnected) {
          send(client, { type: 'nack', id: clientRequestId || randomUUID(), code: 'BROKER_DOWN', error: 'The message service is reconnecting — try again in a moment',
            server: id, });
          return;
        }
        const requestId = randomUUID();
        pendingEnter.set(requestId, { client, channel, clientRequestId });
        send(broker, { type: 'enter', id: requestId, channel, name: client.name, passkey: normalizePasskey(msg.passkey), server: id, }); } else if (msg.type === 'leave') {
        if (client.channel) {
          client.channel = null;
          reportPresence();
        } } else if (msg.type === 'channel') {
        if (!isValidMessageId(msg.id)) {
          send(client, { type: 'error', code: 'BAD_EVENT', message: 'Invalid request id' });
          return;
        }
        const channel = normalizeChannel(msg.channel);
        if (!channel) {
          send(client, { type: 'nack', id: msg.id, error: 'Group names need letters or numbers', server: id });
          return;
        }
        if (isReservedChannel(channel)) {
          send(client, { type: 'nack', id: msg.id, error: 'That group name is reserved', server: id });
          return;
        }
        const payload = { type: 'channel', id: msg.id, channel, createdBy: client.name, server: id, lamport: ++clock, vc: vectorForClient(client, msg.vc), };
        pendingAck.set(payload.id, { payload, sentAt: Date.now(), retries: 0, client, noRetry: true });
        send(broker, payload); } else if (msg.type === 'friend') {
        if (!broker || !brokerConnected || !isValidMessageId(msg.id)) {
          if (isValidMessageId(msg.id)) send(client, { type: 'nack', id: msg.id, error: 'The message service is reconnecting — try again', server: id });
          return;
        }
        const action = ['request', 'accept', 'decline', 'cancel', 'remove'].includes(msg.action) ? msg.action : '';
        if (!action) {
          send(client, { type: 'nack', id: msg.id, error: 'Unknown friend action', server: id });
          return;
        }
        const payload = { type: 'friend', id: msg.id, name: client.name, action };
        if (msg.target !== undefined) payload.target = normalizeName(msg.target);
        pendingAck.set(payload.id, { payload, sentAt: Date.now(), retries: 0, client, noRetry: true });
        send(broker, payload); } else if (msg.type === 'dm') {
        const to = normalizeName(msg.to), kind = msg.kind === 'passkey' ? 'passkey' : 'text';
        const channel = kind === 'passkey' ? normalizeChannel(msg.channel) : '', text = kind === 'passkey' ? '' : normalizeText(msg.text);
        const valid = kind === 'passkey' ? Boolean(channel && to) : Boolean(text && to);
        if (!valid) {
          send(client, { type: 'nack', id: typeof msg.id === 'string' ? msg.id : '',
            error: kind === 'passkey' ? 'Pick a group to share' : 'Write a message before sending', server: id, });
          return;
        }
        if (!broker || !brokerConnected) {
          send(client, { type: 'nack', id: typeof msg.id === 'string' ? msg.id : '', error: 'The message service is reconnecting — try again', server: id });
          return;
        }
        const messageId = isValidMessageId(msg.id) ? msg.id : randomUUID();
        const payload = { type: 'dm', id: messageId, name: client.name, to, server: id, lamport: ++clock, vc: vectorForClient(client, msg.vc), };
        if (kind === 'passkey') {
          payload.kind = 'passkey';
          payload.channel = channel; } else { payload.text = text;
        }
        pendingAck.set(messageId, { payload, sentAt: Date.now(), retries: 0, client, noRetry: true });
        send(broker, payload); } else if (msg.type === 'dm-open') {
        const requestId = isValidMessageId(msg.id) ? msg.id : randomUUID(), to = normalizeName(msg.to);
        if (!to || !broker || !brokerConnected) {
          send(client, { type: 'nack', id: requestId, error: 'Could not open that conversation right now', server: id });
          return;
        }
        const payload = { type: 'dm-open', id: requestId, name: client.name, to };
        pendingAck.set(requestId, { payload, sentAt: Date.now(), retries: 0, client, noRetry: true });
        send(broker, payload); } else if (msg.type === 'channel-key' || msg.type === 'channel-remove' || msg.type === 'channel-leave') {
        if (!isValidMessageId(msg.id)) {
          send(client, { type: 'error', code: 'BAD_EVENT', message: 'Invalid request id' });
          return;
        }
        const channel = normalizeChannel(msg.channel);
        if (!channel || !broker || !brokerConnected) {
          send(client, { type: 'nack', id: msg.id, error: 'That group is not available right now', server: id });
          return;
        }
        const payload = { type: msg.type, id: msg.id, name: client.name, channel };
        if (msg.type === 'channel-remove') payload.target = normalizeName(msg.target);
        pendingAck.set(payload.id, { payload, sentAt: Date.now(), retries: 0, client, noRetry: true });
        send(broker, payload); } else if (msg.type === 'account-delete') {
        if (!isValidMessageId(msg.id)) {
          send(client, { type: 'error', code: 'BAD_EVENT', message: 'Invalid request id' });
          return;
        }
        if (!broker || !brokerConnected) {
          send(client, { type: 'nack', id: msg.id, error: 'The message service is reconnecting — try again in a moment', server: id });
          return;
        }
        const payload = { type: 'account-delete', id: msg.id, name: client.name, password: typeof msg.password === 'string' ? msg.password : '', };
        pendingAck.set(payload.id, { payload, sentAt: Date.now(), retries: 0, client, noRetry: true });
        send(broker, payload); } else if (msg.type === 'channel-join-request' || msg.type === 'channel-join-cancel' || msg.type === 'channel-join-decide') {
        if (!isValidMessageId(msg.id)) {
          send(client, { type: 'error', code: 'BAD_EVENT', message: 'Invalid request id' });
          return;
        }
        const channel = normalizeChannel(msg.channel);
        if (!channel || !broker || !brokerConnected) {
          send(client, { type: 'nack', id: msg.id, error: 'That group is not available right now', server: id });
          return;
        }
        const payload = { type: msg.type, id: msg.id, name: client.name, channel };
        if (msg.type === 'channel-join-decide') {
          if (!isValidMessageId(msg.requestId)) {
            send(client, { type: 'nack', id: msg.id, error: 'That join request is no longer available', server: id });
            return;
          }
          payload.requestId = msg.requestId;
          payload.approve = msg.approve === true;
        }
        pendingAck.set(payload.id, { payload, sentAt: Date.now(), retries: 0, client, noRetry: true });
        send(broker, payload); } else if (msg.type === 'typing') {
        if (broker && brokerConnected && client.channel) {
          send(broker, { type: 'typing', name: client.name, channel: client.channel });
        } } else if (msg.type === 'vote') {
        if (broker && brokerConnected && isValidMessageId(msg.id)) {
          send(broker, { type: 'vote', id: msg.id, name: client.name, value: msg.value });
        } } else if (msg.type === 'chat') {
        if (!client.channel) {
          send(client, { type: 'error', code: 'BAD_CHANNEL', message: 'Pick a group first' });
          return;
        }
        const text = normalizeText(msg.text);
        if (!text) return;
        const messageId = isValidMessageId(msg.id) ? msg.id : randomUUID();
        const payload = { type: 'chat', id: messageId, channel: client.channel, name: client.name, text, server: id, lamport: ++clock, time: Date.now(),
          vc: vectorForClient(client, msg.vc), };
        if (msg.replyTo !== undefined && msg.replyTo !== null && msg.replyTo !== '') {
          if (!isValidMessageId(msg.replyTo)) {
            send(client, { type: 'nack', id: messageId, error: 'Invalid reply target', server: id });
            return;
          }
          payload.replyTo = msg.replyTo;
        }
        pendingAck.set(messageId, { payload, sentAt: Date.now(), retries: 0, client });
        send(broker, payload);
        // Optimistic local echo with pending flag
        send(client, { ...payload, pending: true }); } else if (mutationTypes.has(msg.type)) {
        if (!isValidMessageId(msg.id)) {
          send(client, { type: 'error', code: 'BAD_EVENT', message: 'Invalid request id' });
          return;
        }
        const payload = { type: msg.type, id: msg.id, target: isValidMessageId(msg.target) ? msg.target : '', name: client.name, server: id, lamport: ++clock,
          vc: vectorForClient(client, msg.vc), };
        if (typeof msg.dm === 'string' && msg.dm) payload.dm = msg.dm;
        if (msg.type === 'edit') {
          const text = normalizeText(msg.text);
          if (!text) {
            send(client, { type: 'nack', id: msg.id, error: 'Message text is empty or too long', server: id });
            return;
          }
          payload.text = text; } else if (msg.type === 'reaction') {
          if (!isValidReaction(msg.emoji)) {
            send(client, { type: 'nack', id: msg.id, error: 'Unsupported reaction', server: id });
            return;
          }
          payload.emoji = msg.emoji; } else if (msg.type === 'pin') {
          if (typeof msg.pinned !== 'boolean') {
            send(client, { type: 'nack', id: msg.id, error: 'Invalid pin state', server: id });
            return;
          }
          payload.pinned = msg.pinned;
        }
        pendingAck.set(payload.id, { payload, sentAt: Date.now(), retries: 0, client });
        send(broker, payload);
      } });
    client.on('close', () => { for (const [authId, entry] of pendingAuth) {
        if (entry.client === client) pendingAuth.delete(authId);
      }
      reportPresence(); }); });
  const heartbeat = setInterval(() => { for (const client of wss.clients) {
      if (client.isAlive === false) {
        client.terminate();
        continue;
      }
      client.isAlive = false;
      try { client.ping(); } catch { client.terminate();
      }
    } }, HEARTBEAT_MS);
  heartbeat.unref();
  let resolveReady;
  let rejectReady;
  const ready = new Promise((resolve, reject) => { resolveReady = resolve;
    rejectReady = reject; });
  web.once('listening', () => resolveReady(web.address().port));
  web.once('error', rejectReady);
  web.listen(port, host, () => { logger.log(`[${id}] HTTP listening on http://${host}:${port}`);
    connectBroker(); });
  async function close() {
    if (closing) return;
    closing = true;
    clearInterval(heartbeat);
    clearInterval(pendingAckTimer);
    clearTimeout(reconnectTimer);
    for (const client of wss.clients) client.terminate();
    if (broker) broker.close();
    await new Promise(resolve => { web.close(() => resolve());
      if (typeof web.closeAllConnections === 'function') web.closeAllConnections(); });
  }
  return { server: web, ready, close, get id() {
      return id; }, get connected() {
      return brokerConnected; }, };
}
module.exports = { createChatServer };
if (require.main === module) {
  const host = process.env.INTERNAL_HOST || '127.0.0.1', port = Number(process.env.CHAT_PORT || 3100), brokerHost = process.env.BROKER_HOST || '127.0.0.1';
  const brokerPort = Number(process.env.BROKER_PORT || 4100), serverId = process.env.SERVER_ID || `chat-${port}`;
  createChatServer({ host, port, brokerHost, brokerPort, serverId });
}
