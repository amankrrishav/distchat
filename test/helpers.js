'use strict';

const assert = require('node:assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { WebSocket } = require('ws');
const { createBroker } = require('../broker');
const { createChatServer } = require('../server');
const { createGateway } = require('../gateway');

const quiet = { log() {}, warn() {}, error() {} };
const TEST_PASSWORD = 'distchat-test-pass';

function sleep(ms) { return new Promise(resolve => setTimeout(resolve, ms)); }

async function waitUntil(check, timeoutMs = 6000, label = 'condition') {
  const started = Date.now();
  for (;;) {
    const result = await check();
    if (result) return result;
    if (Date.now() - started > timeoutMs) throw new Error(`Timed out waiting for ${label}`);
    await sleep(20);
  }
}

let idCounter = 0;
function nextId(prefix) {
  idCounter += 1;
  return `${prefix}-${Date.now().toString(36)}-${idCounter}`;
}

function createState(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  return { dir, stateFile: path.join(dir, 'state.json') };
}

function cleanup(dir) { fs.rmSync(dir, { recursive: true, force: true }); }

async function startCluster(stateFile, { single = false } = {}) {
  const broker = createBroker({ port: 0, stateFile, logger: quiet });
  const brokerPort = await broker.ready;
  if (single) {
    const server = createChatServer({ port: 0, brokerPort, serverId: 'chat-a', logger: quiet });
    const chatPort = await server.ready;
    return {
      broker, server, chatPort, async close() { await server.close(); await broker.close(); }, };
  }
  const serverA = createChatServer({ port: 0, brokerPort, serverId: 'chat-a', logger: quiet });
  const serverB = createChatServer({ port: 0, brokerPort, serverId: 'chat-b', logger: quiet });
  const [portA, portB] = await Promise.all([serverA.ready, serverB.ready]);
  const gateway = createGateway({
    port: 0, backends: [
      { id: 'chat-a', host: '127.0.0.1', port: portA }, { id: 'chat-b', host: '127.0.0.1', port: portB }, ], logger: quiet, });
  const gatewayPort = await gateway.ready;
  return {
    broker, gateway, gatewayPort, serverA, serverB, async close() {
      await gateway.close();
      await serverA.close();
      await serverB.close();
      await broker.close();
    }, };
}

async function openSocket(port, { path: socketPath = '/ws' } = {}) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}${socketPath}`);
  const messages = [];
  ws.on('message', raw => messages.push(JSON.parse(raw)));
  await new Promise((resolve, reject) => {
    ws.once('open', resolve);
    ws.once('error', reject);
  });
  return { ws, messages };
}

async function sendAuth(client, frame, { expectWelcome = true } = {}) {
  const id = frame.id || nextId('auth');
  client.ws.send(JSON.stringify({ type: 'auth', ...frame, id }));
  const result = await waitUntil(() => client.messages.find(m =>
    (m.type === 'auth-ok' || m.type === 'auth-error') && m.id === id), 6000, 'auth reply');
  if (result.type === 'auth-ok') {
    if (expectWelcome) {
      client.welcome = await waitUntil(() => client.messages.find(m => m.type === 'welcome' && m.server), 6000, 'welcome');
    }
    client.auth = result;
    client.token = result.token;
    client.authToken = result.token;
  } else {
    client.authError = result;
  }
  return result;
}

async function authenticate(client, name, { mode = 'register', password = TEST_PASSWORD } = {}) {
  const result = await sendAuth(client, { mode, name, password });
  if (result.type !== 'auth-ok') throw new Error(`Auth failed for ${name}: ${result.error}`);
  return result;
}

const register = (client, name, password = TEST_PASSWORD) => authenticate(client, name, { mode: 'register', password });
const login = (client, name, password = TEST_PASSWORD) => authenticate(client, name, { mode: 'login', password });

async function registerDirect(client, name) {
  const result = await sendAuth(client, { mode: 'register', name, password: TEST_PASSWORD }, { expectWelcome: false });
  assert.strictEqual(result.type, 'auth-ok', `register ${name}: ${result.error || ''}`);
  return result;
}

function latestSocial(client) {
  return client.messages.filter(m => m.type === 'social').at(-1)?.snapshot || null;
}

async function waitSocial(client, check = () => true, label = 'social snapshot', timeoutMs = 6000) {
  return waitUntil(() => {
    const snapshot = latestSocial(client);
    return snapshot && check(snapshot) ? snapshot : null;
  }, timeoutMs, label);
}

async function enterGroup(client, channel, passkey = '') {
  const id = nextId('enter');
  client.ws.send(JSON.stringify({ type: 'enter', id, channel, passkey }));
  return waitUntil(() => client.messages.find(m => (m.type === 'channel-state' && m.id === undefined && m.channel === channel)
    || (m.type === 'nack' && m.id === id)
    || (m.type === 'error' && m.id === id)), 6000, `enter ${channel}`);
}

async function createGroup(client, channel, waitClients = []) {
  const id = nextId('create');
  client.ws.send(JSON.stringify({ type: 'channel', id, channel }));
  await waitUntil(() => client.messages.some(m => m.type === 'channel-admin' && m.channel === channel), 6000, `admin frame ${channel}`);
  for (const other of waitClients) {
    await waitUntil(() => other.messages.some(m => m.type === 'channel' && m.channel === channel), 6000, `directory ${channel} at peer`);
  }
  return id;
}

function adminFrame(client, channel) {
  return client.messages.filter(m => m.type === 'channel-admin' && m.channel === channel).at(-1) || null;
}

async function waitAdmin(client, channel, check = () => true, label = `admin ${channel}`) {
  return waitUntil(() => {
    const frame = adminFrame(client, channel);
    return frame && check(frame) ? frame : null;
  }, 6000, label);
}

async function friendRequest(from, to, id = nextId('friend-req')) {
  from.ws.send(JSON.stringify({ type: 'friend', id, action: 'request', target: to }));
  const ack = await waitUntil(() => from.messages.find(m => m.type === 'ack' && m.id === id), 6000, 'friend request ack');
  assert.ok(ack);
  return id;
}

async function friendAccept(by, fromName, requestId) {
  by.ws.send(JSON.stringify({ type: 'friend', id: requestId, action: 'accept', target: fromName }));
  const ack = await waitUntil(() => by.messages.find(m => m.type === 'ack' && m.id === requestId), 6000, 'friend accept ack');
  assert.ok(ack);
  return requestId;
}

async function friendPair(from, fromName, to, toName, requestId = nextId('friend-req')) {
  await friendRequest(from, toName, requestId);
  await friendAccept(to, fromName, requestId);
  return requestId;
}

async function sendChat(client, text, id = nextId('msg')) {
  client.ws.send(JSON.stringify({ type: 'chat', id, text }));
  await waitUntil(() => client.messages.find(m => m.type === 'chat' && m.id === id && !m.pending), 6000, `chat ${id}`);
  return id;
}

module.exports = {
  quiet, TEST_PASSWORD, sleep, waitUntil, nextId, createState, cleanup, startCluster, openSocket,
  sendAuth, authenticate, register, login, registerDirect, latestSocial, waitSocial, enterGroup,
  createGroup, adminFrame, waitAdmin, friendRequest, friendAccept, friendPair, sendChat, };
