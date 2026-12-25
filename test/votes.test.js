'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { createBroker } = require('../broker');
const { quiet, TEST_PASSWORD, waitUntil, openSocket } = require('./helpers');

test('one vote per username, and it can be changed or taken back', async () => {
  const broker = createBroker({ port: 0, logger: quiet });
  const port = await broker.ready;
  const client = await openSocket(port, { path: '' });
  const { ws, messages } = client;
  await waitUntil(() => messages.some(m => m.type === 'hello'));
  const authId = 'auth-vote-asha';
  ws.send(JSON.stringify({ type: 'auth', id: authId, mode: 'register', name: 'Asha', password: TEST_PASSWORD }));
  const auth = await waitUntil(() => messages.find(m => m.id === authId && m.type === 'auth-ok'));
  assert.strictEqual(auth.name, 'Asha');
  ws.send(JSON.stringify({ type: 'channel', id: 'vote-room-1', channel: 'Vote Room', createdBy: 'Asha', server: 'chat-1' }));
  await waitUntil(() => messages.some(m => m.type === 'channel' && m.id === 'vote-room-1'));
  ws.send(JSON.stringify({ type: 'chat', id: 'message-1', channel: 'vote-room', name: 'Asha', text: 'hi', server: 'chat-1' }));
  await waitUntil(() => messages.some(m => m.type === 'chat' && m.id === 'message-1'));
  async function vote(value) {
    const before = messages.length;
    ws.send(JSON.stringify({ type: 'vote', id: 'message-1', name: 'Asha', value }));
    const answer = await waitUntil(() => messages.slice(before).find(m => m.type === 'vote'));
    return answer.votes;
  }
  assert.deepStrictEqual(await vote(1), { Asha: 1 });
  assert.deepStrictEqual(await vote(1), { Asha: 1 });
  assert.deepStrictEqual(await vote(-1), { Asha: -1 });
  assert.deepStrictEqual(await vote(0), {});
  ws.close();
  await broker.close();
});