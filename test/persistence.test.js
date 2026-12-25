'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const { createBroker } = require('../broker');
const {
  quiet, waitUntil, createState, cleanup, openSocket, registerDirect, } = require('./helpers');

test('broker restores history, votes and sequence from disk after restart', async () => {
  const { dir, stateFile } = createState('distchat-');
  const broker1 = createBroker({ port: 0, stateFile, logger: quiet });
  const port1 = await broker1.ready;
  const client1 = await openSocket(port1, { path: '' });
  const messages1 = client1.messages;
  await waitUntil(() => messages1.some(m => m.type === 'hello'));
  const epoch1 = messages1.find(m => m.type === 'hello').epoch;
  assert.deepStrictEqual(messages1.find(m => m.type === 'hello').channels, []);
  // Direct broker tests register accounts and join the group so membership
  // checks behave like the real gateway path.
  await registerDirect(client1, 'Asha');
  const clientB = await openSocket(port1, { path: '' });
  const messagesB = clientB.messages;
  await waitUntil(() => messagesB.some(m => m.type === 'hello'));
  await registerDirect(clientB, 'Ben');
  // Groups are always created by a user; there is no default room.
  client1.ws.send(JSON.stringify({
    type: 'channel', id: 'persist-room-1', channel: 'Keepers', createdBy: 'Asha', server: 'chat-1', }));
  const createdEvent = await waitUntil(() => messages1.find(m => m.type === 'channel' && m.id === 'persist-room-1' && m.seq === 1));
  assert.strictEqual(createdEvent.seq, 1);
  const adminFrame = await waitUntil(() => messages1.find(m => m.type === 'channel-admin' && m.channel === 'keepers' && m.passkey));
  clientB.ws.send(JSON.stringify({ type: 'enter', id: 'persist-enter-ben', name: 'Ben', channel: 'keepers', passkey: adminFrame.passkey }));
  await waitUntil(() => messagesB.some(m => m.type === 'channel-access' && m.id === 'persist-enter-ben' && m.joined === true));
  client1.ws.send(JSON.stringify({
    type: 'chat', id: 'persist-msg-1', channel: 'keepers', name: 'Asha', text: 'remember me', server: 'chat-1', }));
  await waitUntil(() => messages1.some(m => m.type === 'chat' && m.id === 'persist-msg-1' && m.seq === 2));
  client1.ws.send(JSON.stringify({ type: 'vote', id: 'persist-msg-1', name: 'Ben', value: 1 }));
  await waitUntil(() => messages1.some(m => m.type === 'vote' && m.votes && m.votes.Ben === 1));
  await broker1.close();
  client1.ws.terminate();
  clientB.ws.terminate();
  assert.ok(fs.existsSync(stateFile), 'state file should have been written');
  const broker2 = createBroker({ port: 0, stateFile, logger: quiet });
  const port2 = await broker2.ready;
  const client2 = await openSocket(port2, { path: '' });
  const messages2 = client2.messages;
  await waitUntil(() => messages2.some(m => m.type === 'hello'));
  try {
    const hello = messages2.find(m => m.type === 'hello');
    assert.strictEqual(hello.seq, 2);
    assert.notStrictEqual(hello.epoch, epoch1, 'restart starts a new broker epoch');
    assert.deepStrictEqual(hello.channels.map(c => c.name), ['keepers']);
    assert.strictEqual(hello.history.length, 1);
    assert.strictEqual(hello.history[0].id, 'persist-msg-1');
    assert.strictEqual(hello.history[0].channel, 'keepers');
    assert.strictEqual(hello.history[0].text, 'remember me');
    assert.deepStrictEqual(hello.history[0].votes, { Ben: 1 });
    // Re-sending a persisted id after restart returns the original message.
    client2.ws.send(JSON.stringify({
      type: 'chat', id: 'persist-msg-1', channel: 'keepers', name: 'Asha', text: 'duplicate', server: 'chat-1', }));
    const replay = await waitUntil(() => messages2.find(m => m.type === 'chat' && m.id === 'persist-msg-1' && m.replay === true), );
    assert.strictEqual(replay.seq, 2);
    assert.strictEqual(replay.text, 'remember me');
    // New messages continue from the persisted sequence number.
    client2.ws.send(JSON.stringify({
      type: 'chat', id: 'persist-msg-2', channel: 'keepers', name: 'Asha', text: 'still here', server: 'chat-1', }));
    const next = await waitUntil(() => messages2.find(m => m.type === 'chat' && m.id === 'persist-msg-2'), );
    assert.strictEqual(next.seq, 3);
  } finally {
    await broker2.close();
    client2.ws.terminate();
    cleanup(dir);
  }
});