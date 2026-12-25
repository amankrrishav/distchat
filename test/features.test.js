'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const {
  sleep, waitUntil, createState, cleanup, startCluster, openSocket, authenticate, } = require('./helpers');

test('replies, reactions, pins, edits and deletes are sequenced, replicated and persisted', async () => {
  const { dir, stateFile } = createState('distchat-features-');
  let cluster = await startCluster(stateFile);
  try {
    const asha = await openSocket(cluster.gatewayPort);
    const ben = await openSocket(cluster.gatewayPort);
    await Promise.all([authenticate(asha, 'Asha'), authenticate(ben, 'Ben')]);
    // Start a group and put both clients in it. Asha is the admin; Ben joins
    // with the passkey the broker sent only to her.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'feature-room-create', channel: 'Feature Room' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'channel' && m.channel === 'feature-room'));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'feature-room'));
    asha.ws.send(JSON.stringify({ type: 'enter', id: 'enter-feature-asha', channel: 'feature-room' }));
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-feature-ben', channel: 'feature-room', passkey: adminFrame.passkey }));
    await waitUntil(() => asha.messages.some(m => m.type === 'channel-state' && m.channel === 'feature-room')
      && ben.messages.some(m => m.type === 'channel-state' && m.channel === 'feature-room'));
    // Chat + reply with a causal parent id.
    asha.ws.send(JSON.stringify({ type: 'chat', id: 'feature-msg-1', text: 'original text' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'chat' && m.id === 'feature-msg-1' && !m.pending));
    ben.ws.send(JSON.stringify({ type: 'chat', id: 'feature-msg-2', text: 'a reply', replyTo: 'feature-msg-1' }));
    const reply = await waitUntil(() => asha.messages.find(m => m.type === 'chat' && m.id === 'feature-msg-2' && !m.pending));
    assert.strictEqual(reply.replyTo, 'feature-msg-1');
    assert.ok(reply.seq > 1 && reply.lamport >= 2);
    // A reply to a message that is not available is rejected with a nack.
    asha.ws.send(JSON.stringify({ type: 'chat', id: 'feature-bad-reply', text: 'orphan', replyTo: 'missing-parent-1' }));
    const badReply = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === 'feature-bad-reply'));
    assert.match(badReply.error, /reply/i);
    // Reactions: toggle on, second user adds, first user toggles off again.
    asha.ws.send(JSON.stringify({ type: 'reaction', id: 'feature-react-1', target: 'feature-msg-1', emoji: '👍' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'reaction' && m.id === 'feature-react-1' && m.active === true));
    ben.ws.send(JSON.stringify({ type: 'reaction', id: 'feature-react-2', target: 'feature-msg-1', emoji: '👍' }));
    await waitUntil(() => asha.messages.some(m => m.type === 'reaction' && m.id === 'feature-react-2'));
    // Let Asha's token bucket refill after the sign-in + burst above.
    await sleep(600);
    asha.ws.send(JSON.stringify({ type: 'reaction', id: 'feature-react-3', target: 'feature-msg-1', emoji: '👍' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'reaction' && m.id === 'feature-react-3' && m.active === false));
    // Let Asha's token bucket refill after the burst above.
    await sleep(1300);
    // Pin, then edit (append-only event), then delete (tombstone).
    asha.ws.send(JSON.stringify({ type: 'pin', id: 'feature-pin-1', target: 'feature-msg-1', pinned: true }));
    await waitUntil(() => ben.messages.some(m => m.type === 'pin' && m.id === 'feature-pin-1' && m.pinned === true));
    // Someone else cannot edit Asha's message.
    ben.ws.send(JSON.stringify({ type: 'edit', id: 'feature-edit-forbidden', target: 'feature-msg-1', text: 'hijacked' }));
    const forbidden = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'feature-edit-forbidden'));
    assert.match(forbidden.error, /own messages/i);
    asha.ws.send(JSON.stringify({ type: 'edit', id: 'feature-edit-1', target: 'feature-msg-1', text: 'edited text' }));
    const edited = await waitUntil(() => ben.messages.find(m => m.type === 'edit' && m.id === 'feature-edit-1'));
    assert.strictEqual(edited.text, 'edited text');
    assert.ok(edited.seq > reply.seq);
    // Replaying the same edit event id must not create another sequence number.
    // Wait for the client's token bucket to refill after the burst above.
    await sleep(1600);
    const statsBeforeReplay = await (await fetch(`http://127.0.0.1:${cluster.gatewayPort}/stats`)).json();
    asha.ws.send(JSON.stringify({ type: 'edit', id: 'feature-edit-1', target: 'feature-msg-1', text: 'edited text' }));
    await sleep(150);
    const statsAfterReplay = await (await fetch(`http://127.0.0.1:${cluster.gatewayPort}/stats`)).json();
    assert.strictEqual(statsAfterReplay.broker.seq, statsBeforeReplay.broker.seq);
    assert.strictEqual(ben.messages.filter(m => m.type === 'edit' && m.id === 'feature-edit-1').length, 1);
    asha.ws.send(JSON.stringify({ type: 'delete', id: 'feature-delete-1', target: 'feature-msg-1' }));
    const deleted = await waitUntil(() => ben.messages.find(m => m.type === 'delete' && m.id === 'feature-delete-1'));
    assert.ok(deleted.seq > edited.seq);
    assert.strictEqual(deleted.tombstone, true);
    // Idle status travels client -> replica -> broker -> all clients.
    asha.ws.send(JSON.stringify({ type: 'status', state: 'idle' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'presence' && m.statuses && m.statuses.Asha === 'idle'));
    asha.ws.send(JSON.stringify({ type: 'status', state: 'online' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'presence' && m.statuses && m.statuses.Asha === 'online'));
    asha.ws.close();
    ben.ws.close();
    // Restart the broker from disk: the tombstone, reply link and event log survive.
    await cluster.close();
    const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    const first = saved.history.find(m => m.id === 'feature-msg-1');
    assert.strictEqual(first.deleted, true);
    assert.strictEqual(first.text, '');
    assert.strictEqual(first.pinned, false);
    assert.deepStrictEqual(first.reactions, {});
    assert.strictEqual(first.editedAt > 0, true);
    assert.strictEqual(saved.history.find(m => m.id === 'feature-msg-2').replyTo, 'feature-msg-1');
    assert.deepStrictEqual(saved.events.map(e => e.type), ['channel', 'reaction', 'reaction', 'reaction', 'pin', 'edit', 'delete']);
    cluster = await startCluster(stateFile);
    const next = await openSocket(cluster.gatewayPort);
    await authenticate(next, 'Asha', { mode: 'login' });
    next.ws.send(JSON.stringify({ type: 'enter', id: 'enter-feature-again', channel: 'feature-room' }));
    const state = await waitUntil(() => next.messages.find(m => m.type === 'channel-state' && m.channel === 'feature-room'));
    const restored = state.history.find(m => m.id === 'feature-msg-1');
    assert.strictEqual(restored.deleted, true);
    assert.strictEqual(restored.text, '');
    assert.strictEqual(restored.editSeq, edited.seq);
    assert.strictEqual(restored.deleteSeq, deleted.seq);
    assert.strictEqual(state.history.find(m => m.id === 'feature-msg-2').replyTo, 'feature-msg-1');
    // Sequence numbers continue after the persisted events.
    next.ws.send(JSON.stringify({ type: 'chat', id: 'feature-msg-3', text: 'after restart' }));
    const fresh = await waitUntil(() => next.messages.find(m => m.type === 'chat' && m.id === 'feature-msg-3' && !m.pending));
    assert.ok(fresh.seq > deleted.seq);
    next.ws.close();
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});