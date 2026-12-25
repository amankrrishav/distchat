'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const {
  sleep, waitUntil, createState, cleanup, startCluster, openSocket, authenticate, } = require('./helpers');
const {
  normalizeVectorClock, mergeVectorClocks, tickVectorClock, compareVectorClocks, dominatesVectorClock, } = require('../lib/protocol');

test('vector clock helpers track happens-before, dominance and concurrency', () => {
  assert.deepStrictEqual(normalizeVectorClock({ B: 2, A: 1, bad: 'x', zero: 0, list: [1] }), { A: 1, B: 2 });
  assert.deepStrictEqual(normalizeVectorClock(['nope']), {});
  const asha = { 's-asha': 1 };
  const ben = { 's-ben': 1 };
  assert.strictEqual(compareVectorClocks(asha, ben), 'concurrent');
  assert.strictEqual(compareVectorClocks(asha, asha), 'equal');
  assert.strictEqual(dominatesVectorClock(asha, asha), true);
  assert.strictEqual(dominatesVectorClock(asha, ben), false);
  const merged = mergeVectorClocks(asha, ben);
  assert.deepStrictEqual(merged, { 's-asha': 1, 's-ben': 1 });
  assert.strictEqual(compareVectorClocks(merged, asha), 'after');
  assert.strictEqual(compareVectorClocks(asha, merged), 'before');
  assert.strictEqual(dominatesVectorClock(merged, asha), true);
  const next = tickVectorClock(merged, 's-asha');
  assert.deepStrictEqual(next, { 's-asha': 2, 's-ben': 1 });
  assert.strictEqual(compareVectorClocks(next, asha), 'after');
  assert.strictEqual(compareVectorClocks(ben, next), 'before');
});

test('broker stores vector clocks, rejects stale causal replies and persists vectors', async () => {
  const { dir, stateFile } = createState('distchat-vector-');
  let cluster = await startCluster(stateFile, { single: true });
  let asha;
  let ben;
  try {
    asha = await openSocket(cluster.chatPort);
    ben = await openSocket(cluster.chatPort);
    await Promise.all([authenticate(asha, 'Asha'), authenticate(ben, 'Ben')]);
    asha.ws.send(JSON.stringify({
      type: 'channel', id: 'vc-room-create', channel: 'Clock Room', vc: { 's-asha': 1 }, }));
    await waitUntil(() => ben.messages.some(m => m.type === 'channel' && m.id === 'vc-room-create'));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'clock-room'));
    asha.ws.send(JSON.stringify({ type: 'enter', id: 'enter-vc-asha', channel: 'clock-room' }));
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-vc-ben', channel: 'clock-room', passkey: adminFrame.passkey }));
    await waitUntil(() => asha.messages.some(m => m.type === 'channel-state' && m.channel === 'clock-room')
      && ben.messages.some(m => m.type === 'channel-state' && m.channel === 'clock-room'));
    // Two messages from independent sessions: their vectors are concurrent even
    // though the broker assigns them a total order with seq.
    asha.ws.send(JSON.stringify({
      type: 'chat', id: 'vc-msg-a', text: 'from asha', vc: { 's-asha': 2 }, }));
    await waitUntil(() => ben.messages.some(m => m.type === 'chat' && m.id === 'vc-msg-a' && !m.pending));
    ben.ws.send(JSON.stringify({
      type: 'chat', id: 'vc-msg-b', text: 'from ben', vc: { 's-ben': 1 }, }));
    const msgB = await waitUntil(() => asha.messages.find(m => m.type === 'chat' && m.id === 'vc-msg-b' && !m.pending));
    const msgA = await waitUntil(() => asha.messages.find(m => m.type === 'chat' && m.id === 'vc-msg-a' && !m.pending));
    assert.deepStrictEqual(msgA.vc, { 's-asha': 2 });
    assert.deepStrictEqual(msgB.vc, { 's-ben': 1 });
    assert.ok(msgB.seq > msgA.seq, 'broker still provides a total order');
    assert.strictEqual(compareVectorClocks(msgA.vc, msgB.vc), 'concurrent');
    // Replying to a message the sender's vector has not seen is rejected.
    ben.ws.send(JSON.stringify({
      type: 'chat', id: 'vc-reply-stale', text: 'reply without seeing parent', replyTo: 'vc-msg-a', vc: { 's-ben': 2 }, }));
    const nack = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'vc-reply-stale'));
    assert.match(nack.error, /causal|seen|reply/i);
    await sleep(100);
    assert.ok(!asha.messages.some(m => m.type === 'chat' && m.id === 'vc-reply-stale' && !m.pending));
    // Once the reply's vector dominates the parent's vector, the broker accepts it.
    ben.ws.send(JSON.stringify({
      type: 'chat', id: 'vc-reply-good', text: 'reply after seeing parent', replyTo: 'vc-msg-a', vc: { 's-ben': 3, 's-asha': 2 }, }));
    const good = await waitUntil(() => asha.messages.find(m => m.type === 'chat' && m.id === 'vc-reply-good' && !m.pending));
    assert.strictEqual(good.replyTo, 'vc-msg-a');
    assert.deepStrictEqual(good.vc, { 's-asha': 2, 's-ben': 3 });
    // Mutation events also carry the causal vector through the broker.
    asha.ws.send(JSON.stringify({
      type: 'reaction', id: 'vc-react-01', target: 'vc-msg-a', emoji: '👍', vc: { 's-asha': 3, 's-ben': 1 }, }));
    const reaction = await waitUntil(() => ben.messages.find(m => m.type === 'reaction' && m.id === 'vc-react-01'));
    assert.deepStrictEqual(reaction.vc, { 's-asha': 3, 's-ben': 1 });
    // A client that does not send a vector gets one stamped by its server.
    const cara = await openSocket(cluster.chatPort);
    // Cara joins as a member (the passkey created the membership above) and
    // deliberately sends no vector of her own.
    const caraPasskey = adminFrame.passkey;
    await authenticate(cara, 'Cara');
    cara.ws.send(JSON.stringify({ type: 'enter', id: 'enter-vc-cara', channel: 'clock-room', passkey: caraPasskey }));
    await waitUntil(() => cara.messages.some(m => m.type === 'channel-state' && m.channel === 'clock-room'));
    cara.ws.send(JSON.stringify({ type: 'chat', id: 'vc-msg-cara', text: 'fallback vector' }));
    const caraMsg = await waitUntil(() => asha.messages.find(m => m.type === 'chat' && m.id === 'vc-msg-cara' && !m.pending));
    assert.ok(caraMsg.vc && Object.keys(caraMsg.vc).length > 0);
    assert.strictEqual(caraMsg.vc['s-asha'], 2, 'server merged delivered history into the fallback clock');
    cara.ws.close();
    asha.ws.close();
    ben.ws.close();
    await cluster.close();
    // Graceful broker shutdown flushes the debounced snapshot.
    const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    assert.strictEqual(saved.version, 9);
    assert.deepStrictEqual(saved.history.find(m => m.id === 'vc-msg-a').vc, { 's-asha': 2 });
    assert.deepStrictEqual(saved.history.find(m => m.id === 'vc-msg-b').vc, { 's-ben': 1 });
    assert.deepStrictEqual(saved.history.find(m => m.id === 'vc-reply-good').vc, { 's-asha': 2, 's-ben': 3 });
    assert.deepStrictEqual(saved.events.find(e => e.id === 'vc-react-01').vc, { 's-asha': 3, 's-ben': 1 });
    // Restart from disk: vectors, concurrency and the reply link survive.
    cluster = await startCluster(stateFile, { single: true });
    const back = await openSocket(cluster.chatPort);
    await authenticate(back, 'Asha', { mode: 'login' });
    back.ws.send(JSON.stringify({ type: 'enter', id: 'enter-vc-back', channel: 'clock-room' }));
    const state = await waitUntil(() => back.messages.find(m => m.type === 'channel-state' && m.channel === 'clock-room'));
    const restoredA = state.history.find(m => m.id === 'vc-msg-a');
    const restoredB = state.history.find(m => m.id === 'vc-msg-b');
    const restoredReply = state.history.find(m => m.id === 'vc-reply-good');
    assert.deepStrictEqual(restoredA.vc, { 's-asha': 2 });
    assert.deepStrictEqual(restoredB.vc, { 's-ben': 1 });
    assert.strictEqual(compareVectorClocks(restoredA.vc, restoredB.vc), 'concurrent');
    assert.deepStrictEqual(restoredReply.vc, { 's-asha': 2, 's-ben': 3 });
    assert.strictEqual(restoredReply.replyTo, 'vc-msg-a');
    back.ws.close();
  } finally {
    if (asha) asha.ws.close();
    if (ben) ben.ws.close();
    await cluster.close();
    cleanup(dir);
  }
});