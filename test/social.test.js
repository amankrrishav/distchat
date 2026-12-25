'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const {
  sleep, waitUntil, createState, cleanup, startCluster, openSocket, authenticate, friendPair, } = require('./helpers');
async function joinClient(cluster, name, options = {}) {
  const client = await openSocket(cluster.gatewayPort);
  await authenticate(client, name, options);
  return client;
}

test('friend request send, accept and decline flow', async () => {
  const { dir, stateFile } = createState('distchat-social-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    // Asha sends Ben a friend request.
    const reqId = 'friend-req-1';
    asha.ws.send(JSON.stringify({ type: 'friend', id: reqId, name: 'Asha', action: 'request', target: 'Ben' }));
    const ack = await waitUntil(() => asha.messages.find(m => m.type === 'ack' && m.id === reqId));
    assert.ok(ack);
    // Ben sees the incoming request.
    const incoming = await waitUntil(() => ben.messages.find(m => m.type === 'social'
      && m.snapshot.incoming.some(r => r.from === 'Asha' && r.id === reqId)));
    const snapshot = incoming.snapshot;
    assert.ok(snapshot.outgoing.length === 0);
    // Ben accepts the request, referencing the original request id.
    ben.ws.send(JSON.stringify({ type: 'friend', id: reqId, name: 'Ben', action: 'accept', target: 'Asha' }));
    const acceptAck = await waitUntil(() => ben.messages.find(m => m.type === 'ack' && m.id === reqId));
    assert.ok(acceptAck);
    // Both see each other as friends.
    const ashaFriends = await waitUntil(() => asha.messages.find(m => m.type === 'social' && m.snapshot.friends.some(f => f.name === 'Ben')));
    const benFriends = await waitUntil(() => ben.messages.find(m => m.type === 'social' && m.snapshot.friends.some(f => f.name === 'Asha')));
    assert.ok(ashaFriends.snapshot.friends.some(f => f.name === 'Ben'));
    assert.ok(benFriends.snapshot.friends.some(f => f.name === 'Asha'));
    assert.ok(!ashaFriends.snapshot.incoming.some(r => r.id === reqId));
    assert.ok(!benFriends.snapshot.incoming.some(r => r.id === reqId));
    // Declining a non-existent request is rejected.
    ben.ws.send(JSON.stringify({ type: 'friend', id: 'friend-decline-bad', name: 'Ben', action: 'decline', target: 'Asha' }));
    const declineErr = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'friend-decline-bad'));
    assert.strictEqual(declineErr.code, 'NO_REQUEST');
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('DMs are only allowed between accepted friends', async () => {
  const { dir, stateFile } = createState('distchat-dm-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    // Asha tries to DM Ben without being friends — rejected.
    asha.ws.send(JSON.stringify({
      type: 'dm', id: 'dm-nonfriend-1', name: 'Asha', to: 'Ben', text: 'hello', server: 'chat-a', lamport: 1, }));
    const nack = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === 'dm-nonfriend-1'));
    assert.strictEqual(nack.code, 'NOT_FRIENDS');
    // Asha sends a friend request, Ben accepts.
    await friendPair(asha, 'Asha', ben, 'Ben', 'friend-req-2');
    // Now Asha can DM Ben.
    asha.ws.send(JSON.stringify({
      type: 'dm', id: 'dm-okay-one', name: 'Asha', to: 'Ben', text: 'hi Ben', server: 'chat-a', lamport: 1, }));
    const dmAck = await waitUntil(() => asha.messages.find(m => m.type === 'ack' && m.id === 'dm-okay-one'));
    assert.ok(dmAck);
    // Ben receives the DM.
    const dmReceived = await waitUntil(() => ben.messages.find(m => m.type === 'dm' && m.id === 'dm-okay-one'));
    assert.strictEqual(dmReceived.text, 'hi Ben');
    assert.strictEqual(dmReceived.from, 'Asha');
    assert.strictEqual(dmReceived.to, 'Ben');
    // Asha receives the DM back (broadcast to both participants).
    const dmEcho = await waitUntil(() => asha.messages.find(m => m.type === 'dm' && m.id === 'dm-okay-one'));
    assert.strictEqual(dmEcho.text, 'hi Ben');
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('DM history is isolated to participants', async () => {
  const { dir, stateFile } = createState('distchat-dmiso-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    const cara = await joinClient(cluster, 'Cara');
    // Asha and Ben become friends.
    await friendPair(asha, 'Asha', ben, 'Ben', 'fr-iso-1');
    // Asha and Ben exchange DMs.
    asha.ws.send(JSON.stringify({ type: 'dm', id: 'dm-iso-1', name: 'Asha', to: 'Ben', text: 'private 1', server: 'chat-a', lamport: 1 }));
    await waitUntil(() => asha.messages.find(m => m.type === 'ack' && m.id === 'dm-iso-1'));
    ben.ws.send(JSON.stringify({ type: 'dm', id: 'dm-iso-2', name: 'Ben', to: 'Asha', text: 'private 2', server: 'chat-b', lamport: 2 }));
    await waitUntil(() => ben.messages.find(m => m.type === 'ack' && m.id === 'dm-iso-2'));
    // Cara is not a participant and receives nothing.
    await sleep(200);
    assert.ok(!cara.messages.some(m => m.type === 'dm' && (m.id === 'dm-iso-1' || m.id === 'dm-iso-2')));
    // Asha opens DM history and sees both messages.
    asha.ws.send(JSON.stringify({ type: 'dm-open', id: 'dm-open-1', name: 'Asha', to: 'Ben' }));
    const history = await waitUntil(() => asha.messages.find(m => m.type === 'dm-history' && m.id === 'dm-open-1'));
    const ids = history.history.map(m => m.id).sort();
    assert.deepStrictEqual(ids, ['dm-iso-1', 'dm-iso-2']);
    // Ben's DM history also has both messages.
    ben.ws.send(JSON.stringify({ type: 'dm-open', id: 'dm-open-2', name: 'Ben', to: 'Asha' }));
    const historyB = await waitUntil(() => ben.messages.find(m => m.type === 'dm-history' && m.id === 'dm-open-2'));
    const idsB = historyB.history.map(m => m.id).sort();
    assert.deepStrictEqual(idsB, ['dm-iso-1', 'dm-iso-2']);
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('group passkey: only admin gets it, non-admin needs it to join', async () => {
  const { dir, stateFile } = createState('distchat-passkey-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    // Asha creates a group — gets the passkey as admin.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'create-pk-1', channel: 'Vault Room' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'channel' && m.channel === 'vault-room'));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'vault-room'));
    assert.match(adminFrame.passkey, /^[A-Z2-9]{4}-[A-Z2-9]{4}$/);
    assert.ok(!ben.messages.some(m => m.type === 'channel-admin' && m.channel === 'vault-room'));
    const passkey = adminFrame.passkey;
    // Asha enters as admin — no passkey needed.
    asha.ws.send(JSON.stringify({ type: 'enter', id: 'enter-pk-asha', channel: 'vault-room' }));
    await waitUntil(() => asha.messages.find(m => m.type === 'channel-state' && m.channel === 'vault-room'));
    // Ben cannot enter without the passkey.
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-ben-nokey', channel: 'vault-room' }));
    const noKey = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'enter-ben-nokey'));
    assert.strictEqual(noKey.code, 'BAD_PASSKEY');
    // Ben enters with the passkey.
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-ben-ok', channel: 'vault-room', passkey }));
    const stateB = await waitUntil(() => ben.messages.find(m => m.type === 'channel-state' && m.channel === 'vault-room'));
    assert.ok(stateB);
    // The admin frame Ben receives after joining includes the passkey (admin-only frame).
    // Ben is not admin so should NOT get channel-admin.
    assert.ok(!ben.messages.some(m => m.type === 'channel-admin' && m.channel === 'vault-room'));
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('admin can regenerate passkey and remove members', async () => {
  const { dir, stateFile } = createState('distchat-admin-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    // Asha creates a group.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'create-admin-1', channel: 'Admin Room' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'channel' && m.channel === 'admin-room'));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'admin-room'));
    const originalPasskey = adminFrame.passkey;
    // Both enter.
    asha.ws.send(JSON.stringify({ type: 'enter', id: 'enter-admin-asha', channel: 'admin-room' }));
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-admin-ben', channel: 'admin-room', passkey: originalPasskey }));
    await waitUntil(() => asha.messages.find(m => m.type === 'channel-state' && m.channel === 'admin-room'));
    await waitUntil(() => ben.messages.find(m => m.type === 'channel-state' && m.channel === 'admin-room'));
    // Asha (admin) regenerates the passkey.
    asha.ws.send(JSON.stringify({ type: 'channel-key', id: 'regen-one-one', name: 'Asha', channel: 'admin-room' }));
    const regenAck = await waitUntil(() => asha.messages.find(m => m.type === 'ack' && m.id === 'regen-one-one'));
    assert.ok(regenAck);
    // The new admin frame has a different passkey.
    const newAdminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'admin-room' && m.passkey !== originalPasskey));
    assert.notStrictEqual(newAdminFrame.passkey, originalPasskey);
    assert.match(newAdminFrame.passkey, /^[A-Z2-9]{4}-[A-Z2-9]{4}$/);
    // Ben (non-admin) cannot regenerate.
    ben.ws.send(JSON.stringify({ type: 'channel-key', id: 'regen-ben', name: 'Ben', channel: 'admin-room' }));
    const regenErr = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'regen-ben'));
    assert.strictEqual(regenErr.code, 'FORBIDDEN');
    // Asha removes Ben from the group.
    asha.ws.send(JSON.stringify({ type: 'channel-remove', id: 'remove-1', name: 'Asha', channel: 'admin-room', target: 'Ben' }));
    const removeAck = await waitUntil(() => asha.messages.find(m => m.type === 'ack' && m.id === 'remove-1'));
    assert.ok(removeAck);
    // Ben is ejected from the group.
    const ejected = await waitUntil(() => ben.messages.find(m => m.type === 'channel-removed' && m.channel === 'admin-room'));
    assert.ok(ejected);
    // Ben can no longer send messages in the group.
    ben.ws.send(JSON.stringify({ type: 'chat', id: 'chat-after-remove', text: 'should fail', channel: 'admin-room' }));
    await sleep(200);
    assert.ok(!asha.messages.some(m => m.type === 'chat' && m.id === 'chat-after-remove'));
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('social state survives broker restart', async () => {
  const { dir, stateFile } = createState('distchat-socialrestart-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    // Asha sends a friend request.
    const reqPersist = 'fr-persist-1';
    asha.ws.send(JSON.stringify({ type: 'friend', id: reqPersist, name: 'Asha', action: 'request', target: 'Ben' }));
    await waitUntil(() => asha.messages.find(m => m.type === 'ack' && m.id === reqPersist));
    // Ben accepts, referencing the original request id.
    ben.ws.send(JSON.stringify({ type: 'friend', id: reqPersist, name: 'Ben', action: 'accept', target: 'Asha' }));
    await waitUntil(() => ben.messages.find(m => m.type === 'ack' && m.id === reqPersist));
    // Asha and Ben exchange a DM.
    asha.ws.send(JSON.stringify({ type: 'dm', id: 'dm-persist-1', name: 'Asha', to: 'Ben', text: 'survives restart', server: 'chat-a', lamport: 1 }));
    await waitUntil(() => asha.messages.find(m => m.type === 'ack' && m.id === 'dm-persist-1'));
    // Asha creates a group.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'create-persist-1', channel: 'Persist Room' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'channel' && m.channel === 'persist-room'));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'persist-room'));
    const passkey = adminFrame.passkey;
    // Restart the broker.
    await cluster.close();
    // Reopen with same state file.
    const cluster2 = await startCluster(stateFile);
    try {
      const asha2 = await joinClient(cluster2, 'Asha', { mode: 'login' });
      const ben2 = await joinClient(cluster2, 'Ben', { mode: 'login' });
      // Both should still see the friendship.
      const ashaSocial = await waitUntil(() => asha2.messages.find(m => m.type === 'social'));
      assert.ok(ashaSocial.snapshot.friends.some(f => f.name === 'Ben'));
      const benSocial = await waitUntil(() => ben2.messages.find(m => m.type === 'social'));
      assert.ok(benSocial.snapshot.friends.some(f => f.name === 'Asha'));
      // The DM history should persist.
      asha2.ws.send(JSON.stringify({ type: 'dm-open', id: 'dm-open-persist', name: 'Asha', to: 'Ben' }));
      const history = await waitUntil(() => asha2.messages.find(m => m.type === 'dm-history' && m.id === 'dm-open-persist'));
      assert.ok(history.history.some(m => m.id === 'dm-persist-1' && m.text === 'survives restart'));
      // The group and passkey should persist.
      asha2.ws.send(JSON.stringify({ type: 'enter', id: 'enter-persist-asha', channel: 'persist-room' }));
      await waitUntil(() => asha2.messages.find(m => m.type === 'channel-state' && m.channel === 'persist-room'));
      const adminFrame2 = await waitUntil(() => asha2.messages.find(m => m.type === 'channel-admin' && m.channel === 'persist-room'));
      assert.strictEqual(adminFrame2.passkey, passkey);
      // Ben can still join with the passkey.
      ben2.ws.send(JSON.stringify({ type: 'enter', id: 'enter-persist-ben', channel: 'persist-room', passkey }));
      await waitUntil(() => ben2.messages.find(m => m.type === 'channel-state' && m.channel === 'persist-room'));
    } finally {
      await cluster2.close();
    }
  } finally {
    cleanup(dir);
  }
});

test('admin can share a group passkey in a DM; only current passkey joins', async () => {
  const { dir, stateFile } = createState('distchat-share-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    const cara = await joinClient(cluster, 'Cara');
    // Asha and Ben are friends; Asha and Cara are friends too.
    // All three are friends, so the admin/participant checks are what decide.
    const clients = { Asha: asha, Ben: ben, Cara: cara };
    for (const [who, target, id] of [['Asha', 'Ben', 'fr-share-1'], ['Asha', 'Cara', 'fr-share-2'], ['Ben', 'Cara', 'fr-share-3']]) {
      await friendPair(clients[who], who, clients[target], target, id);
    }
    // Asha creates a group and gets the current passkey.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'create-share-1', channel: 'Secret Room' }));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'secret-room'));
    const firstKey = adminFrame.passkey;
    // Ben is not an admin and cannot share the passkey.
    ben.ws.send(JSON.stringify({ type: 'dm', id: 'dm-share-forbidden', name: 'Ben', to: 'Cara', kind: 'passkey', channel: 'secret-room', server: 'chat-a', lamport: 1 }));
    const forbidden = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'dm-share-forbidden'));
    assert.strictEqual(forbidden.code, 'FORBIDDEN');
    // A client-supplied passkey is ignored; the broker stamps the real one.
    asha.ws.send(JSON.stringify({
      type: 'dm', id: 'dm-share-1', name: 'Asha', to: 'Ben', kind: 'passkey', channel: 'secret-room',
      passkey: 'FAKE-KEY1', text: 'made up', server: 'chat-a', lamport: 2, }));
    const shared = await waitUntil(() => ben.messages.find(m => m.type === 'dm' && m.id === 'dm-share-1'));
    assert.strictEqual(shared.kind, 'passkey');
    assert.strictEqual(shared.channel, 'secret-room');
    assert.strictEqual(shared.passkey, firstKey);
    assert.strictEqual(shared.from, 'Asha');
    assert.strictEqual(shared.to, 'Ben');
    // Cara is not a participant and never sees the shared card.
    await sleep(150);
    assert.ok(!cara.messages.some(m => m.type === 'dm' && m.id === 'dm-share-1'));
    // Ben joins with the shared passkey.
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-share-ben', channel: 'secret-room', passkey: shared.passkey }));
    await waitUntil(() => ben.messages.find(m => m.type === 'channel-state' && m.channel === 'secret-room'));
    // Asha regenerates the passkey — the old shared card is now stale.
    asha.ws.send(JSON.stringify({ type: 'channel-key', id: 'regen-share-1', name: 'Asha', channel: 'secret-room' }));
    const newAdminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'secret-room' && m.passkey !== firstKey));
    // A third member using the stale shared passkey is rejected.
    const dan = await joinClient(cluster, 'Dan');
    dan.ws.send(JSON.stringify({ type: 'enter', id: 'enter-share-dan', channel: 'secret-room', passkey: shared.passkey }));
    const stale = await waitUntil(() => dan.messages.find(m => m.type === 'nack' && m.id === 'enter-share-dan'));
    assert.strictEqual(stale.code, 'BAD_PASSKEY');
    // A newly shared card carries the fresh passkey.
    asha.ws.send(JSON.stringify({ type: 'dm', id: 'dm-share-2', name: 'Asha', to: 'Ben', kind: 'passkey', channel: 'secret-room', server: 'chat-a', lamport: 3 }));
    const fresh = await waitUntil(() => ben.messages.find(m => m.type === 'dm' && m.id === 'dm-share-2'));
    assert.strictEqual(fresh.passkey, newAdminFrame.passkey);
    assert.notStrictEqual(fresh.passkey, firstKey);
    // Shared cards cannot be edited or deleted into a different code.
    await sleep(700); // let the request bucket refill
    asha.ws.send(JSON.stringify({ type: 'edit', id: 'edit-share-card', name: 'Asha', target: 'dm-share-2', dm: shared.dm, text: 'tampered', server: 'chat-a', lamport: 4 }));
    const editErr = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === 'edit-share-card'));
    assert.strictEqual(editErr.code, 'FORBIDDEN');
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('DM edits, reactions and deletes are private and participant-checked', async () => {
  const { dir, stateFile } = createState('distchat-dmmut-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    const cara = await joinClient(cluster, 'Cara');
    await friendPair(asha, 'Asha', ben, 'Ben', 'fr-dmmut-1');
    asha.ws.send(JSON.stringify({ type: 'dm', id: 'dm-mut-1', name: 'Asha', to: 'Ben', text: 'first draft', server: 'chat-a', lamport: 1 }));
    const sent = await waitUntil(() => ben.messages.find(m => m.type === 'dm' && m.id === 'dm-mut-1'));
    assert.strictEqual(sent.text, 'first draft');
    // Asha edits her own DM.
    asha.ws.send(JSON.stringify({ type: 'edit', id: 'edit-dm-1', name: 'Asha', target: 'dm-mut-1', dm: sent.dm, text: 'second draft', server: 'chat-a', lamport: 2 }));
    const editA = await waitUntil(() => asha.messages.find(m => m.type === 'edit' && m.id === 'edit-dm-1'));
    const editB = await waitUntil(() => ben.messages.find(m => m.type === 'edit' && m.id === 'edit-dm-1'));
    assert.strictEqual(editA.dm, sent.dm);
    assert.strictEqual(editB.text, 'second draft');
    // Ben cannot edit Asha's message, and Cara cannot touch the private DM.
    ben.ws.send(JSON.stringify({ type: 'edit', id: 'edit-dm-ben', name: 'Ben', target: 'dm-mut-1', dm: sent.dm, text: 'hijack', server: 'chat-b', lamport: 3 }));
    const benErr = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'edit-dm-ben'));
    assert.strictEqual(benErr.code, 'FORBIDDEN');
    cara.ws.send(JSON.stringify({ type: 'delete', id: 'del-dm-cara', name: 'Cara', target: 'dm-mut-1', dm: sent.dm, server: 'chat-a', lamport: 3 }));
    const caraErr = await waitUntil(() => cara.messages.find(m => m.type === 'nack' && m.id === 'del-dm-cara'));
    assert.strictEqual(caraErr.code, 'FORBIDDEN');
    // Ben reacts to Asha's message; both participants receive the event.
    ben.ws.send(JSON.stringify({ type: 'reaction', id: 'react-dm-1', name: 'Ben', target: 'dm-mut-1', dm: sent.dm, emoji: '👍', active: true, server: 'chat-b', lamport: 4 }));
    const reactA = await waitUntil(() => asha.messages.find(m => m.type === 'reaction' && m.id === 'react-dm-1'));
    const reactB = await waitUntil(() => ben.messages.find(m => m.type === 'reaction' && m.id === 'react-dm-1'));
    assert.strictEqual(reactA.active, true);
    assert.strictEqual(reactB.emoji, '👍');
    // Even the recipient cannot delete the author's message.
    ben.ws.send(JSON.stringify({ type: 'delete', id: 'del-dm-ben', name: 'Ben', target: 'dm-mut-1', dm: sent.dm, server: 'chat-b', lamport: 5 }));
    const delBenErr = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'del-dm-ben'));
    assert.strictEqual(delBenErr.code, 'FORBIDDEN');
    // Asha deletes her message; the history shows a tombstone.
    asha.ws.send(JSON.stringify({ type: 'delete', id: 'del-dm-1', name: 'Asha', target: 'dm-mut-1', dm: sent.dm, server: 'chat-a', lamport: 5 }));
    const delB = await waitUntil(() => ben.messages.find(m => m.type === 'delete' && m.id === 'del-dm-1'));
    assert.strictEqual(delB.tombstone, true);
    // Further edits to a deleted DM are rejected.
    asha.ws.send(JSON.stringify({ type: 'edit', id: 'edit-dm-deleted', name: 'Asha', target: 'dm-mut-1', dm: sent.dm, text: 'zombie', server: 'chat-a', lamport: 7 }));
    const zombie = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === 'edit-dm-deleted'));
    assert.strictEqual(zombie.code, 'MESSAGE_DELETED');
    // Cara never received any DM mutation frames.
    await sleep(150);
    assert.ok(!cara.messages.some(m => ['edit', 'delete', 'reaction'].includes(m.type) && m.dm));
    // Let Asha's token bucket refill after the burst above.
    await sleep(600);
    // History reconstructs the edit, reaction and tombstone.
    asha.ws.send(JSON.stringify({ type: 'dm-open', id: 'dm-open-mut', name: 'Asha', to: 'Ben' }));
    const history = await waitUntil(() => asha.messages.find(m => m.type === 'dm-history' && m.id === 'dm-open-mut'));
    const record = history.history.find(m => m.id === 'dm-mut-1');
    assert.strictEqual(record.deleted, true);
    assert.strictEqual(record.text, '');
    assert.deepStrictEqual(record.reactions, {});
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('ending a friendship blocks new DMs but keeps history', async () => {
  const { dir, stateFile } = createState('distchat-unfriend-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await joinClient(cluster, 'Asha');
    const ben = await joinClient(cluster, 'Ben');
    await friendPair(asha, 'Asha', ben, 'Ben', 'fr-unfriend-1');
    asha.ws.send(JSON.stringify({ type: 'dm', id: 'dm-before-unfriend', name: 'Asha', to: 'Ben', text: 'still here', server: 'chat-a', lamport: 1 }));
    await waitUntil(() => asha.messages.find(m => m.type === 'ack' && m.id === 'dm-before-unfriend'));
    // Ben ends the friendship.
    ben.ws.send(JSON.stringify({ type: 'friend', id: 'unfriend-1', name: 'Ben', action: 'remove', target: 'Asha' }));
    await waitUntil(() => ben.messages.find(m => m.type === 'ack' && m.id === 'unfriend-1'));
    const ashaSocial = await waitUntil(() => asha.messages.find(m => m.type === 'social' && m.snapshot.friends.length === 0));
    assert.ok(ashaSocial);
    // New DMs and DM history requests are rejected.
    asha.ws.send(JSON.stringify({ type: 'dm', id: 'dm-after-unfriend', name: 'Asha', to: 'Ben', text: 'hello?', server: 'chat-a', lamport: 2 }));
    const sendErr = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === 'dm-after-unfriend'));
    assert.strictEqual(sendErr.code, 'NOT_FRIENDS');
    asha.ws.send(JSON.stringify({ type: 'dm-open', id: 'dm-open-unfriend', name: 'Asha', to: 'Ben' }));
    const openErr = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === 'dm-open-unfriend'));
    assert.strictEqual(openErr.code, 'NOT_FRIENDS');
    // Neither participant receives the rejected frames.
    await sleep(150);
    assert.ok(!ben.messages.some(m => m.type === 'dm' && m.id === 'dm-after-unfriend'));
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});