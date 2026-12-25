'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const { WebSocket } = require('ws');
const { createBroker } = require('../broker');
const {
  quiet, TEST_PASSWORD, sleep, waitUntil, nextId, createState, cleanup, startCluster,
  openSocket, sendAuth, register, login, registerDirect, waitSocial, enterGroup, createGroup, waitAdmin, friendRequest, friendAccept, sendChat,
} = require('./helpers');

test('member leave removes membership; admin leave promotes oldest joiner and rotates the passkey', async () => {
  const { dir, stateFile } = createState('distchat-leave-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await openSocket(cluster.gatewayPort);
    const ben = await openSocket(cluster.gatewayPort);
    const cara = await openSocket(cluster.gatewayPort);
    const dan = await openSocket(cluster.gatewayPort);
    await Promise.all([register(asha, 'Asha'), register(ben, 'Ben'), register(cara, 'Cara'), register(dan, 'Dan')]);
    await createGroup(asha, 'leave-room', [ben, cara, dan]);
    const firstAdmin = await waitAdmin(asha, 'leave-room');
    const firstPasskey = firstAdmin.passkey;
    assert.strictEqual(firstAdmin.members[0].role, 'admin');
    for (const client of [asha, ben, cara]) {
      const entered = await enterGroup(client, 'leave-room', client === asha ? '' : firstPasskey);
      assert.strictEqual(entered.type, 'channel-state');
    }
    // Ben joined before Cara; both are normal members right now.
    await waitAdmin(asha, 'leave-room', frame => frame.members.length === 3);
    // Non-admin leaves: membership is removed for real, passkey stays put.
    const benLeave = nextId('leave');
    ben.ws.send(JSON.stringify({ type: 'channel-leave', id: benLeave, channel: 'leave-room' }));
    const benLeft = await waitUntil(() => ben.messages.find(m => m.type === 'channel-left' && m.channel === 'leave-room'), 6000, 'ben channel-left');
    assert.strictEqual(benLeft.deleted, false);
    assert.strictEqual(benLeft.successor, null);
    await waitUntil(() => ben.messages.some(m => m.type === 'ack' && m.id === benLeave), 6000, 'ben leave ack');
    const afterBen = await waitSocial(ben, s => !s.memberships.some(e => e.channel === 'leave-room'), 'ben membership removed');
    assert.ok(!afterBen.memberships.some(e => e.channel === 'leave-room'));
    const ashaAfterBen = await waitAdmin(asha, 'leave-room', frame => frame.members.length === 2 && !frame.members.some(m => m.name === 'Ben'));
    assert.strictEqual(ashaAfterBen.passkey, firstPasskey, 'non-admin leave must not rotate the passkey');
    assert.deepStrictEqual(ashaAfterBen.members.map(m => m.name), ['Asha', 'Cara']);
    // Ben's live session was detached: the server will not accept a chat
    // without a group, and the broker refuses the old group without a passkey.
    ben.ws.send(JSON.stringify({ type: 'chat', id: nextId('ben-after-leave'), text: 'still here?' }));
    const detached = await waitUntil(() => ben.messages.find(m => m.type === 'error' && m.code === 'BAD_CHANNEL'), 6000, 'detached chat error');
    assert.ok(detached);
    const benEnterId = nextId('enter');
    ben.ws.send(JSON.stringify({ type: 'enter', id: benEnterId, channel: 'leave-room', passkey: '' }));
    const benDenied = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === benEnterId), 6000, 'non-member enter denied');
    assert.strictEqual(benDenied.code, 'BAD_PASSKEY');
    // Admin leaves with one member remaining: the remaining member becomes
    // admin, receives the new passkey, and the old passkey stops working.
    const ashaLeave = nextId('leave');
    asha.ws.send(JSON.stringify({ type: 'channel-leave', id: ashaLeave, channel: 'leave-room' }));
    const ashaLeft = await waitUntil(() => asha.messages.find(m => m.type === 'channel-left' && m.channel === 'leave-room'), 6000, 'asha channel-left');
    assert.strictEqual(ashaLeft.deleted, false);
    assert.strictEqual(ashaLeft.successor, 'Cara');
    const caraAdmin = await waitAdmin(cara, 'leave-room', frame => frame.passkey !== firstPasskey && frame.members.some(m => m.name === 'Cara' && m.role === 'admin'), 'cara promoted');
    assert.notStrictEqual(caraAdmin.passkey, firstPasskey);
    assert.deepStrictEqual(caraAdmin.members.map(m => m.name), ['Cara']);
    const caraSocial = await waitSocial(cara, s => s.memberships.some(e => e.channel === 'leave-room' && e.role === 'admin'), 'cara social admin');
    const caraMembership = caraSocial.memberships.find(e => e.channel === 'leave-room');
    assert.strictEqual(caraMembership.role, 'admin');
    assert.deepStrictEqual(caraMembership.members.map(m => m.name), ['Cara']);
    const ashaEnterId = nextId('enter');
    asha.ws.send(JSON.stringify({ type: 'enter', id: ashaEnterId, channel: 'leave-room', passkey: firstPasskey }));
    const oldKey = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === ashaEnterId), 6000, 'old passkey rejected');
    assert.strictEqual(oldKey.code, 'BAD_PASSKEY');
    await sleep(350);
    const danEnter = await enterGroup(dan, 'leave-room', caraAdmin.passkey);
    assert.strictEqual(danEnter.type, 'channel-state');
    assert.ok(cluster.broker.channels.some(entry => entry.name === 'leave-room'));
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('last member leaving deletes the group, purges history and requests, and frees the name', async () => {
  const { dir, stateFile } = createState('distchat-last-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await openSocket(cluster.gatewayPort);
    const ben = await openSocket(cluster.gatewayPort);
    await Promise.all([register(asha, 'Asha'), register(ben, 'Ben')]);
    await createGroup(asha, 'last-room', [ben]);
    const admin = await waitAdmin(asha, 'last-room');
    const oldPasskey = admin.passkey;
    const entered = await enterGroup(asha, 'last-room');
    assert.strictEqual(entered.type, 'channel-state');
    const msgId = await sendChat(asha, 'burn after leaving', 'last-msg-1');
    // Add a vote, a pin and a reaction so the purge covers all group state.
    asha.ws.send(JSON.stringify({ type: 'reaction', id: nextId('react'), target: msgId, emoji: '👍' }));
    await waitUntil(() => asha.messages.some(m => m.type === 'reaction' && m.target === msgId), 6000, 'reaction');
    asha.ws.send(JSON.stringify({ type: 'pin', id: nextId('pin'), target: msgId, pinned: true }));
    await waitUntil(() => asha.messages.some(m => m.type === 'pin' && m.target === msgId && m.pinned === true), 6000, 'pin');
    await sleep(600);
    asha.ws.send(JSON.stringify({ type: 'vote', id: msgId, value: 1 }));
    await waitUntil(() => asha.messages.some(m => m.type === 'vote' && m.id === msgId && m.votes && m.votes.Asha === 1), 6000, 'vote');
    // Ben has a pending join request; it must be purged along with the group.
    const requestId = nextId('join-request');
    ben.ws.send(JSON.stringify({ type: 'channel-join-request', id: requestId, channel: 'last-room' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'ack' && m.id === requestId), 6000, 'join request ack');
    await waitSocial(ben, s => s.joinRequests.some(r => r.channel === 'last-room'), 'pending request in social');
    await sleep(600);
    const leaveId = nextId('leave');
    asha.ws.send(JSON.stringify({ type: 'channel-leave', id: leaveId, channel: 'last-room' }));
    const left = await waitUntil(() => asha.messages.find(m => m.type === 'channel-left' && m.channel === 'last-room'), 6000, 'last channel-left');
    assert.strictEqual(left.deleted, true);
    assert.strictEqual(left.successor, null);
    await waitUntil(() => asha.messages.some(m => m.type === 'channel-deleted' && m.channel === 'last-room'), 6000, 'asha channel-deleted');
    await waitUntil(() => ben.messages.some(m => m.type === 'channel-deleted' && m.channel === 'last-room'), 6000, 'ben channel-deleted');
    await waitUntil(() => asha.messages.some(m => m.type === 'ack' && m.id === leaveId), 6000, 'leave ack');
    await waitSocial(ben, s => !s.joinRequests.some(r => r.channel === 'last-room'), 'pending request cleared');
    assert.ok(!cluster.broker.channels.some(entry => entry.name === 'last-room'));
    assert.ok(!cluster.broker.history.some(item => item.channel === 'last-room'));
    // The name is reusable, and the recreated group starts with fresh history.
    await sleep(400);
    await createGroup(ben, 'last-room', [asha]);
    const freshAdmin = await waitAdmin(ben, 'last-room');
    assert.notStrictEqual(freshAdmin.passkey, oldPasskey);
    const freshEnter = await enterGroup(ben, 'last-room');
    assert.strictEqual(freshEnter.type, 'channel-state');
    assert.ok(!ben.messages.some(m => m.type === 'chat' && m.id === msgId && m.channel === 'last-room'), 'old message must not be replayed to the recreation');
    assert.ok(!cluster.broker.history.some(item => item.id === msgId));
    // The old group's passkey cannot open the recreated group.
    const staleId = nextId('enter');
    asha.ws.send(JSON.stringify({ type: 'enter', id: staleId, channel: 'last-room', passkey: oldPasskey }));
    const stale = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === staleId), 6000, 'stale passkey rejected');
    assert.strictEqual(stale.code, 'BAD_PASSKEY');
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('account deletion requires the password, propagates removals, purges DMs and retires the username', async () => {
  const { dir, stateFile } = createState('distchat-account-delete-');
  let cluster = await startCluster(stateFile);
  try {
    const asha = await openSocket(cluster.gatewayPort);
    const ashaSecond = await openSocket(cluster.gatewayPort);
    const ben = await openSocket(cluster.gatewayPort);
    const cara = await openSocket(cluster.gatewayPort);
    const dan = await openSocket(cluster.gatewayPort);
    await Promise.all([register(asha, 'Asha'), register(ben, 'Ben'), register(cara, 'Cara'), register(dan, 'Dan')]);
    await login(ashaSecond, 'Asha');
    assert.notStrictEqual(asha.token, ashaSecond.token);
    // alpha: Asha is admin with Ben and Cara. Her message must remain for them.
    await createGroup(asha, 'alpha', [ben, cara, dan, ashaSecond]);
    const alphaAdmin = await waitAdmin(asha, 'alpha');
    const oldAlphaPasskey = alphaAdmin.passkey;
    assert.strictEqual((await enterGroup(asha, 'alpha')).type, 'channel-state');
    await enterGroup(ben, 'alpha', oldAlphaPasskey);
    await enterGroup(cara, 'alpha', oldAlphaPasskey);
    await waitAdmin(asha, 'alpha', frame => frame.members.length === 3);
    const ashaGroupMessage = await sendChat(asha, 'authored by Asha, kept for the group', 'alpha-msg-1');
    // beta: Asha is the sole member. It must be deleted and purged.
    await createGroup(ashaSecond, 'beta', [ben, cara, dan, asha]);
    const betaAdmin = await waitAdmin(ashaSecond, 'beta');
    const oldBetaPasskey = betaAdmin.passkey;
    assert.strictEqual((await enterGroup(ashaSecond, 'beta')).type, 'channel-state');
    const betaMessage = await sendChat(ashaSecond, 'beta history must disappear', 'beta-msg-1');
    await sleep(650);
    ashaSecond.ws.send(JSON.stringify({ type: 'reaction', id: nextId('react'), target: betaMessage, emoji: '👍' }));
    await waitUntil(() => ashaSecond.messages.some(m => m.type === 'reaction' && m.target === betaMessage), 6000, 'beta reaction');
    ashaSecond.ws.send(JSON.stringify({ type: 'pin', id: nextId('pin'), target: betaMessage, pinned: true }));
    await waitUntil(() => ashaSecond.messages.some(m => m.type === 'pin' && m.target === betaMessage && m.pinned === true), 6000, 'beta pin');
    const betaRequestId = nextId('join-request');
    dan.ws.send(JSON.stringify({ type: 'channel-join-request', id: betaRequestId, channel: 'beta' }));
    await waitUntil(() => dan.messages.some(m => m.type === 'ack' && m.id === betaRequestId), 6000, 'beta join request ack');
    await waitSocial(dan, s => s.joinRequests.some(r => r.channel === 'beta'), 'dan pending beta request');
    await waitSocial(ashaSecond, s => s.admin.some(g => g.channel === 'beta' && g.requests.some(r => r.name === 'Dan')), 'ashaSecond sees beta request');
    // gamma: Ben is admin and Asha is only a normal member. Ben keeps the group.
    await sleep(400);
    await createGroup(ben, 'gamma', [asha, ashaSecond, cara, dan]);
    const gammaAdmin = await waitAdmin(ben, 'gamma');
    assert.strictEqual((await enterGroup(ben, 'gamma')).type, 'channel-state');
    await sleep(400);
    assert.strictEqual((await enterGroup(ashaSecond, 'gamma', gammaAdmin.passkey)).type, 'channel-state');
    const gammaMessage = await sendChat(ben, 'gamma stays with Ben', 'gamma-msg-1');
    // delta: Dan is admin and Asha has a pending join request. It must be removed.
    await sleep(500);
    await createGroup(dan, 'delta', [asha, ashaSecond, ben, cara]);
    await waitAdmin(dan, 'delta');
    await sleep(450);
    const deltaRequestId = nextId('join-request');
    ashaSecond.ws.send(JSON.stringify({ type: 'channel-join-request', id: deltaRequestId, channel: 'delta' }));
    await waitUntil(() => ashaSecond.messages.some(m => m.type === 'ack' && m.id === deltaRequestId), 6000, 'delta join request ack');
    await waitSocial(ashaSecond, s => s.joinRequests.some(r => r.channel === 'delta'), 'asha pending delta request');
    await waitSocial(dan, s => s.admin.some(g => g.channel === 'delta' && g.requests.some(r => r.name === 'Asha')), 'dan sees delta request');
    // Friendships and DMs: Asha and Ben are friends with a private message;
    // Cara has a pending request to Asha.
    await sleep(600);
    const benFriendRequest = await friendRequest(ben, 'Asha');
    await waitSocial(asha, s => s.incoming.some(r => r.from === 'Ben'), 'asha incoming Ben');
    await friendAccept(asha, 'Ben', benFriendRequest);
    await waitSocial(ben, s => s.friends.some(f => f.name === 'Asha'), 'ben friend Asha');
    await friendRequest(cara, 'Asha');
    await waitSocial(asha, s => s.incoming.some(r => r.from === 'Cara'), 'asha incoming Cara');
    await sleep(500);
    const dmId = nextId('dm');
    ben.ws.send(JSON.stringify({ type: 'dm', id: dmId, to: 'Asha', text: 'asha-dm-secret' }));
    await waitUntil(() => asha.messages.some(m => m.type === 'dm' && m.id === dmId && m.text === 'asha-dm-secret'), 6000, 'private dm delivered');
    // Deletion needs the current password: a wrong one changes nothing.
    await sleep(650);
    const wrongId = nextId('account-delete');
    asha.ws.send(JSON.stringify({ type: 'account-delete', id: wrongId, password: 'not-the-password' }));
    const rejected = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === wrongId), 6000, 'wrong password nack');
    assert.strictEqual(rejected.code, 'BAD_CREDENTIALS');
    assert.ok(cluster.broker.channels.some(entry => entry.name === 'alpha'));
    assert.ok(!asha.messages.some(m => m.type === 'account-deleted'));
    assert.strictEqual(asha.ws.readyState, WebSocket.OPEN);
    await sleep(650);
    const deleteId = nextId('account-delete');
    asha.ws.send(JSON.stringify({ type: 'account-delete', id: deleteId, password: TEST_PASSWORD }));
    // Every live session of the deleted account is told and closed.
    await waitUntil(() => asha.messages.some(m => m.type === 'account-deleted' && m.name === 'Asha'), 6000, 'asha account-deleted');
    await waitUntil(() => ashaSecond.messages.some(m => m.type === 'account-deleted' && m.name === 'Asha'), 6000, 'ashaSecond account-deleted');
    await waitUntil(() => asha.ws.readyState === WebSocket.CLOSED && ashaSecond.ws.readyState === WebSocket.CLOSED, 6000, 'asha sockets closed');
    // Friends and pending contacts get an explicit notice before their final snapshot.
    await waitUntil(() => ben.messages.some(m => m.type === 'account-deleted-contact' && m.name === 'Asha'), 6000, 'ben contact notice');
    await waitUntil(() => cara.messages.some(m => m.type === 'account-deleted-contact' && m.name === 'Asha'), 6000, 'cara contact notice');
    // alpha: Asha's admin role passes to Ben (oldest joiner), passkey rotates,
    // and the history she authored remains.
    const benSocial = await waitSocial(ben, s => !s.friends.some(f => f.name === 'Asha')
      && s.memberships.some(e => e.channel === 'alpha' && e.role === 'admin'), 'ben final social');
    assert.ok(!benSocial.friends.some(f => f.name === 'Asha'));
    const benAlpha = benSocial.memberships.find(e => e.channel === 'alpha');
    assert.strictEqual(benAlpha.role, 'admin');
    assert.deepStrictEqual(benAlpha.members.map(m => m.name), ['Ben', 'Cara']);
    assert.deepStrictEqual(benAlpha.members.map(m => m.role), ['admin', 'member']);
    assert.ok(!benSocial.memberships.some(e => e.channel === 'beta'));
    assert.ok(!benSocial.memberships.some(e => e.channel === 'gamma' && e.role !== 'admin'));
    const benAlphaAdmin = await waitAdmin(ben, 'alpha', frame => frame.passkey !== oldAlphaPasskey && frame.members.some(m => m.name === 'Ben' && m.role === 'admin'));
    assert.deepStrictEqual(benAlphaAdmin.members.map(m => m.name), ['Ben', 'Cara']);
    assert.notStrictEqual(benAlphaAdmin.passkey, oldAlphaPasskey);
    const caraSocial = await waitSocial(cara, s => {
      const alpha = s.memberships.find(e => e.channel === 'alpha');
      return alpha && alpha.role === 'member' && alpha.members.some(m => m.name === 'Ben' && m.role === 'admin');
    }, 'cara final social');
    const caraAlpha = caraSocial.memberships.find(e => e.channel === 'alpha');
    assert.strictEqual(caraAlpha.role, 'member');
    assert.deepStrictEqual(caraAlpha.members.map(m => m.name), ['Ben', 'Cara']);
    assert.ok(caraSocial.incoming.length === 0 || !caraSocial.incoming.some(r => r.from === 'Asha'));
    // beta: deleted + purged, and everyone sees channel-deleted.
    await waitUntil(() => ben.messages.some(m => m.type === 'channel-deleted' && m.channel === 'beta'), 6000, 'ben beta deleted');
    await waitUntil(() => cara.messages.some(m => m.type === 'channel-deleted' && m.channel === 'beta'), 6000, 'cara beta deleted');
    assert.ok(!cluster.broker.channels.some(entry => entry.name === 'beta'));
    assert.ok(!cluster.broker.history.some(item => item.channel === 'beta'));
    assert.ok(!cluster.broker.history.some(item => item.id === betaMessage));
    // delta: Asha's pending request is gone from Dan's admin view.
    const danSocial = await waitSocial(dan, s => !s.joinRequests.some(r => r.channel === 'beta')
      && s.admin.some(g => g.channel === 'delta' && !g.requests.some(r => r.name === 'Asha')), 'dan social after cleanup');
    assert.ok(!danSocial.joinRequests.some(r => r.channel === 'beta'));
    assert.deepStrictEqual(danSocial.admin.find(g => g.channel === 'delta').requests, []);
    // gamma: only Asha's normal membership was removed; Ben's group and his
    // own message remain. Asha's own alpha/gamma history is preserved or not
    // according to authorship, and DMs/friendships involving her are purged.
    assert.ok(cluster.broker.history.some(item => item.id === ashaGroupMessage && item.name === 'Asha'));
    assert.ok(cluster.broker.history.some(item => item.id === gammaMessage && item.name === 'Ben'));
    assert.ok(!cluster.broker.history.some(item => item.channel === 'gamma' && item.name === 'Asha'));
    assert.strictEqual(cluster.broker.dms.filter(dm => dm.from.toLowerCase() === 'asha' || dm.to.toLowerCase() === 'asha').length, 0);
    assert.ok(!cluster.broker.friends.some(f => f.a.toLowerCase() === 'asha' || f.b.toLowerCase() === 'asha'));
    const gammaSocial = await waitSocial(ben, s => {
      const gamma = s.memberships.find(e => e.channel === 'gamma');
      return gamma && gamma.members.length === 1 && gamma.members[0].name === 'Ben';
    }, 'gamma only Ben');
    assert.strictEqual(gammaSocial.memberships.find(e => e.channel === 'gamma').role, 'admin');
    // The old shared alpha passkey is dead after succession; the new one works.
    await sleep(500);
    const oldAlphaEnter = nextId('enter');
    dan.ws.send(JSON.stringify({ type: 'enter', id: oldAlphaEnter, channel: 'alpha', passkey: oldAlphaPasskey }));
    const oldAlphaAttempt = await waitUntil(() => dan.messages.find(m => m.type === 'nack' && m.id === oldAlphaEnter), 6000, 'old alpha passkey rejected');
    assert.strictEqual(oldAlphaAttempt.code, 'BAD_PASSKEY');
    await sleep(350);
    assert.strictEqual((await enterGroup(dan, 'alpha', benAlphaAdmin.passkey)).type, 'channel-state');
    // The beta name is reusable and starts with fresh history.
    const eve = await openSocket(cluster.gatewayPort);
    await register(eve, 'Eve');
    await createGroup(eve, 'beta', [ben]);
    const eveBetaAdmin = await waitAdmin(eve, 'beta');
    assert.notStrictEqual(eveBetaAdmin.passkey, oldBetaPasskey);
    const eveBetaEnter = await enterGroup(eve, 'beta');
    assert.strictEqual(eveBetaEnter.type, 'channel-state');
    assert.ok(!eveBetaEnter.history.some(item => item.id === betaMessage));
    assert.ok(!eve.messages.some(m => m.type === 'chat' && m.id === betaMessage));
    // Immediate tombstone checks: the username cannot log in, resume, or register.
    const probe = await openSocket(cluster.gatewayPort);
    const registerAgain = await sendAuth(probe, { mode: 'register', name: 'asha', password: 'another-password' });
    assert.strictEqual(registerAgain.code, 'ACCOUNT_TAKEN');
    const loginAgain = await sendAuth(probe, { mode: 'login', name: 'ASHA', password: TEST_PASSWORD });
    assert.strictEqual(loginAgain.code, 'BAD_CREDENTIALS');
    const resumeAgain = await sendAuth(probe, { mode: 'resume', token: asha.token });
    assert.strictEqual(resumeAgain.code, 'SESSION_INVALID');
    // Persist and restart: tombstone, successor admin, rotated passkey, and
    // remaining group history survive; DM/friendship state does not.
    await cluster.close();
    const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    assert.strictEqual(saved.version, 9);
    assert.ok(saved.retiredUsernames.some(entry => entry.key === 'asha'));
    assert.ok(!saved.accounts.some(account => account.key === 'asha'));
    assert.ok(!saved.friends.some(friend => friend.a.toLowerCase() === 'asha' || friend.b.toLowerCase() === 'asha'));
    assert.strictEqual((saved.dms || []).filter(dm => dm.from.toLowerCase() === 'asha' || dm.to.toLowerCase() === 'asha').length, 0);
    const savedAlpha = saved.channels.find(entry => entry.name === 'alpha');
    assert.strictEqual(savedAlpha.admin, 'Ben');
    assert.strictEqual(savedAlpha.passkey, benAlphaAdmin.passkey);
    assert.ok(!saved.history.some(item => item.id === betaMessage));
    assert.ok(saved.history.some(item => item.id === ashaGroupMessage && item.name === 'Asha'));
    cluster = await startCluster(stateFile);
    const afterRestart = await openSocket(cluster.gatewayPort);
    const registerAfterRestart = await sendAuth(afterRestart, { mode: 'register', name: 'Asha', password: 'brand-new-password' });
    assert.strictEqual(registerAfterRestart.code, 'ACCOUNT_TAKEN');
    const loginAfterRestart = await sendAuth(afterRestart, { mode: 'login', name: 'asha', password: TEST_PASSWORD });
    assert.strictEqual(loginAfterRestart.code, 'BAD_CREDENTIALS');
    const benAgain = await openSocket(cluster.gatewayPort);
    await login(benAgain, 'Ben');
    const restoredSocial = await waitSocial(benAgain, s => s.memberships.some(e => e.channel === 'alpha' && e.role === 'admin'), 'restored ben admin social');
    assert.strictEqual(restoredSocial.memberships.find(e => e.channel === 'alpha').role, 'admin');
    const restoredEnter = await enterGroup(benAgain, 'alpha');
    assert.strictEqual(restoredEnter.type, 'channel-state');
    assert.ok(restoredEnter.history.some(item => item.id === ashaGroupMessage && item.name === 'Asha'));
  } finally {
    if (cluster) await cluster.close();
    cleanup(dir);
  }
});

test('broker rejects stale non-member chat, votes, edits, deletes, reactions, pins and typing', async () => {
  const broker = createBroker({ port: 0, logger: quiet });
  const port = await broker.ready;
  const asha = await openSocket(port, { path: '' });
  const ben = await openSocket(port, { path: '' });
  try {
    await Promise.all([registerDirect(asha, 'Asha'), registerDirect(ben, 'Ben')]);
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'guard-room-create', channel: 'Guard Room', createdBy: 'Asha', server: 'chat-1' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'channel' && m.channel === 'guard-room'), 6000, 'guard room directory');
    const admin = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'guard-room'), 6000, 'guard admin');
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'guard-room-enter-ben', name: 'Ben', channel: 'guard-room', passkey: admin.passkey }));
    await waitUntil(() => ben.messages.some(m => m.type === 'channel-access' && m.id === 'guard-room-enter-ben' && m.joined === true), 6000, 'ben joined guard');
    asha.ws.send(JSON.stringify({ type: 'chat', id: 'guard-msg-1', channel: 'guard-room', name: 'Asha', text: 'members only', server: 'chat-1' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'chat' && m.id === 'guard-msg-1'), 6000, 'guard message');
    // Ben leaves, then reuses the same broker socket while it is stale as a non-member.
    ben.ws.send(JSON.stringify({ type: 'channel-leave', id: 'guard-leave-1', name: 'Ben', channel: 'guard-room' }));
    await waitUntil(() => ben.messages.some(m => m.type === 'action-ok' && m.id === 'guard-leave-1'), 6000, 'guard leave ack');
    const historyBefore = broker.history.filter(item => item.channel === 'guard-room').length;
    const ashaChatsBefore = asha.messages.filter(m => m.type === 'chat' && m.channel === 'guard-room').length;
    function rejectAfter(action) {
      const start = ben.messages.length;
      action();
      return waitUntil(() => ben.messages.slice(start).find(m => m.type === 'error'), 6000, 'broker rejection');
    }
    const chatReject = await rejectAfter(() => ben.ws.send(JSON.stringify({
      type: 'chat', id: 'guard-chat-2', channel: 'guard-room', name: 'Ben', text: 'stale write', server: 'chat-1', })));
    assert.strictEqual(chatReject.code, 'FORBIDDEN');
    assert.strictEqual(chatReject.id, 'guard-chat-2');
    for (const frame of [
      { type: 'reaction', id: 'guard-react-2', target: 'guard-msg-1', emoji: '👍', channel: 'guard-room', name: 'Ben', server: 'chat-1' },
      { type: 'pin', id: 'guard-pin-2', target: 'guard-msg-1', pinned: true, channel: 'guard-room', name: 'Ben', server: 'chat-1' },
      { type: 'edit', id: 'guard-edit-2', target: 'guard-msg-1', text: 'rewritten', channel: 'guard-room', name: 'Ben', server: 'chat-1' },
      { type: 'delete', id: 'guard-delete-2', target: 'guard-msg-1', channel: 'guard-room', name: 'Ben', server: 'chat-1' }, ]) {
      const rejected = await rejectAfter(() => ben.ws.send(JSON.stringify(frame)));
      assert.strictEqual(rejected.code, 'FORBIDDEN', `${frame.type} must be rejected for a non-member`);
      assert.strictEqual(rejected.id, frame.id);
    }
    const voteReject = await rejectAfter(() => ben.ws.send(JSON.stringify({ type: 'vote', id: 'guard-msg-1', name: 'Ben', value: 1 })));
    assert.strictEqual(voteReject.code, 'FORBIDDEN');
    // Typing is silently dropped for non-members: no typing frame reaches members.
    ben.ws.send(JSON.stringify({ type: 'typing', name: 'Ben', channel: 'guard-room' }));
    await sleep(150);
    assert.ok(!asha.messages.some(m => m.type === 'typing' && m.name === 'Ben'));
    assert.strictEqual(broker.history.filter(item => item.channel === 'guard-room').length, historyBefore);
    assert.strictEqual(asha.messages.filter(m => m.type === 'chat' && m.channel === 'guard-room').length, ashaChatsBefore);
    const original = broker.history.find(item => item.id === 'guard-msg-1');
    assert.strictEqual(original.text, 'members only');
    assert.ok(!original.deleted);
    assert.ok(!original.pinned);
    assert.deepStrictEqual(original.reactions || {}, {});
    assert.deepStrictEqual(original.votes || {}, {});
  } finally {
    asha.ws.terminate();
    ben.ws.terminate();
    await broker.close();
  }
});