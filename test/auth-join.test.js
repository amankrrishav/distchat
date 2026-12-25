'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const {
  sleep, waitUntil, createState, cleanup, startCluster, openSocket, sendAuth, register, login, latestSocial, } = require('./helpers');

test('accounts: unique case-insensitive usernames, password login, resume/logout and hashed persistence', async () => {
  const { dir, stateFile } = createState('distchat-auth-');
  let cluster = await startCluster(stateFile);
  try {
    const first = await openSocket(cluster.gatewayPort);
    const registered = await register(first, 'Asha', 'correct-horse-1');
    assert.strictEqual(registered.name, 'Asha');
    assert.ok(typeof registered.token === 'string' && registered.token.length >= 32);
    assert.strictEqual(registered.created, true);
    // Same username in another case (or with surrounding spaces) is taken.
    const second = await openSocket(cluster.gatewayPort);
    const taken = await sendAuth(second, { id: 'auth-taken-case-1', mode: 'register', name: 'asha', password: 'another-pass-1' });
    assert.strictEqual(taken.type, 'auth-error');
    assert.strictEqual(taken.code, 'ACCOUNT_TAKEN');
    const takenSpaced = await sendAuth(second, { id: 'auth-taken-case-2', mode: 'register', name: '  ASHA  ', password: 'another-pass-1' });
    assert.strictEqual(takenSpaced.type, 'auth-error');
    assert.strictEqual(takenSpaced.code, 'ACCOUNT_TAKEN');
    // The password is required; the wrong one is rejected, the right one logs in.
    const wrong = await sendAuth(second, { id: 'auth-wrong-pass-1', mode: 'login', name: 'ASHA', password: 'wrong-password' });
    assert.strictEqual(wrong.type, 'auth-error');
    assert.strictEqual(wrong.code, 'BAD_CREDENTIALS');
    const signedIn = await sendAuth(second, { id: 'auth-login-good-1', mode: 'login', name: 'asha', password: 'correct-horse-1' });
    assert.strictEqual(signedIn.type, 'auth-ok');
    assert.strictEqual(signedIn.name, 'Asha', 'server replies with the canonical username');
    assert.notStrictEqual(signedIn.token, registered.token);
    // A session token resumes the account on a fresh connection.
    const third = await openSocket(cluster.gatewayPort);
    third.ws.send(JSON.stringify({ type: 'auth', id: 'auth-resume-001', mode: 'resume', token: registered.token }));
    const resumed = await waitUntil(() => third.messages.find(m => m.type === 'auth-ok' || m.type === 'auth-error'));
    assert.strictEqual(resumed.type, 'auth-ok');
    assert.strictEqual(resumed.resumed, true);
    assert.strictEqual(resumed.name, 'Asha');
    await waitUntil(() => third.messages.find(m => m.type === 'welcome' && m.server));
    // Logout revokes that token; a later resume is refused.
    third.ws.send(JSON.stringify({ type: 'logout', token: registered.token }));
    await sleep(120);
    const fourth = await openSocket(cluster.gatewayPort);
    fourth.ws.send(JSON.stringify({ type: 'auth', id: 'auth-resume-bad', mode: 'resume', token: registered.token }));
    const refused = await waitUntil(() => fourth.messages.find(m => m.type === 'auth-error' && m.id === 'auth-resume-bad'));
    assert.strictEqual(refused.code, 'SESSION_INVALID');
    // Invalid registrations are rejected without creating anything.
    const fifth = await openSocket(cluster.gatewayPort);
    const blank = await sendAuth(fifth, { id: 'auth-blank-name1', mode: 'register', name: '   ', password: 'long-enough-1' });
    assert.strictEqual(blank.code, 'BAD_USERNAME');
    const short = await sendAuth(fifth, { id: 'auth-short-pass1', mode: 'register', name: 'NewUser', password: 'short' });
    assert.strictEqual(short.code, 'BAD_PASSWORD');
    // The old name-only join frame no longer grants access.
    const intruder = await openSocket(cluster.gatewayPort);
    intruder.ws.send(JSON.stringify({ type: 'join', name: 'Asha' }));
    const noJoin = await waitUntil(() => intruder.messages.find(m => m.type === 'auth-error'));
    assert.strictEqual(noJoin.code, 'AUTH_REQUIRED');
    assert.ok(!intruder.messages.some(m => m.type === 'welcome'));
    await cluster.close();
    const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    assert.strictEqual(saved.version, 9);
    assert.strictEqual(saved.accounts.length, 1);
    const account = saved.accounts[0];
    assert.strictEqual(account.name, 'Asha');
    assert.match(account.salt, /^[0-9a-f]{32}$/);
    assert.match(account.hash, /^[0-9a-f]{128}$/);
    assert.ok(!('password' in account));
    assert.ok(!JSON.stringify(saved).includes('correct-horse-1'));
    assert.ok(saved.sessions.length >= 1);
    assert.ok(saved.sessions.every(session => /^[0-9a-f]{64}$/.test(session.tokenHash) && !('token' in session)));
    assert.ok(!JSON.stringify(saved).includes(registered.token));
    // Accounts and sessions survive a broker restart.
    cluster = await startCluster(stateFile);
    const back = await openSocket(cluster.gatewayPort);
    const relogin = await login(back, 'ASHA', 'correct-horse-1');
    assert.strictEqual(relogin.name, 'Asha');
    assert.ok(!relogin.resumed);
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('repeated failed logins are rate limited', async () => {
  const { dir, stateFile } = createState('distchat-auth-lock-');
  const cluster = await startCluster(stateFile);
  try {
    const owner = await openSocket(cluster.gatewayPort);
    await register(owner, 'Asha', 'correct-horse-1');
    for (let i = 0; i < 8; i += 1) {
      const attacker = await openSocket(cluster.gatewayPort);
      const result = await sendAuth(attacker, { mode: 'login', name: 'Asha', password: `wrong-password-${i}` });
      assert.strictEqual(result.type, 'auth-error');
      assert.strictEqual(result.code, 'BAD_CREDENTIALS');
    }
    const blocked = await openSocket(cluster.gatewayPort);
    const result = await sendAuth(blocked, { mode: 'login', name: 'Asha', password: 'correct-horse-1' });
    assert.strictEqual(result.type, 'auth-error');
    assert.strictEqual(result.code, 'RATE_LIMIT');
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('commands are stamped with the authenticated account, not a client-supplied name', async () => {
  const { dir, stateFile } = createState('distchat-auth-stamp-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await openSocket(cluster.gatewayPort);
    const ben = await openSocket(cluster.gatewayPort);
    const cara = await openSocket(cluster.gatewayPort);
    await Promise.all([register(asha, 'Asha'), register(ben, 'Ben'), register(cara, 'Cara')]);
    // Ben claims to be Asha in the frame; the server ignores that field.
    ben.ws.send(JSON.stringify({
      type: 'friend', id: 'forged-friend-01', name: 'Asha', action: 'request', target: 'Cara', }));
    await waitUntil(() => ben.messages.find(m => m.type === 'ack' && m.id === 'forged-friend-01'));
    const benSnapshot = await waitUntil(() => {
      const snapshot = latestSocial(ben);
      return snapshot && snapshot.outgoing.some(request => request.to === 'Cara') ? snapshot : null;
    });
    assert.ok(benSnapshot.outgoing.some(request => request.to === 'Cara'));
    const caraSnapshot = await waitUntil(() => {
      const snapshot = latestSocial(cara);
      return snapshot && snapshot.incoming.some(request => request.from === 'Ben') ? snapshot : null;
    });
    assert.ok(caraSnapshot.incoming.some(request => request.from === 'Ben'));
    const ashaSnapshot = latestSocial(asha);
    assert.ok(!ashaSnapshot || !ashaSnapshot.outgoing.some(request => request.to === 'Cara'));
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('join requests: any signed-in user can ask, only the admin decides, approval adds the member', async () => {
  const { dir, stateFile } = createState('distchat-joinreq-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await openSocket(cluster.gatewayPort);
    const ben = await openSocket(cluster.gatewayPort);
    const cara = await openSocket(cluster.gatewayPort);
    await Promise.all([register(asha, 'Asha'), register(ben, 'Ben'), register(cara, 'Cara')]);
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'create-book-club', channel: 'Book Club' }));
    await waitUntil(() => ben.messages.find(m => m.type === 'channel' && m.channel === 'book-club'));
    await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'book-club'));
    // Ben is not Asha's friend, but can still request to join.
    const benReq = 'join-req-ben-01';
    ben.ws.send(JSON.stringify({ type: 'channel-join-request', id: benReq, channel: 'book-club' }));
    const benPending = await waitUntil(() => {
      const snapshot = latestSocial(ben);
      return snapshot && snapshot.joinRequests.some(request => request.id === benReq) ? snapshot : null;
    });
    assert.deepStrictEqual(benPending.friends, []);
    assert.deepStrictEqual(benPending.memberships, []);
    assert.strictEqual(benPending.joinRequests[0].channel, 'book-club');
    const ashaIncoming = await waitUntil(() => {
      const snapshot = latestSocial(asha);
      const group = snapshot && snapshot.admin.find(entry => entry.channel === 'book-club');
      return group && group.requests.some(request => request.id === benReq && request.name === 'Ben') ? snapshot : null;
    });
    assert.strictEqual(ashaIncoming.admin.find(entry => entry.channel === 'book-club').requests.length, 1);
    // A duplicate request is rejected and does not create a second pending row.
    ben.ws.send(JSON.stringify({ type: 'channel-join-request', id: 'join-req-ben-dup', channel: 'book-club' }));
    const duplicate = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'join-req-ben-dup'));
    assert.strictEqual(duplicate.code, 'ALREADY_REQUESTED');
    assert.strictEqual(latestSocial(asha).admin.find(entry => entry.channel === 'book-club').requests.length, 1);
    // A non-admin cannot approve or decline someone else's request.
    cara.ws.send(JSON.stringify({
      type: 'channel-join-decide', id: 'decide-not-admin', channel: 'book-club', requestId: benReq, approve: true, }));
    const forbidden = await waitUntil(() => cara.messages.find(m => m.type === 'nack' && m.id === 'decide-not-admin'));
    assert.strictEqual(forbidden.code, 'FORBIDDEN');
    assert.ok(!cara.messages.some(m => m.type === 'channel-join-result'));
    // The admin approves: Ben is added as a normal member and gets a targeted result.
    asha.ws.send(JSON.stringify({
      type: 'channel-join-decide', id: 'decide-ben-approve', channel: 'book-club', requestId: benReq, approve: true, }));
    const approved = await waitUntil(() => ben.messages.find(m => m.type === 'channel-join-result' && m.requestId === benReq && m.approved === true));
    assert.strictEqual(approved.channel, 'book-club');
    assert.strictEqual(approved.by, 'Asha');
    assert.ok(!cara.messages.some(m => m.type === 'channel-join-result' && m.requestId === benReq));
    const benJoined = await waitUntil(() => {
      const snapshot = latestSocial(ben);
      return snapshot && snapshot.memberships.some(entry => entry.channel === 'book-club' && entry.role === 'member')
        && snapshot.joinRequests.length === 0 ? snapshot : null;
    });
    assert.ok(benJoined.friends.length === 0);
    const ashaAfter = await waitUntil(() => {
      const snapshot = latestSocial(asha);
      const group = snapshot && snapshot.admin.find(entry => entry.channel === 'book-club');
      const membership = snapshot && snapshot.memberships.find(entry => entry.channel === 'book-club');
      return group && group.requests.length === 0
        && membership && membership.members.some(member => member.name === 'Ben' && member.role === 'member') ? snapshot : null;
    });
    assert.ok(ashaAfter);
    // Approved members enter without a passkey.
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-ben-approved', channel: 'book-club', passkey: '' }));
    const entered = await waitUntil(() => ben.messages.find(m => m.type === 'channel-state' && m.channel === 'book-club'));
    assert.ok(entered);
    // Cara requests and the admin declines; Cara remains outside the group.
    const caraReq = 'join-req-cara-01';
    cara.ws.send(JSON.stringify({ type: 'channel-join-request', id: caraReq, channel: 'book-club' }));
    await waitUntil(() => {
      const snapshot = latestSocial(asha);
      const group = snapshot && snapshot.admin.find(entry => entry.channel === 'book-club');
      return group && group.requests.some(request => request.id === caraReq) ? snapshot : null;
    });
    asha.ws.send(JSON.stringify({
      type: 'channel-join-decide', id: 'decide-cara-no', channel: 'book-club', requestId: caraReq, approve: false, }));
    const declined = await waitUntil(() => cara.messages.find(m =>
      m.type === 'channel-join-result' && m.requestId === caraReq && m.approved === false));
    assert.strictEqual(declined.channel, 'book-club');
    await waitUntil(() => {
      const snapshot = latestSocial(cara);
      return snapshot && snapshot.joinRequests.length === 0 ? snapshot : null;
    });
    await waitUntil(() => {
      const snapshot = latestSocial(asha);
      const group = snapshot && snapshot.admin.find(entry => entry.channel === 'book-club');
      return group && group.requests.length === 0 ? snapshot : null;
    });
    cara.ws.send(JSON.stringify({ type: 'enter', id: 'enter-cara-denied', channel: 'book-club', passkey: '' }));
    const denied = await waitUntil(() => cara.messages.find(m => m.type === 'nack' && m.id === 'enter-cara-denied'));
    assert.strictEqual(denied.code, 'BAD_PASSKEY');
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('join requests persist while the admin is offline, can be cancelled, and passkey joins clear them', async () => {
  const { dir, stateFile } = createState('distchat-joinreq-restart-');
  let cluster = await startCluster(stateFile);
  try {
    const asha = await openSocket(cluster.gatewayPort);
    const ben = await openSocket(cluster.gatewayPort);
    const cara = await openSocket(cluster.gatewayPort);
    await Promise.all([register(asha, 'Asha'), register(ben, 'Ben'), register(cara, 'Cara')]);
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'create-study-hall', channel: 'Study Hall' }));
    await waitUntil(() => ben.messages.find(m => m.type === 'channel' && m.channel === 'study-hall'));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'study-hall'));
    const passkey = adminFrame.passkey;
    const benReq = 'join-req-ben-77';
    const caraReq = 'join-req-cara-77';
    ben.ws.send(JSON.stringify({ type: 'channel-join-request', id: benReq, channel: 'study-hall' }));
    await waitUntil(() => latestSocial(ben)?.joinRequests.some(request => request.id === benReq));
    cara.ws.send(JSON.stringify({ type: 'channel-join-request', id: caraReq, channel: 'study-hall' }));
    await waitUntil(() => {
      const snapshot = latestSocial(cara);
      return snapshot && snapshot.joinRequests.some(request => request.id === caraReq);
    });
    // The admin goes offline; the pending requests stay on the broker.
    asha.ws.close();
    await sleep(100);
    await cluster.close();
    const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    const stored = saved.channels.find(entry => entry.name === 'study-hall');
    assert.deepStrictEqual(stored.joinRequests.map(request => request.user).sort(), ['Ben', 'Cara']);
    cluster = await startCluster(stateFile);
    const asha2 = await openSocket(cluster.gatewayPort);
    const ben2 = await openSocket(cluster.gatewayPort);
    const cara2 = await openSocket(cluster.gatewayPort);
    await Promise.all([login(asha2, 'Asha'), login(ben2, 'Ben'), login(cara2, 'Cara')]);
    const restored = await waitUntil(() => {
      const snapshot = latestSocial(asha2);
      const group = snapshot && snapshot.admin.find(entry => entry.channel === 'study-hall');
      return group && group.requests.length === 2 ? group : null;
    });
    assert.deepStrictEqual(restored.requests.map(request => request.name).sort(), ['Ben', 'Cara']);
    assert.strictEqual(restored.passkey, passkey);
    const benRestored = await waitUntil(() => {
      const snapshot = latestSocial(ben2);
      return snapshot && snapshot.joinRequests.some(request => request.id === benReq) ? snapshot : null;
    });
    assert.strictEqual(benRestored.joinRequests[0].id, benReq);
    // Ben cancels his own pending request.
    ben2.ws.send(JSON.stringify({ type: 'channel-join-cancel', id: benReq, channel: 'study-hall' }));
    await waitUntil(() => ben2.messages.find(m => m.type === 'ack' && m.id === benReq));
    await waitUntil(() => {
      const snapshot = latestSocial(ben2);
      return snapshot && snapshot.joinRequests.length === 0 ? snapshot : null;
    });
    await waitUntil(() => {
      const snapshot = latestSocial(asha2);
      const group = snapshot && snapshot.admin.find(entry => entry.channel === 'study-hall');
      return group && group.requests.length === 1 && group.requests[0].name === 'Cara' ? snapshot : null;
    });
    // Cara joins with the passkey instead; that clears her pending request.
    cara2.ws.send(JSON.stringify({ type: 'enter', id: 'enter-cara-passkey', channel: 'study-hall', passkey }));
    await waitUntil(() => cara2.messages.find(m => m.type === 'channel-state' && m.channel === 'study-hall'));
    const caraAfter = await waitUntil(() => {
      const snapshot = latestSocial(cara2);
      return snapshot && snapshot.joinRequests.length === 0
        && snapshot.memberships.some(entry => entry.channel === 'study-hall' && entry.role === 'member') ? snapshot : null;
    });
    assert.ok(caraAfter);
    await waitUntil(() => {
      const snapshot = latestSocial(asha2);
      const group = snapshot && snapshot.admin.find(entry => entry.channel === 'study-hall');
      return group && group.requests.length === 0 ? snapshot : null;
    });
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});