'use strict';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const {
  sleep, waitUntil, createState, cleanup, startCluster, openSocket, authenticate, enterGroup, } = require('./helpers');
async function connectClient(port, name, channel, passkey = '', options = {}) {
  const client = await openSocket(port);
  await authenticate(client, name, options);
  if (channel) {
    const state = await enterGroup(client, channel, passkey);
    if (state.type !== 'channel-state') throw new Error(`Could not enter ${channel}: ${state.error}`);
    client.state = state;
    client.welcome = { ...client.welcome, channel: state.channel, channels: state.channels, history: state.history };
  }
  return client;
}

test('users can create named groups, join them, and messages stay in their group', async () => {
  const { dir, stateFile } = createState('distchat-channels-');
  let cluster = await startCluster(stateFile);
  try {
    const asha = await connectClient(cluster.gatewayPort, 'Asha');
    const ben = await connectClient(cluster.gatewayPort, 'Ben');
    const cara = await connectClient(cluster.gatewayPort, 'Cara');
    assert.strictEqual(asha.welcome.channel, null, 'there is no default group; joins start in the lobby');
    assert.deepStrictEqual(asha.welcome.channels, []);
    assert.deepStrictEqual(asha.welcome.history, []);
    // Asha names a new group; the broker normalizes and sequences the creation.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'create-group-1', channel: 'Design Team' }));
    const created = await waitUntil(() => ben.messages.find(m => m.type === 'channel' && m.id === 'create-group-1'));
    assert.strictEqual(created.channel, 'design-team');
    assert.strictEqual(created.createdBy, 'Asha');
    assert.ok(created.seq > 0 && created.lamport > 0);
    // The old default room name is reserved.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'create-group-reserved', channel: 'General' }));
    const reserved = await waitUntil(() => asha.messages.find(m => m.type === 'nack' && m.id === 'create-group-reserved'));
    assert.match(reserved.error, /reserved/i);
    // A duplicate name is rejected, and so is a name with nothing usable in it.
    ben.ws.send(JSON.stringify({ type: 'channel', id: 'create-group-dup', channel: 'design team' }));
    const dup = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'create-group-dup'));
    assert.match(dup.error, /already exists/i);
    ben.ws.send(JSON.stringify({ type: 'channel', id: 'create-group-bad', channel: '!!!' }));
    const bad = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'create-group-bad'));
    assert.match(bad.error, /letters or numbers/i);
    // Only the creator receives the generated passkey, and it is never in the
    // public directory.
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'design-team'));
    assert.match(adminFrame.passkey, /^[A-Z2-9]{4}-[A-Z2-9]{4}$/);
    assert.ok(!ben.messages.some(m => m.type === 'channel-admin' && m.channel === 'design-team'));
    const passkey = adminFrame.passkey;
    // Asha joins her own group as the admin; no passkey is needed for her.
    asha.ws.send(JSON.stringify({ type: 'enter', id: 'enter-asha-1', channel: 'design-team' }));
    const stateA = await waitUntil(() => asha.messages.find(m => m.type === 'channel-state' && m.channel === 'design-team'));
    assert.deepStrictEqual(stateA.history, []);
    assert.ok(ben.messages.filter(m => m.type === 'channel' || m.type === 'channel-meta')
      .every(m => m.passkey === undefined), 'public directory frames never include passkeys');
    await waitUntil(() => cara.messages.some(m =>
      m.type === 'presence' && m.channels && Array.isArray(m.channels['design-team']) && m.channels['design-team'].includes('Asha')));
    // A non-admin cannot enter without the passkey, or with the wrong one.
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-ben-nokey', channel: 'design-team' }));
    const noKey = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'enter-ben-nokey'));
    assert.strictEqual(noKey.code, 'BAD_PASSKEY');
    assert.match(noKey.error, /passkey/i);
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-ben-wrong', channel: 'design-team', passkey: 'WRONG-KEY' }));
    const wrongKey = await waitUntil(() => ben.messages.find(m => m.type === 'nack' && m.id === 'enter-ben-wrong'));
    assert.strictEqual(wrongKey.code, 'BAD_PASSKEY');
    assert.ok(!ben.messages.some(m => m.type === 'channel-state' && m.channel === 'design-team'));
    // A message in design-team reaches members there, not clients still in the lobby.
    asha.ws.send(JSON.stringify({ type: 'chat', id: 'design-msg-1', text: 'hello designers' }));
    const designMsg = await waitUntil(() => asha.messages.find(m => m.type === 'chat' && m.id === 'design-msg-1' && !m.pending));
    assert.strictEqual(designMsg.channel, 'design-team');
    await sleep(150);
    assert.ok(!ben.messages.some(m => m.type === 'chat' && m.id === 'design-msg-1'));
    assert.ok(!cara.messages.some(m => m.type === 'chat' && m.id === 'design-msg-1'));
    // A vote and typing indicator stay inside their group too.
    asha.ws.send(JSON.stringify({ type: 'vote', id: 'design-msg-1', value: 1 }));
    await waitUntil(() => asha.messages.some(m => m.type === 'vote' && m.id === 'design-msg-1' && m.votes.Asha === 1));
    asha.ws.send(JSON.stringify({ type: 'typing' }));
    await sleep(150);
    assert.ok(!cara.messages.some(m => m.type === 'vote' && m.id === 'design-msg-1'));
    assert.ok(!cara.messages.some(m => m.type === 'typing' && m.name === 'Asha' && m.channel === 'design-team'));
    // Ben joins the existing group with the passkey and gets its history.
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-ben-ok', channel: 'design-team', passkey }));
    const stateB = await waitUntil(() => ben.messages.find(m => m.type === 'channel-state' && m.channel === 'design-team'));
    assert.strictEqual(stateB.history.length, 1);
    assert.strictEqual(stateB.history[0].id, 'design-msg-1');
    assert.strictEqual(stateB.history[0].votes.Asha, 1);
    await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'design-team'
      && m.members.some(member => member.name === 'Ben')));
    // Live messages now reach both members, still not the lobby.
    ben.ws.send(JSON.stringify({ type: 'chat', id: 'design-msg-2', text: 'hi Asha' }));
    await waitUntil(() => asha.messages.some(m => m.type === 'chat' && m.id === 'design-msg-2' && !m.pending));
    await sleep(150);
    assert.ok(!cara.messages.some(m => m.type === 'chat' && m.id === 'design-msg-2'));
    // A second group is isolated too: its messages and replies cannot cross.
    cara.ws.send(JSON.stringify({ type: 'channel', id: 'create-other-1', channel: 'Other Room' }));
    await waitUntil(() => asha.messages.some(m => m.type === 'channel' && m.channel === 'other-room'));
    cara.ws.send(JSON.stringify({ type: 'enter', channel: 'other-room' }));
    await waitUntil(() => cara.messages.some(m => m.type === 'channel-state' && m.channel === 'other-room'));
    cara.ws.send(JSON.stringify({ type: 'chat', id: 'other-msg-1', text: 'other chatter' }));
    const otherMsg = await waitUntil(() => cara.messages.find(m => m.type === 'chat' && m.id === 'other-msg-1' && !m.pending));
    assert.strictEqual(otherMsg.channel, 'other-room');
    await sleep(150);
    assert.ok(!asha.messages.some(m => m.type === 'chat' && m.id === 'other-msg-1'));
    assert.ok(!ben.messages.some(m => m.type === 'chat' && m.id === 'other-msg-1'));
    cara.ws.send(JSON.stringify({ type: 'chat', id: 'other-bad-reply', text: 'wrong group', replyTo: 'design-msg-1' }));
    const badReply = await waitUntil(() => cara.messages.find(m => m.type === 'nack' && m.id === 'other-bad-reply'));
    assert.match(badReply.error, /reply/i);
    // A lobby client has no group to post into until it creates or enters one.
    const lobby = await connectClient(cluster.gatewayPort, 'Dev');
    lobby.ws.send(JSON.stringify({ type: 'chat', id: 'lobby-msg-1', text: 'nowhere yet' }));
    const lobbyErr = await waitUntil(() => lobby.messages.find(m => m.type === 'error' && m.code === 'BAD_CHANNEL'));
    assert.ok(lobbyErr);
    lobby.ws.close();
    // Entering an unknown group is refused without moving the client.
    ben.ws.send(JSON.stringify({ type: 'enter', channel: 'no-such-group', id: 'enter-bad-1' }));
    const badEnter = await waitUntil(() => ben.messages.find(m => m.type === 'error' && m.code === 'BAD_CHANNEL'));
    assert.ok(badEnter);
    // `/stats` lists every group with its creator and current online count.
    const stats = await waitUntil(async () => {
      const res = await fetch(`http://127.0.0.1:${cluster.gatewayPort}/stats`);
      const body = await res.json();
      return body.broker && Array.isArray(body.broker.channels)
        && body.broker.channels.some(c => c.name === 'design-team' && c.online === 2)
        && body.broker.channels.some(c => c.name === 'other-room' && c.online === 1)
        ? body : null;
    });
    assert.deepStrictEqual(stats.broker.channels.map(c => c.name).sort(), ['design-team', 'other-room']);
    const designStats = stats.broker.channels.find(c => c.name === 'design-team');
    assert.strictEqual(designStats.createdBy, 'Asha');
    asha.ws.close();
    ben.ws.close();
    cara.ws.close();
    // Restart: directory + per-channel histories + group events survive on disk.
    await cluster.close();
    const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    assert.deepStrictEqual(saved.channels.map(c => c.name).sort(), ['design-team', 'other-room']);
    assert.strictEqual(saved.channels.find(c => c.name === 'design-team').createdBy, 'Asha');
    assert.ok(saved.events.some(e => e.type === 'channel' && e.channel === 'design-team' && e.id === 'create-group-1'));
    assert.strictEqual(saved.history.find(m => m.id === 'design-msg-1').channel, 'design-team');
    assert.strictEqual(saved.history.find(m => m.id === 'other-msg-1').channel, 'other-room');
    cluster = await startCluster(stateFile);
    const back = await connectClient(cluster.gatewayPort, 'Ben', 'design-team', '', { mode: 'login' });
    assert.strictEqual(back.welcome.channel, 'design-team');
    assert.deepStrictEqual(back.welcome.history.map(m => m.id).sort(), ['design-msg-1', 'design-msg-2']);
    assert.ok(back.welcome.channels.some(c => c.name === 'design-team' && c.createdBy === 'Asha'));
    const other = await connectClient(cluster.gatewayPort, 'Cara', 'other-room', '', { mode: 'login' });
    assert.strictEqual(other.welcome.channel, 'other-room');
    assert.deepStrictEqual(other.welcome.history.map(m => m.id), ['other-msg-1']);
    assert.deepStrictEqual(other.welcome.channels.map(c => c.name).sort(), ['design-team', 'other-room']);
    // A fresh lobby client sees the restored directory but no group of its own.
    const lobbyBack = await connectClient(cluster.gatewayPort, 'Dev', '', '', { mode: 'login' });
    assert.strictEqual(lobbyBack.welcome.channel, null);
    assert.deepStrictEqual(lobbyBack.welcome.history, []);
    assert.deepStrictEqual(lobbyBack.welcome.channels.map(c => c.name).sort(), ['design-team', 'other-room']);
    lobbyBack.ws.close();
    // New messages keep flowing in the restored custom group with fresh seq values.
    back.ws.send(JSON.stringify({ type: 'chat', id: 'design-msg-3', text: 'still designing' }));
    const fresh = await waitUntil(() => back.messages.find(m => m.type === 'chat' && m.id === 'design-msg-3' && !m.pending));
    assert.ok(fresh.seq > created.seq);
    back.ws.close();
    other.ws.close();
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});

test('a chat server failure keeps groups, history and reconnects working', async () => {
  const { dir, stateFile } = createState('distchat-failover-');
  const cluster = await startCluster(stateFile);
  try {
    const asha = await connectClient(cluster.gatewayPort, 'Asha');
    const ben = await connectClient(cluster.gatewayPort, 'Ben');
    assert.notStrictEqual(asha.welcome.server, ben.welcome.server);
    // Create a group on one replica and use it from both. Ben needs the
    // passkey generated for the admin (Asha) to become a member.
    asha.ws.send(JSON.stringify({ type: 'channel', id: 'fail-group-1', channel: 'Ops Room' }));
    await waitUntil(() => ben.messages.find(m => m.type === 'channel' && m.channel === 'ops-room'));
    const adminFrame = await waitUntil(() => asha.messages.find(m => m.type === 'channel-admin' && m.channel === 'ops-room'));
    asha.ws.send(JSON.stringify({ type: 'enter', id: 'enter-fail-asha', channel: 'ops-room' }));
    ben.ws.send(JSON.stringify({ type: 'enter', id: 'enter-fail-ben', channel: 'ops-room', passkey: adminFrame.passkey }));
    for (const client of [asha, ben]) {
      await waitUntil(() => client.messages.find(m => m.type === 'channel-state' && m.channel === 'ops-room'));
    }
    ben.ws.send(JSON.stringify({ type: 'chat', id: 'fail-pre-1', text: 'before failure' }));
    await waitUntil(() => asha.messages.find(m => m.type === 'chat' && m.id === 'fail-pre-1' && !m.pending));
    // Take down the replica Asha is connected to.
    const victimName = asha.welcome.server;
    const victim = victimName === 'chat-a' ? cluster.serverA : cluster.serverB;
    const ashaClosed = new Promise(resolve => asha.ws.once('close', resolve));
    await victim.close();
    await ashaClosed;
    // The gateway marks the replica down and routes reconnects + new clients to the survivor.
    const stats = await waitUntil(async () => {
      const res = await fetch(`http://127.0.0.1:${cluster.gatewayPort}/stats`);
      const body = await res.json();
      const dead = body.nodes.find(n => n.id === victimName);
      return dead && dead.reachable === false && body.broker && body.broker.connectedServers === 1 ? body : null;
    });
    assert.strictEqual(stats.broker.channels.find(c => c.name === 'ops-room').createdBy, 'Asha');
    // Reconnecting to the surviving replica restores the same group and history.
    const ashaBack = await connectClient(cluster.gatewayPort, 'Asha', 'ops-room', '', { mode: 'login' });
    assert.strictEqual(ashaBack.welcome.server, victimName === 'chat-a' ? 'chat-b' : 'chat-a');
    assert.strictEqual(ashaBack.welcome.channel, 'ops-room');
    assert.deepStrictEqual(ashaBack.welcome.history.map(m => m.id), ['fail-pre-1']);
    assert.ok(ashaBack.welcome.channels.some(c => c.name === 'ops-room'));
    // Chat and new group creation still sequence through the broker after the failure.
    ashaBack.ws.send(JSON.stringify({ type: 'chat', id: 'fail-post-1', text: 'after failure' }));
    await waitUntil(() => ben.messages.find(m => m.type === 'chat' && m.id === 'fail-post-1' && !m.pending));
    ashaBack.ws.send(JSON.stringify({ type: 'channel', id: 'fail-group-2', channel: 'After Crash' }));
    await waitUntil(() => ben.messages.find(m => m.type === 'channel' && m.channel === 'after-crash'));
    // The dead replica's stale presence is gone; only the surviving members remain.
    const presence = await waitUntil(() => {
      const frame = ben.messages.filter(m => m.type === 'presence').at(-1);
      return frame && frame.channels && Array.isArray(frame.channels['ops-room'])
        && frame.channels['ops-room'].length === 2
        && frame.users.filter(u => u === 'Asha').length === 1 ? frame : null;
    });
    assert.ok(presence.users.includes('Ben') && presence.users.includes('Asha'));
    assert.ok(!presence.users.some(name => name === 'Cara'));
    asha.ws.close();
    ashaBack.ws.close();
    ben.ws.close();
    // Persisted state keeps the pre-failure group and both post-failure writes.
    await sleep(250);
    const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    assert.deepStrictEqual(saved.channels.map(c => c.name).sort(), ['after-crash', 'ops-room']);
    assert.strictEqual(saved.history.find(m => m.id === 'fail-post-1').channel, 'ops-room');
  } finally {
    await cluster.close();
    cleanup(dir);
  }
});