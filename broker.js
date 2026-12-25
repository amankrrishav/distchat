'use strict';
// Central sequencer: gives every accepted message a total-order sequence
// number and a Lamport timestamp, keeps the latest history in memory, and
// relays messages/presence to every connected chat server. It also owns the
// social state that must be consistent everywhere: group memberships and
// passkeys, friendships, and private conversations.
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');
const { randomUUID, randomBytes, scrypt, createHash, timingSafeEqual } = require('crypto');
const { MAX_NAME_LENGTH, normalizeName, userKey, normalizeChannel, normalizeText, normalizePasskey, dmIdFor, isValidMessageId, isValidReaction, applyEvent,
  isReservedChannel, normalizeVectorClock, compareVectorClocks, } = require('./lib/protocol');
const MAX_FRAME_BYTES = 16 * 1024;
const RECENT_ID_LIMIT = 500;
const EVENT_LOG_LIMIT = 500;
const MAX_SAVED_HISTORY = 5000;
const MAX_SAVED_DMS = 5000;
const DM_HISTORY_LIMIT = 100;
const MAX_CHANNELS = 100;
const MAX_CHANNEL_MEMBERS = 500;
const MAX_FRIENDS = 5000;
const MAX_FRIEND_REQUESTS = 1000;
const MAX_ACCOUNTS = 50000;
const MAX_SESSIONS_PER_USER = 10;
const SESSION_TTL_MS = 30 * 24 * 60 * 60 * 1000;
const MIN_PASSWORD_LENGTH = 8;
const MAX_PASSWORD_LENGTH = 128;
const SCRYPT_KEYLEN = 64;
const AUTH_FAILURE_LIMIT = 8;
const AUTH_FAILURE_WINDOW_MS = 60_000;
const AUTH_LOCKOUT_MS = 30_000;
const MAX_JOIN_REQUESTS_PER_CHANNEL = 100;
const MAX_JOIN_REQUESTS_PER_USER = 10;
const JOIN_REQUEST_COOLDOWN_MS = 30_000;
const STATE_VERSION = 9;
const HEARTBEAT_MS = 30_000;
const STATS_INTERVAL_MS = 1000;
const PASSKEY_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function hashToken(token) { return createHash('sha256').update(String(token || '')).digest('hex'); }
function hashPassword(password, salt) {
  return new Promise((resolve, reject) => { scrypt(password, salt, SCRYPT_KEYLEN, (err, key) => { if (err) reject(err);
      else resolve(key); }); });
}
function sameHash(left, right) {
  const a = Buffer.from(String(left || ''), 'hex');
  const b = Buffer.from(String(right || ''), 'hex');
  return a.length === b.length && a.length > 0 && timingSafeEqual(a, b);
}
function channelOf(message) { return (message && typeof message.channel === 'string' && message.channel) || ''; }
function generatePasskey() {
  const bytes = randomBytes(8);
  let out = '';
  for (let i = 0; i < 8; i += 1) out += PASSKEY_ALPHABET[bytes[i] % PASSKEY_ALPHABET.length];
  return out.slice(0, 4) + '-' + out.slice(4);
}
function friendPairKey(a, b) { return [userKey(a), userKey(b)].sort().join('\u0000'); }
// Every DM frame (a message or a mutation of one) is routed only to the two
// participants. A mutation carries the deterministic dm id instead of from/to.
function dmAudience(record) {
  if (!record) return [];
  if (record.from && record.to) return [userKey(record.from), userKey(record.to)].filter(Boolean);
  const dm = typeof record.dm === 'string' && record.dm.startsWith('dm:') ? record.dm.slice(3) : '';
  if (!dm) return [];
  return dm.split('|').map(part => { try { return userKey(decodeURIComponent(part)); } catch { return userKey(part); } }).filter(Boolean);
}
function createBroker({ host = '127.0.0.1', port = 4100, historyLimit = 50, heartbeatMs = HEARTBEAT_MS, statsIntervalMs = STATS_INTERVAL_MS, stateFile = null,
  logger = console, } = {}) {
  const wss = new WebSocketServer({ host, port, maxPayload: MAX_FRAME_BYTES, reuseAddr: true });
  const servers = new Map(); // server socket -> { users, statuses, channelUsers }
  const recentById = new Map(); // recent event/message id -> accepted frame (retry dedupe)
  const channels = new Map(); // name -> { name, createdBy, admin, passkey, members, joinRequests, ... }
  const accounts = new Map(); // username key -> { key, name, salt, hash, createdAt }
  const sessions = new Map(); // token hash -> { userKey, createdAt, expiresAt }
  const pendingRegistrations = new Set();
  const pendingDeletions = new Set();
  const retiredUsernames = new Map(); // username key -> retired timestamp (tombstone)
  const authFailures = new Map(); // username key -> { count, firstAt, blockedUntil }
  const joinRequestCooldown = new Map(); // channel + user pair -> eligible timestamp
  const friends = []; // { a, b, since }
  const friendRequests = []; // { id, from, to, at }
  let dms = []; // { type:'dm', id, seq, dm, from, to, text, server, lamport, time, vc? }
  let epoch = randomUUID();
  let seq = 0;
  let lamport = 0;
  let totalMessages = 0;
  let history = [];
  let events = []; // append-only log of edit/delete/reaction/pin/channel events
  let closing = false;
  let persistTimer = null;
  // Restore durable state (history, sequence counter, recent ids) if configured.
  if (stateFile) loadState();
  function loadState() {
    let raw;
    try { raw = fs.readFileSync(stateFile, 'utf8'); } catch (err) {
      if (err.code !== 'ENOENT') logger.error(`[broker] could not read state file: ${err.message}`);
      return;
    }
    try { const saved = JSON.parse(raw);
      if (!saved || typeof saved !== 'object') throw new Error('state is not an object');
      if (saved.version !== STATE_VERSION && saved.version !== 8) {
        logger.warn(`[broker] ignoring state version ${saved.version ?? 'unknown'} (this build expects ${STATE_VERSION}); starting clean`);
        return;
      }
      seq = Number.isFinite(saved.seq) ? Math.max(0, Math.floor(saved.seq)) : 0;
      lamport = Number.isFinite(saved.lamport) ? Math.max(0, Math.floor(saved.lamport)) : 0;
      totalMessages = Number.isFinite(saved.totalMessages) ? Math.max(0, Math.floor(saved.totalMessages)) : 0;
      retiredUsernames.clear();
      if (Array.isArray(saved.retiredUsernames)) {
        for (const rawRetired of saved.retiredUsernames.slice(0, MAX_ACCOUNTS * 2)) {
          if (!rawRetired || typeof rawRetired !== 'object') continue;
          const key = typeof rawRetired.key === 'string' ? rawRetired.key.trim().toLowerCase() : '';
          if (!key || key.length > MAX_NAME_LENGTH || normalizeName(key) !== key || retiredUsernames.has(key)) continue;
          retiredUsernames.set(key, Number.isFinite(rawRetired.deletedAt) ? Math.max(0, Math.floor(rawRetired.deletedAt)) : 0);
          if (retiredUsernames.size >= MAX_ACCOUNTS) break;
        }
      }
      accounts.clear();
      if (Array.isArray(saved.accounts)) {
        for (const rawAccount of saved.accounts.slice(0, MAX_ACCOUNTS * 2)) {
          if (!rawAccount || typeof rawAccount !== 'object') continue;
          const rawName = typeof rawAccount.name === 'string' ? rawAccount.name.trim() : '';
          const name = normalizeName(rawName);
          const key = userKey(name);
          if (!name || !key || name !== rawName || accounts.has(key) || retiredUsernames.has(key)) continue;
          const salt = typeof rawAccount.salt === 'string' ? rawAccount.salt : '';
          const hash = typeof rawAccount.hash === 'string' ? rawAccount.hash : '';
          if (!/^[0-9a-f]{32,64}$/i.test(salt) || !/^[0-9a-f]{64,128}$/i.test(hash)) continue;
          accounts.set(key, { key, name, salt, hash, createdAt: Number.isFinite(rawAccount.createdAt) ? Math.max(0, Math.floor(rawAccount.createdAt)) : Date.now(), });
          if (accounts.size >= MAX_ACCOUNTS) break;
        }
      }
      const now = Date.now();
      sessions.clear();
      if (Array.isArray(saved.sessions)) {
        for (const rawSession of saved.sessions.slice(-MAX_ACCOUNTS * MAX_SESSIONS_PER_USER)) {
          if (!rawSession || typeof rawSession !== 'object') continue;
          const tokenHash = typeof rawSession.tokenHash === 'string' ? rawSession.tokenHash : '';
          const sessionUser = typeof rawSession.userKey === 'string' ? rawSession.userKey : rawSession.user;
          const account = accounts.get(userKey(sessionUser));
          const expiresAt = Number(rawSession.expiresAt);
          if (!/^[0-9a-f]{64}$/.test(tokenHash) || !account || !Number.isFinite(expiresAt) || expiresAt <= now) continue;
          sessions.set(tokenHash, { userKey: account.key, createdAt: Number.isFinite(rawSession.createdAt) ? Math.max(0, Math.floor(rawSession.createdAt)) : now,
            expiresAt: Math.floor(expiresAt), });
        }
      }
      channels.clear();
      if (Array.isArray(saved.channels)) {
        for (const rawChannel of saved.channels.slice(0, MAX_CHANNELS)) {
          if (!rawChannel || typeof rawChannel !== 'object') continue;
          const name = normalizeChannel(rawChannel.name);
          if (!name || isReservedChannel(name)) continue;
          const createdAt = Number.isFinite(rawChannel.createdAt) ? Math.max(0, Math.floor(rawChannel.createdAt)) : Date.now();
          const createdBy = normalizeName(rawChannel.createdBy) || normalizeName(rawChannel.admin) || 'someone';
          let admin = normalizeName(rawChannel.admin) || createdBy;
          const members = [];
          const seen = new Set();
          if (Array.isArray(rawChannel.members)) {
            for (const rawMember of rawChannel.members.slice(0, MAX_CHANNEL_MEMBERS * 2)) {
              const memberName = normalizeName(rawMember && rawMember.name);
              const key = userKey(memberName);
              if (!key || seen.has(key)) continue;
              seen.add(key);
              members.push({ name: memberName, role: 'member',
                joinedAt: Number.isFinite(rawMember && rawMember.joinedAt) ? Math.max(0, Math.floor(rawMember.joinedAt)) : 0, });
              if (members.length >= MAX_CHANNEL_MEMBERS) break;
            }
          }
          // Pre-member snapshots only know the creator/admin; keep them present.
          if (members.length === 0) {
            const fallbackName = admin || createdBy;
            members.push({ name: fallbackName, role: 'admin', joinedAt: createdAt });
            seen.add(userKey(fallbackName));
          }
          // The recorded admin must still be a member. If not, promote the
          // oldest remaining member deterministically by persisted order.
          let adminMember = members.find(member => userKey(member.name) === userKey(admin));
          if (!adminMember) {
            const founder = members.find(member => userKey(member.name) === userKey(createdBy));
            adminMember = founder || members.reduce((best, member) => ( member.joinedAt < best.joinedAt ? member : best ), members[0]);
            admin = adminMember.name;
          }
          for (const member of members) member.role = userKey(member.name) === userKey(admin) ? 'admin' : 'member';
          const memberKeys = new Set(members.map(member => userKey(member.name)));
          const joinRequests = [];
          const requestIds = new Set();
          if (Array.isArray(rawChannel.joinRequests)) {
            for (const rawRequest of rawChannel.joinRequests.slice(0, MAX_JOIN_REQUESTS_PER_CHANNEL * 2)) {
              const requestId = rawRequest && rawRequest.id;
              const requester = normalizeName(rawRequest && rawRequest.user);
              const requesterKey = userKey(requester);
              if (!isValidMessageId(requestId) || !requesterKey || memberKeys.has(requesterKey)
                || requestIds.has(requestId) || joinRequests.some(request => userKey(request.user) === requesterKey)) continue;
              requestIds.add(requestId);
              joinRequests.push({ id: requestId, user: requester, at: Number.isFinite(rawRequest.at) ? Math.max(0, Math.floor(rawRequest.at)) : 0, });
              if (joinRequests.length >= MAX_JOIN_REQUESTS_PER_CHANNEL) break;
            }
          }
          // A retired username can never be a member or pending requester.
          const remainingMembers = members.filter(member => !retiredUsernames.has(userKey(member.name)));
          const remainingRequests = joinRequests.filter(request => !retiredUsernames.has(userKey(request.user)));
          if (remainingMembers.length === 0) continue;
          adminMember = remainingMembers.find(member => userKey(member.name) === userKey(admin));
          if (!adminMember) {
            adminMember = remainingMembers.reduce((best, member) => (member.joinedAt < best.joinedAt ? member : best), remainingMembers[0]);
            admin = adminMember.name;
          }
          for (const member of remainingMembers) member.role = userKey(member.name) === userKey(admin) ? 'admin' : 'member';
          channels.set(name, { name, createdBy, admin, passkey: typeof rawChannel.passkey === 'string' && normalizePasskey(rawChannel.passkey).length >= 6
              ? rawChannel.passkey.toUpperCase().trim().slice(0, 24) : generatePasskey(), createdAt,
            seq: Number.isFinite(rawChannel.seq) ? Math.max(0, Math.floor(rawChannel.seq)) : 0,
            lamport: Number.isFinite(rawChannel.lamport) ? Math.max(0, Math.floor(rawChannel.lamport)) : 0, members: remainingMembers, joinRequests: remainingRequests, });
        }
      }
      // Drop legacy default-room entries and anything pointing at a missing group.
      const keepChannel = item => { const channel = channelOf(item);
        return Boolean(channel) && !isReservedChannel(channel) && channels.has(normalizeChannel(channel)); };
      const restoreClock = item => { const vc = normalizeVectorClock(item.vc);
        const out = { ...item, channel: normalizeChannel(item.channel) };
        if (Object.keys(vc).length > 0) out.vc = vc;
        else delete out.vc;
        return out; };
      history = (Array.isArray(saved.history) ? saved.history.slice(-MAX_SAVED_HISTORY) : []) .filter(item => item && typeof item === 'object' && keepChannel(item))
        .map(restoreClock);
      events = (Array.isArray(saved.events) ? saved.events.slice(-EVENT_LOG_LIMIT) : []) .filter(item => item && typeof item === 'object' && keepChannel(item))
        .map(restoreClock);
      // Friends, pending requests and DM history.
      friends.length = 0;
      const friendSeen = new Set();
      if (Array.isArray(saved.friends)) {
        for (const rawFriend of saved.friends.slice(0, MAX_FRIENDS * 2)) {
          const a = normalizeName(rawFriend && rawFriend.a);
          const b = normalizeName(rawFriend && rawFriend.b);
          const pair = friendPairKey(a, b);
          if (!userKey(a) || !userKey(b) || userKey(a) === userKey(b) || friendSeen.has(pair)) continue;
          friendSeen.add(pair);
          friends.push({ a, b, since: Number.isFinite(rawFriend.since) ? Math.max(0, Math.floor(rawFriend.since)) : 0 });
          if (friends.length >= MAX_FRIENDS) break;
        }
      }
      friendRequests.length = 0;
      const requestSeen = new Set();
      if (Array.isArray(saved.requests)) {
        for (const rawRequest of saved.requests.slice(0, MAX_FRIEND_REQUESTS * 2)) {
          if (!rawRequest || !isValidMessageId(rawRequest.id)) continue;
          const from = normalizeName(rawRequest.from);
          const to = normalizeName(rawRequest.to);
          const fromKey = userKey(from);
          const toKey = userKey(to);
          if (!fromKey || !toKey || fromKey === toKey) continue;
          if (friendSeen.has(friendPairKey(from, to))) continue;
          const pair = fromKey + '\u0000' + toKey;
          const reverse = toKey + '\u0000' + fromKey;
          if (requestSeen.has(pair) || requestSeen.has(reverse) || requestSeen.has(rawRequest.id)) continue;
          requestSeen.add(pair);
          requestSeen.add(rawRequest.id);
          friendRequests.push({ id: rawRequest.id, from, to, at: Number.isFinite(rawRequest.at) ? Math.max(0, Math.floor(rawRequest.at)) : 0, });
          if (friendRequests.length >= MAX_FRIEND_REQUESTS) break;
        }
      }
      dms = [];
      if (Array.isArray(saved.dms)) {
        for (const rawDm of saved.dms.slice(-MAX_SAVED_DMS * 2)) {
          const id = rawDm && rawDm.id;
          const from = normalizeName(rawDm && rawDm.from);
          const to = normalizeName(rawDm && rawDm.to);
          const isPasskey = Boolean(rawDm && rawDm.kind === 'passkey');
          const text = normalizeText(rawDm && rawDm.text);
          if (!isValidMessageId(id) || !userKey(from) || !userKey(to) || userKey(from) === userKey(to)) continue;
          if (!text && !(rawDm && rawDm.deleted) && !isPasskey) continue;
          const dm = { type: 'dm', id, seq: Number.isFinite(rawDm.seq) ? Math.max(0, Math.floor(rawDm.seq)) : 0, dm: dmIdFor(from, to), from, to, text,
            server: typeof rawDm.server === 'string' ? rawDm.server.slice(0, 16) : '',
            lamport: Number.isFinite(rawDm.lamport) ? Math.max(0, Math.floor(rawDm.lamport)) : 0,
            time: Number.isFinite(rawDm.time) ? Math.max(0, Math.floor(rawDm.time)) : 0, };
          if (isPasskey) {
            const channel = normalizeChannel(rawDm.channel);
            if (!channel || !channels.has(channel)) continue;
            dm.kind = 'passkey';
            dm.channel = channel;
            dm.passkey = typeof rawDm.passkey === 'string' ? rawDm.passkey.toUpperCase().trim().slice(0, 24) : '';
            dm.text = text || ('Group passkey for #' + channel);
          }
          if (rawDm.deleted) {
            dm.deleted = true;
            dm.text = '';
            dm.deletedAt = Number.isFinite(rawDm.deletedAt) ? rawDm.deletedAt : 0;
            dm.deleteSeq = Number.isFinite(rawDm.deleteSeq) ? rawDm.deleteSeq : undefined;
            dm.deleteLamport = Number.isFinite(rawDm.deleteLamport) ? rawDm.deleteLamport : undefined;
            dm.revision = Number.isFinite(rawDm.revision) ? Math.max(1, Math.floor(rawDm.revision)) : 1;
          } else if (Number.isFinite(rawDm.editedAt) && rawDm.editedAt > 0) {
            dm.editedAt = rawDm.editedAt;
            dm.editSeq = Number.isFinite(rawDm.editSeq) ? rawDm.editSeq : undefined;
            dm.editLamport = Number.isFinite(rawDm.editLamport) ? rawDm.editLamport : undefined;
            dm.revision = Number.isFinite(rawDm.revision) ? Math.max(1, Math.floor(rawDm.revision)) : 1;
          }
          if (rawDm.reactions && typeof rawDm.reactions === 'object') {
            const reactions = {};
            for (const [emoji, names] of Object.entries(rawDm.reactions)) {
              if (!isValidReaction(emoji) || !names || typeof names !== 'object') continue;
              const clean = {};
              for (const [who, active] of Object.entries(names)) {
                const cleanName = normalizeName(who);
                if (active && cleanName) clean[cleanName] = true;
              }
              if (Object.keys(clean).length > 0) reactions[emoji] = clean;
            }
            if (Object.keys(reactions).length > 0) dm.reactions = reactions;
          }
          const vc = normalizeVectorClock(rawDm.vc);
          if (Object.keys(vc).length > 0) dm.vc = vc;
          dms.push(dm);
        }
        dms = dms.filter((dm, index, list) => { const same = list.filter(item => item.dm === dm.dm);
          return same.length <= DM_HISTORY_LIMIT || same.indexOf(dm) >= same.length - DM_HISTORY_LIMIT; });
        if (dms.length > MAX_SAVED_DMS) dms = dms.slice(-MAX_SAVED_DMS);
      }
      recentById.clear();
      // Materialized history entries are canonical for chat messages, so keep
      // those references (edits/deletes mutate them) and only add extra recent
      // ids such as mutation events from the saved dedupe window.
      for (const item of history) if (item && isValidMessageId(item.id)) recentById.set(item.id, item);
      const recent = Array.isArray(saved.recent) ? saved.recent : [];
      for (const item of recent) {
        if (!item || !isValidMessageId(item.id) || recentById.has(item.id)) continue;
        if (item.channel !== undefined && !keepChannel(item)) continue;
        if (item.type === 'dm') {
          const from = normalizeName(item.from);
          const to = normalizeName(item.to);
          if (!userKey(from) || !userKey(to)) continue;
          const vc = normalizeVectorClock(item.vc);
          const restored = { ...item, type: 'dm', dm: dmIdFor(from, to), from, to };
          if (Object.keys(vc).length > 0) restored.vc = vc;
          else delete restored.vc;
          recentById.set(item.id, restored);
          continue;
        }
        const restored = item.channel !== undefined ? restoreClock(item) : item;
        recentById.set(item.id, restored);
      }
      for (const dm of dms) if (!recentById.has(dm.id)) recentById.set(dm.id, dm);
      while (recentById.size > RECENT_ID_LIMIT) recentById.delete(recentById.keys().next().value);
      logger.log(`[broker] restored ${history.length} message(s), ${events.length} event(s), ${channels.size} channel(s), ${friends.length} friend pair(s), ${dms.length} DM(s), ${accounts.size} account(s), ${sessions.size} session(s), seq ${seq} from ${stateFile}`);
    } catch (err) {
      logger.error(`[broker] ignoring corrupted state file: ${err.message}`);
      seq = 0;
      lamport = 0;
      totalMessages = 0;
      history = [];
      events = [];
      channels.clear();
      accounts.clear();
      sessions.clear();
      retiredUsernames.clear();
      friends.length = 0;
      friendRequests.length = 0;
      dms = [];
      recentById.clear();
    }
  }
  function persistNow() {
    if (!stateFile) return;
    if (persistTimer) {
      clearTimeout(persistTimer);
      persistTimer = null;
    }
    const snapshot = { version: STATE_VERSION, savedAt: Date.now(), seq, lamport, totalMessages, channels: [...channels.values()].map(entry => ({ ...entry,
        members: entry.members.map(member => ({ ...member })), joinRequests: entry.joinRequests.map(request => ({ ...request })), })),
      accounts: [...accounts.values()].map(account => ({ ...account })), retiredUsernames: [...retiredUsernames.entries()].map(([key, deletedAt]) => ({ key, deletedAt })),
      sessions: [...sessions.entries()].map(([tokenHash, session]) => ({ tokenHash, ...session })), history, events, friends, requests: friendRequests, dms,
      recent: [...recentById.values()], };
    try { fs.mkdirSync(path.dirname(stateFile), { recursive: true });
      const tmp = `${stateFile}.${process.pid}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify(snapshot));
      fs.renameSync(tmp, stateFile); } catch (err) {
      logger.error(`[broker] could not save state: ${err.message}`);
    }
  }
  function schedulePersist() {
    if (!stateFile || persistTimer || closing) return;
    persistTimer = setTimeout(() => { persistTimer = null;
      persistNow(); }, 100);
    persistTimer.unref();
  }
  let resolveReady;
  let rejectReady;
  const ready = new Promise((resolve, reject) => { resolveReady = resolve;
    rejectReady = reject; });
  wss.once('listening', () => resolveReady(wss.address().port));
  wss.once('error', rejectReady);
  wss.on('error', err => logger.error(`[broker] server error: ${err.message}`));
  function send(ws, data) {
    if (!ws || ws.readyState !== 1) return false; // WebSocket.OPEN
    try { ws.send(JSON.stringify(data));
      return true; } catch { return false;
    }
  }
  function broadcast(data) {
    const payload = JSON.stringify(data);
    for (const client of wss.clients) {
      if (client.readyState === 1) {
        try { client.send(payload); } catch {
          // A failed send is cleaned up by the socket's close handler.
        }
      }
    }
  }
  function publicChannel(entry) {
    return { name: entry.name, createdBy: entry.createdBy, createdAt: entry.createdAt, seq: entry.seq, lamport: entry.lamport, memberCount: entry.members.length, };
  }
  function channelList() {
    return [...channels.values()] .map(publicChannel)
      .sort((a, b) => (a.createdAt || 0) - (b.createdAt || 0) || (a.seq || 0) - (b.seq || 0) || a.name.localeCompare(b.name));
  }
  function memberOf(entry, name) {
    const key = userKey(name);
    if (!entry || !key) return null;
    return entry.members.find(member => userKey(member.name) === key) || null;
  }
function isAdmin(entry, name) { return Boolean(entry) && userKey(entry.admin) === userKey(name); }
  function adminPayload(entry) {
    return { type: 'channel-admin', audience: [userKey(entry.admin)], channel: entry.name, createdBy: entry.createdBy, passkey: entry.passkey,
      members: entry.members.map(member => ({ ...member })), requests: entry.joinRequests.map(request => ({ id: request.id, name: request.user, at: request.at })), };
  }
function pushChannelAdmin(entry) { broadcast(adminPayload(entry)); }
  function broadcastChannelMeta(entry) {
    broadcast({ type: 'channel-meta', ...publicChannel(entry) });
  }
  // Remove every trace of a deleted group: its sequenced messages, mutations
  // (pins/votes/reactions live on those records), recent-id dedupe entries and
  // join-request cooldowns. A later group with the same name starts fresh.
  function purgeChannelData(channel) {
    history = history.filter(item => normalizeChannel(channelOf(item)) !== channel);
    events = events.filter(item => normalizeChannel(item && item.channel) !== channel);
    for (const [id, item] of [...recentById.entries()]) if (item && normalizeChannel(channelOf(item)) === channel) recentById.delete(id);
    for (const key of [...joinRequestCooldown.keys()]) if (key.startsWith(channel + '\u0000')) joinRequestCooldown.delete(key);
  }
  // One shared member-exit transition for self-leave and account deletion.
  // The admin is never blocked: remaining members promote the oldest joiner,
  // and an empty group is deleted automatically (there is no admin delete).
  function removeMemberFromChannel(entry, actorName, { reason = 'leave', rotatePasskey = true, notifyLeaver = true, } = {}) {
    if (!entry || !channels.has(entry.name)) return { removed: false, deleted: false, successor: null };
    const key = userKey(actorName);
    const member = memberOf(entry, actorName);
    if (!key || !member) return { removed: false, deleted: false, successor: null };
    const channel = entry.name;
    const removedName = member.name;
    const wasAdmin = isAdmin(entry, removedName);
    entry.members = entry.members.filter(item => userKey(item.name) !== key);
    clearJoinRequestFor(entry, removedName);
    if (entry.members.length === 0) {
      const pending = [...new Set(entry.joinRequests.map(request => request.user))] .filter(name => userKey(name) !== key);
      channels.delete(channel);
      purgeChannelData(channel);
      schedulePersist();
      broadcast({ type: 'channel-left', audience: [key], channel, name: removedName, deleted: true, successor: null, reason, });
      broadcast({ type: 'channel-deleted', channel });
      const notify = notifyLeaver ? [removedName, ...pending] : pending;
      pushSocial(...notify);
      return { removed: true, deleted: true, successor: null };
    }
    let successor = null;
    if (wasAdmin) {
      // Earliest joinedAt wins; strict comparison preserves member-array order
      // as the deterministic tie-break for same-millisecond joins.
      let best = entry.members[0];
      for (let i = 1; i < entry.members.length; i += 1) if (entry.members[i].joinedAt < best.joinedAt) best = entry.members[i];
      successor = best;
      entry.admin = successor.name;
      if (rotatePasskey) entry.passkey = generatePasskey();
      for (const item of entry.members) {
        item.role = userKey(item.name) === userKey(successor.name) ? 'admin' : 'member';
      } } else if (!memberOf(entry, entry.admin)) {
      // Defensive: an entry always needs a present admin.
      const nextAdmin = entry.members.reduce((best, item) => ( item.joinedAt < best.joinedAt ? item : best ), entry.members[0]);
      entry.admin = nextAdmin.name;
      for (const item of entry.members) item.role = item === nextAdmin ? 'admin' : 'member';
      successor = nextAdmin;
    }
    schedulePersist();
    broadcastChannelMeta(entry);
    broadcast({ type: 'channel-left', audience: [key], channel, name: removedName, deleted: false, successor: successor ? successor.name : null, reason, });
    // The (new or existing) admin gets the current passkey/member/request list.
    pushChannelAdmin(entry);
    const socialTargets = entry.members.map(item => item.name);
    if (notifyLeaver) socialTargets.push(removedName);
    pushSocial(...socialTargets);
    return { removed: true, deleted: false, successor: successor ? successor.name : null };
  }
  function friendshipBetween(a, b) {
    const keyA = userKey(a);
    const keyB = userKey(b);
    if (!keyA || !keyB || keyA === keyB) return null;
    return friends.find(friend => (userKey(friend.a) === keyA && userKey(friend.b) === keyB) || (userKey(friend.a) === keyB && userKey(friend.b) === keyA)) || null;
  }
  function socialSnapshotFor(name) {
    const key = userKey(name);
    if (!key) return null;
    const friendList = friends .filter(friend => userKey(friend.a) === key || userKey(friend.b) === key) .map(friend => {
        const other = userKey(friend.a) === key ? friend.b : friend.a;
        return { name: other, key: userKey(other), dm: dmIdFor(name, other) }; }) .sort((a, b) => a.name.localeCompare(b.name));
    const incoming = friendRequests .filter(request => userKey(request.to) === key) .map(request => ({ id: request.id, from: request.from, at: request.at }));
    const outgoing = friendRequests .filter(request => userKey(request.from) === key) .map(request => ({ id: request.id, to: request.to, at: request.at }));
    const memberships = [];
    const admin = [];
    const joinRequests = [];
    for (const entry of channels.values()) {
      for (const request of entry.joinRequests) {
        if (userKey(request.user) === key) {
          joinRequests.push({ id: request.id, channel: entry.name, at: request.at });
        }
      }
      const member = memberOf(entry, name);
      if (!member) continue;
      memberships.push({ channel: entry.name, role: isAdmin(entry, name) ? 'admin' : 'member', createdBy: entry.createdBy,
        members: entry.members.map(item => ({ name: item.name, role: item.role, joinedAt: item.joinedAt })), });
    }
    memberships.sort((a, b) => a.channel.localeCompare(b.channel));
    joinRequests.sort((a, b) => a.channel.localeCompare(b.channel));
    for (const entry of channels.values()) {
      if (isAdmin(entry, name)) {
        admin.push({ channel: entry.name, passkey: entry.passkey, requests: entry.joinRequests.map(request => ({ id: request.id, name: request.user, at: request.at })),
        });
      }
    }
    admin.sort((a, b) => a.channel.localeCompare(b.channel));
    return { friends: friendList, incoming, outgoing, memberships, admin, joinRequests };
  }
  function pushSocial(...names) {
    const seen = new Set();
    for (const rawName of names) {
      const name = normalizeName(rawName);
      const key = userKey(name);
      if (!key || seen.has(key)) continue;
      seen.add(key);
      const snapshot = socialSnapshotFor(name);
      if (snapshot) broadcast({ type: 'social', audience: key, snapshot });
    }
  }
  function ackAction(ws, id) {
    send(ws, { type: 'action-ok', id });
  }
  // Presence includes an idle/online status per name. If the same name has two
  // sessions, an active one wins over an idle one. Each name also sits in one
  // channel; `channels` maps a channel name to the names currently in it.
  function presenceSnapshot() {
    const users = [];
    const statuses = {};
    const channelSets = new Map();
    for (const entry of servers.values()) {
      for (const name of entry.users) {
        users.push(name);
        const status = entry.statuses[name] === 'idle' ? 'idle' : 'online';
        if (statuses[name] !== 'online') statuses[name] = status;
      }
      for (const [channel, names] of Object.entries(entry.channelUsers || {})) {
        let set = channelSets.get(channel);
        if (!set) {
          set = new Set();
          channelSets.set(channel, set);
        }
        for (const name of names) set.add(name);
      }
    }
    const channelUsers = {};
    for (const [channel, set] of channelSets) channelUsers[channel] = [...set];
    return { users, statuses, channelUsers };
  }
  function broadcastPresence() {
    const { users, statuses, channelUsers } = presenceSnapshot();
    broadcast({ type: 'presence', users, statuses, channels: channelUsers });
  }
  function reject(ws, code, message, id) {
    const payload = { type: 'error', code, message };
    if (typeof id === 'string' && id) payload.id = id;
    send(ws, payload);
  }
  // History is a flat list across channels; each channel keeps its own window.
  function rememberMessage(message) {
    history.push(message);
    trimChannelHistory(channelOf(message));
    recentById.set(message.id, message);
    if (recentById.size > RECENT_ID_LIMIT) recentById.delete(recentById.keys().next().value);
  }
  function trimChannelHistory(channel) {
    let count = 0;
    for (const item of history) if (channelOf(item) === channel) count += 1;
    while (count > historyLimit) {
      const index = history.findIndex(item => channelOf(item) === channel);
      if (index === -1) break;
      history.splice(index, 1);
      count -= 1;
    }
  }
  function trimDms(dm) {
    let count = 0;
    for (const item of dms) if (item.dm === dm) count += 1;
    while (count > DM_HISTORY_LIMIT) {
      const index = dms.findIndex(item => item.dm === dm);
      if (index === -1) break;
      dms.splice(index, 1);
      count -= 1;
    }
    if (dms.length > MAX_SAVED_DMS) dms = dms.slice(-MAX_SAVED_DMS);
  }
  function handlePresence(ws, message) {
    if (!Array.isArray(message.users) || message.users.length > 5000) {
      reject(ws, 'BAD_PRESENCE', 'Invalid presence report');
      return;
    }
    const rawStatuses = message.statuses && typeof message.statuses === 'object' ? message.statuses : {};
    const names = [];
    const statuses = {};
    for (const rawName of message.users.slice(0, 5000)) {
      const name = normalizeName(rawName);
      if (!name) continue;
      names.push(name);
      if (rawStatuses[rawName] === 'idle' || rawStatuses[name] === 'idle') {
        if (statuses[name] !== 'online') statuses[name] = 'idle'; } else { statuses[name] = 'online';
      }
    }
    const channelUsers = {};
    if (message.channels && typeof message.channels === 'object') {
      let total = 0;
      for (const [rawChannel, rawNames] of Object.entries(message.channels).slice(0, MAX_CHANNELS)) {
        if (!Array.isArray(rawNames)) continue;
        const channel = normalizeChannel(rawChannel);
        if (!channel) continue;
        const members = [];
        for (const rawName of rawNames.slice(0, 500)) {
          const name = normalizeName(rawName);
          if (!name || members.includes(name)) continue;
          members.push(name);
          total += 1;
          if (total >= 5000) break;
        }
        if (members.length > 0) channelUsers[channel] = members;
        if (total >= 5000) break;
      }
    }
    servers.set(ws, { users: names, statuses, channelUsers });
    broadcastPresence();
  }
  function canonicalUsername(value) {
    if (typeof value !== 'string') return '';
    const trimmed = value.trim();
    if (!trimmed || trimmed.length > MAX_NAME_LENGTH) return '';
    return normalizeName(trimmed) === trimmed ? trimmed : '';
  }
  function pruneSessions() {
    const now = Date.now();
    let changed = false;
    for (const [tokenHash, session] of sessions) {
      if (!session || session.expiresAt <= now) {
        sessions.delete(tokenHash);
        changed = true;
      }
    }
    if (changed) schedulePersist();
  }
  function createSession(account) {
    const token = randomBytes(32).toString('base64url');
    const tokenHash = hashToken(token);
    const now = Date.now();
    const accountSessions = [...sessions.entries()] .filter(([, session]) => session.userKey === account.key) .sort((a, b) => a[1].createdAt - b[1].createdAt);
    while (accountSessions.length >= MAX_SESSIONS_PER_USER) {
      const [oldHash] = accountSessions.shift();
      sessions.delete(oldHash);
    }
    sessions.set(tokenHash, { userKey: account.key, createdAt: now, expiresAt: now + SESSION_TTL_MS });
    return token;
  }
  function authFailure(ws, id, code, message) {
    send(ws, { type: 'auth-error', id, code, error: message });
  }
  function recordAuthFailure(key) {
    const now = Date.now();
    let entry = authFailures.get(key);
    if (!entry || now - entry.firstAt > AUTH_FAILURE_WINDOW_MS) {
      entry = { count: 0, firstAt: now, blockedUntil: 0 };
      authFailures.set(key, entry);
    }
    entry.count += 1;
    if (entry.count >= AUTH_FAILURE_LIMIT) {
      entry.blockedUntil = now + AUTH_LOCKOUT_MS;
      entry.count = 0;
      entry.firstAt = now;
    }
  }
  async function handleAuth(ws, message) {
    const id = typeof message.id === 'string' ? message.id : '';
    const mode = message.mode;
    if (!id) return;
    if (mode === 'resume') {
      const token = typeof message.token === 'string' ? message.token : '';
      if (!token || token.length > 200) {
        authFailure(ws, id, 'SESSION_INVALID', 'Your session has ended — log in again');
        return;
      }
      pruneSessions();
      const tokenHash = hashToken(token);
      const session = sessions.get(tokenHash);
      if (!session) {
        authFailure(ws, id, 'SESSION_INVALID', 'Your session has ended — log in again');
        return;
      }
      const account = accounts.get(session.userKey);
      if (!account) {
        sessions.delete(tokenHash);
        schedulePersist();
        authFailure(ws, id, 'SESSION_INVALID', 'Your session has ended — log in again');
        return;
      }
      send(ws, { type: 'auth-ok', id, name: account.name, token, resumed: true });
      return;
    }
    if (mode === 'logout') {
      const token = typeof message.token === 'string' ? message.token : '';
      if (token) {
        const tokenHash = hashToken(token);
        if (sessions.delete(tokenHash)) schedulePersist();
      }
      send(ws, { type: 'logout-ok', id });
      return;
    }
    if (mode === 'register') {
      const name = canonicalUsername(message.name);
      const password = typeof message.password === 'string' ? message.password : '';
      if (!name) {
        authFailure(ws, id, 'BAD_USERNAME', `Username must be 1–${MAX_NAME_LENGTH} characters with no control characters`);
        return;
      }
      if (password.length < MIN_PASSWORD_LENGTH || password.length > MAX_PASSWORD_LENGTH) {
        authFailure(ws, id, 'BAD_PASSWORD', `Password must be at least ${MIN_PASSWORD_LENGTH} characters`);
        return;
      }
      const key = userKey(name);
      if (!key || accounts.has(key) || pendingRegistrations.has(key) || retiredUsernames.has(key)) {
        authFailure(ws, id, 'ACCOUNT_TAKEN', 'That username is already taken');
        return;
      }
      if (accounts.size + pendingRegistrations.size >= MAX_ACCOUNTS) {
        authFailure(ws, id, 'SERVER_FULL', 'Account limit reached');
        return;
      }
      pendingRegistrations.add(key);
      try { const salt = randomBytes(16).toString('hex');
        const hash = (await hashPassword(password, salt)).toString('hex');
        if (accounts.has(key) || retiredUsernames.has(key)) {
          authFailure(ws, id, 'ACCOUNT_TAKEN', 'That username is already taken');
          return;
        }
        const account = { key, name, salt, hash, createdAt: Date.now() };
        accounts.set(key, account);
        authFailures.delete(key);
        const token = createSession(account);
        schedulePersist();
        send(ws, { type: 'auth-ok', id, name: account.name, token, created: true }); } catch {
        authFailure(ws, id, 'AUTH_FAILED', 'Could not create the account — try again'); } finally { pendingRegistrations.delete(key);
      }
      return;
    }
    if (mode === 'login') {
      const name = canonicalUsername(message.name);
      const password = typeof message.password === 'string' ? message.password : '';
      if (!name || !password || password.length > MAX_PASSWORD_LENGTH) {
        authFailure(ws, id, 'BAD_CREDENTIALS', 'Incorrect username or password');
        return;
      }
      const key = userKey(name);
      const now = Date.now();
      let failures = authFailures.get(key);
      if (failures && failures.blockedUntil > now) {
        authFailure(ws, id, 'RATE_LIMIT', 'Too many attempts — try again in a moment');
        return;
      }
      if (failures && now - failures.firstAt > AUTH_FAILURE_WINDOW_MS && failures.blockedUntil <= now) {
        authFailures.delete(key);
        failures = null;
      }
      const account = accounts.get(key);
      const salt = account ? account.salt : '0'.repeat(32);
      const expected = account ? account.hash : '0'.repeat(SCRYPT_KEYLEN * 2);
      let actual = '';
      try { actual = (await hashPassword(password, salt)).toString('hex'); } catch { actual = '';
      }
      if (!account || !sameHash(actual, expected)) {
        recordAuthFailure(key);
        authFailure(ws, id, 'BAD_CREDENTIALS', 'Incorrect username or password');
        return;
      }
      authFailures.delete(key);
      pruneSessions();
      const token = createSession(account);
      schedulePersist();
      send(ws, { type: 'auth-ok', id, name: account.name, token });
      return;
    }
    authFailure(ws, id, 'BAD_AUTH', 'Unknown authentication request');
  }
  function handleSyncSocial(ws, message) {
    const name = normalizeName(message.name);
    const key = userKey(name);
    if (!key) return;
    const snapshot = socialSnapshotFor(name);
    if (snapshot) send(ws, { type: 'social', audience: key, snapshot });
  }
  function handleFriend(ws, message) {
    const id = message.id;
    const action = message.action;
    const actor = normalizeName(message.name);
    const actorKey = userKey(actor);
    if (!isValidMessageId(id) || !actorKey || !['request', 'accept', 'decline', 'cancel', 'remove'].includes(action)) {
      reject(ws, 'BAD_FRIEND', 'Invalid friend request', isValidMessageId(id) ? id : undefined);
      return;
    }
    if (!accounts.has(actorKey)) {
      reject(ws, 'FORBIDDEN', 'Sign in to manage friends', id);
      return;
    }
    if (action === 'request') {
      const target = normalizeName(message.target);
      const targetKey = userKey(target);
      if (!targetKey || targetKey === actorKey) {
        reject(ws, 'BAD_FRIEND', 'Choose someone else to add', id);
        return;
      }
      if (!accounts.has(targetKey)) {
        reject(ws, 'NO_ACCOUNT', 'No account with that username', id);
        return;
      }
      if (friendshipBetween(actor, target)) {
        reject(ws, 'ALREADY_FRIENDS', `You and ${target} are already friends`, id);
        return;
      }
      if (friendRequests.some(request => request.id === id && userKey(request.from) === actorKey)) {
        ackAction(ws, id);
        return;
      }
      if (friendRequests.some(request => userKey(request.from) === targetKey && userKey(request.to) === actorKey)) {
        reject(ws, 'ALREADY_REQUESTED', `${target} already sent you a friend request — accept it instead`, id);
        return;
      }
      if (friendRequests.some(request => userKey(request.from) === actorKey && userKey(request.to) === targetKey)) {
        reject(ws, 'ALREADY_REQUESTED', `You already sent ${target} a friend request`, id);
        return;
      }
      if (friendRequests.length >= MAX_FRIEND_REQUESTS) {
        reject(ws, 'FRIEND_LIMIT', 'Too many pending friend requests', id);
        return;
      }
      friendRequests.push({ id, from: actor, to: target, at: Date.now() });
      schedulePersist();
      pushSocial(actor, target);
      ackAction(ws, id);
      return;
    }
    if (action === 'accept' || action === 'decline') {
      const index = friendRequests.findIndex(request => request.id === id && userKey(request.to) === actorKey);
      if (index === -1) {
        reject(ws, 'NO_REQUEST', 'That friend request is no longer available', id);
        return;
      }
      const request = friendRequests[index];
      if (action === 'accept' && friendshipBetween(actor, request.from)) {
        friendRequests.splice(index, 1);
        schedulePersist();
        pushSocial(actor, request.from);
        ackAction(ws, id);
        return;
      }
      if (action === 'accept' && friends.length >= MAX_FRIENDS) {
        reject(ws, 'FRIEND_LIMIT', 'Friend list is full', id);
        return;
      }
      friendRequests.splice(index, 1);
      if (action === 'accept') {
        friends.push({ a: request.from, b: actor, since: Date.now() });
      }
      schedulePersist();
      pushSocial(request.from, request.to, actor);
      ackAction(ws, id);
      return;
    }
    if (action === 'cancel') {
      const index = friendRequests.findIndex(request => request.id === id && userKey(request.from) === actorKey);
      if (index === -1) {
        reject(ws, 'NO_REQUEST', 'That friend request is no longer available', id);
        return;
      }
      const [request] = friendRequests.splice(index, 1);
      schedulePersist();
      pushSocial(request.from, request.to);
      ackAction(ws, id);
      return;
    }
    // remove (unfriend)
    const target = normalizeName(message.target);
    const targetKey = userKey(target);
    const index = targetKey ? friends.findIndex(friend => (userKey(friend.a) === actorKey && userKey(friend.b) === targetKey)
        || (userKey(friend.a) === targetKey && userKey(friend.b) === actorKey)) : -1;
    if (index === -1) {
      reject(ws, 'NOT_FRIENDS', `You and ${target || 'that user'} are not friends`, id);
      return;
    }
    friends.splice(index, 1);
    for (let i = friendRequests.length - 1; i >= 0; i -= 1) {
      const request = friendRequests[i];
      const pair = friendPairKey(request.from, request.to);
      if (pair === friendPairKey(actor, target)) friendRequests.splice(i, 1);
    }
    schedulePersist();
    pushSocial(actor, target);
    ackAction(ws, id);
  }
  function handleDm(ws, message) {
    if (!isValidMessageId(message.id)) {
      reject(ws, 'BAD_DM', 'Invalid message id');
      return;
    }
    const existing = recentById.get(message.id);
    if (existing) {
      const replay = { ...existing, replay: true };
      replay.audience = dmAudience(existing);
      send(ws, replay);
      return;
    }
    const from = normalizeName(message.name);
    const to = normalizeName(message.to);
    const serverId = typeof message.server === 'string' ? message.server.slice(0, 16) : '';
    const fromKey = userKey(from);
    const toKey = userKey(to);
    if (!fromKey || !toKey || !serverId) {
      reject(ws, 'BAD_DM', 'Invalid direct message', message.id);
      return;
    }
    if (fromKey === toKey) {
      reject(ws, 'BAD_DM', 'Pick a friend to message', message.id);
      return;
    }
    if (!accounts.has(fromKey) || !accounts.has(toKey)) {
      reject(ws, 'NOT_FRIENDS', `You can only message friends — ${to} has not accepted yet`, message.id);
      return;
    }
    if (!friendshipBetween(from, to)) {
      reject(ws, 'NOT_FRIENDS', `You can only message friends — ${to} has not accepted yet`, message.id);
      return;
    }
    const kind = message.kind === 'passkey' ? 'passkey' : 'text';
    let text = '';
    let channel = '';
    let passkey = '';
    if (kind === 'passkey') {
      channel = normalizeChannel(message.channel);
      const entry = channel ? channels.get(channel) : null;
      if (!entry) {
        reject(ws, 'BAD_CHANNEL', 'That group is not available', message.id);
        return;
      }
      if (!isAdmin(entry, from)) {
        reject(ws, 'FORBIDDEN', `Only the admin of #${entry.name} can share its passkey`, message.id);
        return;
      }
      // The broker stamps the current passkey; clients never supply it.
      passkey = entry.passkey;
      text = 'Group passkey for #' + entry.name; } else { text = normalizeText(message.text);
      if (!text) {
        reject(ws, 'BAD_DM', 'Invalid direct message', message.id);
        return;
      }
    }
    const incomingClock = Number.isFinite(message.lamport) ? Math.max(0, Math.floor(message.lamport)) : 0;
    const incomingVc = normalizeVectorClock(message.vc);
    lamport = Math.max(lamport, incomingClock) + 1; // Lamport receive rule
    seq += 1;
    const accepted = { type: 'dm', id: message.id, seq, dm: dmIdFor(from, to), from, to, text, server: serverId, lamport, time: Date.now(), };
    if (kind === 'passkey') {
      accepted.kind = 'passkey';
      accepted.channel = channel;
      accepted.passkey = passkey;
    }
    if (Object.keys(incomingVc).length > 0) accepted.vc = incomingVc;
    dms.push(accepted);
    trimDms(accepted.dm);
    recentById.set(accepted.id, accepted);
    if (recentById.size > RECENT_ID_LIMIT) recentById.delete(recentById.keys().next().value);
    schedulePersist();
    broadcast({ ...accepted, audience: [fromKey, toKey] });
  }
  function handleDmOpen(ws, message) {
    const requestId = message.id;
    const actor = normalizeName(message.name);
    const target = normalizeName(message.to);
    if (!isValidMessageId(requestId) || !userKey(actor) || !userKey(target)) {
      reject(ws, 'BAD_DM', 'Invalid direct message request', isValidMessageId(requestId) ? requestId : undefined);
      return;
    }
    if (!friendshipBetween(actor, target)) {
      reject(ws, 'NOT_FRIENDS', 'You can only open a chat with friends', requestId);
      return;
    }
    const dm = dmIdFor(actor, target);
    send(ws, { type: 'dm-history', audience: userKey(actor), id: requestId, dm, with: target, history: dms.filter(item => item.dm === dm).slice(-DM_HISTORY_LIMIT), });
  }
  function handleChat(ws, message) {
    if (!isValidMessageId(message.id)) {
      reject(ws, 'BAD_MESSAGE', 'Invalid message id');
      return;
    }
    const name = normalizeName(message.name);
    const text = normalizeText(message.text);
    const serverId = typeof message.server === 'string' ? message.server.slice(0, 16) : '';
    const incomingClock = Number.isFinite(message.lamport) ? Math.max(0, Math.floor(message.lamport)) : 0;
    const incomingVc = normalizeVectorClock(message.vc);
    if (!name || !text || !serverId) {
      reject(ws, 'BAD_MESSAGE', 'Invalid message', message.id);
      return;
    }
    // Messages always belong to an existing, user-created group and only
    // current members may write. This is the broker-side backstop for stale
    // sessions that still believe they are in a channel.
    const channel = normalizeChannel(message.channel);
    const entry = channel ? channels.get(channel) : null;
    if (!channel || !entry) {
      reject(ws, 'BAD_CHANNEL', 'That group does not exist', message.id);
      return;
    }
    if (!memberOf(entry, name)) {
      reject(ws, 'FORBIDDEN', 'You are not a member of that group', message.id);
      return;
    }
    // A client may retry after reconnecting. Return the already-sequenced
    // message to the requesting server instead of creating a second message.
    const existing = recentById.get(message.id);
    if (existing) {
      send(ws, { ...existing, replay: true });
      return;
    }
    // Replies carry their parent's id so causal order is kept on every replica.
    let replyTo = null;
    if (message.replyTo !== undefined && message.replyTo !== null && message.replyTo !== '') {
      if (!isValidMessageId(message.replyTo)) {
        reject(ws, 'BAD_REPLY', 'Invalid reply target', message.id);
        return;
      }
      const parent = recentById.get(message.replyTo) || history.find(item => item.id === message.replyTo);
      if (!parent || parent.type !== 'chat' || (parent.type === 'chat' && channelOf(parent) !== channel)) {
        reject(ws, 'BAD_REPLY', 'Reply target is not available', message.id);
        return;
      }
      // Causal reply rule: the sender's vector must have seen the parent
      // (strictly dominate it), not just reference its id.
      if (Object.keys(normalizeVectorClock(parent.vc)).length > 0 && compareVectorClocks(incomingVc, parent.vc) !== 'after') {
        reject(ws, 'BAD_REPLY', 'Reply parent has not been seen yet (causal order)', message.id);
        return;
      }
      replyTo = message.replyTo;
    }
    lamport = Math.max(lamport, incomingClock) + 1; // Lamport receive rule
    seq += 1;
    const accepted = { type: 'chat', id: message.id, seq, channel, name, text, server: serverId, lamport, time: Date.now(), };
    if (Object.keys(incomingVc).length > 0) accepted.vc = incomingVc;
    if (replyTo) accepted.replyTo = replyTo;
    rememberMessage(accepted);
    totalMessages += 1;
    schedulePersist();
    broadcast(accepted);
  }
  // One vote per username per message. value: 1 up, -1 down, 0 takes it back.
  function handleVote(ws, message) {
    const name = normalizeName(message.name);
    if (!name || ![-1, 0, 1].includes(message.value)) {
      reject(ws, 'BAD_VOTE', 'Invalid vote', message.id);
      return;
    }
    const target = history.find(item => item.id === message.id);
    if (!target) return; // already dropped out of the history
    const targetChannel = normalizeChannel(channelOf(target));
    const targetEntry = targetChannel ? channels.get(targetChannel) : null;
    if (!targetEntry || !memberOf(targetEntry, name)) {
      reject(ws, 'FORBIDDEN', 'You are not a member of that group');
      return;
    }
    const votes = new Map(Object.entries(target.votes || {}));
    if (message.value === 0) votes.delete(name);
    else votes.set(name, message.value);
    target.votes = Object.fromEntries(votes);
    schedulePersist();
    broadcast({ type: 'vote', id: target.id, votes: target.votes, channel: channelOf(target) });
  }
  // Private messages live in their own log, so edits, deletes and reactions
  // are validated against the DM participants and routed only to those two
  // user keys instead of a group channel.
  function handleDmMutation(ws, message, name, serverId) {
    const type = message.type;
    if (!['edit', 'delete', 'reaction'].includes(type)) {
      reject(ws, 'BAD_EVENT', 'That action is not available in private chats', message.id);
      return;
    }
    const dmKey = typeof message.dm === 'string' ? message.dm : '';
    const target = dms.find(item => item.id === message.target && item.dm === dmKey);
    if (!target) {
      reject(ws, 'BAD_TARGET', 'Message not found', message.id);
      return;
    }
    const fromKey = userKey(target.from);
    const toKey = userKey(target.to);
    const actorKey = userKey(name);
    if (actorKey !== fromKey && actorKey !== toKey) {
      reject(ws, 'FORBIDDEN', 'That conversation is private', message.id);
      return;
    }
    if (target.deleted) {
      reject(ws, 'MESSAGE_DELETED', 'Message has been deleted', message.id);
      return;
    }
    const event = { type, id: message.id, target: target.id, dm: target.dm, name, server: serverId, time: Date.now(), };
    if (type === 'edit') {
      if (actorKey !== fromKey) {
        reject(ws, 'FORBIDDEN', 'You can only edit your own messages', message.id);
        return;
      }
      if (target.kind === 'passkey') {
        reject(ws, 'FORBIDDEN', 'Shared group codes cannot be edited — regenerate the passkey and share it again', message.id);
        return;
      }
      const text = normalizeText(message.text);
      if (!text) {
        reject(ws, 'BAD_MESSAGE', 'Invalid message text', message.id);
        return;
      }
      event.text = text; } else if (type === 'delete') {
      if (actorKey !== fromKey) {
        reject(ws, 'FORBIDDEN', 'You can only delete your own messages', message.id);
        return;
      }
      event.tombstone = true; } else { if (!isValidReaction(message.emoji)) {
        reject(ws, 'BAD_REACTION', 'Unsupported reaction', message.id);
        return;
      }
      event.emoji = message.emoji;
      event.active = !(target.reactions && target.reactions[event.emoji] && target.reactions[event.emoji][name]);
    }
    const incomingClock = Number.isFinite(message.lamport) ? Math.max(0, Math.floor(message.lamport)) : 0;
    const incomingVc = normalizeVectorClock(message.vc);
    lamport = Math.max(lamport, incomingClock) + 1;
    seq += 1;
    event.seq = seq;
    event.lamport = lamport;
    if (Object.keys(incomingVc).length > 0) event.vc = incomingVc;
    applyEvent(target, event);
    recentById.set(event.id, event);
    if (recentById.size > RECENT_ID_LIMIT) recentById.delete(recentById.keys().next().value);
    schedulePersist();
    broadcast({ ...event, audience: [fromKey, toKey] });
  }
  // Edits, deletes, reactions and pins are append-only sequenced events. They
  // get their own seq + Lamport timestamp, are applied to the materialized
  // history view, and are broadcast as events to every replica.
  function handleMutation(ws, message) {
    const type = message.type;
    if (!isValidMessageId(message.id)) {
      reject(ws, 'BAD_EVENT', 'Invalid event id', message.id);
      return;
    }
    // Replay the original event for a retried id instead of applying it twice.
    const existing = recentById.get(message.id);
    if (existing) {
      const replay = { ...existing, replay: true };
      if (existing.dm) replay.audience = dmAudience(existing);
      send(ws, replay);
      return;
    }
    const name = normalizeName(message.name);
    const serverId = typeof message.server === 'string' ? message.server.slice(0, 16) : '';
    if (!name || !serverId) {
      reject(ws, 'BAD_TARGET', 'Message not found', message.id);
      return;
    }
    if (typeof message.dm === 'string' && message.dm) {
      handleDmMutation(ws, message, name, serverId);
      return;
    }
    const target = history.find(item => item.id === message.target);
    if (!target) {
      reject(ws, 'BAD_TARGET', 'Message not found', message.id);
      return;
    }
    const targetChannel = normalizeChannel(channelOf(target));
    const targetEntry = targetChannel ? channels.get(targetChannel) : null;
    if (!targetEntry || !memberOf(targetEntry, name)) {
      reject(ws, 'FORBIDDEN', 'You are not a member of that group', message.id);
      return;
    }
    if (target.deleted) {
      reject(ws, 'MESSAGE_DELETED', 'Message has been deleted', message.id);
      return;
    }
    const event = { type, id: message.id, target: target.id, channel: channelOf(target), name, server: serverId, time: Date.now(), };
    if (type === 'edit') {
      if (target.name !== name) {
        reject(ws, 'FORBIDDEN', 'You can only edit your own messages', message.id);
        return;
      }
      const text = normalizeText(message.text);
      if (!text) {
        reject(ws, 'BAD_MESSAGE', 'Invalid message text', message.id);
        return;
      }
      event.text = text; } else if (type === 'delete') {
      if (target.name !== name) {
        reject(ws, 'FORBIDDEN', 'You can only delete your own messages', message.id);
        return;
      }
      event.tombstone = true; } else if (type === 'reaction') {
      if (!isValidReaction(message.emoji)) {
        reject(ws, 'BAD_REACTION', 'Unsupported reaction', message.id);
        return;
      }
      event.emoji = message.emoji;
      event.active = !(target.reactions && target.reactions[event.emoji] && target.reactions[event.emoji][name]); } else if (type === 'pin') {
      if (typeof message.pinned !== 'boolean') {
        reject(ws, 'BAD_PIN', 'Invalid pin state', message.id);
        return;
      }
      event.pinned = message.pinned; } else { reject(ws, 'BAD_EVENT', 'Unknown event type', message.id);
      return;
    }
    const incomingClock = Number.isFinite(message.lamport) ? Math.max(0, Math.floor(message.lamport)) : 0;
    const incomingVc = normalizeVectorClock(message.vc);
    lamport = Math.max(lamport, incomingClock) + 1;
    seq += 1;
    event.seq = seq;
    event.lamport = lamport;
    if (Object.keys(incomingVc).length > 0) event.vc = incomingVc;
    applyEvent(target, event);
    events.push(event);
    if (events.length > EVENT_LOG_LIMIT) events.shift();
    recentById.set(event.id, event);
    if (recentById.size > RECENT_ID_LIMIT) recentById.delete(recentById.keys().next().value);
    schedulePersist();
    broadcast(event);
  }
  function handleTyping(ws, message) {
    const name = normalizeName(message.name);
    const channel = normalizeChannel(message.channel);
    const entry = channel ? channels.get(channel) : null;
    if (name && entry && memberOf(entry, name)) broadcast({ type: 'typing', name, channel });
  }
  // A user names a new group. The broker checks the name is free, makes the
  // creator the admin, generates the first passkey, gives the creation its own
  // seq + Lamport timestamp, persists it and broadcasts the public directory
  // entry. The passkey travels only to the admin through a routed frame.
  function handleChannelCreate(ws, message) {
    if (!isValidMessageId(message.id)) {
      reject(ws, 'BAD_EVENT', 'Invalid request id', message.id);
      return;
    }
    const existingById = recentById.get(message.id);
    if (existingById) {
      send(ws, { ...existingById, replay: true });
      return;
    }
    const name = normalizeName(message.createdBy);
    const serverId = typeof message.server === 'string' ? message.server.slice(0, 16) : '';
    const channel = normalizeChannel(message.channel);
    if (!name || !serverId) {
      reject(ws, 'BAD_CHANNEL', 'Invalid group request', message.id);
      return;
    }
    if (!accounts.has(userKey(name))) {
      reject(ws, 'FORBIDDEN', 'Sign in to create a group', message.id);
      return;
    }
    if (!channel) {
      reject(ws, 'BAD_CHANNEL', 'Group names need letters or numbers', message.id);
      return;
    }
    if (isReservedChannel(channel)) {
      reject(ws, 'BAD_CHANNEL', 'That group name is reserved', message.id);
      return;
    }
    if (channels.has(channel)) {
      reject(ws, 'BAD_CHANNEL', 'A group with that name already exists', message.id);
      return;
    }
    if (channels.size >= MAX_CHANNELS) {
      reject(ws, 'BAD_CHANNEL', 'Group limit reached', message.id);
      return;
    }
    const incomingClock = Number.isFinite(message.lamport) ? Math.max(0, Math.floor(message.lamport)) : 0;
    const incomingVc = normalizeVectorClock(message.vc);
    lamport = Math.max(lamport, incomingClock) + 1;
    seq += 1;
    const time = Date.now();
    const entry = { name: channel, createdBy: name, admin: name, passkey: generatePasskey(), createdAt: time, seq, lamport,
      members: [{ name, role: 'admin', joinedAt: time }], joinRequests: [], };
    const event = { type: 'channel', id: message.id, channel, createdBy: name, server: serverId, seq, lamport, time, memberCount: 1, };
    if (Object.keys(incomingVc).length > 0) event.vc = incomingVc;
    channels.set(channel, entry);
    events.push(event);
    if (events.length > EVENT_LOG_LIMIT) events.shift();
    recentById.set(event.id, event);
    if (recentById.size > RECENT_ID_LIMIT) recentById.delete(recentById.keys().next().value);
    schedulePersist();
    broadcast(event);
    pushChannelAdmin(entry);
    pushSocial(name);
  }
function joinCooldownKey(channel, name) { return channel + '\u0000' + userKey(name); }
  function clearJoinRequestFor(entry, name) {
    const key = userKey(name);
    if (!entry || !Array.isArray(entry.joinRequests) || !key) return false;
    const index = entry.joinRequests.findIndex(request => userKey(request.user) === key);
    if (index === -1) return false;
    entry.joinRequests.splice(index, 1);
    joinRequestCooldown.delete(joinCooldownKey(entry.name, name));
    return true;
  }
  function handleChannelJoinRequest(ws, message) {
    const id = message.id;
    const actor = normalizeName(message.name);
    const actorKey = userKey(actor);
    const channel = normalizeChannel(message.channel);
    if (!isValidMessageId(id) || !actorKey || !channel) {
      reject(ws, 'BAD_CHANNEL', 'Invalid group request', isValidMessageId(id) ? id : undefined);
      return;
    }
    if (!accounts.has(actorKey)) {
      reject(ws, 'FORBIDDEN', 'Sign in to request to join', id);
      return;
    }
    const entry = channels.get(channel);
    if (!entry) {
      reject(ws, 'BAD_CHANNEL', 'That group is not available', id);
      return;
    }
    if (memberOf(entry, actor)) {
      reject(ws, 'ALREADY_MEMBER', `You are already a member of #${channel}`, id);
      return;
    }
    const existing = entry.joinRequests.find(request => userKey(request.user) === actorKey);
    if (existing) {
      if (existing.id === id) ackAction(ws, id);
      else reject(ws, 'ALREADY_REQUESTED', `You already asked to join #${channel}`, id);
      pushSocial(actor, entry.admin);
      return;
    }
    if (entry.joinRequests.length >= MAX_JOIN_REQUESTS_PER_CHANNEL) {
      reject(ws, 'JOIN_LIMIT', `#${channel} has too many pending requests`, id);
      return;
    }
    let pendingForActor = 0;
    for (const other of channels.values()) if (other.joinRequests.some(request => userKey(request.user) === actorKey)) pendingForActor += 1;
    if (pendingForActor >= MAX_JOIN_REQUESTS_PER_USER) {
      reject(ws, 'JOIN_LIMIT', 'Too many pending group requests', id);
      return;
    }
    const cooldownKey = joinCooldownKey(channel, actor);
    if ((joinRequestCooldown.get(cooldownKey) || 0) > Date.now()) {
      reject(ws, 'JOIN_COOLDOWN', `Please wait a moment before asking #${channel} again`, id);
      return;
    }
    entry.joinRequests.push({ id, user: actor, at: Date.now() });
    schedulePersist();
    pushSocial(actor, entry.admin);
    ackAction(ws, id);
  }
  function handleChannelJoinCancel(ws, message) {
    const id = message.id;
    const actor = normalizeName(message.name);
    const actorKey = userKey(actor);
    const channel = normalizeChannel(message.channel);
    if (!isValidMessageId(id) || !actorKey || !channel) {
      reject(ws, 'BAD_CHANNEL', 'Invalid group request', isValidMessageId(id) ? id : undefined);
      return;
    }
    const entry = channels.get(channel);
    if (!entry) {
      reject(ws, 'BAD_CHANNEL', 'That group is not available', id);
      return;
    }
    const index = entry.joinRequests.findIndex(request => request.id === id && userKey(request.user) === actorKey);
    if (index === -1) {
      reject(ws, 'NO_REQUEST', 'That join request is no longer pending', id);
      pushSocial(actor, entry.admin);
      return;
    }
    entry.joinRequests.splice(index, 1);
    joinRequestCooldown.delete(joinCooldownKey(channel, actor));
    schedulePersist();
    pushSocial(actor, entry.admin);
    ackAction(ws, id);
  }
  function handleChannelJoinDecide(ws, message) {
    const actionId = message.id;
    const actor = normalizeName(message.name);
    const channel = normalizeChannel(message.channel);
    const requestId = message.requestId;
    const approve = message.approve === true;
    if (!isValidMessageId(actionId) || !isValidMessageId(requestId) || !userKey(actor) || !channel) {
      reject(ws, 'BAD_CHANNEL', 'Invalid join-request decision', isValidMessageId(actionId) ? actionId : undefined);
      return;
    }
    const entry = channels.get(channel);
    if (!entry) {
      reject(ws, 'BAD_CHANNEL', 'That group is not available', actionId);
      return;
    }
    if (!isAdmin(entry, actor)) {
      reject(ws, 'FORBIDDEN', 'Only the group admin can answer join requests', actionId);
      return;
    }
    const index = entry.joinRequests.findIndex(request => request.id === requestId);
    if (index === -1) {
      reject(ws, 'NO_REQUEST', 'That join request is no longer pending', actionId);
      return;
    }
    const request = entry.joinRequests[index];
    if (approve) {
      if (!memberOf(entry, request.user)) {
        if (entry.members.length >= MAX_CHANNEL_MEMBERS) {
          reject(ws, 'CHANNEL_FULL', `#${channel} is full`, actionId);
          return;
        }
        entry.members.push({ name: request.user, role: 'member', joinedAt: Date.now() });
      }
      entry.joinRequests.splice(index, 1);
      joinRequestCooldown.delete(joinCooldownKey(channel, request.user));
      schedulePersist();
      broadcastChannelMeta(entry);
      pushChannelAdmin(entry);
      pushSocial(entry.admin, request.user);
      broadcast({ type: 'channel-join-result', audience: [userKey(request.user)], channel, approved: true, by: actor, requestId: request.id, });
      ackAction(ws, actionId);
      return;
    }
    entry.joinRequests.splice(index, 1);
    joinRequestCooldown.set(joinCooldownKey(channel, request.user), Date.now() + JOIN_REQUEST_COOLDOWN_MS);
    schedulePersist();
    pushSocial(entry.admin, request.user);
    broadcast({ type: 'channel-join-result', audience: [userKey(request.user)], channel, approved: false, by: actor, requestId: request.id, });
    ackAction(ws, actionId);
  }
  function handleChannelEnter(ws, message) {
    const id = message.id;
    const actor = normalizeName(message.name);
    const channel = normalizeChannel(message.channel);
    const passkey = normalizePasskey(message.passkey);
    if (!isValidMessageId(id) || !actor || !channel) {
      reject(ws, 'BAD_CHANNEL', 'Invalid group request', isValidMessageId(id) ? id : undefined);
      return;
    }
    if (!accounts.has(userKey(actor))) {
      reject(ws, 'FORBIDDEN', 'Sign in to join a group', id);
      return;
    }
    const entry = channels.get(channel);
    if (!entry) {
      reject(ws, 'BAD_CHANNEL', 'That group is not available', id);
      return;
    }
    let member = memberOf(entry, actor);
    let joined = false;
    if (!member) {
      if (!passkey) {
        reject(ws, 'BAD_PASSKEY', `#${channel} needs a passkey to join`, id);
        return;
      }
      if (passkey !== normalizePasskey(entry.passkey)) {
        reject(ws, 'BAD_PASSKEY', 'That passkey is not correct', id);
        return;
      }
      if (entry.members.length >= MAX_CHANNEL_MEMBERS) {
        reject(ws, 'CHANNEL_FULL', `#${channel} is full`, id);
        return;
      }
      member = { name: actor, role: 'member', joinedAt: Date.now() };
      entry.members.push(member);
      joined = true;
    }
    const clearedRequest = clearJoinRequestFor(entry, actor);
    if (joined) {
      schedulePersist();
      broadcastChannelMeta(entry);
      pushChannelAdmin(entry); // admin sees the updated member list
      pushSocial(actor, entry.admin); } else if (clearedRequest) {
      schedulePersist();
      pushChannelAdmin(entry);
      pushSocial(actor, entry.admin); } else if (isAdmin(entry, actor)) {
      // Always refresh the admin's passkey + member list on enter so admins
      // recover their passkey after a broker restart.
      pushChannelAdmin(entry);
    }
    send(ws, { type: 'channel-access', id, channel, name: actor, role: member.role, joined, });
  }
  function handleChannelKey(ws, message) {
    const id = message.id;
    const actor = normalizeName(message.name);
    const channel = normalizeChannel(message.channel);
    if (!isValidMessageId(id)) {
      reject(ws, 'BAD_CHANNEL', 'Invalid group request', id);
      return;
    }
    const entry = channels.get(channel);
    if (!entry) {
      reject(ws, 'BAD_CHANNEL', 'That group is not available', id);
      return;
    }
    if (!isAdmin(entry, actor)) {
      reject(ws, 'FORBIDDEN', 'Only the group admin can change the passkey', id);
      return;
    }
    entry.passkey = generatePasskey();
    schedulePersist();
    pushChannelAdmin(entry);
    pushSocial(entry.admin);
    ackAction(ws, id);
  }
  function handleChannelRemove(ws, message) {
    const id = message.id;
    const actor = normalizeName(message.name);
    const channel = normalizeChannel(message.channel);
    const target = normalizeName(message.target);
    if (!isValidMessageId(id)) {
      reject(ws, 'BAD_CHANNEL', 'Invalid group request', id);
      return;
    }
    const entry = channels.get(channel);
    if (!entry) {
      reject(ws, 'BAD_CHANNEL', 'That group is not available', id);
      return;
    }
    if (!isAdmin(entry, actor)) {
      reject(ws, 'FORBIDDEN', 'Only the group admin can remove members', id);
      return;
    }
    if (!userKey(target)) {
      reject(ws, 'BAD_CHANNEL', 'Choose a member to remove', id);
      return;
    }
    if (isAdmin(entry, target)) {
      reject(ws, 'FORBIDDEN', 'The group admin cannot be removed', id);
      return;
    }
    const index = entry.members.findIndex(member => userKey(member.name) === userKey(target));
    if (index === -1) {
      reject(ws, 'NOT_MEMBER', `${target} is not a member of #${channel}`, id);
      return;
    }
    entry.members.splice(index, 1);
    schedulePersist();
    broadcastChannelMeta(entry);
    broadcast({ type: 'channel-removed', audience: [userKey(target)], channel, name: target, by: actor });
    pushChannelAdmin(entry);
    pushSocial(...entry.members.map(item => item.name), target);
    ackAction(ws, id);
  }
  function handleChannelLeave(ws, message) {
    const id = message.id;
    const actor = normalizeName(message.name);
    const channel = normalizeChannel(message.channel);
    if (!isValidMessageId(id) || !userKey(actor) || !channel) {
      reject(ws, 'BAD_CHANNEL', 'Invalid group request', isValidMessageId(id) ? id : undefined);
      return;
    }
    const entry = channels.get(channel);
    if (!entry) {
      reject(ws, 'BAD_CHANNEL', 'That group is not available', id);
      return;
    }
    if (!memberOf(entry, actor)) {
      reject(ws, 'NOT_MEMBER', `You are not a member of #${channel}`, id);
      return;
    }
    const result = removeMemberFromChannel(entry, actor, { reason: 'leave' });
    if (!result.removed) {
      reject(ws, 'NOT_MEMBER', `You are not a member of #${channel}`, id);
      return;
    }
    ackAction(ws, id);
  }
  function deleteAccount(account) {
    const key = account.key;
    const name = account.name;
    const contacts = new Set();
    // Remove the account from every group: normal members are removed, an
    // admin passes the group to the oldest remaining joiner (passkey rotates),
    // and a sole-member group is deleted and purged.
    for (const entry of [...channels.values()]) {
      if (!channels.has(entry.name)) continue;
      if (memberOf(entry, name)) {
        removeMemberFromChannel(entry, name, { reason: 'account-deleted', notifyLeaver: false }); } else if (clearJoinRequestFor(entry, name)) {
        pushChannelAdmin(entry);
        pushSocial(entry.admin);
        if (entry.admin && userKey(entry.admin) !== key) contacts.add(userKey(entry.admin));
      }
    }
    // Friendships, pending requests and private conversations involving the
    // deleted account are removed for both sides.
    for (let i = friends.length - 1; i >= 0; i -= 1) {
      const friend = friends[i];
      const aKey = userKey(friend.a);
      const bKey = userKey(friend.b);
      if (aKey !== key && bKey !== key) continue;
      const otherKey = aKey === key ? bKey : aKey;
      if (otherKey) contacts.add(otherKey);
      friends.splice(i, 1);
    }
    for (let i = friendRequests.length - 1; i >= 0; i -= 1) {
      const request = friendRequests[i];
      const fromKey = userKey(request.from);
      const toKey = userKey(request.to);
      if (fromKey !== key && toKey !== key) continue;
      const otherKey = fromKey === key ? toKey : fromKey;
      if (otherKey) contacts.add(otherKey);
      friendRequests.splice(i, 1);
    }
    for (const dm of dms) {
      const fromKey = userKey(dm.from);
      const toKey = userKey(dm.to);
      if (fromKey !== key && toKey !== key) continue;
      const otherKey = fromKey === key ? toKey : fromKey;
      if (otherKey) contacts.add(otherKey);
    }
    dms = dms.filter(dm => userKey(dm.from) !== key && userKey(dm.to) !== key);
    for (const [recentId, item] of [...recentById.entries()]) {
      if (!item) continue;
      if (item.type === 'dm') {
        if (userKey(item.from) === key || userKey(item.to) === key) recentById.delete(recentId); } else if (typeof item.dm === 'string' && item.dm) if (dmAudience(item).includes(key)) recentById.delete(recentId);
    }
    // Revoke every session and retire the username permanently.
    for (const [tokenHash, session] of [...sessions.entries()]) if (session.userKey === key) sessions.delete(tokenHash);
    accounts.delete(key);
    authFailures.delete(key);
    retiredUsernames.set(key, Date.now());
    const cooldownSuffix = '\u0000' + key;
    for (const cooldownKey of [...joinRequestCooldown.keys()]) if (cooldownKey.endsWith(cooldownSuffix)) joinRequestCooldown.delete(cooldownKey);
    schedulePersist();
    // Tell all live sessions of the deleted account first; affected contacts
    // get an explicit notice before their updated social snapshots arrive.
    broadcast({ type: 'account-deleted', audience: [key], name });
    contacts.delete(key);
    if (contacts.size > 0) {
      broadcast({ type: 'account-deleted-contact', audience: [...contacts], name });
      pushSocial(...contacts);
    }
  }
  async function handleAccountDelete(ws, message) {
    const id = message.id;
    const key = userKey(message.name);
    const password = typeof message.password === 'string' ? message.password : '';
    if (!isValidMessageId(id) || !key || !password || password.length > MAX_PASSWORD_LENGTH) {
      reject(ws, 'BAD_CREDENTIALS', 'Incorrect password', isValidMessageId(id) ? id : undefined);
      return;
    }
    const now = Date.now();
    let failures = authFailures.get(key);
    if (failures && failures.blockedUntil > now) {
      reject(ws, 'RATE_LIMIT', 'Too many attempts — try again in a moment', id);
      return;
    }
    if (failures && now - failures.firstAt > AUTH_FAILURE_WINDOW_MS && failures.blockedUntil <= now) {
      authFailures.delete(key);
      failures = null;
    }
    const account = accounts.get(key);
    if (!account) {
      recordAuthFailure(key);
      reject(ws, 'BAD_CREDENTIALS', 'Incorrect password', id);
      return;
    }
    if (pendingDeletions.has(key)) {
      reject(ws, 'IN_PROGRESS', 'Account deletion is already in progress', id);
      return;
    }
    pendingDeletions.add(key);
    try { const actual = (await hashPassword(password, account.salt)).toString('hex');
      if (!sameHash(actual, account.hash) || accounts.get(key) !== account) {
        if (accounts.get(key) === account) recordAuthFailure(key);
        reject(ws, 'BAD_CREDENTIALS', 'Incorrect password', id);
        return;
      }
      authFailures.delete(key);
      deleteAccount(account); } catch { reject(ws, 'DELETE_FAILED', 'Could not delete the account — try again', id); } finally { pendingDeletions.delete(key);
    }
  }
  function statsSnapshot() {
    const { users, statuses, channelUsers } = presenceSnapshot();
    const online = users.length;
    const idle = Object.values(statuses).filter(status => status === 'idle').length;
    return { type: 'stats', epoch, seq, lamport, historySize: history.length, historyLimit, totalMessages, totalDms: dms.length, eventsSize: events.length,
      friends: friends.length, connectedServers: servers.size, online, idle, channels: channelList().map(entry => ({ name: entry.name, createdBy: entry.createdBy,
        createdAt: entry.createdAt, seq: entry.seq || 0, memberCount: entry.memberCount, online: (channelUsers[entry.name] || []).length, })), };
  }
  wss.on('connection', ws => { ws.isAlive = true;
    servers.set(ws, { users: [], statuses: {}, channelUsers: {} });
    ws.on('pong', () => { ws.isAlive = true; });
    send(ws, { type: 'hello', epoch, seq, history, channels: channelList() });
    send(ws, statsSnapshot());
    ws.on('message', raw => { let message;
      try { message = JSON.parse(raw.toString()); } catch { reject(ws, 'BAD_JSON', 'Message is not valid JSON');
        return;
      }
      if (!message || typeof message !== 'object') {
        reject(ws, 'BAD_MESSAGE', 'Message must be an object');
        return;
      }
      if (message.type === 'presence') handlePresence(ws, message);
      else if (message.type === 'auth') handleAuth(ws, message).catch(() => {});
      else if (message.type === 'sync-social') handleSyncSocial(ws, message);
      else if (message.type === 'friend') handleFriend(ws, message);
      else if (message.type === 'dm') handleDm(ws, message);
      else if (message.type === 'dm-open') handleDmOpen(ws, message);
      else if (message.type === 'chat') handleChat(ws, message);
      else if (message.type === 'edit' || message.type === 'delete' || message.type === 'reaction' || message.type === 'pin') {
        handleMutation(ws, message); } else if (message.type === 'enter') handleChannelEnter(ws, message);
      else if (message.type === 'channel') handleChannelCreate(ws, message);
      else if (message.type === 'channel-key') handleChannelKey(ws, message);
      else if (message.type === 'channel-remove') handleChannelRemove(ws, message);
      else if (message.type === 'channel-leave') handleChannelLeave(ws, message);
      else if (message.type === 'channel-join-request') handleChannelJoinRequest(ws, message);
      else if (message.type === 'channel-join-cancel') handleChannelJoinCancel(ws, message);
      else if (message.type === 'channel-join-decide') handleChannelJoinDecide(ws, message);
      else if (message.type === 'account-delete') handleAccountDelete(ws, message).catch(() => {});
      else if (message.type === 'vote') handleVote(ws, message);
      else if (message.type === 'typing') handleTyping(ws, message);
      else reject(ws, 'BAD_TYPE', 'Unknown message type'); });
    ws.on('error', () => {}); // close handler performs cleanup
    ws.on('close', () => { servers.delete(ws);
      if (!closing) broadcastPresence(); }); });
  const heartbeat = setInterval(() => { for (const ws of wss.clients) {
      if (ws.isAlive === false) {
        ws.terminate();
        continue;
      }
      ws.isAlive = false;
      try { ws.ping(); } catch { ws.terminate();
      }
    } }, heartbeatMs);
  heartbeat.unref();
  const statsTimer = setInterval(() => { if (!closing && wss.clients.size > 0) broadcast(statsSnapshot()); }, statsIntervalMs);
  statsTimer.unref();
  async function close() {
    if (closing) return;
    closing = true;
    clearInterval(heartbeat);
    clearInterval(statsTimer);
    persistNow();
    for (const ws of wss.clients) ws.terminate();
    await new Promise(resolve => wss.close(() => resolve()));
  }
  return { wss, ready, close, get epoch() {
      return epoch; }, get history() {
      return history; }, get channels() {
      return channelList(); }, get friends() {
      return friends.map(friend => ({ ...friend })); }, get dms() {
      return dms.map(dm => ({ ...dm })); }, };
}
module.exports = { createBroker, MAX_FRAME_BYTES, RECENT_ID_LIMIT };
if (require.main === module) {
  const host = process.env.INTERNAL_HOST || '127.0.0.1';
  const port = Number(process.env.BROKER_PORT || 4100);
  const stateFile = process.env.DATA_FILE === 'none' ? null : (process.env.DATA_FILE || path.join(__dirname, 'data', 'broker-state.json'));
  const broker = createBroker({ host, port, historyLimit: Number(process.env.HISTORY_LIMIT || 50), stateFile, });
  broker.ready .then(actualPort => console.log(`[broker] listening on ws://${host}:${actualPort}`))
    .catch(err => { console.error(`[broker] failed to start: ${err.message}`);
      process.exit(1); });
  let stopping = false;
  const shutdown = () => { if (stopping) return;
    stopping = true;
    broker.close().finally(() => process.exit(0)); };
  process.once('SIGTERM', shutdown);
  process.once('SIGINT', shutdown);
}
