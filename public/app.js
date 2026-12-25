const $ = id => document.getElementById(id);
const SVG_NS = 'http://www.w3.org/2000/svg';
let ws = null, me = '', myServer = '';
let known = null; // who was online last time; null until the list includes us
let reconnectTimer = null, reconnectDelay = 1000, statusTimer = null, lastTypingSent = 0;
const MAX_RECONNECT_DELAY = 10000;
const typers = new Map(); // name -> timer
const REACTIONS = ['👍', '❤️', '😂', '🎉', '👀', '🔥'], IDLE_AFTER_MS = 60000, MAX_CHANNEL_LENGTH = 24, RESERVED_CHANNELS = new Set(['general']);
function isReservedChannel(name) { return RESERVED_CHANNELS.has(name); }
function userKey(value) { return String(value || '').toLowerCase(); }
let messages = []; // confirmed messages of the current group, sorted by broker seq
let messagesById = new Map();
let pending = new Map(); // id -> optimistic "sending…" message
let sortMode = 'new'; // 'new' (seq) | 'top' (votes) | 'clock' (Lamport)
let threadRootId = null; // focus a reply thread, null = all messages
let unreadAnchor = null; // first unread seq in the log
let unreadCount = 0;
let lastReadSeq = 0; // cursor for currentChannel, loaded from the per-group map
let replyTarget = null, editingId = null, editDraft = '', editFocusPending = false, pickerFor = null;
let inFlightEdit = new Map(); // event id -> { target, text } so a nack can restore the editor
let currentUsers = [];
let userStatuses = {}; // name -> 'online' | 'idle'
let myState = 'online', lastActivity = Date.now(), profileName = null, profileAnchor = null, clockAnchor = null;
let friendsList = [];      // { name, key, dm }
let incomingRequests = []; // { id, from, at }
let outgoingRequests = []; // { id, to, at }
let memberships = [];      // { channel, role, createdBy, members: [...] }
let adminGroups = [];      // { channel, passkey, requests: [{ id, name, at }] }
let joinRequests = [];     // my pending requests: { id, channel, at }
let joinActionId = null;   // request/action id currently in flight (my request or cancel)
let joinDecisionIds = new Map(); // admin decision action id -> request id
const pendingJoinDecisions = new Set(); // request ids currently being answered
const pendingFriend = new Set(); // friend request ids currently in flight
let sessionToken = '';
let authMode = 'login'; // 'login' | 'register'
let authBusy = false;
let pendingAuthRequest = null; // { id, mode, name?, password?, token? } sent when the socket opens
let dmInbox = new Map();   // dm id -> { lastId, name, text, kind, channel, at, unread }
let currentDm = null;      // dm id string ('dm:a|b') while a private chat is open
let currentDmWith = null;  // display name of the other participant
let dmMessages = [];       // confirmed DM messages of currentDm, sorted by seq
let dmById = new Map();
let pendingDm = new Map(); // id -> optimistic DM
let dmHistoryRequestId = null, dmHistoryLoading = false, dmShareOpen = false, dmNotice = '';
let activeView = 'welcome'; // 'welcome' | 'friends' | 'browse' | 'dm' | 'chat'
let chatsOpen = false;      // narrow-screen Chats drawer
let pendingEnter = null;    // { channel, passkey, source, requestId } while joining a group
let pendingLeave = null;    // { id, channel } while the broker removes our group membership
let pendingAccountDelete = null; // { id } while the broker verifies the password
let desiredPasskey = '';    // passkey to retry with after a reconnect
const MAX_VECTOR_ENTRIES = 64, PROCESS_ID_PATTERN = /^[A-Za-z0-9_-]{1,48}$/;
let clientSessionId = null, vectorClock = {};
function sessionKey() {
  if (clientSessionId) return clientSessionId;
  const raw = window.crypto?.randomUUID?.() || (Date.now().toString(16) + Math.random().toString(16).slice(2));
  clientSessionId = 'c-' + raw.replace(/[^A-Za-z0-9]/g, '').slice(0, 16);
  return clientSessionId;
}
function normalizeVectorClock(value) {
  const out = {};
  if (!value || typeof value !== 'object' || Array.isArray(value)) return out;
  const entries = Object.entries(value) .filter(([key, count]) => PROCESS_ID_PATTERN.test(key) && Number.isFinite(count) && count > 0)
    .map(([key, count]) => [key, Math.min(Number.MAX_SAFE_INTEGER, Math.floor(count))]) .sort(([a], [b]) => a.localeCompare(b));
  for (const [key, count] of entries.slice(0, MAX_VECTOR_ENTRIES)) out[key] = count;
  return out;
}
function mergeVectorClocks(a, b) {
  const left = normalizeVectorClock(a), right = normalizeVectorClock(b), out = {};
  for (const key of new Set([...Object.keys(left), ...Object.keys(right)])) out[key] = Math.max(left[key] || 0, right[key] || 0);
  return normalizeVectorClock(out);
}
function tickVectorClock(vc, processId) {
  if (!PROCESS_ID_PATTERN.test(String(processId || ''))) return normalizeVectorClock(vc);
  const next = normalizeVectorClock(vc);
  next[processId] = Math.min(Number.MAX_SAFE_INTEGER, (next[processId] || 0) + 1);
  return normalizeVectorClock(next);
}
function compareVectorClocks(a, b) {
  const left = normalizeVectorClock(a), right = normalizeVectorClock(b);
  let aGreater = false, bGreater = false;
  for (const key of new Set([...Object.keys(left), ...Object.keys(right)])) {
    const lv = left[key] || 0, rv = right[key] || 0;
    if (lv > rv) aGreater = true;
    else if (rv > lv) bGreater = true;
  }
  if (aGreater && bGreater) return 'concurrent';
  if (aGreater) return 'after';
  if (bGreater) return 'before';
  return 'equal';
}
function tickClientVector() {
  vectorClock = tickVectorClock(vectorClock, sessionKey());
  return { ...vectorClock };
}
function mergeClientVector(vc) {
  if (!vc) return;
  const incoming = normalizeVectorClock(vc);
  if (Object.keys(incoming).length > 0) vectorClock = mergeVectorClocks(vectorClock, incoming);
}
function hasVector(vc) { return Boolean(vc) && Object.keys(normalizeVectorClock(vc)).length > 0; }
function concurrentPeers(m) {
  if (!m || !hasVector(m.vc)) return [];
  return messages.filter(other => other.id !== m.id && hasVector(other.vc) && compareVectorClocks(m.vc, other.vc) === 'concurrent');
}
function directVectorCauses(m) {
  if (!m || !hasVector(m.vc)) return [];
  const earlier = messages.filter(other => other.id !== m.id && (other.seq || 0) < (m.seq || 0) && hasVector(other.vc) && compareVectorClocks(other.vc, m.vc) === 'before');
  const direct = earlier.filter(other => !earlier.some(later => later.id !== other.id && compareVectorClocks(later.vc, other.vc) === 'after'));
  return direct.sort((a, b) => (a.seq || 0) - (b.seq || 0));
}
function vectorCausalCounts(m) {
  const counts = { past: 0, later: 0, concurrent: 0 };
  if (!m || !hasVector(m.vc)) return counts;
  for (const other of messages) {
    if (other.id === m.id || !hasVector(other.vc)) continue;
    const relation = compareVectorClocks(m.vc, other.vc);
    if (relation === 'after') counts.past += 1;
    else if (relation === 'before') counts.later += 1;
    else if (relation === 'concurrent') counts.concurrent += 1;
  }
  return counts;
}
let currentChannel = null; // the group this client is currently in (null = lobby)
let desiredChannel = null; // what to ask for on (re)connect
let selectedChannel = null; // highlighted row on the join screen
let pendingCreate = null; // { id, name, fromJoin } while a new group is being sequenced
let switchingTo = null; // channel name while an `enter` request is in flight
let channelsDir = []; // directory from the broker ({name, createdBy, createdAt, seq})
let statsChannels = []; // fallback directory from /stats ({..., online})
let channelUsers = {}; // channel -> online names, from presence
let channelPopOpen = false;
function readSeqMap() {
  try { const raw = localStorage.getItem('distchat-lastseq');
    if (!raw) return {};
    if (raw.trim().startsWith('{')) {
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === 'object') {
        const out = {};
        for (const [channel, value] of Object.entries(parsed)) {
          const n = Number(value);
          if (Number.isFinite(n) && n > 0) out[channel] = Math.floor(n);
        }
        return out;
      }
    }
    return {}; } catch { return {};
  }
}
function saveCursorSeq(channel, seq) {
  try { const map = readSeqMap();
    if (seq > 0) map[channel] = seq;
    else delete map[channel];
    localStorage.setItem('distchat-lastseq', JSON.stringify(map)); } catch { /* private mode */ }
}
function normalizeChannelInput(value) {
  let out = String(value || '') .trim() .toLowerCase() .replace(/[\s_]+/g, '-') .replace(/[^\p{L}\p{N}-]/gu, '') .replace(/-+/g, '-') .replace(/^-+|-+$/g, '');
  if (out.length > MAX_CHANNEL_LENGTH) out = out.slice(0, MAX_CHANNEL_LENGTH).replace(/-+$/g, '');
  return out;
}
function setDirectory(list) {
  if (!Array.isArray(list)) return;
  const out = [];
  for (const raw of list) {
    if (!raw || typeof raw.name !== 'string') continue;
    const name = normalizeChannelInput(raw.name);
    if (!name || isReservedChannel(name) || out.some(entry => entry.name === name)) continue;
    out.push({ name, createdBy: raw.createdBy || 'someone', createdAt: Number(raw.createdAt) || 0, seq: Number(raw.seq) || 0, });
  }
  channelsDir = out;
}
function mergedChannels() {
  const map = new Map();
  for (const raw of statsChannels) {
    if (!raw || typeof raw.name !== 'string') continue;
    const name = normalizeChannelInput(raw.name);
    if (!name || isReservedChannel(name)) continue;
    const prev = map.get(name) || {};
    map.set(name, { ...prev, ...raw, name, online: Number(raw.online) || 0 });
  }
  for (const raw of channelsDir) {
    if (!raw || typeof raw.name !== 'string') continue;
    const name = normalizeChannelInput(raw.name);
    if (!name || isReservedChannel(name)) continue;
    const prev = map.get(name) || {};
    map.set(name, { ...prev, ...raw, name, online: prev.online || 0 });
  }
  for (const [name, entry] of map) {
    if (Array.isArray(channelUsers[name])) entry.online = channelUsers[name].length;
    else if (!Number.isFinite(entry.online)) entry.online = 0;
  }
  return [...map.values()].sort((a, b) => (a.createdAt || 0) - (b.createdAt || 0) || (a.seq || 0) - (b.seq || 0) || a.name.localeCompare(b.name));
}
const COLORS = ['#b45309', '#0f766e', '#7c3aed', '#c2410c', '#be123c', '#1d4ed8', '#15803d', '#9d174d'];
function colorOf(name) {
  let hash = 0;
  for (const ch of String(name || '').toLowerCase()) hash = (hash * 31 + ch.codePointAt(0)) >>> 0;
  return COLORS[hash % COLORS.length];
}
function initials(name) {
  const words = String(name || '').split(/\s+/).filter(Boolean), first = [...(words[0] || '')], second = [...(words[1] || [])];
  return (second.length ? first[0] + second[0] : first.slice(0, 2).join('')).toUpperCase();
}
function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}
function avatar(name) {
  const node = el('span', 'avatar', initials(name) || '?');
  node.style.background = colorOf(name);
  node.setAttribute('aria-hidden', 'true');
  return node;
}
function setStatus(text, ms) {
  clearTimeout(statusTimer);
  $('statusLine').textContent = text;
  if (ms) statusTimer = setTimeout(() => { $('statusLine').textContent = ''; }, ms);
}
function scrollDown() { $('log').scrollTop = $('log').scrollHeight; }
function isNearBottom() {
  const log = $('log');
  return log.scrollHeight - log.scrollTop - log.clientHeight < 48;
}
function shortEpoch(epoch) { return typeof epoch === 'string' ? epoch.slice(0, 8) : '—'; }
function timeLabel(ms) {
  return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}
function cloneReactions(reactions) {
  const out = {};
  if (!reactions || typeof reactions !== 'object') return out;
  for (const [emoji, names] of Object.entries(reactions)) {
    if (names && typeof names === 'object' && Object.keys(names).length > 0) out[emoji] = { ...names };
  }
  return out;
}
function reactionTotal(reactions) {
  return Object.values(reactions || {}).reduce((sum, names) => sum + Object.keys(names || {}).length, 0);
}
function voteScore(votes) {
  return Object.values(votes || {}).reduce((sum, value) => sum + (Number(value) || 0), 0);
}
function preview(m, max = 58) {
  if (!m) return 'message unavailable';
  if (m.deleted) return 'deleted message';
  const text = String(m.text || '').replace(/\s+/g, ' ').trim();
  return text.length > max ? text.slice(0, max - 1) + '…' : text;
}
function logHistory(text, tag = 'sys') {
  const list = $('historyLog');
  if (!list) return;
  const item = el('li', 'hist-item');
  item.append( el('span', 'hist-time', new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })), el('span', 'hist-tag', tag), el('span', 'hist-text', text), );
  list.append(item);
  while (list.children.length > 180) list.firstElementChild.remove();
  list.scrollTop = list.scrollHeight;
}
function pulse(pathId, { delay = 0, dur = 520, reverse = false, color = 'var(--accent)', r = 3 } = {}) {
  const path = document.getElementById(pathId), layer = $('pulses');
  if (!path || !layer) return;
  const run = () => { const len = path.getTotalLength();
    if (!len) return;
    const dot = document.createElementNS(SVG_NS, 'circle');
    dot.setAttribute('r', String(r));
    dot.setAttribute('fill', color);
    layer.appendChild(dot);
    const start = performance.now(), step = now => { const t = Math.min(1, (now - start) / dur);
      const at = (reverse ? 1 - t : t) * len, pt = path.getPointAtLength(at);
      dot.setAttribute('cx', pt.x);
      dot.setAttribute('cy', pt.y);
      dot.setAttribute('opacity', t < 0.15 ? t / 0.15 : t > 0.85 ? (1 - t) / 0.15 : 1);
      if (t < 1) requestAnimationFrame(step);
      else dot.remove(); };
    requestAnimationFrame(step); };
  if (delay > 0) setTimeout(run, delay);
  else run();
}
const flashTimers = new Map();
function flashNode(id, ms = 650) {
  const node = $(id);
  if (!node) return;
  node.classList.add('active');
  clearTimeout(flashTimers.get(id));
  flashTimers.set(id, setTimeout(() => node.classList.remove('active'), ms));
}
let latestNodes = [];
function slotOf(serverId) {
  const i = latestNodes.findIndex(node => node.id === serverId);
  if (i >= 0 && i < 3) return i + 1;
  const m = String(serverId || '').match(/([123])$/);
  return m ? Number(m[1]) : 0;
}
function pulseEnter(serverId) {
  pulse('p-you-lb', { dur: 340 });
  const idx = slotOf(serverId);
  if (idx) pulse('p-lb-' + idx, { delay: 180, dur: 420 });
  flashNode('nodeYou');
  if (idx) flashNode('nodeS' + idx, 800);
}
function pulseSend(serverId) {
  pulse('p-you-lb', { dur: 300 });
  const idx = slotOf(serverId);
  if (idx) {
    pulse('p-lb-' + idx, { delay: 140, dur: 360 });
    pulse('p-s' + idx + '-broker', { delay: 420, dur: 420, color: 'var(--ok)' });
  }
  flashNode('nodeYou');
  setTimeout(() => flashNode('nodeBroker', 800), 760);
}
function pulseConfirmed(serverId) {
  for (let i = 1; i <= 3; i++) {
    pulse('p-s' + i + '-broker', { delay: 40 * i, dur: 420, reverse: true });
    pulse('p-lb-' + i, { delay: 360 + 40 * i, dur: 380, reverse: true });
  }
  pulse('p-you-lb', { delay: 640, dur: 300, reverse: true });
  flashNode('nodeSaved');
  setTimeout(() => flashNode('nodeBroker', 700), 150);
  setTimeout(() => flashNode('nodeYou', 800), 760);
  void serverId;
}
function pulseInbound(serverId) {
  const idx = slotOf(serverId) || 1;
  pulse('p-s' + idx + '-broker', { dur: 380, reverse: true, color: 'var(--ok)' });
  pulse('p-lb-' + idx, { delay: 280, dur: 340, reverse: true });
  pulse('p-you-lb', { delay: 500, dur: 280, reverse: true });
  setTimeout(() => flashNode('nodeYou', 800), 660);
}
function pulsePresence() {
  pulse('p-broker-online', { dur: 420, reverse: true });
  flashNode('nodeOnline', 700);
}
function updateYouNode() {
  const node = $('nodeYou');
  if (!node) return;
  node.classList.toggle('on', Boolean(myServer));
  $('youSub').textContent = myServer ? (currentChannel ? 'in #' + currentChannel : 'connected') : 'visiting';
}
function hereInChannel(users) {
  if (!currentChannel) return [];
  if (!channelUsers || Object.keys(channelUsers).length === 0) return users;
  return Array.isArray(channelUsers[currentChannel]) ? channelUsers[currentChannel] : [];
}
function statusOf(name) {
  if (name === me) return myState;
  if (userStatuses[name]) return userStatuses[name];
  return currentUsers.includes(name) ? 'online' : 'offline';
}
function statusDot(name) {
  const status = statusOf(name), dot = el('i', 'sdot ' + status);
  dot.setAttribute('aria-hidden', 'true');
  return dot;
}
function statusLabel(name) {
  const status = statusOf(name);
  return status === 'online' ? 'Online' : status === 'idle' ? 'Idle' : 'Offline';
}
function closePickerDom() {
  pickerFor = null;
  for (const node of document.querySelectorAll('.react-picker')) node.remove();
}
function openProfile(name, anchor) {
  closePickerDom();
  closeClockPop();
  profileName = name; profileAnchor = anchor;
  renderProfile(name);
  $('profilePop').hidden = false;
  const rect = anchor.getBoundingClientRect(), pop = $('profilePop').getBoundingClientRect();
  let left = Math.min(Math.max(8, rect.left), window.innerWidth - pop.width - 8), top = rect.bottom + 8;
  if (top + pop.height > window.innerHeight - 8) top = Math.max(8, rect.top - pop.height - 8);
  if (left < 8) left = 8;
  $('profilePop').style.left = left + 'px';
  $('profilePop').style.top = top + 'px';
  logHistory(`profile · ${name} stats derived from sequenced history window (${messages.length} messages) — materialized projection`, 'view');
}
function closeProfile() {
  const pop = $('profilePop');
  if (!pop || pop.hidden) return;
  pop.hidden = true; profileName = null;
  profileAnchor = null;
}
function renderProfile(name) {
  const pop = $('profilePop');
  if (!pop) return;
  closeClockPop();
  const own = messages.filter(m => m.name === name), alive = own.filter(m => !m.deleted), votes = alive.reduce((sum, m) => sum + voteScore(m.votes), 0);
  const reacts = alive.reduce((sum, m) => sum + reactionTotal(m.reactions), 0), replies = messages.filter(m => messagesById.get(m.replyTo)?.name === name).length;
  const seqs = own.map(m => m.seq).filter(Boolean), status = statusOf(name), head = el('div', 'profile-head');
  head.append(avatar(name));
  const who = el('div', 'profile-who'), title = el('div', 'profile-name');
  title.append(el('b', '', name));
  if (name === me) title.append(el('span', 'you', 'you'));
  who.append(title);
  const line = el('div', 'profile-status');
  line.append(el('i', 'sdot ' + status), el('span', '', statusLabel(name)));
  who.append(line);
  head.append(who);
  const stats = el('div', 'profile-stats'), stat = (label, value) => { const box = el('div', 'profile-stat');
    box.append(el('b', '', String(value)), el('span', '', label));
    return box; };
  stats.append(stat('messages', own.length), stat('votes', votes), stat('reactions', reacts), stat('replies', replies));
  const foot = el('p', 'profile-foot');
  foot.textContent = seqs.length ? `Derived from sequenced history: first seq #${Math.min(...seqs)}, latest #${Math.max(...seqs)}.` : 'No messages in the current history window yet.';
  pop.replaceChildren(head, stats, foot);
}
function closeClockPop() {
  const pop = $('clockPop');
  if (!pop || pop.hidden) return;
  pop.hidden = true; clockAnchor = null;
}
function clockKeyLabel(key) {
  if (key === clientSessionId) return 'you';
  return key.length > 13 ? key.slice(0, 11) + '…' : key;
}
function renderClockPop(m) {
  const pop = $('clockPop');
  if (!pop || !m) return;
  const head = el('div', 'clock-head');
  head.append(el('b', '', 'Vector clock'));
  head.append(el('span', '', `seq #${m.seq ?? '—'} · Lamport ${m.lamport ?? '—'}`));
  const coords = normalizeVectorClock(m.vc), entries = Object.entries(coords), section = (label, nodes) => { const box = el('div', 'clock-section');
    box.append(el('span', 'clock-label', label));
    box.append(...nodes);
    return box; };
  const chips = el('div', 'vec-chips');
  if (entries.length === 0) {
    chips.append(el('span', 'clock-empty', 'No vector recorded for this message')); } else { for (const [key, count] of entries) {
      const chip = el('span', 'vec-chip'), name = el('b', '', clockKeyLabel(key));
      name.title = key;
      chip.append(name, el('span', '', String(count)));
      chips.append(chip);
    }
  }
  const counts = vectorCausalCounts(m);
  const order = el('p', 'clock-line', entries.length === 0 ? 'This message predates vector clocks.' : `${counts.past} earlier · ${counts.later} later · ${counts.concurrent} concurrent`);
  const sections = [section('Coordinates', [chips]), order], peers = concurrentPeers(m);
  if (peers.length > 0) {
    const links = el('div', 'clock-links');
    for (const peer of peers.slice(0, 5)) {
      const btn = el('button', 'clock-link', `${peer.name}${peer.seq ? ' · #' + peer.seq : ''}`);
      btn.type = 'button'; btn.title = 'Neither message had seen the other when sent';
      btn.onclick = () => { closeClockPop(); scrollToMessage(peer.id); };
      links.append(btn);
    }
    if (peers.length > 5) links.append(el('span', 'clock-empty', `+${peers.length - 5} more`));
    sections.push(section('Concurrent with', [links]));
  }
  const causes = directVectorCauses(m), parent = m.replyTo ? messagesById.get(m.replyTo) : null;
  if (parent && !causes.some(c => c.id === parent.id)) causes.unshift(parent);
  const causeLinks = el('div', 'clock-links');
  if (causes.length === 0) {
    causeLinks.append(el('span', 'clock-empty', 'No earlier tracked messages')); } else { for (const cause of causes.slice(-6).reverse()) {
      const btn = el('button', 'clock-link', `${cause.name}${cause.seq ? ' · #' + cause.seq : ''}${cause.id === m.replyTo ? ' (reply parent)' : ''}`);
      btn.type = 'button';
      btn.title = cause.id === m.replyTo ? 'Causal parent referenced by replyTo and included in the vector' : 'Happened before this message in the vector clock';
      btn.onclick = () => { closeClockPop(); scrollToMessage(cause.id); };
      causeLinks.append(btn);
    }
    if (causes.length > 6) causeLinks.append(el('span', 'clock-empty', `+${causes.length - 6} earlier`));
  }
  sections.push(section('Caused by', [causeLinks]));
  const foot = el('p', 'clock-foot', 'Lamport time is one counter. Vector coordinates record what each session had seen, so independent sends stay concurrent.');
  pop.replaceChildren(head, ...sections, foot);
}
function openClockPop(m, anchor) {
  const pop = $('clockPop');
  if (!pop || !anchor) return;
  closeProfile();
  closePickerDom();
  clockAnchor = anchor;
  renderClockPop(m);
  pop.hidden = false;
  const rect = anchor.getBoundingClientRect(), size = pop.getBoundingClientRect();
  let left = Math.min(Math.max(8, rect.left), window.innerWidth - size.width - 8), top = rect.bottom + 8;
  if (top + size.height > window.innerHeight - 8) top = Math.max(8, rect.top - size.height - 8);
  if (left < 8) left = 8;
  pop.style.left = left + 'px'; pop.style.top = top + 'px';
  const entries = Object.entries(normalizeVectorClock(m.vc)), summary = entries.slice(0, 3).map(([key, count]) => `${clockKeyLabel(key)}:${count}`).join(' ') || 'none';
  logHistory(`vector clock · viewed seq #${m.seq ?? '?'} · [${summary}] · ${concurrentPeers(m).length} concurrent`, 'vector');
}
const VIEW_IDS = { welcome: 'welcomeView', friends: 'friendsView', browse: 'browseView', dm: 'dmView', chat: 'chatView', };
function showView(view) {
  activeView = view;
  for (const [name, id] of Object.entries(VIEW_IDS)) {
    const node = $(id);
    if (node) node.hidden = name !== view;
  }
  updateViewChrome();
  renderChatsSidebar();
}
function updateViewChrome() {
  const bars = $('directCount');
  if (bars) bars.textContent = friendsList.length ? String(friendsList.length) : '';
  const groups = $('groupsCount');
  if (groups) groups.textContent = memberships.length ? String(memberships.length) : '';
}
function closeDrawer() {
  if (!chatsOpen) return;
  chatsOpen = false;
  $('chatsPanel')?.classList.remove('open');
  const scrim = $('chatsScrim');
  if (scrim) scrim.hidden = true;
  $('chatsToggle')?.setAttribute('aria-expanded', 'false');
}
function toggleDrawer(force) {
  const next = typeof force === 'boolean' ? force : !chatsOpen;
  if (next === chatsOpen) return;
  chatsOpen = next;
  $('chatsPanel')?.classList.toggle('open', chatsOpen);
  const scrim = $('chatsScrim');
  if (scrim) scrim.hidden = !chatsOpen;
  $('chatsToggle')?.setAttribute('aria-expanded', String(chatsOpen));
  if (chatsOpen) $('chatsClose')?.focus();
}
function setJoinError(text) {
  const node = $('joinError');
  if (node) node.textContent = text || '';
}
function updateChannelUI() {
  const title = $('roomTitle');
  if (title) title.textContent = currentChannel ? '#' + currentChannel : '#group';
  const input = $('text');
  if (input) input.placeholder = currentChannel ? 'Message #' + currentChannel : 'Pick a group';
  const send = $('btn');
  if (send) send.disabled = !currentChannel || ws?.readyState !== WebSocket.OPEN;
  updateYouNode();
  updateGroupRequestBadge();
}
function isMemberChannel(channel) { return Boolean(channel) && memberships.some(entry => entry.channel === channel); }
function pendingJoinFor(channel) { return Boolean(channel) && joinRequests.find(request => request.channel === channel); }
function adminRequestsFor(channel) {
  const entry = adminGroups.find(group => group.channel === channel);
  return entry && Array.isArray(entry.requests) ? entry.requests : [];
}
function updateGroupRequestBadge() {
  const badge = $('groupRequestBadge');
  if (!badge) return;
  const count = currentChannel ? adminRequestsFor(currentChannel).length : 0;
  badge.hidden = count === 0; badge.textContent = count > 99 ? '99+' : String(count);
}
function makeChannelRow(entry, { selected = false, current = false } = {}) {
  const row = el('button', 'channel-row' + (selected ? ' selected' : '') + (current ? ' current' : ''));
  row.type = 'button';
  row.setAttribute('role', 'option');
  row.setAttribute('aria-selected', String(Boolean(selected || current)));
  const sub = entry.createdBy === me ? 'started by you' : 'by ' + (entry.createdBy || 'someone'), info = el('span', 'ch-info');
  info.append(el('span', 'ch-name', entry.name), el('span', 'ch-sub', sub));
  const member = isMemberChannel(entry.name), requested = pendingJoinFor(entry.name);
  const count = current ? 'you are here' : member ? 'member' : requested ? 'request pending' : (Number(entry.online) || 0) + ' online';
  row.append(el('span', 'ch-hash', '#'), info, el('span', 'ch-count', count));
  return row;
}
function renderJoinChannels() {
  const box = $('channelList');
  if (!box) return;
  const list = mergedChannels();
  if (!list.some(entry => entry.name === selectedChannel)) selectedChannel = list.length > 0 ? list[0].name : null;
  const rows = list.map(entry => { const row = makeChannelRow(entry, { selected: entry.name === selectedChannel });
    row.onclick = () => { if (pendingEnter) return;
      selectedChannel = entry.name;
      setJoinError('');
      renderJoinChannels(); };
    box.append(row);
    return row; });
  box.replaceChildren(...rows);
  const joinForm = $('join'), joinBtn = $('joinBtn'), passkeyInput = $('joinPasskey'), noGroups = $('noGroups'), requestBtn = $('requestJoinBtn'), cancelBtn = $('cancelJoinBtn');
  const joinPending = $('joinPending'), busy = pendingEnter?.source === 'browse', member = selectedChannel && isMemberChannel(selectedChannel);
  const requested = selectedChannel ? pendingJoinFor(selectedChannel) : null, actionBusy = Boolean(joinActionId);
  if (joinForm) joinForm.hidden = list.length === 0;
  if (joinBtn) {
    joinBtn.disabled = busy || actionBusy || !selectedChannel;
    joinBtn.classList.toggle('primary', Boolean(member));
    joinBtn.classList.toggle('join-passkey-btn', !member);
    joinBtn.textContent = busy ? 'Joining #' + pendingEnter.channel + '…' : member ? 'Open #' + selectedChannel : 'Join with passkey';
  }
  if (requestBtn) {
    requestBtn.hidden = !selectedChannel || Boolean(member); requestBtn.disabled = busy || actionBusy || Boolean(requested);
    requestBtn.textContent = requested ? 'Request pending' : actionBusy ? 'Requesting…' : selectedChannel ? 'Request to join #' + selectedChannel : 'Request to join';
  }
  if (joinPending) {
    joinPending.hidden = !requested || Boolean(member);
    joinPending.textContent = requested ? `Requested to join #${selectedChannel} · waiting for the admin's approval` : '';
  }
  if (cancelBtn) {
    cancelBtn.hidden = !requested || Boolean(member); cancelBtn.disabled = busy || actionBusy;
    cancelBtn.textContent = requested && joinActionId === requested.id ? 'Cancelling…' : 'Cancel request';
  }
  if (passkeyInput) {
    passkeyInput.disabled = busy || Boolean(member);
    passkeyInput.placeholder = member ? 'Not needed — you are a member' : requested ? 'Or join instantly with the passkey' : 'From the group admin';
  }
  if (noGroups) noGroups.hidden = list.length > 0;
  const createBtn = $('createBtn');
  if (createBtn) createBtn.disabled = Boolean(pendingCreate);
}
function requestJoin(channel) {
  if (!channel || !me || pendingEnter || joinActionId) return;
  if (ws?.readyState !== WebSocket.OPEN) {
    setJoinError('Not connected — try again in a moment.');
    return;
  }
  if (isMemberChannel(channel)) {
    requestEnter(channel, '', 'browse');
    return;
  }
  if (pendingJoinFor(channel)) return;
  const id = crypto.randomUUID();
  joinActionId = id;
  setJoinError('');
  ws.send(JSON.stringify({ type: 'channel-join-request', id, channel }));
  logHistory(`client · request to join #${channel} → broker saves it for the admin to approve`, 'group');
  renderJoinChannels();
}
function cancelJoinRequest(channel) {
  const request = pendingJoinFor(channel);
  if (!request || !me || joinActionId) return;
  if (ws?.readyState !== WebSocket.OPEN) {
    setJoinError('Not connected — try again in a moment.');
    return;
  }
  joinActionId = request.id;
  setJoinError('');
  ws.send(JSON.stringify({ type: 'channel-join-cancel', id: request.id, channel }));
  logHistory(`client · cancel request to join #${channel} → broker removes it`, 'group');
  renderJoinChannels();
}
function leaveCurrentGroup() {
  if (currentChannel && ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type: 'leave' }));
  }
  resetGroupState();
}
function requestLeaveCurrentGroup() {
  const channel = currentChannel;
  if (!channel || pendingLeave) return;
  const memb = memberships.find(entry => entry.channel === channel), lastMember = Boolean(memb && Array.isArray(memb.members) && memb.members.length <= 1);
  if (lastMember && typeof window.confirm === 'function') {
    const ok = window.confirm(`You are the last member of #${channel}. Leaving deletes the group and its history. Continue?`);
    if (!ok) return;
  }
  if (ws?.readyState !== WebSocket.OPEN) {
    setStatus('Not connected — try again in a moment.', 3500);
    return;
  }
  const id = crypto.randomUUID();
  pendingLeave = { id, channel };
  ws.send(JSON.stringify({ type: 'channel-leave', id, channel }));
  setStatus(`Leaving #${channel}…`, 2500);
  logHistory(`client · leave #${channel} → broker removes your membership${lastMember ? ' (last member, group deleted)' : ''}`, 'group');
}
function resetGroupState() {
  currentChannel = null; desiredChannel = null;
  desiredPasskey = ''; switchingTo = null;
  pendingCreate = null; pendingEnter = null;
  pendingLeave = null; known = null;
  pending.clear();
  messages = [];
  messagesById.clear();
  editingId = null; editDraft = '';
  editFocusPending = false; pickerFor = null;
  inFlightEdit.clear();
  threadRootId = null; replyTarget = null;
  unreadAnchor = null; unreadCount = 0;
  lastReadSeq = 0;
  closeProfile();
  closeClockPop();
  closePickerDom();
  closeChannelPop();
  typers.clear();
  if ($('typing')) $('typing').textContent = '';
  if ($('statusLine')) setStatus('');
  if ($('replyBar')) updateReplyBar();
  if ($('newJump')) updateNewJump();
  if ($('pinnedBar')) renderBars();
  if ($('log')) $('log').replaceChildren();
  if ($('text')) $('text').value = '';
  updateChannelUI();
  renderChatsSidebar();
}
function openBrowse({ focusCreate = false } = {}) {
  closeChannelPop();
  closeProfile();
  closeClockPop();
  closeDmShare();
  closeDrawer();
  leaveCurrentGroup();
  leaveCurrentDm();
  setFriendsNotice('');
  showView('browse');
  renderJoinChannels();
  setJoinError('');
  logHistory(`view · groups directory (${mergedChannels().length} groups) from broker state — request to join or use a passkey`, 'view');
  if (focusCreate) setTimeout(() => $('newChannel')?.focus(), 0);
}
function requestEnter(channel, passkey = '', source = 'browse') {
  if (!channel || pendingEnter) return;
  if (ws?.readyState !== WebSocket.OPEN) {
    const message = 'Not connected — try again in a moment.';
    if (source === 'browse') setJoinError(message);
    else if (source === 'share') setDmNotice(message);
    else setFriendsNotice(message);
    return;
  }
  if (source === 'sidebar') {
    if (currentDm) leaveCurrentDm();
    showView('friends');
    setFriendsNotice(`Joining #${channel}…`);
    renderFriendsView();
  }
  if (currentChannel && currentChannel !== channel) {
    ws.send(JSON.stringify({ type: 'leave' }));
    resetGroupState();
  }
  const requestId = crypto.randomUUID();
  pendingEnter = { channel, passkey: passkey || '', source, requestId }; desiredChannel = channel;
  desiredPasskey = passkey || '';
  if (source === 'browse') {
    setJoinError('');
    renderJoinChannels(); } else if (source === 'share') {
    setDmNotice('');
    renderDmLog({ keep: true }); } else { renderFriendsView();
  }
  ws.send(JSON.stringify({ type: 'enter', id: requestId, channel, passkey: passkey || '', }));
  logHistory(`client · enter #${channel} → broker checks membership and passkey`, 'group');
}
function handleEnterFailure(code, error) {
  const pending = pendingEnter;
  pendingEnter = null; desiredPasskey = '';
  renderJoinChannels();
  renderFriendsView();
  if (!pending) return;
  if (pending.source === 'share') {
    const stale = code === 'BAD_PASSKEY';
    const message = stale ? `That code for #${pending.channel} is no longer valid — ask ${currentDmWith || 'the admin'} to share a new one.`
      : `Could not join #${pending.channel}: ${error || code || 'try again'}`;
    setDmNotice(message);
    renderDmLog({ keep: true });
    logHistory(`dm · shared code for #${pending.channel} rejected (${code || 'error'}) → broker checks the current passkey`, 'dm'); } else if (pending.source === 'browse') {
    setJoinError(code === 'BAD_PASSKEY' ? `That passkey is not correct for #${pending.channel}. Ask its admin for the current one.` : error || `Could not join #${pending.channel}.`); } else {
    if (pending.source === 'reconnect') resetGroupState();
    showView('friends');
    setFriendsNotice(`Could not join #${pending.channel}: ${error || code || 'try again'}`);
  }
}
function showJoinOutcomeNotice(text) {
  if (activeView === 'friends') setFriendsNotice(text);
  else if (activeView === 'browse') setJoinError(text);
  else if (activeView === 'dm') setDmNotice(text);
  else if (activeView === 'chat') {
    setStatus(text, 6000);
    notice(text); } else setStatus(text, 5000);
  logHistory(`notice · ${text}`, 'group');
}
function handleJoinResult(m) {
  const channel = normalizeChannelInput(m.channel);
  if (!channel) return;
  const approved = m.approved === true, by = m.by ? ' by ' + m.by : '';
  joinRequests = joinRequests.filter(request => request.channel !== channel);
  logHistory(`group · your request to join #${channel} was ${approved ? 'approved' : 'declined'}${by} at the broker`, 'group');
  if (approved) {
    if (activeView === 'browse' && selectedChannel === channel && !pendingEnter) {
      setJoinError('');
      requestEnter(channel, '', 'browse');
      return;
    }
    showJoinOutcomeNotice(`You were approved to join #${channel}${by} — open it from Chats.`); } else { showJoinOutcomeNotice(`Your request to join #${channel} was declined${by}.`);
  }
  renderJoinChannels();
  renderChatsSidebar();
}
function handleChannelState(m) {
  const channel = normalizeChannelInput(m.channel);
  if (!channel) return;
  pendingEnter = null; pendingCreate = null;
  if (currentDm) leaveCurrentDm();
  currentChannel = channel; desiredChannel = channel;
  desiredPasskey = ''; switchingTo = null;
  if (Array.isArray(m.channels)) setDirectory(m.channels);
  if (Array.isArray(m.users)) channelUsers[channel] = m.users;
  known = null; threadRootId = null;
  replyTarget = null; editingId = null;
  editDraft = ''; editFocusPending = false;
  pickerFor = null;
  inFlightEdit.clear();
  closeProfile();
  closeClockPop();
  closePickerDom();
  closeChannelPop();
  typers.clear();
  $('typing').textContent = '';
  $('text').value = '';
  updateChannelUI();
  setStatus('');
  loadHistory(m.history);
  afterHistoryLoad();
  if (currentUsers.length > 0) renderPeople(currentUsers);
  renderJoinChannels();
  setFriendsNotice('');
  showView('chat');
  closeDrawer();
  logHistory(`channel · now in #${channel} · history window ${(m.history || []).length} messages loaded on ${myServer || 'replica'} · presence updated across all replicas`, 'group');
}
function sendChannelCreate() {
  if (!pendingCreate || ws?.readyState !== WebSocket.OPEN) return;
  ws.send(JSON.stringify({ type: 'channel', id: pendingCreate.id, channel: pendingCreate.name, vc: tickClientVector(), }));
  logHistory(`client · create group #${pendingCreate.name} · request id kept for idempotent retry → ${myServer || 'server'}`, 'client');
}
function createGroup(raw) {
  if (!me) return;
  const name = normalizeChannelInput(raw);
  if (!name) {
    setJoinError('Group names need letters or numbers (max 24 characters).');
    return;
  }
  if (isReservedChannel(name)) {
    setJoinError('"general" is reserved — try another name.');
    return;
  }
  if (mergedChannels().some(entry => entry.name === name) || isMemberChannel(name)) {
    selectedChannel = name;
    renderJoinChannels();
    setJoinError(`#${name} already exists — selected it above.`);
    return;
  }
  if (ws?.readyState !== WebSocket.OPEN) {
    setJoinError('Not connected — try again in a moment.');
    return;
  }
  if (currentChannel && ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type: 'leave' }));
  }
  resetGroupState();
  leaveCurrentDm();
  showView('browse');
  renderJoinChannels();
  setJoinError('');
  pendingCreate = { id: crypto.randomUUID(), name };
  $('newChannel').value = '';
  renderJoinChannels();
  sendChannelCreate();
}
function openChannelPop() {
  const pop = $('channelPop'), anchor = $('channelsBtn');
  if (!pop || !anchor) return;
  closeProfile();
  closeClockPop();
  channelPopOpen = true; pop.hidden = false;
  const here = $('popHere');
  if (here) here.textContent = currentChannel ? '#' + currentChannel : '';
  renderChannelPopAdmin();
  const rect = anchor.getBoundingClientRect(), size = pop.getBoundingClientRect();
  let left = Math.min(Math.max(8, rect.right - size.width), window.innerWidth - size.width - 8), top = rect.bottom + 8;
  if (top + size.height > window.innerHeight - 8) top = Math.max(8, rect.top - size.height - 8);
  if (left < 8) left = 8;
  pop.style.left = left + 'px'; pop.style.top = top + 'px';
}
function closeChannelPop() {
  channelPopOpen = false;
  const pop = $('channelPop');
  if (pop) pop.hidden = true;
}
function renderChannelPopAdmin() {
  const box = $('adminBox'), hint = $('channelPopHint');
  if (!box || !hint) return;
  const channel = currentChannel, admin = adminGroups.find(entry => entry.channel === channel);
  if (!channel || !admin) {
    box.hidden = true;
    box.replaceChildren();
    hint.textContent = channel ? `Only the admin of #${channel} can see or change its passkey.` : 'Open a group to manage its passkey.';
    return;
  }
  box.hidden = false;
  box.replaceChildren();
  hint.textContent = 'Anyone with this code can join. Regenerating it stops old shared codes working.';
  const head = el('div', 'admin-head');
  head.append(el('b', '', '#' + admin.channel), el('span', '', 'admin'));
  const row = el('div', 'admin-passkey-row');
  row.append(el('span', 'admin-passkey', admin.passkey));
  const regen = el('button', 'admin-key-btn', 'Regenerate');
  regen.type = 'button'; regen.title = 'Generate a new passkey for #' + admin.channel;
  regen.onclick = () => regenPasskey(admin.channel);
  row.append(regen);
  box.append(head, row);
  const memb = memberships.find(entry => entry.channel === channel), list = (memb && memb.members) || [], requests = Array.isArray(admin.requests) ? admin.requests : [];
  if (requests.length > 0) {
    const joins = el('div', 'admin-joins'), title = el('div', 'admin-subhead');
    title.append(el('span', '', 'Join requests'), el('span', '', String(requests.length)));
    joins.append(title);
    for (const request of requests) {
      const deciding = pendingJoinDecisions.has(request.id), row = el('div', 'admin-join-row'), who = el('span', 'admin-join-who');
      who.append(avatar(request.name), el('span', '', request.name));
      const actions = el('span', 'admin-join-actions'), approve = el('button', 'admin-approve', deciding ? '…' : 'Approve');
      approve.type = 'button'; approve.disabled = deciding;
      approve.title = 'Let ' + request.name + ' into #' + admin.channel; approve.onclick = () => decideJoinRequest(admin.channel, request.id, true);
      const decline = el('button', 'admin-decline', 'Decline');
      decline.type = 'button'; decline.disabled = deciding;
      decline.title = 'Decline ' + request.name + "'s request"; decline.onclick = () => decideJoinRequest(admin.channel, request.id, false);
      actions.append(approve, decline);
      row.append(who, actions);
      joins.append(row);
    }
    box.append(joins);
  }
  const members = el('div', 'admin-members');
  for (const member of list) {
    const memberRow = el('div', 'admin-member');
    memberRow.append(el('span', '', member.name + ' (' + member.role + ')'));
    if (member.role !== 'admin') {
      const remove = el('button', 'admin-remove', 'Remove');
      remove.type = 'button'; remove.onclick = () => removeMember(channel, member.name);
      memberRow.append(remove);
    }
    members.append(memberRow);
  }
  box.append(members);
}
function decideJoinRequest(channel, requestId, approve) {
  if (!channel || !requestId || pendingJoinDecisions.has(requestId)) return;
  if (ws?.readyState !== WebSocket.OPEN) {
    setStatus('Not connected — try again in a moment.', 3000);
    return;
  }
  const id = crypto.randomUUID();
  joinDecisionIds.set(id, requestId);
  pendingJoinDecisions.add(requestId);
  ws.send(JSON.stringify({ type: 'channel-join-decide', id, channel, requestId, approve: Boolean(approve) }));
  logHistory(`admin · ${approve ? 'approve' : 'decline'} join request for #${channel} → broker checks you are the admin`, 'admin');
  renderChannelPopAdmin();
  updateGroupRequestBadge();
}
function regenPasskey(channel) {
  if (ws?.readyState !== WebSocket.OPEN) return;
  const id = crypto.randomUUID();
  ws.send(JSON.stringify({ type: 'channel-key', id, name: me, channel }));
  logHistory(`admin · regenerate passkey for #${channel} → broker issues a new one (admin only)`, 'admin');
}
function removeMember(channel, name) {
  if (!confirm(`Remove ${name} from #${channel}? They need the current passkey to rejoin.`)) return;
  if (ws?.readyState !== WebSocket.OPEN) return;
  const id = crypto.randomUUID();
  ws.send(JSON.stringify({ type: 'channel-remove', id, name: me, channel, target: name }));
  logHistory(`admin · remove ${name} from #${channel} → broker ejects their live sessions`, 'admin');
}
function isFriendByName(name) {
  const key = userKey(name);
  return Boolean(key) && friendsList.some(friend => userKey(friend.name) === key);
}
function setFriendsNotice(text) {
  const node = $('friendsNotice');
  if (node) node.textContent = text || '';
}
function dmPreviewText(friend) {
  const box = dmInbox.get(friend.dm);
  if (!box || !box.lastId) return 'Start a private chat';
  const who = userKey(box.name) === userKey(me) ? 'You: ' : '';
  return who + (box.text || (box.kind === 'passkey' ? 'Shared a group code' : 'Message'));
}
function renderChatsSidebar() {
  const panel = $('chatsPanel');
  if (!panel) return;
  panel.classList.toggle('signed-out', !me);
  const toggle = $('chatsToggle');
  if (toggle) toggle.hidden = !me;
  const meBox = $('chatsMe');
  if (meBox) meBox.hidden = !me;
  if (me) {
    const meAvatar = $('meAvatar');
    if (meAvatar) {
      meAvatar.textContent = initials(me); meAvatar.style.background = colorOf(me);
    }
    const meName = $('meName');
    if (meName) meName.textContent = me;
    const meStatus = $('meStatus');
    if (meStatus) meStatus.textContent = myState === 'idle' ? 'Idle' : 'Online';
  }
  const friendsRow = $('friendsRow');
  if (friendsRow) friendsRow.classList.toggle('active', activeView === 'friends');
  const friendsSub = $('friendsRowSub');
  if (friendsSub) {
    friendsSub.textContent = friendsList.length ? `${friendsList.length} friend${friendsList.length === 1 ? '' : 's'}` : 'Requests and people';
  }
  const friendsBadge = $('friendsBadge');
  if (friendsBadge) {
    friendsBadge.hidden = incomingRequests.length === 0; friendsBadge.textContent = String(incomingRequests.length);
  }
  const dmList = $('dmList');
  if (dmList) {
    const ordered = [...friendsList].sort((a, b) => { const ia = dmInbox.get(a.dm);
      const ib = dmInbox.get(b.dm), ua = ia && ia.unread ? 1 : 0, ub = ib && ib.unread ? 1 : 0;
      if (ua !== ub) return ub - ua;
      const ta = ia?.at || 0, tb = ib?.at || 0;
      if (ta !== tb) return tb - ta;
      return a.name.localeCompare(b.name); });
    if (ordered.length === 0) {
      dmList.replaceChildren(el('p', 'chats-empty', 'Add a friend to start a private chat.')); } else { const rows = ordered.map(friend => { const box = dmInbox.get(friend.dm);
        const unread = box?.unread || 0, active = activeView === 'dm' && currentDm === friend.dm, row = el('button', 'chats-row dm-row' + (active ? ' active' : ''));
        row.type = 'button'; row.title = 'Message ' + friend.name;
        const avatarWrap = el('span', 'chats-avatar');
        avatarWrap.append(avatar(friend.name), statusDot(friend.name));
        const main = el('span', 'chats-row-main');
        main.append(el('b', '', friend.name), el('span', 'chats-row-sub', dmPreviewText(friend)));
        row.append(avatarWrap, main);
        if (unread > 0) row.append(el('span', 'badge', unread > 9 ? '9+' : String(unread)));
        row.onclick = () => openDm(friend.name, friend.dm);
        return row; });
      dmList.replaceChildren(...rows);
    }
  }
  const groupList = $('groupList');
  if (groupList) {
    const counts = new Map(mergedChannels().map(entry => [entry.name, entry])), list = [...memberships].sort((a, b) => a.channel.localeCompare(b.channel));
    if (list.length === 0) {
      groupList.replaceChildren(el('p', 'chats-empty', 'No groups yet.')); } else { const rows = list.map(entry => { const meta = counts.get(entry.channel);
        const online = meta ? Number(meta.online) || 0 : 0, active = activeView === 'chat' && currentChannel === entry.channel;
        const row = el('button', 'chats-row group-row' + (active ? ' active' : ''));
        row.type = 'button'; row.title = 'Open #' + entry.channel;
        row.append(el('span', 'chats-icon', '#'));
        const main = el('span', 'chats-row-main');
        main.append(el('b', '', entry.channel));
        main.append(el('span', 'chats-row-sub', (entry.role === 'admin' ? 'Admin · ' : '') + online + ' online'));
        row.append(main);
        const joinCount = entry.role === 'admin' ? adminRequestsFor(entry.channel).length : 0;
        if (joinCount > 0) row.append(el('span', 'badge', joinCount > 99 ? '99+' : String(joinCount)));
        row.onclick = () => enterGroupFromSidebar(entry.channel);
        return row; });
      groupList.replaceChildren(...rows);
    }
  }
  const browseRow = $('browseGroupsRow');
  if (browseRow) {
    browseRow.classList.toggle('active', activeView === 'browse');
    browseRow.onclick = () => { if (!me) { $('name')?.focus(); return; }
      openBrowse(); };
  }
  const newRow = $('newGroupRow');
  if (newRow) {
    newRow.onclick = () => { if (!me) { $('name')?.focus(); return; }
      openBrowse({ focusCreate: true }); };
  }
  const directCount = $('directCount');
  if (directCount) directCount.textContent = friendsList.length ? String(friendsList.length) : '';
  const groupsCount = $('groupsCount');
  if (groupsCount) groupsCount.textContent = memberships.length ? String(memberships.length) : '';
  let unreadDms = 0;
  for (const box of dmInbox.values()) unreadDms += box.unread || 0;
  const total = unreadDms + incomingRequests.length, chatsBadge = $('chatsBadge');
  if (chatsBadge) {
    chatsBadge.hidden = total === 0; chatsBadge.textContent = total > 99 ? '99+' : String(total);
  }
}
function enterGroupFromSidebar(channel) {
  if (!channel) return;
  if (activeView === 'chat' && currentChannel === channel) {
    closeDrawer();
    return;
  }
  if (pendingEnter) return;
  closeChannelPop();
  closeDmShare();
  closeProfile();
  closeClockPop();
  closeDrawer();
  requestEnter(channel, '', 'sidebar');
}
function personInfo(name, sub) {
  const info = el('div', 'person-info'), title = el('div', 'person-name');
  title.append(el('span', '', name));
  info.append(title, el('div', 'person-sub', sub));
  return info;
}
function renderFriendsView() {
  const reqBox = $('friendRequests'), friendsBox = $('friendsList'), onlineBox = $('onlinePeopleList');
  if (!reqBox || !friendsBox || !onlineBox) return;
  const sub = $('friendsSub');
  if (sub) {
    sub.textContent = friendsList.length ? `${friendsList.length} friend${friendsList.length === 1 ? '' : 's'} · ${incomingRequests.length} request${incomingRequests.length === 1 ? '' : 's'}`
      : 'Add people by name and start a private chat';
  }
  const count = $('friendsCount');
  if (count) count.textContent = friendsList.length ? String(friendsList.length) : '';
  reqBox.replaceChildren();
  reqBox.hidden = incomingRequests.length === 0 && outgoingRequests.length === 0;
  for (const request of incomingRequests) {
    const busy = pendingFriend.has(request.id), row = el('div', 'request-row');
    row.append(avatar(request.from), personInfo(request.from, 'wants to be friends' + (request.at ? ' · ' + timeLabel(request.at) : '')));
    const actions = el('div', 'request-actions'), accept = el('button', 'btn-primary', 'Accept');
    accept.type = 'button'; accept.disabled = busy;
    accept.onclick = () => sendFriend('accept', request.from, request.id);
    const decline = el('button', 'btn-quiet', 'Decline');
    decline.type = 'button'; decline.disabled = busy;
    decline.onclick = () => sendFriend('decline', request.from, request.id);
    actions.append(accept, decline);
    row.append(actions);
    reqBox.append(row);
  }
  for (const request of outgoingRequests) {
    const busy = pendingFriend.has(request.id), row = el('div', 'request-row');
    row.append(avatar(request.to), personInfo(request.to, 'Request sent' + (request.at ? ' · ' + timeLabel(request.at) : '')));
    const actions = el('div', 'request-actions'), cancel = el('button', 'btn-quiet', 'Cancel');
    cancel.type = 'button'; cancel.disabled = busy;
    cancel.onclick = () => sendFriend('cancel', request.to, request.id);
    actions.append(cancel);
    row.append(actions);
    reqBox.append(row);
  }
  friendsBox.replaceChildren();
  if (friendsList.length === 0) {
    friendsBox.append(el('p', 'people-empty', 'No friends yet. Add someone by name above, or send a request to someone online.')); } else { for (const friend of friendsList) {
      const row = el('div', 'friend-row');
      row.tabIndex = 0;
      row.setAttribute('role', 'button');
      row.title = 'Message ' + friend.name;
      const status = statusOf(friend.name), info = personInfo(friend.name, statusLabel(friend.name));
      info.querySelector('.person-sub').prepend(statusDot(friend.name));
      const actions = el('div', 'request-actions'), message = el('button', 'btn-primary', 'Message');
      message.type = 'button';
      message.onclick = e => { e.stopPropagation(); openDm(friend.name, friend.dm); };
      const remove = el('button', 'btn-quiet', 'Remove');
      remove.type = 'button'; remove.title = 'Remove ' + friend.name + ' as a friend';
      remove.onclick = e => { e.stopPropagation();
        if (confirm(`Remove ${friend.name} as a friend? Private messaging stops for both of you.`)) {
          sendFriend('remove', friend.name);
        } };
      actions.append(message, remove);
      row.append(avatar(friend.name), info, actions);
      row.onclick = () => openDm(friend.name, friend.dm);
      row.onkeydown = e => { if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          openDm(friend.name, friend.dm);
        } };
      friendsBox.append(row);
    }
  }
  onlineBox.replaceChildren();
  const onlineNames = [...new Set(currentUsers)].filter(name => name !== me && !isFriendByName(name));
  onlineNames.sort((a, b) => statusOf(a).localeCompare(statusOf(b)) || a.localeCompare(b));
  if (onlineNames.length === 0) {
    onlineBox.append(el('p', 'people-empty', 'No one else is online right now.')); } else { for (const name of onlineNames.slice(0, 16)) {
      const row = el('div', 'person-row'), info = personInfo(name, statusLabel(name));
      info.querySelector('.person-sub').prepend(statusDot(name));
      const actions = el('div', 'request-actions'), outgoing = outgoingRequests.find(request => userKey(request.to) === userKey(name));
      const incoming = incomingRequests.find(request => userKey(request.from) === userKey(name));
      if (outgoing) {
        const waiting = el('button', 'btn-quiet', 'Requested');
        waiting.type = 'button'; waiting.disabled = true;
        actions.append(waiting); } else if (incoming) {
        const accept = el('button', 'btn-primary', 'Accept');
        accept.type = 'button'; accept.disabled = pendingFriend.has(incoming.id);
        accept.onclick = () => sendFriend('accept', incoming.from, incoming.id);
        actions.append(accept); } else { const add = el('button', 'btn-primary', 'Add');
        add.type = 'button'; add.title = 'Send ' + name + ' a friend request';
        add.onclick = () => sendFriend('request', name);
        actions.append(add);
      }
      row.append(avatar(name), info, actions);
      onlineBox.append(row);
    }
  }
}
function sendFriend(action, target, requestId) {
  if (!target) return;
  if (ws?.readyState !== WebSocket.OPEN) {
    setFriendsNotice('Not connected — try again in a moment.');
    return;
  }
  const id = requestId || crypto.randomUUID(), key = `${action}:${id}`;
  if (action !== 'remove' && pendingFriend.has(id)) return;
  if (action !== 'remove') pendingFriend.add(id);
  ws.send(JSON.stringify({ type: 'friend', id, name: me, action, target }));
  if (action === 'request') setFriendsNotice(`Friend request sent to ${target}.`);
  else if (action === 'accept') setFriendsNotice(`Accepting ${target}…`);
  else if (action === 'decline') setFriendsNotice(`Declined ${target}.`);
  else if (action === 'cancel') setFriendsNotice(`Request to ${target} cancelled.`);
  else if (action === 'remove') setFriendsNotice(`Removing ${target}…`);
  renderFriendsView();
  logHistory(`friend · ${action} · ${target} → broker sequences the social event`, 'friend');
  void key;
}
function openFriends() {
  closeChannelPop();
  closeProfile();
  closeClockPop();
  closeDmShare();
  closeDrawer();
  leaveCurrentGroup();
  leaveCurrentDm();
  setFriendsNotice('');
  showView('friends');
  renderFriendsView();
}
function applySocial(snapshot) {
  if (!snapshot) return;
  friendsList = Array.isArray(snapshot.friends) ? snapshot.friends : []; incomingRequests = Array.isArray(snapshot.incoming) ? snapshot.incoming : [];
  outgoingRequests = Array.isArray(snapshot.outgoing) ? snapshot.outgoing : [];
  memberships = Array.isArray(snapshot.memberships) ? snapshot.memberships : []; adminGroups = Array.isArray(snapshot.admin) ? snapshot.admin : [];
  joinRequests = Array.isArray(snapshot.joinRequests) ? snapshot.joinRequests : [];
  pendingFriend.clear();
  if (currentChannel && !isMemberChannel(currentChannel)) {
    const former = currentChannel;
    resetGroupState();
    if (activeView === 'chat') {
      showView('friends');
      renderFriendsView();
      setFriendsNotice(`You are no longer a member of #${former}.`);
      logHistory(`group · membership for #${former} ended → group view closed`, 'group');
    }
  }
  if (currentDm && currentDmWith && !isFriendByName(currentDmWith)) {
    const former = currentDmWith, dmId = currentDm;
    if (activeView === 'dm') {
      leaveCurrentDm();
      dmInbox.delete(dmId);
      showView('friends');
      renderFriendsView();
      setFriendsNotice(`You are no longer friends with ${former}. The private chat is closed.`);
      logHistory(`dm · friendship with ${former} ended → private chat closed; broker gates DMs on accepted friends`, 'social');
    }
  }
  updateChannelUI();
  renderChannelPopAdmin();
  renderJoinChannels();
  renderFriendsView();
  updateDmChrome();
  if (activeView === 'dm' && currentDm) renderDmLog({ keep: true });
  if (dmShareOpen) {
    if (adminGroups.length === 0 || !isCurrentDmFriend()) closeDmShare();
    else renderDmSharePop();
  }
  renderChatsSidebar();
}
function handleSocial(m) {
  const audience = Array.isArray(m.audience) ? m.audience : (m.audience ? [m.audience] : []), key = userKey(me);
  if (audience.length > 0 && !audience.includes(key)) return;
  applySocial(m.snapshot);
  logHistory(`social · friends, requests, memberships and admin role updated (${friendsList.length} friends, ${incomingRequests.length} incoming requests)`, 'social');
}
function handleChannelAdmin(m) {
  const audience = Array.isArray(m.audience) ? m.audience : (m.audience ? [m.audience] : []), key = userKey(me);
  if (audience.length > 0 && !audience.includes(key)) return;
  const channel = normalizeChannelInput(m.channel);
  if (!channel) return;
  const previous = adminGroups.find(group => group.channel === channel), keptRequests = previous && Array.isArray(previous.requests) ? previous.requests : [];
  adminGroups = adminGroups.filter(group => group.channel !== channel);
  adminGroups.push({ channel, passkey: m.passkey, requests: keptRequests });
  adminGroups.sort((a, b) => a.channel.localeCompare(b.channel));
  memberships = memberships.filter(entry => entry.channel !== channel);
  memberships.push({ channel, role: 'admin', createdBy: m.createdBy || me, members: (m.members || []).map(member => ({ name: member.name, role: member.role, joinedAt: member.joinedAt })), });
  memberships.sort((a, b) => a.channel.localeCompare(b.channel));
  renderChannelPopAdmin();
  updateGroupRequestBadge();
  renderChatsSidebar();
  updateDmChrome();
  if (activeView === 'dm' && currentDm) renderDmLog({ keep: true });
  if (dmShareOpen) {
    if (adminGroups.length === 0) closeDmShare();
    else renderDmSharePop();
  }
  if (currentChannel === channel) {
    logHistory(`admin · passkey and member list for #${channel} refreshed (broker-sent to admin only)`, 'admin');
  }
}
function handleChannelMeta(m) {
  const channel = normalizeChannelInput(m.channel);
  if (!channel) return;
  const entry = channelsDir.find(item => item.name === channel);
  if (entry && Number.isFinite(m.memberCount)) entry.memberCount = Math.max(0, Math.floor(m.memberCount));
  renderJoinChannels();
  renderChatsSidebar();
}
function handleChannelLeft(m) {
  const channel = normalizeChannelInput(m.channel);
  if (!channel) return;
  const pending = pendingLeave;
  if (pending && pending.channel === channel) pendingLeave = null;
  if (channel !== currentChannel) return;
  resetGroupState();
  showView('friends');
  renderFriendsView();
  if (m.reason === 'account-deleted') return;
  let notice;
  if (m.deleted) notice = `You left #${channel}. It was the last member, so the group was deleted.`;
  else if (m.successor) notice = `You left #${channel}. ${m.successor} is now the admin.`;
  else notice = `You left #${channel}.`;
  setFriendsNotice(notice);
  logHistory(`group · left #${channel}${m.successor ? ' · ' + m.successor + ' promoted to admin, passkey rotated' : ''}${m.deleted ? ' · no members left → group deleted' : ''}`, 'group');
}
function handleChannelDeleted(m) {
  const channel = normalizeChannelInput(m.channel);
  if (!channel) return;
  channelsDir = channelsDir.filter(entry => entry.name !== channel);
  if (selectedChannel === channel) selectedChannel = null;
  if (currentChannel === channel) {
    resetGroupState();
    showView('friends');
    renderFriendsView();
    setFriendsNotice(`#${channel} was deleted because its last member left.`);
  }
  renderJoinChannels();
  renderChatsSidebar();
  logHistory(`group · #${channel} deleted — last member gone, history and requests purged, name is free again`, 'group');
}
function handleAccountDeleted(m) {
  const deletedName = normalizeDisplayName(m.name) || me;
  closeAccountDeletePop({ force: true });
  endSession();
  setAuthError('Your account was deleted. That username is retired forever.');
  logHistory(`account · ${deletedName} deleted → sessions revoked, friends and private chats removed, username retired`, 'session');
}
function handleDeletedContact(m) {
  const name = normalizeDisplayName(m.name);
  if (!name) return;
  const key = userKey(name), friend = friendsList.find(item => userKey(item.name) === key);
  if (friend && friend.dm) dmInbox.delete(friend.dm);
  let closedDm = false;
  if (currentDmWith && userKey(currentDmWith) === key) {
    leaveCurrentDm();
    closedDm = true;
  }
  if (closedDm && activeView === 'dm') {
    showView('friends');
    renderFriendsView();
  }
  setFriendsNotice(`${name} deleted their account.`);
  renderChatsSidebar();
  logHistory(`contact · ${name} deleted their account → friendship, requests and private chat removed`, 'social');
}
function normalizeDmMessage(raw) {
  const source = raw && typeof raw === 'object' ? raw : {}, name = source.name || source.from || '';
  const dm = { ...source, name, from: source.from || name, to: source.to || '', reactions: cloneReactions(source.reactions),
    time: Number.isFinite(source.time) ? source.time : (Number.isFinite(source.createdAt) ? source.createdAt : 0), };
  if (dm.deleted) {
    dm.text = '';
    dm.reactions = {}; } else if (dm.kind !== 'passkey' && typeof dm.text !== 'string') {
    dm.text = '';
  }
  delete dm.pending;
  return dm;
}
function isCurrentDmFriend() { return Boolean(currentDmWith) && isFriendByName(currentDmWith); }
function isDmNearBottom() {
  const log = $('dmLog');
  if (!log) return true;
  return log.scrollHeight - log.scrollTop - log.clientHeight < 72;
}
function scrollDmDown() {
  const log = $('dmLog');
  if (log) log.scrollTop = log.scrollHeight;
}
function setDmNotice(text) {
  dmNotice = text || '';
  const node = $('dmStatusLine');
  if (node) node.textContent = dmNotice;
}
function closeDmShare() {
  dmShareOpen = false;
  const pop = $('dmSharePop');
  if (pop) pop.hidden = true;
}
function leaveCurrentDm() {
  if (!currentDm && !currentDmWith) return;
  if (dmInbox.has(currentDm)) {
    const box = dmInbox.get(currentDm);
    if (box) box.unread = 0;
  }
  currentDm = null; currentDmWith = null;
  dmMessages = [];
  dmById.clear();
  pendingDm.clear();
  dmHistoryRequestId = null; dmHistoryLoading = false;
  dmNotice = ''; editingId = null;
  editDraft = ''; editFocusPending = false;
  pickerFor = null;
  inFlightEdit.clear();
  closeDmShare();
  closePickerDom();
  closeProfile();
  closeClockPop();
  if ($('dmStatusLine')) $('dmStatusLine').textContent = '';
  if ($('dmInput')) $('dmInput').value = '';
  if ($('dmLog')) $('dmLog').replaceChildren();
}
function openDm(name, dmId) {
  if (!name || !dmId) return;
  if (!isFriendByName(name)) {
    openFriends();
    setFriendsNotice(`${name} is not in your friends list.`);
    return;
  }
  if (pendingEnter) return;
  closeChannelPop();
  closeDmShare();
  closeProfile();
  closeClockPop();
  closePickerDom();
  leaveCurrentGroup();
  leaveCurrentDm();
  closeDrawer();
  const friend = friendsList.find(item => userKey(item.name) === userKey(name)) || { name, dm: dmId };
  currentDm = dmId; currentDmWith = friend.name;
  dmMessages = [];
  dmById.clear();
  pendingDm.clear();
  dmHistoryRequestId = null; dmHistoryLoading = true;
  dmNotice = '';
  setDmNotice('');
  if (!dmInbox.has(dmId)) dmInbox.set(dmId, { unread: 0 });
  const inbox = dmInbox.get(dmId);
  inbox.unread = 0;
  showView('dm');
  updateDmChrome();
  renderDmLog();
  renderChatsSidebar();
  loadDmHistory();
  logHistory(`dm · opened private chat with ${currentDmWith} · broker replays the shared history to you only`, 'dm');
}
function updateDmChrome() {
  if (!currentDm) return;
  const name = currentDmWith || 'Friend', title = $('dmWith');
  if (title) title.textContent = name;
  const av = $('dmAvatar');
  if (av) {
    av.textContent = initials(name) || '?'; av.style.background = colorOf(name);
  }
  const status = $('dmStatus');
  if (status) status.replaceChildren(statusDot(name), document.createTextNode(statusLabel(name)));
  const share = $('dmShareBtn');
  if (share) {
    const allowed = adminGroups.length > 0 && isCurrentDmFriend();
    share.hidden = !allowed; share.disabled = !allowed;
    if (!allowed) closeDmShare();
  }
  syncDmComposer();
  const box = dmShareOpen ? $('dmSharePop') : null;
  if (box) box.setAttribute('aria-hidden', String(!dmShareOpen));
}
function syncDmComposer() {
  const input = $('dmInput'), send = $('dmSend');
  if (!input || !send) return;
  const connected = ws?.readyState === WebSocket.OPEN, allowed = Boolean(currentDm && isCurrentDmFriend() && connected);
  input.disabled = !allowed; send.disabled = !allowed;
  input.placeholder = !currentDm ? 'Message' : !isCurrentDmFriend() ? 'Messaging is off' : connected ? 'Message ' + (currentDmWith || 'friend') : 'Reconnecting…';
}
function loadDmHistory() {
  if (!currentDm || ws?.readyState !== WebSocket.OPEN) {
    dmHistoryLoading = false;
    renderDmLog();
    syncDmComposer();
    return;
  }
  const requestId = crypto.randomUUID();
  dmHistoryRequestId = requestId; dmHistoryLoading = true;
  dmMessages = [];
  dmById.clear();
  pendingDm.clear();
  if ($('dmInput')) $('dmInput').value = '';
  renderDmLog();
  updateDmChrome();
  ws.send(JSON.stringify({ type: 'dm-open', id: requestId, to: currentDmWith }));
  logHistory(`dm · requesting history with ${currentDmWith} → broker replays only the two-participant window`, 'dm');
}
function upsertDmMessage(raw) {
  const next = normalizeDmMessage(raw), prev = dmById.get(next.id);
  if (prev) {
    Object.assign(prev, next);
    return prev;
  }
  dmMessages.push(next);
  dmMessages.sort((a, b) => (a.seq || 0) - (b.seq || 0) || (a.time || 0) - (b.time || 0));
  dmById.set(next.id, next);
  return next;
}
function recordDmInbox(m, asUnread, isOpen) {
  const box = dmInbox.get(m.dm) || { unread: 0 };
  box.lastId = m.id; box.at = m.time || Date.now();
  box.name = m.name; box.kind = m.kind === 'passkey' ? 'passkey' : 'text';
  box.channel = m.channel || '';
  box.text = m.deleted ? 'Message deleted' : box.kind === 'passkey' ? 'Shared a group code for #' + (m.channel || 'group') : m.text;
  if (isOpen) box.unread = 0;
  else if (asUnread && userKey(m.name) !== userKey(me)) box.unread = (box.unread || 0) + 1;
  dmInbox.set(m.dm, box);
}
function syncInboxFromHistory() {
  if (!currentDm) return;
  const box = dmInbox.get(currentDm) || { unread: 0 }, last = [...dmMessages].reverse().find(m => !pendingDm.has(m.id) && m.seq);
  if (last) {
    box.lastId = last.id; box.at = last.time || Date.now();
    box.name = last.name; box.kind = last.kind === 'passkey' ? 'passkey' : 'text';
    box.channel = last.channel || '';
    box.text = last.deleted ? 'Message deleted' : box.kind === 'passkey' ? 'Shared a group code for #' + (last.channel || 'group') : last.text; } else if (!box.unread) {
    box.lastId = null; box.at = 0;
    box.name = ''; box.kind = 'text';
    box.channel = '';
    box.text = ''; } else { box.unread = 0;
  }
  box.unread = 0;
  dmInbox.set(currentDm, box);
}
function handleDmHistory(m) {
  const audience = Array.isArray(m.audience) ? m.audience : (m.audience ? [m.audience] : []), key = userKey(me);
  if (audience.length > 0 && !audience.includes(key)) return;
  if (!currentDm || m.dm !== currentDm || m.id !== dmHistoryRequestId) return;
  dmHistoryRequestId = null; dmHistoryLoading = false;
  if (m.with) currentDmWith = m.with;
  const list = Array.isArray(m.history) ? m.history : [];
  dmMessages = [];
  dmById.clear();
  for (const raw of list) {
    if (!raw || typeof raw !== 'object' || raw.type !== 'dm' || !raw.id) continue;
    mergeClientVector(raw.vc);
    upsertDmMessage(raw);
  }
  for (const [id, optimistic] of [...pendingDm.entries()]) {
    if (dmById.has(id)) pendingDm.delete(id);
    else upsertDmMessage(optimistic);
  }
  syncInboxFromHistory();
  updateDmChrome();
  renderDmLog();
  renderChatsSidebar();
  if (list.length > 0) {
    logHistory(`dm · history replayed · ${list.length} message(s) between you and ${currentDmWith} · private, not in any group`, 'dm');
  }
}
function handleDmFrame(m) {
  const audience = Array.isArray(m.audience) ? m.audience : (m.audience ? [m.audience] : []), key = userKey(me);
  if (audience.length > 0 && !audience.includes(key)) return;
  if (!m.dm) return;
  const message = normalizeDmMessage(m);
  mergeClientVector(message.vc);
  const open = activeView === 'dm' && currentDm === message.dm, wasPending = pendingDm.has(message.id);
  pendingDm.delete(message.id);
  if (open) {
    const near = isDmNearBottom(), own = userKey(message.name) === userKey(me);
    upsertDmMessage(message);
    recordDmInbox(message, false, true);
    const status = $('dmStatus');
    if (status) status.replaceChildren(statusDot(currentDmWith), document.createTextNode(statusLabel(currentDmWith)));
    renderDmLog({ keep: !own && !wasPending && !near });
    if (!message.replay) {
      if (own) {
        logHistory(`dm · your message to ${currentDmWith} confirmed seq #${message.seq} · Lamport ${message.lamport} · broker delivered privately to ${currentDmWith} only`, 'dm'); } else {
        logHistory(`dm · ${message.name} → you seq #${message.seq} · Lamport ${message.lamport} · private, not in any group`, 'dm');
      }
    } } else { recordDmInbox(message, !message.replay, false);
    if (!message.replay) {
      logHistory(`dm · new private message from ${message.name} · only you and ${message.to} receive it`, 'dm');
    }
  }
  renderChatsSidebar();
}
function dmReactionBar(m) {
  const entries = Object.entries(m.reactions || {}).filter(([, names]) => names && Object.keys(names).length > 0);
  if (entries.length === 0) return null;
  const bar = el('div', 'reactions');
  for (const [emoji, names] of entries) {
    const mine = Boolean(me && names[me]), chip = el('button', 'react-chip' + (mine ? ' mine' : ''));
    chip.type = 'button'; chip.title = `${Object.keys(names).join(', ')} reacted ${emoji}`;
    chip.setAttribute('aria-label', `React ${emoji}, ${Object.keys(names).length} so far`);
    chip.setAttribute('aria-pressed', String(mine));
    chip.append(el('span', 'emoji', emoji), el('span', 'count', String(Object.keys(names).length)));
    chip.onclick = e => { e.stopPropagation(); sendDmReaction(m, emoji); };
    bar.append(chip);
  }
  return bar;
}
function dmFooter(m) {
  if (m.deleted) return null;
  const foot = el('div', 'msg-foot'), reactions = dmReactionBar(m);
  if (reactions) foot.append(reactions);
  const add = el('button', 'react-add', '＋');
  add.type = 'button'; add.title = 'Add reaction';
  add.setAttribute('aria-label', 'Add reaction');
  add.onclick = e => { e.stopPropagation(); togglePickerDm(m.id); };
  foot.append(add);
  return foot;
}
function msgActionsDm(m) {
  const pending = pendingDm.has(m.id);
  if (m.deleted || pending || userKey(m.name) !== userKey(me)) return null;
  const box = el('div', 'msg-actions');
  if (m.kind !== 'passkey') box.append(actionButton('✎', 'Edit message', () => startEditDm(m)));
  box.append(actionButton('🗑', 'Delete message', () => deleteDmMessage(m)));
  return box;
}
function dmEditForm(m) {
  const form = el('form', 'edit-form'), input = el('input');
  input.type = 'text'; input.maxLength = 500;
  input.value = editDraft;
  input.setAttribute('aria-label', 'Edit message');
  input.autocomplete = 'off';
  input.oninput = () => { editDraft = input.value; };
  input.onkeydown = e => { if (e.key === 'Escape') {
      e.preventDefault();
      cancelEditDm();
    } };
  const save = el('button', 'edit-save', 'Save');
  save.type = 'submit';
  const cancel = el('button', 'edit-cancel', 'Cancel');
  cancel.type = 'button'; cancel.onclick = cancelEditDm;
  form.append(input, save, cancel);
  form.onsubmit = e => { e.preventDefault();
    submitEditDm(m); };
  if (editFocusPending) {
    editFocusPending = false;
    requestAnimationFrame(() => { input.focus();
      input.setSelectionRange(input.value.length, input.value.length); });
  }
  return form;
}
function buildShareCard(m) {
  const pending = pendingDm.has(m.id), fromMe = userKey(m.name) === userKey(me), card = el('div', 'share-card' + (m.deleted ? ' deleted' : ''));
  card.append(el('span', 'share-kicker', 'Group code'));
  if (m.deleted) {
    card.append(el('strong', 'share-title', '#' + (m.channel || 'group')), el('span', 'share-sub', 'This shared code was removed from the chat.'));
    return card;
  }
  card.append(el('strong', 'share-title', '#' + (m.channel || 'group')));
  if (pending) {
    card.append(el('span', 'share-wait', 'Stamping the current code…'));
    card.append(el('span', 'share-sub', fromMe ? 'The broker checks that you are the admin.' : 'Checking the admin and current passkey.'));
    return card;
  }
  card.append(el('code', 'share-code', m.passkey || '—'));
  if (fromMe) {
    const stillCurrent = adminGroups.some(group => group.channel === m.channel && group.passkey === m.passkey);
    if (!stillCurrent) {
      card.classList.add('stale');
      card.append(el('span', 'share-sub', 'This code has been replaced. Share the new one from the menu above.')); } else {
      card.append(el('span', 'share-sub', `Only ${m.to || 'your friend'} can see this code. Regenerating it replaces this one.`));
    }
    return card;
  }
  if (pendingEnter && pendingEnter.source === 'share' && pendingEnter.channel === m.channel) {
    const waiting = el('button', 'share-join', 'Joining #' + m.channel + '…');
    waiting.type = 'button'; waiting.disabled = true;
    card.append(waiting); } else { const join = el('button', 'share-join', isMemberChannel(m.channel) ? 'Open #' + m.channel : 'Join #' + m.channel);
    join.type = 'button'; join.disabled = Boolean(pendingEnter) || ws?.readyState !== WebSocket.OPEN;
    join.onclick = e => { e.stopPropagation(); joinFromShare(m); };
    card.append(join);
  }
  card.append(el('span', 'share-sub', `Private to this chat. Ask ${m.name || 'the admin'} to share again if it stops working.`));
  return card;
}
function buildDmRow(m) {
  const pending = pendingDm.has(m.id), row = el('article', 'msg dm-msg' + (m.deleted ? ' is-deleted' : ''));
  row.dataset.id = m.id;
  if (m.seq) row.dataset.seq = String(m.seq);
  if (pending) row.dataset.pending = 'true';
  const rail = el('div', 'rail');
  rail.append(avatar(m.name));
  const content = el('div', 'content'), meta = el('div', 'meta'), who = el('span', 'name', m.name || 'Friend');
  who.style.color = colorOf(m.name);
  meta.append(who);
  if (userKey(m.name) === userKey(me)) meta.append(el('span', 'you', 'you'));
  if (m.time) meta.append(el('time', '', timeLabel(m.time)));
  if (m.editedAt && !m.deleted) {
    const edited = el('span', 'tag edited', `edited · seq #${m.editSeq ?? '—'}`);
    edited.title = 'Append-only edit event · Lamport ' + (m.editLamport ?? '—');
    meta.append(edited);
  }
  if (m.seq) meta.append(el('span', 'tag dm-seq', `seq #${m.seq}` + (m.lamport ? ' · Lamport ' + m.lamport : '')));
  if (pending) meta.append(el('span', 'tag', 'sending…'));
  if (m.replay) meta.append(el('span', 'tag', 'replayed'));
  content.append(meta);
  if (m.kind === 'passkey') {
    content.append(buildShareCard(m));
    const foot = dmFooter(m);
    if (foot) content.append(foot); } else if (editingId === m.id && !pending && !m.deleted && userKey(m.name) === userKey(me)) {
    content.append(dmEditForm(m)); } else { const body = el('div', 'body' + (m.deleted ? ' deleted' : ''), m.deleted ? 'This message was deleted' : m.text);
    content.append(body);
    if (!pending) {
      const foot = dmFooter(m);
      if (foot) content.append(foot);
    }
  }
  const actions = msgActionsDm(m);
  if (actions) content.append(actions);
  row.append(rail, content);
  return row;
}
function renderDmLog({ keep = false } = {}) {
  const log = $('dmLog');
  if (!log) return;
  const prevTop = log.scrollTop, prevHeight = log.scrollHeight, near = isDmNearBottom();
  if (dmMessages.length === 0) {
    const empty = el('div', 'dm-empty'), av = avatar(currentDmWith || '?');
    av.style.width = '44px'; av.style.height = '44px';
    empty.append(av);
    const title = dmLoadingText();
    empty.append(el('b', '', title));
    const sub = el('span', '', dmEmptySub());
    empty.append(sub);
    log.replaceChildren(empty);
    return;
  }
  const frag = document.createDocumentFragment();
  for (const m of dmMessages) frag.append(buildDmRow(m));
  log.replaceChildren(frag);
  if (keep) {
    if (near) scrollDmDown();
    else log.scrollTop = Math.max(0, prevTop + (log.scrollHeight - prevHeight)); } else { scrollDmDown();
  }
}
function dmLoadingText() {
  if (dmHistoryLoading) return 'Loading messages…';
  if (!isCurrentDmFriend()) return `You are no longer friends with ${currentDmWith || 'this person'}.`;
  return `This is the start of your private chat with ${currentDmWith || 'your friend'}.`;
}
function dmEmptySub() {
  if (dmHistoryLoading) return 'Private messages between the two of you.';
  if (!isCurrentDmFriend()) return 'Messaging is off for this conversation.';
  return 'Only the two of you can read it. Say hi.';
}
function togglePickerDm(id) {
  if (pickerFor === id) {
    closePickerDom();
    return;
  }
  closePickerDom();
  pickerFor = id;
  const target = dmById.get(id);
  if (!target) return;
  const row = [...$('dmLog').children].find(node => node.dataset.id === id);
  if (!row) return;
  const picker = el('div', 'react-picker');
  for (const emoji of REACTIONS) {
    const btn = document.createElement('button');
    btn.type = 'button'; btn.textContent = emoji;
    btn.onclick = e => { e.stopPropagation();
      sendDmReaction(target, emoji); };
    picker.append(btn);
  }
  row.appendChild(picker);
}
function sendDmReaction(m, emoji) {
  if (!currentDm || !m || !dmById.has(m.id)) return;
  const mine = Boolean(m.reactions && m.reactions[emoji] && m.reactions[emoji][me]);
  pickerFor = null;
  closePickerDom();
  if (ws?.readyState !== WebSocket.OPEN) return;
  ws.send(JSON.stringify({ type: 'reaction', id: crypto.randomUUID(), target: m.id, dm: currentDm, emoji, vc: tickClientVector(), }));
  noteActivity();
  renderDmLog({ keep: true });
  logHistory(`dm · reaction ${emoji} ${mine ? 'removed from' : 'added to'} private message seq #${m.seq}`, 'dm');
}
function startEditDm(m) {
  if (userKey(m.name) !== userKey(me) || m.kind === 'passkey' || m.deleted) return;
  editingId = m.id; editDraft = m.text;
  editFocusPending = true; pickerFor = null;
  closePickerDom();
  renderDmLog({ keep: true });
}
function cancelEditDm() {
  editingId = null; editDraft = '';
  editFocusPending = false;
  renderDmLog({ keep: true });
}
function submitEditDm(m) {
  const text = editDraft.trim();
  if (!text) {
    setDmNotice('Message cannot be empty.');
    return;
  }
  if (text === m.text) {
    cancelEditDm();
    return;
  }
  if (ws?.readyState !== WebSocket.OPEN) {
    setDmNotice('Not connected — try again in a moment.');
    return;
  }
  setDmNotice('');
  noteActivity();
  const id = crypto.randomUUID();
  inFlightEdit.set(id, { target: m.id, text, dm: currentDm });
  ws.send(JSON.stringify({ type: 'edit', id, target: m.id, dm: currentDm, text, vc: tickClientVector(), }));
  logHistory(`dm · edit event sent for seq #${m.seq} · broker verifies you are the author and sequences a private edit`, 'dm');
}
function deleteDmMessage(m) {
  if (!currentDm || userKey(m.name) !== userKey(me) || m.deleted) return;
  const prompt = m.kind === 'passkey' ? 'Delete this shared group code? It disappears from the chat for both of you.' : 'Delete this message? Both of you will see a tombstone.';
  if (!window.confirm(prompt)) return;
  if (ws?.readyState !== WebSocket.OPEN) return;
  noteActivity();
  ws.send(JSON.stringify({ type: 'delete', id: crypto.randomUUID(), target: m.id, dm: currentDm, vc: tickClientVector(), }));
  logHistory(`dm · delete event sent for seq #${m.seq} · broker sequences a private tombstone for both participants`, 'dm');
}
function sendDmText(text) {
  if (!currentDm || !currentDmWith || !isCurrentDmFriend() || ws?.readyState !== WebSocket.OPEN) return false;
  const id = crypto.randomUUID(), now = Date.now(), frame = { type: 'dm', id, name: me, to: currentDmWith, text, server: myServer, vc: tickClientVector(), };
  const optimistic = { type: 'dm', id, dm: currentDm, name: me, from: me, to: currentDmWith, text, server: myServer, time: now, reactions: {}, };
  pendingDm.set(id, { ...optimistic, dm: currentDm });
  upsertDmMessage(optimistic);
  $('dmInput').value = '';
  renderDmLog();
  ws.send(JSON.stringify(frame));
  pulseSend(myServer);
  noteActivity();
  logHistory(`dm · optimistic echo to ${currentDmWith} · message id kept for broker dedupe / retry`, 'dm');
  return true;
}
function handleDmMutation(ev) {
  const audience = Array.isArray(ev.audience) ? ev.audience : (ev.audience ? [ev.audience] : []), key = userKey(me);
  if (audience.length > 0 && !audience.includes(key)) return;
  if (!ev.dm) return;
  mergeClientVector(ev.vc);
  if (ev.type === 'edit') inFlightEdit.delete(ev.id);
  const box = dmInbox.get(ev.dm);
  if (box && box.lastId === ev.target) {
    if (ev.type === 'edit' && box.kind !== 'passkey') box.text = ev.text;
    if (ev.type === 'delete') {
      box.kind = 'text'; box.text = 'Message deleted';
    }
  }
  const msg = dmById.get(ev.target), applied = msg ? applyLocalEvent(ev, dmById) : false;
  if (applied) {
    if ((ev.type === 'edit' || ev.type === 'delete') && editingId === ev.target) {
      editingId = null; editDraft = '';
      editFocusPending = false;
    }
    if (ev.type === 'delete' && editingId === ev.target) {
      editingId = null; editDraft = '';
      editFocusPending = false;
    }
  }
  if (activeView === 'dm' && currentDm === ev.dm) {
    const wasNear = isDmNearBottom();
    renderDmLog({ keep: wasNear || !applied ? false : true }); } else { renderChatsSidebar();
  }
  if (applied) {
    if (ev.type === 'edit') {
      logHistory(`dm · private edit seq #${ev.seq} · Lamport ${ev.lamport} · author ${ev.name} verified → both participants update seq #${msg.seq}`, 'dm'); } else if (ev.type === 'delete') {
      logHistory(`dm · private tombstone seq #${ev.seq} · Lamport ${ev.lamport} · author ${ev.name} verified → text cleared for both participants`, 'dm'); } else if (ev.type === 'reaction') {
      logHistory(`dm · ${ev.name} ${ev.active ? 'added' : 'removed'} ${ev.emoji} on private seq #${msg.seq} · event seq #${ev.seq}`, 'dm');
    }
  }
  renderChatsSidebar();
}
function joinFromShare(m) {
  if (!m || !m.channel || !m.passkey || pendingEnter) return;
  const channel = normalizeChannelInput(m.channel);
  if (!channel) return;
  if (ws?.readyState !== WebSocket.OPEN) {
    setDmNotice('Not connected — try again in a moment.');
    renderDmLog({ keep: true });
    return;
  }
  setDmNotice('');
  requestEnter(channel, m.passkey, 'share');
}
function toggleDmSharePop() {
  if (dmShareOpen) {
    closeDmShare();
    return;
  }
  if (!currentDm || !isCurrentDmFriend() || adminGroups.length === 0) return;
  closeProfile();
  closeClockPop();
  closePickerDom();
  dmShareOpen = true;
  const pop = $('dmSharePop'), anchor = $('dmShareBtn');
  if (!pop || !anchor) return;
  renderDmSharePop();
  pop.hidden = false;
  const rect = anchor.getBoundingClientRect(), size = pop.getBoundingClientRect();
  let left = Math.min(Math.max(8, rect.right - size.width), window.innerWidth - size.width - 8), top = rect.bottom + 8;
  if (top + size.height > window.innerHeight - 8) top = Math.max(8, rect.top - size.height - 8);
  if (left < 8) left = 8;
  pop.style.left = left + 'px'; pop.style.top = top + 'px';
}
function renderDmSharePop() {
  const pop = $('dmSharePop');
  if (!pop) return;
  pop.replaceChildren();
  const head = el('div', 'share-pop-head');
  head.append(el('b', '', 'Share a group code'));
  const close = el('button', 'share-pop-close', '✕');
  close.type = 'button';
  close.setAttribute('aria-label', 'Close');
  close.onclick = closeDmShare;
  head.append(close);
  pop.append(head);
  pop.append(el('p', 'share-pop-sub', `Only ${currentDmWith || 'your friend'} sees the code. It joins them to the group with one tap.`));
  const sorted = [...adminGroups].sort((a, b) => a.channel.localeCompare(b.channel));
  for (const group of sorted) {
    const btn = el('button', 'share-option');
    btn.type = 'button';
    btn.append(el('span', 'share-hash', '#'));
    const main = el('span', 'share-option-main');
    main.append(el('b', '', group.channel), el('small', '', 'Share the current code'));
    btn.append(main);
    btn.onclick = () => sendPasskeyShare(group.channel);
    pop.append(btn);
  }
}
function sendPasskeyShare(channel) {
  if (!currentDm || !currentDmWith || !isCurrentDmFriend() || ws?.readyState !== WebSocket.OPEN) return;
  if (!adminGroups.some(group => group.channel === channel)) return;
  closeDmShare();
  const id = crypto.randomUUID(), now = Date.now();
  const optimistic = { type: 'dm', id, dm: currentDm, name: me, from: me, to: currentDmWith, kind: 'passkey', channel, passkey: '', text: '', server: myServer, time: now, reactions: {}, };
  pendingDm.set(id, optimistic);
  upsertDmMessage(optimistic);
  renderDmLog();
  ws.send(JSON.stringify({ type: 'dm', id, name: me, to: currentDmWith, kind: 'passkey', channel, server: myServer, vc: tickClientVector(), }));
  pulseSend(myServer);
  noteActivity();
  logHistory(`dm · sharing group code for #${channel} with ${currentDmWith} → broker verifies admin role and stamps the current passkey`, 'dm');
}
function refreshUnreadCount() {
  if (unreadAnchor == null) {
    unreadCount = 0; } else { unreadCount = messages.filter(m => (m.seq || 0) >= unreadAnchor).length;
    if (unreadCount === 0) unreadAnchor = null;
  }
  updateNewJump();
}
function updateNewJump() {
  const btn = $('newJump');
  if (!btn) return;
  if (unreadCount > 0) {
    btn.hidden = false; btn.textContent = `${unreadCount} new ↓`;
    btn.title = `${unreadCount} unread message${unreadCount === 1 ? '' : 's'} since seq #${lastReadSeq}`; } else { btn.hidden = true;
  }
}
function initUnread() {
  unreadAnchor = null; unreadCount = 0;
  lastReadSeq = Number(readSeqMap()[currentChannel]) || 0;
  const maxSeq = messages.reduce((max, m) => Math.max(max, m.seq || 0), 0);
  if (lastReadSeq > 0 && maxSeq < lastReadSeq) {
    lastReadSeq = 0;
    saveCursorSeq(currentChannel, 0);
  }
  if (lastReadSeq > 0) {
    const unread = messages.filter(m => (m.seq || 0) > lastReadSeq);
    if (unread.length > 0) unreadAnchor = unread[0].seq;
  }
  refreshUnreadCount();
}
function markRead() {
  let maxSeq = lastReadSeq;
  for (const m of messages) if ((m.seq || 0) > maxSeq) maxSeq = m.seq;
  if (maxSeq > lastReadSeq) {
    lastReadSeq = maxSeq;
    saveCursorSeq(currentChannel, lastReadSeq);
  }
  unreadAnchor = null; unreadCount = 0;
  updateNewJump();
  const divider = $('unreadDivider');
  if (divider) divider.remove();
}
function scrollToDivider() {
  const divider = $('unreadDivider'), log = $('log');
  if (!divider) return;
  log.scrollTop = Math.max(0, divider.offsetTop - 10);
}
function upsertMessage(m) {
  const prev = messagesById.get(m.id);
  if (prev) {
    Object.assign(prev, m);
    if (m.votes) prev.votes = { ...m.votes };
    if (m.reactions) prev.reactions = cloneReactions(m.reactions);
    return prev;
  }
  const next = { ...m, votes: m.votes && typeof m.votes === 'object' ? { ...m.votes } : {}, reactions: cloneReactions(m.reactions), };
  messages.push(next);
  messages.sort((a, b) => (a.seq || 0) - (b.seq || 0));
  messagesById.set(next.id, next);
  return next;
}
function loadHistory(history) {
  messages = [];
  messagesById.clear();
  pending.clear();
  for (const raw of history || []) {
    if (!raw || !raw.id || typeof raw.text !== 'string' || !raw.name) continue;
    mergeClientVector(raw.vc);
    const m = { ...raw, votes: raw.votes && typeof raw.votes === 'object' ? { ...raw.votes } : {}, reactions: cloneReactions(raw.reactions), };
    if (m.deleted) { m.text = ''; m.reactions = {}; m.pinned = false; }
    messages.push(m);
    messagesById.set(m.id, m);
  }
  messages.sort((a, b) => (a.seq || 0) - (b.seq || 0));
  editingId = null; editDraft = '';
  pickerFor = null;
  closeProfile();
}
function isDescendant(node, rootId) {
  let parentId = node && node.replyTo, guard = 0;
  while (parentId && guard++ < 200) {
    if (parentId === rootId) return true;
    const parent = messagesById.get(parentId);
    parentId = parent ? parent.replyTo : null;
  }
  return false;
}
function countDescendants(id) { return messages.reduce((count, m) => count + (isDescendant(m, id) ? 1 : 0), 0); }
function sortForView(list) {
  const copy = [...list];
  if (sortMode === 'top') {
    copy.sort((a, b) => voteScore(b.votes) - voteScore(a.votes) || (a.seq || 0) - (b.seq || 0)); } else if (sortMode === 'clock') {
    copy.sort((a, b) => (a.lamport || 0) - (b.lamport || 0) || (a.seq || 0) - (b.seq || 0)); } else { copy.sort((a, b) => (a.seq || 0) - (b.seq || 0));
  }
  return copy;
}
function replyRefButton(replyTo) {
  const parent = messagesById.get(replyTo), btn = el('button', 'reply-ref');
  btn.type = 'button';
  btn.append(el('span', 'reply-arrow', '↳'));
  const label = parent ? `${parent.name}${parent.seq ? ' · #' + parent.seq : ''}: ${preview(parent, 42)}` : 'message not in this history window';
  btn.append(el('span', '', label));
  btn.title = 'Jump to the message this replies to'; btn.onclick = () => { if (parent) scrollToMessage(parent.id);
    else setStatus('The parent message is outside the current history window', 2500); };
  return btn;
}
function actionButton(symbol, label, onClick, pressed) {
  const button = el('button', '', symbol);
  button.type = 'button'; button.title = label;
  button.setAttribute('aria-label', label);
  if (pressed !== undefined) button.setAttribute('aria-pressed', String(pressed));
  button.onclick = e => { e.stopPropagation();
    onClick(); };
  return button;
}
function msgActions(m) {
  if (m.deleted) return null;
  const bar = el('div', 'msg-actions');
  bar.append( actionButton('↩', 'Reply', () => startReply(m.id)), actionButton('☺', 'Add reaction', () => togglePicker(m.id)),
    actionButton('📌', m.pinned ? 'Unpin message' : 'Pin message', () => sendPin(m), m.pinned), );
  if (m.name === me) bar.append( actionButton('✎', 'Edit message', () => startEdit(m)), actionButton('🗑', 'Delete message', () => deleteMessage(m)), );
  return bar;
}
function voteBar(m) {
  const votes = m.votes || {}, mine = Object.hasOwn(votes, me) ? votes[me] : 0, bar = el('div', 'votes'), arrow = (value, cls, label, symbol) => { const button = el('button', cls, symbol);
    button.type = 'button';
    button.setAttribute('aria-label', label);
    button.setAttribute('aria-pressed', String(mine === value));
    button.onclick = () => { noteActivity();
      if (ws?.readyState !== WebSocket.OPEN) return;
      ws.send(JSON.stringify({ type: 'vote', id: m.id, value: mine === value ? 0 : value })); };
    return button; };
  bar.append(arrow(1, 'up', 'Upvote', '▲'), el('span', '', String(voteScore(votes))), arrow(-1, 'down', 'Downvote', '▼'));
  return bar;
}
function reactionBar(m) {
  const entries = Object.entries(m.reactions || {}).filter(([, names]) => names && Object.keys(names).length > 0);
  if (entries.length === 0) return null;
  const bar = el('div', 'reactions');
  for (const [emoji, names] of entries) {
    const mine = Boolean(me && names[me]), chip = el('button', 'react-chip' + (mine ? ' mine' : ''));
    chip.type = 'button'; chip.title = `${Object.keys(names).join(', ')} reacted ${emoji}`;
    chip.setAttribute('aria-label', `React ${emoji}, ${Object.keys(names).length} so far`);
    chip.setAttribute('aria-pressed', String(mine));
    chip.append(el('span', 'emoji', emoji), el('span', 'count', String(Object.keys(names).length)));
    chip.onclick = () => sendReaction(m.id, emoji);
    bar.append(chip);
  }
  return bar;
}
function reactionPicker(m) {
  const picker = el('div', 'react-picker');
  for (const emoji of REACTIONS) {
    const mine = Boolean(m.reactions?.[emoji]?.[me]), button = el('button', mine ? 'on' : '', emoji);
    button.type = 'button'; button.title = mine ? 'Remove your reaction' : 'React with ' + emoji;
    button.setAttribute('aria-label', (mine ? 'Remove ' : 'React with ') + emoji);
    button.onclick = () => sendReaction(m.id, emoji);
    picker.append(button);
  }
  return picker;
}
function editForm(m) {
  const form = el('form', 'edit-form'), input = el('input');
  input.type = 'text'; input.maxLength = 500;
  input.value = editDraft;
  input.setAttribute('aria-label', 'Edit message');
  input.autocomplete = 'off';
  input.oninput = () => { editDraft = input.value; };
  input.onkeydown = e => { if (e.key === 'Escape') {
      e.preventDefault();
      cancelEdit();
    } };
  const save = el('button', 'edit-save', 'Save');
  save.type = 'submit';
  const cancel = el('button', 'edit-cancel', 'Cancel');
  cancel.type = 'button'; cancel.onclick = cancelEdit;
  form.append(input, save, cancel);
  form.onsubmit = e => { e.preventDefault();
    submitEdit(m); };
  if (editFocusPending) {
    editFocusPending = false;
    requestAnimationFrame(() => { input.focus();
      input.setSelectionRange(input.value.length, input.value.length); });
  }
  return form;
}
function buildMessageRow(m, isPending) {
  const row = el('article', 'msg');
  row.dataset.id = m.id;
  if (m.seq) row.dataset.seq = String(m.seq);
  if (isPending) row.dataset.pending = 'true';
  const rail = el('div', 'rail'), av = avatar(m.name);
  av.classList.add('clickable');
  av.title = 'View ' + m.name;
  av.onclick = e => { e.stopPropagation(); openProfile(m.name, av); };
  rail.append(av);
  const content = el('div', 'content');
  if (m.replyTo) content.append(replyRefButton(m.replyTo));
  const meta = el('div', 'meta'), who = el('span', 'name clickable', m.name);
  who.style.color = colorOf(m.name); who.title = 'View ' + m.name;
  who.onclick = e => { e.stopPropagation(); openProfile(m.name, who); };
  meta.append(who);
  if (m.name === me) meta.append(el('span', 'you', 'you'));
  if (m.time) meta.append(el('time', '', timeLabel(m.time)));
  if (m.editedAt && !m.deleted) {
    const edited = el('span', 'tag edited', `edited · seq #${m.editSeq ?? '—'}`);
    edited.title = 'Append-only edit event · Lamport ' + (m.editLamport ?? '—');
    meta.append(edited);
  }
  if (m.seq) {
    const clockTag = el('button', 'tag clock-tag', 'seq #' + m.seq + (m.lamport ? ' · Lamport ' + m.lamport : ''));
    clockTag.type = 'button'; clockTag.title = 'Open vector clock details';
    clockTag.setAttribute('aria-label', `Vector clock details for seq ${m.seq}`);
    clockTag.onclick = e => { e.stopPropagation();
      openClockPop(m, clockTag); };
    meta.append(clockTag);
  }
  if (!isPending) {
    const peers = concurrentPeers(m);
    if (peers.length > 0) {
      const names = [...new Set(peers.map(p => p.name))], shown = names.slice(0, 2).join(', ') + (names.length > 2 ? ` +${names.length - 2}` : '');
      const tag = el('button', 'tag concurrent', '∥ concurrent with ' + shown);
      tag.type = 'button';
      tag.title = 'Sent without seeing ' + peers.map(p => `${p.name}${p.seq ? ' #' + p.seq : ''}`).join(', ') + ' — click for vector clocks';
      tag.onclick = e => { e.stopPropagation();
        openClockPop(m, tag); };
      meta.append(tag);
    }
  }
  if (isPending) meta.append(el('span', 'tag', 'sending…'));
  if (m.replay) meta.append(el('span', 'tag', 'replayed'));
  content.append(meta);
  if (editingId === m.id && !isPending && !m.deleted) {
    content.append(editForm(m)); } else { const body = el('div', 'body' + (m.deleted ? ' deleted' : ''), m.deleted ? 'This message was deleted' : m.text);
    content.append(body);
    if (!isPending) {
      const foot = el('div', 'msg-foot');
      if (!m.deleted) foot.append(voteBar(m));
      const reactions = m.deleted ? null : reactionBar(m);
      if (reactions) foot.append(reactions);
      if (!m.deleted) {
        const add = el('button', 'react-add', '＋');
        add.type = 'button'; add.title = 'Add reaction';
        add.setAttribute('aria-label', 'Add reaction');
        add.onclick = () => togglePicker(m.id);
        foot.append(add);
      }
      const replies = countDescendants(m.id);
      if (replies > 0) {
        const link = el('button', 'thread-link', `${replies} ${replies === 1 ? 'reply' : 'replies'}`);
        link.type = 'button'; link.title = 'Show this thread';
        link.onclick = () => setThreadFilter(m.id);
        foot.append(link);
      }
      content.append(foot);
      if (pickerFor === m.id && !m.deleted) content.append(reactionPicker(m));
      const actions = msgActions(m);
      if (actions) content.append(actions);
    }
  }
  row.append(rail, content);
  return row;
}
function sortedThreadIds(rootId) {
  const root = messagesById.get(rootId);
  if (!root) return null;
  return new Set(messages.filter(m => m.id === rootId || isDescendant(m, rootId)).map(m => m.id));
}
function renderBars() {
  const pinned = messages.filter(m => m.pinned && !m.deleted).sort((a, b) => (a.pinSeq || 0) - (b.pinSeq || 0)), pinBar = $('pinnedBar');
  if (pinned.length === 0) {
    pinBar.hidden = true;
    pinBar.replaceChildren(); } else { pinBar.hidden = false;
    const label = el('span', 'pin-label', '📌 Pinned'), chips = pinned.map(m => { const chip = el('button', 'pin-chip');
      chip.type = 'button'; chip.title = `Pinned by ${m.pinnedBy || 'someone'} · click to jump`;
      chip.append(el('b', '', m.name + ':'), el('span', '', preview(m, 34)));
      chip.onclick = () => scrollToMessage(m.id);
      return chip; });
    pinBar.replaceChildren(label, ...chips);
  }
  const threadBar = $('threadBar');
  if (threadRootId && messagesById.has(threadRootId)) {
    const count = countDescendants(threadRootId), root = messagesById.get(threadRootId);
    const label = el('span', 'thread-label', `Thread on ${root.name}${root.seq ? ' · #' + root.seq : ''} · ${count} ${count === 1 ? 'reply' : 'replies'}`), all = el('button', 'thread-all', 'Show all');
    all.type = 'button'; all.onclick = () => setThreadFilter(null);
    threadBar.hidden = false;
    threadBar.replaceChildren(label, all); } else { threadBar.hidden = true;
    threadBar.replaceChildren();
  }
  for (const btn of document.querySelectorAll('.sort-btn')) {
    const active = btn.dataset.sort === sortMode;
    btn.classList.toggle('on', active);
    btn.setAttribute('aria-pressed', String(active));
  }
}
function unreadDivider() {
  const divider = el('div', 'unread-divider');
  divider.id = 'unreadDivider';
  divider.append(el('span', '', `New messages · ${unreadCount} since seq #${lastReadSeq}`));
  return divider;
}
function renderLog(options = {}) {
  const opts = { keep: false, bottom: false, top: false, ...options }, log = $('log');
  closeProfile();
  closeClockPop();
  const prevNear = isNearBottom(), prevTop = log.scrollTop, prevHeight = log.scrollHeight;
  renderBars();
  if (threadRootId && !messagesById.has(threadRootId)) threadRootId = null;
  const threadIds = threadRootId ? sortedThreadIds(threadRootId) : null;
  let confirmed = messages.filter(m => !threadIds || threadIds.has(m.id));
  confirmed = sortForView(confirmed);
  let pendingList = [];
  for (const p of pending.values()) {
    if (!threadIds) pendingList.push(p);
    else if (p.replyTo && (threadIds.has(p.replyTo) || p.replyTo === threadRootId)) pendingList.push(p);
  }
  pendingList.sort((a, b) => (a.time || 0) - (b.time || 0));
  const frag = document.createDocumentFragment(), showDivider = sortMode === 'new' && !threadRootId && unreadAnchor != null;
  let dividerPlaced = false;
  for (const m of confirmed) {
    if (showDivider && !dividerPlaced && (m.seq || 0) >= unreadAnchor) {
      frag.append(unreadDivider());
      dividerPlaced = true;
    }
    frag.append(buildMessageRow(m, false));
  }
  for (const p of pendingList) frag.append(buildMessageRow(p, true));
  log.replaceChildren(frag);
  if (opts.top) {
    log.scrollTop = 0; } else if (opts.bottom) {
    scrollDown(); } else if (opts.keep) {
    if (prevNear) scrollDown();
    else log.scrollTop = Math.max(0, prevTop + (log.scrollHeight - prevHeight)); } else if (showDivider) {
    requestAnimationFrame(scrollToDivider); } else { scrollDown();
  }
}
function scrollToMessage(id, flash = true) {
  if (!messagesById.has(id)) return;
  if (threadRootId && !sortedThreadIds(threadRootId)?.has(id)) threadRootId = null;
  const row = [...$('log').children].find(node => node.dataset.id === id);
  if (!row) {
    renderLog({ keep: true });
  }
  const target = [...$('log').children].find(node => node.dataset.id === id);
  if (!target) return;
  const log = $('log');
  log.scrollTo({ top: Math.max(0, target.offsetTop - log.offsetTop - 46), behavior: 'smooth' });
  if (flash) {
    target.classList.remove('flash');
    void target.offsetWidth;
    target.classList.add('flash');
    setTimeout(() => target.classList.remove('flash'), 1400);
  }
}
function updateReplyBar() {
  const bar = $('replyBar'), target = replyTarget ? messagesById.get(replyTarget) : null;
  if (!target) {
    bar.hidden = true;
    bar.replaceChildren();
    return;
  }
  const text = el('span', 'reply-bar-text');
  text.append(el('b', '', `Replying to ${target.name}${target.seq ? ' · #' + target.seq : ''}`), el('span', '', preview(target, 64)));
  const cancel = el('button', 'reply-cancel', '✕');
  cancel.type = 'button'; cancel.title = 'Cancel reply';
  cancel.setAttribute('aria-label', 'Cancel reply');
  cancel.onclick = () => { replyTarget = null;
    updateReplyBar();
    $('text').focus(); };
  bar.hidden = false;
  bar.replaceChildren(text, cancel);
}
function startReply(id) {
  if (!messagesById.has(id)) return;
  replyTarget = id;
  closeProfile();
  updateReplyBar();
  $('text').focus();
  logHistory(`reply · targeting seq #${messagesById.get(id).seq} · replyTo will be ordered after its parent by the broker`, 'reply');
}
function startEdit(m) {
  if (m.name !== me || m.deleted) return;
  editingId = m.id; editDraft = m.text;
  editFocusPending = true; pickerFor = null;
  closeProfile();
  renderLog({ keep: true });
}
function cancelEdit() {
  editingId = null; editDraft = '';
  editFocusPending = false;
  renderLog({ keep: true });
}
function submitEdit(m) {
  const text = editDraft.trim();
  if (!text) {
    setStatus('Message cannot be empty', 2000);
    return;
  }
  if (text === m.text) {
    cancelEdit();
    return;
  }
  noteActivity();
  if (ws?.readyState !== WebSocket.OPEN) {
    setStatus('Not connected — try again in a moment', 2500);
    return;
  }
  const id = crypto.randomUUID(), vc = tickClientVector();
  inFlightEdit.set(id, { target: m.id, text });
  ws.send(JSON.stringify({ type: 'edit', id, target: m.id, text, vc }));
  setStatus('Saving edit…', 1800);
  logHistory(`client · edit event sent for seq #${m.seq} · append-only: broker assigns a new seq, the original text is replaced on every replica`, 'edit');
}
function deleteMessage(m) {
  if (m.name !== me || m.deleted) return;
  if (!window.confirm('Delete this message? Everyone will see a tombstone.')) return;
  noteActivity();
  if (ws?.readyState !== WebSocket.OPEN) return;
  const vc = tickClientVector();
  ws.send(JSON.stringify({ type: 'delete', id: crypto.randomUUID(), target: m.id, vc }));
  logHistory(`client · delete event sent for seq #${m.seq} · broker will sequence a tombstone and clear the text on all replicas`, 'delete');
}
function sendReaction(targetId, emoji) {
  noteActivity();
  pickerFor = null;
  if (ws?.readyState !== WebSocket.OPEN) return;
  const vc = tickClientVector();
  ws.send(JSON.stringify({ type: 'reaction', id: crypto.randomUUID(), target: targetId, emoji, vc }));
}
function sendPin(m) {
  noteActivity();
  if (ws?.readyState !== WebSocket.OPEN) return;
  const vc = tickClientVector();
  ws.send(JSON.stringify({ type: 'pin', id: crypto.randomUUID(), target: m.id, pinned: !m.pinned, vc }));
}
function togglePicker(id) {
  pickerFor = pickerFor === id ? null : id;
  renderLog({ keep: true });
}
function setThreadFilter(id) {
  threadRootId = id; pickerFor = null;
  if (id) {
    closeProfile();
    renderLog({ top: true });
    const root = messagesById.get(id);
    logHistory(`thread · focused on seq #${root?.seq ?? '?'} · replies found through replyTo causal links`, 'reply'); } else { renderLog({});
    logHistory('thread · back to the full room timeline', 'view');
  }
}
function setSortMode(mode) {
  if (!['new', 'top', 'clock'].includes(mode) || sortMode === mode) return;
  sortMode = mode; pickerFor = null;
  renderBars();
  renderLog({ top: mode !== 'new' });
  if (mode === 'new' && !unreadAnchor) scrollDown();
  const note = mode === 'new' ? 'sort · New = broker seq ascending (total order assigned by the sequencer)' : mode === 'top' ? 'sort · Top = vote score descending (broker-serialized votes), ties broken by seq'
      : 'sort · Clock = Lamport logical clock ascending (send tick / max+1 receive rule), ties broken by seq';
  logHistory(note, 'view');
}
function applyLocalEvent(ev, map = messagesById) {
  const m = map.get(ev.target);
  if (!m) return false;
  if (ev.type === 'edit') {
    if (m.deleted) return false;
    m.text = ev.text; m.editedAt = ev.time;
    m.editSeq = ev.seq; m.editLamport = ev.lamport;
    m.revision = (m.revision || 0) + 1;
    return true;
  }
  if (ev.type === 'delete') {
    if (m.deleted) return false;
    m.text = ''; m.deleted = true;
    m.deletedAt = ev.time; m.deleteSeq = ev.seq;
    m.deleteLamport = ev.lamport; m.reactions = {};
    m.pinned = false; m.pinnedBy = undefined;
    m.pinnedAt = undefined; m.pinSeq = undefined;
    m.revision = (m.revision || 0) + 1;
    return true;
  }
  if (ev.type === 'reaction') {
    if (m.deleted) return false;
    if (!m.reactions || typeof m.reactions !== 'object') m.reactions = {};
    const byName = m.reactions[ev.emoji] || {};
    if (ev.active) byName[ev.name] = true;
    else delete byName[ev.name];
    if (Object.keys(byName).length === 0) delete m.reactions[ev.emoji];
    else m.reactions[ev.emoji] = byName;
    m.revision = (m.revision || 0) + 1;
    return true;
  }
  if (ev.type === 'pin') {
    if (m.deleted) return false;
    m.pinned = Boolean(ev.pinned); m.pinnedBy = ev.pinned ? ev.name : undefined;
    m.pinnedAt = ev.pinned ? ev.time : undefined; m.pinSeq = ev.pinned ? ev.seq : undefined;
    m.revision = (m.revision || 0) + 1;
    return true;
  }
  return false;
}
function handleMutationFrame(ev) {
  mergeClientVector(ev.vc);
  const target = messagesById.get(ev.target), applied = applyLocalEvent(ev);
  if (!applied) return;
  if (ev.type === 'edit') {
    inFlightEdit.delete(ev.id);
    if (editingId === ev.target) {
      editingId = null; editDraft = '';
      editFocusPending = false;
    }
    logHistory(`edit · append-only event seq #${ev.seq} · Lamport ${ev.lamport} · broker verified author ${ev.name} → seq #${target.seq} updated on all 3 replicas`, 'edit');
    setStatus('Edit confirmed', 1400); } else if (ev.type === 'delete') {
    if (editingId === ev.target) {
      editingId = null; editDraft = '';
      editFocusPending = false;
    }
    if (replyTarget === ev.target) {
      replyTarget = null;
      updateReplyBar();
    }
    logHistory(`delete · tombstone event seq #${ev.seq} · Lamport ${ev.lamport} · broker verified author ${ev.name} → text cleared on all replicas, history replay shows tombstone`, 'delete');
  } else if (ev.type === 'reaction') {
    logHistory(`reaction · ${ev.name} ${ev.active ? 'added' : 'removed'} ${ev.emoji} on seq #${target.seq} · broker serialized a replicated counter event seq #${ev.seq} (Lamport ${ev.lamport})`, 'reaction');
  } else if (ev.type === 'pin') {
    logHistory(`pin · ${ev.name} ${ev.pinned ? 'pinned' : 'unpinned'} ${target.name}'s seq #${target.seq} · metadata event seq #${ev.seq} (Lamport ${ev.lamport}) → persisted with history window`, 'pin');
    flashNode('nodeSaved', 500);
  }
  pickerFor = null;
  flashNode('nodeBroker', 420);
  renderLog({ keep: true });
}
function handleChatFrame(m) {
  mergeClientVector(m.vc);
  if (m.pending) {
    pending.set(m.id, m);
    renderLog({ keep: true });
    return;
  }
  const prev = messagesById.get(m.id), wasNear = isNearBottom() && !$('chatView').hidden, own = m.name === me;
  pending.delete(m.id);
  upsertMessage(m);
  $('brokerSub').textContent = 'seq #' + m.seq + ' · Lamport ' + m.lamport;
  const parent = m.replyTo ? messagesById.get(m.replyTo) : null, parentBit = m.replyTo ? `reply to #${parent?.seq ?? '?'} via replyTo · ` : '', peers = prev ? [] : concurrentPeers(m);
  if (peers.length > 0) {
    const label = peers.slice(0, 3).map(p => `${p.name}${p.seq ? ' #' + p.seq : ''}`).join(', ')
      + (peers.length > 3 ? ` +${peers.length - 3}` : '');
    logHistory(`vector clock · ${m.name}'s seq #${m.seq} is concurrent with ${label} — neither had seen the other when sent`, 'vector');
  }
  if (own) {
    markRead();
    renderLog({ bottom: true });
    if (!prev) {
      pulseConfirmed(m.server || myServer);
      logHistory(`broker · ${parentBit}total order seq #${m.seq} · Lamport logical clock ${m.lamport} (receive rule max+1) → broadcast to 3 replicas`, 'broker');
      if (m.replyTo) {
        logHistory(`vector clock · reply seq #${m.seq} strictly dominates parent #${parent?.seq ?? '?'} → causal order verified by broker`, 'vector');
      }
      logHistory(`ack · ${m.server || myServer} confirmed to client · persistence snapshot (seq #${m.seq}, atomic temp+rename) · dedupe id retained`, 'persistence');
    } } else if (wasNear) {
    markRead();
    renderLog({ bottom: true });
    if (!prev) {
      pulseInbound(m.server);
      logHistory(`broadcast · ${m.server || 'replica'} → client · seq #${m.seq} · Lamport logical clock ${m.lamport}${m.replyTo ? ' · reply to #' + (parent?.seq ?? '?') : ''}`, 'broadcast');
    } } else if (prev) {
    renderLog({ keep: true }); } else { if (unreadAnchor == null || (m.seq || 0) < unreadAnchor) unreadAnchor = m.seq;
    refreshUnreadCount();
    renderLog({ keep: true });
    pulseInbound(m.server);
    logHistory(`broadcast · ${m.server || 'replica'} → client · seq #${m.seq} · Lamport logical clock ${m.lamport}${m.replyTo ? ' · reply to #' + (parent?.seq ?? '?') : ''}`, 'broadcast');
    logHistory(`cursor · unread divider placed before seq #${unreadAnchor} · last read seq #${lastReadSeq} kept locally`, 'cursor');
  }
}
function showTyping() {
  const names = [...typers.keys()];
  $('typing').textContent = names.length === 0 ? '' : names.length === 1 ? names[0] + ' is typing…' : names.length + ' people are typing…';
}
function stopTyping(name) {
  clearTimeout(typers.get(name));
  typers.delete(name);
  showTyping();
}
function someoneTyping(name) {
  if (name === me) return;
  if (!typers.has(name)) logHistory(`${name} typing → server → broker → broadcast to replicas`, 'typing');
  clearTimeout(typers.get(name));
  typers.set(name, setTimeout(() => stopTyping(name), 3000));
  showTyping();
}
function notice(text) {
  const log = $('log');
  if (unreadAnchor != null) { logHistory(`notice · ${text}`, 'presence'); return; }
  logHistory(`notice · ${text}`, 'presence');
  const near = isNearBottom();
  log.append(el('div', 'notice', text));
  if (near) scrollDown();
}
function stackAvatars(container, users, max = 4) {
  const shown = users.slice(0, max), nodes = shown.map(name => { const a = avatar(name);
    a.title = `${name} · ${statusLabel(name)}`;
    return a; });
  if (users.length > shown.length) nodes.push(el('span', 'more', '+' + (users.length - shown.length)));
  container.replaceChildren(...nodes);
}
function renderPeople(users) {
  const here = hereInChannel(users);
  if ($('headPeople')) stackAvatars($('headPeople'), here, 4);
  const idleHere = here.filter(name => statusOf(name) === 'idle').length, idleAll = users.filter(name => statusOf(name) === 'idle').length;
  if ($('onlineLabel')) {
    $('onlineLabel').textContent = currentChannel ? here.length + ' in #' + currentChannel + (idleHere ? ' · ' + idleHere + ' idle' : '') + (myServer ? ' · ' + myServer : '')
      : users.length + ' online' + (idleAll ? ' · ' + idleAll + ' idle' : '');
  }
  if ($('onlineSub')) $('onlineSub').textContent = users.length + ' online' + (idleAll ? ' · ' + idleAll + ' idle' : '');
  if ($('onlineNames')) $('onlineNames').textContent = here.length === 0 ? 'No one else here yet — say hi' : here.slice(0, 4).join(', ') + (here.length > 4 ? ' +' + (here.length - 4) : '');
  if ($('joinOnline')) $('joinOnline').textContent = users.length + ' online' + (idleAll ? ' · ' + idleAll + ' idle' : '');
  renderFriendsView();
  if (currentDm) updateDmChrome();
  renderChatsSidebar();
}
function without(from, remove) {
  const rest = [...remove];
  return from.filter(name => { const i = rest.indexOf(name);
    if (i === -1) return true;
    rest.splice(i, 1);
    return false; });
}
function presence(users, statuses, channelMap) {
  const prevStatuses = userStatuses;
  currentUsers = users; userStatuses = statuses && typeof statuses === 'object' ? statuses : {};
  channelUsers = channelMap && typeof channelMap === 'object' ? channelMap : {};
  closeProfile();
  renderPeople(users);
  renderJoinChannels();
  pulsePresence();
  const here = hereInChannel(users);
  if (known === null) {
    if (here.includes(me) || users.includes(me)) known = here;
    return;
  }
  for (const name of users) {
    if (name === me) continue;
    const before = prevStatuses[name], now = userStatuses[name] || 'online';
    if (before && before !== now) {
      logHistory(`presence · ${name} is now ${now} (activity lease on their replica → broker aggregates → broadcast)`, 'presence');
    }
  }
  if (!currentChannel) {
    known = here;
    return;
  }
  without(here, known).forEach(name => { if (name === me) return;
    notice(name + ' joined #' + currentChannel);
    logHistory(`${name} joined #${currentChannel} → presence reported to broker → broadcast to all replicas`, 'presence'); });
  without(known, here).forEach(name => { if (name === me) return;
    notice(name + ' left #' + currentChannel);
    logHistory(`${name} left #${currentChannel} → presence recomputed at broker → broadcast to all replicas`, 'presence'); });
  known = here;
}
function setMyState(next) {
  if (myState === next) return;
  myState = next;
  if (ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type: 'status', state: next }));
  }
  if (next === 'idle') {
    logHistory('presence · no activity for 60s → client lease marks you idle → replica → broker aggregates → broadcast', 'presence'); } else {
    logHistory('presence · activity resumed → status online reported → broker broadcasts the presence update', 'presence');
  }
  renderPeople(currentUsers);
  if (profileName) renderProfile(profileName);
}
function noteActivity() {
  lastActivity = Date.now();
  if (me && myState === 'idle') setMyState('online');
}
function afterHistoryLoad() {
  initUnread();
  updateReplyBar();
  if (unreadAnchor != null) {
    renderLog({}); } else { markRead();
    renderLog({ bottom: true });
  }
}
function readStoredToken() {
  try { return localStorage.getItem('distchat-token') || ''; } catch { return ''; }
}
function storeToken(token) {
  try { if (token) localStorage.setItem('distchat-token', token);
    else localStorage.removeItem('distchat-token'); } catch { /* private mode */ }
}
function setAuthError(text) {
  const node = $('authError');
  if (node) node.textContent = text || '';
}
function updateAuthUi() {
  const login = authMode === 'login', loginTab = $('loginTab'), registerTab = $('registerTab');
  if (loginTab) {
    loginTab.classList.toggle('on', login);
    loginTab.setAttribute('aria-selected', String(login));
  }
  if (registerTab) {
    registerTab.classList.toggle('on', !login);
    registerTab.setAttribute('aria-selected', String(!login));
  }
  const name = $('name');
  if (name) name.disabled = authBusy;
  const password = $('password');
  if (password) {
    password.disabled = authBusy; password.autocomplete = login ? 'current-password' : 'new-password';
  }
  const btn = $('welcomeBtn');
  if (btn) {
    btn.disabled = authBusy;
    btn.textContent = authBusy ? (pendingAuthRequest?.mode === 'resume' ? 'Resuming…' : 'Please wait…') : login ? 'Log in' : 'Create account';
  }
  const note = $('authNote');
  if (note) {
    note.textContent = login ? 'Log in with your username and password. Your username stays reserved to your account.'
      : 'Pick a username once. Password must be at least 8 characters — there is no email recovery.';
  }
}
function setAuthMode(mode) {
  if (authBusy) return;
  authMode = mode === 'register' ? 'register' : 'login';
  setAuthError('');
  updateAuthUi();
}
function closeSocketQuietly() {
  if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
  if (!ws) return;
  const old = ws;
  ws = null; old.onclose = null;
  old.onmessage = null; old.onopen = null;
  try { old.close(); } catch { /* already closing */ }
}
function endSession({ expired = false } = {}) {
  closeSocketQuietly();
  sessionToken = '';
  storeToken('');
  me = ''; myServer = '';
  myState = 'online'; pendingAuthRequest = null;
  authBusy = false; authMode = 'login';
  closeProfile();
  closeClockPop();
  closePickerDom();
  closeChannelPop();
  resetClientState();
  updateAuthUi();
  updateChannelUI();
  renderJoinChannels();
  renderFriendsView();
  renderChannelPopAdmin();
  renderChatsSidebar();
  showView('welcome');
  closeDrawer();
  setAuthError(expired ? 'Your session has ended — log in again.' : '');
  if ($('password')) $('password').value = '';
  if (!expired && $('name')) $('name').value = '';
  logHistory(expired ? 'session · ended → log in again' : 'session · signed out', 'session');
}
function handleAuthOk(m) {
  const request = pendingAuthRequest;
  if (!request || m.id !== request.id) return;
  pendingAuthRequest = null; authBusy = false;
  me = normalizeDisplayName(m.name) || request.name || me;
  if (typeof m.token === 'string' && m.token) {
    sessionToken = m.token;
    storeToken(sessionToken);
  }
  setAuthError('');
  updateAuthUi();
  lastActivity = Date.now(); myState = 'online';
  updateChannelUI();
  renderJoinChannels();
  renderChatsSidebar();
  if (activeView === 'welcome') {
    showView('friends');
    renderFriendsView();
  }
  const how = request.mode === 'register' ? ' · account created' : request.mode === 'resume' ? ' · session resumed' : '';
  logHistory(`session · signed in as ${me}${how} → gateway assigned a replica`, 'session');
  if (pendingCreate) sendChannelCreate();
}
function handleAuthError(m) {
  const request = pendingAuthRequest;
  if (!request || m.id !== request.id) return;
  pendingAuthRequest = null; authBusy = false;
  const message = typeof m.error === 'string' && m.error ? m.error : 'Could not sign in — try again';
  if (request.mode === 'resume') {
    closeSocketQuietly();
    if (me) {
      endSession({ expired: true });
      if (message) setAuthError(message); } else { sessionToken = '';
      storeToken('');
      setAuthError(m.code === 'SESSION_INVALID' ? 'Your saved session has ended — log in again.' : message);
      updateAuthUi();
    }
    logHistory(`session · resume rejected (${m.code || 'error'}) → log in again`, 'session');
    return;
  }
  closeSocketQuietly();
  setAuthError(message);
  updateAuthUi();
  logHistory(`session · sign-in failed (${m.code || 'error'}): ${message}`, 'session');
}
function startAuth(request) {
  if (authBusy) return;
  authBusy = true;
  setAuthError('');
  pendingAuthRequest = { id: crypto.randomUUID(), ...request };
  updateAuthUi();
  myState = 'online'; lastActivity = Date.now();
  updateChannelUI();
  logHistory(`session · ${request.mode === 'register' ? 'creating account' : 'logging in'} as ${request.name} → ${request.mode === 'register' ? 'broker hashes the password and reserves the name' : 'broker verifies the password'}`, 'session');
  connect();
}
const FRAME_HANDLERS = new Map([ ['auth-ok', handleAuthOk], ['auth-error', handleAuthError], ['welcome', handleWelcomeFrame], ['channel-state', handleChannelState], ['social', handleSocial],
  ['channel-admin', handleChannelAdmin], ['channel-join-result', handleJoinResult], ['ack', handleAckFrame], ['channel-meta', handleChannelMeta], ['channel', handleChannelFrame], ['dm', handleDmFrame],
  ['dm-history', handleDmHistory], ['channel-removed', handleChannelRemovedFrame], ['channel-left', handleChannelLeft], ['channel-deleted', handleChannelDeleted], ['account-deleted', handleAccountDeleted],
  ['account-deleted-contact', handleDeletedContact], ['presence', m => presence(m.users || [], m.statuses || {}, m.channels || {})], ['nack', handleNackFrame], ['reset', handleResetFrame],
  ['chat', handleChatMessage], ['edit', handleMutationMessage], ['delete', handleMutationMessage], ['reaction', handleMutationMessage], ['pin', handleMutationMessage], ['vote', handleVoteFrame],
  ['typing', handleTypingFrame], ['error', handleErrorFrame], ]);
function handleWelcomeFrame(m) {
  myServer = m.server || ''; known = null;
  threadRootId = null; replyTarget = null;
  pickerFor = null;
  if (Array.isArray(m.channels)) setDirectory(m.channels);
  currentUsers = Array.isArray(m.online) ? m.online : []; userStatuses = m.statuses && typeof m.statuses === 'object' ? m.statuses : {};
  renderJoinChannels();
  pulseEnter(myServer);
  renderPeople(currentUsers);
  logHistory(`session · round-robin load balancing assigned you to ${myServer} · broker epoch ${shortEpoch(m.epoch)}`, 'round-robin');
  logHistory(`welcome · connected · ${currentUsers.length} online · ${mergedChannels().length} groups in the directory`, 'session');
  if (pendingCreate) {
    updateChannelUI();
    return;
  }
  if (pendingEnter) {
    pendingEnter.requestId = crypto.randomUUID();
    ws.send(JSON.stringify({ type: 'enter', id: pendingEnter.requestId, channel: pendingEnter.channel, passkey: pendingEnter.passkey || '', }));
    logHistory(`client · retry enter #${pendingEnter.channel} after reconnect`, 'group');
    return;
  }
  if (currentChannel) {
    pendingEnter = { channel: currentChannel, passkey: '', source: 'reconnect', requestId: crypto.randomUUID() };
    ws.send(JSON.stringify({ type: 'enter', id: pendingEnter.requestId, channel: currentChannel, passkey: '' }));
    updateChannelUI();
    return;
  }
  loadHistory([]);
  afterHistoryLoad();
  updateChannelUI();
  syncDmComposer();
  if (activeView === 'dm' && currentDm) {
    setDmNotice('');
    loadDmHistory(); } else if (activeView === 'welcome') {
    openFriends(); } else { renderFriendsView();
    renderChatsSidebar();
  }
}
function handleAckFrame(m) {
  if (pendingLeave && m.id === pendingLeave.id) pendingLeave = null;
  if (joinActionId && m.id === joinActionId) {
    joinActionId = null;
    setJoinError('');
    renderJoinChannels();
  }
  if (m.id && joinDecisionIds.has(m.id)) {
    const requestId = joinDecisionIds.get(m.id);
    joinDecisionIds.delete(m.id);
    pendingJoinDecisions.delete(requestId);
    renderChannelPopAdmin();
    updateGroupRequestBadge();
  }
}
function handleChannelFrame(m) {
  const name = normalizeChannelInput(m.channel);
  if (!name) return;
  mergeClientVector(m.vc);
  const existed = channelsDir.some(entry => entry.name === name);
  if (!existed) {
    channelsDir.push({ name, createdBy: m.createdBy || 'someone', createdAt: Number(m.time) || Date.now(), seq: Number(m.seq) || 0 });
  }
  renderJoinChannels();
  renderChatsSidebar();
  if (pendingCreate && m.id === pendingCreate.id) {
    const created = pendingCreate;
    pendingCreate = null; selectedChannel = name;
    pendingEnter = { channel: name, passkey: '', source: 'create', requestId: crypto.randomUUID() };
    if (ws?.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ type: 'enter', id: pendingEnter.requestId, channel: name, passkey: '' }));
    }
    logHistory(`group · ${m.createdBy || me} created #${name} (${created.name}) · sequenced seq #${m.seq} · Lamport ${m.lamport} · broker broadcast to all 3 replicas`, 'group');
    return;
  }
  if (!existed) {
    logHistory(`group · ${m.createdBy || 'someone'} created #${name} · seq #${m.seq} · directory broadcast to all replicas`, 'group');
  }
}
function handleChannelRemovedFrame(m) {
  const channel = normalizeChannelInput(m.channel);
  if (!channel || channel !== currentChannel) return;
  resetGroupState();
  showView('friends');
  renderFriendsView();
  setFriendsNotice(`You were removed from #${channel} by ${m.by || 'the admin'}. Join again with the current passkey.`);
  logHistory(`admin · you were removed from #${channel} · broker ejected you from the group`, 'admin');
}
function handleNackFrame(m) {
  if (pendingAccountDelete && m.id === pendingAccountDelete.id) {
    pendingAccountDelete = null;
    updateAccountDeleteUi(false);
    const errorNode = $('accountDeleteError');
    if (errorNode) errorNode.textContent = m.error || 'Could not delete the account — try again';
    $('accountDeletePassword')?.focus();
    logHistory(`account · deletion rejected (${m.code || 'error'}${m.error ? ': ' + m.error : ''})`, 'session');
    return;
  }
  if (pendingLeave && m.id === pendingLeave.id) {
    const failedChannel = pendingLeave.channel;
    pendingLeave = null;
    if (m.code === 'NOT_MEMBER' || m.code === 'BAD_CHANNEL') {
      if (currentChannel === failedChannel) {
        resetGroupState();
        showView('friends');
        renderFriendsView();
        setFriendsNotice(`You are no longer a member of #${failedChannel}.`);
      } } else { setStatus(`Could not leave #${failedChannel}: ${m.error || m.code || 'try again'}`, 4000);
    }
    logHistory(`group · leave #${failedChannel} rejected (${m.code || 'error'}${m.error ? ': ' + m.error : ''})`, 'group');
    return;
  }
  if (joinActionId && m.id === joinActionId) {
    joinActionId = null;
    setJoinError(m.error || 'That join request could not be completed');
    renderJoinChannels();
  }
  if (m.id && joinDecisionIds.has(m.id)) {
    const requestId = joinDecisionIds.get(m.id);
    joinDecisionIds.delete(m.id);
    pendingJoinDecisions.delete(requestId);
    setStatus('Join request not updated: ' + (m.error || 'try again'), 4000);
    renderChannelPopAdmin();
    updateGroupRequestBadge();
  }
  if (m.id && pending.has(m.id)) {
    pending.delete(m.id);
    renderLog({ keep: true });
  }
  if (pendingCreate && m.id === pendingCreate.id) {
    const info = pendingCreate;
    pendingCreate = null;
    const message = 'Could not create group: ' + (m.error || 'rejected');
    logHistory(`broker · create group #${info.name} rejected (${m.error || 'unknown'}) → nack`, 'replica');
    if (activeView === 'browse') {
      setJoinError(message);
      renderJoinChannels(); } else { setStatus(message, 3500);
    }
    return;
  }
  if (pendingEnter && m.id === pendingEnter.requestId) {
    const failed = pendingEnter.channel;
    logHistory(`broker · enter #${failed} rejected (${m.code || 'error'}${m.error ? ': ' + m.error : ''}) → nack`, 'replica');
    handleEnterFailure(m.code, m.error || m.message);
    return;
  }
  const draft = inFlightEdit.get(m.id);
  if (draft) {
    inFlightEdit.delete(m.id);
    if (draft.dm) {
      if (currentDm === draft.dm) {
        editingId = draft.target; editDraft = draft.text;
        editFocusPending = false;
        setDmNotice('Not applied: ' + (m.error || 'unknown error'));
        renderDmLog({ keep: true });
      } } else { editingId = draft.target;
      editDraft = draft.text;
      renderLog({ keep: true });
    }
  }
  if (m.id && pendingDm.has(m.id)) {
    pendingDm.delete(m.id);
    dmMessages = dmMessages.filter(item => item.id !== m.id);
    dmById.delete(m.id);
    setDmNotice('Not sent: ' + (m.error || 'message rejected'));
    renderDmLog({ keep: true });
    renderChatsSidebar();
    logHistory(`dm · message rejected by broker (${m.error || m.code || 'unknown'}) → removed optimistic echo`, 'dm');
    return;
  }
  if (dmHistoryRequestId && m.id === dmHistoryRequestId) {
    dmHistoryRequestId = null; dmHistoryLoading = false;
    setDmNotice('Could not load this chat: ' + (m.error || m.code || 'try again'));
    renderDmLog({ keep: true });
    syncDmComposer();
    logHistory(`dm · history request rejected (${m.code || m.error || 'error'}) → broker gates history on accepted friends`, 'dm');
    return;
  }
  if (/causal|has not been seen|reply/i.test(m.error || '')) {
    logHistory(`vector clock · reply rejected by broker — sender's vector does not dominate the parent (${m.error || 'causal order'})`, 'vector'); } else {
    logHistory(`broker · rejected request → nack${m.error ? ' (' + m.error + ')' : ''}`, 'replica');
  }
  if (activeView === 'dm') setDmNotice('Not applied: ' + (m.error || 'unknown error'));
  else setStatus('Not applied: ' + (m.error || 'unknown error'), 3000);
}
function handleResetFrame(m) {
  flashNode('nodeBroker', 900);
  const node = $('nodeBroker');
  node.classList.remove('restart');
  void node.offsetWidth;
  node.classList.add('restart');
  pulse('p-broker-saved', { dur: 420 });
  threadRootId = null; replyTarget = null;
  inFlightEdit.clear();
  if (Array.isArray(m.channels)) setDirectory(m.channels);
  const nextChannel = normalizeChannelInput(m.channel) || currentChannel;
  currentChannel = nextChannel; desiredChannel = nextChannel;
  pendingEnter = null;
  updateChannelUI();
  if (nextChannel) {
    loadHistory(m.history);
    afterHistoryLoad(); } else { loadHistory([]);
    updateReplyBar();
    renderBars();
    if ($('log')) $('log').replaceChildren();
  }
  renderJoinChannels();
  renderChatsSidebar();
  if (activeView === 'dm' && currentDm) loadDmHistory();
  logHistory(`crash recovery · broker restarted · new epoch ${shortEpoch(m.epoch)} · ${nextChannel ? '#' + nextChannel + ' restored from disk (' + (m.history || []).length + ' messages)' : 'no group open'}`, 'recovery');
  setStatus('Connection reset — fresh session', 3000);
}
function handleChatMessage(m) {
  if (m.dm || (m.channel && m.channel !== currentChannel)) return;
  handleChatFrame(m);
}
function handleMutationMessage(m) {
  if (m.dm) {
    handleDmMutation(m);
    return;
  }
  if (m.channel && m.channel !== currentChannel) return;
  handleMutationFrame(m);
}
function handleVoteFrame(m) {
  if (m.dm || (m.channel && m.channel !== currentChannel)) return;
  const target = messagesById.get(m.id);
  if (target) {
    target.votes = m.votes && typeof m.votes === 'object' ? { ...m.votes } : {};
    renderLog({ keep: true });
  }
  flashNode('nodeBroker', 450);
  logHistory(`vote · broker updated tally on #${currentChannel} (one vote per name) → broadcast to all replicas`, 'vote');
}
function handleTypingFrame(m) {
  if (m.channel && m.channel !== currentChannel) return;
  someoneTyping(m.name);
}
function handleErrorFrame(m) {
  if (m.code === 'RATE_LIMIT') logHistory('rate limit · token bucket exhausted (burst 6, refill 2/s) → request rejected', 'client');
  if (m.code === 'BAD_CHANNEL') {
    setStatus(m.message || 'That group is not available', 3000);
    logHistory(`broker · rejected (${m.message || 'BAD_CHANNEL'})`, 'replica'); } else { setStatus('Server error: ' + (m.message || m.code), 3000);
  }
}
function connect() {
  if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
  if (ws) { ws.onclose = null; ws.onmessage = null; ws.onopen = null; try { ws.close(); } catch { /* ignore */ } ws = null; }
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  ws = new WebSocket(`${proto}//${location.host}/ws`);
  ws.onopen = () => { setStatus('');
    reconnectDelay = 1000;
    if (!pendingAuthRequest && me && sessionToken) {
      pendingAuthRequest = { id: crypto.randomUUID(), mode: 'resume', token: sessionToken };
    }
    if (pendingAuthRequest) {
      const request = pendingAuthRequest, frame = { type: 'auth', id: request.id, mode: request.mode };
      if (request.mode === 'resume') frame.token = request.token || sessionToken;
      else { frame.name = request.name;
        frame.password = request.password;
      }
      ws.send(JSON.stringify(frame));
      updateAuthUi();
    }
    updateChannelUI();
    syncDmComposer(); };
  ws.onmessage = e => { let m;
    try { m = JSON.parse(e.data); } catch { return; }
    if (!m || typeof m !== 'object') return;
    const handler = FRAME_HANDLERS.get(m.type);
    if (handler) handler(m); };
  ws.onclose = () => { ws = null;
    updateChannelUI();
    syncDmComposer();
    if (!me) {
      if (pendingAuthRequest) {
        pendingAuthRequest = null; authBusy = false;
        setAuthError('Could not connect — try again in a moment.');
        updateAuthUi();
      }
      return;
    }
    pendingAuthRequest = null;
    setStatus('Disconnected — reconnecting…');
    logHistory('gateway · websocket closed → client reconnect with exponential backoff + jitter', 'gateway');
    scheduleReconnect(); };
}
function scheduleReconnect() {
  if (reconnectTimer) return;
  reconnectTimer = setTimeout(() => { reconnectTimer = null;
    connect(); }, reconnectDelay + Math.random() * 500);
  reconnectDelay = Math.min(reconnectDelay * 2, MAX_RECONNECT_DELAY);
}
function normalizeDisplayName(value) { return String(value || '').replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 20); }
function resetClientState() {
  known = null; threadRootId = null;
  replyTarget = null; editingId = null;
  editDraft = ''; editFocusPending = false;
  pickerFor = null; pendingCreate = null;
  pendingEnter = null; pendingLeave = null;
  pendingAccountDelete = null;
  if ($('accountDeletePop')) $('accountDeletePop').hidden = true;
  selectedChannel = null; currentUsers = [];
  userStatuses = {}; channelUsers = {};
  channelPopOpen = false; lastReadSeq = 0;
  unreadAnchor = null; unreadCount = 0;
  typers.clear();
  inFlightEdit.clear();
  pending.clear();
  pendingDm.clear();
  dmHistoryRequestId = null; dmHistoryLoading = false;
  dmShareOpen = false; dmNotice = '';
  friendsList = []; incomingRequests = [];
  outgoingRequests = []; memberships = [];
  adminGroups = []; joinRequests = [];
  joinActionId = null;
  joinDecisionIds.clear();
  pendingJoinDecisions.clear();
  pendingFriend.clear();
  vectorClock = {}; clientSessionId = null;
  resetGroupState();
  leaveCurrentDm();
  dmInbox.clear();
  currentDm = null; currentDmWith = null;
  dmMessages = [];
  dmById.clear();
  loadHistory([]);
  updateNewJump();
  updateReplyBar();
  renderBars();
  if ($('log')) $('log').replaceChildren();
  if ($('typing')) $('typing').textContent = '';
  if ($('newChannel')) $('newChannel').value = '';
  if ($('joinPasskey')) $('joinPasskey').value = '';
  if ($('addFriendName')) $('addFriendName').value = '';
  if ($('text')) $('text').value = '';
  setStatus('');
  setFriendsNotice('');
  setJoinError('');
  setDmNotice('');
}
function updateAccountDeleteUi(busy) {
  const pending = typeof busy === 'boolean' ? busy : Boolean(pendingAccountDelete), password = $('accountDeletePassword');
  if (password) password.disabled = pending;
  const cancel = $('accountDeleteCancel');
  if (cancel) cancel.disabled = pending;
  const confirmBtn = $('accountDeleteConfirm');
  if (confirmBtn) {
    confirmBtn.disabled = pending; confirmBtn.textContent = pending ? 'Deleting…' : 'Delete account permanently';
  }
}
function openAccountDeletePop() {
  if (!me) return;
  closeProfile();
  closeClockPop();
  closeChannelPop();
  closeDmShare();
  closePickerDom();
  pendingAccountDelete = null;
  const pop = $('accountDeletePop');
  if (!pop) return;
  if ($('accountDeleteName')) $('accountDeleteName').textContent = me;
  if ($('accountDeletePassword')) $('accountDeletePassword').value = '';
  if ($('accountDeleteError')) $('accountDeleteError').textContent = '';
  updateAccountDeleteUi(false);
  pop.hidden = false;
  $('accountDeletePassword')?.focus();
  logHistory(`account · delete account requested by ${me} → broker will verify the current password and remove the account`, 'session');
}
function closeAccountDeletePop({ force = false } = {}) {
  if (pendingAccountDelete && !force) return;
  pendingAccountDelete = null;
  const pop = $('accountDeletePop');
  if (pop) pop.hidden = true;
  if ($('accountDeletePassword')) $('accountDeletePassword').value = '';
  if ($('accountDeleteError')) $('accountDeleteError').textContent = '';
  updateAccountDeleteUi(false);
}
function signOut() {
  closeAccountDeletePop({ force: true });
  const token = sessionToken;
  if (ws?.readyState === WebSocket.OPEN && token) {
    try { ws.send(JSON.stringify({ type: 'logout', token })); } catch { /* best effort */ }
    logHistory('session · signing out · broker forgets this session token', 'session');
  }
  endSession({ expired: false });
}
$('welcomeForm').onsubmit = e => { e.preventDefault();
  if (authBusy) return;
  const name = normalizeDisplayName($('name').value), password = $('password').value;
  if (!name) {
    setAuthError('Enter a username.');
    $('name').focus();
    return;
  }
  if (!password) {
    setAuthError('Enter a password.');
    $('password').focus();
    return;
  }
  if (authMode === 'register' && password.length < 8) {
    setAuthError('Password must be at least 8 characters.');
    $('password').focus();
    return;
  }
  if (authMode === 'register' && password.length > 128) {
    setAuthError('Password must be 128 characters or fewer.');
    $('password').focus();
    return;
  }
  $('name').value = name;
  startAuth({ mode: authMode, name, password }); };
$('loginTab').onclick = () => setAuthMode('login');
$('registerTab').onclick = () => setAuthMode('register');
$('signOutBtn').onclick = () => signOut();
$('deleteAccountBtn').onclick = () => openAccountDeletePop();
$('accountDeleteCancel').onclick = () => closeAccountDeletePop();
$('accountDeleteForm').onsubmit = e => { e.preventDefault();
  if (pendingAccountDelete) return;
  const password = $('accountDeletePassword').value, errorNode = $('accountDeleteError');
  if (!password) {
    if (errorNode) errorNode.textContent = 'Enter your current password.';
    $('accountDeletePassword')?.focus();
    return;
  }
  if (ws?.readyState !== WebSocket.OPEN) {
    if (errorNode) errorNode.textContent = 'Not connected — try again in a moment.';
    return;
  }
  const id = crypto.randomUUID();
  pendingAccountDelete = { id };
  if (errorNode) errorNode.textContent = '';
  updateAccountDeleteUi(true);
  ws.send(JSON.stringify({ type: 'account-delete', id, password }));
  logHistory('account · deleting account → broker checks the password, revokes sessions and propagates removals to groups, friends and DMs', 'session'); };
$('friendsRow').onclick = () => { if (!me) {
    $('name')?.focus();
    return;
  }
  openFriends(); };
$('dmBackBtn').onclick = () => openFriends();
$('addFriendForm').onsubmit = e => { e.preventDefault();
  if (!me) return;
  const raw = normalizeDisplayName($('addFriendName').value);
  if (!raw) {
    $('addFriendName').focus();
    return;
  }
  if (userKey(raw) === userKey(me)) {
    setFriendsNotice('That is your own name — add someone else.');
    return;
  }
  if (isFriendByName(raw)) {
    setFriendsNotice(`You and ${raw} are already friends.`);
    $('addFriendName').value = '';
    return;
  }
  if (outgoingRequests.some(request => userKey(request.to) === userKey(raw))) {
    setFriendsNotice(`You already sent ${raw} a request.`);
    $('addFriendName').value = '';
    return;
  }
  const incoming = incomingRequests.find(request => userKey(request.from) === userKey(raw));
  if (incoming) {
    $('addFriendName').value = '';
    sendFriend('accept', incoming.from, incoming.id);
    return;
  }
  $('addFriendName').value = '';
  sendFriend('request', raw); };
$('join').onsubmit = e => { e.preventDefault();
  if (pendingEnter || joinActionId || !selectedChannel) return;
  const passkey = $('joinPasskey').value.trim();
  if (!isMemberChannel(selectedChannel) && !passkey) {
    setJoinError('Enter the passkey from the admin, or choose Request to join.');
    $('joinPasskey').focus();
    return;
  }
  requestEnter(selectedChannel, passkey, 'browse'); };
$('requestJoinBtn').onclick = () => requestJoin(selectedChannel);
$('cancelJoinBtn').onclick = () => cancelJoinRequest(selectedChannel);
$('createChannel').onsubmit = e => { e.preventDefault();
  const raw = $('newChannel').value.trim();
  if (!raw) {
    $('newChannel').focus();
    return;
  }
  if (!me) return;
  createGroup(raw); };
$('leaveBtn').onclick = () => requestLeaveCurrentGroup();
$('channelsBtn').onclick = e => { e.stopPropagation();
  if (channelPopOpen) closeChannelPop();
  else openChannelPop(); };
$('chat').onsubmit = e => { e.preventDefault();
  const text = $('text').value.trim();
  if (!text || $('btn').disabled || ws?.readyState !== WebSocket.OPEN) return;
  const id = crypto.randomUUID(), frame = { type: 'chat', id, text, vc: tickClientVector() };
  if (replyTarget && messagesById.has(replyTarget)) frame.replyTo = replyTarget;
  ws.send(JSON.stringify(frame));
  pulseSend(myServer);
  noteActivity();
  logHistory(`client · optimistic echo (pending)${frame.replyTo ? ' as reply to seq #' + messagesById.get(replyTarget).seq : ''} → ${myServer || 'server'} · message id kept for idempotent retry / broker dedupe`, 'client');
  $('text').value = '';
  replyTarget = null;
  updateReplyBar(); };
$('dmForm').onsubmit = e => { e.preventDefault();
  const text = $('dmInput').value.trim();
  if (!text || $('dmInput').disabled || ws?.readyState !== WebSocket.OPEN) return;
  if (sendDmText(text)) noteActivity(); };
$('dmInput').oninput = () => noteActivity();
$('dmShareBtn').onclick = e => { e.stopPropagation();
  toggleDmSharePop(); };
$('chatsToggle').onclick = e => { e.stopPropagation();
  toggleDrawer(); };
$('chatsClose').onclick = () => closeDrawer();
$('chatsScrim').onclick = () => closeDrawer();
$('text').oninput = () => { noteActivity();
  if (!$('text').value.trim() || ws?.readyState !== WebSocket.OPEN) return;
  if (Date.now() - lastTypingSent < 2000) return;
  lastTypingSent = Date.now();
  ws.send(JSON.stringify({ type: 'typing' })); };
$('newJump').onclick = () => { sortMode = 'new';
  threadRootId = null;
  markRead();
  renderBars();
  renderLog({ bottom: true });
  logHistory(`cursor · jumped to newest messages and advanced last read seq to #${lastReadSeq}`, 'cursor'); };
for (const btn of document.querySelectorAll('.sort-btn')) btn.onclick = () => setSortMode(btn.dataset.sort);
$('log').addEventListener('scroll', () => { if (!me || $('chatView').hidden) return;
  if (unreadAnchor != null && isNearBottom()) {
    markRead();
    logHistory(`cursor · reached the newest message → last read seq advanced to #${lastReadSeq}`, 'cursor');
  } }, { passive: true });
document.addEventListener('click', e => { if (!$('accountDeletePop').hidden && !$('accountDeletePop').contains(e.target) && !e.target.closest('#deleteAccountBtn')) closeAccountDeletePop();
  if (!$('profilePop').hidden && !$('profilePop').contains(e.target)) closeProfile();
  if (!$('clockPop').hidden && !$('clockPop').contains(e.target) && !e.target.closest('.clock-tag') && !e.target.closest('.concurrent')) closeClockPop();
  if (channelPopOpen && !$('channelPop').contains(e.target) && !e.target.closest('#channelsBtn')) closeChannelPop();
  if (dmShareOpen && !$('dmSharePop').contains(e.target) && !e.target.closest('#dmShareBtn')) closeDmShare();
  if (pickerFor && !e.target.closest('.react-picker') && !e.target.closest('.react-add') && !e.target.closest('.msg-actions')) closePickerDom();
  if (chatsOpen && !$('chatsPanel').contains(e.target) && !e.target.closest('#chatsToggle')) closeDrawer(); });
document.addEventListener('keydown', e => { if (e.key === 'Escape') {
    if (!$('accountDeletePop').hidden) closeAccountDeletePop();
    else if (!$('clockPop').hidden) closeClockPop();
    else if (!$('profilePop').hidden) closeProfile();
    else if (channelPopOpen) closeChannelPop();
    else if (dmShareOpen) closeDmShare();
    else if (chatsOpen) closeDrawer();
    else if (pickerFor) closePickerDom();
  } });
window.addEventListener('pointerdown', noteActivity, { passive: true });
window.addEventListener('keydown', noteActivity);
window.addEventListener('mousemove', noteActivity, { passive: true });
setInterval(() => { if (!me || ws?.readyState !== WebSocket.OPEN) return;
  if (myState === 'online' && Date.now() - lastActivity >= IDLE_AFTER_MS) setMyState('idle'); }, 5000);
const MOON_ICON = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/></svg>';
const SUN_ICON = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>';
function setTheme(dark) {
  document.documentElement.classList.toggle('dark', dark);
  $('themeBtn').innerHTML = dark ? SUN_ICON : MOON_ICON;
  $('themeBtn').setAttribute('aria-label', dark ? 'Switch to light theme' : 'Switch to dark theme');
}
setTheme(localStorage.getItem('distchat-theme') === 'dark');
$('themeBtn').onclick = () => { const dark = !document.documentElement.classList.contains('dark');
  localStorage.setItem('distchat-theme', dark ? 'dark' : 'light');
  setTheme(dark); };
let statsTimer = null, statsBusy = false, statsFailed = false, statsSeeded = false, lastHealthy = null, lastEpoch = '', lastStatsBroker = false;
const serverWasUp = new Map();
function renderMapStats(data) {
  const nodes = Array.isArray(data && data.nodes) ? data.nodes : [], gateway = data && data.gateway, broker = data && data.broker;
  latestNodes = nodes;
  if (broker && Array.isArray(broker.channels)) {
    statsChannels = broker.channels.map(entry => ({ name: entry.name, createdBy: entry.createdBy || 'DistChat', createdAt: Number(entry.createdAt) || 0, seq: Number(entry.seq) || 0,
      online: Number(entry.online) || 0, }));
    renderJoinChannels();
  }
  const healthy = nodes.filter(node => node.reachable && node.healthy).length, gatewayUp = Boolean(gateway && gateway.nodes.some(node => node.healthy));
  $('nodeLb').classList.toggle('down', !gatewayUp);
  $('lbSub').textContent = gateway ? `round-robin · ${healthy}/${nodes.length} up` : 'unavailable';
  for (let i = 1; i <= 3; i++) {
    const node = $('nodeS' + i), info = nodes[i - 1], up = Boolean(info && info.reachable && info.healthy);
    node.classList.toggle('down', !up);
    if (up) {
      const people = Array.isArray(info.users) ? info.users.length : info.clients;
      $('s' + i + 'Sub').textContent = people > 0 ? people + ' online' : 'idle'; } else { $('s' + i + 'Sub').textContent = info ? 'offline' : '—';
    }
    if (up && serverWasUp.get(i) === false) pulse('p-lb-' + i, { dur: 420, color: 'var(--ok)' });
    if (info) serverWasUp.set(i, up);
  }
  if (broker) {
    $('nodeBroker').classList.remove('off');
    $('brokerSub').textContent = 'seq #' + broker.seq + ' · Lamport ' + broker.lamport;
    const idle = Number(broker.idle) || 0;
    $('onlineSub').textContent = broker.online + ' online' + (idle ? ' · ' + idle + ' idle' : '');
    $('savedSub').textContent = broker.historySize + '/' + broker.historyLimit + ' saved' + (broker.eventsSize ? ' · ' + broker.eventsSize + ' events' : '');
    $('nodeSaved').classList.remove('off');
    $('nodeOnline').classList.remove('off'); } else { $('nodeBroker').classList.add('off');
    $('brokerSub').textContent = 'unavailable';
    $('onlineSub').textContent = '—';
    $('savedSub').textContent = '—';
  }
  if (statsSeeded) {
    if (lastHealthy !== null && healthy !== lastHealthy) {
      if (healthy < lastHealthy) {
        logHistory(`health probe · replica unhealthy → gateway failover to next healthy replica (${healthy}/${nodes.length} up)`, 'health'); } else {
        logHistory(`health probe · replica recovered → healthy again (${healthy}/${nodes.length} up)`, 'health');
      }
    }
    if (broker && lastEpoch && broker.epoch !== lastEpoch) {
      logHistory(`crash recovery · broker epoch ${shortEpoch(lastEpoch)} → ${shortEpoch(broker.epoch)} · state restored from disk (seq #${broker.seq}, history window ${broker.historySize}/${broker.historyLimit}, ${broker.eventsSize || 0} events)`, 'recovery');
    }
    if (broker && !lastStatsBroker) {
      logHistory(`broker · central sequencer reconnected · epoch ${shortEpoch(broker.epoch)} · connected servers ${broker.connectedServers}/3`, 'broker');
    }
    if (!broker && lastStatsBroker) {
      logHistory('broker · central sequencer unreachable → replicas reconnect with exponential backoff', 'broker');
    } } else if (nodes.length) {
    statsSeeded = true;
    logHistory(`gateway · round-robin load balancing · ${healthy}/${nodes.length} replicas healthy via health probes (/health every 1s) → failover ready`, 'round-robin');
    if (gateway) {
      logHistory(`gateway · rotation counter ${gateway.roundRobin} · next client gets the next healthy replica · HTTP + WebSocket proxy`, 'gateway');
    }
    if (broker) {
      logHistory(`broker · central sequencer · epoch ${shortEpoch(broker.epoch)} · seq #${broker.seq} · Lamport logical clock ${broker.lamport} · history window ${broker.historySize}/${broker.historyLimit} · ${broker.eventsSize || 0} mutation events`, 'broker');
      logHistory(`presence · ${broker.online} online across ${broker.connectedServers}/3 replicas · idle lease 60s · heartbeat 30s · observability /stats polled by gateway`, 'presence'); } else {
      logHistory('broker · central sequencer unreachable — waiting for connection', 'broker');
    }
    logHistory('persistence · broker state (history, events, seq, Lamport clock) saved atomically via temp + rename, 100ms debounce → crash recovery', 'persistence');
  }
  lastHealthy = healthy;
  if (broker) lastEpoch = broker.epoch;
  lastStatsBroker = Boolean(broker);
  if (!$('welcomeView').hidden && broker) {
    const idle = Number(broker.idle) || 0;
    $('joinOnline').textContent = broker.online + ' online' + (idle ? ' · ' + idle + ' idle' : '');
    $('onlineSub').textContent = broker.online + ' online' + (idle ? ' · ' + idle + ' idle' : '');
  }
}
async function pollStats() {
  if (statsBusy) return;
  statsBusy = true;
  try { const res = await fetch('/stats', { cache: 'no-store' });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    statsFailed = false;
    renderMapStats(await res.json()); } catch { if (!statsFailed) {
      statsFailed = true;
      logHistory('observability · /stats poll failed → gateway temporarily unreachable (retrying)', 'gateway');
    }
    $('nodeBroker').classList.add('off');
    $('brokerSub').textContent = 'unavailable';
    $('nodeLb').classList.add('down');
    $('lbSub').textContent = 'unavailable'; } finally { statsBusy = false;
  }
}
function startStats() {
  if (statsTimer) return;
  pollStats();
  statsTimer = setInterval(pollStats, 2500);
}
renderChatsSidebar();
renderFriendsView();
renderJoinChannels();
renderBars();
updateNewJump();
updateChannelUI();
syncDmComposer();
updateAuthUi();
showView('welcome');
startStats();
updateYouNode();
const savedToken = readStoredToken();
if (savedToken) {
  sessionToken = savedToken; pendingAuthRequest = { id: crypto.randomUUID(), mode: 'resume', token: savedToken };
  authBusy = true;
  updateAuthUi();
  logHistory('session · resuming saved session → gateway', 'session');
  connect();
}
if (!window.crypto?.randomUUID) {
  window.crypto = window.crypto || {};
  window.crypto.randomUUID = () => 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => { const r = Math.random() * 16 | 0;
    const v = c === 'x' ? r : (r & 0x3 | 0x8);
    return v.toString(16); });
}