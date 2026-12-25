'use strict';
const MESSAGE_ID_PATTERN = /^[A-Za-z0-9_-]{8,64}$/;
const MAX_NAME_LENGTH = 20;
const MAX_TEXT_LENGTH = 500;
const MAX_CHANNEL_LENGTH = 24;
const RESERVED_CHANNELS = new Set(['general']);
const REACTION_EMOJIS = ['👍', '❤️', '😂', '🎉', '👀', '🔥'];
const EVENT_TYPES = ['edit', 'delete', 'reaction', 'pin'];
const MAX_VECTOR_ENTRIES = 64;
const PROCESS_ID_PATTERN = /^[A-Za-z0-9_-]{1,48}$/;
function isReservedChannel(name) {
  return RESERVED_CHANNELS.has(String(name || '').toLowerCase());
}
// Vector clocks are plain objects mapping a session/process id to a counter.
// They track happened-before (causality), not wall-clock time.
function normalizeVectorClock(value) {
  const out = {};
  if (!value || typeof value !== 'object' || Array.isArray(value)) return out;
  const entries = Object.entries(value)
    .filter(([key, count]) =>
      PROCESS_ID_PATTERN.test(key)
      && Number.isFinite(count)
      && count > 0)
    .map(([key, count]) => [key, Math.min(Number.MAX_SAFE_INTEGER, Math.floor(count))])
    .sort(([a], [b]) => a.localeCompare(b));
  for (const [key, count] of entries.slice(0, MAX_VECTOR_ENTRIES)) out[key] = count;
  return out;
}
function mergeVectorClocks(a, b) {
  const left = normalizeVectorClock(a);
  const right = normalizeVectorClock(b);
  const out = {};
  for (const key of new Set([...Object.keys(left), ...Object.keys(right)])) {
    out[key] = Math.max(left[key] || 0, right[key] || 0);
  }
  return normalizeVectorClock(out);
}
function tickVectorClock(vc, processId) {
  if (!PROCESS_ID_PATTERN.test(String(processId || ''))) return normalizeVectorClock(vc);
  const next = normalizeVectorClock(vc);
  next[processId] = Math.min(Number.MAX_SAFE_INTEGER, (next[processId] || 0) + 1);
  return normalizeVectorClock(next);
}
// Compare vector clock a against b:
//   'before'     -> a happened before b (b dominates a)
//   'after'      -> a happened after b (a dominates b)
//   'equal'      -> same causal frontier
//   'concurrent' -> neither had seen the other
function compareVectorClocks(a, b) {
  const left = normalizeVectorClock(a);
  const right = normalizeVectorClock(b);
  let aGreater = false;
  let bGreater = false;
  for (const key of new Set([...Object.keys(left), ...Object.keys(right)])) {
    const lv = left[key] || 0;
    const rv = right[key] || 0;
    if (lv > rv) aGreater = true;
    else if (rv > lv) bGreater = true;
  }
  if (aGreater && bGreater) return 'concurrent';
  if (aGreater) return 'after';
  if (bGreater) return 'before';
  return 'equal';
}
function dominatesVectorClock(a, b) {
  const relation = compareVectorClocks(a, b);
  return relation === 'after' || relation === 'equal';
}
function normalizeName(value) {
  if (typeof value !== 'string') return '';
  return value.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, MAX_NAME_LENGTH);
}
// Identity is still just a display name, but every social record (friends,
// memberships, admin rights, DMs) compares names case-insensitively.
function userKey(value) {
  return normalizeName(value).toLowerCase();
}
function sameUser(a, b) {
  const left = userKey(a);
  return Boolean(left) && left === userKey(b);
}
// One deterministic private conversation per pair of users.
function dmIdFor(a, b) {
  const keys = [userKey(a), userKey(b)].sort();
  return 'dm:' + keys.map(key => encodeURIComponent(key)).join('|');
}
// Passkeys are compared without spaces, dashes or case: "k7m4 p9qx" works.
function normalizePasskey(value) {
  if (typeof value !== 'string') return '';
  return value.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 24);
}
// Channel names are a single canonical slug: lowercase, words joined by dashes,
// letters/numbers only otherwise. "Design Team" -> "design-team".
function normalizeChannel(value) {
  if (typeof value !== 'string') return '';
  let out = value
    .replace(/[\u0000-\u001f\u007f]/g, '')
    .trim()
    .toLowerCase()
    .replace(/[\s_]+/g, '-')
    .replace(/[^\p{L}\p{N}-]/gu, '')
    .replace(/-+/g, '-')
    .replace(/^-+|-+$/g, '');
  if (out.length > MAX_CHANNEL_LENGTH) out = out.slice(0, MAX_CHANNEL_LENGTH).replace(/-+$/g, '');
  return out;
}
// Returns null when the input is unusable rather than silently truncating it.
function normalizeText(value) {
  if (typeof value !== 'string') return null;
  const text = value.trim();
  if (!text || text.length > MAX_TEXT_LENGTH) return null;
  return text;
}
function isValidMessageId(value) {
  return typeof value === 'string' && MESSAGE_ID_PATTERN.test(value);
}
function isValidReaction(value) {
  return typeof value === 'string' && REACTION_EMOJIS.includes(value);
}
// Apply a broker-sequenced mutation event to a materialized history message.
// The history entry is only a view: edits, deletes (tombstones), reaction
// counters and pins are all carried by ordered events, never in-place writes
// from a client. Mutates target and returns true when the event was applied.
function applyEvent(target, event) {
  if (!target || !event) return false;
  if (event.type === 'edit') {
    target.text = event.text;
    target.editedAt = event.time;
    target.editSeq = event.seq;
    target.editLamport = event.lamport;
    target.revision = (target.revision || 0) + 1;
    return true;
  }
  if (event.type === 'delete') {
    target.text = '';
    target.deleted = true;
    target.deletedAt = event.time;
    target.deleteSeq = event.seq;
    target.deleteLamport = event.lamport;
    target.reactions = {};
    target.pinned = false;
    target.pinnedBy = undefined;
    target.pinnedAt = undefined;
    target.pinSeq = undefined;
    target.revision = (target.revision || 0) + 1;
    return true;
  }
  if (event.type === 'reaction') {
    if (!target.reactions || typeof target.reactions !== 'object') target.reactions = {};
    const byName = target.reactions[event.emoji] || {};
    if (event.active) byName[event.name] = true;
    else delete byName[event.name];
    if (Object.keys(byName).length === 0) delete target.reactions[event.emoji];
    else target.reactions[event.emoji] = byName;
    target.revision = (target.revision || 0) + 1;
    return true;
  }
  if (event.type === 'pin') {
    target.pinned = Boolean(event.pinned);
    target.pinnedBy = event.pinned ? event.name : undefined;
    target.pinnedAt = event.pinned ? event.time : undefined;
    target.pinSeq = event.pinned ? event.seq : undefined;
    target.revision = (target.revision || 0) + 1;
    return true;
  }
  return false;
}
module.exports = {
  MAX_NAME_LENGTH,
  MAX_TEXT_LENGTH,
  MAX_CHANNEL_LENGTH,
  RESERVED_CHANNELS,
  REACTION_EMOJIS,
  EVENT_TYPES,
  MAX_VECTOR_ENTRIES,
  isReservedChannel,
  normalizeVectorClock,
  mergeVectorClocks,
  tickVectorClock,
  compareVectorClocks,
  dominatesVectorClock,
  normalizeName,
  userKey,
  sameUser,
  dmIdFor,
  normalizePasskey,
  normalizeChannel,
  normalizeText,
  isValidMessageId,
  isValidReaction,
  applyEvent,
};
