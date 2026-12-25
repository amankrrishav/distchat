'use strict';

// Browser smoke tests without a DOM dependency: run public/app.js in a vm with
// just enough of a DOM + WebSocket to drive the real UI event handlers.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const APP_SOURCE = fs.readFileSync(path.join(__dirname, '..', 'public', 'app.js'), 'utf8');
const HTML_SOURCE = fs.readFileSync(path.join(__dirname, '..', 'public', 'index.html'), 'utf8');
function createClassList(element) {
  return {
    add(...names) { for (const name of names) element._classes.add(name); },
    remove(...names) { for (const name of names) element._classes.delete(name); }, toggle(name, force) {
      const next = force === undefined ? !element._classes.has(name) : Boolean(force);
      if (next) element._classes.add(name); else element._classes.delete(name);
      return next;
    }, contains(name) { return element._classes.has(name); }, };
}
class FakeElement {
  constructor(tag = 'div', id = '') {
    Object.assign(this, {
      tagName: String(tag).toUpperCase(), id, parentNode: null, children: [], _text: '',
      _classes: new Set(), hidden: false, disabled: false, value: '', style: {}, dataset: {},
      attributes: {}, listeners: {}, scrollTop: 0, scrollHeight: 0, clientHeight: 0, clientWidth: 0,
      offsetWidth: 0, offsetHeight: 0, focused: false, type: '', title: '', autocomplete: '', });
    this.classList = createClassList(this);
  }
  get className() { return [...this._classes].join(' '); }
  set className(value) { this._classes = new Set(String(value || '').split(/\s+/).filter(Boolean)); }
  get textContent() { return this._text; }
  set textContent(value) { this._text = String(value ?? ''); this.children = []; }
  append(...nodes) {
    for (const node of nodes) {
      if (node === null || node === undefined) continue;
      if (typeof node === 'object') {
        if (node.parentNode && Array.isArray(node.parentNode.children)) {
          node.parentNode.children = node.parentNode.children.filter(child => child !== node);
        }
        node.parentNode = this;
        this.children.push(node);
      } else {
        this.children.push({ nodeType: 3, textContent: String(node), parentNode: this });
      }
    }
  }
  appendChild(node) { this.append(node); return node; }
  prepend(...nodes) {
    for (const node of nodes.reverse()) {
      if (node === null || node === undefined) continue;
      if (typeof node === 'object') { node.parentNode = this; this.children.unshift(node); }
      else this.children.unshift({ nodeType: 3, textContent: String(node), parentNode: this });
    }
  }
  replaceChildren(...nodes) {
    for (const child of this.children) child.parentNode = null;
    this.children = []; this._text = ''; this.append(...nodes);
  }
  remove() {
    if (!this.parentNode) return;
    this.parentNode.children = this.parentNode.children.filter(child => child !== this);
    this.parentNode = null;
  }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  removeEventListener() {}
  contains(node) {
    if (node === this) return true;
    return this.children.some(child => child === node || (typeof child.contains === 'function' && child.contains(node)));
  }
  matches(selector) {
    if (selector.startsWith('.')) return this._classes.has(selector.slice(1));
    if (selector.startsWith('#')) return this.id === selector.slice(1);
    return this.tagName === selector.toUpperCase();
  }
  querySelectorAll(selector) {
    const out = [];
    const walk = node => {
      for (const child of node.children || []) {
        if (typeof child.matches === 'function' && child.matches(selector)) out.push(child);
        if (child.children) walk(child);
      }
    };
    walk(this);
    return out;
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
  closest(selector) {
    let node = this;
    while (node) {
      if (typeof node.matches === 'function' && node.matches(selector)) return node;
      node = node.parentNode;
    }
    return null;
  }
  focus() { this.focused = true; if (this._document) this._document.activeElement = this; }
  blur() {}
  get firstElementChild() { return this.children[0] || null; }
  getBoundingClientRect() { return { left: 0, top: 0, right: 120, bottom: 30, width: 120, height: 30 }; }
  getTotalLength() { return 100; }
  getPointAtLength(at) { return { x: at, y: 0 }; }
  setAttribute(key, value) { this.attributes[key] = String(value); }
  getAttribute(key) { return this.attributes[key] ?? null; }
  removeAttribute(key) { delete this.attributes[key]; }
  reset() {}
}
function loadApp({ storedToken = '' } = {}) {
  const elements = new Map();
  for (const match of HTML_SOURCE.matchAll(/<[^>]*\bid="([^"]+)"[^>]*>/g)) {
    const node = new FakeElement('div', match[1]);
    node.hidden = /\shidden(?:\s|=|>)/.test(match[0]);
    elements.set(match[1], node);
  }
  const document = {
    activeElement: null, getElementById(id) {
      if (!elements.has(id)) {
        const node = new FakeElement('div', id);
        node._document = document;
        elements.set(id, node);
      }
      return elements.get(id);
    }, createElement(tag) {
      const node = new FakeElement(tag);
      node._document = document;
      return node;
    }, createElementNS(_ns, tag) { return document.createElement(tag); },
    createTextNode(text) { return { nodeType: 3, textContent: String(text ?? ''), parentNode: null }; },
    createDocumentFragment() { return new FakeElement('fragment'); }, querySelectorAll() { return []; }, querySelector() { return null; },
    addEventListener() {}, body: new FakeElement('body'), documentElement: new FakeElement('html'), };
  for (const node of elements.values()) node._document = document;
  const storage = new Map();
  if (storedToken) storage.set('distchat-token', storedToken);
  let uuidCounter = 0;
  const crypto = { randomUUID: () => `test-uuid-${++uuidCounter}` };
  const instances = [];
  class FakeWebSocket {
    constructor(url) {
      Object.assign(this, {
        url, readyState: 0, sent: [], onopen: null, onmessage: null, onclose: null, onerror: null, });
      instances.push(this);
    }
    send(data) { this.sent.push(JSON.parse(data)); }
    close() { this.readyState = 3; }
    terminate() { this.readyState = 3; }
  }
  Object.assign(FakeWebSocket, { CONNECTING: 0, OPEN: 1, CLOSING: 2, CLOSED: 3 });
  const noop = () => 0;
  const window = {
    crypto, localStorage: {
      getItem: key => (storage.has(key) ? storage.get(key) : null), setItem: (key, value) => storage.set(key, String(value)),
      removeItem: key => storage.delete(key), }, addEventListener() {}, innerWidth: 1280, innerHeight: 800,
    location: { protocol: 'http:', host: 'localhost' }, confirm: () => true, prompt: () => '', setTimeout: noop, clearTimeout() {}, setInterval: noop,
    clearInterval() {}, requestAnimationFrame: noop, fetch: () => new Promise(() => {}), WebSocket: FakeWebSocket, };
  window.window = window;
  const sandbox = {
    window, document, localStorage: window.localStorage, crypto, WebSocket: FakeWebSocket,
    location: window.location, fetch: window.fetch, setTimeout: window.setTimeout, clearTimeout: window.clearTimeout, setInterval: window.setInterval,
    clearInterval: window.clearInterval, requestAnimationFrame: window.requestAnimationFrame, performance: { now: () => Date.now() }, console, };
  const context = vm.createContext(sandbox);
  vm.runInContext(APP_SOURCE, context, { filename: 'public/app.js' });
  function read(expression) { return vm.runInContext(expression, context); }
  function receive(ws, frame) { ws.onmessage({ data: JSON.stringify(frame) }); }
  function connect(ws) { ws.readyState = 1; ws.onopen(); }
  function latestSocket() { return instances[instances.length - 1]; }
  function signIn(name = 'Asha', password = 'correct-horse-battery') {
    elements.get('name').value = name;
    elements.get('password').value = password;
    elements.get('welcomeForm').onsubmit({ preventDefault() {} });
    const ws = latestSocket();
    connect(ws);
    const auth = ws.sent.find(frame => frame.type === 'auth');
    assert.ok(auth, 'form submit must send an auth frame');
    receive(ws, { type: 'auth-ok', id: auth.id, name, token: 'session-token-1' });
    receive(ws, { type: 'welcome', server: 'chat-1', channels: [], online: [name] });
    return ws;
  }
  return { elements, storage, crypto, instances, read, receive, connect, latestSocket, signIn };
}
const GROUP_SNAPSHOT = {
  friends: [], incoming: [], outgoing: [], memberships: [{
    channel: 'keepers', role: 'admin', createdBy: 'Asha', members: [{ name: 'Asha', role: 'admin', joinedAt: 1 }], }],
  admin: [{ channel: 'keepers', passkey: 'OLD1-PASS', requests: [] }], joinRequests: [], };
const EMPTY_SNAPSHOT = { friends: [], incoming: [], outgoing: [], memberships: [], admin: [], joinRequests: [] };
function signInAndEnterGroup(app) {
  const ws = app.signIn('Asha');
  app.receive(ws, {
    type: 'social', audience: 'asha', snapshot: {
      ...GROUP_SNAPSHOT, memberships: [{
        channel: 'keepers', role: 'admin', createdBy: 'Asha',
        members: [{ name: 'Asha', role: 'admin', joinedAt: 1 }, { name: 'Ben', role: 'member', joinedAt: 2 }], }], }, });
  app.read('renderChatsSidebar()');
  const groupRow = app.elements.get('groupList').children[0];
  assert.ok(groupRow && typeof groupRow.onclick === 'function', 'sidebar must render the joined group');
  groupRow.onclick();
  const enterFrame = ws.sent.filter(frame => frame.type === 'enter').at(-1);
  assert.ok(enterFrame && enterFrame.channel === 'keepers', 'opening a joined group must send enter');
  app.receive(ws, {
    type: 'channel-state', channel: 'keepers', history: [], channels: [{ name: 'keepers', createdBy: 'Asha', memberCount: 2, online: 2 }],
    users: ['Asha', 'Ben'], });
  assert.strictEqual(app.read('activeView'), 'chat');
  assert.strictEqual(app.read('currentChannel'), 'keepers');
  return ws;
}

test('leave flow: last member confirms, channel-leave is sent, and channel-left exits the group', () => {
  const app = loadApp();
  const ws = signInAndEnterGroup(app);
  // Drop the second member so Asha is the last member and needs confirmation.
  app.receive(ws, { type: 'social', audience: 'asha', snapshot: GROUP_SNAPSHOT });
  assert.strictEqual(app.read('activeView'), 'chat');
  let confirmCalls = 0;
  app.elements.get('leaveBtn'); // exists in index.html
  app.read('window.confirm = () => false');
  app.elements.get('leaveBtn').onclick();
  assert.strictEqual(app.read('pendingLeave'), null, 'cancelled confirmation must not send leave');
  assert.ok(!ws.sent.some(frame => frame.type === 'channel-leave'));
  assert.strictEqual(app.read('currentChannel'), 'keepers');
  app.read('window.confirm = () => { window.__confirmCalls = (window.__confirmCalls || 0) + 1; return true; }');
  const sentBefore = ws.sent.length;
  app.elements.get('leaveBtn').onclick();
  confirmCalls = app.read('window.__confirmCalls || 0');
  assert.strictEqual(confirmCalls, 1, 'last member must be asked before leaving');
  const leaveFrames = ws.sent.slice(sentBefore).filter(frame => frame.type === 'channel-leave');
  assert.strictEqual(leaveFrames.length, 1);
  const leave = leaveFrames[0];
  assert.strictEqual(leave.channel, 'keepers');
  assert.ok(leave.id);
  assert.ok(app.read('pendingLeave && pendingLeave.id === ' + JSON.stringify(leave.id)));
  assert.ok(!ws.sent.some(frame => frame.type === 'leave' && frame.channel), 'leave frame is only a view detach');
  assert.strictEqual(app.read('currentChannel'), 'keepers', 'stay in the group until the broker confirms');
  // A second click while pending must not send a duplicate request.
  app.elements.get('leaveBtn').onclick();
  assert.strictEqual(ws.sent.filter(frame => frame.type === 'channel-leave').length, 1);
  app.receive(ws, { type: 'channel-left', channel: 'keepers', deleted: true, successor: null, reason: 'leave' });
  assert.strictEqual(app.read('activeView'), 'friends');
  assert.strictEqual(app.read('currentChannel'), null);
  assert.strictEqual(app.read('pendingLeave'), null);
  assert.match(app.elements.get('friendsNotice').textContent, /left #keepers/i);
  assert.match(app.elements.get('friendsNotice').textContent, /deleted/i);
  app.receive(ws, { type: 'channel-deleted', channel: 'keepers' });
  app.receive(ws, { type: 'social', audience: 'asha', snapshot: EMPTY_SNAPSHOT });
  assert.strictEqual(app.read('mergedChannels().length'), 0);
  assert.ok(!app.read('memberships').some(entry => entry.channel === 'keepers'));
  app.elements.get('leaveBtn').onclick();
  assert.strictEqual(app.read('pendingLeave'), null, 'no leave request outside a group');
});

test('social snapshot without the open group membership closes the group view safely', () => {
  const app = loadApp();
  const ws = signInAndEnterGroup(app);
  app.receive(ws, { type: 'social', audience: 'asha', snapshot: EMPTY_SNAPSHOT });
  assert.strictEqual(app.read('activeView'), 'friends');
  assert.strictEqual(app.read('currentChannel'), null);
  assert.match(app.elements.get('friendsNotice').textContent, /no longer a member of #keepers/i);
});

test('account deletion dialog confirms with the current password, handles nack, and signs out on account-deleted', () => {
  const app = loadApp();
  const ws = app.signIn('Asha');
  assert.strictEqual(app.elements.get('accountDeletePop').hidden, true);
  app.elements.get('deleteAccountBtn').onclick();
  const pop = app.elements.get('accountDeletePop');
  assert.strictEqual(pop.hidden, false);
  assert.strictEqual(app.elements.get('accountDeleteName').textContent, 'Asha');
  assert.strictEqual(app.read('document.activeElement && document.activeElement.id'), 'accountDeletePassword');
  const submit = () => app.elements.get('accountDeleteForm').onsubmit({ preventDefault() {} });
  const deleteFrames = () => ws.sent.filter(frame => frame.type === 'account-delete');
  // Empty password: client-side validation, no frame sent.
  submit();
  assert.strictEqual(deleteFrames().length, 0);
  assert.match(app.elements.get('accountDeleteError').textContent, /Enter your current password/i);
  // Wrong password: frame goes out, dialog is busy, then a nack re-enables it.
  app.elements.get('accountDeletePassword').value = 'wrong-password';
  submit();
  assert.strictEqual(deleteFrames().length, 1);
  const first = deleteFrames()[0];
  assert.strictEqual(first.password, 'wrong-password');
  assert.strictEqual(app.elements.get('accountDeleteConfirm').disabled, true);
  assert.strictEqual(app.elements.get('accountDeletePassword').disabled, true);
  assert.strictEqual(app.elements.get('accountDeleteConfirm').textContent, 'Deleting…');
  app.elements.get('accountDeleteCancel').onclick();
  assert.strictEqual(pop.hidden, false, 'cannot dismiss while the broker is checking the password');
  app.receive(ws, { type: 'nack', id: first.id, code: 'BAD_CREDENTIALS', error: 'Incorrect password' });
  assert.strictEqual(app.elements.get('accountDeleteError').textContent, 'Incorrect password');
  assert.strictEqual(app.elements.get('accountDeleteConfirm').disabled, false);
  assert.strictEqual(app.elements.get('accountDeletePassword').disabled, false);
  assert.strictEqual(app.read('pendingAccountDelete'), null);
  assert.strictEqual(pop.hidden, false);
  assert.strictEqual(app.read('me'), 'Asha');
  assert.strictEqual(app.storage.get('distchat-token'), 'session-token-1');
  // Correct password: the broker answers with account-deleted and closes the session.
  app.elements.get('accountDeletePassword').value = 'correct-horse-battery';
  submit();
  assert.strictEqual(deleteFrames().length, 2);
  const second = deleteFrames()[1];
  assert.notStrictEqual(second.id, first.id);
  assert.strictEqual(second.password, 'correct-horse-battery');
  const listedName = second.name;
  assert.strictEqual(listedName, undefined, 'server stamps identity; client does not send a name');
  app.receive(ws, { type: 'account-deleted', name: 'Asha' });
  assert.strictEqual(app.read('activeView'), 'welcome');
  assert.strictEqual(app.read('me'), '');
  assert.strictEqual(app.read('sessionToken'), '');
  assert.strictEqual(app.read('pendingAccountDelete'), null);
  assert.ok(!app.storage.has('distchat-token'), 'stored session token must be removed');
  assert.strictEqual(pop.hidden, true);
  assert.match(app.elements.get('authError').textContent, /Asha|deleted|retired/i);
  assert.match(app.elements.get('authError').textContent, /retired/i);
  assert.strictEqual(app.elements.get('welcomeView').hidden, false);
  assert.strictEqual(app.elements.get('friendsView').hidden, true);
});

test('account-deleted-contact closes an open DM and the following social snapshot clears the friend', () => {
  const app = loadApp();
  const ws = app.signIn('Asha');
  const dmId = 'dm:asha|ben';
  app.receive(ws, {
    type: 'social', audience: 'asha', snapshot: {
      friends: [{ name: 'Ben', key: 'ben', dm: dmId }], incoming: [], outgoing: [], memberships: [], admin: [], joinRequests: [], }, });
  app.read('renderChatsSidebar()');
  const dmRow = app.elements.get('dmList').children[0];
  assert.ok(dmRow && typeof dmRow.onclick === 'function', 'sidebar must render the friend DM');
  dmRow.onclick();
  assert.strictEqual(app.read('activeView'), 'dm');
  assert.strictEqual(app.read('currentDm'), dmId);
  const openFrame = ws.sent.filter(frame => frame.type === 'dm-open').at(-1);
  assert.ok(openFrame && openFrame.to === 'Ben');
  app.receive(ws, {
    type: 'dm-history', audience: 'asha', id: openFrame.id, dm: dmId, with: 'Ben', history: [{
      type: 'dm', id: 'dm-msg-1', dm: dmId, from: 'Ben', to: 'Asha', name: 'Ben', text: 'hello', seq: 1, time: Date.now(), }], });
  assert.strictEqual(app.read('activeView'), 'dm');
  assert.strictEqual(app.read('dmMessages.length'), 1);
  app.receive(ws, { type: 'account-deleted-contact', name: 'Ben' });
  assert.strictEqual(app.read('activeView'), 'friends');
  assert.strictEqual(app.read('currentDm'), null);
  assert.strictEqual(app.read('currentDmWith'), null);
  assert.match(app.elements.get('friendsNotice').textContent, /Ben deleted their account/i);
  app.receive(ws, { type: 'social', audience: 'asha', snapshot: EMPTY_SNAPSHOT });
  assert.strictEqual(app.read('friendsList').length, 0);
  assert.strictEqual(app.read('dmInbox.size'), 0);
});