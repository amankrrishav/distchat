'use strict';
// Launch the whole distributed chat stack locally as child processes.
// Gateway (public port) -> 3 chat servers -> 1 broker (all on loopback).
// Restarts any child that exits unexpectedly.
const { spawn } = require('child_process');
const INTERNAL_HOST = '127.0.0.1';
const GATEWAY_PORT = Number(process.env.GATEWAY_PORT || 8080);
const BROKER_PORT = Number(process.env.BROKER_PORT || 4100);
const CHAT_PORTS = [3101, 3102, 3103];
const RESTART_DELAY_MS = 2000;
const MAX_RESTARTS_PER_MINUTE = 10;
const children = new Map(); // file -> { child, restarts: [{time, count}] }
let shuttingDown = false;
function run(file, env = {}) {
  const child = spawn('node', [file], {
    stdio: 'inherit',
    cwd: __dirname,
    env: {
      ...process.env,
      INTERNAL_HOST,
      GATEWAY_PORT: String(GATEWAY_PORT),
      BROKER_PORT: String(BROKER_PORT),
      ...env,
    },
  });
  const state = { child, restarts: [] };
  children.set(file, state);
  child.on('exit', (code, signal) => {
    if (shuttingDown) return;
    if (code === 0) return; // clean exit
    const now = Date.now();
    // Count recent restarts
    const recent = state.restarts.filter(r => now - r.time < 60000);
    recent.push({ time: now });
    state.restarts = recent;
    if (recent.length >= MAX_RESTARTS_PER_MINUTE) {
      console.error(`[start] ${file} restarted too often (${recent.length}/min), giving up`);
      shutdown('SIGTERM');
      return;
    }
    console.error(`[start] ${file} exited with code ${code} (signal: ${signal}), restarting in ${RESTART_DELAY_MS}ms…`);
    setTimeout(() => {
      if (!shuttingDown) {
        run(file, env);
      }
    }, RESTART_DELAY_MS);
  });
  return child;
}
function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[start] Received ${signal}, shutting down…`);
  const isRunning = child => child.exitCode === null && child.signalCode === null;
  for (const [, state] of children) {
    if (isRunning(state.child)) state.child.kill(signal);
  }
  // Force-kill after a grace period
  setTimeout(() => {
    for (const [, state] of children) {
      if (isRunning(state.child)) state.child.kill('SIGKILL');
    }
    process.exit(0);
  }, 5000).unref();
}
process.once('SIGTERM', () => shutdown('SIGTERM'));
process.once('SIGINT', () => shutdown('SIGINT'));
// 1. Broker (sequencer + history)
run('broker.js', { BROKER_HOST: INTERNAL_HOST, BROKER_PORT: String(BROKER_PORT) });
// 2. Chat servers (each registers with broker)
for (const [i, port] of CHAT_PORTS.entries()) {
  run('server.js', {
    CHAT_PORT: String(port),
    BROKER_HOST: INTERNAL_HOST,
    BROKER_PORT: String(BROKER_PORT),
    SERVER_ID: `chat-${port}`,
  });
}
// 3. Gateway (public HTTP + WS proxy)
run('gateway.js', {
  GATEWAY_PORT: String(GATEWAY_PORT),
  BACKENDS: JSON.stringify(CHAT_PORTS.map(p => ({ id: `chat-${p}`, host: INTERNAL_HOST, port: p }))),
  PUBLIC_ORIGIN: '', // empty = allow any origin in dev
});
console.log(`[start] DistChat stack starting…`);
console.log(`  Broker:     ws://${INTERNAL_HOST}:${BROKER_PORT}`);
console.log(`  Chat:       ${CHAT_PORTS.map(p => `http://${INTERNAL_HOST}:${p}`).join(', ')}`);
console.log(`  Gateway:    http://${INTERNAL_HOST}:${GATEWAY_PORT}`);
