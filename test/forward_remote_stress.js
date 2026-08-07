#!/usr/bin/env node

/**
 * WireShade competing sessions stress test
 *
 * Architecture:
 *   Client A (172.30.0.2) — listen(3000) with inline echo handler
 *   Client B (172.30.0.3) — caller: connects to 172.30.0.2:3000 every 5s, sends POST, reads echo
 *
 * Competing sessions test:
 *   Every 60s, Client A calls reconnect(), which (before the fix) creates a new
 *   NativeWireShade without stopping the old one. Two WG sessions compete.
 *   After the fix, old sessions are properly closed — no competition.
 *
 * Usage:
 *   npm run test:stress
 *   OR: node test/forward_remote_stress.js
 */

const fs = require("fs");
const path = require("path");

// ── Configuration ──────────────────────────────────────────────────

const SERVER_CONF = path.join(__dirname, "test1.conf");
const CLIENT_CONF = path.join(__dirname, "test2.conf");
const VPN_PORT = 3000;
const SERVER_VPN_IP = "172.30.0.2";
const CONNECTION_INTERVAL_MS = 5000;
const REQUEST_TIMEOUT_MS = 10000;
const MAX_DURATION_MINUTES = 20;
const MAX_CONSECUTIVE_FAILURES = 5;
const RECONNECT_ENABLED = true;
const RECONNECT_INTERVAL_MS = 60000;
const POST_BODY_SIZE = 200;

// ── Global state ───────────────────────────────────────────────────

const stats = {
  total: 0,
  success: 0,
  fail: 0,
  firstFailureTs: null,
  firstFailureAttempt: null,
  consecutiveFailures: 0,
  nativeErrors: [],
  nativeSessions: [],
  startTime: null,
};

let clientA = null;
let clientB = null;
let reconnectTimer = null;
let stressInterval = null;
let shutdown = false;

// ── Stderr capture for native errors ───────────────────────────────

const originalStderrWrite = process.stderr.write.bind(process.stderr);
const NATIVE_ERROR_PATTERNS = [
  /Failed to create replacement listener socket/,
  /panic/,
  /thread.*panicked/,
  /SIGSEGV/,
  /Handshake may not be complete/,
  /Decap error.*NoCurrentSession/,
  /Decap error.*InvalidAeadTag/,
];

process.stderr.write = function (chunk, encoding, cb) {
  const str = typeof chunk === "string" ? chunk : chunk.toString();
  for (const pattern of NATIVE_ERROR_PATTERNS) {
    if (pattern.test(str)) {
      stats.nativeErrors.push({ ts: elapsed(), msg: str.trim().substring(0, 120) });
    }
  }
  if (/\[WG\] \*\*\* HANDSHAKE COMPLETE!/.test(str)) {
    stats.nativeSessions.push({ ts: elapsed(), msg: "session established" });
  }
  if (/\[WG\] close\(\) called/.test(str)) {
    stats.nativeSessions.push({ ts: elapsed(), msg: "session closed" });
  }
  return originalStderrWrite(chunk, encoding, cb);
};

// ── Pre-flight ─────────────────────────────────────────────────────

function preflight() {
  const rootDir = path.join(__dirname, "..");
  const distDir = path.join(rootDir, "dist");
  const binaryTarget = path.join(distDir, "wireshade.node");

  if (!fs.existsSync(binaryTarget)) {
    const files = fs.existsSync(rootDir) ? fs.readdirSync(rootDir) : [];
    const nativeBin = files.find(
      (f) => f.startsWith("wireshade.") && f.endsWith(".node"),
    );
    if (nativeBin) {
      fs.symlinkSync(path.join(rootDir, nativeBin), binaryTarget);
      log(`[PREFLIGHT] Created symlink: dist/wireshade.node -> ${nativeBin}`);
    } else {
      console.error("[PREFLIGHT] No native binary found. Run: npm run build:rs");
      process.exit(1);
    }
  }
  if (!fs.existsSync(path.join(distDir, "index.js"))) {
    console.error("[PREFLIGHT] dist/index.js not found. Run: npm run build:ts");
    process.exit(1);
  }
  if (!fs.existsSync(SERVER_CONF) || !fs.existsSync(CLIENT_CONF)) {
    console.error("[PREFLIGHT] Missing test config files");
    process.exit(1);
  }
  log("[PREFLIGHT] All checks passed");
}

// ── Helpers ────────────────────────────────────────────────────────

function elapsed() {
  if (!stats.startTime) return "0s";
  const ms = Date.now() - stats.startTime;
  return `${Math.floor(ms / 1000)}s`;
}

function log(msg) {
  const ts = new Date().toISOString().replace("T", " ").substring(0, 19);
  console.log(`[${ts}] ${msg}`);
}

function formatDuration(ms) {
  const s = Math.floor(ms / 1000);
  const m = Math.floor(s / 60);
  const sec = s % 60;
  return m > 0 ? `${m}m${sec}s` : `${sec}s`;
}

// ── Client A (server peer) — inline echo ───────────────────────────

async function setupClientA() {
  const { WireShadeClient } = require("../dist/index.js");

  const client = new WireShadeClient(SERVER_CONF, { logging: false });
  let reconnectCount = 0;
  let echoCount = 0;

  client.on("stateChange", (state) => {
    log(`[ClientA] State: ${state}`);
  });

  client.on("error", (err) => {
    log(`[ClientA] Error: ${err.message}`);
  });

  client.on("disconnect", (err) => {
    log(`[ClientA] Disconnected${err ? ": " + err.message : ""}`);
  });

  async function registerListener() {
    try {
      await client.listen(VPN_PORT, (socket) => {
        echoCount++;
        const id = echoCount;
        log(`[ClientA] conn #${id} accepted`);

        let received = "";
        let echoed = false;

        socket.on("data", (chunk) => {
          received += chunk.toString();
          if (!echoed && received.length >= POST_BODY_SIZE) {
            echoed = true;
            const echoResponse = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\nContent-Length: 5\r\n\r\nECHO:";
            socket.write(echoResponse);
            socket.end();
          }
        });
      });
      log(`[ClientA] listen() registered on VPN:${VPN_PORT}`);
    } catch (err) {
      log(`[ClientA] listen() failed: ${err.message}`);
    }
  }

  client.on("connect", async () => {
    log(`[ClientA] Connected as 172.30.0.2`);
    await registerListener();
  });

  client.on("reconnect", async () => {
    reconnectCount++;
    log(`[ClientA] Reconnected (cycle #${reconnectCount}), servers: ${client.servers ? client.servers.length : "?"}`);
    await registerListener();
  });

  return client;
}

// ── Client B (caller peer) ─────────────────────────────────────────

async function setupClientB() {
  const { WireShadeClient } = require("../dist/index.js");

  const client = new WireShadeClient(CLIENT_CONF, { logging: false });

  client.on("stateChange", (state) => {
    log(`[ClientB] State: ${state}`);
  });

  client.on("error", (err) => {
    log(`[ClientB] Error: ${err.message}`);
  });

  return client;
}

// ── Connection attempt ─────────────────────────────────────────────

function makeRequest(callback) {
  const attemptNum = stats.total + 1;

  try {
    const socket = clientB.connect({
      host: SERVER_VPN_IP,
      port: VPN_PORT,
    });

    const timer = setTimeout(() => {
      socket.destroy(new Error("timeout"));
    }, REQUEST_TIMEOUT_MS);

    let responseData = "";
    let resolved = false;
    const startTime = Date.now();

    function resolve(err, statusCode) {
      if (resolved) return;
      resolved = true;
      clearTimeout(timer);

      const latency = Date.now() - startTime;
      stats.total++;

      if (err) {
        stats.fail++;
        stats.consecutiveFailures++;
        if (!stats.firstFailureTs) {
          stats.firstFailureTs = elapsed();
          stats.firstFailureAttempt = attemptNum;
        }
        log(`[${elapsed()}] #${attemptNum} ✗ ${latency}ms  ${err.message || err.code || err}`);
      } else {
        stats.success++;
        stats.consecutiveFailures = 0;
        log(`[${elapsed()}] #${attemptNum} ✓ ${latency}ms  ${statusCode} (${responseData.length}B)`);
      }

      if (callback) callback(err);
    }

    socket.on("error", (err) => resolve(err));
    socket.on("timeout", () => resolve(new Error("timeout")));

    socket.on("data", (chunk) => {
      responseData += chunk.toString();
      if (responseData.length > 0) {
        socket.destroy();
        resolve(null, 200);
      }
    });

    socket.on("end", () => {
      if (!resolved) resolve(null, 200);
    });

    socket.on("close", () => {
      if (!resolved) resolve(new Error("connection closed"));
    });

    const postBody = "x".repeat(POST_BODY_SIZE);
    const request = [
      `POST / HTTP/1.1`,
      `Host: ${SERVER_VPN_IP}:${VPN_PORT}`,
      `Content-Type: text/plain`,
      `Content-Length: ${POST_BODY_SIZE}`,
      `Connection: close`,
      ``,
      `${postBody}`,
    ].join("\r\n");

    socket.write(request);
  } catch (err) {
    stats.total++;
    stats.fail++;
    stats.consecutiveFailures++;
    log(`[${elapsed()}] #${attemptNum} ✗ exception  ${err.message}`);
    if (callback) callback(err);
  }
}

// ── Stress loop ────────────────────────────────────────────────────

function startStressLoop() {
  log(`[STRESS] Starting loop: ${CONNECTION_INTERVAL_MS}ms interval`);

  const maxDurationMs = MAX_DURATION_MINUTES * 60 * 1000;

  function tick() {
    if (shutdown) return;

    if (Date.now() - stats.startTime >= maxDurationMs) {
      log(`[STRESS] Max duration reached (${MAX_DURATION_MINUTES}min)`);
      shutdown = true;
      cleanup();
      return;
    }

    if (stats.consecutiveFailures >= MAX_CONSECUTIVE_FAILURES) {
      log(`[STRESS] ${MAX_CONSECUTIVE_FAILURES} consecutive failures — bailing out`);
      shutdown = true;
      cleanup();
      return;
    }

    makeRequest((err) => {
      if (!shutdown) {
        stressInterval = setTimeout(tick, CONNECTION_INTERVAL_MS);
      }
    });
  }

  tick();
}

// ── Reconnect triggers ─────────────────────────────────────────────

function startReconnectLoop() {
  if (!RECONNECT_ENABLED) return;

  log(`[RECONNECT] Triggering reconnect every ${RECONNECT_INTERVAL_MS / 1000}s`);

  function triggerReconnect() {
    if (shutdown) return;
    log(`[RECONNECT] Calling clientA.reconnect()...`);
    try {
      clientA.reconnect();
    } catch (err) {
      log(`[RECONNECT] Error: ${err.message}`);
    }
    reconnectTimer = setTimeout(triggerReconnect, RECONNECT_INTERVAL_MS);
  }

  reconnectTimer = setTimeout(triggerReconnect, RECONNECT_INTERVAL_MS);
}

// ── Cleanup ────────────────────────────────────────────────────────

function cleanup() {
  log("[CLEANUP] Shutting down...");

  if (stressInterval) clearTimeout(stressInterval);
  if (reconnectTimer) clearTimeout(reconnectTimer);
  stressInterval = null;
  reconnectTimer = null;

  try { if (clientB) clientB.close(); } catch (_) {}
  try { if (clientA) clientA.close(); } catch (_) {}

  printSummary();
  process.stderr.write = originalStderrWrite;
  process.exit(stats.fail > 0 ? 1 : 0);
}

// ── Summary ────────────────────────────────────────────────────────

function printSummary() {
  const duration = Date.now() - stats.startTime;
  const pct = stats.total > 0
    ? ((stats.success / stats.total) * 100).toFixed(1)
    : "0.0";

  console.log("\n" + "=".repeat(60));
  console.log("  STRESS TEST SUMMARY");
  console.log("=".repeat(60));
  console.log(`  Duration:             ${formatDuration(duration)}`);
  console.log(`  Attempts:             ${stats.total}`);
  console.log(`  Success:              ${stats.success} (${pct}%)`);
  console.log(`  Failures:             ${stats.fail}`);
  console.log(`  First failure:        ${stats.firstFailureTs ? `${stats.firstFailureTs} (attempt #${stats.firstFailureAttempt})` : "NONE"}`);
  console.log(`  WG sessions:          ${stats.nativeSessions.length}`);
  for (const s of stats.nativeSessions) {
    console.log(`    [${s.ts}] ${s.msg}`);
  }
  console.log(`  WG errors:            ${stats.nativeErrors.length > 0 ? stats.nativeErrors.length : "NONE"}`);
  for (const e of stats.nativeErrors) {
    console.log(`    [${e.ts}] ${e.msg}`);
  }
  console.log("=".repeat(60));

  if (stats.fail > 0) {
    console.log("\n  RESULT: FAIL — Connections dropped during test");
  } else {
    console.log("\n  RESULT: PASS — No connection failures detected");
  }
  console.log();
}

// ── Signal handlers ────────────────────────────────────────────────

process.on("SIGINT", () => {
  shutdown = true;
  cleanup();
});

process.on("SIGTERM", () => {
  shutdown = true;
  cleanup();
});

// ── Main ───────────────────────────────────────────────────────────

async function main() {
  console.log("╔══════════════════════════════════════════════════════════╗");
  console.log("║  WireShade Competing Sessions Stress Test                ║");
  console.log("║  Inline echo + reconnect triggers                        ║");
  console.log("╚══════════════════════════════════════════════════════════╝\n");

  preflight();

  clientA = await setupClientA();
  clientB = await setupClientB();

  log("Starting Client A...");
  await clientA.start();

  log("Starting Client B...");
  await clientB.start();
  await new Promise((r) => setTimeout(r, 2000));

  log("Beginning stress test...\n");
  stats.startTime = Date.now();
  startStressLoop();
  startReconnectLoop();
}

main().catch((err) => {
  console.error("[FATAL]", err);
  cleanup();
});