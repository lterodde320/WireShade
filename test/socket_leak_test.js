#!/usr/bin/env node

/**
 * Socket leak test: verifies that smoltcp SocketSet slots are freed after
 * TCP connections close, preventing the "adding a socket to a full SocketSet"
 * panic that occurred after ~30 sequential connections.
 *
 * Architecture:
 *   Client A (172.30.0.2) — listen(3000) with inline echo handler
 *   Client B (172.30.0.3) — caller: opens many connections sequentially,
 *     each with Connection: close to exercise the full TCP FIN handshake.
 *
 * Before the fix, this test would panic after ~30 connections because
 * smoltcp sockets stuck in FinWait1/FinWait2/LastAck never freed their
 * SocketSet slots. After the fix, a 30-second timeout forces stale
 * terminal-state sockets to be removed.
 */

const fs = require("fs");
const path = require("path");

// ── Configuration ──────────────────────────────────────────────────

const SERVER_CONF = path.join(__dirname, "test1.conf");
const CLIENT_CONF = path.join(__dirname, "test2.conf");
const VPN_PORT = 3000;
const SERVER_VPN_IP = "172.30.0.2";
const BURST_COUNT = 5;
const CONNS_PER_BURST = 50;
const CONN_TIMEOUT_MS = 8000;
const BURST_PAUSE_MS = 3000;

// ── Pre-flight ─────────────────────────────────────────────────────

function preflight() {
  const distDir = path.join(__dirname, "..", "dist");
  const binaryTarget = path.join(distDir, "wireshade.node");
  if (!fs.existsSync(binaryTarget)) {
    const rootDir = path.join(__dirname, "..");
    const files = fs.readdirSync(rootDir);
    const nativeBin = files.find(
      (f) => f.startsWith("wireshade.") && f.endsWith(".node"),
    );
    if (nativeBin)
      fs.symlinkSync(path.join(rootDir, nativeBin), binaryTarget);
  }
}

preflight();
const { WireShadeClient } = require("../dist/index.js");

// ── Stats ──────────────────────────────────────────────────────────

const stats = {
  total: 0,
  success: 0,
  fail: 0,
  firstFailure: null,
  startTime: null,
};

function elapsed() {
  if (!stats.startTime) return "0s";
  return `${Math.floor((Date.now() - stats.startTime) / 1000)}s`;
}

// ── Make a single connection ───────────────────────────────────────

function makeRequest(clientB) {
  return new Promise((resolve) => {
    const attemptNum = stats.total + 1;
    const start = Date.now();

    const socket = clientB.connect({ host: SERVER_VPN_IP, port: VPN_PORT });
    let response = "";
    let resolved = false;

    const timer = setTimeout(() => {
      if (!resolved) {
        resolved = true;
        stats.total++;
        stats.fail++;
        if (!stats.firstFailure) stats.firstFailure = attemptNum;
        console.log(
          `  [${elapsed()}] #${attemptNum} ✗ TIMEOUT (${Date.now() - start}ms)`,
        );
        resolve({ ok: false });
      }
    }, CONN_TIMEOUT_MS);

    socket.on("data", (chunk) => {
      response += chunk.toString();
      clearTimeout(timer);
      if (!resolved) {
        resolved = true;
        stats.total++;
        stats.success++;
        console.log(
          `  [${elapsed()}] #${attemptNum} ✓ ${Date.now() - start}ms  (${response.length}B)`,
        );
        socket.destroy();
        resolve({ ok: true });
      }
    });

    socket.on("error", (err) => {
      if (!resolved) {
        clearTimeout(timer);
        resolved = true;
        stats.total++;
        stats.fail++;
        if (!stats.firstFailure) stats.firstFailure = attemptNum;
        console.log(
          `  [${elapsed()}] #${attemptNum} ✗ ${err.message}`,
        );
        resolve({ ok: false });
      }
    });

    socket.on("close", () => {
      if (!resolved) {
        clearTimeout(timer);
        resolved = true;
        stats.total++;
        stats.fail++;
        if (!stats.firstFailure) stats.firstFailure = attemptNum;
        console.log(
          `  [${elapsed()}] #${attemptNum} ✗ closed without data`,
        );
        resolve({ ok: false });
      }
    });

    const body = "x".repeat(200);
    const request = [
      `POST / HTTP/1.1`,
      `Host: ${SERVER_VPN_IP}:${VPN_PORT}`,
      `Content-Type: text/plain`,
      `Content-Length: 200`,
      `Connection: close`,
      ``,
      body,
    ].join("\r\n");
    socket.write(request);
  });
}

// ── Run a burst ────────────────────────────────────────────────────

async function runBurst(clientB, burstNum) {
  console.log(`\n[Burst ${burstNum}/${BURST_COUNT}] Sending ${CONNS_PER_BURST} connections...`);
  const startOk = stats.success;

  // Run connections sequentially to avoid overwhelming the SocketSet
  for (let i = 0; i < CONNS_PER_BURST; i++) {
    await makeRequest(clientB);
    // Tiny pause between connections to let TCP cleanup run
    await new Promise((r) => setTimeout(r, 20));
  }

  const burstOk = stats.success - startOk;
  console.log(
    `[Burst ${burstNum}/${BURST_COUNT}] ${burstOk}/${CONNS_PER_BURST} success (total: ${stats.success}/${stats.total})`,
  );
}

// ── Main ───────────────────────────────────────────────────────────

async function main() {
  const totalConnections = BURST_COUNT * CONNS_PER_BURST;
  console.log(
    `=== Socket Leak Stress Test (${BURST_COUNT} bursts x ${CONNS_PER_BURST} = ${totalConnections} connections) ===\n`,
  );
  console.log(
    "Verifies that smoltcp SocketSet slots are freed after TCP close.\n",
  );

  // ── Client A: listen and echo ──
  console.log("[Setup] Starting Client A (172.30.0.2)...");
  const clientA = new WireShadeClient(SERVER_CONF, { logging: false });

  let echoCount = 0;
  clientA.on("connect", async () => {
    console.log("[Setup] Client A connected");
    await clientA.listen(VPN_PORT, (socket) => {
      echoCount++;
      const id = echoCount;

      let received = "";
      let echoed = false;

      socket.on("data", (chunk) => {
        received += chunk.toString();
        if (!echoed && received.length >= 200) {
          echoed = true;
          socket.write("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\nContent-Length: 5\r\n\r\nECHO:");
          socket.end();
        }
      });

      socket.on("close", () => {
        // Connection cleaned up
      });
    });
    console.log("[Setup] Client A listening on VPN:3000");
  });

  await clientA.start();
  await new Promise((r) => setTimeout(r, 2000));

  // ── Client B: connection bursts ──
  console.log("[Setup] Starting Client B (172.30.0.3)...");
  const clientB = new WireShadeClient(CLIENT_CONF, { logging: false });
  clientB.on("connect", () => console.log("[Setup] Client B connected"));
  await clientB.start();
  await new Promise((r) => setTimeout(r, 2000));

  stats.startTime = Date.now();

  // Run bursts
  for (let burst = 1; burst <= BURST_COUNT; burst++) {
    await runBurst(clientB, burst);
    if (burst < BURST_COUNT) {
      console.log(`  Pausing ${BURST_PAUSE_MS / 1000}s for TCP cleanup...`);
      await new Promise((r) => setTimeout(r, BURST_PAUSE_MS));
    }
  }

  // ── Cleanup ──
  console.log("\n[Cleanup] Shutting down...");
  clientA.close();
  clientB.close();

  // ── Summary ──
  const duration = Date.now() - stats.startTime;
  const durationSec = Math.floor(duration / 1000);
  const pct =
    stats.total > 0 ? ((stats.success / stats.total) * 100).toFixed(1) : "0.0";

  console.log("\n" + "=".repeat(60));
  console.log("  SOCKET LEAK TEST SUMMARY");
  console.log("=".repeat(60));
  console.log(`  Duration:             ${durationSec}s`);
  console.log(`  Total connections:    ${stats.total}`);
  console.log(`  Success:              ${stats.success} (${pct}%)`);
  console.log(`  Failures:             ${stats.fail}`);
  console.log(
    `  First failure:        ${
      stats.firstFailure ? `attempt #${stats.firstFailure}` : "NONE"
    }`,
  );
  console.log(
    `  No panic:             ${stats.total >= totalConnections ? "YES" : "NO (process crashed before completion)"}`,
  );
  console.log("=".repeat(60));

  if (stats.total < totalConnections) {
    console.log(
      "\n  RESULT: FAIL — Process crashed before completing all connections.",
    );
    console.log(
      `  Only ${stats.total}/${totalConnections} completed before panic.`,
    );
  } else if (stats.fail > 0) {
    console.log(`\n  RESULT: PARTIAL — ${stats.fail} connections failed but no panic.`);
    console.log("  This may indicate network/WireGuard issues unrelated to the fix.");
  } else {
    console.log("\n  RESULT: PASS — No panic, all connections succeeded.");
    console.log("  The SocketSet leak has been fixed.");
  }
  console.log();

  process.exit(stats.fail > 0 ? 1 : 0);
}

main().catch((err) => {
  console.error("[FATAL]", err);
  process.exit(1);
});