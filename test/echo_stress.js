#!/usr/bin/env node

/**
 * Echo stress test: Client A echoes inline (no HTTP server / pipe),
 * Client B connects every 5s. Tests raw WG throughput under load.
 */

const fs = require("fs");
const path = require("path");

const SERVER_CONF = path.join(__dirname, "test1.conf");
const CLIENT_CONF = path.join(__dirname, "test2.conf");
const VPN_PORT = 3000;
const SERVER_VPN_IP = "172.30.0.2";
const INTERVAL_MS = 5000;
const TIMEOUT_MS = 10000;
const MAX_ATTEMPTS = 10;
const POST_BODY_SIZE = 200;

function preflight() {
  const distDir = path.join(__dirname, "..", "dist");
  const binaryTarget = path.join(distDir, "wireshade.node");
  if (!fs.existsSync(binaryTarget)) {
    const rootDir = path.join(__dirname, "..");
    const files = fs.readdirSync(rootDir);
    const nativeBin = files.find(f => f.startsWith("wireshade.") && f.endsWith(".node"));
    if (nativeBin) fs.symlinkSync(path.join(rootDir, nativeBin), binaryTarget);
  }
}
preflight();
const { WireShadeClient } = require("../dist/index.js");

async function main() {
  console.log("=== Echo Stress Test (" + MAX_ATTEMPTS + " attempts, " + INTERVAL_MS + "ms interval) ===\n");

  // Client A: inline echo
  const clientA = new WireShadeClient(SERVER_CONF, { logging: false });
  let echoCount = 0;
  clientA.on("connect", async () => {
    console.log("[A] Connected as 172.30.0.2");
    await clientA.listen(VPN_PORT, (socket) => {
      echoCount++;
      const id = echoCount;
      console.log(`[A] #${id} Accepted`);

      let received = "";
      socket.on("data", (chunk) => {
        received += chunk.toString();
        // Echo back immediately (unified, after receiving all data)
        if (received.length >= 200) {
          console.log(`[A] #${id} Received ${received.length}B, echoing back`);
          socket.write("ECHO:" + received);
          socket.end();
        }
      });
      socket.on("close", () => console.log(`[A] #${id} Closed`));
      socket.on("error", (e) => console.log(`[A] #${id} Error: ${e.message}`));
    });
    console.log("[A] listen() registered on VPN:3000");
  });
  await clientA.start();
  await new Promise(r => setTimeout(r, 2000));

  // Client B: connect loop
  const clientB = new WireShadeClient(CLIENT_CONF, { logging: false });
  clientB.on("connect", () => console.log("[B] Connected as 172.30.0.3"));
  await clientB.start();
  await new Promise(r => setTimeout(r, 2000));

  let success = 0, fail = 0;
  let firstFailure = null;

  for (let i = 0; i < MAX_ATTEMPTS; i++) {
    await new Promise(r => setTimeout(r, INTERVAL_MS));
    const n = i + 1;
    const start = Date.now();

    try {
      await new Promise((resolve, reject) => {
        const socket = clientB.connect({ host: SERVER_VPN_IP, port: VPN_PORT });
        let response = "";
        let timer = setTimeout(() => reject(new Error("timeout")), TIMEOUT_MS);

        socket.on("data", (chunk) => {
          response += chunk.toString();
          clearTimeout(timer);
          const latency = Date.now() - start;
          console.log(`[${n}] ✓ ${latency}ms  response=${response.length}B`);
          success++;
          resolve(null);
        });
        socket.on("error", (err) => {
          clearTimeout(timer);
          if (!firstFailure) firstFailure = n;
          console.log(`[${n}] ✗ ${Date.now() - start}ms  ${err.message}`);
          fail++;
          reject(err);
        });
        socket.on("close", () => {
          if (timer) {
            // Connection closed before receiving data
          }
        });

        const body = "x".repeat(POST_BODY_SIZE);
        socket.write([
          `POST / HTTP/1.1`,
          `Host: ${SERVER_VPN_IP}:${VPN_PORT}`,
          `Content-Type: text/plain`,
          `Content-Length: ${POST_BODY_SIZE}`,
          `Connection: close`,
          ``,
          body,
        ].join("\r\n"));
      });
    } catch (err) {
      // Already handled in reject
    }
  }

  console.log(`\n=== Results: ${success}/${MAX_ATTEMPTS} success, ${fail} fail, first failure=${firstFailure || "none"} ===`);

  clientA.close();
  clientB.close();
  process.exit(fail > 0 ? 1 : 0);
}

main().catch(err => { console.error("FATAL:", err); process.exit(1); });