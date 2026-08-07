#!/usr/bin/env node

/**
 * Ping-pong test: Client B sends "ping N", Client A replies "pong N".
 * Sequential 2-way communication over a single persistent connection.
 */

const fs = require("fs");
const path = require("path");

const SERVER_CONF = path.join(__dirname, "test1.conf");
const CLIENT_CONF = path.join(__dirname, "test2.conf");
const VPN_PORT = 3000;
const SERVER_VPN_IP = "172.30.0.2";
const ROUNDS = 20;
const PER_ROUND_TIMEOUT = 5000;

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
  console.log(`=== Ping-Pong Test (${ROUNDS} rounds) ===\n`);

  // --- Client A: listen and respond to pings ---
  const clientA = new WireShadeClient(SERVER_CONF, { logging: false });
  let aConnCount = 0;

  clientA.on("connect", async () => {
    console.log("ClientA connected as 172.30.0.2");
    await clientA.listen(VPN_PORT, (socket) => {
      aConnCount++;
      const id = aConnCount;
      console.log(`[A] Connection ${id} from ${socket.remoteAddress}:${socket.remotePort}`);

      let buffer = "";
      socket.on("data", (chunk) => {
        buffer += chunk.toString();
        const match = buffer.match(/ping (\d+)/);
        if (match) {
          const num = match[1];
          buffer = buffer.slice(match.index + match[0].length);
          const reply = `pong ${num}`;
          socket.write(reply);
        }
      });

      socket.on("end", () => {
        console.log(`[A] Connection ${id} ended`);
        socket.destroy();
      });

      socket.on("error", (err) => {
        console.log(`[A] Connection ${id} error: ${err.message}`);
      });
    });
    console.log("ClientA listening on VPN:3000");
  });

  await clientA.start();
  await new Promise(r => setTimeout(r, 2000));

  // --- Client B: connect and run ping-pong rounds ---
  const clientB = new WireShadeClient(CLIENT_CONF, { logging: false });

  clientB.on("connect", () => {
    console.log("ClientB connected as 172.30.0.3");
  });

  await clientB.start();
  await new Promise(r => setTimeout(r, 2000));

  console.log("\n--- Ping-Pong Rounds ---\n");

  const socket = clientB.connect({ host: SERVER_VPN_IP, port: VPN_PORT });

  let responseBuffer = "";
  let pendingResolve = null;
  let failed = false;

  socket.on("data", (chunk) => {
    responseBuffer += chunk.toString();
    if (pendingResolve && responseBuffer.includes(pendingResolve.expected)) {
      const { expected, resolve } = pendingResolve;
      pendingResolve = null;
      const idx = responseBuffer.indexOf(expected);
      responseBuffer = responseBuffer.slice(idx + expected.length);
      resolve(expected);
    }
  });

  socket.on("error", (err) => {
    console.log(`[B] Socket error: ${err.message}`);
    failed = true;
    if (pendingResolve) {
      const { reject } = pendingResolve;
      pendingResolve = null;
      reject(err);
    }
  });

  await new Promise((resolve) => {
    socket.on("connect", async () => {
      for (let round = 1; round <= ROUNDS; round++) {
        if (failed) break;
        const expected = `pong ${round}`;
        try {
          socket.write(`ping ${round}`);
          const received = await new Promise((r, reject) => {
            const timer = setTimeout(() => {
              pendingResolve = null;
              reject(new Error(`Timeout waiting for "${expected}"`));
            }, PER_ROUND_TIMEOUT);
            const resolve = (val) => {
              clearTimeout(timer);
              r(val);
            };
            pendingResolve = { expected, resolve };
            if (responseBuffer.includes(expected)) {
              pendingResolve = null;
              const idx = responseBuffer.indexOf(expected);
              responseBuffer = responseBuffer.slice(idx + expected.length);
              resolve(expected);
            }
          });
          console.log(`  Round ${round}: ping "ping ${round}" → received "${received}"`);
        } catch (err) {
          console.log(`  Round ${round}: FAILED — ${err.message}`);
          failed = true;
        }
      }
      if (!failed) {
        console.log(`\n✓ All ${ROUNDS} rounds passed`);
      } else {
        console.log(`\n✗ Test failed`);
      }
      resolve(null);
    });
  });

  console.log("\n--- Cleanup ---");
  clientA.close();
  clientB.close();
  process.exit(0);
}

main().catch(err => {
  console.error("FATAL:", err);
  process.exit(1);
});