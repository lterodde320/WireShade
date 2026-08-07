#!/usr/bin/env node

/**
 * Minimal echo test: Client A listens, echoes data back immediately.
 * No HTTP server, no forwardRemote — pure listen() with inline handler.
 */

const fs = require("fs");
const path = require("path");

const SERVER_CONF = path.join(__dirname, "test1.conf");
const CLIENT_CONF = path.join(__dirname, "test2.conf");
const VPN_PORT = 3000;
const SERVER_VPN_IP = "172.30.0.2";

// Pre-flight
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
  console.log("=== Minimal Echo Test ===\n");

  // Client A: listen and echo
  const clientA = new WireShadeClient(SERVER_CONF, { logging: false });
  let echoCount = 0;
  
  clientA.on("connect", async () => {
    console.log("ClientA connected as 172.30.0.2");
    await clientA.listen(VPN_PORT, (socket) => {
      echoCount++;
      const id = echoCount;
      console.log(`[A] #${id} Connection from ${socket.remoteAddress}:${socket.remotePort}`);
      
      let received = 0;
      socket.on("data", (chunk) => {
        received += chunk.length;
        console.log(`[A] #${id} Received ${chunk.length}B (total: ${received}B)`);
        // Echo back immediately
        socket.write(chunk);
        console.log(`[A] #${id} Echoed ${chunk.length}B back`);
      });
      
      socket.on("end", () => {
        console.log(`[A] #${id} Connection ended after ${received}B`);
        socket.destroy();
      });
      
      socket.on("close", () => {
        console.log(`[A] #${id} Socket closed`);
      });
      
      socket.on("error", (err) => {
        console.log(`[A] #${id} Error: ${err.message}`);
      });
    });
    console.log("ClientA listening on VPN:3000");
  });
  
  await clientA.start();
  await new Promise(r => setTimeout(r, 2000));

  // Client B: connect and send data
  const clientB = new WireShadeClient(CLIENT_CONF, { logging: false });
  
  clientB.on("connect", () => {
    console.log("ClientB connected as 172.30.0.3");
  });
  
  await clientB.start();
  await new Promise(r => setTimeout(r, 2000));

  // Test 1: Simple connect and send
  console.log("\n--- Test 1: connect → send → expect echo ---");
  await new Promise((resolve, reject) => {
    const socket = clientB.connect({ host: SERVER_VPN_IP, port: VPN_PORT });
    let response = "";
    let sent = false;
    const TEST_MSG = "HELLO_FROM_B";
    
    const timer = setTimeout(() => {
      console.log("✗ TIMEOUT (10s)");
      reject(new Error("timeout"));
    }, 10000);

    socket.on("connect", () => {
      console.log("[B] Connected!");
    });

    socket.on("data", (chunk) => {
      response += chunk.toString();
      console.log(`[B] Received ${chunk.length}B: "${chunk.toString().substring(0, 50)}"`);
      if (response === TEST_MSG) {
        clearTimeout(timer);
        console.log(`✓ Echo verified: "${response}"`);
        resolve(null);
      }
    });

    socket.on("error", (err) => {
      clearTimeout(timer);
      console.log(`[B] Error: ${err.message}`);
      reject(err);
    });

    socket.on("close", () => {
      if (!sent) {
        console.log("[B] Socket closed before sending");
        clearTimeout(timer);
        resolve(null);
      }
    });

    // Send after a small delay
    setTimeout(() => {
      sent = true;
      console.log(`[B] Sending "${TEST_MSG}"`);
      socket.write(TEST_MSG);
    }, 100);
  }).catch(err => {
    console.log(`Test 1 failed: ${err.message}`);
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