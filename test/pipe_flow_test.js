#!/usr/bin/env node

/**
 * Pipe flow test: Does data flow through vpnSocket → localSocket pipe?
 * Client A listens, pipes to HTTP server. Single round-trip, verbose logging.
 */

const fs = require("fs");
const path = require("path");
const http = require("http");
const net = require("net");

const SERVER_CONF = path.join(__dirname, "test1.conf");
const CLIENT_CONF = path.join(__dirname, "test2.conf");
const HTTP_PORT = 9091;
const VPN_PORT = 3000;
const SERVER_VPN_IP = "172.30.0.2";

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
  console.log("=== Pipe Flow Test ===\n");

  // HTTP server
  const httpServer = http.createServer((req, res) => {
    console.log("[HTTP] Request received!");
    let body = "";
    req.on("data", (chunk) => { body += chunk; console.log(`[HTTP] Data: ${chunk.length}B (total ${body.length}B)`); });
    req.on("end", () => {
      console.log(`[HTTP] Complete: ${body.length}B. Responding.`);
      res.writeHead(200, { "Content-Type": "text/plain", "Connection": "close" });
      res.end("RESPONSE_FROM_HTTP:" + body.length);
    });
  });
  await new Promise(r => httpServer.listen(HTTP_PORT, r));
  console.log(`[HTTP] Listening on :${HTTP_PORT}`);

  // Client A
  const clientA = new WireShadeClient(SERVER_CONF, { logging: false });
  clientA.on("connect", async () => {
    console.log("[A] Connected");
    await clientA.listen(VPN_PORT, (vpnSocket) => {
      console.log(`[A] VPN conn from ${vpnSocket.remoteAddress}:${vpnSocket.remotePort}`);
      const connId = Date.now();

      // FIX: Install instrumentation BEFORE pipe
      let vpnToLocalCount = 0, vpnToLocalBytes = 0;
      let localToVpnCount = 0, localToVpnBytes = 0;

      const origVpnWrite = vpnSocket.write.bind(vpnSocket);
      vpnSocket.write = function(chunk, encoding, cb) {
        localToVpnCount++; localToVpnBytes += (chunk ? chunk.length : 0);
        return origVpnWrite(chunk, encoding, cb);
      };

      vpnSocket.on("data", (chunk) => {
        console.log(`[A] vpnSocket 'data': ${chunk.length}B`);
      });

      vpnSocket.on("readable", () => {
        let chunk;
        while ((chunk = vpnSocket.read()) !== null) {
          console.log(`[A] vpnSocket read: ${chunk.length}B`);
        }
      });

      console.log(`[A] Connecting to localhost:${HTTP_PORT}...`);
      const localSocket = net.connect(HTTP_PORT, "127.0.0.1", () => {
        console.log("[A] localSocket connected, setting up pipe...");

        // INSTALL WRITE WRAPPER ON LOCAL BEFORE PIPE FLUSHES
        const origLocalWrite = localSocket.write.bind(localSocket);
        localSocket.write = function(chunk, encoding, cb) {
          vpnToLocalCount++; vpnToLocalBytes += (chunk ? chunk.length : 0);
          return origLocalWrite(chunk, encoding, cb);
        };

        // Also intercept data received from HTTP server
        localSocket.on("data", (chunk) => {
          console.log(`[A] localSocket received from HTTP: ${chunk.length}B`);
        });

        // NOW set up pipes
        vpnSocket.pipe(localSocket);
        localSocket.pipe(vpnSocket);

        console.log("[A] Pipes established");

        // Check if vpnSocket has buffered data not yet piped
        const buffered = vpnSocket.readableLength;
        console.log(`[A] vpnSocket buffered after pipe: ${buffered}B`);
      });

      localSocket.on("connect", () => {
        console.log("[A] localSocket connect event");
      });

      localSocket.on("error", (err) => {
        console.log(`[A] localSocket error: ${err.message}`);
      });

      vpnSocket.on("error", (err) => {
        console.log(`[A] vpnSocket error: ${err.message}`);
      });

      const closeTimer = setTimeout(() => {
        console.log(`[A] *** CLOSE SUMMARY: vpn→local: ${vpnToLocalBytes}B (${vpnToLocalCount} writes), local→vpn: ${localToVpnBytes}B (${localToVpnCount} writes) ***`);
      }, 5000);

      localSocket.on("close", () => {
        clearTimeout(closeTimer);
        console.log(`[A] *** CLOSE SUMMARY: vpn→local: ${vpnToLocalBytes}B (${vpnToLocalCount} writes), local→vpn: ${localToVpnBytes}B (${localToVpnCount} writes) ***`);
        console.log("[A] localSocket closed");
      });

      vpnSocket.on("close", () => {
        console.log("[A] vpnSocket closed");
      });
    });
    console.log("[A] Listening on VPN:3000");
  });
  await clientA.start();
  await new Promise(r => setTimeout(r, 2000));

  // Client B
  const clientB = new WireShadeClient(CLIENT_CONF, { logging: false });
  clientB.on("connect", () => console.log("[B] Connected"));
  await clientB.start();
  await new Promise(r => setTimeout(r, 2000));

  // Single request
  console.log("\n--- Test: Single POST request ---");
  const result = await new Promise((resolve) => {
    const socket = clientB.connect({ host: SERVER_VPN_IP, port: VPN_PORT });
    let response = "";
    const timer = setTimeout(() => {
      console.log("[B] TIMEOUT");
      resolve({ ok: false, error: "timeout" });
    }, 10000);

    socket.on("data", (chunk) => {
      response += chunk.toString();
      console.log(`[B] Received: ${chunk.length}B`);
      clearTimeout(timer);
      console.log(`[B] Full response (${response.length}B): ${response.substring(0, 100)}`);
      resolve({ ok: true, response });
    });

    socket.on("error", (err) => {
      clearTimeout(timer);
      console.log(`[B] Error: ${err.message}`);
      resolve({ ok: false, error: err.message });
    });

    const body = "x".repeat(200);
    const req = [
      `POST / HTTP/1.1`,
      `Host: ${SERVER_VPN_IP}:${VPN_PORT}`,
      `Content-Type: text/plain`,
      `Content-Length: 200`,
      `Connection: close`,
      ``,
      body,
    ].join("\r\n");
    socket.write(req);
    console.log(`[B] Sent POST (${req.length}B)`);
  });

  console.log(`\nResult: ${result.ok ? "SUCCESS" : "FAIL"} ${result.error || result.response?.substring(0, 50)}`);

  // Cleanup
  httpServer.close();
  clientA.close();
  clientB.close();
  process.exit(result.ok ? 0 : 1);
}

main().catch(err => { console.error("FATAL:", err); process.exit(1); });