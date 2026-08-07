/**
 * Test: Does Node.js Duplex.pipe() flush pre-buffered data when _read() is empty?
 * This reproduces the exact scenario in server.ts's WireShadeServerStream.
 */

const { Duplex } = require("stream");
const net = require("net");
const http = require("http");

async function test() {
  const HTTP_PORT = 9092;

  // Start HTTP server
  const httpServer = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      console.log(`[HTTP] Received ${body.length}B, responding`);
      res.end("GOT:" + body.length);
    });
  });
  await new Promise((r) => httpServer.listen(HTTP_PORT, r));
  console.log(`[HTTP] Listening on :${HTTP_PORT}`);

  // Simulate vpnSocket (WireShadeServerStream)
  const vpnSocket = new Duplex({
    allowHalfOpen: true,
    read(_size) {},  // EXACTLY like server.ts!
    write(chunk, _encoding, callback) {
      console.log(`[VPN_WRITE] ${chunk.length}B: ${chunk.toString()}`);
      callback();
    },
  });

  // Push data BEFORE pipe (simulating data arriving before net.connect completes)
  console.log("[TEST] Pushing data before pipe...");
  vpnSocket.push(Buffer.from("HELLO_FROM_VPN_1"));
  vpnSocket.push(Buffer.from("HELLO_FROM_VPN_2"));
  console.log(`[TEST] vpnSocket buffered: ${vpnSocket.readableLength}B`);

  // Now simulate net.connect callback
  console.log("[TEST] Simulating net.connect callback...");
  const localSocket = net.connect(HTTP_PORT, "127.0.0.1", () => {
    console.log("[TEST] localSocket connected!");

    // Track writes to localSocket
    let written = 0;
    const origWrite = localSocket.write.bind(localSocket);
    localSocket.write = function (chunk, encoding, cb) {
      written += chunk ? chunk.length : 0;
      return origWrite(chunk, encoding, cb);
    };

    // Set up pipe
    vpnSocket.pipe(localSocket);
    localSocket.pipe(vpnSocket);

    console.log(`[TEST] Pipe established. vpnSocket buffered: ${vpnSocket.readableLength}B`);

    // Check if data flowed after a tick
    setImmediate(() => {
      console.log(`[TEST] After setImmediate — written to local: ${written}B`);
    });

    setTimeout(() => {
      console.log(`[TEST] After 100ms — written to local: ${written}B`);

      // Push more data after pipe to verify ongoing flow
      console.log("[TEST] Pushing more data after pipe...");
      vpnSocket.push(Buffer.from("AFTER_PIPE_DATA"));
      setTimeout(() => {
        console.log(`[TEST] After push — written to local: ${written}B`);
        httpServer.close();
        process.exit(0);
      }, 200);
    }, 100);
  });

  localSocket.on("data", (chunk) => {
    console.log(`[LOCAL_RX] ${chunk.length}B from HTTP`);
  });

  localSocket.on("error", (err) => {
    console.log(`[LOCAL_ERR] ${err.message}`);
  });

  // Leave some time
  await new Promise((r) => setTimeout(r, 2000));
  httpServer.close();
  process.exit(1);
}

test().catch((err) => {
  console.error("FATAL:", err);
  process.exit(1);
});