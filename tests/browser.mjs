import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {createServer} from 'node:http';
import {readFile} from 'node:fs/promises';
import {resolve, extname, basename} from 'node:path';
import {pathToFileURL} from 'node:url';

const {chromium, firefox, webkit} = await import(process.env.QUACK_PLAYWRIGHT_MODULE
  ? pathToFileURL(process.env.QUACK_PLAYWRIGHT_MODULE) : '@playwright/test');
const media = {'.js': 'text/javascript', '.css': 'text/css', '.wasm': 'application/wasm',
  '.html': 'text/html', '.json': 'application/json'};
const http = createServer(async (req, res) => {
  const path = new URL(req.url, 'http://localhost').pathname;
  const name = path === '/' ? 'index.html' : basename(path);
  try {
    const bytes = await readFile(resolve('dist', name));
    res.writeHead(200, {'Content-Type': media[extname(name)] ?? 'application/octet-stream'});
    res.end(bytes);
  } catch {
    res.writeHead(404).end();
  }
});
await new Promise(resolve => http.listen(0, '127.0.0.1', resolve));
const url = `http://127.0.0.1:${http.address().port}`;
const engines = {chromium, firefox, webkit};
const engine = process.env.QUACK_BROWSER ?? 'chromium';
let browser;
async function sql(page, text) {
  await page.locator('#sql').fill(text);
  const previous = await page.locator('#messages li').count();
  await page.locator('#run').click();
  await page.waitForFunction(n => document.querySelectorAll('#messages li').length > n, previous);
  await page.locator('#run').waitFor({state: 'visible'});
  await page.waitForFunction(() => !document.querySelector('#run').disabled);
  assert.equal(await page.locator('#error').isVisible(), false, await page.locator('#error').textContent());
}

function encodeWsServerFrame(opcode, payload) {
  const len = payload.length;
  let header;
  if (len <= 125) {
    header = Buffer.from([0x80 | opcode, len]);
  } else if (len <= 65535) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

function tryDecodeWsClientFrame(buf) {
  if (buf.length < 2) return null;
  const opcode = buf[0] & 0x0f;
  const masked = (buf[1] & 0x80) !== 0;
  let len = buf[1] & 0x7f;
  let pos = 2;
  if (len === 126) {
    if (buf.length < pos + 2) return null;
    len = buf.readUInt16BE(pos);
    pos += 2;
  } else if (len === 127) {
    if (buf.length < pos + 8) return null;
    len = Number(buf.readBigUInt64BE(pos));
    pos += 8;
  }
  let mask = null;
  if (masked) {
    if (buf.length < pos + 4) return null;
    mask = buf.subarray(pos, pos + 4);
    pos += 4;
  }
  if (buf.length < pos + len) return null;
  const payload = Buffer.from(buf.subarray(pos, pos + len));
  if (mask) {
    for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
  }
  return {opcode, payload: new Uint8Array(payload.buffer, payload.byteOffset, payload.byteLength), consumed: pos + len};
}

async function startLoopbackWsServer() {
  const core = await import(pathToFileURL(resolve('dist', 'quack-core.js')));
  const {encodeQMuxFrame, decodeQMuxFrame} = await import(pathToFileURL(resolve('dist', 'transports.js')));
  const runCore = (op, input = new Uint8Array()) => {
    const bytes = typeof input === 'string' ? new TextEncoder().encode(input) : input;
    core.input_size(bytes.length);
    for (let i = 0; i < bytes.length; i++) core.input_byte(i, bytes[i]);
    const err = core.operation(op, performance.now());
    const out = new Uint8Array(core.output_size());
    for (let i = 0; i < out.length; i++) out[i] = core.output_byte(i);
    if (err) throw new Error(new TextDecoder().decode(out));
    return out;
  };
  runCore(5, 'ws-e2e');
  const wsMetrics = {wsRequests: 0, qmuxFrames: 0, qmuxWindowUpdates: 0};
  const wsServer = createServer((_req, res) => res.writeHead(426).end());
  wsServer.on('upgrade', (req, socket) => {
    const key = req.headers['sec-websocket-key'];
    const accept = createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
      'Upgrade: websocket\r\n' +
      'Connection: Upgrade\r\n' +
      `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
    );
    const isQMux = req.url?.startsWith('/quack/qmux');
    const qmuxWindow = 4096;
    const qmuxMaxFrame = 2048;
    const streams = new Map();
    const sendQMux = (frame) => {
      socket.write(encodeWsServerFrame(2, Buffer.from(encodeQMuxFrame(frame))));
    };
    const flushStream = (stream) => {
      while (stream.sendQueue.length > 0) {
        const head = stream.sendQueue[0];
        const rem = head.bytes.length - head.offset;
        if (rem === 0) {
          stream.sendQueue.shift();
          sendQMux({kind: 2, endMsg: true, streamId: stream.id, payload: new Uint8Array(0)});
          continue;
        }
        if (stream.sendWindow <= 0) break;
        const n = Math.min(rem, qmuxMaxFrame, stream.sendWindow);
        const slice = head.bytes.subarray(head.offset, head.offset + n);
        head.offset += n;
        stream.sendWindow -= n;
        const endMsg = head.offset >= head.bytes.length;
        if (endMsg) stream.sendQueue.shift();
        sendQMux({kind: 2, endMsg, streamId: stream.id, payload: slice});
      }
    };
    let rxBuf = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      rxBuf = Buffer.concat([rxBuf, chunk]);
      while (true) {
        const frame = tryDecodeWsClientFrame(rxBuf);
        if (!frame) break;
        rxBuf = rxBuf.subarray(frame.consumed);
        if (frame.opcode === 8) {
          socket.end(encodeWsServerFrame(8, Buffer.alloc(0)));
          return;
        }
        if (frame.opcode === 9) {
          socket.write(encodeWsServerFrame(10, Buffer.from(frame.payload)));
          continue;
        }
        if (frame.opcode !== 2) continue;
        if (!isQMux) {
          wsMetrics.wsRequests += 1;
          const reply = runCore(6, frame.payload);
          socket.write(encodeWsServerFrame(2, Buffer.from(reply)));
        } else {
          wsMetrics.qmuxFrames += 1;
          const qf = decodeQMuxFrame(frame.payload);
          if (qf.kind === 1) {
            streams.set(qf.streamId, {
              id: qf.streamId,
              sendWindow: qf.value || qmuxWindow,
              recvWindow: qmuxWindow,
              recvChunks: [],
              recvLen: 0,
              sendQueue: [],
            });
          } else if (qf.kind === 3) {
            wsMetrics.qmuxWindowUpdates += 1;
            const st = streams.get(qf.streamId);
            if (st) {
              st.sendWindow += qf.value;
              flushStream(st);
            }
          } else if (qf.kind === 4) {
            streams.delete(qf.streamId);
          } else if (qf.kind === 2) {
            const st = streams.get(qf.streamId);
            if (!st) continue;
            st.recvWindow -= qf.payload.length;
            st.recvChunks.push(qf.payload);
            st.recvLen += qf.payload.length;
            if (qf.endMsg) {
              const reqBytes = new Uint8Array(st.recvLen);
              let off = 0;
              for (const c of st.recvChunks) {
                reqBytes.set(c, off);
                off += c.length;
              }
              st.recvChunks = [];
              st.recvLen = 0;
              const delta = qmuxWindow - st.recvWindow;
              if (delta > 0) {
                st.recvWindow += delta;
                sendQMux({kind: 3, streamId: st.id, value: delta});
              }
              const reply = runCore(6, reqBytes);
              st.sendQueue.push({bytes: reply, offset: 0});
              flushStream(st);
            } else if (st.recvWindow <= Math.floor(qmuxWindow / 2)) {
              const delta = qmuxWindow - st.recvWindow;
              if (delta > 0) {
                st.recvWindow += delta;
                sendQMux({kind: 3, streamId: st.id, value: delta});
              }
            }
          }
        }
      }
    });
  });
  await new Promise(resolve => wsServer.listen(0, '127.0.0.1', resolve));
  return {
    port: wsServer.address().port,
    metrics: wsMetrics,
    close: async () => {
      runCore(8);
      await new Promise(resolve => wsServer.close(resolve));
    },
  };
}

try {
  browser = await engines[engine].launch(process.env.QUACK_CHROMIUM ? {
    executablePath: process.env.QUACK_CHROMIUM,
    args: ['--no-sandbox'],
  } : {});
  if (process.env.QUACK_HTTP_ENDPOINT) {
    for (const target of ['js', 'wasm-gc']) {
      const ctx = await browser.newContext();
      try {
        const page = await ctx.newPage();
        await page.goto(url);
        await page.selectOption('#mode', 'remote');
        await page.selectOption('#target', target);
        await page.fill('#endpoint', process.env.QUACK_HTTP_ENDPOINT);
        await page.fill('#token', process.env.QUACK_TOKEN ?? '');
        await page.click('#connect');
        await page.getByRole('status').filter({hasText: 'Connected ·'}).waitFor();
        await sql(page, 'SELECT 42 AS answer, NULL::INTEGER AS missing');
        assert.deepEqual(await page.locator('td').allTextContents(), ['42', 'NULL']);
        assert.deepEqual(await page.locator('th small').allTextContents(), ['Integer', 'Integer']);
        await page.click('#disconnect');
        await page.getByRole('status').filter({hasText: 'Disconnected'}).waitFor();
        console.log(JSON.stringify({engine, target, transport: 'HTTP', result: 'PASS'}));
      } finally {
        await ctx.close();
      }
    }
  } else {
    for (const server of ['js', 'wasm-gc']) {
      for (const client of ['js', 'wasm-gc']) {
        const ctx = await browser.newContext();
        try {
          const host = await ctx.newPage();
          const guest = await ctx.newPage();
          for (const page of [host, guest]) await page.goto(url);
          await host.selectOption('#mode', 'server');
          await host.selectOption('#target', server);
          await host.click('#connect');
          await host.getByRole('status').filter({hasText: 'Serving room'}).waitFor();
          await guest.selectOption('#mode', 'client');
          await guest.selectOption('#target', client);
          await guest.click('#connect');
          await guest.getByRole('status').filter({hasText: 'Connected ·'}).waitFor();
          const start = performance.now();
          await sql(guest, 'CREATE TABLE items(id INTEGER, name VARCHAR)');
          await sql(guest, "INSERT INTO items VALUES (1, 'duck'), (2, NULL), (3, '鴨')");
          await sql(guest, 'SELECT * FROM items ORDER BY id');
          assert.deepEqual(await guest.locator('td').allTextContents(), ['1', 'duck', '2', 'NULL', '3', '鴨']);
          assert.deepEqual(await guest.locator('th small').allTextContents(), ['Integer', 'Varchar']);
          const metrics = await guest.locator('#metrics').textContent();
          await guest.click('#disconnect');
          await guest.getByRole('status', {name: ''}).filter({hasText: 'Disconnected'}).waitFor();
          await guest.click('#connect');
          await guest.getByRole('status').filter({hasText: 'Connected ·'}).waitFor();
          await sql(guest, 'SELECT 42 AS answer');
          assert.deepEqual(await guest.locator('td').allTextContents(), ['42']);
          await host.reload();
          await guest.locator('#error').filter({hasText: 'Peer disconnected'}).waitFor();
          console.log(JSON.stringify({engine, server, client, result: 'PASS', metrics,
            scenarioMs: +(performance.now() - start).toFixed(2)}));
        } finally {
          await ctx.close();
        }
      }
    }

    const ctx = await browser.newContext();
    try {
      const first = await ctx.newPage();
      const second = await ctx.newPage();
      for (const page of [first, second]) await page.goto(url);
      const shared = await first.evaluate(() => typeof SharedWorker === 'function');
      if (shared) {
        for (const [page, target] of [[first, 'js'], [second, 'wasm-gc']]) {
          await page.selectOption('#mode', 'worker');
          await page.selectOption('#target', target);
          await page.click('#connect');
          await page.getByRole('status').filter({hasText: 'Connected · SharedWorker'}).waitFor();
        }
        await sql(first, "CREATE TABLE shared AS SELECT 'duck' AS name");
        await first.click('#disconnect');
        await first.getByRole('status').filter({hasText: 'Disconnected'}).waitFor();
        await sql(second, 'SELECT * FROM shared');
        assert.deepEqual(await second.locator('td').allTextContents(), ['duck']);
        console.log(JSON.stringify({engine, transport: 'SharedWorker', result: 'PASS'}));
      } else {
        await first.selectOption('#mode', 'worker');
        await first.click('#connect');
        await first.getByRole('status').filter({hasText: 'Connected · Local MessagePort'}).waitFor();
        await sql(first, 'SELECT 42 AS answer');
        assert.deepEqual(await first.locator('td').allTextContents(), ['42']);
        console.log(JSON.stringify({engine, transport: 'MessagePort fallback', result: 'PASS'}));
      }
    } finally {
      await ctx.close();
    }

    // Optional WebSocket and WebSocket+QMux E2E tests (run separately after static-origin local tests)
    const wsBackend = await startLoopbackWsServer();
    try {
      for (const [mode, path, label] of [
        ['ws', '/quack/ws', 'Quack WebSocket'],
        ['qmux', '/quack/qmux', 'Quack WebSocket+QMux'],
      ]) {
        for (const target of ['js', 'wasm-gc']) {
          const wsCtx = await browser.newContext();
          try {
            const page = await wsCtx.newPage();
            await page.goto(url);
            await page.selectOption('#mode', mode);
            await page.selectOption('#target', target);
            await page.fill('#endpoint', `ws://127.0.0.1:${wsBackend.port}${path}`);
            await page.fill('#token', '');
            await page.click('#connect');
            await page.getByRole('status').filter({hasText: `Connected · ${label}`}).waitFor();
            await sql(page, 'SELECT 42 AS answer, NULL::INTEGER AS missing');
            assert.deepEqual(await page.locator('td').allTextContents(), ['42', 'NULL']);
            assert.deepEqual(await page.locator('th small').allTextContents(), ['Integer', 'Integer']);
            await sql(page, 'SELECT i FROM range(2500) AS t(i)');
            assert.equal(await page.locator('#result caption').textContent(), 'Showing the first 1,000 of 2500 rows');
            await page.click('#disconnect');
            await page.getByRole('status').filter({hasText: 'Disconnected'}).waitFor();
            console.log(JSON.stringify({engine, target, transport: label, result: 'PASS'}));
          } finally {
            await wsCtx.close();
          }
        }
      }
      assert.ok(wsBackend.metrics.wsRequests > 0, 'expected raw WebSocket requests');
      assert.ok(wsBackend.metrics.qmuxFrames > 0, 'expected QMux frames');
      assert.ok(wsBackend.metrics.qmuxWindowUpdates > 0, 'expected QMux WINDOW_UPDATE flow control');
    } finally {
      await wsBackend.close();
    }
  }
} finally {
  await browser?.close();
  await new Promise(resolve => http.close(resolve));
}
