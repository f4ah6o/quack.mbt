import assert from 'node:assert/strict';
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
  }
} finally {
  await browser?.close();
  await new Promise(resolve => http.close(resolve));
}
