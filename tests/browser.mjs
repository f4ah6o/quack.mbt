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
} finally {
  await browser?.close();
  await new Promise(resolve => http.close(resolve));
}
