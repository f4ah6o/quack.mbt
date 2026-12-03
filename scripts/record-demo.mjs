import assert from 'node:assert/strict';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { chromium } from '@playwright/test';

const url = process.env.QUACK_DEMO_URL ?? 'https://f4ah6o.github.io/quackwire.mbt/quack/';
const output = resolve('test-results/demo-frames');
mkdirSync(output, { recursive: true });
const browser = await chromium.launch();
const frames = [];
try {
  const context = await browser.newContext({
    viewport: { width: 760, height: 660 },
    deviceScaleFactor: 1,
    reducedMotion: 'reduce',
  });
  const server = await context.newPage();
  const client = await context.newPage();
  for (const page of [server, client]) await page.goto(url, { waitUntil: 'networkidle' });
  await server.selectOption('#mode', 'server');
  await server.selectOption('#target', 'wasm-gc');
  await client.selectOption('#mode', 'client');
  await client.selectOption('#target', 'js');
  await client.fill('#sql', '');

  async function frame(label, duration) {
    const index = frames.length;
    await server.screenshot({ path: resolve(output, `${index}-server.png`) });
    await client.screenshot({ path: resolve(output, `${index}-client.png`) });
    frames.push({ label, duration });
  }
  async function runSql(sql, edit, complete, hold = 850) {
    const editor = client.locator('#sql');
    const midpoint = sql.indexOf(' ', 12);
    if (midpoint > 0) {
      await editor.fill(sql.slice(0, midpoint));
      await frame(edit, 300);
    }
    await editor.fill(sql);
    await frame(edit, 1000);
    const next = (await client.locator('#messages li').count()) + 1;
    await client.click('#run');
    await client.waitForFunction(count => document.querySelectorAll('#messages li').length >= count &&
      !document.querySelector('#run').disabled, next);
    assert.equal(await client.locator('#error').isVisible(), false,
      await client.locator('#error').textContent());
    await frame(complete, hold);
  }

  await frame('Two browser tabs, two MoonBit compilation targets', 1700);
  await server.click('#connect');
  await server.getByRole('status').filter({hasText: 'Serving room'}).waitFor();
  await frame('Start the pure MoonBit database in the left tab', 1500);
  await client.click('#connect');
  await client.getByRole('status').filter({hasText: 'Connected · BroadcastChannel'}).waitFor();
  await frame('Connect the right tab over BroadcastChannel', 1500);
  await runSql('CREATE TABLE items(id INTEGER, name VARCHAR);', 'Define a table', 'The server created the table');
  await runSql("INSERT INTO items VALUES (1, 'duck'), (2, NULL);", 'Insert two rows', 'The server inserted two rows');
  await runSql('SELECT * FROM items ORDER BY id;', 'Read the table', 'Typed rows returned as Quack v3 bytes', 3500);
  assert.deepEqual(await client.locator('td').allTextContents(), ['1', 'duck', '2', 'NULL']);
  assert.deepEqual(await client.locator('th small').allTextContents(), ['Integer', 'Varchar']);
  assert.match(await client.locator('#messages li').first().textContent(), /PREPARE .*PREPARED/);
  await client.click('#disconnect');
  await client.getByRole('status').filter({hasText: 'Disconnected'}).waitFor();
  await frame('Disconnect releases the client session', 1500);
  writeFileSync(resolve(output, 'frames.json'), JSON.stringify(frames));
  console.log(`Recorded ${frames.length} side-by-side frames from ${url}`);
} finally {
  await browser.close();
}
