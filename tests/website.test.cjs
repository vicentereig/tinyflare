// Run from the repository root with Node 20+ and Playwright installed:
//   npm install --prefix /tmp/tinyflare-browser playwright
//   /tmp/tinyflare-browser/node_modules/.bin/playwright install chromium
//   NODE_PATH=/tmp/tinyflare-browser/node_modules node --test tests/website.test.cjs
// Set BROWSER_CHANNEL=chrome to use installed Chrome instead.
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { createServer } = require('node:http');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { chromium } = require('playwright');

const root = join(__dirname, '..');
const readme = readFileSync(join(root, 'README.md'), 'utf8');
const files = new Map([
  ['index.html', 'text/html'], ['style.css', 'text/css'], ['tokens.css', 'text/css'],
  ['demo.js', 'text/javascript'], ['art.png', 'image/png'], ['social.png', 'image/png'],
]);
const server = createServer((req, res) => {
  const name = req.url === '/tinyflare/' ? 'index.html' : req.url.slice('/tinyflare/'.length);
  if (!req.url.startsWith('/tinyflare/') || !files.has(name)) return res.writeHead(404).end();
  res.writeHead(200, { 'Content-Type': files.get(name) });
  res.end(readFileSync(join(root, 'website', name)));
});

let browser, url;
before(async () => {
  browser = await chromium.launch({ channel: process.env.BROWSER_CHANNEL });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  url = 'http://127.0.0.1:' + server.address().port + '/tinyflare/';
});
after(async () => {
  server.close();
  await browser?.close();
});

async function open(t, options = {}) {
  const page = await browser.newPage({ reducedMotion: 'reduce', ...options });
  const errors = [];
  page.on('pageerror', e => errors.push(e.message));
  page.on('response', r => { if (!r.ok()) errors.push(r.url()); });
  page.on('request', r => { if (!r.url().startsWith(url)) errors.push(r.url()); });
  page.setDefaultTimeout(5000);
  t.after(async () => {
    await page.close();
    assert.deepEqual(errors, []);
  });
  await page.goto(url);
  return page;
}

async function screenshot(page, name) {
  if (process.env.SCREENSHOTS) await page.screenshot({
    fullPage: true, path: join(process.env.SCREENSHOTS, name + '.png'),
  });
}

test('self-contained under a project path, correct social tags and README commands', async t => {
  const page = await open(t, { permissions: ['clipboard-read', 'clipboard-write'] });
  const canonical = 'https://oss.vicente.services/tinyflare/';
  assert.equal(await page.getAttribute('link[rel=canonical]', 'href'), canonical);
  for (const selector of ['[property="og:image"]', '[name="twitter:image"]']) {
    assert.equal(await page.getAttribute(selector, 'content'), canonical + 'social.png');
  }
  assert.equal(await page.locator('.art').evaluate(img => img.naturalWidth), 887);
  await screenshot(page, 'desktop');
  for (const [tab, id] of [[null, 'setup'], ['serve', 'apply'], ['triage', 'alert'], ['offline', 'suite']]) {
    if (tab) {
      await page.click('#' + tab + '-tab');
      await page.click('#' + tab + ' summary');
    }
    await page.click('[data-target="' + id + '"]');
    await page.waitForSelector('[data-target="' + id + '"]:has-text("Copied")');
    const text = await page.evaluate(() => navigator.clipboard.readText());
    assert.equal(text, await page.textContent('#' + id));
    for (const line of text.split('\n')) assert.ok(readme.includes(line), line);
  }
});

test('provision, reapply, stop, restart and refresh retain the hello deployment', async t => {
  const page = await open(t);
  assert.ok(await page.isDisabled('#restart'));
  await page.click('#provision');
  await page.waitForSelector('#restart:enabled');
  assert.match(await page.textContent('#serve .events'), /200 OK/);
  await page.click('#provision');
  await page.waitForSelector('#serve .events :text("Unchanged")');
  await page.emulateMedia({ reducedMotion: 'no-preference' });
  await page.click('#restart');
  await page.waitForSelector('#power:text("Stopped")');
  assert.equal(await page.textContent('#disk'), 'Persisted');
  await page.waitForSelector('#power:text("Running")');
  assert.equal(await page.textContent('#hello'), 'Hello from Tinyflare');
  await page.reload();
  assert.equal(await page.textContent('#hello'), 'Hello from Tinyflare');
  assert.ok(await page.isEnabled('#restart'));
});

test('triage handles both sides of 500 ms and shows duplicate delivery without a second run ID', async t => {
  const page = await open(t);
  await page.focus('#serve-tab');
  await page.keyboard.press('ArrowRight');
  assert.ok(await page.isVisible('#triage'));
  for (const [index, ms] of [850, 120, 500, 501].entries()) {
    if (ms === 120) {
      await page.click('[data-ms="120"]');
      await page.check('#retry');
    } else if (ms === 500) {
      await page.uncheck('#retry');
      await page.locator('#latency').fill('500');
    } else if (ms === 501) {
      await page.locator('#latency').press('ArrowRight');
    }
    const run_id = index ? 'demo-' + (index + 1) : 'demo';
    assert.equal(await page.textContent('#alert-id'), run_id);
    assert.equal(await page.textContent('#alert-ms'), String(ms));
    await page.click('#post');
    await page.waitForSelector('#post:enabled');
    assert.deepEqual(JSON.parse(await page.textContent('#decision')), {
      run_id, tool: ms > 500 ? 'inspect_deploy' : 'monitor', revision: ms > 500 ? 'v42' : 'none',
    });
    const feed = await page.textContent('#triage .events');
    assert.match(feed, /HTTP 202.*JOBS.*TRACE.send.*message.ack.*INSERT INTO traces.*traces\//);
    assert.equal(feed.includes('REPORTS.get'), ms > 500);
    assert.equal(feed.split('TRACE.send').length - 1, ms === 120 ? 2 : 1);
    if (ms === 120) {
      assert.match(await page.textContent('#effects'), /2 deliveries · 1 report · 2 trace events/);
      await screenshot(page, 'retry');
    }
  }
});

test('offline replay distinguishes the Rust K2 acknowledgement from both Python SQL pages', async t => {
  const page = await open(t);
  await page.focus('#serve-tab');
  await page.keyboard.press('End');
  await page.click('#replay');
  await page.waitForSelector('#replay:enabled');
  assert.equal(await page.textContent('#count'), '11,508');
  assert.equal(await page.locator('progress').evaluate(p => p.position), 1);
  assert.match(await page.textContent('#offline .events'), /K2 acknowledged.*Python.*#1.*#2.*OFFSET 0.*OFFSET 10000.*11508 station IDs/);
  await screenshot(page, 'replay');
  await page.focus('#offline-tab');
  await page.keyboard.press('ArrowRight');
  assert.ok(await page.isVisible('#serve'));
});

test('mobile and tablet layouts fit with each command panel open', async t => {
  const page = await open(t);
  for (const width of [320, 390, 688, 834, 1024]) {
    await page.setViewportSize({ width, height: 844 });
    if (width === 390) await screenshot(page, 'mobile');
    for (const id of ['serve', 'triage', 'offline']) {
      await page.click('#' + id + '-tab');
      const summary = page.locator('#' + id + ' summary');
      await summary.click();
      const overflowing = await page.evaluate(() => [...document.querySelectorAll('body, pre, .controls, .activity, .flow, .actions')]
        .filter(e => e.scrollWidth > e.clientWidth + 1).map(e => e.outerHTML.slice(0, 60)));
      assert.deepEqual(overflowing, [], id + ' at ' + width);
      await summary.click();
    }
    await page.click('#serve-tab');
  }
});

test('without JavaScript, the manual still exposes all shell commands', async t => {
  const page = await open(t, { javaScriptEnabled: false });
  assert.equal(await page.locator('.commands summary:visible').count(), 3);
  assert.equal(await page.locator('button:visible').count(), 0);
  await page.click('#offline summary');
  assert.ok(await page.isVisible('#suite'));
});
