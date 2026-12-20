'use strict';

const $ = selector => document.querySelector(selector);
const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
const wait = (ms = 430) => new Promise(resolve => setTimeout(resolve, reducedMotion.matches ? 0 : ms));

const tabs = [...document.querySelectorAll('[role="tab"]')];
function selectTab(selected) {
  for (const tab of tabs) {
    const active = tab === selected;
    tab.setAttribute('aria-selected', String(active));
    tab.tabIndex = active ? 0 : -1;
    document.getElementById(tab.getAttribute('aria-controls')).hidden = !active;
  }
}
selectTab(tabs[0]);
tabs.forEach((tab, index) => {
  tab.addEventListener('click', () => selectTab(tab));
  tab.addEventListener('keydown', event => {
    const next = {
      ArrowRight: (index + 1) % tabs.length,
      ArrowLeft: (index + tabs.length - 1) % tabs.length,
      Home: 0,
      End: tabs.length - 1,
    }[event.key];
    if (next === undefined) return;
    event.preventDefault();
    selectTab(tabs[next]);
    tabs[next].focus();
  });
});

for (const button of document.querySelectorAll('.copy')) {
  const block = document.getElementById(button.dataset.target);
  const label = button.querySelector('span');
  let timer;
  button.addEventListener('click', async () => {
    clearTimeout(timer);
    try {
      await navigator.clipboard.writeText(block.textContent);
      label.textContent = 'Copied';
      $('#clipboard').textContent = 'Commands copied.';
    } catch {
      const selection = window.getSelection();
      selection.selectAllChildren(block);
      label.textContent = 'Selected';
      $('#clipboard').textContent = 'Commands selected. Use your device’s copy command.';
    }
    timer = setTimeout(() => {
      label.textContent = 'Copy';
      $('#clipboard').textContent = '';
    }, 2400);
  });
}

// Each tab owns its activity and can finish a run while another tab is open.
function activity(panel, stages) {
  const view = $('#activity').content.cloneNode(true);
  const flow = view.querySelector('.flow');
  const log = view.querySelector('.events');
  for (const [icon, name] of stages) {
    const item = document.createElement('li');
    item.innerHTML = `<svg aria-hidden="true"><use href="#${icon}"/></svg>`;
    item.append(name);
    flow.append(item);
  }
  $(panel + ' .bench').append(view);
  function highlight(index) {
    for (const [i, node] of [...flow.children].entries()) {
      node.className = i === index ? 'active' : i < index ? 'done' : '';
      if (i === index) node.setAttribute('aria-current', 'step');
      else node.removeAttribute('aria-current');
    }
  }
  return {
    clear() {
      log.replaceChildren();
      highlight(-1);
    },
    add(step, service, message) {
      highlight(step);
      const row = document.createElement('li');
      const label = document.createElement('b');
      label.textContent = service;
      const text = document.createElement('span');
      text.textContent = message;
      row.append(label, text);
      log.append(row);
    },
  };
}

const server = activity('#serve', [
  ['file', 'JSONC'], ['worker', 'Worker'], ['db', 'SQLite'], ['page', 'HTTP'],
]);
const provision = $('#provision');
const restart = $('#restart');
const storageKey = 'tinyflare.manual.hello';

function persisted() {
  $('#disk').classList.remove('off');
  $('#disk').textContent = 'Persisted';
  provision.textContent = 'Reapply →';
  restart.disabled = false;
}

function fetchPage() {
  server.add(3, '200 OK', 'GET /cdn-cgi/local/workers/hello/');
  $('#hello').textContent = 'Hello from Tinyflare';
}

server.add(-1, 'Server', 'tinyflare --observe');
server.add(-1, 'Listen', 'http://127.0.0.1:8787');
try {
  if (sessionStorage.getItem(storageKey)) {
    persisted();
    server.add(2, 'SQLite', 'Restored hello from .state/');
    fetchPage();
  }
} catch { /* Persistence within the simulation still works without browser storage. */ }

provision.addEventListener('click', async () => {
  const existing = !restart.disabled;
  provision.disabled = restart.disabled = true;
  server.clear();
  $('#hello').textContent = 'Reading wrangler.jsonc…';
  server.add(0, 'Apply', 'tinyflare-provision apply');
  server.add(0, 'Config', 'tests/fixtures/hello/wrangler.jsonc');
  await wait();
  server.add(1, 'Assets', 'hello → ./public/index.html');
  $('#hello').textContent = 'Checking static assets…';
  await wait();
  server.add(2, 'SQLite', existing ? 'Unchanged · no new deployment' : 'Saved deployment in workers.sqlite');
  try { sessionStorage.setItem(storageKey, '1'); } catch { /* Storage is optional. */ }
  await wait();
  persisted();
  fetchPage();
  provision.disabled = false;
});

restart.addEventListener('click', async () => {
  provision.disabled = restart.disabled = true;
  server.clear();
  const power = $('#power');
  power.classList.add('off');
  power.textContent = 'Stopped';
  $('#hello').textContent = 'Server stopped · state retained';
  server.add(2, 'Ctrl+C', 'Server stopped · .state/ retained');
  await wait(850);
  power.textContent = 'Restarting';
  server.add(2, 'Server', './target/debug/tinyflare --observe');
  await wait(600);
  power.textContent = 'Running';
  power.classList.remove('off');
  server.add(2, 'SQLite', 'Restored hello without provisioning');
  fetchPage();
  provision.disabled = restart.disabled = false;
});

const agent = activity('#triage', [
  ['queue', 'JOBS'], ['worker', 'plan()'], ['bucket', 'REPORTS'], ['pulse', 'TRACE'], ['bucket', 'traces/'],
]);
agent.add(-1, 'R2', 'deploy.json seeded with revision v42');
agent.add(-1, 'Queue', 'Waiting for an alert');
const latency = $('#latency');
const retry = $('#retry');
const agentControls = document.querySelectorAll('#triage .controls :is(button,input)');
let runs = 0;

function updateAlert() {
  const id = runs ? 'demo-' + (runs + 1) : 'demo';
  $('#run').textContent = 'Next run_id = ' + id;
  $('#alert-id').textContent = $('#query-id').textContent = id;
  $('#alert-ms').textContent = latency.value;
  $('#ms').value = latency.value + ' ms';
  latency.setAttribute('aria-valuetext', $('#ms').value);
}

latency.addEventListener('input', updateAlert);
for (const button of document.querySelectorAll('[data-ms]')) {
  button.addEventListener('click', () => {
    latency.value = button.dataset.ms;
    updateAlert();
  });
}
updateAlert();

$('#post').addEventListener('click', async () => {
  const run_id = $('#alert-id').textContent;
  const ms = Number(latency.value);
  const tool = ms > 500 ? 'inspect_deploy' : 'monitor';
  const revision = ms > 500 ? 'v42' : 'none';
  const attempts = retry.checked ? 2 : 1;
  for (const control of agentControls) control.disabled = true;
  agent.clear();
  $('#decision').textContent = '202 Accepted · ' + run_id;
  $('#effects').textContent = '';
  agent.add(0, 'HTTP 202', 'JOBS.send() · ' + run_id);
  await wait();
  for (let attempt = 1; attempt <= attempts; attempt++) {
    agent.add(0, 'JOBS', 'Batch of 1 · delivery ' + attempt);
    await wait();
    agent.add(1, 'Worker', `plan(${ms}) → ${tool}`);
    await wait();
    agent.add(2, 'R2', ms > 500 ? 'REPORTS.get("deploy.json") → v42' : 'Skipped lookup · revision "none"');
    agent.add(2, 'R2', `REPORTS.put("runs/${run_id}")`);
    $('#decision').textContent = JSON.stringify({ run_id, tool, revision });
    await wait();
    agent.add(3, 'TRACE', 'TRACE.send([decision])');
    if (attempt < attempts) {
      agent.add(3, 'Retry', 'Ack lost · delivering the same run_id again');
      await wait();
    }
  }
  agent.add(3, 'Queue', 'message.ack()');
  await wait();
  agent.add(4, 'Basin', 'INSERT INTO traces SELECT * FROM decisions');
  agent.add(4, 'R2', 'traces/ · JSON after the 10 s roll interval');
  $('#effects').textContent = attempts === 2
    ? '2 deliveries · 1 report · 2 trace events. Deduplicate by run_id to count one decision.'
    : '1 delivery · 1 report · 1 trace event.';
  runs++;
  updateAlert();
  for (const control of agentControls) control.disabled = false;
});

const tests = activity('#offline', [
  ['terminal', 'Rust'], ['file', 'Produce'], ['queue', 'Deliver'], ['db', 'SQL'],
]);
$('#offline .activity-name').textContent = 'Test activity';
$('#offline .path').textContent = 'local test processes';
tests.add(-1, 'Cache', 'workerd + Rust test dependencies ready');
const replay = $('#replay');
const phase = $('#phase');
const count = new Intl.NumberFormat('en-US');
function checkedRows(n) {
  $('#count').textContent = count.format(n);
  $('progress').value = n;
}

replay.addEventListener('click', async () => {
  replay.disabled = true;
  tests.clear();
  checkedRows(0);
  phase.textContent = 'Running cargo test --locked --offline';
  tests.add(0, 'Rust', 'Provision → reapply → edit · 1 new deployment');
  await wait();
  tests.add(0, 'R2', 'Signed copy → queue → restart #1');
  await wait();
  tests.add(0, 'Worker', 'Buffered rows → restart #2 → Iceberg');
  await wait();
  tests.add(0, 'SQL', '2 rows verified → K2 acknowledged');
  await wait();
  phase.textContent = 'Running python3 -B tests/replay_capture.py';
  tests.add(1, 'Python', '11,508 station records → 24 queue messages');
  await wait();
  tests.add(2, 'Restart', '#1 · deliver messages to PRICES');
  await wait();
  tests.add(3, 'Restart', '#2 · flush pipeline to fuel.prices');
  await wait();
  for (const offset of [0, 10000]) {
    const end = Math.min(offset + 10000, 11508);
    phase.textContent = 'Checking SQL page ' + (offset ? 2 : 1);
    tests.add(3, 'SQL', 'ORDER BY station LIMIT 10000 OFFSET ' + offset);
    for (let n = offset; n < end; n += 500) {
      checkedRows(Math.min(n + 500, end));
      await wait(54);
    }
    await wait();
  }
  tests.add(3, 'Pass', '11508 station IDs and prices match');
  phase.textContent = 'All 11,508 records match';
  replay.disabled = false;
});
