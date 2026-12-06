import {loadCore, serve, httpExchange} from './runtime.js';
import {
  attachPort,
  connectTransport,
  connectWsTransport,
  connectQMuxWsTransport,
  startTabServer,
} from './transports.js';

const get = id => document.getElementById(id);
const mode = get('mode');
const target = get('target');
const status = get('status');
const error = get('error');
const sql = get('sql');
const operations = {0:'CONNECT', 1:'PREPARE', 2:'DISCONNECT', 3:'HEARTBEAT', 9:'FETCH', 10:'CANCEL'};
const responses = {2: 'CONNECTED', 4: 'PREPARED', 8: 'FETCHED', 10: 'SUCCESS', 100: 'ERROR'};
let active = null;
let busy = false;

function isUpstreamMode(value) {
  return value === 'remote' || value === 'ws' || value === 'qmux';
}

function modeFields() {
  get('room-field').hidden = !['server', 'client'].includes(mode.value);
  get('endpoint-field').hidden = get('token-field').hidden = !isUpstreamMode(mode.value);
  get('worker-target-field').hidden = mode.value !== 'worker';
  get('connect').textContent = mode.value === 'server' ? 'Start database' : 'Connect';
}
mode.addEventListener('change', modeFields);

function controls() {
  for (const id of ['mode', 'target', 'worker-target', 'room', 'endpoint', 'token', 'connect']) {
    get(id).disabled = busy || active !== null;
  }
  get('disconnect').disabled = busy || !active;
  get('run').disabled = busy || !active?.exchange;
}

function reportError(problem) {
  error.hidden = false;
  error.textContent = problem.kind ? `${problem.kind} · ${problem.message}` : problem.message;
}

async function run(action) {
  if (busy) return;
  busy = true;
  error.hidden = true;
  controls();
  try {
    await action();
  } catch (problem) {
    reportError(problem);
  } finally {
    busy = false;
    controls();
  }
}

function close() {
  if (active) {
    clearInterval(active.timer);
    active.close?.();
    active.core.reset();
  }
  active = null;
  status.textContent = 'Disconnected';
  controls();
}

async function exchange(op, text) {
  const current = active;
  const start = performance.now();
  const request = current.core.run(op, text);
  let response;
  try {
    response = await current.exchange(request);
  } catch (problem) {
    close();
    throw problem;
  }
  if (current !== active) throw new Error('Connection closed during request');
  const elapsed = performance.now() - start;
  const {bytes, serverMs} = response;
  get('metrics').textContent = `${current.transport} · ${current.target} · round trip ${elapsed.toFixed(2)} ms` +
    (serverMs === null ? '' : ` · server handling ${serverMs.toFixed(2)} ms`);
  const message = document.createElement('li');
  message.textContent = `${operations[op]} (${request.length} B) → ${responses[bytes[2]] ?? 'UNKNOWN'} (${bytes.length} B)`;
  const log = get('messages');
  log.prepend(message);
  if (log.children.length > 32) log.lastElementChild.remove();
  try {
    return current.core.run(4, bytes);
  } catch (problem) {
    if (!problem.connected) close();
    throw problem;
  }
}

get('connect').onclick = () => run(async () => {
  const core = await loadCore(target.value);
  core.reset();
  const session = {core, target: target.value};
  active = session;
  const lost = () => { close(); reportError(new Error('Peer disconnected')); };
  try {
    switch (mode.value) {
      case 'server':
        core.run(5, crypto.randomUUID());
        session.close = startTabServer(get('room').value, core);
        status.textContent = `Serving room ${get('room').value} · BroadcastChannel · ${target.value}`;
        return;
      case 'client': {
        const channel = new BroadcastChannel(`quack-v3:${get('room').value}`);
        const link = connectTransport(channel, {broadcast: true, onLost: lost});
        session.close = link.close;
        session.transport = 'BroadcastChannel';
        await link.ready;
        session.exchange = link.exchange;
        break;
      }
      case 'worker': {
        if (typeof SharedWorker !== 'function') {
          mode.value = 'local';
          modeFields();
          await setupLocal(session);
          break;
        }
        const workerTarget = get('worker-target').value;
        const worker = new SharedWorker(`./shared-worker.js?target=${workerTarget}`, {
          name: `quack-${workerTarget}`, type: 'module',
        });
        const link = connectTransport(worker.port, {onLost: lost});
        worker.onerror = lost;
        session.close = link.close;
        session.exchange = link.exchange;
        session.transport = `SharedWorker (${workerTarget})`;
        break;
      }
      case 'remote':
        session.transport = 'Quack HTTP';
        session.exchange = bytes => httpExchange(get('endpoint').value, bytes);
        break;
      case 'ws': {
        const link = connectWsTransport(get('endpoint').value, {onLost: lost});
        session.close = link.close;
        session.transport = 'Quack WebSocket';
        await link.ready;
        session.exchange = link.exchange;
        break;
      }
      case 'qmux': {
        const link = connectQMuxWsTransport(get('endpoint').value, {onLost: lost});
        session.close = link.close;
        session.transport = 'Quack WebSocket+QMux';
        await link.ready;
        session.exchange = link.exchange;
        break;
      }
      default: await setupLocal(session);
    }
    await exchange(0, isUpstreamMode(mode.value) ? get('token').value : '');
    status.textContent = `Connected · ${session.transport} · ${session.target}`;
    session.timer = setInterval(() => run(() => exchange(3)), 8000);
  } catch (problem) {
    close();
    throw problem;
  }
});

async function setupLocal(session) {
  session.core.run(5, crypto.randomUUID());
  const {port1, port2} = new MessageChannel();
  const stop = attachPort(port1, session.core);
  const link = connectTransport(port2);
  session.close = () => { link.close(); stop(); session.core.run(8); };
  session.exchange = link.exchange;
  session.transport = 'Local MessagePort';
}

get('disconnect').onclick = () => run(async () => {
  try {
    if (active.exchange) await exchange(2);
  } finally {
    close();
  }
});
get('run').onclick = () => run(async () => {
  const result = await exchange(1, sql.value);
  let seen = result.rows.length;
  if (result.rows.length > 1000) result.rows.length = 1000;
  let more = result.more;
  while (more) {
    const batch = await exchange(9);
    seen += batch.rows.length;
    if (result.rows.length < 1000) result.rows.push(...batch.rows.slice(0, 1000 - result.rows.length));
    more = batch.more;
  }
  const table = get('result');
  table.replaceChildren();
  const head = table.createTHead().insertRow();
  for (const [index, name] of result.names.entries()) {
    const header = document.createElement('th');
    const type = document.createElement('small');
    type.textContent = result.types[index];
    header.append(name, type);
    head.append(header);
  }
  const body = table.createTBody();
  for (const values of result.rows) {
    const row = body.insertRow();
    for (const value of values) {
      row.insertCell().textContent = value === null ? 'NULL' :
        Array.isArray(value) ? value.map(byte => byte.toString(16).padStart(2, '0')).join('') : value;
    }
  }
  if (seen > 1000) {
    const caption = table.createCaption();
    caption.textContent = `Showing the first 1,000 of ${seen} rows`;
  }
});
addEventListener('pagehide', close);
modeFields();
controls();
