<<<<<<< HEAD
import {loadCore, serve, httpExchange} from './runtime.js';
import {
  attachPort,
  connectTransport,
  connectWsTransport,
  connectQMuxWsTransport,
  startTabServer,
} from './transports.js';
=======
import {loadCore, httpExchange, parseStepDelayMs} from './runtime.js';
import {attachPort, connectTransport, startTabServer} from './transports.js';
>>>>>>> 2dcee71 (host: implement steppable browser host, out-of-band cancel UI, and E2E matrix)

const get = id => document.getElementById(id);
const mode = get('mode');
const target = get('target');
const status = get('status');
const error = get('error');
const sql = get('sql');
const stepDelayMs = parseStepDelayMs(new URLSearchParams(location.search).get('stepDelayMs'));
const textDecoder = new TextDecoder();
const operations = {0:'CONNECT', 1:'PREPARE', 2:'DISCONNECT', 3:'HEARTBEAT', 9:'FETCH', 10:'CANCEL', 13:'CANCEL', 15:'PREPARE'};
const responses = {2: 'CONNECTED', 4: 'PREPARED', 8: 'FETCHED', 10: 'SUCCESS', 100: 'ERROR'};
let active = null;
let busy = false;
let activeQuery = null;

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
  get('cancel').disabled = !activeQuery || activeQuery.cancelRequested || !active?.exchange;
}

function reportError(problem) {
  error.hidden = false;
  error.textContent = problem.kind ? `${problem.kind} · ${problem.message}` : problem.message;
}

function cancelledError() {
  return Object.assign(new Error('Interrupted: query was cancelled'), {kind: 'INTERRUPT'});
}

function logMessage(name, requestBytes, responseBytes) {
  const message = document.createElement('li');
  message.textContent = `${name} (${requestBytes.length} B) → ${responses[responseBytes[2]] ?? 'UNKNOWN'} (${responseBytes.length} B)`;
  const log = get('messages');
  log.prepend(message);
  if (log.children.length > 32) log.lastElementChild.remove();
}

function decodeCancelReply(bytes) {
  let pos = 0;
  const u16 = () => {
    if (pos + 2 > bytes.length) throw new Error('Truncated wire reply');
    const v = bytes[pos] | (bytes[pos + 1] << 8);
    pos += 2;
    return v;
  };
  const uleb = () => {
    let result = 0;
    let shift = 0;
    while (pos < bytes.length) {
      const b = bytes[pos++];
      result += (b & 127) * (2 ** shift);
      if (b < 128) return result;
      shift += 7;
    }
    throw new Error('Unterminated wire varint');
  };
  const text = () => {
    const len = uleb();
    if (pos + len > bytes.length) throw new Error('Truncated wire string');
    const value = textDecoder.decode(bytes.subarray(pos, pos + len));
    pos += len;
    return value;
  };
  if (u16() !== 1) throw new Error('Malformed Quack reply header');
  const tag = uleb();
  let field = u16();
  if (field === 2) { text(); field = u16(); }
  if (field !== 3) throw new Error('Malformed Quack query field');
  uleb();
  if (u16() !== 0xffff) throw new Error('Malformed Quack header terminator');
  if (tag === 10) return {tag, ok: true};
  if (tag === 100) {
    let message = '';
    let kind = '';
    field = u16();
    if (field === 1) { message = text(); field = u16(); }
    if (field === 2) { kind = text(); field = u16(); }
    return {tag, ok: false, kind, message};
  }
  return {tag, ok: false, kind: 'Protocol', message: `Unexpected reply tag ${tag}`};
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
  activeQuery = null;
  status.textContent = 'Disconnected';
  controls();
}

function recordExchange(current, start, serverMs, name, requestBytes, responseBytes) {
  const elapsed = performance.now() - start;
  get('metrics').textContent = `${current.transport} · ${current.target} · round trip ${elapsed.toFixed(2)} ms` +
    (serverMs === null ? '' : ` · server handling ${serverMs.toFixed(2)} ms`);
  logMessage(name, requestBytes, responseBytes);
}

async function exchange(op, text) {
  const current = active;
  const start = performance.now();
  const request = current.core.run(op, text);
  let response;
  if (activeQuery) activeQuery.inFlight = true;
  try {
    response = await current.exchange(request);
  } catch (problem) {
    if (current === active) close();
    throw current.lost ? new Error('Peer disconnected') : problem;
  } finally {
    if (activeQuery) activeQuery.inFlight = false;
  }
  if (current !== active) {
    throw new Error(current.lost ? 'Peer disconnected' : 'Connection closed during request');
  }
  const {bytes, serverMs} = response;
  recordExchange(current, start, serverMs, operations[op], request, bytes);
  try {
    return current.core.run(4, bytes);
  } catch (problem) {
    if (!problem.connected && current === active) close();
    throw problem;
  }
}

async function sendOutOfBandCancel(current) {
  const cancelBytes = current.core.run(13);
  const start = performance.now();
  const {bytes, serverMs} = await current.cancel(cancelBytes);
  if (current !== active || current.lost) return;
  recordExchange(current, start, serverMs, 'CANCEL', cancelBytes, bytes);
  const decoded = decodeCancelReply(bytes);
  if (!decoded.ok) {
    throw Object.assign(new Error(decoded.message || 'Cancel failed'), decoded.kind ? {kind: decoded.kind} : {});
  }
}

get('connect').onclick = () => run(async () => {
  const core = await loadCore(target.value);
  core.reset();
  const session = {core, target: target.value, lost: false};
  active = session;
  const lost = () => {
    if (active !== session) return;
    session.lost = true;
    close();
    reportError(new Error('Peer disconnected'));
  };
  try {
    switch (mode.value) {
      case 'server':
        core.run(5, crypto.randomUUID());
        session.close = startTabServer(get('room').value, core, {stepDelayMs});
        status.textContent = `Serving room ${get('room').value} · BroadcastChannel · ${target.value}`;
        return;
      case 'client': {
        const channel = new BroadcastChannel(`quack-v3:${get('room').value}`);
        const link = connectTransport(channel, {broadcast: true, onLost: lost});
        session.close = link.close;
        session.transport = 'BroadcastChannel';
        await link.ready;
        session.exchange = link.exchange;
        session.cancel = link.cancel;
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
        const workerQuery = new URLSearchParams({target: workerTarget});
        if (stepDelayMs > 0) workerQuery.set('stepDelayMs', String(stepDelayMs));
        const workerName = stepDelayMs > 0 ? `quack-${workerTarget}-${stepDelayMs}` : `quack-${workerTarget}`;
        const worker = new SharedWorker(`./shared-worker.js?${workerQuery}`, {
          name: workerName, type: 'module',
        });
        const link = connectTransport(worker.port, {onLost: lost});
        worker.onerror = lost;
        session.close = link.close;
        session.exchange = link.exchange;
        session.cancel = link.cancel;
        session.transport = `SharedWorker (${workerTarget})`;
        break;
      }
      case 'remote': {
        const endpoint = get('endpoint').value;
        session.transport = 'Quack HTTP';
        session.exchange = bytes => httpExchange(endpoint, bytes);
        session.cancel = bytes => httpExchange(endpoint, bytes);
        break;
      }
      case 'ws': {
        const link = connectWsTransport(get('endpoint').value, {onLost: lost});
        session.close = link.close;
        session.transport = 'Quack WebSocket';
        await link.ready;
        session.exchange = link.exchange;
        session.cancel = link.exchange;
        break;
      }
      case 'qmux': {
        const link = connectQMuxWsTransport(get('endpoint').value, {onLost: lost});
        session.close = link.close;
        session.transport = 'Quack WebSocket+QMux';
        await link.ready;
        session.exchange = link.exchange;
        session.cancel = link.exchange;
        break;
      }
      default: await setupLocal(session);
    }
    await exchange(0, isUpstreamMode(mode.value) ? get('token').value : '');
    status.textContent = `Connected · ${session.transport} · ${session.target}`;
    session.timer = setInterval(() => run(() => exchange(3)), 8000);
  } catch (problem) {
    if (active === session) close();
    throw session.lost ? new Error('Peer disconnected') : problem;
  }
});

async function setupLocal(session) {
  session.core.run(5, crypto.randomUUID());
  const {port1, port2} = new MessageChannel();
  const stop = attachPort(port1, session.core, {stepDelayMs});
  const link = connectTransport(port2);
  session.close = () => { link.close(); stop(); session.core.run(8); };
  session.exchange = link.exchange;
  session.cancel = link.cancel;
  session.transport = 'Local MessagePort';
}

get('disconnect').onclick = () => run(async () => {
  try {
    if (active.exchange) await exchange(2);
  } finally {
    close();
  }
});

get('cancel').onclick = () => {
  const current = active;
  const query = activeQuery;
  if (!current || !query || query.cancelRequested) return;
  query.cancelRequested = true;
  controls();
  if (query.inFlight) {
    query.cancelPromise = sendOutOfBandCancel(current).catch(problem => {
      if (current === active && !current.lost) reportError(problem);
    });
  }
};

get('run').onclick = () => run(async () => {
  const query = {inFlight: false, cancelRequested: false, cancelPromise: null};
  activeQuery = query;
  controls();
  try {
    const result = await exchange(1, sql.value);
    let seen = result.rows.length;
    if (result.rows.length > 1000) result.rows.length = 1000;
    let more = result.more;
    if (query.cancelRequested) {
      if (more) await exchange(10);
      throw cancelledError();
    }
    while (more) {
      const batch = await exchange(9);
      seen += batch.rows.length;
      if (result.rows.length < 1000) result.rows.push(...batch.rows.slice(0, 1000 - result.rows.length));
      more = batch.more;
      if (query.cancelRequested) {
        if (more) await exchange(10);
        throw cancelledError();
      }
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
  } finally {
    if (query.cancelPromise) await query.cancelPromise;
    if (activeQuery === query) activeQuery = null;
  }
});

addEventListener('pagehide', close);
modeFields();
controls();
