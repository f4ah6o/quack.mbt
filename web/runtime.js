const encoder = new TextEncoder();
const decoder = new TextDecoder();
export const limit = 8 * 1024 * 1024;

export function parseStepDelayMs(raw) {
  if (raw === null || raw === '') return 0;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed)) return 0;
  return Math.max(0, Math.min(500, Math.trunc(parsed)));
}

export async function loadCore(target) {
  let api;
  if (target === 'js') {
    api = await import('./quack-core.js');
  } else if (target === 'wasm-gc') {
    const response = await fetch('./quack-core.wasm');
    if (!response.ok) throw new Error(`Wasm-GC download failed (${response.status})`);
    const {instance} = await WebAssembly.instantiate(await response.arrayBuffer(), {
      spectest: {print_char() {}},
    });
    api = instance.exports;
  } else {
    throw new Error('Unsupported compilation target');
  }
  function invoke(operation, input = new Uint8Array()) {
    const bytes = typeof input === 'string' ? encoder.encode(input) : input;
    if (!(bytes instanceof Uint8Array) || bytes.length > limit) throw new Error('Message exceeds byte budget');
    api.input_size(bytes.length);
    for (let i = 0; i < bytes.length; i++) api.input_byte(i, bytes[i]);
    const status = api.operation(operation, performance.now());
    const out = new Uint8Array(api.output_size());
    for (let i = 0; i < out.length; i++) out[i] = api.output_byte(i);
    if (status === 1) {
      const details = JSON.parse(decoder.decode(out));
      throw Object.assign(new Error(details.error), details);
    }
    return {status, out};
  }
  return {
    run(operation, input = new Uint8Array()) {
      const {status, out} = invoke(operation, input);
      if (status !== 0) throw new Error(`Unexpected operation status ${status}`);
      return operation === 4 || operation === 14 ? JSON.parse(decoder.decode(out)) : out;
    },
    startExchange(request) {
      const {status, out} = invoke(11, request);
      if (status !== 0) throw new Error(`Unexpected start_exchange status ${status}`);
      return decoder.decode(out);
    },
    stepExchange(jobId) {
      const {status, out} = invoke(12, String(jobId));
      if (status === 2) return {done: false};
      if (status !== 0) throw new Error(`Unexpected step_exchange status ${status}`);
      return {done: true, bytes: out};
    },
    isJobCancelled(jobId) {
      const {status, out} = invoke(16, String(jobId));
      if (status !== 0) throw new Error(`Unexpected is_job_cancelled status ${status}`);
      return out.length > 0 && out[0] === 1;
    },
    reset() { api.client_reset(); },
  };
}

export function serve(core, request) {
  const start = performance.now();
  const bytes = core.run(6, request);
  return {bytes, serverMs: performance.now() - start};
}

export async function serveAsync(core, request, {stepDelayMs = 0} = {}) {
  const start = performance.now();
  const jobId = core.startExchange(request);
  while (true) {
    const step = core.stepExchange(jobId);
    if (step.done) return {bytes: step.bytes, serverMs: performance.now() - start};
    if (stepDelayMs <= 0) {
      await new Promise(resolve => setTimeout(resolve, 0));
    } else {
      let waited = 0;
      while (waited < stepDelayMs && !core.isJobCancelled?.(jobId)) {
        const slice = Math.min(10, stepDelayMs - waited);
        await new Promise(resolve => setTimeout(resolve, slice));
        waited += slice;
      }
    }
  }
}

export async function httpExchange(endpoint, bytes) {
  const url = new URL(endpoint);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) {
    throw new Error('Enter an HTTP(S) Quack endpoint');
  }
  if (url.pathname === '/') url.pathname = '/quack';
  const response = await fetch(url, {
    method: 'POST',
    redirect: 'error',
    credentials: 'omit',
    headers: {'Content-Type': 'application/vnd.duckdb', Accept: 'application/vnd.duckdb'},
    signal: AbortSignal.timeout(8000),
    body: bytes,
  });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  if (response.headers.get('content-type')?.split(';')[0].trim() !== 'application/vnd.duckdb') {
    throw new Error('Unexpected HTTP content type');
  }
  if (!response.body) throw new Error('Missing HTTP body');
  const reader = response.body.getReader();
  const chunks = [];
  let length = 0;
  try {
    while (true) {
      const {done, value} = await reader.read();
      if (done) break;
      length += value.length;
      if (length > limit) throw new Error('HTTP body exceeds byte budget');
      chunks.push(value);
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  const result = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.length;
  }
  return {bytes: result, serverMs: null};
}
