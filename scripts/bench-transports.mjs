import {execFileSync, spawn} from 'node:child_process';
import {existsSync} from 'node:fs';
import {createServer} from 'node:net';
import {resolve} from 'node:path';

const BIN = resolve('_build/native/debug/build/f4ah6o/quack/native_cli/native_cli.exe');
const TOKEN = 'quack-bench-token';

function pickFreePort() {
  return new Promise((resolvePort, reject) => {
    const srv = createServer();
    srv.listen(0, '127.0.0.1', () => {
      const {port} = srv.address();
      srv.close(() => resolvePort(port));
    });
    srv.on('error', reject);
  });
}

async function waitForServer(port, child) {
  for (let i = 0; i < 100; i++) {
    if (child.exitCode !== null) {
      throw new Error(`native_cli serve exited early with code ${child.exitCode}`);
    }
    try {
      const res = await fetch(`http://127.0.0.1:${port}/`);
      if (res.ok) return;
    } catch {
      // retry
    }
    await new Promise(r => setTimeout(r, 50));
  }
  throw new Error(`native_cli serve did not become ready on port ${port}`);
}

function runWithRss(args, env) {
  return new Promise((resolveRun, rejectRun) => {
    const pyWrapper = [
      '-c',
      'import resource, subprocess, sys; r = subprocess.run(sys.argv[1:]); ' +
        'rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss; ' +
        'kb = rss // 1024 if sys.platform == "darwin" else rss; ' +
        'print(f"MAXRSS:{kb}", file=sys.stderr); sys.exit(r.returncode)',
      BIN,
      ...args,
    ];
    const start = performance.now();
    const child = spawn('python3', pyWrapper, {env, stdio: ['ignore', 'pipe', 'pipe']});
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', d => { stdout += d.toString(); });
    child.stderr.on('data', d => { stderr += d.toString(); });
    child.on('error', rejectRun);
    child.on('close', code => {
      const wallMs = performance.now() - start;
      if (code !== 0) {
        rejectRun(new Error(`bench ${args.join(' ')} failed (${code}): ${stderr}`));
        return;
      }
      const match = stderr.match(/MAXRSS:(\d+)/);
      const maxRssKb = match ? Number(match[1]) : null;
      const jsonLine = stdout.trim().split('\n').pop();
      resolveRun({data: JSON.parse(jsonLine), wallMs, maxRssKb});
    });
  });
}

if (!existsSync(BIN) || process.argv.includes('--build')) {
  execFileSync('moon', ['build', '--target', 'native', 'src/native_cli'], {stdio: 'inherit'});
}

const port = await pickFreePort();
const address = `127.0.0.1:${port}`;
const env = {...process.env, QUACK_TOKEN: TOKEN};
const server = spawn(BIN, ['serve', address], {env, stdio: ['ignore', 'pipe', 'pipe']});

const workloads = [
  {name: 'scalar', iters: 50},
  {name: 'columnar', iters: 20},
  {name: 'backpressure', iters: 10},
];
const layers = [
  {id: 'memory', label: 'Memory'},
  {id: 'http', label: 'HTTP'},
  {id: 'ws', label: 'WebSocket'},
  {id: 'qmux', label: 'WebSocket+QMux'},
];

const results = [];

try {
  await waitForServer(port, server);
  for (const workload of workloads) {
    for (const layer of layers) {
      const {data, maxRssKb} = await runWithRss(
        ['bench', layer.id, workload.name, address, String(workload.iters)],
        env,
      );
      const payloadTotal = data.payload_tx + data.payload_rx;
      const wireTotal = data.wire_tx + data.wire_rx;
      const overheadPct = payloadTotal > 0 ? ((wireTotal - payloadTotal) / payloadTotal) * 100 : 0;
      const avgMs = data.elapsed_ms / data.iters;
      results.push({
        workload: workload.name,
        layer: layer.label,
        iters: data.iters,
        totalRows: data.total_rows,
        payloadBytes: payloadTotal,
        wireBytes: wireTotal,
        overheadPct: Number(overheadPct.toFixed(2)),
        elapsedMs: data.elapsed_ms,
        avgMs: Number(avgMs.toFixed(3)),
        maxRssKb,
        peakBufBytes: data.peak_buf,
        windowUpdates: data.window_updates,
        stalls: data.stalls,
      });
    }
  }
} finally {
  server.kill('SIGTERM');
}

if (process.argv.includes('--json')) {
  console.log(JSON.stringify(results, null, 2));
} else {
  console.log('| Workload | Layer | Iters | Quack Payload (B) | Wire Bytes (B) | Overhead (%) | Avg Latency (ms/op) | Peak RSS (MiB) | QMux Window Updates | QMux Peak Buf (B) |');
  console.log('| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |');
  for (const r of results) {
    const rss = r.maxRssKb !== null ? (r.maxRssKb / 1024).toFixed(2) : 'n/a';
    console.log(
      `| ${r.workload} | ${r.layer} | ${r.iters} | ${r.payloadBytes} | ${r.wireBytes} | ${r.overheadPct.toFixed(2)}% | ${r.avgMs.toFixed(3)} | ${rss} | ${r.windowUpdates} | ${r.peakBufBytes} |`,
    );
  }
}
