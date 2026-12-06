# quack.mbt

DuckDB Quack v3 protocol and SQL server in MoonBit. The codec, client, session state and `f4ah6o/duckdb/engine` integration build for JS, Wasm-GC and Native. Browser-local SQL uses the engine compiled into the selected target. The host adapters deliver the same binary messages over MessagePort, BroadcastChannel and HTTP.

The current scope is token handshake, inline and sequentially fetched query results, heartbeat, and disconnect. See [compatibility](COMPATIBILITY.md) for evidence and [protocol inventory](conformance/PROTOCOL.md) for the upstream references and message families. Upstream interoperability has its own executable gate.

## Two-tab demo

A Wasm-GC tab hosts the MoonBit SQL engine. A JS tab creates a table, inserts two rows, and reads the typed results over BroadcastChannel. The message inspector shows the Quack request and response sizes.

[![Two tabs running Quack SQL with a Wasm-GC server and a JS client](docs/quack-two-tabs.gif)](https://f4ah6o.github.io/quackwire.mbt/quack/)

[Open the live console](https://f4ah6o.github.io/quackwire.mbt/quack/)

## Run locally

Install MoonBit `1.0.0-rc1+3c0520448`, Node.js `24.22.3` and Python 3.

```sh
bash scripts/setup-workspace.sh
node scripts/build-browser.mjs
python3 -m http.server 4173 -d dist
```

Open http://127.0.0.1:4173/ in two tabs. In the first tab select **Two tabs · server** and start the database. In the second tab select **Two tabs · client**, use the same room, and connect. Set each target independently before connecting. Execute each SQL statement separately.

```sql
CREATE TABLE items(id INTEGER, name VARCHAR);
INSERT INTO items VALUES (1, 'duck');
SELECT * FROM items;
```

SharedWorker mode selects a separate server target and uses the local MessagePort mode when SharedWorker is unavailable. Browser-local modes use one database and separate bounded session records. Session settings and temporary objects require per-connection engine support and are refused. Browser rendering caps the display at 1,000 rows.

## Verification

```sh
for target in js wasm-gc native; do bash scripts/test-core.sh "$target"; done
npm ci
npx playwright install chromium
node tests/browser.mjs
moon build --target native src/native_cli
python3 scripts/oracle.py /path/to/duckdb-v2.0.1 \
  _build/native/debug/build/f4ah6o/quack/native_cli/native_cli.exe
```

The upstream harness runs DuckDB as both peer roles and saves HTTP request and response bodies in `test-results/oracle/`. The native executable accepts `QUACK_TOKEN` for its loopback server and client (`serve`, `query`, `query-ws`, `query-qmux`, and `bench`). Run `python3 scripts/report.py` to render the machine-readable ledger.

## Optional WebSocket & QMux transports

Optional WebSocket (`/quack/ws`) and QMux-over-WebSocket (`/quack/qmux`) transports carry unmodified Quack v3 wire bytes with QMux stream IDs kept independent from Quack `connection_id` and bounded credit/window flow control (`WINDOW_UPDATE`). Browser-local execution (`Local loopback`, `BroadcastChannel`, and `SharedWorker`) continues to require only a static origin with no WebSocket server.

Run the per-layer transport benchmarks (`Memory`, `HTTP`, `WebSocket`, `WebSocket+QMux` across scalar, columnar, and bounded backpressure workloads):

```sh
moon build --target native src/native_cli
node scripts/bench-transports.mjs
```

See [Transport Layer Benchmarks](docs/benchmarks.md) for the full measured byte-count, latency, and memory tables (e.g., scalar wire overhead drops from `246.95%` on HTTP to `4.88%` on WebSocket, and bounded 4 KiB-window QMux columnar streaming adds `1.82%` wire overhead at a flat `9.25 MiB` Peak RSS).

