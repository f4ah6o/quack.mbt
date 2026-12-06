# Transport Layer Benchmarks

This document records measured transferred bytes, latency, and memory usage across all four Quack v3 transport layers:

- **Memory**: direct in-process `Server::exchange` (`src/transport/memory.mbt`)
- **HTTP**: HTTP/1.1 `POST /quack` (`src/native_http/http.mbt`)
- **WebSocket**: persistent RFC 6455 binary frames on `/quack/ws` (`src/transport/ws.mbt`, `src/native_http/ws.mbt`)
- **WebSocket+QMux**: QMux multiplexing + bounded credit/window flow control over `/quack/qmux` and `/quack/qmux-bounded` (`src/transport/qmux.mbt`, `src/native_http/ws.mbt`)

All layers transport unmodified Quack v3 wire bytes. QMux allocates stream IDs independently from Quack `connection_id` and enforces bounded per-stream credit windows (`WINDOW_UPDATE`) and endpoint buffer caps (`max_buffered_bytes`).

## Reproducing

```sh
moon build --target native src/native_cli
node scripts/bench-transports.mjs
```

Pass `--json` for machine-readable output.

## Workloads

1. **`scalar`** (50 iterations): `SELECT 42 AS answer`
2. **`columnar`** (20 iterations): `SELECT i FROM range(4096) AS t(i)` (`inline_rows=4096`, 32.9 KiB per response)
3. **`backpressure`** (10 iterations): `SELECT i FROM range(8192) AS t(i)` (`inline_rows=8192`, 65.7 KiB per response). For `WebSocket+QMux`, this targets `/quack/qmux-bounded` with `initial_window = 4096 B`, `max_frame_payload = 2048 B`, and `max_buffered_bytes = 262144 B`.

## Measured Results (Linux x86_64 loopback, MoonBit native)

| Workload | Layer | Iters | Quack Payload (B) | Wire Bytes (B) | Overhead (%) | Avg Latency (ms/op) | Peak RSS (MiB) | QMux Window Updates | QMux Peak Buf (B) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| scalar | Memory | 50 | 8200 | 8200 | 0.00% | 0.060 | 9.25 | 0 | 0 |
| scalar | HTTP | 50 | 8200 | 28450 | 246.95% | 0.680 | 9.25 | 0 | 0 |
| scalar | WebSocket | 50 | 8200 | 8600 | 4.88% | 0.440 | 9.25 | 0 | 0 |
| scalar | WebSocket+QMux | 50 | 8200 | 12029 | 46.70% | 0.480 | 9.25 | 104 | 98 |
| columnar | Memory | 20 | 659520 | 659520 | 0.00% | 2.400 | 9.25 | 0 | 0 |
| columnar | HTTP | 20 | 659520 | 667620 | 1.23% | 3.750 | 9.25 | 0 | 0 |
| columnar | WebSocket | 20 | 659520 | 659720 | 0.03% | 3.700 | 9.25 | 0 | 0 |
| columnar | WebSocket+QMux | 20 | 659520 | 662309 | 0.42% | 4.750 | 9.25 | 64 | 32871 |
| backpressure | Memory | 10 | 658080 | 658080 | 0.00% | 4.700 | 9.25 | 0 | 0 |
| backpressure | HTTP | 10 | 658080 | 662130 | 0.62% | 6.800 | 9.25 | 0 | 0 |
| backpressure | WebSocket | 10 | 658080 | 658240 | 0.02% | 6.800 | 9.25 | 0 | 0 |
| backpressure | WebSocket+QMux | 10 | 658080 | 670069 | 1.82% | 10.600 | 9.25 | 344 | 65703 |

## Key Observations

- **Byte preservation**: All four layers transfer the exact same Quack v3 payload byte count (`8,200 B` scalar, `659,520 B` columnar, `658,080 B` backpressure).
- **Small scalar transfers**: Persistent WebSocket cuts wire overhead from `246.95%` (HTTP/1.1 per-request headers) down to `4.88%` and lowers average latency from `0.680 ms/op` to `0.440 ms/op`.
- **Columnar transfers**: At 32.9 KiB per query, WebSocket adds `0.03%` framing overhead and WebSocket+QMux adds `0.42%` (12 B QMux frame headers + `WINDOW_UPDATE` control frames).
- **Bounded flow control**: Under a tight 4 KiB window and 2 KiB max frame payload (`backpressure`), QMux exchanges `344` `WINDOW_UPDATE` frames with `1.82%` wire overhead while keeping peak buffered memory strictly within the configured `262,144 B` budget (`65,703 B` peak) and flat `9.25 MiB` process RSS.
