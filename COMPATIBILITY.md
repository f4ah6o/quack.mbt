# Compatibility

DuckDB `v2.0.1` at `8d78114e90a53823803660bf821f6073ac87da8c`. Quack v3 at `3bc63c01f80a13d57ca02a721dd13908c1d934c1`.

| Layer | Feature | Status | Verification direction | Limitation |
| --- | --- | --- | --- | --- |
| wire | binary serializer | implemented_unverified | MoonBit self-consistency | Upstream fixture exchange is a separate CI gate. |
| wire | v3 inline messages and flat vectors | implemented_unverified | MoonBit self-consistency | Scalar subset with typed NULL validity. Compressed dictionary/sequence, standalone SQLNULL, DECIMAL, INTERVAL and nested types are refused. |
| wire | unsupported message and type rejection | explicitly_refused | Pending | Unknown message, type metadata and vector kinds fail explicitly. |
| client | connection, inline SQL, heartbeat and disconnect | verified | MoonBit ↔ MoonBit | No FETCH, reconnect cache or cancellation. |
| server | token and session lease | verified | MoonBit ↔ MoonBit | Simple token authentication and a bounded session map. No custom authorization or resume. |
| transport | MessagePort and BroadcastChannel | verified | Chromium JS/JS; Chromium JS/Wasm-GC; Chromium Wasm-GC/JS; Chromium Wasm-GC/Wasm-GC | Same origin, reliable exchange within the active lease. Reload requires a new session. |
| transport | SharedWorker database | implemented_unverified | Pending | Each worker target hosts one shared database. |
| transport | native HTTP | verified | MoonBit ↔ MoonBit | No upstream interoperability claim. |
| transport | browser fetch | implemented_unverified | Pending | Depends on server CORS and browser HTTPS policy. |
| transport | WebSocket and QMux | unimplemented | Pending | Both transports are optional. |
| sql | SELECT 42, table creation, insert, typed SELECT | verified | MoonBit ↔ MoonBit | No matching upstream SQL differential run recorded. |
| sql | session settings and temporary objects | explicitly_refused | Pending | Requires per-connection engine state. |
| sql | remote catalogs, ATTACH and transactions | unimplemented | Pending | Requires reusable engine scan and connection APIs. |
| end-to-end | both native upstream directions | implemented_unverified | Pending | Requires the pinned executable and Quack extension. |
| end-to-end | browser JS and Wasm-GC to upstream | implemented_unverified | Pending | Requires real browser and upstream tests. |
