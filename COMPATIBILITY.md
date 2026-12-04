# Compatibility

DuckDB `v2.0.1` at `8d78114e90a53823803660bf821f6073ac87da8c`. Quack v3 at `3bc63c01f80a13d57ca02a721dd13908c1d934c1`.

| Layer | Feature | Status | Verification direction | Limitation |
| --- | --- | --- | --- | --- |
| wire | binary serializer | verified | MoonBit native → DuckDB v2.0.1; DuckDB v2.0.1 → MoonBit native; Wire verifier ↔ DuckDB v2.0.1 and MoonBit native (ACK 15) | Real clients cover serializer fields for handshake, SELECT 42, multi-batch FETCH, CANCEL (12), and disconnect. ACK (15) upstream round trips are covered via Wire verifier and local MoonBit tests. |
| wire | v3 inline messages and flat vectors | verified | MoonBit native → DuckDB v2.0.1; DuckDB v2.0.1 → MoonBit native; Chromium JS and Wasm-GC → DuckDB v2.0.1 | The upstream round trips exercise INTEGER and typed INTEGER NULL. Other scalar layouts have MoonBit-only coverage. Dictionary/sequence, standalone SQLNULL, DECIMAL, INTERVAL and nested types are refused. |
| wire | unsupported message and type rejection | explicitly_refused | Pending | Unknown message, type metadata and vector kinds fail explicitly. |
| client | connection, inline SQL, heartbeat and disconnect | verified | MoonBit ↔ MoonBit; MoonBit native → DuckDB v2.0.1 | Heartbeat coverage is local. Stable client-ID reconnect and parallel request handling are outside this slice. |
| client/server | sequential and pipelined FETCH, retry before ACK, terminal count, ACK(15) and CANCEL | verified | MoonBit ↔ MoonBit; MoonBit native → DuckDB v2.0.1; DuckDB v2.0.1 → MoonBit native; Wire verifier ↔ DuckDB v2.0.1 and MoonBit native (W1/W2); Wire verifier → DuckDB v2.0.1 (in-flight W3) | Verified multi-batch INTEGER FETCH (sequential & parallel read-ahead, pre-ACK retry, terminal total+1/total+2, ACK(15)) and held-result CANCEL + reuse against DuckDB v2.0.1. Synchronized in-flight SQL interruption verified Wire verifier → DuckDB v2.0.1; MoonBit server in-flight SQL interruption is NOT RUN pending duckdb.mbt engine cancellation. Bounded materialized results on MoonBit server. |
| server | token and session lease | verified | MoonBit ↔ MoonBit | Simple token authentication and a bounded session map. No custom authorization or resume. |
| transport | MessagePort and BroadcastChannel | verified | Chromium / Firefox / WebKit: all four JS and Wasm-GC client/server pairs | Same origin, reliable exchange within the active lease. Reload requires a new session. |
| transport | SharedWorker database | verified | Chromium / Firefox / WebKit: JS and Wasm-GC clients on one JS worker | Each worker target hosts one shared database. |
| transport | native HTTP | verified | MoonBit native → DuckDB v2.0.1; DuckDB v2.0.1 → MoonBit native | Verified against the pinned executable for SELECT 42, multi-batch sequential/parallel INTEGER FETCH, and CANCEL. |
| transport | browser fetch | verified | Chromium JS and Wasm-GC → DuckDB v2.0.1 | Depends on server CORS and browser HTTPS policy. |
| transport | WebSocket and QMux | unimplemented | Pending | Both transports are optional. |
| sql | SELECT 42, table creation, insert, typed SELECT | verified | MoonBit ↔ MoonBit; MoonBit native → DuckDB v2.0.1; DuckDB v2.0.1 → MoonBit native | Upstream differential evidence covers SELECT 42 and the browser INTEGER NULL case. DDL and INSERT were tested in browser-local mode. |
| sql | session settings and temporary objects | explicitly_refused | Pending | Requires per-connection engine state. |
| sql | remote catalogs, ATTACH and transactions | unimplemented | Pending | Requires reusable engine scan and connection APIs. |
| end-to-end | both native upstream directions | verified | MoonBit native → DuckDB v2.0.1; DuckDB v2.0.1 → MoonBit native | Verified connection, SELECT 42, multi-batch INTEGER FETCH (20,000 rows MoonBit→DuckDB; 10,000 rows DuckDB→MoonBit seq & parallel), and held-result CANCEL against pinned DuckDB v2.0.1. MoonBit server in-flight SQL interruption remains NOT RUN pending duckdb.mbt engine cancellation. |
| end-to-end | browser JS and Wasm-GC to upstream | verified | Chromium JS → DuckDB v2.0.1; Chromium Wasm-GC → DuckDB v2.0.1 | Verified SELECT 42 and typed NULL over HTTP with CORS. |
