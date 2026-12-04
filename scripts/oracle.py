"""Upstream differential oracle for Quack v3 against pinned DuckDB v2.0.1."""

from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import quack_wire as qw  # noqa: E402

TOKEN = "quack-oracle-token-0123456789"
MEDIA = qw.MEDIA_TYPE
EXPECTED_DUCKDB_SHA = "8d78114e90"
EXPECTED_QUACK_SHA = "3bc63c01f8"


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextmanager
def process(args: list[str], *, env: dict[str, str] | None = None, sql: str | None = None):
    with subprocess.Popen(
        args,
        stdin=subprocess.PIPE if sql is not None else subprocess.DEVNULL,
        env=env,
    ) as child:
        try:
            if sql is not None:
                assert child.stdin is not None
                child.stdin.write(sql.encode("utf-8"))
                child.stdin.flush()
            yield child
        finally:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def wait_for_endpoint(port: int, child: subprocess.Popen[Any]) -> None:
    for _ in range(200):
        if child.poll() is not None:
            raise RuntimeError(f"peer on {port} exited ({child.returncode})")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=0.5) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            time.sleep(0.05)
    raise TimeoutError(f"Quack peer on {port} did not start")


@contextmanager
def duckdb_server(duckdb_cli: str, setup_sql: str = ""):
    port = pick_free_port()
    script = f"LOAD quack;\n{setup_sql}\nCALL quack_serve('quack:127.0.0.1:{port}', token = '{TOKEN}');\n"
    with process([duckdb_cli, "-batch"], sql=script) as proc:
        wait_for_endpoint(port, proc)
        yield port, proc


@contextmanager
def moonbit_server(moonbit_cli: str, env: dict[str, str]):
    port = pick_free_port()
    with process([moonbit_cli, "serve", f"127.0.0.1:{port}"], env=env) as proc:
        wait_for_endpoint(port, proc)
        yield port, proc


@contextmanager
def recorder(peer_port: int, destination: Path):
    destination.mkdir(parents=True, exist_ok=True)
    for stale in list(destination.glob("*-request.bin")) + list(destination.glob("*-response.bin")):
        stale.unlink()
    trace_path = destination / "trace.json"
    if trace_path.exists():
        trace_path.unlink()
    lock = threading.Lock()
    next_seq = 0
    records_by_seq: dict[int, dict[str, Any]] = {}

    class Proxy(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:  # noqa: N802
            conn = http.client.HTTPConnection("127.0.0.1", peer_port, timeout=10.0)
            try:
                conn.request("GET", self.path)
                resp = conn.getresponse()
                reply = resp.read()
                status = resp.status
                ctype = resp.getheader("Content-Type", "text/plain")
            finally:
                conn.close()
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def do_POST(self) -> None:  # noqa: N802
            nonlocal next_seq
            if "Content-Length" in self.headers:
                length = int(self.headers["Content-Length"])
                body = self.rfile.read(length)
            elif self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                chunks = []
                while True:
                    line = self.rfile.readline().strip()
                    chunk_len = int(line.split(b";", 1)[0], 16)
                    if chunk_len == 0:
                        self.rfile.readline()
                        break
                    chunks.append(self.rfile.read(chunk_len))
                    self.rfile.readline()
                body = b"".join(chunks)
            else:
                body = b""

            with lock:
                next_seq += 1
                seq = next_seq
            (destination / f"{seq:02d}-request.bin").write_bytes(body)

            status = 502
            media = "text/plain"
            reply = b""
            transport_error: str | None = None
            conn = http.client.HTTPConnection("127.0.0.1", peer_port, timeout=30.0)
            try:
                conn.request(
                    "POST",
                    self.path,
                    body=body,
                    headers={"Content-Type": self.headers.get("Content-Type", MEDIA), "Accept": MEDIA},
                )
                resp = conn.getresponse()
                reply = resp.read()
                status = resp.status
                media = resp.getheader("Content-Type", MEDIA)
            except Exception as exc:  # noqa: BLE001
                transport_error = f"{type(exc).__name__}: {exc}"
                reply = transport_error.encode("utf-8")
            finally:
                conn.close()

            (destination / f"{seq:02d}-response.bin").write_bytes(reply)
            record = qw.decode_trace_record(body, reply, status, seq=seq)
            if transport_error is not None:
                record["transport_error"] = transport_error
            with lock:
                records_by_seq[seq] = record

            self.send_response(status)
            self.send_header("Content-Type", media)
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as proxy:
        proxy.daemon_threads = True
        worker = threading.Thread(target=proxy.serve_forever, daemon=True)
        worker.start()
        ordered: list[dict[str, Any]] = []
        try:
            yield proxy.server_port, ordered
        finally:
            proxy.shutdown()
            worker.join(timeout=5)
            with lock:
                ordered.extend(records_by_seq[k] for k in sorted(records_by_seq))
            (destination / "trace.json").write_text(json.dumps(ordered, indent=2) + "\n", encoding="utf-8")


def run(cli: str, sql: str, *, timeout: int = 60) -> str:
    # Always pass stdin=DEVNULL so macOS DuckDB CLI does not hang probing terminal colors.
    proc = subprocess.run(
        [cli, "-batch", "-noheader", "-list", "-c", sql],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"DuckDB CLI exited {proc.returncode}: "
            f"stderr={proc.stderr.strip()!r} stdout={proc.stdout.strip()!r}"
        )
    return proc.stdout.strip()


# ---------------------------------------------------------------------------
# MoonBit @debug.to_string parser
# ---------------------------------------------------------------------------


def _tokenize_debug(text: str) -> list[tuple[str, Any]]:
    tokens: list[tuple[str, Any]] = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
            continue
        if ch in "{}[]():,":
            tokens.append((ch, ch))
            i += 1
            continue
        if ch == '"':
            i += 1
            chars: list[str] = []
            while i < n and text[i] != '"':
                if text[i] == "\\":
                    i += 1
                    if i >= n:
                        raise ValueError("unterminated string escape")
                    esc = text[i]
                    escapes = {"n": "\n", "r": "\r", "t": "\t", "\\": "\\", '"': '"'}
                    chars.append(escapes.get(esc, esc))
                    i += 1
                else:
                    chars.append(text[i])
                    i += 1
            if i >= n or text[i] != '"':
                raise ValueError("unterminated string literal")
            i += 1
            tokens.append(("STR", "".join(chars)))
            continue
        if ch == "-" or ch.isdigit():
            start = i
            if ch == "-":
                i += 1
            while i < n and text[i].isdigit():
                i += 1
            tokens.append(("INT", int(text[start:i])))
            continue
        if ch.isalpha() or ch == "_":
            start = i
            while i < n and (text[i].isalnum() or text[i] == "_"):
                i += 1
            tokens.append(("IDENT", text[start:i]))
            continue
        raise ValueError(f"unexpected character {ch!r} at offset {i}")
    return tokens


class _DebugParser:
    def __init__(self, tokens: list[tuple[str, Any]]) -> None:
        self.tokens = tokens
        self.pos = 0

    def peek(self) -> tuple[str, Any] | None:
        return self.tokens[self.pos] if self.pos < len(self.tokens) else None

    def next(self) -> tuple[str, Any]:
        tok = self.peek()
        if tok is None:
            raise ValueError("unexpected end of debug output")
        self.pos += 1
        return tok

    def expect(self, kind: str) -> Any:
        tok = self.next()
        if tok[0] != kind:
            raise ValueError(f"expected {kind}, got {tok}")
        return tok[1]

    def parse_value(self) -> Any:
        tok = self.peek()
        if tok is None:
            raise ValueError("unexpected EOF")
        kind, val = tok
        if kind == "{":
            return self.parse_struct()
        if kind == "[":
            return self.parse_list()
        if kind == "STR":
            self.pos += 1
            return val
        if kind == "INT":
            self.pos += 1
            return val
        if kind == "IDENT":
            self.pos += 1
            nxt = self.peek()
            if nxt is not None and nxt[0] == "(":
                self.pos += 1
                args: list[Any] = []
                while True:
                    p = self.peek()
                    if p is None:
                        raise ValueError("unterminated constructor call")
                    if p[0] == ")":
                        self.pos += 1
                        break
                    args.append(self.parse_value())
                    p = self.peek()
                    if p is not None and p[0] == ",":
                        self.pos += 1
                return ("ctor", val, args)
            if val == "true":
                return True
            if val == "false":
                return False
            return val
        raise ValueError(f"unexpected token {tok}")

    def parse_struct(self) -> dict[str, Any]:
        self.expect("{")
        out: dict[str, Any] = {}
        while True:
            p = self.peek()
            if p is None:
                raise ValueError("unterminated struct")
            if p[0] == "}":
                self.pos += 1
                return out
            key = self.expect("IDENT")
            self.expect(":")
            out[key] = self.parse_value()
            p = self.peek()
            if p is not None and p[0] == ",":
                self.pos += 1
        return out

    def parse_list(self) -> list[Any]:
        self.expect("[")
        out: list[Any] = []
        while True:
            p = self.peek()
            if p is None:
                raise ValueError("unterminated list")
            if p[0] == "]":
                self.pos += 1
                return out
            out.append(self.parse_value())
            p = self.peek()
            if p is not None and p[0] == ",":
                self.pos += 1
        return out


def parse_moonbit_query_result(text: str) -> dict[str, Any]:
    tokens = _tokenize_debug(text)
    parser = _DebugParser(tokens)
    obj = parser.parse_value()
    if parser.pos != len(tokens) or not isinstance(obj, dict):
        raise ValueError("expected a single QueryResult struct")
    return obj


def parse_all_moonbit_structs(text: str) -> list[dict[str, Any]]:
    tokens = _tokenize_debug(text)
    parser = _DebugParser(tokens)
    results: list[dict[str, Any]] = []
    while parser.pos < len(tokens):
        tok = parser.peek()
        if tok is not None and tok[0] == "{":
            obj = parser.parse_struct()
            if "types" in obj and "names" in obj and "chunks" in obj and "more" in obj:
                results.append(obj)
        else:
            parser.next()
    return results


def extract_integer_column(parsed: dict[str, Any], expected_name: str) -> list[int]:
    assert parsed.get("names") == [expected_name], f"unexpected names: {parsed.get('names')}"
    assert parsed.get("types") == ["Integer"], f"unexpected types: {parsed.get('types')}"
    assert parsed.get("more") is False, f"unexpected more flag: {parsed.get('more')}"
    values: list[int] = []
    for chunk in parsed["chunks"]:
        rows = chunk["rows"]
        cols = chunk["columns"]
        assert len(cols) == 1, f"expected 1 column, got {len(cols)}"
        col = cols[0]
        assert len(col) == rows, f"chunk row count mismatch: {len(col)} != {rows}"
        for item in col:
            if not (isinstance(item, tuple) and item[0] == "ctor" and item[1] == "Signed" and len(item[2]) == 1):
                raise AssertionError(f"expected Signed(int), got {item!r}")
            values.append(int(item[2][0]))
    return values


# ---------------------------------------------------------------------------
# Trace verification helpers
# ---------------------------------------------------------------------------


def check_basic_exchange(records: list[dict[str, Any]]) -> None:
    assert all(r.get("http") == 200 for r in records), records
    assert all("decode_error" not in r for r in records), records
    pairs = {(r["request_tag"], r["response_tag"]) for r in records}
    assert {(1, 2), (3, 4)} <= pairs, records


def verify_multibatch_fetch_trace(
    records: list[dict[str, Any]],
    *,
    expected_data_batches: int | None = None,
    require_ordered_indices: bool = True,
) -> dict[str, Any]:
    assert records, "empty trace"
    assert all(r.get("http") == 200 for r in records), records
    assert all("decode_error" not in r for r in records), records
    errors = [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE]
    assert not errors, f"unexpected error responses: {errors}"

    prepares = [r for r in records if r["request_tag"] == qw.MSG_PREPARE_REQUEST and r["response_tag"] == qw.MSG_PREPARE_RESPONSE]
    assert len(prepares) >= 1, records
    prep = prepares[-1]
    assert prep["needs_more_fetch"] is True, f"expected PREPARE more=True: {prep}"
    prep_idx = records.index(prep)

    fetches = [
        r
        for r in records[prep_idx + 1 :]
        if r["request_tag"] == qw.MSG_FETCH_REQUEST and r["response_tag"] == qw.MSG_FETCH_RESPONSE
    ]
    data_fetches = [r for r in fetches if (r["chunk_count"] or 0) > 0]
    term_fetches = [r for r in fetches if r["chunk_count"] == 0]

    assert len(data_fetches) >= 2, f"expected >= 2 data-bearing FETCH replies, got {len(data_fetches)}: {fetches}"
    if expected_data_batches is not None:
        assert len(data_fetches) == expected_data_batches, (
            f"expected {expected_data_batches} data-bearing FETCH replies, got {len(data_fetches)}"
        )

    n = len(data_fetches)
    batch_indices = [r["batch_index"] for r in data_fetches]
    if require_ordered_indices:
        assert batch_indices == list(range(1, n + 1)), f"expected dense batch indices 1..{n}, got {batch_indices}"
    else:
        assert sorted(batch_indices) == list(range(1, n + 1)), f"expected batch indices covering 1..{n}, got {batch_indices}"

    assert len(term_fetches) >= 1, f"missing terminal FETCH reply: {fetches}"
    for term in term_fetches:
        assert term["batch_index"] is None, f"terminal FETCH must have batch_index=None: {term}"
        assert term["total_batches"] == n, f"terminal total_batches={term['total_batches']} != {n}: {term}"

    return {
        "prepare_inline_rows": prep["row_count"],
        "data_fetch_count": n,
        "terminal_fetch_count": len(term_fetches),
        "batch_indices": batch_indices,
        "total_batches": n,
    }


# ---------------------------------------------------------------------------
# Scenario implementations
# ---------------------------------------------------------------------------


@dataclass
class ScenarioResult:
    id: str
    client_kind: str
    direction: str
    status: str
    trace_dir: str | None = None
    reason: str | None = None
    details: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": self.id,
            "client_kind": self.client_kind,
            "direction": self.direction,
            "status": self.status,
        }
        if self.trace_dir is not None:
            out["trace_dir"] = self.trace_dir
        if self.reason is not None:
            out["reason"] = self.reason
        if self.details is not None:
            out["details"] = self.details
        return out


def run_scenario(
    results: list[ScenarioResult],
    *,
    scenario_id: str,
    client_kind: str,
    direction: str,
    trace_dir: str | None,
    fn: Callable[[dict[str, Any]], dict[str, Any]],
) -> None:
    details: dict[str, Any] = {}
    try:
        returned = fn(details)
        if returned is not details:
            details.update(returned)
        res = ScenarioResult(
            id=scenario_id,
            client_kind=client_kind,
            direction=direction,
            status="pass",
            trace_dir=trace_dir,
            details=details,
        )
        print(f"[PASS] {scenario_id} ({client_kind})", flush=True)
    except Exception as exc:  # noqa: BLE001
        res = ScenarioResult(
            id=scenario_id,
            client_kind=client_kind,
            direction=direction,
            status="fail",
            trace_dir=trace_dir,
            reason=f"{type(exc).__name__}: {exc}",
            details=details or None,
        )
        print(f"[FAIL] {scenario_id} ({client_kind}): {res.reason}", flush=True)
    results.append(res)


def scenario_moonbit_to_duckdb_regression(duckdb_cli: str, moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    with duckdb_server(duckdb_cli) as (peer_port, _):
        with recorder(peer_port, out_dir / "moonbit-to-duckdb") as (port, records):
            output = subprocess.check_output(
                [moonbit_cli, "query", f"http://127.0.0.1:{port}", "SELECT 42 AS answer"],
                stdin=subprocess.DEVNULL,
                text=True,
                timeout=30,
                env=env,
            )
            parsed = parse_moonbit_query_result(output)
            vals = extract_integer_column(parsed, "answer")
            assert vals == [42], vals
        check_basic_exchange(records)
        return {"rows": 1, "values": vals, "wire_exchanges": len(records)}


def scenario_moonbit_to_duckdb_fetch(duckdb_cli: str, moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    setup_sql = "SET GLOBAL quack_prepare_inline_rows = 1;\nSET GLOBAL quack_target_batch_bytes = 16384;"
    sql = "SELECT CAST(i AS INTEGER) AS n FROM range(20000) AS t(i) ORDER BY n"
    with duckdb_server(duckdb_cli, setup_sql=setup_sql) as (peer_port, _):
        with recorder(peer_port, out_dir / "moonbit-to-duckdb-fetch") as (port, records):
            output = subprocess.check_output(
                [moonbit_cli, "query", f"http://127.0.0.1:{port}", sql],
                stdin=subprocess.DEVNULL,
                text=True,
                timeout=60,
                env=env,
            )
            parsed = parse_moonbit_query_result(output)
            vals = extract_integer_column(parsed, "n")
            assert len(vals) == 20000, f"expected 20000 rows, got {len(vals)}"
            assert vals == list(range(20000)), "row values out of order, missing, or duplicated"
        trace_info = verify_multibatch_fetch_trace(records, require_ordered_indices=True)
        return {"rows": len(vals), **trace_info}


def scenario_moonbit_to_duckdb_cancel(duckdb_cli: str, moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    setup_sql = "SET GLOBAL quack_prepare_inline_rows = 1;\nSET GLOBAL quack_target_batch_bytes = 16384;"
    first_sql = "SELECT CAST(i AS INTEGER) AS n FROM range(20000) AS t(i) ORDER BY n"
    followup_sql = "SELECT 43 AS answer"
    with duckdb_server(duckdb_cli, setup_sql=setup_sql) as (peer_port, _):
        with recorder(peer_port, out_dir / "moonbit-to-duckdb-cancel") as (port, records):
            proc = subprocess.run(
                [moonbit_cli, "query-cancel", f"http://127.0.0.1:{port}", first_sql, followup_sql],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=30,
                env=env,
                check=False,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"native_cli query-cancel exited {proc.returncode}: "
                    f"stdout={proc.stdout.strip()!r} stderr={proc.stderr.strip()!r}"
                )
            structs = parse_all_moonbit_structs(proc.stdout)
            assert structs, f"no QueryResult found in query-cancel stdout: {proc.stdout!r}"
            vals = extract_integer_column(structs[-1], "answer")
            assert vals == [43], vals

        assert all(r.get("http") == 200 for r in records), records
        assert all("decode_error" not in r for r in records), records
        errors = [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE]
        assert not errors, f"unexpected errors in query-cancel trace: {errors}"

        connects = [r for r in records if r["request_tag"] == qw.MSG_CONNECTION_REQUEST and r["response_tag"] == qw.MSG_CONNECTION_RESPONSE]
        prepares = [r for r in records if r["request_tag"] == qw.MSG_PREPARE_REQUEST and r["response_tag"] == qw.MSG_PREPARE_RESPONSE]
        cancels = [r for r in records if r["request_tag"] == qw.MSG_CANCEL_REQUEST and r["response_tag"] == qw.MSG_SUCCESS_RESPONSE]
        disconnects = [r for r in records if r["request_tag"] == qw.MSG_DISCONNECT_MESSAGE and r["response_tag"] == qw.MSG_SUCCESS_RESPONSE]

        assert len(connects) == 1, connects
        assert len(prepares) == 2, f"expected 2 PREPARE exchanges, got {len(prepares)}: {prepares}"
        assert len(cancels) >= 1, f"expected CANCEL (12->10), got {records}"
        assert len(disconnects) == 1, disconnects

        conn_id = connects[0]["connection_id"]
        assert all(r["connection_id"] == conn_id for r in prepares + cancels + disconnects), "not on same connection_id"
        idx_p1 = records.index(prepares[0])
        idx_can = records.index(cancels[0])
        idx_p2 = records.index(prepares[1])
        assert idx_p1 < idx_can < idx_p2, "expected PREPARE(1) -> CANCEL -> PREPARE(2) ordering"
        assert prepares[0]["needs_more_fetch"] is True, f"first query should leave more=True to cancel: {prepares[0]}"
        assert cancels[0]["query_uuid"] in (prepares[0]["query_uuid"], qw.QUERY_ID_ZERO.to_dict())
        # Upstream DuckDB may report needs_more_fetch=True on a 1-row query if DriveQuery
        # has not yet called Finish() when PREPARE drains batch 1; if so, one terminal FETCH follows.
        if prepares[1]["needs_more_fetch"]:
            followup_fetches = [
                r
                for r in records[idx_p2 + 1 :]
                if r["request_tag"] == qw.MSG_FETCH_REQUEST and r["response_tag"] == qw.MSG_FETCH_RESPONSE
            ]
            assert any(r["chunk_count"] == 0 and r["total_batches"] == 0 for r in followup_fetches), followup_fetches

        term_fetches = [
            r
            for r in records[idx_p1:idx_can]
            if r["request_tag"] == qw.MSG_FETCH_REQUEST and r["response_tag"] == qw.MSG_FETCH_RESPONSE and r["chunk_count"] == 0
        ]
        assert not term_fetches, "query-cancel drained the entire first result before cancelling"
        return {"followup_values": vals, "wire_exchanges": len(records)}


def scenario_browser_http(duckdb_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    with duckdb_server(duckdb_cli) as (port, _):
        browser = subprocess.check_output(
            ["node", "tests/browser.mjs"],
            stdin=subprocess.DEVNULL,
            text=True,
            timeout=150,
            env={**env, "QUACK_TOKEN": TOKEN, "QUACK_HTTP_ENDPOINT": f"http://127.0.0.1:{port}/quack"},
        )
        (out_dir / "browser-http.jsonl").write_text(browser, encoding="utf-8")
        print(browser, end="", flush=True)
        rows = [json.loads(line) for line in browser.strip().splitlines() if line.strip()]
        assert len(rows) == 2 and all(r.get("result") == "PASS" for r in rows), rows
        return {"targets": [r.get("target") for r in rows]}


def scenario_duckdb_to_moonbit_regression(duckdb_cli: str, moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / "duckdb-to-moonbit") as (port, records):
            result = run(
                duckdb_cli,
                f"""
                LOAD quack;
                SELECT answer, typeof(answer)
                  FROM quack_query('quack:127.0.0.1:{port}', 'SELECT 42 AS answer', token = '{TOKEN}');
                """,
            )
            assert result == "42|INTEGER", result
        check_basic_exchange(records)
        return {"output": result, "wire_exchanges": len(records)}


def scenario_duckdb_to_moonbit_fetch(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
    *,
    subdir: str,
    async_threads: int,
    read_ahead: int,
) -> dict[str, Any]:
    remote_sql = "SELECT CAST(i AS INTEGER) AS n FROM range(10000) AS t(i) ORDER BY n"
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / subdir) as (port, records):
            result = run(
                duckdb_cli,
                f"""
                LOAD quack;
                SET async_threads = {async_threads};
                SET quack_fetch_read_ahead = {read_ahead};
                SELECT n, typeof(n)
                  FROM quack_query('quack:127.0.0.1:{port}', '{remote_sql}', token = '{TOKEN}');
                """,
            )
            lines = result.splitlines() if result else []
            assert len(lines) == 10000, f"expected 10000 rows, got {len(lines)}"
            expected = [f"{i}|INTEGER" for i in range(10000)]
            assert lines == expected, "DuckDB received missing, duplicated, mistyped, or misordered rows"
        trace_info = verify_multibatch_fetch_trace(
            records,
            expected_data_batches=4,
            require_ordered_indices=(async_threads == 0 and read_ahead == 1),
        )
        return {"rows": len(lines), "async_threads": async_threads, "quack_fetch_read_ahead": read_ahead, **trace_info}


# ---------------------------------------------------------------------------
# Wire verifier scenarios (W1, W2, W3)
# ---------------------------------------------------------------------------


def _run_wire_w1(port: int, details: dict[str, Any], *, is_upstream: bool) -> dict[str, Any]:
    client = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
    failures: list[str] = []

    conn = client.connect(TOKEN)
    assert isinstance(conn.response.body, qw.Connected), conn.response.body
    assert conn.response.body.protocol == 3

    sql = "SELECT CAST(i AS INTEGER) AS n FROM range(6000) AS t(i) ORDER BY n"
    prep = client.prepare(sql, inline_rows=0)
    assert isinstance(prep.response.body, qw.Prepared), f"PREPARE failed: {prep.response.body}"
    pbody = prep.response.body
    assert pbody.names == ["n"], pbody.names
    assert pbody.types == [qw.TYPE_INTEGER], pbody.types
    assert pbody.more is True, "expected needs_more_fetch=True with inline_rows=0"
    assert pbody.chunks == [], f"expected no inline chunks when inline_rows=0, got {len(pbody.chunks)}"
    qid = pbody.query_uuid

    # FETCH(1, ack=0)
    f1 = client.fetch(qid, 1, 0)
    if not isinstance(f1.response.body, qw.Fetched):
        failures.append(f"FETCH(1, ack=0) returned {f1.response.body!r}")
        client.disconnect()
        raise AssertionError("; ".join(failures))
    b1 = f1.response.body
    assert b1.batch_index == 1 and b1.chunk_count > 0 and b1.total_batches is None, b1
    b1_rows = [v for ch in b1.chunks for v in ch.columns[0]]

    # Pre-ACK retry: FETCH(1, ack=0)
    f1_retry = client.fetch(qid, 1, 0)
    if not isinstance(f1_retry.response.body, qw.Fetched):
        failures.append(f"retry FETCH(1, ack=0) returned {f1_retry.response.body!r}")
    else:
        b1r = f1_retry.response.body
        b1r_rows = [v for ch in b1r.chunks for v in ch.columns[0]]
        if b1r.batch_index != 1 or b1r_rows != b1_rows:
            failures.append("retry FETCH(1, ack=0) returned different batch_index or rows")
        details["retry_byte_identical"] = f1_retry.response_bytes == f1.response_bytes

    # FETCH(2, ack=1)
    f2 = client.fetch(qid, 2, 1)
    if not isinstance(f2.response.body, qw.Fetched):
        failures.append(f"FETCH(2, ack=1) returned {f2.response.body!r}")
        client.disconnect()
        raise AssertionError("; ".join(failures))
    b2 = f2.response.body
    assert b2.batch_index == 2 and b2.chunk_count > 0 and b2.total_batches is None, b2
    b2_rows = [v for ch in b2.chunks for v in ch.columns[0]]

    # Probe post-ACK FETCH(1, ack=1): must never re-serve data chunks after ACK(1).
    post_ack = client.fetch(qid, 1, 1, timeout=10.0)
    post_ack_record: dict[str, Any] = {
        "response_tag": post_ack.response.tag,
        "raw_hex": post_ack.response_bytes.hex(),
    }
    if isinstance(post_ack.response.body, qw.Fetched):
        post_ack_record["chunk_count"] = post_ack.response.body.chunk_count
        post_ack_record["batch_index"] = post_ack.response.body.batch_index
        post_ack_record["total_batches"] = post_ack.response.body.total_batches
        if post_ack.response.body.chunk_count > 0:
            failures.append(f"post-ACK FETCH(1, ack=1) illegally re-served data chunks: {post_ack.response.body!r}")
        if not is_upstream:
            failures.append(f"MoonBit post-ACK FETCH(1, ack=1) expected RemoteError, got {post_ack.response.body!r}")
        elif post_ack.response.body.batch_index is not None:
            failures.append(f"DuckDB post-ACK FETCH(1, ack=1) expected batch_index=None, got {post_ack.response.body!r}")
    elif isinstance(post_ack.response.body, qw.RemoteError):
        post_ack_record["kind"] = post_ack.response.body.kind
        post_ack_record["message"] = post_ack.response.body.message
        if is_upstream:
            failures.append(f"DuckDB post-ACK FETCH(1, ack=1) returned unexpected error: {post_ack.response.body!r}")
        elif post_ack.response.body.kind != "Invalid Input" or "acknowledged" not in post_ack.response.body.message.lower():
            failures.append(f"MoonBit post-ACK FETCH(1, ack=1) unexpected error: {post_ack.response.body!r}")
    else:
        failures.append(f"post-ACK FETCH(1, ack=1) returned unexpected body: {post_ack.response.body!r}")
    details["post_ack_fetch_1"] = post_ack_record

    # Drain remaining batches 3..total, reaching FETCH(total+1, ack=total)
    all_rows = list(b1_rows) + list(b2_rows)
    idx = 3
    total: int | None = None
    while True:
        fx = client.fetch(qid, idx, idx - 1)
        if not isinstance(fx.response.body, qw.Fetched):
            failures.append(f"FETCH({idx}, ack={idx - 1}) returned {fx.response.body!r}")
            break
        fb = fx.response.body
        if fb.chunk_count == 0:
            total = idx - 1
            if fb.batch_index is not None or fb.total_batches != total:
                failures.append(
                    f"terminal FETCH({idx}, ack={idx - 1}) expected batch_index=None, total_batches={total}; got {fb!r}"
                )
            break
        if fb.batch_index != idx or fb.total_batches is not None:
            failures.append(f"FETCH({idx}) unexpected metadata {fb!r}")
        for ch in fb.chunks:
            assert ch.types == [qw.TYPE_INTEGER], ch.types
            all_rows.extend(ch.columns[0])
        idx += 1

    if total is not None:
        details["total_batches"] = total
        if total < 3:
            failures.append(f"expected >= 3 batches for 6000 rows, got {total}")
        if is_upstream and isinstance(post_ack.response.body, qw.Fetched):
            if post_ack.response.body.total_batches != total:
                failures.append(
                    f"DuckDB post-ACK FETCH(1, ack=1) total_batches={post_ack.response.body.total_batches} != {total}"
                )
        # Second terminal probe FETCH(total+2, ack=total)
        ft2 = client.fetch(qid, total + 2, total)
        if not isinstance(ft2.response.body, qw.Fetched):
            failures.append(f"FETCH(total+2={total + 2}, ack={total}) returned {ft2.response.body!r}")
        else:
            ft2b = ft2.response.body
            if ft2b.chunk_count != 0 or ft2b.batch_index is not None or ft2b.total_batches != total:
                failures.append(f"FETCH(total+2) expected terminal total_batches={total}, got {ft2b!r}")

    if len(all_rows) != 6000 or all_rows != list(range(6000)):
        failures.append(f"concatenated rows mismatch: count={len(all_rows)}")
    details["rows"] = len(all_rows)

    # Ack(15)
    ack_ex = client.ack(qid)
    if not isinstance(ack_ex.response.body, qw.Success):
        failures.append(f"ACK(15) returned {ack_ex.response.body!r}")
    details["ack_15_tag"] = ack_ex.response.tag

    # Exercise Constant/Flat vector decoding on 2048 rows of constant INTEGER 42
    const_prep = client.prepare("SELECT CAST(42 AS INTEGER) AS c FROM range(2048)")
    if not isinstance(const_prep.response.body, qw.Prepared):
        failures.append(f"constant vector PREPARE failed: {const_prep.response.body!r}")
    else:
        const_vals = [v for ch in const_prep.response.body.chunks for v in ch.columns[0]]
        if const_vals != [42] * 2048:
            failures.append(f"constant vector row mismatch: len={len(const_vals)}")
        details["constant_probe_rows"] = len(const_vals)

    disc = client.disconnect()
    if not isinstance(disc.response.body, qw.Success):
        failures.append(f"DISCONNECT returned {disc.response.body!r}")

    assert not failures, " | ".join(failures)
    details["peer"] = "duckdb" if is_upstream else "moonbit"
    return details


def _run_wire_w2(port: int) -> dict[str, Any]:
    client = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
    failures: list[str] = []

    conn = client.connect(TOKEN)
    assert isinstance(conn.response.body, qw.Connected), conn.response.body

    # Held-result CANCEL
    prep1 = client.prepare("SELECT CAST(i AS INTEGER) AS n FROM range(6000) AS t(i) ORDER BY n", inline_rows=0)
    assert isinstance(prep1.response.body, qw.Prepared) and prep1.response.body.more, prep1.response.body
    u1 = prep1.response.body.query_uuid
    f1 = client.fetch(u1, 1, 0)
    assert isinstance(f1.response.body, qw.Fetched) and f1.response.body.chunk_count > 0, f1.response.body

    wrong_cancel = client.cancel(qw.QueryId(0, 999999))
    if not isinstance(wrong_cancel.response.body, qw.RemoteError):
        failures.append(f"wrong-UUID CANCEL expected ERROR(100), got {wrong_cancel.response.body!r}")

    # Verify wrong-UUID CANCEL left the active stream intact (pre-ACK batch 1 still fetchable).
    f1_intact = client.fetch(u1, 1, 0)
    if (
        not isinstance(f1_intact.response.body, qw.Fetched)
        or f1_intact.response.body.batch_index != 1
        or f1_intact.response_bytes != f1.response_bytes
    ):
        failures.append(f"stream did not remain intact after wrong-UUID CANCEL: {f1_intact.response.body!r}")

    cancel1 = client.cancel(u1)
    if not isinstance(cancel1.response.body, qw.Success):
        failures.append(f"CANCEL(U1) expected SUCCESS(10), got {cancel1.response.body!r}")

    after_cancel = client.fetch(u1, 2, 1)
    if not isinstance(after_cancel.response.body, qw.RemoteError):
        failures.append(f"FETCH after CANCEL(U1) expected ERROR(100), got {after_cancel.response.body!r}")
    else:
        err = after_cancel.response.body
        if "interrupt" not in err.kind.lower() and "interrupt" not in err.message.lower():
            failures.append(
                f"FETCH after CANCEL(U1) expected Interrupt/Interrupted error, got kind={err.kind!r}, message={err.message!r}"
            )

    reuse1 = client.prepare("SELECT 43 AS answer")
    if not isinstance(reuse1.response.body, qw.Prepared) or reuse1.response.body.chunks[0].columns != [[43]]:
        failures.append(f"SELECT 43 reuse failed: {reuse1.response.body!r}")

    # Wildcard CANCEL({0,0})
    prep2 = client.prepare("SELECT CAST(i AS INTEGER) AS n FROM range(6000) AS t(i) ORDER BY n", inline_rows=0)
    assert isinstance(prep2.response.body, qw.Prepared) and prep2.response.body.more, prep2.response.body
    u2 = prep2.response.body.query_uuid
    f2 = client.fetch(u2, 1, 0)
    assert isinstance(f2.response.body, qw.Fetched) and f2.response.body.chunk_count > 0, f2.response.body

    wild_cancel = client.cancel(qw.QUERY_ID_ZERO)
    if not isinstance(wild_cancel.response.body, qw.Success):
        failures.append(f"wildcard CANCEL({{0,0}}) expected SUCCESS(10), got {wild_cancel.response.body!r}")

    after_wild = client.fetch(u2, 2, 1)
    if not isinstance(after_wild.response.body, qw.RemoteError):
        failures.append(f"FETCH after wildcard CANCEL expected ERROR(100), got {after_wild.response.body!r}")
    else:
        err2 = after_wild.response.body
        if "interrupt" not in err2.kind.lower() and "interrupt" not in err2.message.lower():
            failures.append(
                f"FETCH after wildcard CANCEL expected Interrupt/Interrupted error, got kind={err2.kind!r}, message={err2.message!r}"
            )

    reuse2 = client.prepare("SELECT 44 AS answer")
    if not isinstance(reuse2.response.body, qw.Prepared) or reuse2.response.body.chunks[0].columns != [[44]]:
        failures.append(f"SELECT 44 reuse after wildcard cancel failed: {reuse2.response.body!r}")

    disc = client.disconnect()
    if not isinstance(disc.response.body, qw.Success):
        failures.append(f"DISCONNECT failed: {disc.response.body!r}")

    assert not failures, " | ".join(failures)
    return {"reuse_values": [43, 44]}


def _check_wire_trace(records: list[dict[str, Any]]) -> None:
    assert records, "empty trace"
    assert all(r.get("http") == 200 and "decode_error" not in r for r in records), records


def scenario_wire_to_duckdb_w1(duckdb_cli: str, out_dir: Path, details: dict[str, Any]) -> dict[str, Any]:
    setup_sql = "SET GLOBAL quack_target_batch_bytes = 8192;"
    with duckdb_server(duckdb_cli, setup_sql=setup_sql) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-duckdb-w1") as (port, records):
            _run_wire_w1(port, details, is_upstream=True)
        _check_wire_trace(records)
        details["wire_exchanges"] = len(records)
        return details


def scenario_wire_to_duckdb_w2(duckdb_cli: str, out_dir: Path) -> dict[str, Any]:
    setup_sql = "SET GLOBAL quack_target_batch_bytes = 8192;"
    with duckdb_server(duckdb_cli, setup_sql=setup_sql) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-duckdb-w2") as (port, records):
            details = _run_wire_w2(port)
        _check_wire_trace(records)
        details["wire_exchanges"] = len(records)
        return details


def scenario_wire_to_duckdb_w3(duckdb_cli: str, out_dir: Path) -> dict[str, Any]:
    slow_sql = "SELECT CAST(42 AS INTEGER) AS v FROM (SELECT sleep_ms(10000) AS s) WHERE s IS NULL OR s IS NOT NULL"
    poll_sql = (
        "SELECT connection_id FROM quack_active_connections() "
        "WHERE state = 'active' AND query LIKE '%sleep_ms(10000)%' "
        "AND query NOT LIKE '%quack_active_connections%'"
    )
    with duckdb_server(duckdb_cli) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-duckdb-w3") as (port, records):
            conn1 = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
            conn2 = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
            conn1.connect(TOKEN)
            conn2.connect(TOKEN)

            u1 = conn1.next_uuid()
            bg_result: dict[str, Any] = {}

            def run_slow() -> None:
                t0 = time.monotonic()
                try:
                    bg_result["exchange"] = conn1.prepare(slow_sql, query_uuid=u1, timeout=15.0)
                except Exception as exc:  # noqa: BLE001
                    bg_result["error"] = repr(exc)
                bg_result["elapsed_s"] = time.monotonic() - t0

            worker = threading.Thread(target=run_slow, daemon=True)
            worker.start()

            deadline = time.monotonic() + 5.0
            observed_conn_id: str | None = None
            polls = 0
            while time.monotonic() < deadline:
                polls += 1
                ex = conn2.prepare(poll_sql)
                if isinstance(ex.response.body, qw.Prepared) and ex.response.body.chunks:
                    rows = ex.response.body.chunks[0].rows
                    if rows > 0:
                        observed_conn_id = ex.response.body.chunks[0].columns[0][0]
                        break
                time.sleep(0.05)

            assert observed_conn_id == conn1.connection_id, (
                f"slow query not observed active within 5s (observed={observed_conn_id!r}, expected={conn1.connection_id!r})"
            )

            cancel_ex = conn2.cancel(u1, target_connection_id=observed_conn_id)
            assert isinstance(cancel_ex.response.body, qw.Success), cancel_ex.response.body

            worker.join(timeout=5.0)
            assert not worker.is_alive(), "background PREPARE did not terminate after CANCEL"
            assert "error" not in bg_result, bg_result["error"]
            elapsed_s = bg_result["elapsed_s"]
            assert elapsed_s < 5.0, f"PREPARE took {elapsed_s:.3f}s (>= 5s)"
            slow_resp = bg_result["exchange"].response.body
            assert isinstance(slow_resp, qw.RemoteError), f"expected ERROR(100), got {slow_resp!r}"
            assert "interrupt" in slow_resp.kind.lower() or "interrupt" in slow_resp.message.lower(), slow_resp

            reuse = conn1.prepare("SELECT 43 AS answer")
            assert isinstance(reuse.response.body, qw.Prepared)
            assert reuse.response.body.types == [qw.TYPE_INTEGER]
            assert reuse.response.body.chunks[0].columns == [[43]]

            assert isinstance(conn2.disconnect().response.body, qw.Success)
            assert isinstance(conn1.disconnect().response.body, qw.Success)

        assert all(r.get("http") == 200 and "decode_error" not in r for r in records)
        return {
            "poll_attempts": polls,
            "cancelled_elapsed_s": round(elapsed_s, 4),
            "wire_exchanges": len(records),
        }


def scenario_wire_to_moonbit_w1(moonbit_cli: str, out_dir: Path, env: dict[str, str], details: dict[str, Any]) -> dict[str, Any]:
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-moonbit-w1") as (port, records):
            _run_wire_w1(port, details, is_upstream=False)
        _check_wire_trace(records)
        details["wire_exchanges"] = len(records)
        return details


def scenario_wire_to_moonbit_w2(moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-moonbit-w2") as (port, records):
            details = _run_wire_w2(port)
        _check_wire_trace(records)
        details["wire_exchanges"] = len(records)
        return details


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("duckdb")
    parser.add_argument("moonbit")
    parser.add_argument("--browser", action="store_true")
    parser.add_argument("--duckdb-only", action="store_true")
    parser.add_argument("--out", type=Path, default=Path("test-results/oracle"))
    args = parser.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    duckdb_ver_line = run(args.duckdb, "PRAGMA version;")
    duckdb_sha = duckdb_ver_line.split("|")[1]
    assert duckdb_sha.startswith(EXPECTED_DUCKDB_SHA), duckdb_ver_line
    run(args.duckdb, "INSTALL quack; LOAD quack;")
    extension = run(
        args.duckdb,
        "LOAD quack; SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'quack';",
    )
    assert extension.startswith(EXPECTED_QUACK_SHA), extension
    print(f"Oracle DuckDB v2.0.1 ({EXPECTED_DUCKDB_SHA}), Quack extension {extension}", flush=True)

    env = {**os.environ, "QUACK_TOKEN": TOKEN}
    results: list[ScenarioResult] = []

    if not args.duckdb_only:
        # 1. Real MoonBit client -> DuckDB v2.0.1
        run_scenario(
            results,
            scenario_id="moonbit-to-duckdb-regression",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-to-duckdb",
            fn=lambda _: scenario_moonbit_to_duckdb_regression(args.duckdb, args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="moonbit-to-duckdb-fetch",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-to-duckdb-fetch",
            fn=lambda _: scenario_moonbit_to_duckdb_fetch(args.duckdb, args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="moonbit-to-duckdb-cancel",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-to-duckdb-cancel",
            fn=lambda _: scenario_moonbit_to_duckdb_cancel(args.duckdb, args.moonbit, args.out, env),
        )
        if args.browser:
            run_scenario(
                results,
                scenario_id="browser-http-to-duckdb",
                client_kind="real_client",
                direction="Chromium JS and Wasm-GC → DuckDB v2.0.1",
                trace_dir=None,
                fn=lambda _: scenario_browser_http(args.duckdb, args.out, env),
            )

        # 2. Real DuckDB v2.0.1 client -> MoonBit native server
        run_scenario(
            results,
            scenario_id="duckdb-to-moonbit-regression",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-to-moonbit",
            fn=lambda _: scenario_duckdb_to_moonbit_regression(args.duckdb, args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="duckdb-to-moonbit-fetch-seq",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-to-moonbit-fetch-seq",
            fn=lambda _: scenario_duckdb_to_moonbit_fetch(
                args.duckdb,
                args.moonbit,
                args.out,
                env,
                subdir="duckdb-to-moonbit-fetch-seq",
                async_threads=0,
                read_ahead=1,
            ),
        )
        run_scenario(
            results,
            scenario_id="duckdb-to-moonbit-fetch-parallel",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-to-moonbit-fetch-parallel",
            fn=lambda _: scenario_duckdb_to_moonbit_fetch(
                args.duckdb,
                args.moonbit,
                args.out,
                env,
                subdir="duckdb-to-moonbit-fetch-parallel",
                async_threads=4,
                read_ahead=4,
            ),
        )

    # 3a. Wire Verifier -> DuckDB v2.0.1
    run_scenario(
        results,
        scenario_id="wire-to-duckdb-w1",
        client_kind="wire_verifier",
        direction="Wire verifier → DuckDB v2.0.1",
        trace_dir="wire-to-duckdb-w1",
        fn=lambda d: scenario_wire_to_duckdb_w1(args.duckdb, args.out, d),
    )
    run_scenario(
        results,
        scenario_id="wire-to-duckdb-w2",
        client_kind="wire_verifier",
        direction="Wire verifier → DuckDB v2.0.1",
        trace_dir="wire-to-duckdb-w2",
        fn=lambda _: scenario_wire_to_duckdb_w2(args.duckdb, args.out),
    )
    run_scenario(
        results,
        scenario_id="wire-to-duckdb-w3",
        client_kind="wire_verifier",
        direction="Wire verifier → DuckDB v2.0.1",
        trace_dir="wire-to-duckdb-w3",
        fn=lambda _: scenario_wire_to_duckdb_w3(args.duckdb, args.out),
    )

    if not args.duckdb_only:
        # 3b. Wire Verifier -> MoonBit native server
        run_scenario(
            results,
            scenario_id="wire-to-moonbit-w1",
            client_kind="wire_verifier",
            direction="Wire verifier → MoonBit native",
            trace_dir="wire-to-moonbit-w1",
            fn=lambda d: scenario_wire_to_moonbit_w1(args.moonbit, args.out, env, d),
        )
        run_scenario(
            results,
            scenario_id="wire-to-moonbit-w2",
            client_kind="wire_verifier",
            direction="Wire verifier → MoonBit native",
            trace_dir="wire-to-moonbit-w2",
            fn=lambda _: scenario_wire_to_moonbit_w2(args.moonbit, args.out, env),
        )
        results.append(
            ScenarioResult(
                id="wire-to-moonbit-w3",
                client_kind="wire_verifier",
                direction="Wire verifier → MoonBit native",
                status="not_run",
                reason="pending duckdb.mbt engine cancellation PR",
            )
        )
        print("[NOT RUN] wire-to-moonbit-w3 (wire_verifier): pending duckdb.mbt engine cancellation PR", flush=True)

    counts = {
        "total": len(results),
        "pass": sum(1 for r in results if r.status == "pass"),
        "fail": sum(1 for r in results if r.status == "fail"),
        "not_run": sum(1 for r in results if r.status == "not_run"),
    }
    summary = {
        "oracle": {
            "duckdb_version": "v2.0.1",
            "duckdb_sha": duckdb_sha,
            "quack_sha": extension,
            "protocol_version": 3,
        },
        "counts": counts,
        "scenarios": [r.to_dict() for r in results],
    }
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"Summary: {counts['pass']} pass, {counts['fail']} fail, {counts['not_run']} not_run", flush=True)
    return 1 if counts["fail"] > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
