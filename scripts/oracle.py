"""Upstream differential oracle for Quack v3 against pinned DuckDB v2.0.1."""

from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass, field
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
        if ch in "{}[]():,=":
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
        if (ch == "-" and i + 1 < n and text[i + 1].isdigit()) or ch.isdigit():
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
        if kind == "(":
            return self.parse_tuple()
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
                    if (
                        p[0] == "IDENT"
                        and self.pos + 1 < len(self.tokens)
                        and self.tokens[self.pos + 1][0] == "="
                    ):
                        label = self.next()[1]
                        self.expect("=")
                        args.append(("kw", label, self.parse_value()))
                    else:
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

    def parse_tuple(self) -> tuple[Any, ...]:
        self.expect("(")
        out: list[Any] = []
        while True:
            p = self.peek()
            if p is None:
                raise ValueError("unterminated tuple")
            if p[0] == ")":
                self.pos += 1
                return tuple(out)
            out.append(self.parse_value())
            p = self.peek()
            if p is not None and p[0] == ",":
                self.pos += 1
        return tuple(out)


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


def _unwrap_kw_or_pos(args: list[Any], names: tuple[str, ...]) -> list[Any]:
    if args and all(isinstance(a, tuple) and len(a) == 3 and a[0] == "kw" for a in args):
        by_name = {a[1]: a[2] for a in args}
        return [by_name[n] for n in names]
    return args


_MOONBIT_SCALAR_TYPE_NAMES = {
    qw.TYPE_BOOLEAN: "Boolean",
    qw.TYPE_TINYINT: "TinyInt",
    qw.TYPE_SMALLINT: "SmallInt",
    qw.TYPE_INTEGER: "Integer",
    qw.TYPE_BIGINT: "BigInt",
    qw.TYPE_UTINYINT: "UTinyInt",
    qw.TYPE_USMALLINT: "USmallInt",
    qw.TYPE_UINTEGER: "UInteger",
    qw.TYPE_UBIGINT: "UBigInt",
    qw.TYPE_FLOAT: "Float",
    qw.TYPE_DOUBLE: "Double",
    qw.TYPE_VARCHAR: "Varchar",
    qw.TYPE_BLOB: "Blob",
    qw.TYPE_DATE: "Date",
    qw.TYPE_TIME: "Time",
    qw.TYPE_TIMESTAMP: "Timestamp",
    qw.TYPE_INTERVAL: "Interval",
}

_MOONBIT_SIGNED_TYPES = {
    qw.TYPE_TINYINT,
    qw.TYPE_SMALLINT,
    qw.TYPE_INTEGER,
    qw.TYPE_BIGINT,
    qw.TYPE_DATE,
    qw.TYPE_TIME,
    qw.TYPE_TIMESTAMP,
}

_MOONBIT_UNSIGNED_TYPES = {
    qw.TYPE_UTINYINT,
    qw.TYPE_USMALLINT,
    qw.TYPE_UINTEGER,
    qw.TYPE_UBIGINT,
}


def _match_moonbit_type(typ_node: Any, expected_wire: qw.LogicalType) -> None:
    if expected_wire == qw.TYPE_SQLNULL:
        assert typ_node in ("SqlNull", "Null"), f"unexpected type {typ_node!r}, expected SqlNull/Null"
    elif isinstance(expected_wire, int) and expected_wire in _MOONBIT_SCALAR_TYPE_NAMES:
        expected_name = _MOONBIT_SCALAR_TYPE_NAMES[expected_wire]
        assert typ_node == expected_name, f"unexpected type {typ_node!r}, expected {expected_name}"
    elif isinstance(expected_wire, qw.DecimalType):
        assert isinstance(typ_node, tuple) and typ_node[0] == "ctor" and typ_node[1] == "Decimal", (
            f"unexpected type {typ_node!r}, expected Decimal({expected_wire.width}, {expected_wire.scale})"
        )
        args = _unwrap_kw_or_pos(typ_node[2], ("width", "scale"))
        assert args == [expected_wire.width, expected_wire.scale], (
            f"Decimal type mismatch: {args!r} != [{expected_wire.width}, {expected_wire.scale}]"
        )
    elif isinstance(expected_wire, qw.ListType):
        assert (
            isinstance(typ_node, tuple)
            and typ_node[0] == "ctor"
            and typ_node[1] == "List"
            and len(typ_node[2]) == 1
        ), f"unexpected type {typ_node!r}, expected List(...)"
        _match_moonbit_type(typ_node[2][0], expected_wire.child)
    elif isinstance(expected_wire, qw.StructType):
        assert (
            isinstance(typ_node, tuple)
            and typ_node[0] == "ctor"
            and typ_node[1] == "Struct"
            and len(typ_node[2]) == 1
            and isinstance(typ_node[2][0], list)
        ), f"unexpected type {typ_node!r}, expected Struct([...])"
        fields_node = typ_node[2][0]
        assert len(fields_node) == len(expected_wire.fields), (
            f"Struct field count mismatch: {fields_node!r} != {expected_wire.fields!r}"
        )
        for got_pair, (exp_name, exp_ftype) in zip(fields_node, expected_wire.fields):
            assert isinstance(got_pair, tuple) and len(got_pair) == 2 and got_pair[0] == exp_name, (
                f"Struct field mismatch: {got_pair!r} != ({exp_name!r}, ...)"
            )
            _match_moonbit_type(got_pair[1], exp_ftype)
    elif isinstance(expected_wire, qw.MapType):
        assert (
            isinstance(typ_node, tuple)
            and typ_node[0] == "ctor"
            and typ_node[1] == "Map"
            and len(typ_node[2]) == 2
        ), f"unexpected type {typ_node!r}, expected Map(K, V)"
        _match_moonbit_type(typ_node[2][0], expected_wire.key)
        _match_moonbit_type(typ_node[2][1], expected_wire.value)
    else:
        raise AssertionError(f"unsupported expected type {expected_wire!r}")


def _extract_moonbit_value(item: Any, wire_typ: qw.LogicalType) -> Any:
    if item == "Null":
        return None
    if wire_typ == qw.TYPE_SQLNULL:
        raise AssertionError(f"SQLNULL column must contain only Null, got {item!r}")
    if wire_typ == qw.TYPE_BOOLEAN:
        if isinstance(item, tuple) and item[0] == "ctor" and item[1] == "Boolean" and len(item[2]) == 1:
            assert isinstance(item[2][0], bool), f"expected Boolean(bool), got {item!r}"
            return item[2][0]
        raise AssertionError(f"expected Boolean(bool), got {item!r}")
    if isinstance(wire_typ, int) and wire_typ in _MOONBIT_SIGNED_TYPES:
        if isinstance(item, tuple) and item[0] == "ctor" and item[1] == "Signed" and len(item[2]) == 1:
            return int(item[2][0])
        raise AssertionError(f"expected Signed(int), got {item!r}")
    if isinstance(wire_typ, int) and wire_typ in _MOONBIT_UNSIGNED_TYPES:
        if isinstance(item, tuple) and item[0] == "ctor" and item[1] == "Unsigned" and len(item[2]) == 1:
            return int(item[2][0])
        raise AssertionError(f"expected Unsigned(int), got {item!r}")
    if wire_typ == qw.TYPE_VARCHAR:
        if isinstance(item, tuple) and item[0] == "ctor" and item[1] == "Text" and len(item[2]) == 1:
            return str(item[2][0])
        raise AssertionError(f"expected Text(str), got {item!r}")
    if wire_typ == qw.TYPE_INTERVAL:
        if not (isinstance(item, tuple) and item[0] == "ctor" and item[1] == "Interval"):
            raise AssertionError(f"expected Interval(...), got {item!r}")
        args = item[2]
        if len(args) == 1 and isinstance(args[0], dict):
            rec = args[0]
            return qw.IntervalValue(int(rec["months"]), int(rec["days"]), int(rec["micros"]))
        vals = _unwrap_kw_or_pos(args, ("months", "days", "micros"))
        assert len(vals) == 3 and all(isinstance(v, int) for v in vals), f"invalid Interval args {args!r}"
        return qw.IntervalValue(vals[0], vals[1], vals[2])
    if isinstance(wire_typ, qw.DecimalType):
        if isinstance(item, tuple) and item[0] == "ctor":
            ctor, args = item[1], item[2]
            if ctor == "Decimal":
                if args and all(isinstance(a, tuple) and len(a) == 3 and a[0] == "kw" for a in args):
                    kw = {a[1]: a[2] for a in args}
                    if "scale" in kw:
                        assert kw["scale"] == wire_typ.scale, f"Decimal scale mismatch {kw!r}"
                    if "unscaled" in kw and isinstance(kw["unscaled"], int):
                        return int(kw["unscaled"])
                    if "upper" in kw and "lower" in kw:
                        return (int(kw["upper"]) << 64) | int(kw["lower"])
                elif len(args) == 1 and isinstance(args[0], int):
                    return int(args[0])
                elif len(args) == 1 and isinstance(args[0], str):
                    return qw.decimal_to_unscaled(args[0], wire_typ.width, wire_typ.scale)
                elif len(args) == 2 and isinstance(args[0], int) and isinstance(args[1], int):
                    upper = int(args[0])
                    lower = int(args[1])
                    assert -(1 << 63) <= upper < (1 << 63), f"Decimal upper out of Int64 range: {upper}"
                    assert 0 <= lower < (1 << 64), f"Decimal lower out of UInt64 range: {lower}"
                    return (upper << 64) + lower
            elif ctor == "Signed" and len(args) == 1 and isinstance(args[0], int) and wire_typ.width <= 18:
                return int(args[0])
            elif ctor == "Int128" and len(args) == 2 and all(isinstance(v, int) for v in args):
                return (int(args[0]) << 64) | int(args[1])
        raise AssertionError(f"unexpected Decimal value debug repr {item!r}")
    if isinstance(wire_typ, qw.ListType):
        if (
            isinstance(item, tuple)
            and item[0] == "ctor"
            and item[1] == "List"
            and len(item[2]) == 1
            and isinstance(item[2][0], list)
        ):
            return [_extract_moonbit_value(el, wire_typ.child) for el in item[2][0]]
        raise AssertionError(f"expected List([...]), got {item!r}")
    if isinstance(wire_typ, qw.StructType):
        if (
            isinstance(item, tuple)
            and item[0] == "ctor"
            and item[1] == "Struct"
            and len(item[2]) == 1
            and isinstance(item[2][0], list)
        ):
            vals = item[2][0]
            assert len(vals) == len(wire_typ.fields), (
                f"Struct value field count mismatch: {vals!r} != {wire_typ.fields!r}"
            )
            return {
                name: _extract_moonbit_value(val_node, ftype)
                for (name, ftype), val_node in zip(wire_typ.fields, vals)
            }
        raise AssertionError(f"expected Struct([...]), got {item!r}")
    if isinstance(wire_typ, qw.MapType):
        if (
            isinstance(item, tuple)
            and item[0] == "ctor"
            and item[1] == "Map"
            and len(item[2]) == 1
            and isinstance(item[2][0], list)
        ):
            entries: list[tuple[Any, Any]] = []
            for pair in item[2][0]:
                assert isinstance(pair, tuple) and len(pair) == 2, f"expected Map (k, v) tuple, got {pair!r}"
                k = _extract_moonbit_value(pair[0], wire_typ.key)
                assert k is not None, f"MAP key cannot be Null in {item!r}"
                v = _extract_moonbit_value(pair[1], wire_typ.value)
                entries.append((k, v))
            return entries
        raise AssertionError(f"expected Map([(k, v), ...]), got {item!r}")
    raise AssertionError(f"unsupported wire type {wire_typ!r}")


def extract_moonbit_columns(
    parsed: dict[str, Any],
    *,
    expected_names: list[str],
    expected_types: list[qw.LogicalType],
    expected_more: bool = False,
) -> list[list[Any]]:
    assert parsed.get("names") == expected_names, f"unexpected names: {parsed.get('names')} != {expected_names}"
    raw_types = parsed.get("types")
    assert isinstance(raw_types, list) and len(raw_types) == len(expected_types), (
        f"unexpected types: {raw_types!r}"
    )
    for got_t, exp_t in zip(raw_types, expected_types):
        _match_moonbit_type(got_t, exp_t)
    assert parsed.get("more") is expected_more, f"unexpected more flag: {parsed.get('more')}"

    columns: list[list[Any]] = [[] for _ in expected_types]
    for chunk in parsed["chunks"]:
        rows = chunk["rows"]
        cols = chunk["columns"]
        assert len(cols) == len(expected_types), f"expected {len(expected_types)} columns, got {len(cols)}"
        for idx, (col, typ) in enumerate(zip(cols, expected_types)):
            assert len(col) == rows, f"chunk row count mismatch: {len(col)} != {rows}"
            for item in col:
                columns[idx].append(_extract_moonbit_value(item, typ))
    return columns


def extract_integer_column(parsed: dict[str, Any], expected_name: str) -> list[int]:
    cols = extract_moonbit_columns(
        parsed,
        expected_names=[expected_name],
        expected_types=[qw.TYPE_INTEGER],
    )
    return [int(v) for v in cols[0]]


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
    success_status: str = "pass",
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
            status=success_status,
            trace_dir=trace_dir,
            details=details,
        )
        label = "REFUSED" if success_status == "explicitly_refused" else "PASS"
        print(f"[{label}] {scenario_id} ({client_kind})", flush=True)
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


def _run_wire_w3(
    port: int,
    *,
    slow_sql: str,
    poll_sql: str,
    inline_rows: int | None = None,
) -> dict[str, Any]:
    conn1 = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
    conn2 = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
    assert isinstance(conn1.connect(TOKEN).response.body, qw.Connected)
    assert isinstance(conn2.connect(TOKEN).response.body, qw.Connected)

    u1 = conn1.next_uuid()
    bg_result: dict[str, Any] = {}

    def run_slow() -> None:
        t0 = time.monotonic()
        try:
            bg_result["exchange"] = conn1.prepare(
                slow_sql, query_uuid=u1, inline_rows=inline_rows, timeout=15.0
            )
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
        assert isinstance(ex.response.body, qw.Prepared), ex.response.body
        if ex.response.body.chunks and ex.response.body.chunks[0].rows > 0:
            observed_conn_id = ex.response.body.chunks[0].columns[0][0]
            break
        if not worker.is_alive():
            break
        time.sleep(0.05)

    assert observed_conn_id == conn1.connection_id, (
        f"slow query not observed active within 5s (observed={observed_conn_id!r}, expected={conn1.connection_id!r}, bg={bg_result!r})"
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
    return {
        "poll_attempts": polls,
        "cancelled_elapsed_s": round(elapsed_s, 4),
    }


def scenario_wire_to_duckdb_w3(duckdb_cli: str, out_dir: Path) -> dict[str, Any]:
    slow_sql = "SELECT CAST(42 AS INTEGER) AS v FROM (SELECT sleep_ms(10000) AS s) WHERE s IS NULL OR s IS NOT NULL"
    poll_sql = (
        "SELECT connection_id FROM quack_active_connections() "
        "WHERE state = 'active' AND query LIKE '%sleep_ms(10000)%' "
        "AND query NOT LIKE '%quack_active_connections%'"
    )
    with duckdb_server(duckdb_cli) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-duckdb-w3") as (port, records):
            details = _run_wire_w3(port, slow_sql=slow_sql, poll_sql=poll_sql)
        _check_wire_trace(records)
        details["wire_exchanges"] = len(records)
        return details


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


def scenario_wire_to_moonbit_w3(moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    slow_env = {**env, "QUACK_DEBUG_STEP_DELAY_MS": "150"}
    slow_sql = "SELECT CAST(i AS INTEGER) AS v FROM range(120000) AS t(i)"
    poll_sql = (
        "SELECT connection_id FROM quack_active_connections() "
        "WHERE state = 'active' AND query LIKE '%range(120000)%' "
        "AND query NOT LIKE '%quack_active_connections%'"
    )
    with moonbit_server(moonbit_cli, slow_env) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-moonbit-w3") as (port, records):
            details = _run_wire_w3(
                port,
                slow_sql=slow_sql,
                poll_sql=poll_sql,
                inline_rows=120000,
            )
        _check_wire_trace(records)
        details["wire_exchanges"] = len(records)
        return details


def _check_large_stream(conn: qw.QuackWireClient) -> tuple[int, int]:
    prep = conn.prepare("SELECT CAST(i AS INTEGER) AS v FROM range(200000) AS t(i)", inline_rows=0)
    assert isinstance(prep.response.body, qw.Prepared) and prep.response.body.more, prep.response.body
    assert prep.response.body.types == [qw.TYPE_INTEGER], prep.response.body.types
    assert len(prep.response.body.chunks) == 0, prep.response.body.chunks
    qid = prep.response.body.query_uuid

    idx = 1
    total_rows = 0
    total_sum = 0
    total_batches: int | None = None
    while True:
        fx = conn.fetch(qid, idx, idx - 1)
        assert isinstance(fx.response.body, qw.Fetched), f"FETCH({idx}) failed: {fx.response.body!r}"
        fb = fx.response.body
        if fb.chunk_count == 0:
            total_batches = idx - 1
            assert fb.batch_index is None and fb.total_batches == total_batches, fb
            break
        assert fb.batch_index == idx and fb.total_batches is None, fb
        for ch in fb.chunks:
            assert ch.types == [qw.TYPE_INTEGER], ch.types
            col = ch.columns[0]
            total_rows += len(col)
            total_sum += sum(col)
        idx += 1

    assert total_batches == 98, f"expected 98 batches, got {total_batches}"
    assert total_rows == 200000, f"expected 200000 rows, got {total_rows}"
    expected_sum = 200000 * 199999 // 2
    assert total_sum == expected_sum, f"sum mismatch: {total_sum} != {expected_sum}"
    assert isinstance(conn.ack(qid).response.body, qw.Success)
    return total_batches, total_rows


def _check_backpressure_recovery(conn: qw.QuackWireClient) -> tuple[str, int]:
    prep = conn.prepare("SELECT CAST(i AS INTEGER) AS v FROM range(80000) AS t(i)", inline_rows=0)
    assert isinstance(prep.response.body, qw.Prepared) and prep.response.body.more, prep.response.body
    qid = prep.response.body.query_uuid

    all_rows: list[int] = []
    for batch_idx in range(1, 33):
        fx = conn.fetch(qid, batch_idx, 0)
        assert isinstance(fx.response.body, qw.Fetched), f"FETCH({batch_idx}, ack=0) failed: {fx.response.body!r}"
        fb = fx.response.body
        assert fb.batch_index == batch_idx and fb.chunk_count > 0 and fb.total_batches is None, fb
        for ch in fb.chunks:
            assert ch.types == [qw.TYPE_INTEGER], ch.types
            all_rows.extend(ch.columns[0])
    assert all_rows == list(range(32 * 2048)), f"initial 32 batches mismatch: len={len(all_rows)}"

    bp_ex = conn.fetch(qid, 33, 0)
    bp_err = bp_ex.response.body
    assert isinstance(bp_err, qw.RemoteError), f"expected Out of Memory ERROR(100), got {bp_err!r}"
    assert "Out of Memory" in bp_err.kind, bp_err

    rec_ex = conn.fetch(qid, 33, 32)
    rec = rec_ex.response.body
    assert isinstance(rec, qw.Fetched), f"recovery FETCH(33, ack=32) failed: {rec!r}"
    assert rec.batch_index == 33 and rec.chunk_count > 0 and rec.total_batches is None, rec
    rec_rows = [v for ch in rec.chunks for v in ch.columns[0]]
    assert rec_rows == list(range(32 * 2048, 33 * 2048)), (len(rec_rows), rec_rows[:5])
    all_rows.extend(rec_rows)

    idx = 34
    total_batches: int | None = None
    while True:
        fx = conn.fetch(qid, idx, idx - 1)
        assert isinstance(fx.response.body, qw.Fetched), f"FETCH({idx}, ack={idx - 1}) failed: {fx.response.body!r}"
        fb = fx.response.body
        if fb.chunk_count == 0:
            total_batches = idx - 1
            assert fb.batch_index is None and fb.total_batches == total_batches, fb
            break
        assert fb.batch_index == idx and fb.total_batches is None, fb
        for ch in fb.chunks:
            assert ch.types == [qw.TYPE_INTEGER], ch.types
            all_rows.extend(ch.columns[0])
        idx += 1

    assert total_batches == 40, f"expected 40 batches, got {total_batches}"
    assert all_rows == list(range(80000)), f"recovered stream mismatch: len={len(all_rows)}"
    assert isinstance(conn.ack(qid).response.body, qw.Success)
    return f"{bp_err.kind}: {bp_err.message}", total_batches


def _check_lease_expiry_and_reconnect(port: int) -> str:
    hb_conn = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
    hb_res = hb_conn.connect(TOKEN, heartbeat=1)
    assert isinstance(hb_res.response.body, qw.Connected) and hb_res.response.body.heartbeat == 1, hb_res.response.body

    s1 = hb_conn.prepare("SELECT 1 AS v")
    assert isinstance(s1.response.body, qw.Prepared) and s1.response.body.chunks[0].columns == [[1]], s1.response.body

    time.sleep(1.25)

    s2 = hb_conn.prepare("SELECT 2 AS v")
    stale_err = s2.response.body
    assert isinstance(stale_err, qw.RemoteError), f"expected stale session ERROR(100), got {stale_err!r}"
    assert "Invalid connection id" in stale_err.message, stale_err

    fresh_conn = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
    assert isinstance(fresh_conn.connect(TOKEN).response.body, qw.Connected)
    s3 = fresh_conn.prepare("SELECT 2 AS v")
    assert isinstance(s3.response.body, qw.Prepared) and s3.response.body.chunks[0].columns == [[2]], s3.response.body
    assert isinstance(fresh_conn.disconnect().response.body, qw.Success)
    return f"{stale_err.kind}: {stale_err.message}"


def _check_disconnect_during_prepare(port: int) -> tuple[int, float]:
    c_disc = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
    c_obs = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
    assert isinstance(c_disc.connect(TOKEN).response.body, qw.Connected)
    assert isinstance(c_obs.connect(TOKEN).response.body, qw.Connected)

    disc_conn_id = c_disc.connection_id
    u_disc = c_disc.next_uuid()
    slow_sql = "SELECT CAST(i AS INTEGER) AS v FROM range(80000) AS t(i)"
    poll_sql = (
        "SELECT connection_id FROM quack_active_connections() "
        "WHERE state = 'active' AND query LIKE '%range(80000)%' "
        "AND query NOT LIKE '%quack_active_connections%'"
    )
    bg_result: dict[str, Any] = {}

    def run_slow() -> None:
        t0 = time.monotonic()
        try:
            bg_result["exchange"] = c_disc.prepare(
                slow_sql, query_uuid=u_disc, inline_rows=80000, timeout=15.0
            )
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
        ex = c_obs.prepare(poll_sql)
        assert isinstance(ex.response.body, qw.Prepared), ex.response.body
        if ex.response.body.chunks and ex.response.body.chunks[0].rows > 0:
            observed_conn_id = ex.response.body.chunks[0].columns[0][0]
            break
        if not worker.is_alive():
            break
        time.sleep(0.05)

    assert observed_conn_id == disc_conn_id, (
        f"c_disc query not observed active within 5s (observed={observed_conn_id!r}, expected={disc_conn_id!r}, bg={bg_result!r})"
    )

    disc_ex = c_disc.disconnect()
    assert isinstance(disc_ex.response.body, qw.Success), disc_ex.response.body

    worker.join(timeout=5.0)
    assert not worker.is_alive(), "background PREPARE did not terminate after DISCONNECT"
    assert "error" not in bg_result, bg_result["error"]
    elapsed_s = bg_result["elapsed_s"]
    assert elapsed_s < 5.0, f"PREPARE took {elapsed_s:.3f}s (>= 5s) after DISCONNECT"
    slow_resp = bg_result["exchange"].response.body
    assert isinstance(slow_resp, qw.RemoteError), f"expected INTERRUPT error, got {slow_resp!r}"
    assert "interrupt" in slow_resp.kind.lower() or "interrupt" in slow_resp.message.lower(), slow_resp

    after_ex = c_obs.prepare("SELECT connection_id FROM quack_active_connections()")
    assert isinstance(after_ex.response.body, qw.Prepared), after_ex.response.body
    remaining_ids = [cid for ch in after_ex.response.body.chunks for cid in ch.columns[0]]
    assert disc_conn_id not in remaining_ids, (
        f"disconnected connection {disc_conn_id!r} still listed in quack_active_connections(): {remaining_ids!r}"
    )
    assert c_obs.connection_id in remaining_ids, (
        f"observer connection {c_obs.connection_id!r} missing from quack_active_connections(): {remaining_ids!r}"
    )
    assert isinstance(c_obs.disconnect().response.body, qw.Success)
    return polls, elapsed_s


def scenario_wire_to_moonbit_resilience(moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-moonbit-resilience") as (port, records_main):
            conn = qw.QuackWireClient("127.0.0.1", port, timeout=15.0)
            assert isinstance(conn.connect(TOKEN).response.body, qw.Connected)
            large_batches, large_rows = _check_large_stream(conn)
            bp_error, bp_batches = _check_backpressure_recovery(conn)
            assert isinstance(conn.disconnect().response.body, qw.Success)
            lease_error = _check_lease_expiry_and_reconnect(port)
        _check_wire_trace(records_main)

    slow_env = {**env, "QUACK_DEBUG_STEP_DELAY_MS": "150"}
    with moonbit_server(moonbit_cli, slow_env) as (peer_port, _):
        with recorder(peer_port, out_dir / "wire-to-moonbit-resilience" / "disconnect") as (port, records_disc):
            disc_polls, disc_elapsed_s = _check_disconnect_during_prepare(port)
        _check_wire_trace(records_disc)

    return {
        "large_stream_batches": large_batches,
        "large_stream_rows": large_rows,
        "backpressure_error": bp_error,
        "backpressure_recovered_batches": bp_batches,
        "lease_expired_error": lease_error,
        "disconnect_poll_attempts": disc_polls,
        "disconnect_elapsed_s": round(disc_elapsed_s, 4),
        "wire_exchanges": len(records_main) + len(records_disc),
    }


# ---------------------------------------------------------------------------
# Issue #3 PR 1: DECIMAL (16/32/64/128-bit), INTERVAL, standalone SQLNULL
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ScalarCase:
    id: str
    group: str
    sql: str
    names: list[str]
    wire_types: list[qw.LogicalType]
    duckdb_typeofs: list[str]
    expected_columns: list[list[Any]]
    expected_duckdb_exprs: list[list[str]]
    expected_duckdb_texts: list[list[str]]
    rows: int


SCALAR_CASES: tuple[ScalarCase, ...] = (
    ScalarCase(
        id="decimal_4_2",
        group="decimal",
        sql=(
            "SELECT v FROM (VALUES "
            "(CAST('-99.99' AS DECIMAL(4,2))), "
            "(CAST('0.00' AS DECIMAL(4,2))), "
            "(CAST('99.99' AS DECIMAL(4,2))), "
            "(NULL::DECIMAL(4,2))) AS t(v)"
        ),
        names=["v"],
        wire_types=[qw.DecimalType(4, 2)],
        duckdb_typeofs=["DECIMAL(4,2)"],
        expected_columns=[[-9999, 0, 9999, None]],
        expected_duckdb_exprs=[
            [
                "CAST('-99.99' AS DECIMAL(4,2))",
                "CAST('0.00' AS DECIMAL(4,2))",
                "CAST('99.99' AS DECIMAL(4,2))",
                "NULL::DECIMAL(4,2)",
            ]
        ],
        expected_duckdb_texts=[["-99.99", "0.00", "99.99", "NULL"]],
        rows=4,
    ),
    ScalarCase(
        id="decimal_9_4",
        group="decimal",
        sql=(
            "SELECT v FROM (VALUES "
            "(CAST('-99999.9999' AS DECIMAL(9,4))), "
            "(CAST('0.0001' AS DECIMAL(9,4))), "
            "(NULL::DECIMAL(9,4))) AS t(v)"
        ),
        names=["v"],
        wire_types=[qw.DecimalType(9, 4)],
        duckdb_typeofs=["DECIMAL(9,4)"],
        expected_columns=[[-999999999, 1, None]],
        expected_duckdb_exprs=[
            [
                "CAST('-99999.9999' AS DECIMAL(9,4))",
                "CAST('0.0001' AS DECIMAL(9,4))",
                "NULL::DECIMAL(9,4)",
            ]
        ],
        expected_duckdb_texts=[["-99999.9999", "0.0001", "NULL"]],
        rows=3,
    ),
    ScalarCase(
        id="decimal_18_6",
        group="decimal",
        sql=(
            "SELECT v FROM (VALUES "
            "(CAST('-999999999999.999999' AS DECIMAL(18,6))), "
            "(CAST('123456.789012' AS DECIMAL(18,6))), "
            "(NULL::DECIMAL(18,6))) AS t(v)"
        ),
        names=["v"],
        wire_types=[qw.DecimalType(18, 6)],
        duckdb_typeofs=["DECIMAL(18,6)"],
        expected_columns=[[-999999999999999999, 123456789012, None]],
        expected_duckdb_exprs=[
            [
                "CAST('-999999999999.999999' AS DECIMAL(18,6))",
                "CAST('123456.789012' AS DECIMAL(18,6))",
                "NULL::DECIMAL(18,6)",
            ]
        ],
        expected_duckdb_texts=[["-999999999999.999999", "123456.789012", "NULL"]],
        rows=3,
    ),
    ScalarCase(
        id="decimal_38_0",
        group="decimal",
        sql=(
            "SELECT v FROM (VALUES "
            "(CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))), "
            "(CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), "
            "(NULL::DECIMAL(38,0))) AS t(v)"
        ),
        names=["v"],
        wire_types=[qw.DecimalType(38, 0)],
        duckdb_typeofs=["DECIMAL(38,0)"],
        expected_columns=[
            [
                -99999999999999999999999999999999999999,
                99999999999999999999999999999999999999,
                None,
            ]
        ],
        expected_duckdb_exprs=[
            [
                "CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))",
                "CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))",
                "NULL::DECIMAL(38,0)",
            ]
        ],
        expected_duckdb_texts=[
            [
                "-99999999999999999999999999999999999999",
                "99999999999999999999999999999999999999",
                "NULL",
            ]
        ],
        rows=3,
    ),
    ScalarCase(
        id="decimal_38_18",
        group="decimal",
        sql=(
            "SELECT v FROM (VALUES "
            "(CAST('-12345678901234567890.123456789012345678' AS DECIMAL(38,18))), "
            "(CAST('0' AS DECIMAL(38,18))), "
            "(NULL::DECIMAL(38,18))) AS t(v)"
        ),
        names=["v"],
        wire_types=[qw.DecimalType(38, 18)],
        duckdb_typeofs=["DECIMAL(38,18)"],
        expected_columns=[[-12345678901234567890123456789012345678, 0, None]],
        expected_duckdb_exprs=[
            [
                "CAST('-12345678901234567890.123456789012345678' AS DECIMAL(38,18))",
                "CAST('0' AS DECIMAL(38,18))",
                "NULL::DECIMAL(38,18)",
            ]
        ],
        expected_duckdb_texts=[
            [
                "-12345678901234567890.123456789012345678",
                "0.000000000000000000",
                "NULL",
            ]
        ],
        rows=3,
    ),
    ScalarCase(
        id="decimal_38_18_empty",
        group="decimal",
        sql="SELECT CAST(0 AS DECIMAL(38,18)) AS d WHERE false",
        names=["d"],
        wire_types=[qw.DecimalType(38, 18)],
        duckdb_typeofs=["DECIMAL(38,18)"],
        expected_columns=[[]],
        expected_duckdb_exprs=[[]],
        expected_duckdb_texts=[[]],
        rows=0,
    ),
    ScalarCase(
        id="interval",
        group="interval",
        sql=(
            "SELECT v FROM (VALUES "
            "(INTERVAL '0 seconds'), "
            "(INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6.000007 seconds'), "
            "(INTERVAL '-2 months -5 days -123456 microseconds'), "
            "(NULL::INTERVAL)) AS t(v)"
        ),
        names=["v"],
        wire_types=[qw.TYPE_INTERVAL],
        duckdb_typeofs=["INTERVAL"],
        expected_columns=[
            [
                qw.IntervalValue(0, 0, 0),
                qw.IntervalValue(14, 3, 14706000007),
                qw.IntervalValue(-2, -5, -123456),
                None,
            ]
        ],
        expected_duckdb_exprs=[
            [
                "INTERVAL '0 seconds'",
                "INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6.000007 seconds'",
                "INTERVAL '-2 months -5 days -123456 microseconds'",
                "NULL::INTERVAL",
            ]
        ],
        expected_duckdb_texts=[
            [
                "00:00:00",
                "1 year 2 months 3 days 04:05:06.000007",
                "-2 months -5 days -00:00:00.123456",
                "NULL",
            ]
        ],
        rows=4,
    ),
    ScalarCase(
        id="interval_empty",
        group="interval",
        sql="SELECT INTERVAL '0 seconds' AS iv WHERE false",
        names=["iv"],
        wire_types=[qw.TYPE_INTERVAL],
        duckdb_typeofs=["INTERVAL"],
        expected_columns=[[]],
        expected_duckdb_exprs=[[]],
        expected_duckdb_texts=[[]],
        rows=0,
    ),
    ScalarCase(
        id="sqlnull_single",
        group="sqlnull",
        sql="SELECT NULL AS nothing",
        names=["nothing"],
        wire_types=[qw.TYPE_SQLNULL],
        duckdb_typeofs=['"NULL"'],
        expected_columns=[[None]],
        expected_duckdb_exprs=[["NULL"]],
        expected_duckdb_texts=[["NULL"]],
        rows=1,
    ),
    ScalarCase(
        id="sqlnull_multi",
        group="sqlnull",
        sql="SELECT NULL AS nothing FROM range(3)",
        names=["nothing"],
        wire_types=[qw.TYPE_SQLNULL],
        duckdb_typeofs=['"NULL"'],
        expected_columns=[[None, None, None]],
        expected_duckdb_exprs=[["NULL", "NULL", "NULL"]],
        expected_duckdb_texts=[["NULL", "NULL", "NULL"]],
        rows=3,
    ),
    ScalarCase(
        id="sqlnull_mixed",
        group="sqlnull",
        sql="SELECT CAST(1 AS INTEGER) AS a, NULL AS nothing, 'x' AS s",
        names=["a", "nothing", "s"],
        wire_types=[qw.TYPE_INTEGER, qw.TYPE_SQLNULL, qw.TYPE_VARCHAR],
        duckdb_typeofs=["INTEGER", '"NULL"', "VARCHAR"],
        expected_columns=[[1], [None], ["x"]],
        expected_duckdb_exprs=[["CAST(1 AS INTEGER)"], ["NULL"], ["'x'"]],
        expected_duckdb_texts=[["1"], ["NULL"], ["x"]],
        rows=1,
    ),
    ScalarCase(
        id="sqlnull_empty",
        group="sqlnull",
        sql="SELECT NULL AS nothing WHERE false",
        names=["nothing"],
        wire_types=[qw.TYPE_SQLNULL],
        duckdb_typeofs=['"NULL"'],
        expected_columns=[[]],
        expected_duckdb_exprs=[[]],
        expected_duckdb_texts=[[]],
        rows=0,
    ),
)

NESTED_CASES: tuple[ScalarCase, ...] = (
    ScalarCase(
        id="list_int_nulls",
        group="nested",
        sql="SELECT xs FROM (VALUES ([1, NULL, 3]), (NULL::INTEGER[]), ([]::INTEGER[])) AS t(xs)",
        names=["xs"],
        wire_types=[qw.ListType(qw.TYPE_INTEGER)],
        duckdb_typeofs=["INTEGER[]"],
        expected_columns=[[[1, None, 3], None, []]],
        expected_duckdb_exprs=[["[1, NULL, 3]", "NULL::INTEGER[]", "[]::INTEGER[]"]],
        expected_duckdb_texts=[["[1, NULL, 3]", "NULL", "[]"]],
        rows=3,
    ),
    ScalarCase(
        id="list_nested_2d",
        group="nested",
        sql="SELECT xs FROM (VALUES ([[1, 2], NULL, []]), (NULL::INTEGER[][]), ([]::INTEGER[][])) AS t(xs)",
        names=["xs"],
        wire_types=[qw.ListType(qw.ListType(qw.TYPE_INTEGER))],
        duckdb_typeofs=["INTEGER[][]"],
        expected_columns=[[[[1, 2], None, []], None, []]],
        expected_duckdb_exprs=[["[[1, 2], NULL, []]", "NULL::INTEGER[][]", "[]::INTEGER[][]"]],
        expected_duckdb_texts=[["[[1, 2], NULL, []]", "NULL", "[]"]],
        rows=3,
    ),
    ScalarCase(
        id="list_struct",
        group="nested",
        sql=(
            "SELECT xs FROM (VALUES "
            "([{'a': 1, 'b': 'x'}, NULL, {'a': NULL, 'b': 'z'}]), "
            "(NULL::STRUCT(a INTEGER, b VARCHAR)[]), "
            "([]::STRUCT(a INTEGER, b VARCHAR)[])) AS t(xs)"
        ),
        names=["xs"],
        wire_types=[qw.ListType(qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR))))],
        duckdb_typeofs=["STRUCT(a INTEGER, b VARCHAR)[]"],
        expected_columns=[[[{"a": 1, "b": "x"}, None, {"a": None, "b": "z"}], None, []]],
        expected_duckdb_exprs=[
            [
                "[{'a': 1, 'b': 'x'}, NULL, {'a': NULL, 'b': 'z'}]",
                "NULL::STRUCT(a INTEGER, b VARCHAR)[]",
                "[]::STRUCT(a INTEGER, b VARCHAR)[]",
            ]
        ],
        expected_duckdb_texts=[["[{'a': 1, 'b': x}, NULL, {'a': NULL, 'b': z}]", "NULL", "[]"]],
        rows=3,
    ),
    ScalarCase(
        id="struct_list_map",
        group="nested",
        sql=(
            "SELECT s FROM (VALUES "
            "({'xs': [1, NULL, 3], 'm': MAP(['k1', 'k2'], [10, NULL])}), "
            "({'xs': NULL::INTEGER[], 'm': MAP([]::VARCHAR[], []::INTEGER[])}), "
            "(NULL::STRUCT(xs INTEGER[], m MAP(VARCHAR, INTEGER)))) AS t(s)"
        ),
        names=["s"],
        wire_types=[
            qw.StructType(
                (
                    ("xs", qw.ListType(qw.TYPE_INTEGER)),
                    ("m", qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER)),
                )
            )
        ],
        duckdb_typeofs=["STRUCT(xs INTEGER[], m MAP(VARCHAR, INTEGER))"],
        expected_columns=[
            [
                {"xs": [1, None, 3], "m": [("k1", 10), ("k2", None)]},
                {"xs": None, "m": []},
                None,
            ]
        ],
        expected_duckdb_exprs=[
            [
                "{'xs': [1, NULL, 3], 'm': MAP(['k1', 'k2'], [10, NULL])}",
                "{'xs': NULL::INTEGER[], 'm': MAP([]::VARCHAR[], []::INTEGER[])}",
                "NULL::STRUCT(xs INTEGER[], m MAP(VARCHAR, INTEGER))",
            ]
        ],
        expected_duckdb_texts=[
            [
                "{'xs': [1, NULL, 3], 'm': {k1=10, k2=NULL}}",
                "{'xs': NULL, 'm': {}}",
                "NULL",
            ]
        ],
        rows=3,
    ),
    ScalarCase(
        id="map_varchar_list_int",
        group="nested",
        sql=(
            "SELECT m FROM (VALUES "
            "(MAP(['a', 'b'], [[1, NULL], []])), "
            "(MAP([]::VARCHAR[], []::INTEGER[][])), "
            "(NULL::MAP(VARCHAR, INTEGER[]))) AS t(m)"
        ),
        names=["m"],
        wire_types=[qw.MapType(qw.TYPE_VARCHAR, qw.ListType(qw.TYPE_INTEGER))],
        duckdb_typeofs=["MAP(VARCHAR, INTEGER[])"],
        expected_columns=[[ [("a", [1, None]), ("b", [])], [], None ]],
        expected_duckdb_exprs=[
            [
                "MAP(['a', 'b'], [[1, NULL], []])",
                "MAP([]::VARCHAR[], []::INTEGER[][])",
                "NULL::MAP(VARCHAR, INTEGER[])",
            ]
        ],
        expected_duckdb_texts=[["{a=[1, NULL], b=[]}", "{}", "NULL"]],
        rows=3,
    ),
    ScalarCase(
        id="list_of_maps",
        group="nested",
        sql=(
            "SELECT xs FROM (VALUES "
            "([MAP(['a'], [1]), NULL, MAP([]::VARCHAR[], []::INTEGER[])]), "
            "(NULL::MAP(VARCHAR, INTEGER)[]), "
            "([]::MAP(VARCHAR, INTEGER)[])) AS t(xs)"
        ),
        names=["xs"],
        wire_types=[qw.ListType(qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER))],
        duckdb_typeofs=["MAP(VARCHAR, INTEGER)[]"],
        expected_columns=[[ [[("a", 1)], None, []], None, [] ]],
        expected_duckdb_exprs=[
            [
                "[MAP(['a'], [1]), NULL, MAP([]::VARCHAR[], []::INTEGER[])]",
                "NULL::MAP(VARCHAR, INTEGER)[]",
                "[]::MAP(VARCHAR, INTEGER)[]",
            ]
        ],
        expected_duckdb_texts=[["[{a=1}, NULL, {}]", "NULL", "[]"]],
        rows=3,
    ),
    ScalarCase(
        id="list_dec38_18",
        group="nested",
        sql=(
            "SELECT ds FROM (VALUES "
            "([CAST('-12.34' AS DECIMAL(38,18)), NULL, CAST('0' AS DECIMAL(38,18))]), "
            "(NULL::DECIMAL(38,18)[]), "
            "([]::DECIMAL(38,18)[])) AS t(ds)"
        ),
        names=["ds"],
        wire_types=[qw.ListType(qw.DecimalType(38, 18))],
        duckdb_typeofs=["DECIMAL(38,18)[]"],
        expected_columns=[[[-12340000000000000000, None, 0], None, []]],
        expected_duckdb_exprs=[
            [
                "[CAST('-12.34' AS DECIMAL(38,18)), NULL, CAST('0' AS DECIMAL(38,18))]",
                "NULL::DECIMAL(38,18)[]",
                "[]::DECIMAL(38,18)[]",
            ]
        ],
        expected_duckdb_texts=[["[-12.340000000000000000, NULL, 0.000000000000000000]", "NULL", "[]"]],
        rows=3,
    ),
    ScalarCase(
        id="list_interval",
        group="nested",
        sql=(
            "SELECT ivs FROM (VALUES "
            "([INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6.000007 seconds', NULL, INTERVAL '-2 months -5 days -123456 microseconds']), "
            "(NULL::INTERVAL[]), "
            "([]::INTERVAL[])) AS t(ivs)"
        ),
        names=["ivs"],
        wire_types=[qw.ListType(qw.TYPE_INTERVAL)],
        duckdb_typeofs=["INTERVAL[]"],
        expected_columns=[[[qw.IntervalValue(14, 3, 14706000007), None, qw.IntervalValue(-2, -5, -123456)], None, []]],
        expected_duckdb_exprs=[
            [
                "[INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6.000007 seconds', NULL, INTERVAL '-2 months -5 days -123456 microseconds']",
                "NULL::INTERVAL[]",
                "[]::INTERVAL[]",
            ]
        ],
        expected_duckdb_texts=[
            ["['1 year 2 months 3 days 04:05:06.000007', NULL, '-2 months -5 days -00:00:00.123456']", "NULL", "[]"]
        ],
        rows=3,
    ),
    ScalarCase(
        id="list_sqlnull",
        group="nested",
        sql="SELECT xs FROM (VALUES ([NULL, NULL]), (NULL), ([])) AS t(xs)",
        names=["xs"],
        wire_types=[qw.ListType(qw.TYPE_SQLNULL)],
        duckdb_typeofs=['"NULL"[]'],
        expected_columns=[[[None, None], None, []]],
        expected_duckdb_exprs=[["[NULL, NULL]", "NULL", "[]"]],
        expected_duckdb_texts=[["[NULL, NULL]", "NULL", "[]"]],
        rows=3,
    ),
    ScalarCase(
        id="struct_scalars_nested",
        group="nested",
        sql="SELECT {'d': CAST('12.34' AS DECIMAL(38,18)), 'iv': INTERVAL '1 day', 'n': NULL, 'ok': true} AS st",
        names=["st"],
        wire_types=[
            qw.StructType(
                (
                    ("d", qw.DecimalType(38, 18)),
                    ("iv", qw.TYPE_INTERVAL),
                    ("n", qw.TYPE_SQLNULL),
                    ("ok", qw.TYPE_BOOLEAN),
                )
            )
        ],
        duckdb_typeofs=['STRUCT(d DECIMAL(38,18), iv INTERVAL, n "NULL", ok BOOLEAN)'],
        expected_columns=[[{"d": 12340000000000000000, "iv": qw.IntervalValue(0, 1, 0), "n": None, "ok": True}]],
        expected_duckdb_exprs=[["{'d': CAST('12.34' AS DECIMAL(38,18)), 'iv': INTERVAL '1 day', 'n': NULL, 'ok': true}"]],
        expected_duckdb_texts=[["{'d': 12.340000000000000000, 'iv': 1 day, 'n': NULL, 'ok': true}"]],
        rows=1,
    ),
    ScalarCase(
        id="map_dec_iv",
        group="nested",
        sql="SELECT MAP(['d1', 'd2'], [CAST('12.34' AS DECIMAL(38,18)), NULL]) AS md, MAP(['iv1'], [INTERVAL '1 day']) AS miv",
        names=["md", "miv"],
        wire_types=[
            qw.MapType(qw.TYPE_VARCHAR, qw.DecimalType(38, 18)),
            qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTERVAL),
        ],
        duckdb_typeofs=["MAP(VARCHAR, DECIMAL(38,18))", "MAP(VARCHAR, INTERVAL)"],
        expected_columns=[
            [[("d1", 12340000000000000000), ("d2", None)]],
            [[("iv1", qw.IntervalValue(0, 1, 0))]],
        ],
        expected_duckdb_exprs=[
            ["MAP(['d1', 'd2'], [CAST('12.34' AS DECIMAL(38,18)), NULL])"],
            ["MAP(['iv1'], [INTERVAL '1 day'])"],
        ],
        expected_duckdb_texts=[["{d1=12.340000000000000000, d2=NULL}"], ["{iv1=1 day}"]],
        rows=1,
    ),
    ScalarCase(
        id="nested_empty_list_struct",
        group="nested",
        sql="SELECT [{'a': 1, 'b': 'x'}] AS xs WHERE false",
        names=["xs"],
        wire_types=[qw.ListType(qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR))))],
        duckdb_typeofs=["STRUCT(a INTEGER, b VARCHAR)[]"],
        expected_columns=[[]],
        expected_duckdb_exprs=[[]],
        expected_duckdb_texts=[[]],
        rows=0,
    ),
    ScalarCase(
        id="nested_empty_struct_map",
        group="nested",
        sql="SELECT {'xs': [1], 'm': MAP(['k'], [1])} AS st, MAP(['k'], [[1]]) AS m WHERE false",
        names=["st", "m"],
        wire_types=[
            qw.StructType(
                (
                    ("xs", qw.ListType(qw.TYPE_INTEGER)),
                    ("m", qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER)),
                )
            ),
            qw.MapType(qw.TYPE_VARCHAR, qw.ListType(qw.TYPE_INTEGER)),
        ],
        duckdb_typeofs=["STRUCT(xs INTEGER[], m MAP(VARCHAR, INTEGER))", "MAP(VARCHAR, INTEGER[])"],
        expected_columns=[[], []],
        expected_duckdb_exprs=[[], []],
        expected_duckdb_texts=[[], []],
        rows=0,
    ),
)


def _scalar_cases_for(group: str) -> list[ScalarCase]:
    return [c for c in SCALAR_CASES if c.group == group]


def _flatten_prepared_and_fetched(
    client: qw.QuackWireClient,
    case: ScalarCase,
    *,
    inline_rows: int | None,
) -> list[list[Any]]:
    prep = client.prepare(case.sql, inline_rows=inline_rows)
    assert isinstance(prep.response.body, qw.Prepared), (
        f"{case.id} (inline_rows={inline_rows}) PREPARE failed: {prep.response.body!r}"
    )
    pb = prep.response.body
    assert pb.names == case.names, f"{case.id} names {pb.names} != {case.names}"
    assert pb.types == case.wire_types, f"{case.id} types {pb.types} != {case.wire_types}"

    cols: list[list[Any]] = [[] for _ in case.wire_types]
    for ch in pb.chunks:
        assert ch.types == case.wire_types
        for i, col in enumerate(ch.columns):
            cols[i].extend(col)

    if inline_rows == 0 and case.rows > 0:
        assert pb.more is True, f"{case.id} expected more=True for inline_rows=0"
        assert pb.chunks == [], f"{case.id} expected no inline chunks for inline_rows=0"

    if pb.more:
        batch_idx = 1
        while True:
            fx = client.fetch(pb.query_uuid, batch_idx, batch_idx - 1)
            assert isinstance(fx.response.body, qw.Fetched), (
                f"{case.id} FETCH({batch_idx}) failed: {fx.response.body!r}"
            )
            fb = fx.response.body
            if fb.chunk_count == 0:
                assert fb.batch_index is None and fb.total_batches == batch_idx - 1, fb
                break
            assert fb.batch_index == batch_idx, fb
            for ch in fb.chunks:
                assert ch.types == case.wire_types
                for i, col in enumerate(ch.columns):
                    cols[i].extend(col)
            batch_idx += 1
        ack = client.ack(pb.query_uuid)
        assert isinstance(ack.response.body, qw.Success), ack.response.body
    return cols


def _assert_duckdb_quack_query(
    duckdb_cli: str,
    port: int,
    query_arg: str,
    case: ScalarCase,
) -> None:
    esc_q = query_arg.replace("'", "''")
    desc_out = run(
        duckdb_cli,
        f"LOAD quack; DESCRIBE SELECT * FROM quack_query('quack:127.0.0.1:{port}', '{esc_q}', token = '{TOKEN}');",
    )
    got_schema = [(line.split("|")[0], line.split("|")[1]) for line in desc_out.splitlines() if line]
    expected_schema = list(zip(case.names, case.duckdb_typeofs))
    assert got_schema == expected_schema, f"{case.id} DESCRIBE {got_schema!r} != {expected_schema!r}"

    if case.rows == 0:
        cnt = run(
            duckdb_cli,
            f"LOAD quack; SELECT count(*) FROM quack_query('quack:127.0.0.1:{port}', '{esc_q}', token = '{TOKEN}');",
        )
        assert cnt == "0", f"{case.id} expected 0 rows, got {cnt!r}"
        return

    quoted_names = [f'"{n}"' for n in case.names]
    exp_col_names = [f"__exp_{i}" for i in range(len(case.names))]
    value_tuples = []
    for r_idx in range(case.rows):
        row_exprs = [str(r_idx)] + [case.expected_duckdb_exprs[c_idx][r_idx] for c_idx in range(len(case.names))]
        value_tuples.append("(" + ", ".join(row_exprs) + ")")

    check_selects = []
    for c_idx, qname in enumerate(quoted_names):
        ename = exp_col_names[c_idx]
        check_selects.extend(
            [
                f"got.{qname}",
                f"typeof(got.{qname})",
                f"got.{qname} IS NULL",
                f"got.{qname} IS NOT DISTINCT FROM expected.{ename}",
            ]
        )

    sql = (
        "LOAD quack;\n"
        "WITH got AS (\n"
        f"  SELECT row_number() OVER () - 1 AS __idx, {', '.join(quoted_names)}\n"
        f"  FROM quack_query('quack:127.0.0.1:{port}', '{esc_q}', token = '{TOKEN}')\n"
        "),\n"
        f"expected(__idx, {', '.join(exp_col_names)}) AS (\n"
        f"  VALUES {', '.join(value_tuples)}\n"
        ")\n"
        f"SELECT COALESCE(got.__idx, expected.__idx), {', '.join(check_selects)}\n"
        "FROM got FULL OUTER JOIN expected USING (__idx)\n"
        "ORDER BY 1;"
    )
    out = run(duckdb_cli, sql)
    lines = out.splitlines() if out else []
    assert len(lines) == case.rows, f"{case.id} row count {len(lines)} != {case.rows}: {lines!r}"
    for r_idx, line in enumerate(lines):
        fields = line.split("|")
        expected_fields = [str(r_idx)]
        for c_idx in range(len(case.names)):
            is_null = case.expected_columns[c_idx][r_idx] is None
            expected_fields.extend(
                [
                    case.expected_duckdb_texts[c_idx][r_idx],
                    case.duckdb_typeofs[c_idx],
                    "true" if is_null else "false",
                    "true",
                ]
            )
        assert fields == expected_fields, f"{case.id} row {r_idx}: {fields!r} != {expected_fields!r}"


@contextmanager
def wire_server(prepare_fn: Callable[[str, qw.QueryId, str], tuple[qw.Prepared, list[qw.Fetched]] | bytes]):
    """Minimal HTTP Quack v3 mock server using quack_wire codecs."""
    lock = threading.Lock()
    streams: dict[tuple[str, int, int], list[qw.Fetched]] = {}
    conn_counter = [0]

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:  # noqa: N802
            payload = b"ok"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw_req = self.rfile.read(length)
            req = qw.decode_message(raw_req)
            body = req.body
            if isinstance(body, qw.Connect):
                if body.token != TOKEN:
                    reply = qw.encode_message(
                        qw.Message(
                            body=qw.RemoteError(
                                message="Authentication failed",
                                kind="Invalid Input",
                                details=[],
                                invalidates=False,
                            )
                        )
                    )
                else:
                    with lock:
                        conn_counter[0] += 1
                        cid = f"wire-conn-{conn_counter[0]}"
                    reply = qw.encode_message(
                        qw.Message(
                            connection=cid,
                            body=qw.Connected(
                                version="quack-wire-verifier",
                                platform="Python",
                                protocol=3,
                                heartbeat=body.heartbeat or 60,
                            ),
                        )
                    )
            elif isinstance(body, qw.Prepare):
                outcome = prepare_fn(body.sql, body.query_uuid, req.connection)
                if isinstance(outcome, bytes):
                    reply = outcome
                else:
                    prep, batches = outcome
                    if prep.more:
                        with lock:
                            streams[(req.connection, body.query_uuid.upper, body.query_uuid.lower)] = batches
                    reply = qw.encode_message(qw.Message(connection=req.connection, body=prep))
            elif isinstance(body, qw.Fetch):
                with lock:
                    batches = streams.get((req.connection, body.query_uuid.upper, body.query_uuid.lower))
                if batches is None:
                    reply = qw.encode_message(
                        qw.Message(
                            body=qw.RemoteError(
                                message="Result has been closed",
                                kind="Invalid Input",
                                details=[],
                                invalidates=False,
                            )
                        )
                    )
                elif body.batch_index == 0 or body.batch_index > len(batches):
                    reply = qw.encode_message(
                        qw.Message(
                            body=qw.Fetched(
                                chunk_count=0,
                                total_batches=len(batches),
                                batch_index=None,
                                types=[],
                                chunks=[],
                            )
                        )
                    )
                else:
                    reply = qw.encode_message(qw.Message(body=batches[body.batch_index - 1]))
            elif isinstance(body, (qw.Ack, qw.Heartbeat, qw.Disconnect)):
                reply = qw.encode_message(qw.Message(body=qw.Success()))
            else:
                reply = qw.encode_message(
                    qw.Message(
                        body=qw.RemoteError(
                            message=f"Unsupported tag {req.tag}",
                            kind="Not implemented",
                            details=[],
                            invalidates=False,
                        )
                    )
                )

            self.send_response(200)
            self.send_header("Content-Type", MEDIA)
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as srv:
        srv.daemon_threads = True
        worker = threading.Thread(target=srv.serve_forever, daemon=True)
        worker.start()
        try:
            yield srv.server_port
        finally:
            srv.shutdown()
            worker.join(timeout=5)


def _wire_server_cases() -> dict[str, tuple[ScalarCase, bool, bool]]:
    """Map synthetic wire-server keys -> (ScalarCase, use_fetch, use_constant)."""
    cases: dict[str, tuple[ScalarCase, bool, bool]] = {}
    for c in SCALAR_CASES:
        cases[f"wire:{c.id}:inline"] = (c, False, False)
    # Multi-batch FETCH (more=True) with DECIMAL(38,18), INTERVAL, and SQLNULL
    for cid in ("decimal_38_18", "interval", "sqlnull_multi"):
        c = next(x for x in SCALAR_CASES if x.id == cid)
        cases[f"wire:{cid}:fetch"] = (c, True, False)
    # Explicit 0-row Chunk(rows=0, ...)
    for cid in ("decimal_38_18_empty", "interval_empty", "sqlnull_empty"):
        c = next(x for x in SCALAR_CASES if x.id == cid)
        cases[f"wire:{cid}:chunk0"] = (c, False, False)
    # CONSTANT_VECTOR (2048 rows) for DECIMAL(4,2), INTERVAL, SQLNULL
    cases["wire:const_decimal_4_2"] = (
        ScalarCase(
            id="const_decimal_4_2",
            group="decimal",
            sql="wire:const_decimal_4_2",
            names=["d"],
            wire_types=[qw.DecimalType(4, 2)],
            duckdb_typeofs=["DECIMAL(4,2)"],
            expected_columns=[[1234] * 2048],
            expected_duckdb_exprs=[["CAST('12.34' AS DECIMAL(4,2))"]],
            expected_duckdb_texts=[["12.34"]],
            rows=2048,
        ),
        False,
        True,
    )
    cases["wire:const_interval"] = (
        ScalarCase(
            id="const_interval",
            group="interval",
            sql="wire:const_interval",
            names=["iv"],
            wire_types=[qw.TYPE_INTERVAL],
            duckdb_typeofs=["INTERVAL"],
            expected_columns=[[qw.IntervalValue(0, 1, 0)] * 2048],
            expected_duckdb_exprs=[["INTERVAL '1 day'"]],
            expected_duckdb_texts=[["1 day"]],
            rows=2048,
        ),
        False,
        True,
    )
    cases["wire:const_sqlnull"] = (
        ScalarCase(
            id="const_sqlnull",
            group="sqlnull",
            sql="wire:const_sqlnull",
            names=["nothing"],
            wire_types=[qw.TYPE_SQLNULL],
            duckdb_typeofs=['"NULL"'],
            expected_columns=[[None] * 2048],
            expected_duckdb_exprs=[["NULL"]],
            expected_duckdb_texts=[["NULL"]],
            rows=2048,
        ),
        False,
        True,
    )
    return cases


def _wire_nested_server_cases() -> dict[str, tuple[ScalarCase, bool, bool]]:
    """Map synthetic nested wire-server keys -> (ScalarCase, use_fetch, use_constant)."""
    cases: dict[str, tuple[ScalarCase, bool, bool]] = {}
    for c in NESTED_CASES:
        cases[f"wire:{c.id}:inline"] = (c, False, False)
    for cid in (
        "list_int_nulls",
        "list_struct",
        "struct_list_map",
        "map_varchar_list_int",
        "list_dec38_18",
        "list_interval",
        "list_sqlnull",
    ):
        c = next(x for x in NESTED_CASES if x.id == cid)
        cases[f"wire:{cid}:fetch"] = (c, True, False)
    for cid in ("nested_empty_list_struct", "nested_empty_struct_map"):
        c = next(x for x in NESTED_CASES if x.id == cid)
        cases[f"wire:{cid}:chunk0"] = (c, False, False)
    const_specs = (
        (
            "const_list_int",
            ["xs"],
            [qw.ListType(qw.TYPE_INTEGER)],
            ["INTEGER[]"],
            [1, None, 3],
            "[1, NULL, 3]",
            "[1, NULL, 3]",
        ),
        (
            "const_list_null",
            ["xs"],
            [qw.ListType(qw.TYPE_INTEGER)],
            ["INTEGER[]"],
            None,
            "NULL::INTEGER[]",
            "NULL",
        ),
        (
            "const_list_empty",
            ["xs"],
            [qw.ListType(qw.TYPE_INTEGER)],
            ["INTEGER[]"],
            [],
            "[]::INTEGER[]",
            "[]",
        ),
        (
            "const_struct",
            ["st"],
            [qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR)))],
            ["STRUCT(a INTEGER, b VARCHAR)"],
            {"a": 1, "b": "x"},
            "{'a': 1, 'b': 'x'}",
            "{'a': 1, 'b': x}",
        ),
        (
            "const_struct_null",
            ["st"],
            [qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR)))],
            ["STRUCT(a INTEGER, b VARCHAR)"],
            None,
            "NULL::STRUCT(a INTEGER, b VARCHAR)",
            "NULL",
        ),
        (
            "const_map",
            ["m"],
            [qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER)],
            ["MAP(VARCHAR, INTEGER)"],
            [("k", 1)],
            "MAP(['k'], [1])",
            "{k=1}",
        ),
        (
            "const_map_null",
            ["m"],
            [qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER)],
            ["MAP(VARCHAR, INTEGER)"],
            None,
            "NULL::MAP(VARCHAR, INTEGER)",
            "NULL",
        ),
    )
    for cid, names, wtypes, typeofs, val, dexpr, dtext in const_specs:
        cases[f"wire:{cid}"] = (
            ScalarCase(
                id=cid,
                group="nested",
                sql=f"wire:{cid}",
                names=names,
                wire_types=wtypes,
                duckdb_typeofs=typeofs,
                expected_columns=[[val] * 2048],
                expected_duckdb_exprs=[[dexpr]],
                expected_duckdb_texts=[[dtext]],
                rows=2048,
            ),
            False,
            True,
        )
    return cases


def _build_wire_server_response(
    key: str,
    qid: qw.QueryId,
    cases_map: dict[str, tuple[ScalarCase, bool, bool]],
) -> tuple[qw.Prepared, list[qw.Fetched]]:
    case, use_fetch, use_constant = cases_map[key]
    if case.rows == 0:
        if key.endswith(":chunk0"):
            chunks = [qw.Chunk(rows=0, types=case.wire_types, columns=[[] for _ in case.wire_types])]
        else:
            chunks = []
        return qw.Prepared(types=case.wire_types, names=case.names, more=False, chunks=chunks, query_uuid=qid), []

    const_cols = {0} if use_constant else set()
    chunk = qw.Chunk(
        rows=case.rows,
        types=case.wire_types,
        columns=case.expected_columns,
        constant_columns=const_cols,
    )
    if use_fetch:
        # Split rows across 2 FETCH batches (requires rows >= 2)
        split = case.rows // 2
        c1 = qw.Chunk(rows=split, types=case.wire_types, columns=[col[:split] for col in case.expected_columns])
        c2 = qw.Chunk(
            rows=case.rows - split,
            types=case.wire_types,
            columns=[col[split:] for col in case.expected_columns],
        )
        b1 = qw.Fetched(chunk_count=1, total_batches=None, batch_index=1, types=case.wire_types, chunks=[c1])
        b2 = qw.Fetched(chunk_count=1, total_batches=None, batch_index=2, types=case.wire_types, chunks=[c2])
        return qw.Prepared(types=case.wire_types, names=case.names, more=True, chunks=[], query_uuid=qid), [b1, b2]

    return qw.Prepared(types=case.wire_types, names=case.names, more=False, chunks=[chunk], query_uuid=qid), []


def _run_moonbit_query(
    moonbit_cli: str,
    port: int,
    sql: str,
    env: dict[str, str],
    *,
    inline_rows: int | None = None,
) -> dict[str, Any]:
    cmd = [moonbit_cli, "query"]
    if inline_rows is not None:
        cmd.extend(["--inline-rows", str(inline_rows)])
    cmd.extend([f"http://127.0.0.1:{port}", sql])
    proc = subprocess.run(
        cmd,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"native_cli query exited {proc.returncode} for {sql!r}: "
            f"stderr={proc.stderr.strip()!r} stdout={proc.stdout.strip()!r}"
        )
    return parse_moonbit_query_result(proc.stdout)


def scenario_moonbit_to_duckdb_scalars(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
    *,
    group: str,
    subdir: str,
) -> dict[str, Any]:
    cases = _scalar_cases_for(group)
    checked: list[str] = []
    with duckdb_server(duckdb_cli) as (peer_port, _):
        with recorder(peer_port, out_dir / subdir) as (port, records):
            for case in cases:
                parsed = _run_moonbit_query(moonbit_cli, port, case.sql, env)
                cols = extract_moonbit_columns(
                    parsed,
                    expected_names=case.names,
                    expected_types=case.wire_types,
                )
                assert cols == case.expected_columns, f"{case.id} mismatch: {cols!r} != {case.expected_columns!r}"
                checked.append(case.id)
        assert all(r.get("http") == 200 and "decode_error" not in r for r in records), records
        errors = [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE]
        assert not errors, f"unexpected error responses: {errors}"
        return {"cases": checked, "wire_exchanges": len(records)}


def scenario_duckdb_to_moonbit_scalars(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
    *,
    group: str,
    subdir: str,
) -> dict[str, Any]:
    cases = _scalar_cases_for(group)
    checked: list[str] = []
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / subdir) as (port, records):
            for case in cases:
                _assert_duckdb_quack_query(duckdb_cli, port, case.sql, case)
                checked.append(case.id)
        assert all(r.get("http") == 200 and "decode_error" not in r for r in records), records
        errors = [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE]
        assert not errors, f"unexpected error responses: {errors}"
        return {"cases": checked, "wire_exchanges": len(records)}


def _run_wire_typed_suite(
    peer_cm: Any,
    out_dir: Path,
    subdir: str,
    *,
    cases: tuple[ScalarCase, ...],
    const_probes: tuple[tuple[str, str, qw.LogicalType, Any], ...],
    check_constant_encoding: bool = False,
    fetch_case: ScalarCase | None = None,
) -> dict[str, Any]:
    checked: list[str] = []
    with peer_cm as (peer_port, _):
        with recorder(peer_port, out_dir / subdir) as (port, records):
            client = qw.QuackWireClient("127.0.0.1", port, timeout=30.0)
            conn = client.connect(TOKEN)
            assert isinstance(conn.response.body, qw.Connected), conn.response.body
            for case in cases:
                inline_cols = _flatten_prepared_and_fetched(client, case, inline_rows=None)
                assert inline_cols == case.expected_columns, (
                    f"{case.id} (inline) {inline_cols!r} != {case.expected_columns!r}"
                )
                fetch_cols = _flatten_prepared_and_fetched(client, case, inline_rows=0)
                assert fetch_cols == case.expected_columns, (
                    f"{case.id} (inline_rows=0) {fetch_cols!r} != {case.expected_columns!r}"
                )
                checked.append(case.id)

            for probe_id, probe_sql, exp_type, exp_val in const_probes:
                p = client.prepare(probe_sql)
                assert isinstance(p.response.body, qw.Prepared), f"{probe_id} failed: {p.response.body!r}"
                assert p.response.body.types == [exp_type], p.response.body.types
                if check_constant_encoding and p.response.body.chunks:
                    assert 0 in p.response.body.chunks[0].constant_columns, (
                        f"{probe_id} expected DuckDB CONSTANT_VECTOR encoding=2"
                    )
                vals = [v for ch in p.response.body.chunks for v in ch.columns[0]]
                assert vals == [exp_val] * 2048, f"{probe_id} length={len(vals)}"
                checked.append(probe_id)

            extra: dict[str, Any] = {}
            if fetch_case is not None:
                multi_cols = _flatten_prepared_and_fetched(client, fetch_case, inline_rows=0)
                assert multi_cols == fetch_case.expected_columns, f"{fetch_case.id} mismatch"
                checked.append(fetch_case.id)
                extra["fetch_rows"] = fetch_case.rows

            assert isinstance(client.disconnect().response.body, qw.Success)
        _check_wire_trace(records)
        if fetch_case is not None:
            extra.update(verify_multibatch_fetch_trace(records, require_ordered_indices=True))
        return {"cases": checked, **extra, "wire_exchanges": len(records)}


def scenario_wire_to_scalars(
    peer_cm: Any,
    out_dir: Path,
    subdir: str,
) -> dict[str, Any]:
    return _run_wire_typed_suite(
        peer_cm,
        out_dir,
        subdir,
        cases=SCALAR_CASES,
        const_probes=(
            ("const_decimal_4_2", "SELECT CAST('12.34' AS DECIMAL(4,2)) AS d FROM range(2048)", qw.DecimalType(4, 2), 1234),
            ("const_interval", "SELECT INTERVAL '1 day' AS iv FROM range(2048)", qw.TYPE_INTERVAL, qw.IntervalValue(0, 1, 0)),
            ("const_sqlnull", "SELECT NULL AS nothing FROM range(2048)", qw.TYPE_SQLNULL, None),
        ),
    )


def _nested_fetch_sql(rows: int) -> str:
    return (
        "SELECT CAST(i AS INTEGER) AS id, "
        "[CAST(i AS INTEGER), NULL] AS xs, "
        "{'n': CAST(i AS INTEGER), 's': CAST(i AS VARCHAR)} AS st, "
        "MAP(['k'], [CAST(i AS INTEGER)]) AS m "
        f"FROM range({rows}) AS t(i) ORDER BY id"
    )


_NESTED_FETCH_NAMES = ["id", "xs", "st", "m"]
_NESTED_FETCH_TYPES: list[qw.LogicalType] = [
    qw.TYPE_INTEGER,
    qw.ListType(qw.TYPE_INTEGER),
    qw.StructType((("n", qw.TYPE_INTEGER), ("s", qw.TYPE_VARCHAR))),
    qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER),
]
_NESTED_FETCH_TYPEOFS = [
    "INTEGER",
    "INTEGER[]",
    "STRUCT(n INTEGER, s VARCHAR)",
    "MAP(VARCHAR, INTEGER)",
]


def _expected_nested_fetch_columns(rows: int) -> list[list[Any]]:
    return [
        list(range(rows)),
        [[i, None] for i in range(rows)],
        [{"n": i, "s": str(i)} for i in range(rows)],
        [[("k", i)] for i in range(rows)],
    ]


def scenario_moonbit_to_duckdb_nested(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    setup_sql = "SET GLOBAL quack_prepare_inline_rows = 1;\nSET GLOBAL quack_target_batch_bytes = 8192;"
    checked: list[str] = []
    fetch_rows = 3000
    fetch_sql = _nested_fetch_sql(fetch_rows)
    with duckdb_server(duckdb_cli, setup_sql=setup_sql) as (peer_port, _):
        with recorder(peer_port, out_dir / "moonbit-to-duckdb-nested") as (port, records):
            for case in NESTED_CASES:
                parsed = _run_moonbit_query(moonbit_cli, port, case.sql, env)
                cols = extract_moonbit_columns(
                    parsed,
                    expected_names=case.names,
                    expected_types=case.wire_types,
                )
                assert cols == case.expected_columns, f"{case.id} mismatch: {cols!r} != {case.expected_columns!r}"
                checked.append(case.id)

            parsed_fetch = _run_moonbit_query(moonbit_cli, port, fetch_sql, env, inline_rows=0)
            fetch_cols = extract_moonbit_columns(
                parsed_fetch,
                expected_names=_NESTED_FETCH_NAMES,
                expected_types=_NESTED_FETCH_TYPES,
            )
            assert fetch_cols == _expected_nested_fetch_columns(fetch_rows), "nested FETCH row mismatch"
            checked.append("nested_fetch_deferred")
        trace_info = verify_multibatch_fetch_trace(records, require_ordered_indices=True)
        return {"cases": checked, "fetch_rows": fetch_rows, **trace_info, "wire_exchanges": len(records)}


def scenario_duckdb_to_moonbit_nested(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    checked: list[str] = []
    fetch_rows = 4500
    fetch_sql = _nested_fetch_sql(fetch_rows)
    esc_fetch_sql = fetch_sql.replace("'", "''")
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / "duckdb-to-moonbit-nested") as (port, records):
            for case in NESTED_CASES:
                _assert_duckdb_quack_query(duckdb_cli, port, case.sql, case)
                checked.append(case.id)

            desc_out = run(
                duckdb_cli,
                f"LOAD quack; DESCRIBE SELECT * FROM quack_query('quack:127.0.0.1:{port}', '{esc_fetch_sql}', token = '{TOKEN}');",
            )
            got_schema = [(line.split("|")[0], line.split("|")[1]) for line in desc_out.splitlines() if line]
            expected_schema = list(zip(_NESTED_FETCH_NAMES, _NESTED_FETCH_TYPEOFS))
            assert got_schema == expected_schema, f"nested_fetch DESCRIBE {got_schema!r} != {expected_schema!r}"

            diff_out = run(
                duckdb_cli,
                f"""
                LOAD quack;
                WITH got AS (
                  SELECT row_number() OVER () - 1 AS __idx, id, xs, st, m
                  FROM quack_query('quack:127.0.0.1:{port}', '{esc_fetch_sql}', token = '{TOKEN}')
                ),
                expected AS (
                  SELECT row_number() OVER () - 1 AS __idx, id, xs, st, m
                  FROM ({fetch_sql})
                )
                SELECT count(*),
                       count(*) FILTER (
                         WHERE typeof(got.id) = 'INTEGER'
                           AND typeof(got.xs) = 'INTEGER[]'
                           AND typeof(got.st) = 'STRUCT(n INTEGER, s VARCHAR)'
                           AND typeof(got.m) = 'MAP(VARCHAR, INTEGER)'
                           AND got.id IS NOT DISTINCT FROM expected.id
                           AND got.xs IS NOT DISTINCT FROM expected.xs
                           AND got.st IS NOT DISTINCT FROM expected.st
                           AND got.m IS NOT DISTINCT FROM expected.m
                       )
                FROM got FULL OUTER JOIN expected USING (__idx);
                """,
            )
            assert diff_out == f"{fetch_rows}|{fetch_rows}", f"nested_fetch mismatch: {diff_out!r}"
            checked.append("nested_fetch_deferred")
        trace_info = verify_multibatch_fetch_trace(records, expected_data_batches=2, require_ordered_indices=False)
        return {"cases": checked, "fetch_rows": fetch_rows, **trace_info, "wire_exchanges": len(records)}


def scenario_wire_to_nested(
    peer_cm: Any,
    out_dir: Path,
    subdir: str,
    *,
    is_upstream: bool,
) -> dict[str, Any]:
    fetch_rows = 3000 if is_upstream else 4500
    fetch_case = ScalarCase(
        id="nested_fetch_deferred",
        group="nested",
        sql=_nested_fetch_sql(fetch_rows),
        names=_NESTED_FETCH_NAMES,
        wire_types=_NESTED_FETCH_TYPES,
        duckdb_typeofs=_NESTED_FETCH_TYPEOFS,
        expected_columns=_expected_nested_fetch_columns(fetch_rows),
        expected_duckdb_exprs=[],
        expected_duckdb_texts=[],
        rows=fetch_rows,
    )
    return _run_wire_typed_suite(
        peer_cm,
        out_dir,
        subdir,
        cases=NESTED_CASES,
        const_probes=(
            ("const_list_int", "SELECT [1, NULL, 3] AS xs FROM range(2048)", qw.ListType(qw.TYPE_INTEGER), [1, None, 3]),
            ("const_list_null", "SELECT NULL::INTEGER[] AS xs FROM range(2048)", qw.ListType(qw.TYPE_INTEGER), None),
            ("const_list_empty", "SELECT []::INTEGER[] AS xs FROM range(2048)", qw.ListType(qw.TYPE_INTEGER), []),
            (
                "const_struct",
                "SELECT {'a': 1, 'b': 'x'} AS st FROM range(2048)",
                qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR))),
                {"a": 1, "b": "x"},
            ),
            (
                "const_struct_null",
                "SELECT NULL::STRUCT(a INTEGER, b VARCHAR) AS st FROM range(2048)",
                qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR))),
                None,
            ),
            ("const_map", "SELECT MAP(['k'], [1]) AS m FROM range(2048)", qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER), [("k", 1)]),
            ("const_map_null", "SELECT NULL::MAP(VARCHAR, INTEGER) AS m FROM range(2048)", qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER), None),
        ),
        check_constant_encoding=is_upstream,
        fetch_case=fetch_case,
    )


def _run_from_wire_duckdb_cases(
    duckdb_cli: str,
    out_dir: Path,
    subdir: str,
    cases_map: dict[str, tuple[ScalarCase, bool, bool]],
) -> dict[str, Any]:
    checked: list[str] = []

    def prepare_fn(sql: str, qid: qw.QueryId, _conn: str) -> tuple[qw.Prepared, list[qw.Fetched]]:
        return _build_wire_server_response(sql, qid, cases_map)

    with wire_server(prepare_fn) as peer_port:
        with recorder(peer_port, out_dir / subdir) as (port, records):
            for key, (case, _use_fetch, use_const) in cases_map.items():
                if use_const:
                    esc_q = key.replace("'", "''")
                    desc = run(
                        duckdb_cli,
                        f"LOAD quack; DESCRIBE SELECT * FROM quack_query('quack:127.0.0.1:{port}', '{esc_q}', token = '{TOKEN}');",
                    )
                    got_schema = [(l.split("|")[0], l.split("|")[1]) for l in desc.splitlines() if l]
                    assert got_schema == list(zip(case.names, case.duckdb_typeofs)), got_schema
                    col_q = f'"{case.names[0]}"'
                    exp_expr = case.expected_duckdb_exprs[0][0]
                    check = run(
                        duckdb_cli,
                        f"LOAD quack; SELECT count(*), count(*) FILTER (WHERE typeof({col_q}) = '{case.duckdb_typeofs[0].replace(chr(39), chr(39)*2)}' AND {col_q} IS NOT DISTINCT FROM {exp_expr}) FROM quack_query('quack:127.0.0.1:{port}', '{esc_q}', token = '{TOKEN}');",
                    )
                    assert check == f"{case.rows}|{case.rows}", f"{key}: {check!r}"
                else:
                    _assert_duckdb_quack_query(duckdb_cli, port, key, case)
                checked.append(key)
        _check_wire_trace(records)
        return {"cases": checked, "wire_exchanges": len(records)}


def _run_from_wire_moonbit_cases(
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
    subdir: str,
    cases_map: dict[str, tuple[ScalarCase, bool, bool]],
) -> dict[str, Any]:
    checked: list[str] = []

    def prepare_fn(sql: str, qid: qw.QueryId, _conn: str) -> tuple[qw.Prepared, list[qw.Fetched]]:
        return _build_wire_server_response(sql, qid, cases_map)

    with wire_server(prepare_fn) as peer_port:
        with recorder(peer_port, out_dir / subdir) as (port, records):
            for key, (case, _use_fetch, _use_const) in cases_map.items():
                parsed = _run_moonbit_query(moonbit_cli, port, key, env)
                cols = extract_moonbit_columns(
                    parsed,
                    expected_names=case.names,
                    expected_types=case.wire_types,
                )
                assert cols == case.expected_columns, f"{key} mismatch: {len(cols[0])} rows"
                checked.append(key)
        _check_wire_trace(records)
        return {"cases": checked, "wire_exchanges": len(records)}


def scenario_from_wire_duckdb(duckdb_cli: str, out_dir: Path) -> dict[str, Any]:
    return _run_from_wire_duckdb_cases(duckdb_cli, out_dir, "duckdb-from-wire-scalars", _wire_server_cases())


def scenario_from_wire_moonbit(moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    return _run_from_wire_moonbit_cases(
        moonbit_cli, out_dir, env, "moonbit-from-wire-scalars", _wire_server_cases()
    )


def scenario_from_wire_duckdb_nested(duckdb_cli: str, out_dir: Path) -> dict[str, Any]:
    return _run_from_wire_duckdb_cases(duckdb_cli, out_dir, "duckdb-from-wire-nested", _wire_nested_server_cases())


def scenario_from_wire_moonbit_nested(moonbit_cli: str, out_dir: Path, env: dict[str, str]) -> dict[str, Any]:
    return _run_from_wire_moonbit_cases(
        moonbit_cli, out_dir, env, "moonbit-from-wire-nested", _wire_nested_server_cases()
    )


# ---------------------------------------------------------------------------
# Issue #3 PR 3: DICTIONARY_VECTOR (3) and SEQUENCE_VECTOR (4)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VectorCase:
    id: str
    sql: str
    names: list[str]
    wire_types: list[qw.LogicalType]
    duckdb_typeofs: list[str]
    expected_columns: list[list[Any]]
    rows: int
    expected_duckdb_sql: str | None = None
    expected_encodings: tuple[int, ...] = ()
    inline_rows: int | None = None
    vector_spec: qw.VectorSpec | None = None
    use_fetch: bool = False
    chunk0: bool = False


def _trace_encodings(records: list[dict[str, Any]]) -> list[int]:
    seen: set[int] = set()
    for rec in records:
        for enc in rec.get("vector_encodings", ()):
            seen.add(int(enc))
    return sorted(seen)


def _trace_prepare_segments(records: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    prep_idxs = [
        idx
        for idx, rec in enumerate(records)
        if rec.get("request_tag") == qw.MSG_PREPARE_REQUEST
        and rec.get("response_tag") == qw.MSG_PREPARE_RESPONSE
    ]
    segments: list[list[dict[str, Any]]] = []
    for pos, start in enumerate(prep_idxs):
        end = prep_idxs[pos + 1] if pos + 1 < len(prep_idxs) else len(records)
        segments.append(records[start:end])
    return segments


def _assert_duckdb_vector_query(
    duckdb_cli: str,
    port: int,
    query_arg: str,
    case: VectorCase,
) -> None:
    esc_q = query_arg.replace("'", "''")
    desc_out = run(
        duckdb_cli,
        f"LOAD quack; DESCRIBE SELECT * FROM quack_query('quack:127.0.0.1:{port}', '{esc_q}', token = '{TOKEN}');",
    )
    got_schema = [(line.split("|")[0], line.split("|")[1]) for line in desc_out.splitlines() if line]
    expected_schema = list(zip(case.names, case.duckdb_typeofs))
    assert got_schema == expected_schema, f"{case.id} DESCRIBE {got_schema!r} != {expected_schema!r}"

    if case.rows == 0:
        cnt = run(
            duckdb_cli,
            f"LOAD quack; SELECT count(*) FROM quack_query('quack:127.0.0.1:{port}', '{esc_q}', token = '{TOKEN}');",
        )
        assert cnt == "0", f"{case.id} expected 0 rows, got {cnt!r}"
        return

    assert case.expected_duckdb_sql is not None, f"{case.id} missing expected_duckdb_sql"
    quoted_names = [f'"{n}"' for n in case.names]
    checks = []
    for n, qn, dtype in zip(case.names, quoted_names, case.duckdb_typeofs):
        esc_t = dtype.replace("'", "''")
        checks.append(
            f"typeof(got.{qn}) = '{esc_t}' AND got.{qn} IS NOT DISTINCT FROM expected.{qn}"
        )
    sql = (
        "LOAD quack;\n"
        "WITH got AS (\n"
        f"  SELECT row_number() OVER () - 1 AS __idx, {', '.join(quoted_names)}\n"
        f"  FROM quack_query('quack:127.0.0.1:{port}', '{esc_q}', token = '{TOKEN}')\n"
        "),\n"
        "expected AS (\n"
        f"  SELECT row_number() OVER () - 1 AS __idx, {', '.join(quoted_names)}\n"
        f"  FROM ({case.expected_duckdb_sql})\n"
        ")\n"
        "SELECT count(*),\n"
        f"       count(*) FILTER (WHERE {' AND '.join(checks)})\n"
        "FROM got FULL OUTER JOIN expected USING (__idx);"
    )
    diff_out = run(duckdb_cli, sql)
    assert diff_out == f"{case.rows}|{case.rows}", f"{case.id} mismatch: {diff_out!r}"


def _duckdb_live_vector_cases() -> tuple[VectorCase, ...]:
    seq_2048_neg = list(range(5000, 5000 - 2048 * 3, -3))
    seq_small_neg = list(range(100, -100, -3))
    seq_big_neg = list(range(10000, -10000, -3))
    return (
        VectorCase(
            id="duckdb_seq_range_2048",
            sql="SELECT i FROM range(2048) AS t(i)",
            names=["i"],
            wire_types=[qw.TYPE_BIGINT],
            duckdb_typeofs=["BIGINT"],
            expected_columns=[list(range(2048))],
            rows=2048,
            expected_encodings=(qw.VECTOR_SEQUENCE,),
        ),
        VectorCase(
            id="duckdb_seq_neg_step_2048",
            sql="SELECT i FROM range(5000, 5000 - 2048 * 3, -3) AS t(i)",
            names=["i"],
            wire_types=[qw.TYPE_BIGINT],
            duckdb_typeofs=["BIGINT"],
            expected_columns=[seq_2048_neg],
            rows=2048,
            expected_encodings=(qw.VECTOR_SEQUENCE,),
        ),
        VectorCase(
            id="duckdb_seq_neg_step_small",
            sql="SELECT i FROM range(100, -100, -3) AS t(i)",
            names=["i"],
            wire_types=[qw.TYPE_BIGINT],
            duckdb_typeofs=["BIGINT"],
            expected_columns=[seq_small_neg],
            rows=len(seq_small_neg),
        ),
        VectorCase(
            id="duckdb_seq_neg_step_fetch",
            sql="SELECT i FROM range(10000, -10000, -3) AS t(i)",
            names=["i"],
            wire_types=[qw.TYPE_BIGINT],
            duckdb_typeofs=["BIGINT"],
            expected_columns=[seq_big_neg],
            rows=len(seq_big_neg),
            expected_encodings=(qw.VECTOR_SEQUENCE,),
            inline_rows=0,
        ),
        VectorCase(
            id="duckdb_seq_dict_multibatch",
            sql="SELECT i, (['alpha', NULL, 'gamma'])[1 + (abs(i) % 3)] AS s FROM range(10000, -10000, -3) AS t(i)",
            names=["i", "s"],
            wire_types=[qw.TYPE_BIGINT, qw.TYPE_VARCHAR],
            duckdb_typeofs=["BIGINT", "VARCHAR"],
            expected_columns=[seq_big_neg, [["alpha", None, "gamma"][abs(x) % 3] for x in seq_big_neg]],
            rows=len(seq_big_neg),
            expected_encodings=(qw.VECTOR_SEQUENCE, qw.VECTOR_DICTIONARY),
            inline_rows=0,
            use_fetch=True,
        ),
        VectorCase(
            id="duckdb_dict_varchar",
            sql="SELECT (['alpha', NULL, 'gamma'])[1 + (i % 3)] AS s FROM range(2048) AS t(i)",
            names=["s"],
            wire_types=[qw.TYPE_VARCHAR],
            duckdb_typeofs=["VARCHAR"],
            expected_columns=[[["alpha", None, "gamma"][i % 3] for i in range(2048)]],
            rows=2048,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="duckdb_dict_varchar_fetch",
            sql="SELECT (['alpha', NULL, 'gamma'])[1 + (i % 3)] AS s FROM range(5000) AS t(i)",
            names=["s"],
            wire_types=[qw.TYPE_VARCHAR],
            duckdb_typeofs=["VARCHAR"],
            expected_columns=[[["alpha", None, "gamma"][i % 3] for i in range(5000)]],
            rows=5000,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            inline_rows=0,
            use_fetch=True,
        ),
        VectorCase(
            id="duckdb_dict_integer",
            sql="SELECT ([10, NULL, 30])[1 + (i % 3)] AS v FROM range(2048) AS t(i)",
            names=["v"],
            wire_types=[qw.TYPE_INTEGER],
            duckdb_typeofs=["INTEGER"],
            expected_columns=[[[10, None, 30][i % 3] for i in range(2048)]],
            rows=2048,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="duckdb_dict_decimal",
            sql="SELECT ([CAST('12.34' AS DECIMAL(38,18)), NULL, CAST('-99.01' AS DECIMAL(38,18))])[1 + (i % 3)] AS d FROM range(2048) AS t(i)",
            names=["d"],
            wire_types=[qw.DecimalType(38, 18)],
            duckdb_typeofs=["DECIMAL(38,18)"],
            expected_columns=[[[12340000000000000000, None, -99010000000000000000][i % 3] for i in range(2048)]],
            rows=2048,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="duckdb_dict_interval",
            sql="SELECT ([INTERVAL '1 day', NULL, INTERVAL '-2 hours'])[1 + (i % 3)] AS iv FROM range(2048) AS t(i)",
            names=["iv"],
            wire_types=[qw.TYPE_INTERVAL],
            duckdb_typeofs=["INTERVAL"],
            expected_columns=[
                [[qw.IntervalValue(0, 1, 0), None, qw.IntervalValue(0, 0, -7200000000)][i % 3] for i in range(2048)]
            ],
            rows=2048,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="duckdb_dict_list",
            sql="SELECT ([[1, 2], NULL, [3]])[1 + (i % 3)] AS xs FROM range(2048) AS t(i)",
            names=["xs"],
            wire_types=[qw.ListType(qw.TYPE_INTEGER)],
            duckdb_typeofs=["INTEGER[]"],
            expected_columns=[[[[1, 2], None, [3]][i % 3] for i in range(2048)]],
            rows=2048,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="duckdb_dict_map",
            sql="SELECT ([MAP(['k'], [1]), NULL, MAP(['m'], [2])])[1 + (i % 3)] AS mp FROM range(2048) AS t(i)",
            names=["mp"],
            wire_types=[qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER)],
            duckdb_typeofs=["MAP(VARCHAR, INTEGER)"],
            expected_columns=[[[[("k", 1)], None, [("m", 2)]][i % 3] for i in range(2048)]],
            rows=2048,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="duckdb_dict_struct_children",
            sql="SELECT {'a': ([1, NULL, 3])[1 + (i % 3)], 'b': (['x', 'y', NULL])[1 + (i % 3)]} AS st FROM range(2048) AS t(i)",
            names=["st"],
            wire_types=[qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR)))],
            duckdb_typeofs=["STRUCT(a INTEGER, b VARCHAR)"],
            expected_columns=[[{"a": [1, None, 3][i % 3], "b": ["x", "y", None][i % 3]} for i in range(2048)]],
            rows=2048,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
    )


def _moonbit_live_vector_cases() -> tuple[VectorCase, ...]:
    seq_tiny_pos = list(range(-50, 50, 1))
    seq_tiny_neg = list(range(100, -100, -3))
    seq_small_neg = list(range(1000, -1000, -3))
    seq_big_neg = list(range(10000, -10000, -3))
    return (
        VectorCase(
            id="moonbit_seq_tinyint_pos",
            sql="SELECT CAST(i AS TINYINT) AS n FROM range(-50, 50, 1) AS t(i)",
            names=["n"],
            wire_types=[qw.TYPE_TINYINT],
            duckdb_typeofs=["TINYINT"],
            expected_columns=[seq_tiny_pos],
            rows=len(seq_tiny_pos),
            expected_duckdb_sql="SELECT CAST(i AS TINYINT) AS n FROM range(-50, 50, 1) AS t(i)",
            expected_encodings=(qw.VECTOR_SEQUENCE,),
        ),
        VectorCase(
            id="moonbit_seq_tinyint_neg",
            sql="SELECT CAST(i AS TINYINT) AS n FROM range(100, -100, -3) AS t(i)",
            names=["n"],
            wire_types=[qw.TYPE_TINYINT],
            duckdb_typeofs=["TINYINT"],
            expected_columns=[seq_tiny_neg],
            rows=len(seq_tiny_neg),
            expected_duckdb_sql="SELECT CAST(i AS TINYINT) AS n FROM range(100, -100, -3) AS t(i)",
            expected_encodings=(qw.VECTOR_SEQUENCE,),
        ),
        VectorCase(
            id="moonbit_seq_smallint_neg",
            sql="SELECT CAST(i AS SMALLINT) AS n FROM range(1000, -1000, -3) AS t(i)",
            names=["n"],
            wire_types=[qw.TYPE_SMALLINT],
            duckdb_typeofs=["SMALLINT"],
            expected_columns=[seq_small_neg],
            rows=len(seq_small_neg),
            expected_duckdb_sql="SELECT CAST(i AS SMALLINT) AS n FROM range(1000, -1000, -3) AS t(i)",
            expected_encodings=(qw.VECTOR_SEQUENCE,),
        ),
        VectorCase(
            id="moonbit_seq_integer_2048",
            sql="SELECT CAST(i AS INTEGER) AS n FROM range(2048) AS t(i)",
            names=["n"],
            wire_types=[qw.TYPE_INTEGER],
            duckdb_typeofs=["INTEGER"],
            expected_columns=[list(range(2048))],
            rows=2048,
            expected_duckdb_sql="SELECT CAST(i AS INTEGER) AS n FROM range(2048) AS t(i)",
            expected_encodings=(qw.VECTOR_SEQUENCE,),
        ),
        VectorCase(
            id="moonbit_seq_bigint_neg_fetch",
            sql="SELECT i AS n FROM range(10000, -10000, -3) AS t(i)",
            names=["n"],
            wire_types=[qw.TYPE_BIGINT],
            duckdb_typeofs=["BIGINT"],
            expected_columns=[seq_big_neg],
            rows=len(seq_big_neg),
            expected_duckdb_sql="SELECT i AS n FROM range(10000, -10000, -3) AS t(i)",
            expected_encodings=(qw.VECTOR_SEQUENCE,),
            use_fetch=True,
        ),
        VectorCase(
            id="moonbit_dict_varchar",
            sql="SELECT CASE WHEN i % 3 = 0 THEN 'alpha_dict_entry' WHEN i % 3 = 1 THEN 'beta_dict_entry' ELSE NULL::VARCHAR END AS s FROM range(300) AS t(i)",
            names=["s"],
            wire_types=[qw.TYPE_VARCHAR],
            duckdb_typeofs=["VARCHAR"],
            expected_columns=[[["alpha_dict_entry", "beta_dict_entry", None][i % 3] for i in range(300)]],
            rows=300,
            expected_duckdb_sql="SELECT CASE WHEN i % 3 = 0 THEN 'alpha_dict_entry' WHEN i % 3 = 1 THEN 'beta_dict_entry' ELSE NULL::VARCHAR END AS s FROM range(300) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="moonbit_dict_varchar_fetch",
            sql="SELECT CASE WHEN i % 3 = 0 THEN 'alpha_dict_entry' WHEN i % 3 = 1 THEN 'beta_dict_entry' ELSE NULL::VARCHAR END AS s FROM range(5000) AS t(i)",
            names=["s"],
            wire_types=[qw.TYPE_VARCHAR],
            duckdb_typeofs=["VARCHAR"],
            expected_columns=[[["alpha_dict_entry", "beta_dict_entry", None][i % 3] for i in range(5000)]],
            rows=5000,
            expected_duckdb_sql="SELECT CASE WHEN i % 3 = 0 THEN 'alpha_dict_entry' WHEN i % 3 = 1 THEN 'beta_dict_entry' ELSE NULL::VARCHAR END AS s FROM range(5000) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            use_fetch=True,
        ),
        VectorCase(
            id="moonbit_dict_decimal",
            sql="SELECT CASE WHEN i % 3 = 0 THEN CAST('-12345678901234567890.123456789012345678' AS DECIMAL(38,18)) WHEN i % 3 = 1 THEN CAST('9876543210.012345678901234567' AS DECIMAL(38,18)) ELSE NULL::DECIMAL(38,18) END AS d FROM range(300) AS t(i)",
            names=["d"],
            wire_types=[qw.DecimalType(38, 18)],
            duckdb_typeofs=["DECIMAL(38,18)"],
            expected_columns=[
                [
                    [-12345678901234567890123456789012345678, 9876543210012345678901234567, None][i % 3]
                    for i in range(300)
                ]
            ],
            rows=300,
            expected_duckdb_sql="SELECT CASE WHEN i % 3 = 0 THEN CAST('-12345678901234567890.123456789012345678' AS DECIMAL(38,18)) WHEN i % 3 = 1 THEN CAST('9876543210.012345678901234567' AS DECIMAL(38,18)) ELSE NULL::DECIMAL(38,18) END AS d FROM range(300) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="moonbit_dict_interval",
            sql="SELECT CASE WHEN i % 3 = 0 THEN INTERVAL '1 year 2 months 3 days 04:05:06.000007' WHEN i % 3 = 1 THEN INTERVAL '-2 months -5 days -123456 microseconds' ELSE NULL::INTERVAL END AS iv FROM range(300) AS t(i)",
            names=["iv"],
            wire_types=[qw.TYPE_INTERVAL],
            duckdb_typeofs=["INTERVAL"],
            expected_columns=[
                [
                    [qw.IntervalValue(14, 3, 14706000007), qw.IntervalValue(-2, -5, -123456), None][i % 3]
                    for i in range(300)
                ]
            ],
            rows=300,
            expected_duckdb_sql="SELECT CASE WHEN i % 3 = 0 THEN INTERVAL '1 year 2 months 3 days 04:05:06.000007' WHEN i % 3 = 1 THEN INTERVAL '-2 months -5 days -123456 microseconds' ELSE NULL::INTERVAL END AS iv FROM range(300) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="moonbit_dict_list",
            sql="SELECT CASE WHEN i % 3 = 0 THEN [1, NULL::INTEGER, 3] WHEN i % 3 = 1 THEN [4, 5] ELSE NULL::INTEGER[] END AS xs FROM range(300) AS t(i)",
            names=["xs"],
            wire_types=[qw.ListType(qw.TYPE_INTEGER)],
            duckdb_typeofs=["INTEGER[]"],
            expected_columns=[[[[1, None, 3], [4, 5], None][i % 3] for i in range(300)]],
            rows=300,
            expected_duckdb_sql="SELECT CASE WHEN i % 3 = 0 THEN [1, NULL::INTEGER, 3] WHEN i % 3 = 1 THEN [4, 5] ELSE NULL::INTEGER[] END AS xs FROM range(300) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="moonbit_dict_struct",
            sql="SELECT CASE WHEN i % 3 = 0 THEN {'a': 1, 'b': 'alpha_dict'} WHEN i % 3 = 1 THEN {'a': NULL::INTEGER, 'b': 'beta_dict'} ELSE NULL::STRUCT(a INTEGER, b VARCHAR) END AS st FROM range(300) AS t(i)",
            names=["st"],
            wire_types=[qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR)))],
            duckdb_typeofs=["STRUCT(a INTEGER, b VARCHAR)"],
            expected_columns=[
                [
                    [{"a": 1, "b": "alpha_dict"}, {"a": None, "b": "beta_dict"}, None][i % 3]
                    for i in range(300)
                ]
            ],
            rows=300,
            expected_duckdb_sql="SELECT CASE WHEN i % 3 = 0 THEN {'a': 1, 'b': 'alpha_dict'} WHEN i % 3 = 1 THEN {'a': NULL::INTEGER, 'b': 'beta_dict'} ELSE NULL::STRUCT(a INTEGER, b VARCHAR) END AS st FROM range(300) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
        VectorCase(
            id="moonbit_dict_map",
            sql="SELECT CASE WHEN i % 3 = 0 THEN MAP(['k1', 'k2'], [10, NULL::INTEGER]) WHEN i % 3 = 1 THEN MAP(['k3'], [30]) ELSE NULL::MAP(VARCHAR, INTEGER) END AS mp FROM range(300) AS t(i)",
            names=["mp"],
            wire_types=[qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER)],
            duckdb_typeofs=["MAP(VARCHAR, INTEGER)"],
            expected_columns=[[[[("k1", 10), ("k2", None)], [("k3", 30)], None][i % 3] for i in range(300)]],
            rows=300,
            expected_duckdb_sql="SELECT CASE WHEN i % 3 = 0 THEN MAP(['k1', 'k2'], [10, NULL::INTEGER]) WHEN i % 3 = 1 THEN MAP(['k3'], [30]) ELSE NULL::MAP(VARCHAR, INTEGER) END AS mp FROM range(300) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
        ),
    )


def _wire_vector_server_cases() -> dict[str, VectorCase]:
    def seq_case(
        cid: str,
        wtype: qw.LogicalType,
        dtype: str,
        start: int,
        inc: int,
        rows: int,
        expected_sql: str | None,
        *,
        use_fetch: bool = False,
    ) -> VectorCase:
        vals = [start + i * inc for i in range(rows)]
        return VectorCase(
            id=cid,
            sql=f"wire:{cid}",
            names=["v"],
            wire_types=[wtype],
            duckdb_typeofs=[dtype],
            expected_columns=[vals],
            rows=rows,
            expected_duckdb_sql=expected_sql,
            expected_encodings=(qw.VECTOR_SEQUENCE,),
            vector_spec=qw.VectorSpec(
                encoding=qw.VECTOR_SEQUENCE,
                seq_params=(start, inc) if not use_fetch else None,
            ),
            use_fetch=use_fetch,
            chunk0=(rows == 0),
        )

    sel_hc = [i if i < 1000 else 0 for i in range(2048)]
    hc_str_vals = [f"item_{idx:04d}" for idx in sel_hc]
    hc_list_vals = [[1] * 50 if idx == 0 else [idx] for idx in sel_hc]

    cases_list: list[VectorCase] = [
        # SEQUENCE_VECTOR (4) across TinyInt, SmallInt, Integer, BigInt
        seq_case(
            "seq_tiny_range",
            qw.TYPE_TINYINT,
            "TINYINT",
            -128,
            1,
            256,
            "SELECT CAST(i AS TINYINT) AS v FROM range(-128, 128, 1) AS t(i)",
        ),
        seq_case(
            "seq_tiny_step_bounds",
            qw.TYPE_TINYINT,
            "TINYINT",
            -128,
            127,
            3,
            "SELECT CAST(v AS TINYINT) AS v FROM (VALUES (-128), (-1), (126)) AS t(v)",
        ),
        seq_case(
            "seq_tiny_neg_bounds",
            qw.TYPE_TINYINT,
            "TINYINT",
            127,
            -128,
            2,
            "SELECT CAST(v AS TINYINT) AS v FROM (VALUES (127), (-1)) AS t(v)",
        ),
        seq_case(
            "seq_tiny_neg",
            qw.TYPE_TINYINT,
            "TINYINT",
            100,
            -3,
            67,
            "SELECT CAST(i AS TINYINT) AS v FROM range(100, -100, -3) AS t(i)",
        ),
        seq_case(
            "seq_tiny_zero",
            qw.TYPE_TINYINT,
            "TINYINT",
            -128,
            0,
            5,
            "SELECT CAST(-128 AS TINYINT) AS v FROM range(5)",
        ),
        seq_case("seq_tiny_empty", qw.TYPE_TINYINT, "TINYINT", 0, 1, 0, None),
        seq_case(
            "seq_small_bounds",
            qw.TYPE_SMALLINT,
            "SMALLINT",
            -32768,
            32767,
            3,
            "SELECT CAST(v AS SMALLINT) AS v FROM (VALUES (-32768), (-1), (32766)) AS t(v)",
        ),
        seq_case(
            "seq_small_neg",
            qw.TYPE_SMALLINT,
            "SMALLINT",
            1000,
            -3,
            667,
            "SELECT CAST(i AS SMALLINT) AS v FROM range(1000, -1000, -3) AS t(i)",
        ),
        seq_case(
            "seq_small_zero",
            qw.TYPE_SMALLINT,
            "SMALLINT",
            32767,
            0,
            5,
            "SELECT CAST(32767 AS SMALLINT) AS v FROM range(5)",
        ),
        seq_case("seq_small_empty", qw.TYPE_SMALLINT, "SMALLINT", 0, 1, 0, None),
        seq_case(
            "seq_int_bounds",
            qw.TYPE_INTEGER,
            "INTEGER",
            -2147483648,
            2147483647,
            3,
            "SELECT CAST(v AS INTEGER) AS v FROM (VALUES (-2147483648), (-1), (2147483646)) AS t(v)",
        ),
        seq_case(
            "seq_int_neg",
            qw.TYPE_INTEGER,
            "INTEGER",
            5000,
            -7,
            1000,
            "SELECT CAST(i AS INTEGER) AS v FROM range(5000, 5000 - 1000 * 7, -7) AS t(i)",
        ),
        seq_case(
            "seq_int_zero",
            qw.TYPE_INTEGER,
            "INTEGER",
            -2147483648,
            0,
            5,
            "SELECT CAST(-2147483648 AS INTEGER) AS v FROM range(5)",
        ),
        seq_case("seq_int_empty", qw.TYPE_INTEGER, "INTEGER", 0, 1, 0, None),
        seq_case(
            "seq_big_bounds",
            qw.TYPE_BIGINT,
            "BIGINT",
            -(1 << 63),
            (1 << 63) - 1,
            3,
            "SELECT v FROM (VALUES (CAST('-9223372036854775808' AS BIGINT)), (-1::BIGINT), (CAST('9223372036854775806' AS BIGINT))) AS t(v)",
        ),
        seq_case(
            "seq_big_neg_bounds",
            qw.TYPE_BIGINT,
            "BIGINT",
            (1 << 63) - 1,
            -(1 << 63),
            2,
            "SELECT v FROM (VALUES (CAST('9223372036854775807' AS BIGINT)), (-1::BIGINT)) AS t(v)",
        ),
        seq_case(
            "seq_big_zero",
            qw.TYPE_BIGINT,
            "BIGINT",
            (1 << 63) - 1,
            0,
            5,
            "SELECT CAST('9223372036854775807' AS BIGINT) AS v FROM range(5)",
        ),
        seq_case("seq_big_empty", qw.TYPE_BIGINT, "BIGINT", 0, 1, 0, None),
        seq_case(
            "seq_big_fetch",
            qw.TYPE_BIGINT,
            "BIGINT",
            10000,
            -3,
            2500,
            "SELECT i AS v FROM range(10000, 10000 - 2500 * 3, -3) AS t(i)",
            use_fetch=True,
        ),
        # DICTIONARY_VECTOR (3) across scalars, nested, NULLs, 0-row, high-cardinality, nested-dict, multi-batch FETCH
        VectorCase(
            id="dict_varchar",
            sql="wire:dict_varchar",
            names=["v"],
            wire_types=[qw.TYPE_VARCHAR],
            duckdb_typeofs=["VARCHAR"],
            expected_columns=[(["alpha", None, "gamma"] * 4)],
            rows=12,
            expected_duckdb_sql="SELECT (['alpha', NULL, 'gamma'])[1 + (i % 3)] AS v FROM range(12) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_integer",
            sql="wire:dict_integer",
            names=["v"],
            wire_types=[qw.TYPE_INTEGER],
            duckdb_typeofs=["INTEGER"],
            expected_columns=[([10, None, -30] * 4)],
            rows=12,
            expected_duckdb_sql="SELECT ([10, NULL, -30])[1 + (i % 3)] AS v FROM range(12) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_decimal",
            sql="wire:dict_decimal",
            names=["v"],
            wire_types=[qw.DecimalType(38, 18)],
            duckdb_typeofs=["DECIMAL(38,18)"],
            expected_columns=[([-12345678901234567890123456789012345678, None, 0] * 4)],
            rows=12,
            expected_duckdb_sql="SELECT ([CAST('-12345678901234567890.123456789012345678' AS DECIMAL(38,18)), NULL, CAST('0' AS DECIMAL(38,18))])[1 + (i % 3)] AS v FROM range(12) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_interval",
            sql="wire:dict_interval",
            names=["v"],
            wire_types=[qw.TYPE_INTERVAL],
            duckdb_typeofs=["INTERVAL"],
            expected_columns=[([qw.IntervalValue(14, 3, 14706000007), None, qw.IntervalValue(-2, -5, -123456)] * 4)],
            rows=12,
            expected_duckdb_sql="SELECT ([INTERVAL '1 year 2 months 3 days 04:05:06.000007', NULL, INTERVAL '-2 months -5 days -123456 microseconds'])[1 + (i % 3)] AS v FROM range(12) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_list",
            sql="wire:dict_list",
            names=["v"],
            wire_types=[qw.ListType(qw.TYPE_INTEGER)],
            duckdb_typeofs=["INTEGER[]"],
            expected_columns=[([[1, None, 3], None, []] * 4)],
            rows=12,
            expected_duckdb_sql="SELECT ([[1, NULL, 3], NULL, []::INTEGER[]])[1 + (i % 3)] AS v FROM range(12) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_struct",
            sql="wire:dict_struct",
            names=["v"],
            wire_types=[qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR)))],
            duckdb_typeofs=["STRUCT(a INTEGER, b VARCHAR)"],
            expected_columns=[([{"a": 1, "b": "x"}, None, {"a": None, "b": "z"}] * 4)],
            rows=12,
            expected_duckdb_sql="SELECT ([{'a': 1, 'b': 'x'}, NULL, {'a': NULL, 'b': 'z'}])[1 + (i % 3)] AS v FROM range(12) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_map",
            sql="wire:dict_map",
            names=["v"],
            wire_types=[qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER)],
            duckdb_typeofs=["MAP(VARCHAR, INTEGER)"],
            expected_columns=[([[("k1", 10), ("k2", None)], None, []] * 4)],
            rows=12,
            expected_duckdb_sql="SELECT ([MAP(['k1', 'k2'], [10, NULL]), NULL, MAP([]::VARCHAR[], []::INTEGER[])])[1 + (i % 3)] AS v FROM range(12) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_empty",
            sql="wire:dict_empty",
            names=["v"],
            wire_types=[qw.TYPE_VARCHAR],
            duckdb_typeofs=["VARCHAR"],
            expected_columns=[[]],
            rows=0,
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
            chunk0=True,
        ),
        VectorCase(
            id="dict_high_card",
            sql="wire:dict_high_card",
            names=["v"],
            wire_types=[qw.TYPE_VARCHAR],
            duckdb_typeofs=["VARCHAR"],
            expected_columns=[hc_str_vals],
            rows=2048,
            expected_duckdb_sql="SELECT printf('item_%04d', CASE WHEN i < 1000 THEN i ELSE 0 END) AS v FROM range(2048) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_high_card_list",
            sql="wire:dict_high_card_list",
            names=["v"],
            wire_types=[qw.ListType(qw.TYPE_INTEGER)],
            duckdb_typeofs=["INTEGER[]"],
            expected_columns=[hc_list_vals],
            rows=2048,
            expected_duckdb_sql="SELECT CASE WHEN i = 0 OR i >= 1000 THEN list_resize([]::INTEGER[], 50, 1::INTEGER) ELSE [CAST(i AS INTEGER)] END AS v FROM range(2048) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
        ),
        VectorCase(
            id="dict_fetch",
            sql="wire:dict_fetch",
            names=["v"],
            wire_types=[qw.TYPE_VARCHAR],
            duckdb_typeofs=["VARCHAR"],
            expected_columns=[(["alpha", None, "gamma", "delta"] * 5)],
            rows=20,
            expected_duckdb_sql="SELECT (['alpha', NULL, 'gamma', 'delta'])[1 + (i % 4)] AS v FROM range(20) AS t(i)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
            use_fetch=True,
        ),
        VectorCase(
            id="nested_dict_in_list",
            sql="wire:nested_dict_in_list",
            names=["v"],
            wire_types=[qw.ListType(qw.TYPE_VARCHAR)],
            duckdb_typeofs=["VARCHAR[]"],
            expected_columns=[[["b", "a"], ["a", "b"], None, ["b", "a"]]],
            rows=4,
            expected_duckdb_sql="SELECT v FROM (VALUES (['b', 'a']), (['a', 'b']), (NULL::VARCHAR[]), (['b', 'a'])) AS t(v)",
            expected_encodings=(qw.VECTOR_DICTIONARY,),
            vector_spec=qw.VectorSpec(
                encoding=qw.VECTOR_DICTIONARY,
                children=(qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),),
            ),
        ),
        VectorCase(
            id="nested_dict_in_struct",
            sql="wire:nested_dict_in_struct",
            names=["v"],
            wire_types=[qw.StructType((("a", qw.TYPE_INTEGER), ("b", qw.TYPE_VARCHAR)))],
            duckdb_typeofs=["STRUCT(a INTEGER, b VARCHAR)"],
            expected_columns=[[{"a": 20, "b": "y"}, {"a": 10, "b": "y"}, None, {"a": 20, "b": "y"}]],
            rows=4,
            expected_duckdb_sql="SELECT v FROM (VALUES ({'a': 20, 'b': 'y'}), ({'a': 10, 'b': 'y'}), (NULL::STRUCT(a INTEGER, b VARCHAR)), ({'a': 20, 'b': 'y'})) AS t(v)",
            expected_encodings=(qw.VECTOR_DICTIONARY, qw.VECTOR_SEQUENCE),
            vector_spec=qw.VectorSpec(
                encoding=qw.VECTOR_DICTIONARY,
                children=(
                    qw.VectorSpec(encoding=qw.VECTOR_SEQUENCE, seq_params=(20, -10)),
                    qw.VectorSpec(encoding=qw.VECTOR_DICTIONARY),
                ),
            ),
        ),
    ]
    return {c.sql: c for c in cases_list}


def _build_wire_vector_response(
    key: str,
    qid: qw.QueryId,
    cases_map: dict[str, VectorCase],
) -> tuple[qw.Prepared, list[qw.Fetched]]:
    case = cases_map[key]
    specs = {0: case.vector_spec} if case.vector_spec is not None else {}
    if case.rows == 0:
        chunks = (
            [qw.Chunk(rows=0, types=case.wire_types, columns=[[] for _ in case.wire_types], vector_specs=specs)]
            if case.chunk0
            else []
        )
        return qw.Prepared(types=case.wire_types, names=case.names, more=False, chunks=chunks, query_uuid=qid), []
    if case.use_fetch:
        split = case.rows // 2
        c1 = qw.Chunk(
            rows=split,
            types=case.wire_types,
            columns=[col[:split] for col in case.expected_columns],
            vector_specs=specs,
        )
        c2 = qw.Chunk(
            rows=case.rows - split,
            types=case.wire_types,
            columns=[col[split:] for col in case.expected_columns],
            vector_specs=specs,
        )
        b1 = qw.Fetched(chunk_count=1, total_batches=None, batch_index=1, types=case.wire_types, chunks=[c1])
        b2 = qw.Fetched(chunk_count=1, total_batches=None, batch_index=2, types=case.wire_types, chunks=[c2])
        return qw.Prepared(types=case.wire_types, names=case.names, more=True, chunks=[], query_uuid=qid), [b1, b2]
    chunk = qw.Chunk(rows=case.rows, types=case.wire_types, columns=case.expected_columns, vector_specs=specs)
    return qw.Prepared(types=case.wire_types, names=case.names, more=False, chunks=[chunk], query_uuid=qid), []


def scenario_moonbit_to_duckdb_vectors(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    setup_sql = "SET GLOBAL quack_prepare_inline_rows = 1;\nSET GLOBAL quack_target_batch_bytes = 8192;"
    cases = _duckdb_live_vector_cases()
    checked: list[str] = []
    with duckdb_server(duckdb_cli, setup_sql=setup_sql) as (peer_port, _):
        with recorder(peer_port, out_dir / "moonbit-to-duckdb-vectors") as (port, records):
            for case in cases:
                parsed = _run_moonbit_query(moonbit_cli, port, case.sql, env, inline_rows=case.inline_rows)
                cols = extract_moonbit_columns(
                    parsed,
                    expected_names=case.names,
                    expected_types=case.wire_types,
                )
                assert cols == case.expected_columns, f"{case.id} row mismatch"
                checked.append(case.id)
    _check_wire_trace(records)
    assert not [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE], records
    segments = _trace_prepare_segments(records)
    assert len(segments) == len(cases), f"expected {len(cases)} segments, got {len(segments)}"
    encodings_by_case: dict[str, list[int]] = {}
    for case, seg in zip(cases, segments):
        seg_encs = _trace_encodings(seg)
        encodings_by_case[case.id] = seg_encs
        for exp_enc in case.expected_encodings:
            assert exp_enc in seg_encs, f"{case.id} expected encoding {exp_enc} in {seg_encs}"
        if case.use_fetch:
            verify_multibatch_fetch_trace(seg, require_ordered_indices=True)
    encodings_seen = _trace_encodings(records)
    assert qw.VECTOR_SEQUENCE in encodings_seen and qw.VECTOR_DICTIONARY in encodings_seen, encodings_seen
    return {
        "cases": checked,
        "encodings_seen": encodings_seen,
        "encodings_by_case": encodings_by_case,
        "wire_exchanges": len(records),
    }


def scenario_duckdb_to_moonbit_vectors(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    cases = _moonbit_live_vector_cases()
    checked: list[str] = []
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / "duckdb-to-moonbit-vectors") as (port, records):
            for case in cases:
                _assert_duckdb_vector_query(duckdb_cli, port, case.sql, case)
                checked.append(case.id)
    _check_wire_trace(records)
    assert not [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE], records
    segments = _trace_prepare_segments(records)
    # _assert_duckdb_vector_query issues DESCRIBE (2k) + SELECT (2k + 1) per case.
    assert len(segments) == len(cases) * 2, f"expected {len(cases) * 2} segments, got {len(segments)}"
    encodings_by_case: dict[str, list[int]] = {}
    for idx, case in enumerate(cases):
        seg = segments[idx * 2 + 1]
        seg_encs = _trace_encodings(seg)
        encodings_by_case[case.id] = seg_encs
        for exp_enc in case.expected_encodings:
            assert exp_enc in seg_encs, f"{case.id} expected MoonBit encoding {exp_enc} in {seg_encs}"
        if case.use_fetch:
            verify_multibatch_fetch_trace(seg, require_ordered_indices=False)
    encodings_seen = _trace_encodings(records)
    assert qw.VECTOR_SEQUENCE in encodings_seen and qw.VECTOR_DICTIONARY in encodings_seen, encodings_seen
    return {
        "cases": checked,
        "encodings_seen": encodings_seen,
        "encodings_by_case": encodings_by_case,
        "wire_exchanges": len(records),
    }


def _run_wire_to_vectors(
    peer_cm: Any,
    out_dir: Path,
    subdir: str,
    cases: tuple[VectorCase, ...],
    *,
    require_ordered_fetch: bool,
) -> dict[str, Any]:
    checked: list[str] = []
    encodings_by_case: dict[str, list[int]] = {}
    with peer_cm as (peer_port, _):
        with recorder(peer_port, out_dir / subdir) as (port, records):
            client = qw.QuackWireClient("127.0.0.1", port, timeout=30.0)
            conn = client.connect(TOKEN)
            assert isinstance(conn.response.body, qw.Connected), conn.response.body
            for case in cases:
                prep = client.prepare(case.sql, inline_rows=case.inline_rows)
                assert isinstance(prep.response.body, qw.Prepared), f"{case.id} PREPARE failed: {prep.response.body!r}"
                pb = prep.response.body
                assert pb.names == case.names, f"{case.id} names {pb.names} != {case.names}"
                assert pb.types == case.wire_types, f"{case.id} types {pb.types} != {case.wire_types}"

                cols: list[list[Any]] = [[] for _ in case.wire_types]
                case_encs: set[int] = set()
                for ch in pb.chunks:
                    case_encs.update(ch.all_encodings)
                    for i, col in enumerate(ch.columns):
                        cols[i].extend(col)

                if pb.more:
                    batch_idx = 1
                    while True:
                        fx = client.fetch(pb.query_uuid, batch_idx, batch_idx - 1)
                        assert isinstance(fx.response.body, qw.Fetched), f"{case.id} FETCH({batch_idx}) failed"
                        fb = fx.response.body
                        if fb.chunk_count == 0:
                            assert fb.batch_index is None and fb.total_batches == batch_idx - 1, fb
                            break
                        assert fb.batch_index == batch_idx, fb
                        for ch in fb.chunks:
                            case_encs.update(ch.all_encodings)
                            for i, col in enumerate(ch.columns):
                                cols[i].extend(col)
                        batch_idx += 1
                    assert isinstance(client.ack(pb.query_uuid).response.body, qw.Success)

                assert cols == case.expected_columns, f"{case.id} row mismatch"
                sorted_encs = sorted(case_encs)
                encodings_by_case[case.id] = sorted_encs
                for exp_enc in case.expected_encodings:
                    assert exp_enc in case_encs, f"{case.id} expected encoding {exp_enc}, got {sorted_encs}"
                checked.append(case.id)
            assert isinstance(client.disconnect().response.body, qw.Success)

    _check_wire_trace(records)
    assert not [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE], records
    segments = _trace_prepare_segments(records)
    assert len(segments) == len(cases), f"expected {len(cases)} segments, got {len(segments)}"
    for case, seg in zip(cases, segments):
        if case.use_fetch:
            verify_multibatch_fetch_trace(seg, require_ordered_indices=require_ordered_fetch)
    encodings_seen = _trace_encodings(records)
    assert qw.VECTOR_SEQUENCE in encodings_seen and qw.VECTOR_DICTIONARY in encodings_seen, encodings_seen
    return {
        "cases": checked,
        "encodings_seen": encodings_seen,
        "encodings_by_case": encodings_by_case,
        "wire_exchanges": len(records),
    }


def scenario_wire_to_duckdb_vectors(duckdb_cli: str, out_dir: Path) -> dict[str, Any]:
    setup_sql = "SET GLOBAL quack_prepare_inline_rows = 1;\nSET GLOBAL quack_target_batch_bytes = 8192;"
    return _run_wire_to_vectors(
        duckdb_server(duckdb_cli, setup_sql=setup_sql),
        out_dir,
        "wire-to-duckdb-vectors",
        _duckdb_live_vector_cases(),
        require_ordered_fetch=True,
    )


def scenario_wire_to_moonbit_vectors(
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    return _run_wire_to_vectors(
        moonbit_server(moonbit_cli, env),
        out_dir,
        "wire-to-moonbit-vectors",
        _moonbit_live_vector_cases(),
        require_ordered_fetch=True,
    )


def scenario_from_wire_duckdb_vectors(duckdb_cli: str, out_dir: Path) -> dict[str, Any]:
    cases_map = _wire_vector_server_cases()
    checked: list[str] = []

    def prepare_fn(sql: str, qid: qw.QueryId, _conn: str) -> tuple[qw.Prepared, list[qw.Fetched]]:
        return _build_wire_vector_response(sql, qid, cases_map)

    with wire_server(prepare_fn) as peer_port:
        with recorder(peer_port, out_dir / "duckdb-from-wire-vectors") as (port, records):
            for key, case in cases_map.items():
                _assert_duckdb_vector_query(duckdb_cli, port, key, case)
                checked.append(case.id)
    _check_wire_trace(records)
    encodings_seen = _trace_encodings(records)
    assert qw.VECTOR_SEQUENCE in encodings_seen and qw.VECTOR_DICTIONARY in encodings_seen, encodings_seen
    return {"cases": checked, "encodings_seen": encodings_seen, "wire_exchanges": len(records)}


def scenario_from_wire_moonbit_vectors(
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    cases_map = _wire_vector_server_cases()
    checked: list[str] = []

    def prepare_fn(sql: str, qid: qw.QueryId, _conn: str) -> tuple[qw.Prepared, list[qw.Fetched]]:
        return _build_wire_vector_response(sql, qid, cases_map)

    with wire_server(prepare_fn) as peer_port:
        with recorder(peer_port, out_dir / "moonbit-from-wire-vectors") as (port, records):
            for key, case in cases_map.items():
                parsed = _run_moonbit_query(moonbit_cli, port, key, env)
                cols = extract_moonbit_columns(
                    parsed,
                    expected_names=case.names,
                    expected_types=case.wire_types,
                )
                assert cols == case.expected_columns, f"{case.id} mismatch: {len(cols[0])} rows"
                checked.append(case.id)
    _check_wire_trace(records)
    encodings_seen = _trace_encodings(records)
    assert qw.VECTOR_SEQUENCE in encodings_seen and qw.VECTOR_DICTIONARY in encodings_seen, encodings_seen
    return {"cases": checked, "encodings_seen": encodings_seen, "wire_exchanges": len(records)}


def _encode_prepared_single_chunk(
    raw_type: bytes,
    col_name: str,
    qid: qw.QueryId,
    conn_id: str,
    write_vector_fn: Callable[[qw.BinaryWriter], None],
    *,
    rows: int = 1,
) -> bytes:
    w = qw.BinaryWriter()
    w.index_field(1, qw.MSG_PREPARE_RESPONSE)
    w.text_field(2, conn_id)
    w.index_field(3, qw.UNSET_INDEX)
    w.end_object()
    w.index_field(1, 1)
    w.buf.extend(raw_type)
    w.index_field(2, 1)
    w.text(col_name)
    w.index_field(4, 1)
    w.bool(True)
    w.field(300)
    w.index_field(100, rows)
    w.index_field(101, 1)
    w.buf.extend(raw_type)
    w.index_field(102, 1)
    write_vector_fn(w)
    w.end_object()
    w.end_object()
    w.query_id(5, qid)
    w.end_object()
    return bytes(w.buf)


def _encode_raw_struct_fields(fields: list[tuple[str, bytes]]) -> bytes:
    bw = qw.BinaryWriter()
    bw.index_field(200, len(fields))
    for name, raw_t in fields:
        bw.field(0)
        bw.text(name)
        bw.field(1)
        bw.buf.extend(raw_t)
        bw.end_object()
    return bytes(bw.buf)


def _encode_raw_list_type(raw_child: bytes, *, type_id: int = qw.TYPE_LIST) -> bytes:
    bw = qw.BinaryWriter()
    bw.field(200)
    bw.buf.extend(raw_child)
    return qw.encode_raw_logical_type(type_id, info_type=qw.TYPE_INFO_LIST, info_body=bytes(bw.buf))


def _refusal_type_payloads(qid: qw.QueryId, conn_id: str) -> list[tuple[str, bytes, tuple[str, ...]]]:
    w_int = qw.BinaryWriter()
    w_int.logical_type(qw.TYPE_INTEGER)
    raw_int = bytes(w_int.buf)

    w_str = qw.BinaryWriter()
    w_str.logical_type(qw.TYPE_VARCHAR)
    raw_str = bytes(w_str.buf)

    w_u8 = qw.BinaryWriter()
    w_u8.logical_type(qw.TYPE_UTINYINT)
    raw_u8 = bytes(w_u8.buf)

    # TUPLE (110) with STRUCT_TYPE_INFO (5)
    raw_tuple = qw.encode_raw_logical_type(
        qw.TYPE_TUPLE,
        info_type=qw.TYPE_INFO_STRUCT,
        info_body=_encode_raw_struct_fields([("", raw_int), ("", raw_str)]),
    )

    # ARRAY (108) with ARRAY_TYPE_INFO (9)
    array_body = qw.BinaryWriter()
    array_body.field(200)
    array_body.buf.extend(raw_int)
    array_body.index_field(201, 2)
    raw_array = qw.encode_raw_logical_type(qw.TYPE_ARRAY, info_type=qw.TYPE_INFO_ARRAY, info_body=bytes(array_body.buf))

    # UNION (107) with STRUCT_TYPE_INFO (5)
    raw_union = qw.encode_raw_logical_type(
        qw.TYPE_UNION,
        info_type=qw.TYPE_INFO_STRUCT,
        info_body=_encode_raw_struct_fields([("", raw_u8), ("a", raw_int)]),
    )

    # ENUM (104) with ENUM_TYPE_INFO (6)
    enum_body = qw.BinaryWriter()
    enum_body.index_field(200, 2)
    enum_body.index_field(201, 2)
    enum_body.text("a")
    enum_body.text("b")
    raw_enum = qw.encode_raw_logical_type(qw.TYPE_ENUM, info_type=qw.TYPE_INFO_ENUM, info_body=bytes(enum_body.buf))

    # VARIANT (109) with STRUCT_TYPE_INFO (5)
    raw_variant = qw.encode_raw_logical_type(
        qw.TYPE_VARIANT,
        info_type=qw.TYPE_INFO_STRUCT,
        info_body=_encode_raw_struct_fields([("keys", raw_str), ("values", raw_int)]),
    )

    # Empty STRUCT (0 fields)
    empty_struct_body = qw.BinaryWriter()
    empty_struct_body.index_field(200, 0)
    raw_empty_struct = qw.encode_raw_logical_type(
        qw.TYPE_STRUCT, info_type=qw.TYPE_INFO_STRUCT, info_body=bytes(empty_struct_body.buf)
    )

    # MAP (102) with wrong child struct field names ('k', 'v')
    bad_map_child = qw.encode_raw_logical_type(
        qw.TYPE_STRUCT,
        info_type=qw.TYPE_INFO_STRUCT,
        info_body=_encode_raw_struct_fields([("k", raw_int), ("v", raw_str)]),
    )
    raw_bad_map_child = _encode_raw_list_type(bad_map_child, type_id=qw.TYPE_MAP)

    # Wrong LogicalTypeInfoType combinations
    raw_list_wrong_info = qw.encode_raw_logical_type(
        qw.TYPE_LIST,
        info_type=qw.TYPE_INFO_STRUCT,
        info_body=_encode_raw_struct_fields([("a", raw_int)]),
    )
    raw_struct_wrong_info = _encode_raw_list_type(raw_int, type_id=qw.TYPE_STRUCT)
    raw_map_wrong_info = qw.encode_raw_logical_type(
        qw.TYPE_MAP,
        info_type=qw.TYPE_INFO_STRUCT,
        info_body=_encode_raw_struct_fields([("key", raw_str), ("value", raw_int)]),
    )

    # LogicalTypeInfo with type_alias / extension_info
    alias_w = qw.BinaryWriter()
    alias_w.index_field(100, qw.TYPE_LIST)
    alias_w.field(101)
    alias_w.bool(True)
    alias_w.index_field(100, qw.TYPE_INFO_LIST)
    alias_w.text_field(101, "my_list")
    alias_w.field(200)
    alias_w.buf.extend(raw_int)
    alias_w.end_object()
    alias_w.end_object()
    raw_list_alias = bytes(alias_w.buf)

    ext_w = qw.BinaryWriter()
    ext_w.index_field(100, qw.TYPE_STRUCT)
    ext_w.field(101)
    ext_w.bool(True)
    ext_w.index_field(100, qw.TYPE_INFO_STRUCT)
    ext_w.field(103)
    ext_w.bool(True)
    ext_w.buf.extend(_encode_raw_struct_fields([("a", raw_int)]))
    ext_w.end_object()
    ext_w.end_object()
    raw_struct_ext = bytes(ext_w.buf)

    # Nesting depth > 16 (18 nested LISTs, plus Map^9 at wire depth 18)
    deep_raw = raw_int
    for _ in range(18):
        deep_raw = _encode_raw_list_type(deep_raw)

    raw_map9 = raw_int
    for _ in range(9):
        raw_map_child = qw.encode_raw_logical_type(
            qw.TYPE_STRUCT,
            info_type=qw.TYPE_INFO_STRUCT,
            info_body=_encode_raw_struct_fields([("key", raw_int), ("value", raw_map9)]),
        )
        raw_map9 = _encode_raw_list_type(raw_map_child, type_id=qw.TYPE_MAP)

    def raw_dec(w: int, s: int, info_type: int = qw.TYPE_INFO_DECIMAL) -> bytes:
        bw = qw.BinaryWriter()
        if info_type == qw.TYPE_INFO_DECIMAL:
            bw.index_field(200, w)
            if s != 0:
                bw.index_field(201, s)
        return qw.encode_raw_logical_type(qw.TYPE_DECIMAL, info_type=info_type, info_body=bytes(bw.buf))

    iw = qw.BinaryWriter()
    iw.index_field(200, 4)
    iw.index_field(201, 2)
    raw_int_with_dec_info = qw.encode_raw_logical_type(
        qw.TYPE_INTEGER, info_type=qw.TYPE_INFO_DECIMAL, info_body=bytes(iw.buf)
    )

    specs = [
        ("tuple_type_info_110", raw_tuple, ("110", "STRUCT_TYPE_INFO", "Unsupported")),
        ("array_type_info_108", raw_array, ("ARRAY_TYPE_INFO", "108", "Unsupported")),
        ("union_type_info_107", raw_union, ("107", "STRUCT_TYPE_INFO", "Unsupported")),
        ("enum_type_info_6", raw_enum, ("ENUM_TYPE_INFO", "104", "Unsupported")),
        ("variant_type_info_109", raw_variant, ("109", "STRUCT_TYPE_INFO", "Unsupported")),
        ("empty_struct", raw_empty_struct, ("empty STRUCT", "Malformed", "Unsupported")),
        ("bad_map_child_fields", raw_bad_map_child, ("MAP child", "key", "Malformed", "Unsupported")),
        ("list_wrong_info_5", raw_list_wrong_info, ("STRUCT_TYPE_INFO", "LIST", "Malformed", "Unsupported")),
        ("struct_wrong_info_4", raw_struct_wrong_info, ("LIST_TYPE_INFO", "STRUCT", "Malformed", "Unsupported")),
        ("map_wrong_info_5", raw_map_wrong_info, ("STRUCT_TYPE_INFO", "MAP", "Malformed", "Unsupported")),
        ("list_type_alias", raw_list_alias, ("type_alias", "alias", "Unsupported")),
        ("struct_extension_info", raw_struct_ext, ("extension_info", "Unsupported")),
        ("depth_exceeds_16", deep_raw, ("nesting depth", "depth", "Limit", "Malformed", "Unsupported")),
        ("map_depth_exceeds_16", raw_map9, ("nesting depth", "depth", "Limit", "Malformed", "Unsupported")),
        ("decimal_width_0", raw_dec(0, 0), ("DECIMAL(0, 0)", "invalid DECIMAL", "Malformed", "Unsupported")),
        ("decimal_width_39", raw_dec(39, 0), ("DECIMAL(39, 0)", "invalid DECIMAL", "Malformed", "Unsupported")),
        ("decimal_scale_gt_width", raw_dec(4, 5), ("DECIMAL(4, 5)", "invalid DECIMAL", "Malformed", "Unsupported")),
        (
            "decimal_wrong_info_3",
            raw_dec(4, 2, info_type=qw.TYPE_INFO_STRING),
            ("STRING_TYPE_INFO", "Malformed", "Unsupported"),
        ),
        ("integer_with_decimal_info", raw_int_with_dec_info, ("DECIMAL_TYPE_INFO", "13", "Malformed", "Unsupported")),
    ]
    return [
        (name, qw.encode_prepared_with_raw_types([raw_t], ["col"], qid, connection=conn_id), hints)
        for name, raw_t, hints in specs
    ]


def _refusal_chunk_payloads(qid: qw.QueryId, conn_id: str) -> list[tuple[str, bytes, tuple[str, ...]]]:
    w_sqlnull = qw.BinaryWriter()
    w_sqlnull.logical_type(qw.TYPE_SQLNULL)
    raw_sqlnull = bytes(w_sqlnull.buf)

    w_list_int = qw.BinaryWriter()
    w_list_int.logical_type(qw.ListType(qw.TYPE_INTEGER))
    raw_list_int = bytes(w_list_int.buf)

    w_map_si = qw.BinaryWriter()
    w_map_si.logical_type(qw.MapType(qw.TYPE_VARCHAR, qw.TYPE_INTEGER))
    raw_map_si = bytes(w_map_si.buf)

    def _raw_type(t: qw.LogicalType) -> bytes:
        bw = qw.BinaryWriter()
        bw.logical_type(t)
        return bytes(bw.buf)

    raw_int = _raw_type(qw.TYPE_INTEGER)
    raw_varchar = _raw_type(qw.TYPE_VARCHAR)
    raw_uint = _raw_type(qw.TYPE_UINTEGER)
    raw_tinyint = _raw_type(qw.TYPE_TINYINT)
    raw_list_list_int = _raw_type(qw.ListType(qw.ListType(qw.TYPE_INTEGER)))

    def write_bad_sqlnull(has_mask: bool, mask_bytes: bytes) -> Callable[[qw.BinaryWriter], None]:
        def _fn(w: qw.BinaryWriter) -> None:
            w.field(100)
            w.bool(has_mask)
            if has_mask:
                w.field(101)
                w.blob(mask_bytes)
            w.index_field(102, 4)
            w.fixed_s(-(1 << 31), 4)
            w.end_object()

        return _fn

    def write_bad_list(offset: int, length: int) -> Callable[[qw.BinaryWriter], None]:
        def _fn(w: qw.BinaryWriter) -> None:
            w.field(100)
            w.bool(False)
            w.index_field(104, 2)
            w.index_field(105, 1)
            w.index_field(100, offset)
            w.index_field(101, length)
            w.end_object()
            w.field(106)
            w.vector(qw.TYPE_INTEGER, [10, 20])
            w.end_object()

        return _fn

    def write_bad_map_null_key(w: qw.BinaryWriter) -> None:
        w.field(100)
        w.bool(False)
        w.index_field(104, 1)
        w.index_field(105, 1)
        w.index_field(100, 0)
        w.index_field(101, 1)
        w.end_object()
        w.field(106)
        w.vector(qw.StructType((("key", qw.TYPE_VARCHAR), ("value", qw.TYPE_INTEGER))), [{"key": None, "value": 1}])
        w.end_object()

    def write_bad_map_null_entry(w: qw.BinaryWriter) -> None:
        w.field(100)
        w.bool(False)
        w.index_field(104, 1)
        w.index_field(105, 1)
        w.index_field(100, 0)
        w.index_field(101, 1)
        w.end_object()
        w.field(106)
        w.vector(qw.StructType((("key", qw.TYPE_VARCHAR), ("value", qw.TYPE_INTEGER))), [None])
        w.end_object()

    def encode_overlapping_list_dos() -> bytes:
        w = qw.BinaryWriter()
        w.index_field(1, qw.MSG_PREPARE_RESPONSE)
        w.text_field(2, conn_id)
        w.index_field(3, qw.UNSET_INDEX)
        w.end_object()
        w.index_field(1, 1)
        w.buf.extend(raw_list_int)
        w.index_field(2, 1)
        w.text("xs")
        w.index_field(4, 1)
        w.bool(True)
        w.field(300)
        w.index_field(100, 2048)
        w.index_field(101, 1)
        w.buf.extend(raw_list_int)
        w.index_field(102, 1)
        w.field(100)
        w.bool(False)
        w.index_field(104, 2000)
        w.index_field(105, 2048)
        for _ in range(2048):
            w.index_field(100, 0)
            w.index_field(101, 2000)
            w.end_object()
        w.field(106)
        w.vector(qw.TYPE_INTEGER, [1] * 2000)
        w.end_object()
        w.end_object()
        w.end_object()
        w.query_id(5, qid)
        w.end_object()
        return bytes(w.buf)

    def encode_multichunk_const_budget() -> bytes:
        def write_const_chunk(w: qw.BinaryWriter) -> None:
            w.index_field(100, 2048)
            w.index_field(101, 1)
            w.buf.extend(raw_list_int)
            w.index_field(102, 1)
            w.index_field(90, 2)
            w.field(100)
            w.bool(False)
            w.index_field(104, 200)
            w.index_field(105, 1)
            w.index_field(100, 0)
            w.index_field(101, 200)
            w.end_object()
            w.field(106)
            w.vector(qw.TYPE_INTEGER, [1] * 200)
            w.end_object()
            w.end_object()

        w = qw.BinaryWriter()
        w.index_field(1, qw.MSG_PREPARE_RESPONSE)
        w.text_field(2, conn_id)
        w.index_field(3, qw.UNSET_INDEX)
        w.end_object()
        w.index_field(1, 1)
        w.buf.extend(raw_list_int)
        w.index_field(2, 1)
        w.text("xs")
        w.index_field(4, 2)
        for _ in range(2):
            w.bool(True)
            w.field(300)
            write_const_chunk(w)
            w.end_object()
        w.query_id(5, qid)
        w.end_object()
        return bytes(w.buf)

    return [
        (
            "sqlnull_missing_mask",
            _encode_prepared_single_chunk(raw_sqlnull, "n", qid, conn_id, write_bad_sqlnull(False, b"")),
            ("SQLNULL", "Malformed", "Unsupported"),
        ),
        (
            "sqlnull_valid_bit",
            _encode_prepared_single_chunk(
                raw_sqlnull, "n", qid, conn_id, write_bad_sqlnull(True, b"\xff\xff\xff\xff\xff\xff\xff\xff")
            ),
            ("SQLNULL", "Malformed", "Unsupported"),
        ),
        (
            "list_offset_oob",
            _encode_prepared_single_chunk(raw_list_int, "xs", qid, conn_id, write_bad_list(1, 2)),
            ("out of bounds", "LIST", "Malformed"),
        ),
        (
            "list_offset_length_overflow",
            _encode_prepared_single_chunk(
                raw_list_int, "xs", qid, conn_id, write_bad_list(0xFFFFFFFFFFFFFFFE, 4)
            ),
            ("out of bounds", "overflow", "LIST", "Malformed"),
        ),
        (
            "map_null_key",
            _encode_prepared_single_chunk(raw_map_si, "m", qid, conn_id, write_bad_map_null_key),
            ("MAP key", "NULL", "Malformed"),
        ),
        (
            "map_null_entry",
            _encode_prepared_single_chunk(raw_map_si, "m", qid, conn_id, write_bad_map_null_entry),
            ("MAP entry", "NULL", "Malformed"),
        ),
        (
            "list_overlapping_slice_budget",
            encode_overlapping_list_dos(),
            ("cell budget", "Limit"),
        ),
        (
            "multichunk_nested_budget",
            encode_multichunk_const_budget(),
            ("cell budget", "Limit"),
        ),
        (
            "fsst_vector_1",
            _encode_prepared_single_chunk(
                raw_varchar,
                "s",
                qid,
                conn_id,
                lambda w: (w.index_field(90, qw.VECTOR_FSST), w.end_object()),
            ),
            ("FSST_VECTOR", "1", "Unsupported", "unsupported"),
        ),
        (
            "shredded_vector_5",
            _encode_prepared_single_chunk(
                raw_int,
                "v",
                qid,
                conn_id,
                lambda w: (w.index_field(90, qw.VECTOR_SHREDDED), w.end_object()),
            ),
            ("SHREDDED_VECTOR", "5", "Unsupported", "unsupported"),
        ),
        (
            "unknown_vector_99",
            _encode_prepared_single_chunk(
                raw_int,
                "v",
                qid,
                conn_id,
                lambda w: (w.index_field(90, 99), w.end_object()),
            ),
            ("99", "Unsupported", "unsupported"),
        ),
        (
            "dict_bad_sel_size",
            _encode_prepared_single_chunk(
                raw_int,
                "v",
                qid,
                conn_id,
                lambda w: (
                    w.index_field(90, qw.VECTOR_DICTIONARY),
                    w.field(91),
                    w.blob(b"\x00\x00\x00"),
                    w.index_field(92, 1),
                    w.vector(qw.TYPE_INTEGER, [42]),
                ),
                rows=1,
            ),
            ("selection vector size", "sel", "Malformed"),
        ),
        (
            "dict_sel_oob",
            _encode_prepared_single_chunk(
                raw_int,
                "v",
                qid,
                conn_id,
                lambda w: (
                    w.index_field(90, qw.VECTOR_DICTIONARY),
                    w.field(91),
                    w.blob(struct.pack("<2I", 0, 5)),
                    w.index_field(92, 2),
                    w.vector(qw.TYPE_INTEGER, [10, 20]),
                ),
                rows=2,
            ),
            ("out of range", "dict_count", "Malformed"),
        ),
        (
            "dict_zero_count_nonempty",
            _encode_prepared_single_chunk(
                raw_int,
                "v",
                qid,
                conn_id,
                lambda w: (
                    w.index_field(90, qw.VECTOR_DICTIONARY),
                    w.field(91),
                    w.blob(struct.pack("<1I", 0)),
                    w.index_field(92, 0),
                    w.vector(qw.TYPE_INTEGER, []),
                ),
                rows=1,
            ),
            ("dict_count", "0", "Malformed"),
        ),
        (
            "dict_nested_budget_bomb",
            _encode_prepared_single_chunk(
                raw_list_int,
                "xs",
                qid,
                conn_id,
                lambda w: (
                    w.index_field(90, qw.VECTOR_DICTIONARY),
                    w.field(91),
                    w.blob(struct.pack("<2048I", *([0] * 2048))),
                    w.index_field(92, 1),
                    w.field(100),
                    w.bool(False),
                    w.index_field(104, 300),
                    w.index_field(105, 1),
                    w.index_field(100, 0),
                    w.index_field(101, 300),
                    w.end_object(),
                    w.field(106),
                    w.vector(qw.TYPE_INTEGER, [1] * 300),
                    w.end_object(),
                ),
                rows=2048,
            ),
            ("cell budget", "Limit"),
        ),
        (
            "dict_unref_budget_bomb",
            _encode_prepared_single_chunk(
                raw_list_list_int,
                "xs",
                qid,
                conn_id,
                lambda w: (
                    w.index_field(90, qw.VECTOR_DICTIONARY),
                    w.field(91),
                    w.blob(struct.pack("<1I", 0)),
                    w.index_field(92, 2),
                    w.field(100),
                    w.bool(False),
                    w.index_field(104, 1001),
                    w.index_field(105, 2),
                    w.index_field(100, 0),
                    w.index_field(101, 1),
                    w.end_object(),
                    w.index_field(100, 1),
                    w.index_field(101, 1000),
                    w.end_object(),
                    w.field(106),
                    w.field(100),
                    w.bool(False),
                    w.index_field(104, 1000),
                    w.index_field(105, 1001),
                    w.index_field(100, 0),
                    w.index_field(101, 1),
                    w.end_object(),
                    *[
                        op
                        for _ in range(1000)
                        for op in (
                            w.index_field(100, 0),
                            w.index_field(101, 1000),
                            w.end_object(),
                        )
                    ],
                    w.field(106),
                    w.vector(qw.TYPE_INTEGER, [1] * 1000),
                    w.end_object(),
                    w.end_object(),
                ),
                rows=1,
            ),
            ("cell budget", "Limit"),
        ),
        (
            "seq_invalid_type_varchar",
            _encode_prepared_single_chunk(
                raw_varchar,
                "s",
                qid,
                conn_id,
                lambda w: (
                    w.index_field(90, qw.VECTOR_SEQUENCE),
                    w.field(91),
                    w.sleb(0),
                    w.field(92),
                    w.sleb(1),
                    w.end_object(),
                ),
                rows=3,
            ),
            ("SEQUENCE_VECTOR", "Varchar", "Unsupported", "Malformed"),
        ),
        (
            "seq_invalid_type_unsigned",
            _encode_prepared_single_chunk(
                raw_uint,
                "u",
                qid,
                conn_id,
                lambda w: (
                    w.index_field(90, qw.VECTOR_SEQUENCE),
                    w.field(91),
                    w.sleb(0),
                    w.field(92),
                    w.sleb(1),
                    w.end_object(),
                ),
                rows=3,
            ),
            ("SEQUENCE_VECTOR", "UInteger", "Unsupported", "Malformed"),
        ),
        (
            "seq_overflow_tinyint",
            _encode_prepared_single_chunk(
                raw_tinyint,
                "t",
                qid,
                conn_id,
                lambda w: (
                    w.index_field(90, qw.VECTOR_SEQUENCE),
                    w.field(91),
                    w.sleb(126),
                    w.field(92),
                    w.sleb(2),
                    w.end_object(),
                ),
                rows=3,
            ),
            ("overflow", "TinyInt", "Malformed", "Limit"),
        ),
    ]


def scenario_refusal_wire_codec() -> dict[str, Any]:
    refused: dict[str, str] = {}
    all_cases = _refusal_type_payloads(qw.QueryId(0, 1), "refusal-conn") + _refusal_chunk_payloads(
        qw.QueryId(0, 2), "refusal-conn"
    )
    for name, payload, hints in all_cases:
        try:
            qw.decode_message(payload)
        except qw.WireError as exc:
            msg = str(exc)
            assert any(h in msg for h in hints), f"{name} error {msg!r} missing expected hint {hints}"
            refused[name] = msg
        else:
            raise AssertionError(f"quack_wire.decode_message unexpectedly accepted {name}")

    return {"refused_cases": refused}


def scenario_refusal_moonbit(moonbit_cli: str, env: dict[str, str]) -> dict[str, Any]:
    refused: dict[str, str] = {}
    cases = {
        name: (payload, hints)
        for name, payload, hints in (
            _refusal_type_payloads(qw.QueryId(0, 1), "wire-conn-1")
            + _refusal_chunk_payloads(qw.QueryId(0, 2), "wire-conn-1")
        )
    }

    def prepare_fn(sql: str, qid: qw.QueryId, conn_id: str) -> bytes:
        for name, payload, _hints in (
            _refusal_type_payloads(qid, conn_id) + _refusal_chunk_payloads(qid, conn_id)
        ):
            if name == sql:
                return payload
        raise KeyError(sql)

    with wire_server(prepare_fn) as port:
        for name, (_payload, _hints) in cases.items():
            proc = subprocess.run(
                [moonbit_cli, "query", f"http://127.0.0.1:{port}", name],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=30,
                env=env,
                check=False,
            )
            combined = (proc.stderr + "\n" + proc.stdout).strip()
            assert proc.returncode != 0, f"MoonBit client unexpectedly accepted {name}: {combined!r}"
            assert any(
                tag in combined for tag in ("WireError.Unsupported", "WireError.Malformed", "WireError.Limit")
            ), f"MoonBit client error for {name} was not an explicit WireError refusal: {combined!r}"
            refused[f"client:{name}"] = combined

    with moonbit_server(moonbit_cli, env) as (mport, _):
        client = qw.QuackWireClient("127.0.0.1", mport, timeout=15.0)
        client.connect(TOKEN)
        for sql, expected_type in (
            ("SELECT ROW(1, 'a') AS tp", "Tuple"),
            ("SELECT [1, 2]::INTEGER[2] AS arr", "Array"),
        ):
            ex = client.prepare(sql)
            assert isinstance(ex.response.body, qw.RemoteError), (
                f"MoonBit server unexpectedly accepted {sql}: {ex.response.body!r}"
            )
            err = ex.response.body
            assert "not implemented" in err.kind.lower() and expected_type in err.message, (
                f"unexpected server error for {sql}: {err!r}"
            )
            refused[f"server:{expected_type.lower()}"] = f"{err.kind}: {err.message}"
        client.disconnect()

    return {"refused_cases": refused}


def scenario_duckdb_attach_moonbit(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    with moonbit_server(moonbit_cli, env) as (peer_port, _):
        with recorder(peer_port, out_dir / "duckdb-attach-moonbit") as (port, records):
            sql = f"""
LOAD quack;
CREATE TABLE local_src(k INTEGER, v VARCHAR);
INSERT INTO local_src VALUES (100, 'hundred'), (200, 'two_hundred');
ATTACH 'quack:127.0.0.1:{port}' AS r (TOKEN '{TOKEN}');
CREATE TABLE r.items(id INTEGER, name VARCHAR, price DOUBLE);
INSERT INTO r.items VALUES (1, 'apple', 1.5), (2, 'banana', 2.5), (3, 'cherry', 3.5);
SHOW ALL TABLES;
SELECT id, name FROM r.items WHERE id >= 2 ORDER BY id LIMIT 2;
CREATE TABLE r.t2(k INTEGER, v VARCHAR);
INSERT INTO r.t2 SELECT k, v FROM local_src;
BEGIN;
INSERT INTO r.t2 VALUES (300, 'rolled_back');
ROLLBACK;
BEGIN;
INSERT INTO r.t2 VALUES (400, 'committed');
COMMIT;
SELECT k, v FROM r.t2 ORDER BY k;
DETACH r;
"""
            output = run(duckdb_cli, sql)
    assert "banana" in output and "cherry" in output, output
    assert "hundred" in output and "two_hundred" in output, output
    assert "committed" in output and "rolled_back" not in output, output
    _check_wire_trace(records)
    send_reqs = [r for r in records if r["request_tag"] == qw.MSG_SEND_DATA_REQUEST]
    send_resps = [r for r in records if r["response_tag"] == qw.MSG_SEND_DATA_RESPONSE]
    assert len(send_reqs) >= 2, f"expected >=2 SEND_DATA_REQUEST frames, got {len(send_reqs)}"
    assert len(send_resps) == len(send_reqs), f"SEND_DATA_RESPONSE count mismatch"
    assert not [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE], records
    return {
        "exchanges": len(records),
        "send_data_frames": len(send_reqs),
    }


def scenario_moonbit_attach_duckdb(
    duckdb_cli: str,
    moonbit_cli: str,
    out_dir: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    setup_sql = """
CREATE TABLE items(id INTEGER, name VARCHAR, price DOUBLE);
INSERT INTO items VALUES (1, 'apple', 1.5), (2, 'banana', 2.5), (3, 'cherry', 3.5);
"""
    with duckdb_server(duckdb_cli, setup_sql=setup_sql) as (peer_port, _):
        with recorder(peer_port, out_dir / "moonbit-attach-duckdb") as (port, records):
            proc = subprocess.run(
                [moonbit_cli, "attach-verify", f"http://127.0.0.1:{port}"],
                env=env,
                capture_output=True,
                text=True,
                timeout=20,
            )
            assert proc.returncode == 0, f"attach-verify failed: {proc.stdout}\n{proc.stderr}"
            assert "ATTACH_VERIFY_OK" in proc.stdout, proc.stdout
    _check_wire_trace(records)
    send_reqs = [r for r in records if r["request_tag"] == qw.MSG_SEND_DATA_REQUEST]
    send_resps = [r for r in records if r["response_tag"] == qw.MSG_SEND_DATA_RESPONSE]
    assert len(send_reqs) >= 2, f"expected >=2 SEND_DATA_REQUEST frames, got {len(send_reqs)}"
    assert len(send_resps) == len(send_reqs), f"SEND_DATA_RESPONSE count mismatch"
    assert not [r for r in records if r["response_tag"] == qw.MSG_ERROR_RESPONSE], records
    return {
        "exchanges": len(records),
        "send_data_frames": len(send_reqs),
        "stdout": proc.stdout.strip(),
    }


def scenario_wire_to_send_data(
    server_ctx: Any,
    out_dir: Path,
    subdir: str,
    *,
    verify_isolation: bool = False,
) -> dict[str, Any]:
    with server_ctx as (peer_port, _):
        with recorder(peer_port, out_dir / subdir) as (port, records):
            c1 = qw.QuackWireClient("127.0.0.1", port)
            ex = c1.connect(TOKEN)
            assert isinstance(ex.response.body, qw.Connected), ex.response.body

            # Create target table.
            ex = c1.prepare("CREATE TABLE sd_dst(k INTEGER, v VARCHAR)")
            assert isinstance(ex.response.body, qw.Prepared), ex.response.body

            # Unknown stream_id fails explicitly.
            bad = c1.send_data("no-such-stream", total_batches=0)
            assert isinstance(bad.response.body, qw.RemoteError), bad.response.body

            # PREPARE scan_data_from_quack_client with inline_rows=0.
            stream_id = "wire-sd-stream-1"
            ex = c1.prepare(
                f"INSERT INTO main.sd_dst SELECT * FROM scan_data_from_quack_client('{stream_id}', NULL::STRUCT(col0 INTEGER, col1 VARCHAR), ordered := true)",
                inline_rows=0,
            )
            assert isinstance(ex.response.body, qw.Prepared), ex.response.body
            assert ex.response.body.more, "expected more=True for scan_data_from_quack_client"
            qid = ex.response.body.query_uuid

            # Send batch 1 (and idempotently retry batch 1).
            chunk = qw.Chunk(
                types=[qw.TYPE_INTEGER, qw.TYPE_VARCHAR],
                rows=2,
                columns=[[10, 20], ["ten", "twenty"]],
            )
            r1 = c1.send_data(stream_id, chunks=[chunk], batch_index=1)
            assert isinstance(r1.response.body, qw.SendDataResponse), r1.response.body
            r1_dup = c1.send_data(stream_id, chunks=[chunk], batch_index=1)
            assert isinstance(r1_dup.response.body, qw.SendDataResponse), r1_dup.response.body

            # Terminal SEND_DATA with total_batches=1.
            eof = c1.send_data(stream_id, total_batches=1)
            assert isinstance(eof.response.body, qw.SendDataResponse), eof.response.body

            # Drain FETCH to complete INSERT.
            idx = 1
            while True:
                f = c1.fetch(qid, idx, idx - 1)
                assert isinstance(f.response.body, qw.Fetched), f.response.body
                if f.response.body.total_batches is not None:
                    break
                idx += 1

            # Verify exact rows (no duplicate from retry).
            sel = c1.prepare("SELECT k, v FROM sd_dst ORDER BY k")
            assert isinstance(sel.response.body, qw.Prepared), sel.response.body
            rows = []
            for ch in sel.response.body.chunks:
                for i in range(ch.rows):
                    rows.append((ch.columns[0][i], ch.columns[1][i]))
            assert rows == [(10, "ten"), (20, "twenty")], rows

            if verify_isolation:
                c2 = qw.QuackWireClient("127.0.0.1", port)
                assert isinstance(c2.connect(TOKEN).response.body, qw.Connected)
                assert isinstance(c1.prepare("BEGIN TRANSACTION").response.body, qw.Prepared)
                assert isinstance(
                    c1.prepare("INSERT INTO sd_dst VALUES (30, 'thirty')").response.body,
                    qw.Prepared,
                )
                s1 = c1.prepare("SELECT count(*) FROM sd_dst")
                s2 = c2.prepare("SELECT count(*) FROM sd_dst")
                assert s1.response.body.chunks[0].columns[0] == [3], s1.response.body
                assert s2.response.body.chunks[0].columns[0] == [2], s2.response.body
                assert isinstance(c1.prepare("ROLLBACK").response.body, qw.Prepared)
                s1_rb = c1.prepare("SELECT count(*) FROM sd_dst")
                assert s1_rb.response.body.chunks[0].columns[0] == [2], s1_rb.response.body
                assert isinstance(c1.prepare("BEGIN TRANSACTION").response.body, qw.Prepared)
                assert isinstance(
                    c1.prepare("INSERT INTO sd_dst VALUES (40, 'forty')").response.body,
                    qw.Prepared,
                )
                assert isinstance(c1.prepare("COMMIT").response.body, qw.Prepared)
                s2_after = c2.prepare("SELECT count(*) FROM sd_dst")
                assert s2_after.response.body.chunks[0].columns[0] == [3], s2_after.response.body
                assert isinstance(c2.disconnect().response.body, qw.Success)

            assert isinstance(c1.disconnect().response.body, qw.Success)

    _check_wire_trace(records)
    send_resps = [r for r in records if r["response_tag"] == qw.MSG_SEND_DATA_RESPONSE]
    assert len(send_resps) == 3, f"expected 3 SEND_DATA_RESPONSE frames, got {len(send_resps)}"
    return {
        "exchanges": len(records),
        "send_data_responses": len(send_resps),
        "verified_isolation": verify_isolation,
    }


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
        run_scenario(
            results,
            scenario_id="moonbit-to-duckdb-decimals",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-to-duckdb-decimals",
            fn=lambda _: scenario_moonbit_to_duckdb_scalars(
                args.duckdb, args.moonbit, args.out, env, group="decimal", subdir="moonbit-to-duckdb-decimals"
            ),
        )
        run_scenario(
            results,
            scenario_id="moonbit-to-duckdb-interval",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-to-duckdb-interval",
            fn=lambda _: scenario_moonbit_to_duckdb_scalars(
                args.duckdb, args.moonbit, args.out, env, group="interval", subdir="moonbit-to-duckdb-interval"
            ),
        )
        run_scenario(
            results,
            scenario_id="moonbit-to-duckdb-sqlnull",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-to-duckdb-sqlnull",
            fn=lambda _: scenario_moonbit_to_duckdb_scalars(
                args.duckdb, args.moonbit, args.out, env, group="sqlnull", subdir="moonbit-to-duckdb-sqlnull"
            ),
        )
        run_scenario(
            results,
            scenario_id="moonbit-to-duckdb-nested",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-to-duckdb-nested",
            fn=lambda _: scenario_moonbit_to_duckdb_nested(args.duckdb, args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="moonbit-to-duckdb-vectors",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-to-duckdb-vectors",
            fn=lambda _: scenario_moonbit_to_duckdb_vectors(args.duckdb, args.moonbit, args.out, env),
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
        run_scenario(
            results,
            scenario_id="duckdb-to-moonbit-decimals",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-to-moonbit-decimals",
            fn=lambda _: scenario_duckdb_to_moonbit_scalars(
                args.duckdb, args.moonbit, args.out, env, group="decimal", subdir="duckdb-to-moonbit-decimals"
            ),
        )
        run_scenario(
            results,
            scenario_id="duckdb-to-moonbit-interval",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-to-moonbit-interval",
            fn=lambda _: scenario_duckdb_to_moonbit_scalars(
                args.duckdb, args.moonbit, args.out, env, group="interval", subdir="duckdb-to-moonbit-interval"
            ),
        )
        run_scenario(
            results,
            scenario_id="duckdb-to-moonbit-sqlnull",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-to-moonbit-sqlnull",
            fn=lambda _: scenario_duckdb_to_moonbit_scalars(
                args.duckdb, args.moonbit, args.out, env, group="sqlnull", subdir="duckdb-to-moonbit-sqlnull"
            ),
        )
        run_scenario(
            results,
            scenario_id="duckdb-to-moonbit-nested",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-to-moonbit-nested",
            fn=lambda _: scenario_duckdb_to_moonbit_nested(args.duckdb, args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="duckdb-to-moonbit-vectors",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-to-moonbit-vectors",
            fn=lambda _: scenario_duckdb_to_moonbit_vectors(args.duckdb, args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="moonbit-attach-duckdb",
            client_kind="real_client",
            direction="MoonBit native → DuckDB v2.0.1",
            trace_dir="moonbit-attach-duckdb",
            fn=lambda _: scenario_moonbit_attach_duckdb(args.duckdb, args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="duckdb-attach-moonbit",
            client_kind="real_client",
            direction="DuckDB v2.0.1 → MoonBit native",
            trace_dir="duckdb-attach-moonbit",
            fn=lambda _: scenario_duckdb_attach_moonbit(args.duckdb, args.moonbit, args.out, env),
        )

    # 3a. Wire Verifier -> DuckDB v2.0.1 (and DuckDB <- Wire Verifier server)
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
    run_scenario(
        results,
        scenario_id="wire-to-duckdb-scalars",
        client_kind="wire_verifier",
        direction="Wire verifier → DuckDB v2.0.1",
        trace_dir="wire-to-duckdb-scalars",
        fn=lambda _: scenario_wire_to_scalars(duckdb_server(args.duckdb), args.out, "wire-to-duckdb-scalars"),
    )
    run_scenario(
        results,
        scenario_id="duckdb-from-wire-scalars",
        client_kind="wire_verifier",
        direction="DuckDB v2.0.1 ← Wire verifier",
        trace_dir="duckdb-from-wire-scalars",
        fn=lambda _: scenario_from_wire_duckdb(args.duckdb, args.out),
    )
    run_scenario(
        results,
        scenario_id="wire-to-duckdb-nested",
        client_kind="wire_verifier",
        direction="Wire verifier → DuckDB v2.0.1",
        trace_dir="wire-to-duckdb-nested",
        fn=lambda _: scenario_wire_to_nested(
            duckdb_server(args.duckdb, setup_sql="SET GLOBAL quack_target_batch_bytes = 8192;"),
            args.out,
            "wire-to-duckdb-nested",
            is_upstream=True,
        ),
    )
    run_scenario(
        results,
        scenario_id="duckdb-from-wire-nested",
        client_kind="wire_verifier",
        direction="DuckDB v2.0.1 ← Wire verifier",
        trace_dir="duckdb-from-wire-nested",
        fn=lambda _: scenario_from_wire_duckdb_nested(args.duckdb, args.out),
    )
    run_scenario(
        results,
        scenario_id="wire-to-duckdb-vectors",
        client_kind="wire_verifier",
        direction="Wire verifier → DuckDB v2.0.1",
        trace_dir="wire-to-duckdb-vectors",
        fn=lambda _: scenario_wire_to_duckdb_vectors(args.duckdb, args.out),
    )
    run_scenario(
        results,
        scenario_id="duckdb-from-wire-vectors",
        client_kind="wire_verifier",
        direction="DuckDB v2.0.1 ← Wire verifier",
        trace_dir="duckdb-from-wire-vectors",
        fn=lambda _: scenario_from_wire_duckdb_vectors(args.duckdb, args.out),
    )
    run_scenario(
        results,
        scenario_id="wire-to-duckdb-send-data",
        client_kind="wire_verifier",
        direction="Wire verifier → DuckDB v2.0.1",
        trace_dir="wire-to-duckdb-send-data",
        fn=lambda _: scenario_wire_to_send_data(
            duckdb_server(args.duckdb), args.out, "wire-to-duckdb-send-data", verify_isolation=False
        ),
    )

    if not args.duckdb_only:
        # 3b. Wire Verifier -> MoonBit native server (and MoonBit <- Wire Verifier server)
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
        run_scenario(
            results,
            scenario_id="wire-to-moonbit-w3",
            client_kind="wire_verifier",
            direction="Wire verifier → MoonBit native",
            trace_dir="wire-to-moonbit-w3",
            fn=lambda _: scenario_wire_to_moonbit_w3(args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="wire-to-moonbit-resilience",
            client_kind="wire_verifier",
            direction="Wire verifier → MoonBit native",
            trace_dir="wire-to-moonbit-resilience",
            fn=lambda _: scenario_wire_to_moonbit_resilience(args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="wire-to-moonbit-scalars",
            client_kind="wire_verifier",
            direction="Wire verifier → MoonBit native",
            trace_dir="wire-to-moonbit-scalars",
            fn=lambda _: scenario_wire_to_scalars(
                moonbit_server(args.moonbit, env), args.out, "wire-to-moonbit-scalars"
            ),
        )
        run_scenario(
            results,
            scenario_id="moonbit-from-wire-scalars",
            client_kind="wire_verifier",
            direction="MoonBit native ← Wire verifier",
            trace_dir="moonbit-from-wire-scalars",
            fn=lambda _: scenario_from_wire_moonbit(args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="wire-to-moonbit-nested",
            client_kind="wire_verifier",
            direction="Wire verifier → MoonBit native",
            trace_dir="wire-to-moonbit-nested",
            fn=lambda _: scenario_wire_to_nested(
                moonbit_server(args.moonbit, env), args.out, "wire-to-moonbit-nested", is_upstream=False
            ),
        )
        run_scenario(
            results,
            scenario_id="moonbit-from-wire-nested",
            client_kind="wire_verifier",
            direction="MoonBit native ← Wire verifier",
            trace_dir="moonbit-from-wire-nested",
            fn=lambda _: scenario_from_wire_moonbit_nested(args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="wire-to-moonbit-vectors",
            client_kind="wire_verifier",
            direction="Wire verifier → MoonBit native",
            trace_dir="wire-to-moonbit-vectors",
            fn=lambda _: scenario_wire_to_moonbit_vectors(args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="moonbit-from-wire-vectors",
            client_kind="wire_verifier",
            direction="MoonBit native ← Wire verifier",
            trace_dir="moonbit-from-wire-vectors",
            fn=lambda _: scenario_from_wire_moonbit_vectors(args.moonbit, args.out, env),
        )
        run_scenario(
            results,
            scenario_id="wire-to-moonbit-send-data",
            client_kind="wire_verifier",
            direction="Wire verifier → MoonBit native",
            trace_dir="wire-to-moonbit-send-data",
            fn=lambda _: scenario_wire_to_send_data(
                moonbit_server(args.moonbit, env),
                args.out,
                "wire-to-moonbit-send-data",
                verify_isolation=True,
            ),
        )

    # 4. Explicit Named Refusal Checks (excluded from upstream PASS counts!)
    run_scenario(
        results,
        scenario_id="refusal-wire-codec-typeinfo",
        client_kind="wire_verifier",
        direction="Wire verifier codec (negative refusal)",
        trace_dir=None,
        fn=lambda _: scenario_refusal_wire_codec(),
        success_status="explicitly_refused",
    )
    if not args.duckdb_only:
        run_scenario(
            results,
            scenario_id="refusal-moonbit-unsupported-typeinfo",
            client_kind="wire_verifier",
            direction="MoonBit native (negative refusal)",
            trace_dir=None,
            fn=lambda _: scenario_refusal_moonbit(args.moonbit, env),
            success_status="explicitly_refused",
        )

    counts = {
        "total": len(results),
        "pass": sum(1 for r in results if r.status == "pass"),
        "fail": sum(1 for r in results if r.status == "fail"),
        "not_run": sum(1 for r in results if r.status == "not_run"),
        "explicitly_refused": sum(1 for r in results if r.status == "explicitly_refused"),
    }
    by_client_kind = {
        kind: {
            "pass": sum(1 for r in results if r.client_kind == kind and r.status == "pass"),
            "fail": sum(1 for r in results if r.client_kind == kind and r.status == "fail"),
            "not_run": sum(1 for r in results if r.client_kind == kind and r.status == "not_run"),
            "explicitly_refused": sum(
                1 for r in results if r.client_kind == kind and r.status == "explicitly_refused"
            ),
        }
        for kind in ("real_client", "wire_verifier")
    }
    summary = {
        "oracle": {
            "duckdb_version": "v2.0.1",
            "duckdb_sha": duckdb_sha,
            "quack_sha": extension,
            "protocol_version": 3,
        },
        "counts": counts,
        "by_client_kind": by_client_kind,
        "scenarios": [r.to_dict() for r in results],
    }
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(
        f"Summary: {counts['pass']} pass, {counts['fail']} fail, "
        f"{counts['not_run']} not_run, {counts['explicitly_refused']} explicitly_refused",
        flush=True,
    )
    return 1 if counts["fail"] > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
