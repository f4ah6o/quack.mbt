"""Use the pinned DuckDB CLI as both Quack encoder/decoder and RPC peer."""
import argparse
import json
import os
import re
import subprocess
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

TOKEN = "quack-oracle-token-0123456789"
MEDIA = "application/vnd.duckdb"
EXPECTED = "8d78114e90"
UPSTREAM = 19494
MOONBIT = 19495


@contextmanager
def process(args, *, env=None, sql=None):
    with subprocess.Popen(args, stdin=subprocess.PIPE if sql else subprocess.DEVNULL, env=env) as child:
        try:
            if sql:
                child.stdin.write(sql.encode())
                child.stdin.flush()
            yield child
        finally:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def wait_for_endpoint(port, child):
    for _ in range(200):
        if child.poll() is not None:
            raise RuntimeError(f"peer on {port} exited ({child.returncode})")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=0.5) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            time.sleep(0.1)
    raise TimeoutError(f"Quack peer on {port} did not start")


@contextmanager
def recorder(peer_port, destination):
    destination.mkdir(parents=True, exist_ok=True)
    records = []

    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            request = urllib.request.Request(
                f"http://127.0.0.1:{peer_port}{self.path}",
                data=body,
                headers={"Content-Type": MEDIA},
            )
            with urllib.request.urlopen(request, timeout=10) as response:
                reply = response.read()
                status, media = response.status, response.headers["Content-Type"]
            index = len(records) + 1
            (destination / f"{index:02d}-request.bin").write_bytes(body)
            (destination / f"{index:02d}-response.bin").write_bytes(reply)
            records.append({"request_tag": body[2], "response_tag": reply[2], "http": status})
            self.send_response(status)
            self.send_header("Content-Type", media)
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as proxy:
        worker = Thread(target=proxy.serve_forever, daemon=True)
        worker.start()
        try:
            yield proxy.server_port, records
        finally:
            proxy.shutdown()
            worker.join()
            (destination / "trace.json").write_text(json.dumps(records, indent=2) + "\n")


def run(cli, sql):
    return subprocess.check_output([cli, "-batch", "-noheader", "-list", "-c", sql], text=True, timeout=60).strip()


def check_exchange(records):
    pairs = {(message["request_tag"], message["response_tag"]) for message in records}
    assert {(1, 2), (3, 4)} <= pairs, records


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("duckdb")
    parser.add_argument("moonbit")
    parser.add_argument("--browser", action="store_true")
    parser.add_argument("--out", type=Path, default=Path("test-results/oracle"))
    args = parser.parse_args()
    assert run(args.duckdb, "PRAGMA version;").split("|")[1].startswith(EXPECTED)
    run(args.duckdb, "INSTALL quack; LOAD quack;")
    extension = run(args.duckdb, "LOAD quack; SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'quack';")
    assert extension.startswith("3bc63c01f8"), extension
    print(f"Oracle DuckDB v2.0.1 ({EXPECTED}), Quack extension {extension}", flush=True)
    env = {**os.environ, "QUACK_TOKEN": TOKEN}
    with process(
        [args.duckdb, "-batch"],
        sql=f"LOAD quack; CALL quack_serve('quack:127.0.0.1:{UPSTREAM}', token = '{TOKEN}');\n",
    ) as duckdb:
        wait_for_endpoint(UPSTREAM, duckdb)
        with recorder(UPSTREAM, args.out / "moonbit-to-duckdb") as (port, records):
            result = subprocess.check_output(
                [args.moonbit, "query", f"http://127.0.0.1:{port}", "SELECT 42 AS answer"],
                text=True, timeout=30, env=env,
            )
            assert 'names: ["answer"]' in result and "types: [Integer]" in result
            assert re.search(r"columns: \[\[Signed\(42\)\]\]", result), result
            check_exchange(records)
        if args.browser:
            browser = subprocess.check_output(
                ["node", "tests/browser.mjs"],
                text=True, timeout=150,
                env={**env, "QUACK_HTTP_ENDPOINT": f"http://127.0.0.1:{UPSTREAM}/quack"},
            )
            (args.out / "browser-http.jsonl").write_text(browser)
            print(browser, end="", flush=True)
    print("MoonBit native → DuckDB: PASS", flush=True)
    with process([args.moonbit, "serve", f"127.0.0.1:{MOONBIT}"], env=env) as moonbit:
        wait_for_endpoint(MOONBIT, moonbit)
        with recorder(MOONBIT, args.out / "duckdb-to-moonbit") as (port, records):
            result = run(args.duckdb, f"""
                LOAD quack;
                SELECT answer, typeof(answer)
                  FROM quack_query('quack:127.0.0.1:{port}', 'SELECT 42 AS answer', token = '{TOKEN}');
            """)
            assert result == "42|INTEGER", result
            check_exchange(records)
    print("DuckDB → MoonBit native: PASS", flush=True)


if __name__ == "__main__":
    main()
