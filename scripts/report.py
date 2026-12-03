"""Render the compatibility ledger without counting local tests as upstream evidence."""
import json
from pathlib import Path

root = Path(__file__).resolve().parents[1]
ledger = json.loads((root / "conformance/coverage.json").read_text())
oracle = ledger["oracle"]
print("# Compatibility\n")
print(f"DuckDB `{oracle['duckdb_version']}` at `{oracle['duckdb_sha']}`. "
      f"Quack v{oracle['protocol_version']} at `{oracle['quack_sha']}`.\n")
print("| Layer | Feature | Status | Verification direction | Limitation |")
print("| --- | --- | --- | --- | --- |")
for entry in ledger["features"]:
    direction = "; ".join(entry["directions"]) or "Pending"
    print(f"| {entry['category']} | {entry['id']} | {entry['status']} | {direction} | {entry['limitations']} |")
