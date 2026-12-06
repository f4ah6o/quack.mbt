#!/usr/bin/env bash
set -euo pipefail

engine_pin=91514f3c2dc629ab2fc3b13dc62052d2a852de43
if [[ ! -e vendor/moon.mod ]]; then
  git init vendor
  git -C vendor fetch --depth=1 https://github.com/f4ah6o/duckdb.mbt.git "$engine_pin"
  git -C vendor checkout --detach FETCH_HEAD
fi
if [[ "$(git -C vendor rev-parse HEAD)" != "$engine_pin" ]]; then
  echo "vendor must be the pinned duckdb.mbt revision $engine_pin" >&2
  exit 1
fi
cat > moon.work <<'WORKSPACE'
members = [".", "vendor"]
WORKSPACE
moon update
