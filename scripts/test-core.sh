#!/usr/bin/env bash
set -euo pipefail
target="${1:?expected js, wasm-gc, or native}"
moon fmt --check src/codec src/backend src/client src/server src/remote src/transport src/browser src/native_http src/native_cli
moon test src/codec --target "$target"
moon test src/backend --target "$target"
moon test src/remote --target "$target"
moon test src/transport --target "$target"
if [[ "$target" != "native" ]]; then
  moon test src/browser --target "$target"
fi
