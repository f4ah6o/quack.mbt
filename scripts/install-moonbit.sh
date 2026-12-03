#!/usr/bin/env bash
set -euo pipefail
version=1.0.0-rc1%2B3c0520448
case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-x86_64 ;;
  Darwin-arm64) platform=darwin-aarch64 ;;
  Darwin-x86_64) platform=darwin-x86_64 ;;
  *) echo "Unsupported MoonBit install architecture" >&2; exit 1 ;;
esac

dest="$RUNNER_TEMP/moonbit"
mkdir -p "$dest/lib"
curl -fsSL "https://cli.moonbitlang.com/binaries/$version/moonbit-$platform.tar.gz" -o "$RUNNER_TEMP/tools.tgz"
curl -fsSL "https://cli.moonbitlang.com/cores/core-$version.tar.gz" -o "$RUNNER_TEMP/core.tgz"
echo "a3f7d82f1195e28ad9aad7b9b8b4cbca490cbf8146b306a376ea3beba4173751  $RUNNER_TEMP/core.tgz" | shasum -a 256 -c
if [[ "$platform" == linux-x86_64 ]]; then
  echo "113527a9037fe12e463e6ac1e7698116bf703730243096328e4ac7e2774307c0  $RUNNER_TEMP/tools.tgz" | shasum -a 256 -c
fi
tar xf "$RUNNER_TEMP/tools.tgz" -C "$dest"
tar xf "$RUNNER_TEMP/core.tgz" -C "$dest/lib"
export MOON_HOME="$dest"
export PATH="$dest/bin:$PATH"
chmod +x "$dest/bin/"*
moon -C "$dest/lib/core" bundle --warn-list -a --all
moonc -v | grep -F 1.0.0-rc1+3c0520448
printf '%s\n' "$dest/bin" >> "$GITHUB_PATH"
printf 'MOON_HOME=%s\n' "$dest" >> "$GITHUB_ENV"
