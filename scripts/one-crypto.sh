#!/usr/bin/env bash
# One crypto library (#110): what s3m builds, for every target it is
# developed or released for, takes its digests, HMACs and TLS from aws-lc-rs,
# and has no ring in it. A cargo failure is a failure: only a resolved tree
# without a ring package passes.
set -euo pipefail

targets=(
  x86_64-unknown-linux-gnu
  x86_64-unknown-linux-musl
  aarch64-unknown-linux-musl
  x86_64-unknown-freebsd
  aarch64-apple-darwin
  x86_64-apple-darwin
  x86_64-pc-windows-msvc
)

for target in "${targets[@]}"; do
  packages=$(cargo tree --locked --workspace --all-features -e no-dev \
    --prefix none --format '{p}' --target "$target")
  if grep -q '^ring v' <<<"$packages"; then
    echo "ring is built for $target:"
    cargo tree --locked --workspace --all-features -e no-dev --target "$target" -i ring
    exit 1
  fi
done
echo "one crypto library on every target"
