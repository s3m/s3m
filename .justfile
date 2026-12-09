# Run all tests (unit + e2e integration tests with RustFS)
test: clippy fmt doc test-unit test-integration

# Run only unit tests (both workspace crates: s3m + s3m-core)
test-unit:
  cargo test --workspace --lib
  # s3m-core without its default `stream` feature: the S3 client alone.
  cargo test -p s3m-core --lib --no-default-features
  # A client without a proxy, in a process whose environment names one.
  cargo test -p s3m-core --test without_proxy_env
  just one-crypto

# One crypto library: what s3m builds, for each platform it ships for, takes
# its digests, HMACs and TLS from aws-lc-rs, and has no ring in it (#110).
one-crypto:
  #!/usr/bin/env bash
  set -euo pipefail
  for target in x86_64-unknown-linux-gnu x86_64-unknown-freebsd aarch64-apple-darwin x86_64-pc-windows-msvc; do
    if tree=$(cargo tree --locked -q -e normal -i ring --target "$target" 2>&1); then
      if [[ -n "$tree" ]]; then
        echo "ring is built for $target:"
        echo "$tree"
        exit 1
      fi
    elif ! grep -q "did not match any packages" <<<"$tree"; then
      echo "$tree"
      exit 1
    fi
  done
  echo "one crypto library on every platform"

# Start RustFS container with Podman for integration tests
container:
  #!/usr/bin/env bash
  set -euo pipefail

  echo "🐳 Starting RustFS container with Podman..."
  RUSTFS_CONTAINER_NAME="s3m-test-rustfs"

  if podman ps --filter "name=${RUSTFS_CONTAINER_NAME}" --quiet | grep -q .; then
    echo "✅ RustFS container is already running"
    exit 0
  fi

  podman rm -f ${RUSTFS_CONTAINER_NAME} 2>/dev/null || true

  podman run -d \
    --name ${RUSTFS_CONTAINER_NAME} \
    -p 9000:9000 \
    -p 9001:9001 \
    -e RUSTFS_ACCESS_KEY=rustfsadmin \
    -e RUSTFS_SECRET_KEY=rustfsadmin \
    ghcr.io/rustfs/rustfs:1.0.0

  echo "Waiting for RustFS to be ready..."
  timeout 30 bash -c 'until curl -sf http://localhost:9000/health/ready &>/dev/null; do sleep 1; done' || {
    echo "❌ RustFS failed to become healthy"
    podman logs ${RUSTFS_CONTAINER_NAME}
    exit 1
  }

  echo "✅ RustFS is ready at http://localhost:9000"

# Debug: check environment and RustFS connectivity
test-debug:
  #!/usr/bin/env bash
  set -euo pipefail

  echo "🔍 Checking RustFS setup..."

  # Check if RustFS is accessible
  if curl -sf http://localhost:9000/health/ready &>/dev/null; then
    echo "✅ RustFS is accessible at http://localhost:9000"
  else
    echo "❌ RustFS is NOT accessible at http://localhost:9000"
    exit 1
  fi

  # Set and verify environment variables
  export RUSTFS_ENDPOINT=http://localhost:9000
  export RUSTFS_ACCESS_KEY=rustfsadmin
  export RUSTFS_SECRET_KEY=rustfsadmin

  echo "✅ Environment variables:"
  echo "   RUSTFS_ENDPOINT=${RUSTFS_ENDPOINT}"
  echo "   RUSTFS_ACCESS_KEY=${RUSTFS_ACCESS_KEY}"
  echo "   RUSTFS_SECRET_KEY=${RUSTFS_SECRET_KEY}"

  echo ""
  echo "🧪 Running single test with debug output..."
  cargo test --test e2e_binary test_binary_version -- --nocapture

# Run e2e tests in an owned disposable RustFS service, or an explicit external one.
[positional-arguments]
test-integration *args:
  ./scripts/test-with-podman.sh "$@"

# `just test-stress` runs the streams tests 100 times; `just test-stress 300
# --workspace --lib` runs the unit tests 300 times. The output of each failed run
# is kept in target/stress/.
# Run a test target many times to catch a flaky test
test-stress runs='100' *args='--test integration_streams':
  #!/usr/bin/env bash
  set -euo pipefail

  # Build once, so a compile error stops here and the runs below only run tests.
  cargo test --no-run {{args}}

  out=target/stress
  rm -rf "$out"
  mkdir -p "$out"
  failed=0
  for run in $(seq 1 {{runs}}); do
    if ! cargo test {{args}} >"$out/run.log" 2>&1; then
      failed=$((failed + 1))
      mv "$out/run.log" "$out/failed-$run.log"
      echo "run $run failed: $out/failed-$run.log"
      grep -E '^---- .* stdout ----$' "$out/failed-$run.log" || true
    fi
  done
  rm -f "$out/run.log"

  echo "$failed of {{runs}} runs failed"
  [ "$failed" -eq 0 ]

clippy:
  cargo clippy --workspace --all-targets --all-features
  # s3m-core without its default `stream` feature: the S3 client alone.
  cargo clippy -p s3m-core --all-targets --no-default-features

fmt:
  cargo fmt --all -- --check

# Build the docs the way docs.rs does: a rustdoc warning is an error
doc:
  cargo doc --workspace --no-deps
  cargo doc -p s3m-core --no-deps --no-default-features

coverage:
  CARGO_INCREMENTAL=0 RUSTFLAGS='-Cinstrument-coverage' LLVM_PROFILE_FILE='{{justfile_directory()}}/coverage-%p-%m.profraw' cargo test --workspace
  grcov . --binary-path ./target/debug/deps/ -s . -t html --branch --ignore-not-existing --ignore '../*' --ignore "/*" -o target/coverage/html
  firefox target/coverage/html/index.html
  rm -rf *.profraw

# Prepare a signed patch release candidate and push sandbox
bump:
    @bash scripts/bump-version.sh patch

# Prepare a signed minor release candidate and push sandbox
bump-minor:
    @bash scripts/bump-version.sh minor

# Prepare a signed major release candidate and push sandbox
bump-major:
    @bash scripts/bump-version.sh major

# Release develop: start the release workflow, follow it, then fast-forward main
release:
    @bash .github/scripts/release-develop.sh
