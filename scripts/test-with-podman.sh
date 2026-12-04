#!/usr/bin/env bash
# Run the integration suite, or pass cargo test arguments to select tests.
# Example: ./scripts/test-with-podman.sh --test e2e_binary -- --nocapture
set -euo pipefail

if [[ -z "${RUSTFS_ENDPOINT+x}" ]]; then
  # A fresh service is the cleanup boundary for COMPLIANCE retention.
  # Never reuse or remove the separately managed `just container` service.
  id=$(podman run -d \
    -p 127.0.0.1::9000 \
    --tmpfs /data:rw,mode=1777 --tmpfs /logs:rw,mode=1777 \
    -e RUSTFS_ACCESS_KEY=rustfsadmin -e RUSTFS_SECRET_KEY=rustfsadmin \
    ghcr.io/rustfs/rustfs:1.0.0)
  cleanup() {
    status=$?
    trap - EXIT
    podman rm -f "$id" || status=$?
    exit "$status"
  }
  trap cleanup EXIT
  address=$(podman port "$id" 9000/tcp)
  export RUSTFS_ENDPOINT="http://${address}"
  export RUSTFS_ACCESS_KEY=rustfsadmin RUSTFS_SECRET_KEY=rustfsadmin
  export S3M_DISPOSABLE_OBJECT_LOCK_ENDPOINT="$RUSTFS_ENDPOINT"
  export S3M_DISPOSABLE_OBJECT_LOCK_CONTAINER_ID="$id"
  timeout 30 curl -fs --retry 30 --retry-all-errors --retry-delay 1 "$RUSTFS_ENDPOINT/health/ready" >/dev/null
fi

# Retention tests on an external endpoint require an explicit disposable owner.
export RUSTFS_ACCESS_KEY=${RUSTFS_ACCESS_KEY:-rustfsadmin}
export RUSTFS_SECRET_KEY=${RUSTFS_SECRET_KEY:-rustfsadmin}

echo "🧪 Running e2e tests with RustFS..."
export RUST_TEST_THREADS=${RUST_TEST_THREADS:-1}
if [[ $# -eq 0 ]]; then
  set -- --tests
fi
cargo test "$@"
