#!/usr/bin/env bash
set -euo pipefail

# Repeatable real-ENOSPC verification using rootless podman + a size-bounded tmpfs.
# Builds a static fs binary into a scratch image (no base image pull needed).

if ! command -v podman >/dev/null 2>&1; then
  echo "error: podman is required for test-enospc" >&2
  exit 1
fi
if ! command -v aws >/dev/null 2>&1; then
  echo "error: aws CLI v2 is required for test-enospc" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP_DIR="$(mktemp -d)"
CONTAINER_NAME="fs-enospc-$$"
IMAGE_TAG="fs-enospc-test:$$"
PORT="${FS_ENOSPC_PORT:-2694}"

cleanup() {
  podman rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
  podman rmi -f "$IMAGE_TAG" >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "[enospc] Building static Linux binary..."
(cd "$REPO_ROOT" && CGO_ENABLED=0 GOOS=linux go build -o "$TMP_DIR/fs-bin" .)

cat >"$TMP_DIR/Containerfile" <<'EOF'
FROM scratch
COPY fs-bin /fs-bin
ENTRYPOINT ["/fs-bin", "server"]
EOF

podman build -q -t "$IMAGE_TAG" -f "$TMP_DIR/Containerfile" "$TMP_DIR" >/dev/null

echo "[enospc] Starting container with 8 MiB /data tmpfs..."
podman run -d --name "$CONTAINER_NAME" \
  --tmpfs /data:rw,size=8m \
  -p "127.0.0.1:${PORT}:2600" \
  -e DATA_PATH=/data \
  -e ADDRESS=0.0.0.0 \
  -e PORT=2600 \
  -e METRICS_PORT=0 \
  -e CHUNK_SIZE=262144 \
  -e GC_ENABLED=true \
  -e GC_INTERVAL_SECONDS=3600 \
  -e GC_GRACE_SECONDS=0 \
  -e FS_AUTH_ENABLED=true \
  -e FS_AUTH_REGION=us-east-1 \
  -e ADMIN_API_ENABLED=true \
  -e FS_MASTER_KEY=MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY= \
  -e FS_ROOT_USER=enospcadmin \
  -e FS_ROOT_PASSWORD=enospcsecret \
  "$IMAGE_TAG" >/dev/null

for _ in $(seq 1 40); do
  if curl -sf "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
curl -sf "http://127.0.0.1:${PORT}/healthz" >/dev/null

export AWS_ACCESS_KEY_ID=enospcadmin
export AWS_SECRET_ACCESS_KEY=enospcsecret
export AWS_DEFAULT_REGION=us-east-1
EP="http://127.0.0.1:${PORT}"

aws --endpoint-url "$EP" s3 mb s3://enospc-test >/dev/null

# Upload one 3 MiB keeper file, verify checksum, then attempt a 7 MiB file that hits ENOSPC.
head -c 3145728 /dev/urandom >"$TMP_DIR/keep.bin"
head -c 7340032 /dev/urandom >"$TMP_DIR/too-big.bin"
KEEP_SHA="$(sha256sum "$TMP_DIR/keep.bin" | awk '{print $1}')"

aws --endpoint-url "$EP" s3 cp "$TMP_DIR/keep.bin" s3://enospc-test/keep.bin >/dev/null

echo "[enospc] Uploading 7 MiB payload into 8 MiB tmpfs (expecting clean failure)..."
if aws --endpoint-url "$EP" s3 cp "$TMP_DIR/too-big.bin" s3://enospc-test/too-big.bin >/dev/null 2>&1; then
  echo "error: over-capacity upload unexpectedly succeeded" >&2
  exit 1
fi

if aws --endpoint-url "$EP" s3 ls s3://enospc-test/too-big.bin | grep -q too-big.bin; then
  echo "error: failed ENOSPC upload left partial object visible" >&2
  exit 1
fi

# Existing file must still read exact bytes, and after deleting keep.bin + GC, a new upload succeeds.
aws --endpoint-url "$EP" s3 cp s3://enospc-test/keep.bin "$TMP_DIR/keep-got.bin" >/dev/null
GOT_SHA="$(sha256sum "$TMP_DIR/keep-got.bin" | awk '{print $1}')"
if [ "$KEEP_SHA" != "$GOT_SHA" ]; then
  echo "error: keep.bin corrupted during ENOSPC ($KEEP_SHA != $GOT_SHA)" >&2
  exit 1
fi

aws --endpoint-url "$EP" s3 rm s3://enospc-test/keep.bin >/dev/null
curl -sf --aws-sigv4 "aws:amz:us-east-1:s3" --user "enospcadmin:enospcsecret" -X POST "${EP}/_admin/v1/gc" >/dev/null

head -c 1048576 /dev/urandom >"$TMP_DIR/recover.bin"
aws --endpoint-url "$EP" s3 cp "$TMP_DIR/recover.bin" s3://enospc-test/recover.bin >/dev/null
echo "[enospc] PASS: real ENOSPC rejected safely, existing data preserved, and space reclaimed via GC."
