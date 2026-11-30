#!/usr/bin/env bash
set -euo pipefail

# Repeatable restic S3 backup / check / restore / tree-diff test against compiled fs binary.

if ! command -v restic >/dev/null 2>&1; then
  echo "error: restic is required (install via package manager, e.g. dnf/apt install restic)" >&2
  exit 1
fi
if ! command -v aws >/dev/null 2>&1; then
  echo "error: aws CLI v2 is required to create the target bucket" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP_DIR="$(mktemp -d)"
PORT="${FS_RESTIC_PORT:-2695}"
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID" >/dev/null 2>&1 || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

mkdir -p "$TMP_DIR/data" "$TMP_DIR/src/sub" "$TMP_DIR/restored"
(cd "$REPO_ROOT" && go build -o "$TMP_DIR/fs-bin" .)

DATA_PATH="$TMP_DIR/data" \
ADDRESS=127.0.0.1 \
PORT="$PORT" \
METRICS_PORT=0 \
CHUNK_SIZE=1048576 \
GC_ENABLED=true \
GC_INTERVAL_SECONDS=3600 \
GC_GRACE_SECONDS=0 \
FS_AUTH_ENABLED=true \
FS_AUTH_REGION=us-east-1 \
ADMIN_API_ENABLED=true \
FS_MASTER_KEY=MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY= \
FS_ROOT_USER=resticadmin \
FS_ROOT_PASSWORD=resticsecret \
  "$TMP_DIR/fs-bin" server >"$TMP_DIR/server.log" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 40); do
  if curl -sf "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
curl -sf "http://127.0.0.1:${PORT}/healthz" >/dev/null

export AWS_ACCESS_KEY_ID=resticadmin
export AWS_SECRET_ACCESS_KEY=resticsecret
export AWS_DEFAULT_REGION=us-east-1
export RESTIC_REPOSITORY="s3:http://127.0.0.1:${PORT}/restic-repo"
export RESTIC_PASSWORD="restic-test-passphrase"

aws --endpoint-url "http://127.0.0.1:${PORT}" s3 mb s3://restic-repo >/dev/null

head -c 2621440 /dev/urandom >"$TMP_DIR/src/large.bin"
printf 'hello restic\n' >"$TMP_DIR/src/sub/note.txt"
ln -s sub/note.txt "$TMP_DIR/src/note-link"

restic init >/dev/null
restic backup "$TMP_DIR/src" >/dev/null
restic check --read-data >/dev/null
restic restore latest --target "$TMP_DIR/restored" >/dev/null

diff -r "$TMP_DIR/src" "$TMP_DIR/restored${TMP_DIR}/src"
echo "[restic] PASS: init, backup, check --read-data, restore, and tree diff succeeded."
