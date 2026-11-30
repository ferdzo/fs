#!/usr/bin/env bash
set -euo pipefail

# Repeatable release upgrade compatibility test:
# Writes objects & versions with a previous release git ref (default: latest tag),
# restarts the current workspace build on the exact same DATA_PATH, and verifies reads + new writes.

if ! command -v aws >/dev/null 2>&1; then
  echo "error: aws CLI v2 is required for test-upgrade" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OLD_REF="${1:-$(git -C "$REPO_ROOT" tag --sort=-v:refname | head -n 1)}"
if [ -z "$OLD_REF" ]; then
  echo "error: no git tags found and no ref argument supplied" >&2
  exit 1
fi

TMP_DIR="$(mktemp -d)"
DATA_DIR="$TMP_DIR/data"
SRC_OLD="$TMP_DIR/old-src"
PORT="${FS_UPGRADE_PORT:-2696}"
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID" >/dev/null 2>&1 || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

mkdir -p "$DATA_DIR" "$SRC_OLD"
echo "[upgrade] Exporting ${OLD_REF} and building old + current binaries..."
git -C "$REPO_ROOT" archive "$OLD_REF" | tar -x -C "$SRC_OLD"
(cd "$SRC_OLD" && go build -o "$TMP_DIR/fs-old" .)
(cd "$REPO_ROOT" && go build -o "$TMP_DIR/fs-new" .)

start_srv() {
  local bin="$1"
  DATA_PATH="$DATA_DIR" \
  ADDRESS=127.0.0.1 \
  PORT="$PORT" \
  METRICS_PORT=0 \
  CHUNK_SIZE=65536 \
  GC_ENABLED=false \
  FS_AUTH_ENABLED=true \
  FS_AUTH_REGION=us-east-1 \
  ADMIN_API_ENABLED=true \
  FS_MASTER_KEY=MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY= \
  FS_ROOT_USER=upgradeadmin \
  FS_ROOT_PASSWORD=upgradesecret \
    "$bin" server >"$TMP_DIR/server.log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 40); do
    if curl -sf "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  cat "$TMP_DIR/server.log" >&2
  return 1
}

stop_srv() {
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID"
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
}

export AWS_ACCESS_KEY_ID=upgradeadmin
export AWS_SECRET_ACCESS_KEY=upgradesecret
export AWS_DEFAULT_REGION=us-east-1
EP="http://127.0.0.1:${PORT}"

head -c 200000 /dev/urandom >"$TMP_DIR/old.bin"
OLD_SHA="$(sha256sum "$TMP_DIR/old.bin" | awk '{print $1}')"

start_srv "$TMP_DIR/fs-old"
aws --endpoint-url "$EP" s3 mb s3://upgrade-b >/dev/null
aws --endpoint-url "$EP" s3 cp "$TMP_DIR/old.bin" s3://upgrade-b/old.bin >/dev/null
stop_srv

echo "[upgrade] Starting current build on ${OLD_REF} DATA_PATH..."
start_srv "$TMP_DIR/fs-new"
aws --endpoint-url "$EP" s3 cp s3://upgrade-b/old.bin "$TMP_DIR/old-got.bin" >/dev/null
NEW_SHA="$(sha256sum "$TMP_DIR/old-got.bin" | awk '{print $1}')"
if [ "$OLD_SHA" != "$NEW_SHA" ]; then
  echo "error: old object SHA mismatch after upgrade ($OLD_SHA != $NEW_SHA)" >&2
  exit 1
fi

head -c 150000 /dev/urandom >"$TMP_DIR/after.bin"
AFTER_SHA="$(sha256sum "$TMP_DIR/after.bin" | awk '{print $1}')"
aws --endpoint-url "$EP" s3 cp "$TMP_DIR/after.bin" s3://upgrade-b/after.bin >/dev/null
aws --endpoint-url "$EP" s3 cp s3://upgrade-b/after.bin "$TMP_DIR/after-got.bin" >/dev/null
if [ "$AFTER_SHA" != "$(sha256sum "$TMP_DIR/after-got.bin" | awk '{print $1}')" ]; then
  echo "error: post-upgrade object mismatch" >&2
  exit 1
fi

echo "[upgrade] PASS: ${OLD_REF} -> HEAD preserved data cleanly and accepted new writes."
