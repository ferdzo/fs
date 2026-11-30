#!/usr/bin/env bash
set -euo pipefail

# Repeatable warp baseline benchmark runner for fs (`disk` or `erasure`).
# Saves raw warp archives to BENCH_OUT_DIR (default ./bench-results) so runs can
# be compared directly with `warp cmp <old.csv.zst> <new.csv.zst>`.

WARP_BIN="${WARP_BIN:-$(command -v warp || echo "$HOME/go/bin/warp")}"
if [ ! -x "$WARP_BIN" ]; then
  echo "error: warp binary not found (set WARP_BIN or install MinIO warp)" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BACKEND="${FS_STORAGE_BACKEND:-disk}"
DURATION="${WARP_DURATION:-15s}"
PORT="${FS_BENCH_PORT:-2697}"
TMP_DIR="$(mktemp -d)"
OUT_DIR="${BENCH_OUT_DIR:-$TMP_DIR/results}"
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID" >/dev/null 2>&1 || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

mkdir -p "$TMP_DIR/meta" "$OUT_DIR"
(cd "$REPO_ROOT" && go build -o "$TMP_DIR/fs-bin" .)

EXTRA_ENV=()
if [ "$BACKEND" = "erasure" ]; then
  mkdir -p "$TMP_DIR/d0" "$TMP_DIR/d1" "$TMP_DIR/d2" "$TMP_DIR/d3" "$TMP_DIR/d4" "$TMP_DIR/d5"
  EXTRA_ENV+=(
    "FS_STORAGE_BACKEND=erasure"
    "FS_ERASURE_DATA_SHARDS=4"
    "FS_ERASURE_PARITY_SHARDS=2"
    "FS_ERASURE_PATHS=$TMP_DIR/d0,$TMP_DIR/d1,$TMP_DIR/d2,$TMP_DIR/d3,$TMP_DIR/d4,$TMP_DIR/d5"
  )
else
  EXTRA_ENV+=("FS_STORAGE_BACKEND=disk")
fi

env \
  DATA_PATH="$TMP_DIR/meta" \
  ADDRESS=127.0.0.1 \
  PORT="$PORT" \
  METRICS_PORT=0 \
  CHUNK_SIZE="${CHUNK_SIZE:-4194304}" \
  GC_ENABLED=true \
  GC_INTERVAL_SECONDS=3600 \
  GC_GRACE_SECONDS=0 \
  FS_AUTH_ENABLED=true \
  FS_AUTH_REGION=us-east-1 \
  ADMIN_API_ENABLED=true \
  FS_MASTER_KEY=MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY= \
  FS_ROOT_USER=warpadmin \
  FS_ROOT_PASSWORD=warpsecret \
  "${EXTRA_ENV[@]}" \
  "$TMP_DIR/fs-bin" server >"$TMP_DIR/server.log" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 40); do
  if curl -sf "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
curl -sf "http://127.0.0.1:${PORT}/healthz" >/dev/null

COMMON=(--host="127.0.0.1:${PORT}" --access-key=warpadmin --secret-key=warpsecret --insecure --duration="$DURATION")
"$WARP_BIN" multipart "${COMMON[@]}" --concurrent=4 --parts=10 --part.size=5MiB --bucket=warp-mp --benchdata="${OUT_DIR}/multipart-${BACKEND}"
"$WARP_BIN" mixed "${COMMON[@]}" --concurrent=16 --obj.size=4KiB --bucket=warp-4k --benchdata="${OUT_DIR}/mixed-4k-${BACKEND}"
"$WARP_BIN" mixed "${COMMON[@]}" --concurrent=16 --obj.size=1MiB --bucket=warp-1m --benchdata="${OUT_DIR}/mixed-1m-${BACKEND}"

curl -sf --aws-sigv4 "aws:amz:us-east-1:s3" --user "warpadmin:warpsecret" -X POST "http://127.0.0.1:${PORT}/_admin/v1/gc" >/dev/null
echo "[warp] Completed (${BACKEND}). Bench data saved under ${OUT_DIR}"
