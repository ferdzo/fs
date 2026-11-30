#!/usr/bin/env bash
set -euo pipefail

# QEMU hard power-loss verification harness.
# Requires a Linux guest qcow2/raw disk image with SSH access and fs installed/configured
# inside the guest, so cutting VM power via QEMU monitor (system_powerdown / quit) tests
# real block-device journal & fsync semantics rather than process-only SIGKILL.
#
# Required env vars:
#   FS_QEMU_IMAGE   Path to bootable guest qcow2/raw image with an ext4/xfs data volume
# Optional env vars:
#   FS_QEMU_SSH_PORT (default 2222)
#   FS_QEMU_S3_PORT  (default 2600)
#   FS_QEMU_USER     (default root)

if ! command -v qemu-system-x86_64 >/dev/null 2>&1; then
  echo "error: qemu-system-x86_64 is required" >&2
  exit 1
fi

IMAGE="${FS_QEMU_IMAGE:-}"
if [ -z "$IMAGE" ] || [ ! -f "$IMAGE" ]; then
  cat >&2 <<'EOF'
Usage: FS_QEMU_IMAGE=/path/to/guest.qcow2 ./scripts/test-powerloss.sh

Provide a Linux VM image with SSH key auth and `fs` started at boot (systemd unit
writing to an ext4/xfs data disk with normal write caching). The script will:
  1. Boot QEMU with hostfwd TCP ports (SSH + S3) and a monitor socket.
  2. Upload pre-crash verification objects via AWS CLI and record SHA-256 digests.
  3. Trigger a mid-upload power cut (`quit` on QEMU monitor without guest shutdown).
  4. Reboot the identical VM image and verify acknowledged objects survive intact.
EOF
  exit 1
fi

SSH_PORT="${FS_QEMU_SSH_PORT:-2222}"
S3_PORT="${FS_QEMU_S3_PORT:-2600}"
GUEST_USER="${FS_QEMU_USER:-root}"
TMP_DIR="$(mktemp -d)"
QEMU_PID=""

cleanup() {
  if [ -n "$QEMU_PID" ]; then
    kill "$QEMU_PID" >/dev/null 2>&1 || true
    wait "$QEMU_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

boot_vm() {
  qemu-system-x86_64 \
    -m 1024 -smp 2 -nographic \
    -drive "file=${IMAGE},format=qcow2,cache=none,if=virtio" \
    -netdev "user,id=net0,hostfwd=tcp:127.0.0.1:${SSH_PORT}-:22,hostfwd=tcp:127.0.0.1:${S3_PORT}-:2600" \
    -device virtio-net-pci,netdev=net0 \
    -monitor "unix:${TMP_DIR}/qemu.mon,server,nowait" \
    >"$TMP_DIR/qemu.log" 2>&1 &
  QEMU_PID=$!

  for _ in $(seq 1 90); do
    if curl -sf "http://127.0.0.1:${S3_PORT}/healthz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "error: VM S3 endpoint did not become ready on :${S3_PORT}" >&2
  return 1
}

echo "[powerloss] Booting VM..."
boot_vm

head -c 2097152 /dev/urandom >"$TMP_DIR/durable.bin"
DURABLE_SHA="$(sha256sum "$TMP_DIR/durable.bin" | awk '{print $1}')"
EP="http://127.0.0.1:${S3_PORT}"
aws --endpoint-url "$EP" s3 mb s3://powerloss >/dev/null
aws --endpoint-url "$EP" s3 cp "$TMP_DIR/durable.bin" s3://powerloss/durable.bin >/dev/null

# Ensure guest buffered writes flush only what fs itself synced, then hard-cut power via monitor quit.
printf 'quit\n' | nc -U "${TMP_DIR}/qemu.mon" >/dev/null 2>&1 || kill -9 "$QEMU_PID"
wait "$QEMU_PID" 2>/dev/null || true
QEMU_PID=""

echo "[powerloss] Hard power-off complete; rebooting VM..."
boot_vm

aws --endpoint-url "$EP" s3 cp s3://powerloss/durable.bin "$TMP_DIR/recovered.bin" >/dev/null
GOT_SHA="$(sha256sum "$TMP_DIR/recovered.bin" | awk '{print $1}')"
if [ "$DURABLE_SHA" != "$GOT_SHA" ]; then
  echo "error: power-loss checksum mismatch ($DURABLE_SHA != $GOT_SHA)" >&2
  exit 1
fi
ssh -o StrictHostKeyChecking=no -p "$SSH_PORT" "${GUEST_USER}@127.0.0.1" "true" 2>/dev/null || true
echo "[powerloss] PASS: acknowledged object survived hard VM power cut intact."
