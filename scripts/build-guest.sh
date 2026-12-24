#!/bin/bash
# Build the workspace guest initramfs: static guestd (PID 1) + busybox.
# Usage: scripts/build-guest.sh <busybox-path> <out-initrd.gz>
set -euo pipefail
BUSYBOX=${1:-/usr/bin/busybox}
OUT=${2:-/work/ws/initrd.gz}
HERE=$(cd "$(dirname "$0")/.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin" "$TMP/dev" "$TMP/proc" "$TMP/sys" "$TMP/tmp" "$TMP/workspace"
cp "$BUSYBOX" "$TMP/bin/busybox"
for a in sh ls cat echo mkdir mount umount rm cp mv grep sed find chmod chown \
         sleep sync poweroff reboot halt df du head tail wc touch true false \
         env printf test uname id hostname basename dirname sort uniq cut base64; do
  ln -sf busybox "$TMP/bin/$a"
done
(cd "$HERE/resources/workspace/guestd" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags='-s -w' -o "$TMP/init" .)
chmod +x "$TMP/init"
(cd "$TMP" && find . | cpio -o -H newc 2>/dev/null | gzip -1) > "$OUT"
echo "built $OUT ($(stat -c%s "$OUT") bytes)"
