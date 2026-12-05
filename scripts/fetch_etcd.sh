#!/usr/bin/env bash
# Download the etcd/etcdctl/etcdutl release binaries used by local-process mode.
# Docker Compose mode does not need this (it uses the quay.io etcd image).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VERSION="${ETCD_VERSION:-v3.5.21}"
MIRROR="${ETCD_MIRROR:-https://mirrors.huaweicloud.com/etcd}"
DIST_DIR="$ROOT_DIR/tools/etcd-dist"
BIN_DIR="$ROOT_DIR/tools/etcd"
TARBALL="etcd-${VERSION}-linux-amd64.tar.gz"

mkdir -p "$DIST_DIR" "$BIN_DIR"
if [ -x "$BIN_DIR/etcd" ] && "$BIN_DIR/etcd" --version 2>/dev/null | grep -q "$VERSION"; then
  echo "[fetch] etcd $VERSION already present in $BIN_DIR"
  exit 0
fi

echo "[fetch] downloading $TARBALL from $MIRROR/$VERSION"
curl -fSL --retry 3 -o "$DIST_DIR/etcd.tar.gz" "$MIRROR/$VERSION/$TARBALL"
tar -xzf "$DIST_DIR/etcd.tar.gz" -C "$DIST_DIR"
cp "$DIST_DIR/etcd-${VERSION}-linux-amd64/etcd" \
   "$DIST_DIR/etcd-${VERSION}-linux-amd64/etcdctl" \
   "$DIST_DIR/etcd-${VERSION}-linux-amd64/etcdutl" "$BIN_DIR/"
"$BIN_DIR/etcd" --version
echo "[fetch] installed into $BIN_DIR"
