#!/usr/bin/env bash
# Restart one previously stopped member, reusing its data dir.
# local_start_member.sh node2
set -euo pipefail
NAME="${1:?usage: $0 node1|node2|node3}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ETCD_BIN="${ETCD_BIN:-$ROOT_DIR/tools/etcd/etcd}"
DATA_DIR="$ROOT_DIR/.local-data"
LOG_DIR="$ROOT_DIR/.local-logs"
QUOTA="${ETCD_QUOTA_BYTES:-8388608}"

case "$NAME" in
  node1) CPORT=2379; PPORT=2380 ;;
  node2) CPORT=2381; PPORT=2382 ;;
  node3) CPORT=2383; PPORT=2384 ;;
  *) echo "unknown member $NAME" >&2; exit 1 ;;
esac

# Refuse double start.
if [ -e "$DATA_DIR/$NAME.pid" ] && kill -0 "$(cat "$DATA_DIR/$NAME.pid")" 2>/dev/null; then
  echo "$NAME already running" >&2; exit 1
fi

INITIAL_CLUSTER="node1=http://127.0.0.1:2380,node2=http://127.0.0.1:2382,node3=http://127.0.0.1:2384"
"$ETCD_BIN" \
  --name "$NAME" \
  --data-dir "$DATA_DIR/$NAME" \
  --listen-client-urls "http://127.0.0.1:$CPORT" \
  --advertise-client-urls "http://127.0.0.1:$CPORT" \
  --listen-peer-urls "http://127.0.0.1:$PPORT" \
  --initial-advertise-peer-urls "http://127.0.0.1:$PPORT" \
  --initial-cluster "$INITIAL_CLUSTER" \
  --initial-cluster-state existing \
  --initial-cluster-token nospace-demo \
  --quota-backend-bytes "$QUOTA" \
  --auto-compaction-mode periodic \
  --auto-compaction-retention 0 \
  >"$LOG_DIR/$NAME.log" 2>&1 &
echo $! > "$DATA_DIR/$NAME.pid"
echo "[start-member] $NAME restarted (pid $(cat "$DATA_DIR/$NAME.pid"))"
