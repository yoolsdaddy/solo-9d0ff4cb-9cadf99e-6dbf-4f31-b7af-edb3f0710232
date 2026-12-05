#!/usr/bin/env bash
# Start a 3-member etcd cluster as local processes (no Docker required).
# Mirrors docker-compose.yml: same ports, same 8MiB quota, no auto-compaction.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ETCD_BIN="${ETCD_BIN:-$ROOT_DIR/tools/etcd/etcd}"
DATA_DIR="$ROOT_DIR/.local-data"
LOG_DIR="$ROOT_DIR/.local-logs"
QUOTA="${ETCD_QUOTA_BYTES:-8388608}"
TOKENS="node1=2379:2380 node2=2381:2382 node3=2383:2384"

mkdir -p "$DATA_DIR" "$LOG_DIR"

declare -A CPORTS PPORTS
for spec in $TOKENS; do
  name="${spec%%=*}"; ports="${spec#*=}"
  CPORTS[$name]="${ports%%:*}"
  PPORTS[$name]="${ports##*:}"
done

INITIAL_CLUSTER="node1=http://127.0.0.1:${PPORTS[node1]},node2=http://127.0.0.1:${PPORTS[node2]},node3=http://127.0.0.1:${PPORTS[node3]}"

for name in node1 node2 node3; do
  cport="${CPORTS[$name]}"
  pport="${PPORTS[$name]}"
  echo "[start] $name  client=127.0.0.1:$cport  peer=127.0.0.1:$pport"
  "$ETCD_BIN" \
    --name "$name" \
    --data-dir "$DATA_DIR/$name" \
    --listen-client-urls "http://127.0.0.1:$cport" \
    --advertise-client-urls "http://127.0.0.1:$cport" \
    --listen-peer-urls "http://127.0.0.1:$pport" \
    --initial-advertise-peer-urls "http://127.0.0.1:$pport" \
    --initial-cluster "$INITIAL_CLUSTER" \
    --initial-cluster-state new \
    --initial-cluster-token nospace-demo \
    --quota-backend-bytes "$QUOTA" \
    --auto-compaction-mode periodic \
    --auto-compaction-retention 0 \
    >"$LOG_DIR/$name.log" 2>&1 &
  echo $! > "$DATA_DIR/$name.pid"
done

# Wait for health on every member (up to ~30s).
for name in node1 node2 node3; do
  url="http://127.0.0.1:${CPORTS[$name]}/health"
  for _ in $(seq 1 60); do
    if curl -fsS --max-time 2 "$url" >/dev/null 2>&1; then
      echo "[start] $name healthy"
      break
    fi
    sleep 0.5
  done
done
echo "[start] cluster ready; logs in $LOG_DIR"
