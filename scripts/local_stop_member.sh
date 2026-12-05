#!/usr/bin/env bash
# Stop a single member to simulate "member lost": local_stop_member.sh node2
set -euo pipefail
NAME="${1:?usage: $0 node1|node2|node3}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PIDFILE="$ROOT_DIR/.local-data/$NAME.pid"
[ -e "$PIDFILE" ] || { echo "no pid file for $NAME" >&2; exit 1; }
PID="$(cat "$PIDFILE")"
if kill -0 "$PID" 2>/dev/null; then
  echo "[stop-member] stopping $NAME (pid $PID)"
  kill -TERM "$PID"
  for _ in $(seq 1 20); do kill -0 "$PID" 2>/dev/null || break; sleep 0.25; done
  kill -KILL "$PID" 2>/dev/null || true
fi
rm -f "$PIDFILE"
echo "[stop-member] $NAME is down; docker equivalent: docker compose stop etcd-2"
