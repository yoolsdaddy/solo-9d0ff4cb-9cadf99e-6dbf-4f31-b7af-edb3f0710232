#!/usr/bin/env bash
# Wipe local demo data and logs (stops the cluster first).
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
"$ROOT_DIR/scripts/local_stop_cluster.sh" || true
rm -rf "$ROOT_DIR/.local-data" "$ROOT_DIR/.local-logs"
echo "[clean] local demo data removed"
