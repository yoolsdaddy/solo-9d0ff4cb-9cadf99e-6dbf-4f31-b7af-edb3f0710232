#!/usr/bin/env bash
# Run the Flask control panel with the project virtualenv.
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ETCD_ENDPOINTS="${ETCD_ENDPOINTS:-http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383}"
export ETCD_QUOTA_BYTES="${ETCD_QUOTA_BYTES:-8388608}"
export WEB_PORT="${WEB_PORT:-5000}"
exec "$ROOT_DIR/.venv/bin/python" -m app.web
