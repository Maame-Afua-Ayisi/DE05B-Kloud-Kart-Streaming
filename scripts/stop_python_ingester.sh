#!/usr/bin/env bash
# Stop the plain Python ingester (ADR-004). A batch in progress either commits or
# rolls back: both are safe, the next start re-reads any file without a committed log row.
#   scripts/stop_python_ingester.sh
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
if docker compose exec -T spark pkill -f python_ingester.py; then echo "stopped"; else echo "python ingester not running"; fi
