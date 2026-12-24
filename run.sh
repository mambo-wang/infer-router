#!/usr/bin/env bash
# One-shot launcher for infer-router.
#
# Usage:
#   ./run.sh                          # built-in par-test defaults
#   ./run.sh --config router.yaml     # custom fleet
#   ./run.sh --mode kafka             # local-index L1/L2 data plane
#   ./run.sh --help                   # all par_router.py flags
#
# Dependencies are checked first; see requirements.txt.
set -euo pipefail

# --- dependency check -----------------------------------------------------
check() {
    python3 -c "import $1" 2>/dev/null || {
        echo "missing dependency: $1  (pip install -r requirements.txt)" >&2
        exit 1
    }
}

check msgspec
check zmq
check transformers
if [ "${1:-}" = "--mode" ] && [ "${2:-}" = "kafka" ]; then
    check confluent_kafka
fi

# --- launch ----------------------------------------------------------------
exec python3 "$(dirname "$0")/par_router.py" "$@"
