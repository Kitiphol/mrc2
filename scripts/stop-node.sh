#!/usr/bin/env bash
# Stop one storage node: scripts/stop-node.sh HOST:PORT
# (or MRC_NODE_ADDR=HOST:PORT, as mrc-check's --stop-node sets it).
set -euo pipefail
source "$(dirname "$0")/lib.sh"
addr="${1:-${MRC_NODE_ADDR:?give HOST:PORT}}"
pidfile="$RUN/node-${addr##*:}.pid"
[ -f "$pidfile" ] || { echo "no pid file for $addr" >&2; exit 1; }
kill "$(cat "$pidfile")" 2>/dev/null || true
rm -f "$pidfile"
