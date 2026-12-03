#!/usr/bin/env bash
# Stop one storage node: scripts/stop-node.sh HOST:PORT
# (or MRC_NODE_ADDR=HOST:PORT, as mrc-check's --stop-node sets it).
set -euo pipefail
source "$(dirname "$0")/lib.sh"
addr="${1:-${MRC_NODE_ADDR:?give HOST:PORT}}"
pidfile="$RUN/node-${addr##*:}.pid"
[ -f "$pidfile" ] || { echo "no pid file for $addr" >&2; exit 1; }
pid=$(cat "$pidfile")
rm -f "$pidfile"
if is_ours "$pid" mrc-node; then
  kill "$pid" 2>/dev/null || true
  wait_gone "$pid" || echo "warning: node $addr did not exit" >&2
else
  # The pid now belongs to something else (or nothing): signalling it would
  # hit an innocent process.
  echo "note: $addr was already gone (pid $pid is not one of ours)" >&2
fi
