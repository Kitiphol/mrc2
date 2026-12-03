#!/usr/bin/env bash
# Stop every process started by start-cluster.sh or start-node.sh.
set -uo pipefail
source "$(dirname "$0")/lib.sh"
pids=()
for f in "$RUN"/*.pid; do
  [ -f "$f" ] || continue
  pid=$(cat "$f")
  rm -f "$f"
  is_ours "$pid" || continue      # stale pid file: not ours any more
  kill -CONT "$pid" 2>/dev/null   # a router mrc-check left paused
  kill "$pid" 2>/dev/null
  pids+=("$pid")
done
# Wait for them to really go. Returning while a process still holds its port
# lets the next start-cluster.sh collide with it.
for pid in "${pids[@]:-}"; do
  [ -n "$pid" ] || continue
  wait_gone "$pid" || echo "warning: pid $pid did not exit" >&2
done
echo "stopped"
