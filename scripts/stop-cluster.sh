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

# Anything of ours with no pid file would otherwise survive holding its port
# while this script reported success: a run that was killed before it could
# write one, or a pid file removed while the process was slow to die.
for name in mrc-node mrc-router mrc-coordinator; do
  for pid in $(ours_named "$name"); do
    kill -CONT "$pid" 2>/dev/null
    kill "$pid" 2>/dev/null
    pids+=("$pid")
  done
done

# Wait for them to really go. Returning while a process still holds its port
# lets the next start-cluster.sh collide with it.
left=0
for pid in "${pids[@]:-}"; do
  [ -n "$pid" ] || continue
  wait_gone "$pid" || { echo "warning: pid $pid would not exit" >&2; left=1; }
done

# Never say "stopped" while one of ours is still alive.
for name in mrc-node mrc-router mrc-coordinator; do
  remaining=$(ours_named "$name" | tr '\n' ' ')
  if [ -n "${remaining// /}" ]; then
    echo "warning: $name still running (pids: $remaining)" >&2
    left=1
  fi
done

if [ "$left" = 0 ]; then
  echo "stopped"
else
  echo "NOT fully stopped: see the warnings above" >&2
  exit 1
fi
