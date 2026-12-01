#!/usr/bin/env bash
# Stop every process started by start-cluster.sh or start-node.sh.
set -uo pipefail
source "$(dirname "$0")/lib.sh"
for f in "$RUN"/*.pid; do
  [ -f "$f" ] || continue
  pid=$(cat "$f")
  kill -CONT "$pid" 2>/dev/null   # a router mrc-check left paused
  kill "$pid" 2>/dev/null
  rm -f "$f"
done
echo "stopped"
