#!/usr/bin/env bash
# Start a local cluster: a coordinator, storage nodes and routers.
#
#   scripts/start-cluster.sh                   # coordinator 7000, nodes 7001-7003, routers 6379 6380
#   NODES=5 VNODES=200 scripts/start-cluster.sh
#   BIND=0.0.0.0 HOST=192.168.1.20 scripts/start-cluster.sh   # reachable from other machines
#   NODE_ARGS="--chunk-keys 2 --chunk-pause-ms 5" scripts/start-cluster.sh   # slow migrations
#
# Logs and pid files go to run/. Stop everything with scripts/stop-cluster.sh.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

NODES="${NODES:-3}"
VNODES="${VNODES:-100}"
ROUTERS="${ROUTERS:-6379 6380}"
COORD_PORT="${COORD_PORT:-7000}"
BIND="${BIND:-127.0.0.1}"   # where processes listen
HOST="${HOST:-127.0.0.1}"   # how processes name and reach each other
NODE_ARGS="${NODE_ARGS:-}" # extra mrc-node options, e.g. "--chunk-pause-ms 5"

ensure_built
if ls "$RUN"/*.pid >/dev/null 2>&1; then
  echo "a cluster seems to be running already (pid files in $RUN); run scripts/stop-cluster.sh first" >&2
  exit 1
fi
# Second line of defence: a process with no pid file (a leftover from a run
# that was killed) must not be inherited by this cluster.
require_free "$HOST" "$COORD_PORT" $ROUTERS $(seq $((COORD_PORT + 1)) $((COORD_PORT + NODES)))

members=()
for i in $(seq 1 "$NODES"); do
  port=$((COORD_PORT + i))
  "$BIN/mrc-node" --bind "$BIND" --port "$port" $NODE_ARGS >"$RUN/node-$port.log" 2>&1 &
  echo $! >"$RUN/node-$port.pid"
  members+=("$HOST:$port")
done
for m in "${members[@]}"; do wait_port "${m%:*}" "${m##*:}" "$(cat "$RUN/node-${m##*:}.pid")"; done

nodes_csv=$(IFS=,; echo "${members[*]}")
"$BIN/mrc-coordinator" --bind "$BIND" --port "$COORD_PORT" --vnodes "$VNODES" \
  --nodes "$nodes_csv" >"$RUN/coordinator.log" 2>&1 &
echo $! >"$RUN/coordinator.pid"
wait_port "$HOST" "$COORD_PORT" "$(cat "$RUN/coordinator.pid")"

for port in $ROUTERS; do
  "$BIN/mrc-router" --bind "$BIND" --port "$port" --coordinator "$HOST:$COORD_PORT" \
    >"$RUN/router-$port.log" 2>&1 &
  echo $! >"$RUN/router-$port.pid"
done
for port in $ROUTERS; do wait_port "$HOST" "$port" "$(cat "$RUN/router-$port.pid")"; done

echo "coordinator  $HOST:$COORD_PORT   ($VNODES vnodes per node)"
echo "nodes        ${members[*]}"
echo "routers      $(for p in $ROUTERS; do printf '%s ' "$HOST:$p"; done)"
echo "logs         $RUN/"
