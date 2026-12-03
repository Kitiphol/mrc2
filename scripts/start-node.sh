#!/usr/bin/env bash
# Start one fresh, empty storage node in the background and print its
# HOST:PORT as the last line, as mrc-check's --start-node expects.
#
#   scripts/start-node.sh            # picks a free port from 7101 up
#   PORT=7004 scripts/start-node.sh
#
# mrc-check sets MRC_NODE_SEQ (1, 2, ...); the port starts from 7100 + SEQ.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

BIND="${BIND:-127.0.0.1}"
HOST="${HOST:-127.0.0.1}"

ensure_built
port="${PORT:-$((7100 + ${MRC_NODE_SEQ:-1}))}"
while listening "$HOST" "$port"; do port=$((port + 1)); done

nohup "$BIN/mrc-node" --bind "$BIND" --port "$port" ${NODE_ARGS:-} "$@" >"$RUN/node-$port.log" 2>&1 </dev/null &
echo $! >"$RUN/node-$port.pid"
wait_port "$HOST" "$port" "$(cat "$RUN/node-$port.pid")"
echo "$HOST:$port"
