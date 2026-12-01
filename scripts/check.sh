#!/usr/bin/env bash
# Run the course checker (mrc-check) against a fresh local cluster.
#
#   scripts/check.sh                      # default schedule: pause a router, add, resume, remove
#   scripts/check.sh --strict             # extra arguments go to `mrc-check run`
#   scripts/check.sh --schedule "" --duration 300s   # demo day: you run cluster-ctl by hand
#
# Finds mrc-check in $MRC_CHECK, on the PATH, or by cloning and building the
# course tools into tools/ (first run only).
set -euo pipefail
source "$(dirname "$0")/lib.sh"
ensure_built

CHK="${MRC_CHECK:-$(command -v mrc-check || true)}"
if [ -z "$CHK" ]; then
  CHK="$ROOT/tools/target/release/mrc-check"
  if [ ! -x "$CHK" ]; then
    [ -d "$ROOT/tools" ] || git clone -q https://github.com/cs-muic/goms-2026-t1-tools "$ROOT/tools"
    (cd "$ROOT/tools" && cargo build --release -q -p mrc-check)
  fi
fi

"$ROOT/scripts/stop-cluster.sh" >/dev/null
rm -f "$RUN"/*.log
"$ROOT/scripts/start-cluster.sh"
trap '"$ROOT/scripts/stop-cluster.sh" >/dev/null' EXIT

"$CHK" run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
  --start-node "$ROOT/scripts/start-node.sh" \
  --ctl "$BIN/cluster-ctl --coordinator 127.0.0.1:7000" \
  --stop-node "$ROOT/scripts/stop-node.sh" \
  --router-pid "@$RUN/router-6380.pid" --router-pid "@$RUN/router-6379.pid" \
  --history "$RUN/history.jsonl" \
  "$@"
