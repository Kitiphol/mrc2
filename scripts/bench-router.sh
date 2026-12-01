#!/usr/bin/env bash
# Router overhead: redis-benchmark against
#   standalone  one mrc-node --standalone (a plain single Micro-Redis)
#   1 node      a router in front of a 1-node cluster
#   3 nodes     a router in front of a 3-node cluster
# ROUNDS rounds, interleaved, median reported. Needs redis-benchmark.
#
#   scripts/bench-router.sh
#   ROUNDS=10 N=500000 scripts/bench-router.sh
set -euo pipefail
source "$(dirname "$0")/lib.sh"
ROUNDS="${ROUNDS:-5}"; N="${N:-200000}"; C="${C:-50}"
ensure_built
command -v redis-benchmark >/dev/null || { echo "redis-benchmark not found" >&2; exit 1; }
"$ROOT/scripts/stop-cluster.sh" >/dev/null

start() { "$BIN/$1" "${@:3}" >"$RUN/$2.log" 2>&1 & echo $! >"$RUN/$2.pid"; }
# standalone: one node serving every key
start mrc-node standalone --standalone --port 7900
# 1-node cluster: node 7801, coordinator 7800, router 7899
start mrc-node node-7801 --port 7801
wait_port 127.0.0.1 7801
start mrc-coordinator coord-7800 --port 7800 --nodes 127.0.0.1:7801
wait_port 127.0.0.1 7800
start mrc-router router-7899 --port 7899 --coordinator 127.0.0.1:7800
# 3-node cluster: nodes 7001-7003, coordinator 7000, router 6379
for p in 7001 7002 7003; do start mrc-node node-$p --port $p; done
for p in 7001 7002 7003; do wait_port 127.0.0.1 $p; done
start mrc-coordinator coordinator --port 7000 --nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
wait_port 127.0.0.1 7000
start mrc-router router-6379 --port 6379 --coordinator 127.0.0.1:7000
for p in 7900 7899 6379; do wait_port 127.0.0.1 $p; done
sleep 0.5   # let the routers fetch their rings

tmp=$(mktemp -d)
bench() { # port pipeline -> "set get" in requests/s
  redis-benchmark -p "$1" -t set,get -c "$C" -n "$N" -r 100000 -P "$2" --csv 2>/dev/null |
    awk -F'"' '/"SET"/{s=$4} /"GET"/{g=$4} END{printf "%d %d\n", s, g}'
}
for r in $(seq 1 "$ROUNDS"); do
  for t in "standalone 7900" "1-node 7899" "3-node 6379"; do
    set -- $t
    for p in 1 16; do echo "$(bench "$2" "$p")" >>"$tmp/$1-P$p"; done
  done
  printf '\r  round %d/%d' "$r" "$ROUNDS" >&2
done
echo >&2
median() { sort -n | awk '{v[NR]=$1} END{print (NR%2)?v[(NR+1)/2]:(v[NR/2]+v[NR/2+1])/2}'; }
echo "setup,pipeline,set_rps,get_rps"
for t in standalone 1-node 3-node; do
  for p in 1 16; do
    echo "$t,$p,$(cut -d' ' -f1 "$tmp/$t-P$p" | median),$(cut -d' ' -f2 "$tmp/$t-P$p" | median)"
  done
done
rm -rf "$tmp"
"$ROOT/scripts/stop-cluster.sh" >/dev/null
