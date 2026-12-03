#!/usr/bin/env bash
# Check every requirement of the project against a live cluster, one by one,
# and print PASS or FAIL for each. Starts its own cluster and cleans up.
#
#   scripts/requirements.sh
#
# Exit status is 0 only if every check passed. Needs redis-cli.
set -uo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh
ensure_built
command -v redis-cli >/dev/null || {
  echo "redis-cli not found (brew install redis / apt install redis-tools)" >&2
  exit 1
}

PASS=0
FAIL=0
R="redis-cli -p 6379"
R2="redis-cli -p 6380"

# ok <group> <what> <expected> <actual>
ok() {
  if [ "$3" = "$4" ]; then
    printf '  \033[32mPASS\033[0m  %-14s %s\n' "$1" "$2"
    PASS=$((PASS + 1))
  else
    printf '  \033[31mFAIL\033[0m  %-14s %s\n     expected: %s\n     actual:   %s\n' \
      "$1" "$2" "$3" "$4"
    FAIL=$((FAIL + 1))
  fi
}
# okmatch <group> <what> <pattern> <actual>
okmatch() {
  case "$4" in
    *$3*)
      printf '  \033[32mPASS\033[0m  %-14s %s\n' "$1" "$2"
      PASS=$((PASS + 1))
      ;;
    *)
      printf '  \033[31mFAIL\033[0m  %-14s %s\n     wanted to contain: %s\n     actual:   %s\n' \
        "$1" "$2" "$3" "$4"
      FAIL=$((FAIL + 1))
      ;;
  esac
}

trap 'scripts/stop-cluster.sh >/dev/null 2>&1' EXIT
scripts/stop-cluster.sh >/dev/null 2>&1
rm -rf run

echo
echo "=============================================================="
echo " Micro-Redis Cluster: requirement checks"
echo "=============================================================="

# --------------------------------------------------------------- startup
echo
echo "Starting a cluster (3 nodes, 2 routers, 7 vnodes to prove --vnodes)"
VNODES=7 scripts/start-cluster.sh >/dev/null || {
  echo "the cluster would not start" >&2
  exit 1
}
ring=$(redis-cli -p 7000 MRC.RING | tr '\n' ' ')
ok "cluster" "--vnodes is honoured (ring reports 7)" "7" "$(echo "$ring" | awk '{print $2}')"
ok "cluster" "the first ring has all 3 nodes at epoch 1" "1 3" \
  "$(echo "$ring" | awk '{print $1, NF-2}')"

# --------------------------------------------------------------- protocol
echo
echo "RESP2 and the commands a client may send"
ok "resp2" "raw PING on a socket returns +PONG" "+PONG" \
  "$(printf '*1\r\n$4\r\nPING\r\n' | timeout 3 nc -q1 127.0.0.1 6379 | tr -d '\r\n')"
ok "commands" "PING" "PONG" "$($R PING)"
ok "commands" "PING with a message" "hi there" "$($R PING 'hi there')"
ok "commands" "SET" "OK" "$($R SET greeting hello)"
ok "commands" "GET" "hello" "$($R GET greeting)"
ok "commands" "GET of a missing key is nil" "" "$($R GET nothing-here)"
ok "commands" "SET overwrites" "second" "$($R SET g2 first >/dev/null; $R SET g2 second >/dev/null; $R GET g2)"
ok "commands" "the other router sees it" "hello" "$($R2 GET greeting)"
ok "commands" "RPUSH returns the new length" "2" "$($R RPUSH l a b)"
ok "commands" "LPUSH prepends" "4" "$($R LPUSH l y z)"
ok "commands" "LRANGE is in order" "z y a b" "$($R LRANGE l 0 -1 | tr '\n' ' ' | sed 's/ $//')"
ok "commands" "LRANGE with negative indexes" "b" "$($R LRANGE l -1 -1)"
ok "commands" "LLEN" "4" "$($R LLEN l)"
ok "commands" "LLEN of a missing key" "0" "$($R LLEN no-list)"
ok "commands" "EXISTS counts a repeat twice" "2" "$($R EXISTS greeting greeting)"
ok "commands" "EXISTS of a missing key" "0" "$($R EXISTS nothing-here)"
ok "commands" "binary-safe values" "$(printf 'a\tb')" "$($R SET bin "$(printf 'a\tb')" >/dev/null; $R GET bin)"
okmatch "errors" "WRONGTYPE on a type mismatch" "WRONGTYPE" "$($R GET l 2>&1)"
okmatch "errors" "WRONGTYPE pushing to a string" "WRONGTYPE" "$($R RPUSH greeting x 2>&1)"
okmatch "errors" "wrong number of arguments" "wrong number of arguments" "$($R GET 2>&1)"
okmatch "errors" "unknown command" "unknown command" "$($R FLUSHALL 2>&1)"
okmatch "errors" "a blocking pop is not supported" "unknown command" "$($R BLPOP q 0 2>&1)"
ok "databases" "SELECT 0 is accepted" "OK" "$($R SELECT 0)"
okmatch "databases" "any other database is an error" "out of range" "$(redis-cli -p 6379 -n 3 PING 2>&1)"

# --------------------------------------------------------------- sharding
echo
echo "Sharding: every key on exactly one node, spread over all of them"
for i in $(seq 1 600); do $R SET key$i v$i; done >/dev/null
# 600 of key<i>, plus the four keys the command checks above created:
# greeting, g2, l and bin.
want_keys=$((600 + 4))
counts=$(for p in 7001 7002 7003; do redis-cli -p $p MRC.INFO | sed -n 4p; done | tr '\n' ' ')
total=$(echo "$counts" | awk '{s=0; for(i=1;i<=NF;i++) s+=$i; print s}')
empty=$(echo "$counts" | awk '{n=0; for(i=1;i<=NF;i++) if($i+0==0) n++; print n}')
ok "sharding" "all $want_keys keys are stored exactly once (no duplicates)" "$want_keys" "$total"
ok "sharding" "every node holds some keys ($counts)" "0" "$empty"
miss=0
for i in $(seq 1 600); do [ "$($R2 GET key$i)" = "v$i" ] || miss=$((miss + 1)); done
ok "sharding" "all 600 readable through the other router" "0" "$miss"
# A key owned by node B, asked of node A, must be redirected not served.
victim=""
for i in $(seq 1 50); do
  d=$(redis-cli -p 7001 GET key$i 2>&1)
  case "$d" in MOVED*) victim="key$i"; moved="$d"; break ;; esac
done
okmatch "ownership" "a node redirects a key it does not own" "MOVED 1 127.0.0.1:70" "$moved"
ok "ownership" "and it stores nothing for it" "" "$(redis-cli -p 7001 SET "$victim" hijack 2>&1 | grep -o OK)"

# --------------------------------------------------------------- piggyback
echo
echo "Epoch piggyback (MRC.HELLO) and plain replies without it"
plain=$(printf '*1\r\n$4\r\nPING\r\n' | timeout 3 nc -q1 127.0.0.1 7001 | tr -d '\r\n')
ok "piggyback" "a connection that never says MRC.HELLO gets plain replies" "+PONG" "$plain"
wrapped=$(printf '*1\r\n$9\r\nMRC.HELLO\r\n*1\r\n$4\r\nPING\r\n' | timeout 3 nc -q1 127.0.0.1 7001 | tr -d '\r' | tr '\n' ' ')
okmatch "piggyback" "after MRC.HELLO every reply carries the epoch" ":1 *2 :1 +PONG" "$wrapped"

# --------------------------------------------------------------- cluster-ctl
echo
echo "cluster-ctl: status, add-node, remove-node"
st=$(target/release/cluster-ctl status)
okmatch "status" "reports the epoch" "epoch: 1" "$st"
okmatch "status" "reports the vnode count" "vnodes per node: 7" "$st"
okmatch "status" "reports whether a change is running" "change in progress: none" "$st"
okmatch "status" "reports per-node key counts" "keys" "$st"
okmatch "status" "reports the total" "total keys: $want_keys" "$st"

newnode=$(scripts/start-node.sh | tail -1)
ok "start-node" "prints HOST:PORT as its last line" "yes" \
  "$(echo "$newnode" | grep -qE '^127\.0\.0\.1:[0-9]+$' && echo yes || echo no)"
ok "start-node" "the new node starts empty with no ring" "0 0 0" \
  "$(redis-cli -p "${newnode##*:}" MRC.INFO | tail -3 | tr '\n' ' ' | sed 's/ $//')"

add=$(target/release/cluster-ctl add-node "$newnode")
okmatch "add-node" "succeeds and reports the new epoch" "OK epoch 2, 4 nodes" "$add"
miss=0
for i in $(seq 1 600); do [ "$($R GET key$i)" = "v$i" ] || miss=$((miss + 1)); done
ok "add-node" "no key was lost" "0" "$miss"
got=$(redis-cli -p "${newnode##*:}" MRC.INFO | sed -n 4p)
ok "add-node" "the new node received keys ($got)" "yes" "$([ "$got" -gt 0 ] && echo yes || echo no)"
ok "add-node" "total is still $want_keys across 4 nodes" "$want_keys" \
  "$(target/release/cluster-ctl status | sed -n 's/^total keys: //p')"
okmatch "add-node" "adding a member again is refused" "already a member" \
  "$(target/release/cluster-ctl add-node "$newnode" 2>&1)"

rm1=$(target/release/cluster-ctl remove-node 127.0.0.1:7001)
okmatch "remove-node" "succeeds and reports the new epoch" "OK epoch 3, 3 nodes" "$rm1"
ok "remove-node" "the removed node is drained to zero keys" "0" \
  "$(redis-cli -p 7001 MRC.INFO | sed -n 4p)"
miss=0
for i in $(seq 1 600); do [ "$($R2 GET key$i)" = "v$i" ] || miss=$((miss + 1)); done
ok "remove-node" "no key was lost" "0" "$miss"
okmatch "remove-node" "removing a stranger is refused" "not a member" \
  "$(target/release/cluster-ctl remove-node 10.9.9.9:1 2>&1)"

# A drained node can be added back (it holds no keys).
readd=$(target/release/cluster-ctl add-node 127.0.0.1:7001)
okmatch "re-add" "a drained node can be added back" "OK epoch 4, 4 nodes" "$readd"
miss=0
for i in $(seq 1 600); do [ "$($R GET key$i)" = "v$i" ] || miss=$((miss + 1)); done
ok "re-add" "no key was lost" "0" "$miss"

# --------------------------------------------------------------- stale router
echo
echo "A router that cannot poll still serves a change (MOVED + piggyback)"
target/release/mrc-router --port 6381 --coordinator 127.0.0.1:7000 --poll-ms 3600000 \
  >run/router-6381.log 2>&1 &
echo $! >run/router-6381.pid
wait_port 127.0.0.1 6381 "$(cat run/router-6381.pid)" || true
redis-cli -p 6381 GET key1 >/dev/null
before=$(redis-cli -p 6381 MRC.STATS | tr '\n' ' ')
n2=$(scripts/start-node.sh | tail -1)
target/release/cluster-ctl add-node "$n2" >/dev/null
miss=0
for i in $(seq 1 600); do [ "$(redis-cli -p 6381 GET key$i)" = "v$i" ] || miss=$((miss + 1)); done
after=$(redis-cli -p 6381 MRC.STATS | tr '\n' ' ')
ok "stale router" "serves every key correctly after a change it never polled" "0" "$miss"
ok "stale router" "and caught up ($before -> $after)" "yes" \
  "$([ "$(echo "$after" | awk '{print $1}')" -gt "$(echo "$before" | awk '{print $1}')" ] && echo yes || echo no)"

# --------------------------------------------------------------- paused router
echo
echo "A paused router (SIGSTOP), as the checker does it"
kill -STOP "$(cat run/router-6380.pid)"
n3=$(scripts/start-node.sh | tail -1)
target/release/cluster-ctl add-node "$n3" >/dev/null
target/release/cluster-ctl remove-node 127.0.0.1:7002 >/dev/null
kill -CONT "$(cat run/router-6380.pid)"
miss=0
err=0
for i in $(seq 1 600); do
  v=$($R2 GET key$i 2>&1)
  [ "$v" = "v$i" ] || miss=$((miss + 1))
  case "$v" in *MOVED* | *REFUSED* | *ERR*) err=$((err + 1)) ;; esac
done
ok "paused router" "every key correct after waking with a stale ring" "0" "$miss"
ok "paused router" "the client never saw a cluster error" "0" "$err"

# --------------------------------------------------------------- remote
echo
echo "Reachable from another machine"
ip=$(hostname -I 2>/dev/null | awk '{print $1}')
[ -n "${ip:-}" ] || ip=$(ipconfig getifaddr en0 2>/dev/null)
if [ -n "${ip:-}" ]; then
  scripts/stop-cluster.sh >/dev/null
  BIND=0.0.0.0 HOST=$ip scripts/start-cluster.sh >/dev/null
  ok "remote" "answers on the network address $ip" "PONG" "$(redis-cli -h "$ip" -p 6379 PING)"
  ok "remote" "the ring names nodes by that address" "yes" \
    "$(redis-cli -h "$ip" -p 7000 MRC.RING | grep -q "$ip:7001" && echo yes || echo no)"
  ok "remote" "a round trip over it" "works" \
    "$(redis-cli -h "$ip" -p 6379 SET remote works >/dev/null; redis-cli -h "$ip" -p 6380 GET remote)"
else
  echo "  SKIP  remote         this machine has no network address"
fi

echo
echo "=============================================================="
printf " %d passed, %d failed\n" "$PASS" "$FAIL"
echo "=============================================================="
[ "$FAIL" -eq 0 ]
