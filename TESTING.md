# How to test this, and what each test proves

Everything runs on one machine. Separate machines are optional (§6) and prove
nothing extra: the processes already talk TCP, so loopback and a real network
are the same code path.

```bash
cargo build --release
scripts/verify.sh            # every check below, about 6 minutes
scripts/verify.sh --quick    # skips the long checker runs, about 2 minutes
```

`verify.sh` ends with a PASS/FAIL line per stage and exits non-zero if any
stage failed. The stages, and what each one is for:

| Stage | What it runs | What it proves |
| --- | --- | --- |
| format, lint | `cargo fmt --check`, `clippy -D warnings` | nothing is left untidy or lint-dirty |
| tests | `cargo test --release` (59) | the ring, the store, the protocol, and the correctness claims under load |
| planted bugs | `scripts/test-planted-bugs.sh` | the tests can actually fail: two deliberate bugs are each caught |
| requirements | `scripts/requirements.sh` (58 checks) | every requirement, checked against a live cluster |
| checker ×4 | `scripts/check.sh` in four configurations | the course's black-box checker finds no lost write and no stale read: default, `--strict`, repeated changes at full speed, and **with migrations slowed** |

The last of those four matters most. At full speed a migration finishes in
about a millisecond, so almost no write lands in the window and a broken
protocol can still pass; `bug-no-freeze` does exactly that. With
`NODE_ARGS="--chunk-keys 2 --chunk-pause-ms 30"` the same build fails with
over a thousand lost writes. A checker run that passes quickly proves less
than it looks like it does.

Run them individually if a stage fails; each is a script of its own.

---

## 1. Requirement by requirement

`scripts/requirements.sh` starts a cluster and checks each of these, printing
PASS or FAIL. The last column is how to see it yourself, with the cluster
from `scripts/start-cluster.sh` running.

| Requirement | Automated test | By hand |
| --- | --- | --- |
| Storage nodes, routers and one coordinator as separate processes over TCP | the whole suite (every integration test uses real sockets) | `scripts/start-cluster.sh` prints the six processes |
| Consistent hashing with virtual nodes, count configurable, no fixed slot table | `same_members_same_ring_whatever_the_order`, `every_key_has_exactly_one_owner_in_the_ring` | `VNODES=7 scripts/start-cluster.sh`, then `redis-cli -p 7000 MRC.RING` |
| Keys placed by 64-bit xxh3, seed 0 | `key_position_is_xxh3_seed_0` (pinned to the reference value) | — |
| A versioned ring: every change bumps the epoch | `wire_form_round_trips`, `adding_a_node_only_moves_keys_to_it` | `cluster-ctl status` before and after a change |
| Nodes check ownership themselves and refuse the rest | `nodes_refuse_keys_they_do_not_own`, `serves_only_keys_it_owns` | `redis-cli -p 7001 GET <key owned elsewhere>` → `MOVED` |
| Routers catch up and retry rather than failing | `stale_router_follows_redirects_without_the_coordinator`, `piggyback_tells_a_router_about_a_change_without_a_refusal` | §4 below (pause a router) |
| One membership change at a time | `changes_run_one_at_a_time` | two `add-node` commands at once: epochs 2 and 3 |
| No acknowledged write lost, no key served by two nodes | `add_node_under_load_loses_no_acknowledged_write`, `remove_node_under_load_drains_it`, `repeated_changes_lose_nothing`, `no_key_is_ever_served_by_two_nodes_during_a_change` | the checker, §3 |
| Clients never see an error on a correct cluster | the checker counts them: `0 error replies` | §3 |
| Plain RESP2 on the wire, so any Redis client works | `commands_behave_like_redis`, `piggyback_wraps_every_reply_shape_and_only_for_askers` | §2, raw bytes |
| `GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH`, `LRANGE`, `LLEN` | `commands_behave_like_redis` | §2 |
| Multi-key `EXISTS` across nodes | `exists_spans_nodes` | `redis-cli -p 6379 EXISTS a b c` |
| `SELECT 0` only; `PING` answered by the router | `commands_behave_like_redis` | `redis-cli -p 6379 -n 3 PING` → out of range |
| `cluster-ctl add-node`, `remove-node`, `status` | `bad_changes_are_rejected` and the migration tests | §4 |
| `status` shows epoch, nodes, per-node keys, change in progress | checked by `requirements.sh` | `target/release/cluster-ctl status` |
| `--start-node` prints `HOST:PORT` as its last line | checked by `requirements.sh` | `scripts/start-node.sh` |
| A script that starts a coordinator, 3 nodes and 2 routers | — | `scripts/start-cluster.sh` |
| Reachable from other machines | checked by `requirements.sh` | §6 |

---

## 2. The commands, by hand

```bash
scripts/start-cluster.sh

redis-cli -p 6379 PING                      # PONG
redis-cli -p 6379 SET greeting hello        # OK
redis-cli -p 6380 GET greeting              # "hello"  (the other router)
redis-cli -p 6379 GET nothing-here          # (nil)
redis-cli -p 6379 RPUSH jobs a b            # (integer) 2
redis-cli -p 6379 LPUSH jobs z              # (integer) 3
redis-cli -p 6380 LRANGE jobs 0 -1          # z a b
redis-cli -p 6379 LRANGE jobs -1 -1         # b
redis-cli -p 6379 LLEN jobs                 # (integer) 3
redis-cli -p 6379 EXISTS greeting greeting  # (integer) 2  (a repeat counts twice)

# errors come back worded as Redis words them
redis-cli -p 6379 GET jobs                  # WRONGTYPE ...
redis-cli -p 6379 GET                       # ERR wrong number of arguments ...
redis-cli -p 6379 FLUSHALL                  # ERR unknown command ...
redis-cli -p 6379 -n 3 PING                 # ERR DB index is out of range
```

Keys land on different nodes, and a node refuses one it does not own:

```bash
for i in $(seq 1 300); do redis-cli -p 6379 SET key$i v$i; done
target/release/cluster-ctl status           # each node holds roughly a third
redis-cli -p 7001 GET key1                  # MOVED 1 127.0.0.1:700x  (if 7001 isn't the owner)
```

---

### Raw RESP2, and the epoch piggyback

To look at the bytes rather than at `redis-cli`'s rendering, use the helper in
`scripts/lib.sh`. It speaks TCP through bash itself, so it needs neither `nc`
nor `timeout`; **macOS ships no `timeout` at all and its `nc` has no `-q`**, so
the usual GNU one-liner for this returns nothing there.

```bash
. scripts/lib.sh

raw_talk 127.0.0.1 6379 '*1\r\n$4\r\nPING\r\n'
# +PONG                     plain RESP2 from a router

raw_talk 127.0.0.1 7001 '*1\r\n$4\r\nPING\r\n'
# +PONG                     a node, for a client that never said MRC.HELLO

raw_talk 127.0.0.1 7001 '*1\r\n$9\r\nMRC.HELLO\r\n*1\r\n$4\r\nPING\r\n'
# :1 *2 :1 +PONG            the epoch, then every reply wrapped [epoch, reply]
```

The third line is the whole piggyback mechanism: `:1` answers the handshake,
then `*2 :1 +PONG` is the ordinary `+PONG` with the node's epoch in front of
it. A router learns about a membership change from that number, without having
to be refused and without asking the coordinator.

---

## 3. The course checker

```bash
scripts/check.sh                 # pause a router, add a node, resume, remove one
scripts/check.sh --strict        # a stale read also fails the run
scripts/check.sh --strict --repeat --rate 0 \
  --schedule "sleep:2,stop,add,sleep:1,cont,sleep:1,stop,remove,sleep:1,cont,sleep:1" \
  --duration 40s                 # changes over and over, as fast as the machine goes
```

It clones and builds `mrc-check` into `tools/` the first time, or set
`MRC_CHECK=/path/to/mrc-check`. What to look for in the output:

```
outcomes: 567879 ok, 0 error replies, 0 no reply (timeout/connection), 0 malformed
safety checks: no violations found
PASS
```

`0 error replies` is the availability requirement and `no violations` is the
safety requirement. **A fast migration hides bugs**, because few writes land
in the window; to give races a chance, slow the copying down:

```bash
NODE_ARGS="--chunk-keys 2 --chunk-pause-ms 30" scripts/check.sh --strict
```

That setting is what makes the `bug-no-freeze` build fail — see §5.

---

## 4. Membership changes, by hand

```bash
target/release/cluster-ctl status
NEW=$(scripts/start-node.sh)                       # prints e.g. 127.0.0.1:7101
target/release/cluster-ctl add-node $NEW           # returns when every key has moved
target/release/cluster-ctl status                  # epoch 2, 4 nodes, same total
target/release/cluster-ctl remove-node 127.0.0.1:7001
redis-cli -p 7001 MRC.INFO                         # 0 keys: safe to shut down
target/release/cluster-ctl add-node 127.0.0.1:7001 # a drained node can come back
```

Changes that should be refused:

```bash
target/release/cluster-ctl add-node 127.0.0.1:7002     # already a member
target/release/cluster-ctl remove-node 10.9.9.9:1      # not a member
```

A paused router, which is what the checker does with `SIGSTOP`:

```bash
kill -STOP $(cat run/router-6380.pid)
NEW=$(scripts/start-node.sh); target/release/cluster-ctl add-node $NEW
kill -CONT $(cat run/router-6380.pid)
redis-cli -p 6380 GET key1        # correct value, no error: it follows MOVED
redis-cli -p 6380 MRC.STATS       # [epoch, rings fetched, members]
```

A router that can never poll still serves a change, which is what `MOVED` and
the piggybacked epoch are for:

```bash
target/release/mrc-router --port 6381 --coordinator 127.0.0.1:7000 --poll-ms 3600000 &
redis-cli -p 6381 MRC.STATS       # epoch 1, 1 fetch
NEW=$(scripts/start-node.sh); target/release/cluster-ctl add-node $NEW
redis-cli -p 6381 GET key1        # correct, while its own ring is still stale
redis-cli -p 6381 MRC.STATS       # epoch 2 now, from one background fetch
```

---

## 5. Proof the tests can fail

A suite that passes may simply be too weak. Two bugs are planted behind cargo
features, each breaking one step of the migration protocol:

```bash
scripts/test-planted-bugs.sh       # both must be caught; exits non-zero if not
```

| Feature | What it breaks | Caught by |
| --- | --- | --- |
| `bug-no-freeze` | old owners keep serving keys while copying them | `add_node_under_load_loses_no_acknowledged_write`, `remove_node_under_load_drains_it`, `only_moving_keys_wait_during_a_change`, `repeated_changes_lose_nothing` |
| `bug-trust-router` | nodes run whatever routers send, with no ownership check | the four above, plus `stale_router_follows_redirects_without_the_coordinator`, `nodes_refuse_keys_they_do_not_own`, `changes_run_one_at_a_time`, `bad_changes_are_rejected` |

Each build goes to its own `target/<feature>/`, so `target/release` keeps the
correct binaries. That matters: an earlier debugging session lost an hour to a
"protocol bug" that was really a planted-bug binary left in `target/release`.

To see a bug escape a weak test, run the checker against `bug-no-freeze` with
fast migrations (it passes, because almost no write lands in the window) and
then with `NODE_ARGS="--chunk-keys 2 --chunk-pause-ms 30"` (it fails with lost
writes).

---

## 6. Several machines (optional)

Two things change: processes must listen on every interface, and nodes must be
named by the address others use to reach them, never `127.0.0.1`.

```bash
# everything on one machine, but addressed over the network
BIND=0.0.0.0 HOST=192.168.1.20 scripts/start-cluster.sh
redis-cli -h 192.168.1.20 -p 6379 PING
```

One role per machine:

```bash
# machines A, B: storage
./mrc-node --bind 0.0.0.0 --port 7001

# machine C: coordinator, told the nodes by their network addresses
./mrc-coordinator --bind 0.0.0.0 --port 7000 --vnodes 100 \
                  --nodes 192.168.1.21:7001,192.168.1.22:7001

# machine D: router
./mrc-router --bind 0.0.0.0 --port 6379 --coordinator 192.168.1.23:7000

# machine E: a client
redis-cli -h 192.168.1.24 -p 6379 SET k v
target/release/cluster-ctl --coordinator 192.168.1.23:7000 status
```

Campus Wi-Fi usually blocks traffic between devices; a phone hotspot works.
macOS asks to allow incoming connections the first time. The one mistake that
breaks this is using `127.0.0.1` in `--nodes` or `--coordinator`: each
machine's `127.0.0.1` is itself.

---

## 7. For the demo

The instructors drive traffic; you change membership on cue.

```bash
# terminal 1: traffic only, no automatic changes
scripts/check.sh --schedule "" --duration 600s

# terminal 2, on cue
NEW=$(scripts/start-node.sh); target/release/cluster-ctl add-node $NEW
target/release/cluster-ctl remove-node 127.0.0.1:7002
target/release/cluster-ctl status
kill -STOP $(cat run/router-6380.pid); sleep 3; kill -CONT $(cat run/router-6380.pid)
```

Rehearse that. The checker reporting `0 error replies` while nodes come and go
is the whole demonstration.

---

## 8. What `verify.sh` does not cover

It runs every correctness check, but not these:

| Not covered | Why, and how to do it |
| --- | --- |
| The four experiments | They produce the README's numbers rather than checking correctness, and take several minutes: `target/release/mrc-bench balance`, `movement`, `migration`, and `scripts/bench-router.sh` |
| Several machines | Needs a second machine; §6 |
| macOS-specific paths | A Linux run cannot exercise them. One bug here (`ps -o comm=` printing a full path on macOS) was invisible on Linux, so **run `verify.sh` on the Mac you will demo from** |
| Long soak runs | The longest stage is about a minute |
| Node crashes | Out of the stated failure model; §9 |

The checker stages need `mrc-check`. The first run clones and builds it into
`tools/`, so that one needs a network; after that it is local. Set
`MRC_CHECK=/path/to/mrc-check` to use a copy you already have.

---

## 9. What is not tested

Said plainly, because a test suite that claims too much is worse than one that
admits its limits:

* **No node ever crashes.** The failure model excludes it, and nothing
  re-installs a ring on a node that restarts, so its keys stay unavailable
  until the router gives up after 60 s. Everything here assumes processes stop
  only when told to.
* **No long soak run.** The longest is a few minutes. Nothing watches for
  memory growth over hours.
* **The linearizability of a single key is not claimed**, and is not
  required: Mini 3 drops it. What is claimed and tested is that no
  acknowledged write is lost and no key is served by two nodes at once.
* **One machine.** Everything measured in the README ran on a 2-vCPU VM with
  the clients, the cluster and the benchmark tool all on it. Figures on real
  hardware across a real network will differ; the comparisons are the point,
  not the absolute numbers.
* **No timeout on an internal call**, so a node that accepts a connection and
  then never answers would stall a membership change. No such node exists in
  the failure model.
