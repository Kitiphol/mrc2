# Micro-Redis Cluster

Micro-Redis (Mini 2) sharded over a consistent-hash ring, in Rust on `tokio`.
Clients use plain `redis-cli`. Storage nodes can be added and removed while
traffic runs, with no acknowledged write lost and no key ever served by two
nodes at once.

**Flavor: consistent hashing the Dynamo way.** Each storage node owns many
positions ("tokens", Dynamo's name for virtual nodes) on a 64-bit ring.
When membership changes, the nodes that lose a range hand it straight to its
new owner, as in Dynamo's bootstrapping (§4.9 of the paper). Linearizability
and the Mini 2 extras (Lua, `MULTI`, expiry, blocking pops, 16 databases) are
dropped, as Mini 3 allows. Replication, quorums, hinted handoff and vector
clocks are the rest of Dynamo; they are out of scope here because the spec
excludes replication.

Contents:

1. [Quick start](#quick-start)
2. [Architecture](#architecture)
3. [The ring](#the-ring)
4. [Ownership: how nodes check it](#ownership-how-nodes-check-it)
5. [The migration protocol](#the-migration-protocol)
6. [Why no acknowledged write is lost](#why-no-acknowledged-write-is-lost)
7. [Stale routers: how they catch up](#stale-routers-how-they-catch-up)
8. [Experiments](#experiments)
9. [How it was tested](#how-it-was-tested)
10. [Where AI got it wrong](#where-ai-got-it-wrong)
11. [Reference: commands, flags, scripts](#reference-commands-flags-scripts)

---

## Quick start

Needs Rust 1.88+ and, for trying it by hand, `redis-cli` (`brew install redis`
or `sudo apt install redis-tools`).

```bash
cargo build --release
scripts/start-cluster.sh       # coordinator :7000, nodes :7001-7003, routers :6379 :6380
```

Talk to it through either router:

```bash
redis-cli -p 6379 SET greeting hello
redis-cli -p 6380 GET greeting            # "hello": the other router sees it
redis-cli -p 6379 RPUSH jobs a b c
redis-cli -p 6380 LRANGE jobs 0 -1
redis-cli -p 6379 EXISTS greeting jobs nope   # (integer) 2, keys on different nodes
```

Change membership while it runs:

```bash
target/release/cluster-ctl status
NEW=$(scripts/start-node.sh)              # a fresh, empty node; prints its address
target/release/cluster-ctl add-node $NEW  # returns once every key is where it belongs
target/release/cluster-ctl remove-node 127.0.0.1:7001   # drains it first
target/release/cluster-ctl status
```

Run the course checker (it clones and builds `mrc-check` into `tools/` the
first time, or set `MRC_CHECK=/path/to/mrc-check`):

```bash
scripts/check.sh                          # default schedule: pause a router, add, resume, remove
scripts/check.sh --strict                 # also fail on stale reads
scripts/check.sh --schedule "sleep:2,stop,add,sleep:1,cont,sleep:1,stop,remove,sleep:1,cont,sleep:1" \
                 --repeat --strict --duration 40s   # changes over and over
```

**Demo day** (the instructors run the checker; you change membership on cue):

```bash
scripts/check.sh --schedule "" --duration 600s     # terminal 1: traffic only
# terminal 2, on cue:
NEW=$(scripts/start-node.sh); target/release/cluster-ctl add-node $NEW
target/release/cluster-ctl remove-node 127.0.0.1:7002
kill -STOP $(cat run/router-6380.pid); sleep 3; kill -CONT $(cat run/router-6380.pid)
```

Stop everything with `scripts/stop-cluster.sh`. Logs are in `run/`.

**Across machines.** Every process takes `--bind` (default `127.0.0.1`), and
nodes are named by the address others use to reach them:

```bash
BIND=0.0.0.0 HOST=192.168.1.20 scripts/start-cluster.sh
redis-cli -h 192.168.1.20 -p 6379 PING     # from another machine
```

---

## Architecture

```
  redis-cli / mrc-check
        │  RESP2
        ▼
  ┌──────────┐  ┌──────────┐       MRC.RING          ┌──────────────┐
  │ router A │  │ router B │ ──────────────────────▶ │ coordinator  │◀── cluster-ctl
  └────┬─────┘  └────┬─────┘  (poll 500 ms, or when  │ ring epoch e │   add-node / remove-node / status
       │ forward     │         a node refuses)        └──────┬───────┘
       ▼ by key      ▼                                       │ MRC.FREEZE / MRC.INSTALL
  ┌─────────┐  ┌─────────┐  ┌─────────┐                      │
  │ node 1  │  │ node 2  │  │ node 3  │◀─────────────────────┘
  └─────────┘  └─────────┘  └─────────┘
        └──── MRC.IMPORT (keys move node to node) ────┘
```

| Process | Binary | Holds | Job |
| --- | --- | --- | --- |
| Storage node | `mrc-node` | its keys; its current ring; during a change, the next ring | Runs commands for keys it owns; refuses the rest; copies leaving keys to their new owners |
| Router | `mrc-router` | a possibly stale copy of the ring | Answers `PING`/`SELECT 0` itself; forwards everything else to the owner; on a refusal, catches up and retries |
| Coordinator | `mrc-coordinator` | the authoritative ring | Runs membership changes, one at a time |
| | `cluster-ctl` | nothing | Sends `add-node` / `remove-node` / `status` to the coordinator |

All of them are separate processes that talk RESP2 over TCP, so it doesn't
matter whether they share a machine.

Code map:

| File | What it is |
| --- | --- |
| `src/ring.rs` | The ring: positions, owners, and `ranges_leaving` (which ranges a node loses in a change) |
| `src/store.rs` | One node's keys, ordered by ring position; the data commands |
| `src/node.rs` | **The ownership rule and the migration commands** |
| `src/coordinator.rs` | **The change procedure** |
| `src/router.rs` | **Forwarding, catch-up and retry** |
| `src/command.rs` | Sorting requests (local / one key / several keys / internal), arity errors |
| `src/server.rs`, `src/client.rs`, `src/resp/` | TCP plumbing; `resp/` is the RESP2 parser from my Mini 2 |
| `src/bin/` | The binaries, plus `mrc-bench` for the experiments |
| `tests/` | Integration tests on an in-process cluster |
| `scripts/` | Start/stop, the checker wrapper, planted bugs, benchmarks, plots |

---

## The ring

* A key's position is the 64-bit **xxh3** of its raw bytes, **seed 0**
  (`ring::key_hash`; a unit test pins it to the xxh3 reference value).
* Each node gets `--vnodes` tokens (default 100). Token *i* of node `addr` sits
  at `xxh3("<addr>#<i>")`.
* A key belongs to the node with the first token at or after the key's
  position, wrapping past the top of the ring.
* A ring is a pure function of `(vnodes, sorted member list)`, plus an
  **epoch** number that every change increases by one. Only that short list
  travels over the network; every process computes the same owners from it.
  Ties between tokens at the same position are broken by member index, the
  same way everywhere.

`Ring::ranges_leaving(next, me)` returns the ring ranges that `me` owns now
but not in `next`. Between two consecutive token positions (from both rings),
the owner in each ring is constant, so it checks one point per interval. A unit
test compares it with brute force at thousands of positions and at every token
boundary ±1.

---

## Ownership: how nodes check it

Each node keeps `current` (the ring it serves under; empty until the
coordinator installs one) and, while a change is in progress, `pending` (the
ring the cluster is moving to). The ownership rule:

> A node runs a command on key `k` only if
> `owner(current, k) == me` **and** (no `pending`, or `owner(pending, k) == me`).

The check and the command run in **the same critical section** (one mutex per
node, never held across an `.await`). So no change can slip in between "I own
it" and "I wrote it".

Otherwise the node changes nothing and says so. **Nodes never trust a
router's idea of the ring**, which is what makes a stale router harmless.
There are two ways to decline, and the difference matters:

| Reply | Meaning | What the sender should do |
| --- | --- | --- |
| `-MOVED <epoch> <addr>` | I don't own `k`; `<addr>` does | Ask `<addr>`, now |
| `-MRC-REFUSED <epoch> migrating` | `k` is in flight: its old owner has it frozen and its new owner won't serve it until the change is installed | Wait and ask again |
| `-MRC-REFUSED <epoch> no-ring` | I have no ring, so I can't name anyone | Fetch a ring, or wait |

`MOVED` means the same as in Redis Cluster, with an epoch where Redis has a
slot number. A node only sends it when **both** rings it knows agree on an
owner that isn't itself. If they disagree the key is moving, so no address is
worth sending anyone to, and the node says `migrating` instead. That keeps
the epoch and the address in a `MOVED` always consistent: the named node
really is the owner under the ring whose epoch is quoted.

Multi-key `EXISTS` sent straight to a node is declined unless the node owns
every key; routers split it by key and add up the answers.

Multi-key `EXISTS` sent straight to a node is refused unless the node owns every
key; routers split it by key and add up the answers.

---

## The migration protocol

I chose **"freeze the moving ranges, copy them, flip ownership"**, the first of
the spec's three options. A change from ring `R` (epoch `e`) to `R'`
(epoch `e+1`) runs in three steps, driven by the coordinator
(`coordinator.rs`, `run_change`):

| Step | Coordinator sends | Each node does |
| --- | --- | --- |
| **1. Freeze and copy** | `MRC.FREEZE R'` to every member of `R`, in parallel, and waits for all | Sets `pending = R'`. From that instant, keys it is losing fail the ownership rule (they are "frozen"); everything else is served as before. Then it scans the leaving ranges a chunk at a time (512 keys) and sends each chunk to its new owner with `MRC.IMPORT`. It replies once every chunk is acknowledged. The new owner stores the copies but doesn't serve them yet: under its `current` ring it doesn't own them. |
| **2. Install** | `MRC.INSTALL R'` to every node of `R` and `R'` (a removed node too), only after **every** step-1 reply | Sets `current = R'`, clears `pending`, then deletes the keys it handed over. |
| **3. Publish** | (nothing) | The coordinator now hands `R'` to routers that ask. `cluster-ctl` returns. |

Changes run **one at a time**: a second `add-node` waits for the first.

`add-node` only accepts a node that answers `MRC.INFO` with epoch 0 and no
keys. `remove-node` refuses to remove the last node. Node-side guards catch
protocol bugs instead of hiding them:

* `INSTALL` of a ring that would take keys from a node that was never frozen
  for it is refused ("install before freeze").
* `IMPORT` of a key the node is currently serving is refused.
* `FREEZE` must be for exactly `current.epoch + 1`, with no other change pending.

**Why freezing in chunks is still one consistent copy.** Nothing can write a
frozen key, and no new key can appear in a frozen range: a write to a new key
in that range is a write to a frozen key, so it's refused. So the old owner
can copy a few hundred keys at a time and let other commands run in between,
and the copy is still exactly the state at the freeze. Keys are stored ordered
by ring position (`store.rs`), so each chunk is a range scan, not a scan of the
whole store.

**Why this method.** It has the fewest states to reason about. A key is in
exactly one of three situations: served by its old owner, frozen (served by
no one), or served by its new owner. The price is that a moving key is
unavailable for the whole copy, which the latency experiment measures. Copying
live and catching up afterwards, or moving one key at a time with ASK-style
redirects, would shorten that stall, but each adds states where two nodes hold
live data for the same key. That is exactly where these protocols go wrong.

---

## Why no acknowledged write is lost

**Claim 1: at every instant, at most one node serves any key.** Take a change
from `R` to `R'`.

* *Before any freeze*, every node is at `R` with no pending ring, so only
  `owner(R, k)` passes the rule.
* *During step 1*, a node that has frozen passes the rule for `k` only if
  `owner(R, k) == me == owner(R', k)`; one that hasn't, only if
  `owner(R, k) == me`. Both conditions name `owner(R, k)`, so it's still at most
  one node. A fresh node has no ring and serves nothing.
* *During step 2*, which starts only after every node has frozen, a node is
  either frozen at `R` (serves `k` only if `owner(R,k) = me = owner(R',k)`) or
  installed at `R'` (serves `k` only if `owner(R',k) = me`). If the two owners
  are the same node, only that node passes. If they differ, the old owner is
  frozen and refuses, and only the new owner, once installed, serves.
* *After step 2* everyone is at `R'`.

A command runs only if it passes the rule inside the critical section that
runs it, so no command ever runs on two nodes for the same key.

**Claim 2: a write acknowledged before a change is on the new owner when it
starts serving.** Say a write to `k` was acknowledged by node `S`, and `k`
moves from `S` to `T`. `S` ran the write while serving `k`, so before it froze
`k`. Nothing changes `k` on `S` after the freeze. `S` copies `k` after the
freeze, so the copy includes the write. `T` stores the copy during step 1 and
starts serving `k` only after installing `R'` in step 2. Step 2 starts only
after `S` has said every copy was acknowledged. So the first state of `k` that
`T` ever serves includes the write. Lists keep their order, because a list
travels as one value.

**Claim 3: once quiet, every read sees the write or a later one.** Writes
after the change run on the key's single current owner (Claim 1), on top of
the copied state (Claim 2). Deleting `k` from `S` in step 2 loses nothing:
`S` no longer serves `k`, and no later change can start before step 2
finishes. When the cluster is quiet, every router eventually has the newest
ring (it polls, and a refusal makes it fetch). Its reads go to the current
owner, which holds the write or a later one.

**Refusals never hide a write.** A refused command changed nothing, so the
router may retry it anywhere, any number of times.

**What the failure model buys us.** Nodes, routers and the coordinator don't
crash, and messages arrive eventually. So the coordinator always gets its
replies, and no node is ever stuck frozen. If a change did fail (it would be
our own bug), the coordinator logs it, doesn't publish the new ring, and
`cluster-ctl` exits with status 1. There is no crash recovery: that is out of
scope.

---

## Stale routers: how they catch up

A router's ring is only a hint, and it learns a new one three ways, cheapest
first:

1. **Epoch piggyback.** Each node connection opens with `MRC.HELLO`, after
   which every reply on it is `[<epoch>, <reply>]`. So ordinary traffic on
   keys that did *not* move still tells the router that a change happened,
   for about ten extra bytes per reply and no extra round trip. The router
   notes the epoch and refetches in the background while the client's request
   carries on. Connections that never send `MRC.HELLO` get plain replies, so
   `redis-cli` can still be pointed straight at a node to inspect it.
2. **A `MOVED` redirect**, which names the right node *and* carries the
   epoch, so the request succeeds immediately without waiting for that
   refetch. Redirects are followed up to 8 times per request, in case the
   node that named one is itself behind; after that the router falls back to
   fetching the ring. A node that redirects to itself is treated the same way.
3. **Polling** the coordinator every 500 ms, a backstop for a router with no
   traffic at all.

Only the third needs the coordinator, so a busy router keeps serving right
through a membership change even if the coordinator is unreachable. A
`migrating` reply is the one case with nothing to redirect to: the router
waits and retries, backing off from 1 ms to 50 ms.

Clients never see any of these replies. A declined command didn't run, so
retrying it is always safe. Fetches are serialized and rate-limited to one
every 2 ms.

`MRC.STATS` on a router reports `[epoch, rings fetched from the coordinator,
member count]`, which is how the claim above was checked: see
[How it was tested](#how-it-was-tested).

**A paused router** (`SIGSTOP` in the checker) wakes with an old ring and maybe
requests already in its socket buffers. Those requests go to the old owners.
If a key moved, its old owner answers `MOVED`, and the router follows that
straight to the new owner; the epoch it carries also starts a background
refetch, so the router's own ring catches up shortly after. If a request
reached a node before it froze, it ran there, and the copy carries it over
(Claim 2).

**A removed node that has been shut down.** A router that slept through the
removal may still hold a connection to it, so its next request gets no reply.
Retrying after a broken connection is unsafe in general, because the command
might have run. Here it is safe:

* A node is shut down only after `remove-node` finished.
* From its freeze onwards, a node being removed refuses every key.
* Before its freeze, it answered each request as soon as it ran it, and the
  router sends one request at a time per connection.

So if the node is no longer in the newest ring, a request that got no reply
never ran, and the router retries it elsewhere. If the node *is* still a
member, the router can't tell, and returns an error instead of guessing. That
never happened in our runs: in the failure model, members' connections don't
break.

---

## Experiments

One 2-vCPU Linux VM runs everything, so compare the numbers, not their size.
Full tables, methods and the commands to rerun them are in
[docs/experiments.md](docs/experiments.md).

**Balance.** `mrc-bench balance`: 1M keys, 10 nodes, mean of 5 rings. The
fullest node holds this many times the average: **2.30** with 1 vnode,
**1.63** with 10, **1.15** with 100 (our default) and **1.05** with 1,000.
The spread shrinks roughly as 1/√vnodes.

**Movement.** `mrc-bench movement`: adding or removing one node moves about
1/N of the keys, all to or from that node. `hash mod N` moves (N−1)/N:

| Change | Our ring | 1/N | `hash mod N` |
| --- | ---: | ---: | ---: |
| add 3 → 4 | 0.252 | 0.250 | 0.750 |
| add 9 → 10 | 0.106 | 0.100 | 0.900 |
| remove 4 → 3 | 0.253 | 0.250 | 0.750 |

![Movement](docs/movement.png)

**Latency during an add.** `mrc-bench migration`: 200k keys, 16 clients,
half on keys that will move and half on keys that won't, then a 4th node
joins (about 60k keys copied, 98–145 ms). Over three runs, non-moving keys
kept their median (p50 0.32–0.40 ms, against 0.25–0.29 ms before), and their
p99 rose to 5–7.5 ms while the copy competed for CPU. Moving keys stall for up
to the whole change (p99 100–176 ms): that is the cost of freezing a range
until its copy is done. Copying one range at a time would shorten it.

![Latency around an add](docs/migration-latency.png)

**Router overhead.** `scripts/bench-router.sh` (`redis-benchmark`, 50 clients,
random keys, median of 5): a single Micro-Redis does **106k** SET/s and
**111k** GET/s. Through a router to 1 node: **56k** and **61k**; to 3 nodes:
**54k** and **50k**. The extra network hop roughly halves throughput on this
machine.

---

## How it was tested

```bash
scripts/verify.sh                    # everything below, with a summary, ~6 min
```

Or one stage at a time:

```bash
cargo test --release                 # 59 tests, about 10 s
scripts/test-planted-bugs.sh         # each planted bug must make tests fail
scripts/requirements.sh              # 58 live checks, one per requirement
scripts/check.sh --strict            # the course checker
```

[TESTING.md](TESTING.md) maps every requirement to the test that covers it and
the `redis-cli` command that shows it by hand, and says what is *not* tested.

**Unit tests** (in `src/`): the ring (xxh3 seed 0, owners, adds move keys only
to the new node, `ranges_leaving` against brute force, wire format); the store
(Redis replies and errors, range scans in chunks); the node (refusals,
freeze → copy → install on two real nodes, the protocol guards); command
parsing; flags.

**Integration tests** (`tests/`, an in-process cluster on real sockets). Each
checks one claim from the argument above:

| Test | Claim it checks |
| --- | --- |
| `add_node_under_load_loses_no_acknowledged_write` | Claims 1–3 during an add, with 8 clients writing through 2 routers and a deliberately slow copy |
| `remove_node_under_load_drains_it` | Same for a remove; the removed node ends empty |
| `stale_router_follows_redirects_without_the_coordinator` | The old owner answers `MOVED` instead of serving; a router frozen so it cannot fetch any ring still reads and writes every moved key correctly, its fetch count never moves, and the writes land on the new owner |
| `piggyback_tells_a_router_about_a_change_without_a_refusal` | A router that never polls learns the new epoch from an ordinary reply on a key that did *not* move, and refetches exactly once |
| `only_moving_keys_wait_during_a_change` | Non-moving keys answer in under 50 ms during a ~1 s change; moving keys wait, then succeed |
| `changes_run_one_at_a_time` | Two simultaneous adds give epochs 2 and 3 |
| `repeated_changes_lose_nothing` | 8 changes in a row under load |
| `bad_changes_are_rejected` | Adding a member or a non-empty node, removing a stranger or the last node |
| `every_key_lands_on_its_owner`, `nodes_refuse_keys_they_do_not_own`, `commands_behave_like_redis`, `exists_spans_nodes`, `redis_cli_works_through_a_router`, `routers_poll_for_changes` | The static cluster |

**Planted bugs** (cargo features) prove the tests can fail. Each breaks one
step of the protocol:

| Feature | What it breaks | Caught by (every run) |
| --- | --- | --- |
| `bug-no-freeze` | Old owners keep serving keys while copying them | `add_node_under_load…`, `remove_node_under_load…`, `only_moving_keys…`, `repeated_changes…` |
| `bug-trust-router` | Nodes run whatever routers send | the above plus `stale_router_is_refused…`, `nodes_refuse_keys…`, `changes_run_one_at_a_time` |

**An independent review.** A separate agent, given the design and told to
break it rather than confirm it, attacked redirect loops, the frozen
boundary, the wrapper, the handshake and epoch ordering. It added five tests
(`tests/adversarial.rs`), which are kept: whole-cluster snapshots through an
add and a remove (over 1,000 snapshots × 120 keys, never two servers for one
key), redirect chains followed from every node at every instant during a
change and in a hand-built mid-install window (no cycles, longest chain 1),
the wrapper over 18 reply shapes, and epochs never going backwards. It found
no safety defect, and three other things: the needless error on a read whose
connection broke, and the two script and documentation bugs listed under
[Where AI got it wrong](#where-ai-got-it-wrong). All three are fixed.

**Redirects and piggyback, on a live cluster.** A router started with
`--poll-ms 3600000` never polls, so after its first fetch the only way it can
hear about a change is from the nodes themselves:

```
600 keys loaded through it
  MRC.STATS before the change: epoch 1, 1 fetch, 3 members
  cluster-ctl add-node        -> epoch 2, 174 of 600 keys moved
  MRC.STATS straight after:    epoch 1, 1 fetch, 3 members   (still stale)
  600 reads through it:         600 / 600 correct
  MRC.STATS after that traffic: epoch 2, 2 fetches, 4 members
```

Every moved key was served correctly while the router's own ring was still
wrong, by following `MOVED`. The whole change cost that router **one** extra
fetch, triggered in the background by a piggybacked epoch, and no client saw
an error.

**The course checker** (`mrc-check`), on this machine:

| Run | Result |
| --- | --- |
| Default schedule (pause a router, add, resume, remove) | PASS, 57,948 ops, 0 errors |
| `--strict --repeat --rate 0` for 40 s: both routers paused in turn, 7 adds and 7 removes, removed nodes shut down | PASS, 817,194 ops, 0 errors, 0 violations |
| Same with migrations slowed (`NODE_ARGS="--chunk-keys 2 --chunk-pause-ms 5"`), twice | PASS, 0 errors, 0 violations |
| `bug-trust-router` build, default schedule | FAIL, 62 lost writes |
| `bug-no-freeze` build, default schedule | **PASS**: the copy takes about 1 ms, so no write lands in the window |
| `bug-no-freeze` build, slowed migrations | FAIL, 24 lost writes |
| Default and strict/repeated runs back to back, three rounds | PASS, no violations in any run |

The fifth row is worth knowing. A passing checker run doesn't prove much when
migrations are fast. Slow them down (`NODE_ARGS` above) to give races a chance
to happen.

---

## Where AI got it wrong

I built this with an AI assistant (Claude). Concrete cases where it was wrong,
and how each was caught:

1. **It nearly "fixed" a correct protocol.** A checker run against the normal
   build reported 52 lost writes, including an `RPUSH` that returned length 1
   on a list holding about 150 items: a textbook split brain. The assistant
   started hunting for a race in the migration. Isolating the schedule step by
   step showed every step passing on its own, and fresh binaries passing every
   time. The real cause: just before, it had run
   `cargo test --release --features bug-trust-router`, which rebuilds
   `target/release/mrc-node` *with the planted bug*. The "correct" run was the
   broken build. Fix: `scripts/test-planted-bugs.sh` builds each bug into its
   own `target/<bug>/` directory. Lesson: check what binary you are testing
   before changing a protocol you can prove correct.
2. **A flawed experiment.** Its first migration-latency benchmark reported only
   61 requests on non-moving keys during a 78 ms change, which would mean the
   "unaffected" keys were badly affected. It was the benchmark: each client
   picked random keys in a closed loop, so within about a millisecond every
   client was waiting on some moving key. Caught by checking the operation
   count against the expected rate. Fix: separate clients for moving and
   non-moving keys.
3. **A first router design that failed availability.** Its first router
   returned an error on any broken node connection, on the grounds that
   retrying might run a write twice. True in general, but here it caused 11
   failed requests in a checker run that shut removed nodes down. The safe
   retry needed an argument specific to this protocol (see *Stale routers*).
4. **A test failure that looked like a protocol bug but was a script race.**
   After adding `MOVED`, a strict checker run reported 676,115 safety
   violations, and the assistant's first instinct was that the new redirect
   path had broken ownership. It had not. `stop-cluster.sh` sent SIGTERM and
   returned **without waiting for the processes to exit**, so the next
   `start-cluster.sh` raced them: the new coordinator died with "Address
   already in use", while `wait_port` saw the *old* coordinator still
   listening and reported success. The cluster then ran against a stale
   coordinator holding a ring full of dead nodes. Caught by noticing the run
   was not reproducible, then reproducing the mechanism directly: start a
   coordinator, start a second on the same port, and watch `wait_port` pass
   while the process it was waiting for is already gone. Fixed by making
   `stop-cluster.sh` wait for each process to really exit (escalating to
   SIGKILL), by giving `wait_port` the pid it is waiting for so a stranger's
   listener can never be mistaken for ours, and by refusing to start when a
   port is already busy. Five back-to-back runs then passed with no
   violations. Lesson: before believing a distributed-systems bug, check that
   the system under test is the one you think you started.
5. **A redirect that quoted an epoch from the wrong ring.** The first
   `MOVED` used the newest epoch the node knew but took the address from its
   *current* ring. During a migration those disagree, so a node could answer
   "epoch 2 says X owns it" when X was the epoch-1 owner — sending routers
   to a node that was about to refuse them, and bouncing them between two
   nodes that both decline. Found by reading the code rather than by a test:
   no test failed, because the router's backoff hid it as latency. Fixed by
   only redirecting when both rings agree on the owner, so the epoch and the
   address in a `MOVED` always come from the same ring.
6. **A `kill` that could hit an innocent process.** `stop-node.sh` killed
   whatever pid its file named, with no check that the pid was still the
   node. `pid_max` is 32768 on this machine and a checker run churns through
   pids fast, so the number gets reused: during review this killed a
   coordinator twice, which then looked like a cluster fault. Found by an
   independent agent that was testing something else and noticed its own
   processes dying. Fixed by gating every signal on `is_ours`, which checks
   the pid really is one of our binaries; a stale pid file now logs a note
   instead of firing. Verified by pointing a pid file at an unrelated
   `sleep` and watching it survive. Same lesson as case 4: most of my
   "distributed systems bugs" were my own test harness.
7. **A doc comment that stopped being true.** After the fix in case 5, the
   `migrating` reply also covers keys the node does not own, but the module
   comment still said it meant "the key is mine and leaving". Nothing failed;
   the code was right and the explanation was wrong, which is the kind of
   error that survives a test suite and misleads the next reader.
8. **A "stopped" that stopped nothing, on macOS only.** The fix for case 6
   gated every `kill` on `is_ours`, which read the process name from
   `ps -o comm=`. On Linux that prints the basename; **on macOS it prints the
   full path**, so the comparison failed for every process: `stop-cluster.sh`
   skipped all of them and still printed `stopped`. The next start then hit
   "something is already listening on 127.0.0.1:7000". Reported from a Mac,
   which this VM could not reproduce; confirmed by putting a fake `ps` on the
   PATH that prints full paths, watching the old code leave all six processes
   running, and watching the fix stop them. Two lessons: a portability
   assumption in a one-line shell helper is still a bug, and a cleanup script
   must *verify* rather than assume, so `stop-cluster.sh` now re-checks at the
   end and refuses to say `stopped` while anything of ours is alive.
9. **A check that was stricter than the thing it protected.** `add-node`
   demanded a node at epoch 0 *and* holding no keys, so a node that had been
   drained and removed could never be added back — a natural operation, and
   the first thing a user tried. Only "holds no keys" actually matters: the
   install hands the node the current ring whatever its epoch. The over-strict
   half was never questioned because every test added fresh nodes.
10. **A planted bug that was too easy to catch.** The first `bug-trust-router`
   also switched off the "never import over a served key" guard, so migrations
   failed outright and the bug looked easy to catch for the wrong reason. Now
   the bug affects client commands only.

---

## Reference: commands, flags, scripts

**Through a router**, as in Redis:

* `GET`, `SET key value` (no options), `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`
* `EXISTS key [key ...]`: one request per key to its owner, then the sum
* `PING [msg]`: answered by the router
* `SELECT 0` succeeds; any other database is an error
* Anything else gets `ERR unknown command`

**Internal** (`MRC.*`):

* Nodes: `MRC.FREEZE`, `MRC.IMPORT`, `MRC.INSTALL`, `MRC.INFO`, `MRC.KEYS` (debugging)
* Coordinator: `MRC.RING`, `MRC.ADD`, `MRC.REMOVE`, `MRC.STATUS`
* Router: `MRC.EPOCH`, `MRC.STATS` (epoch, rings fetched from the coordinator, member count)

**Binaries** (each takes `--help`):

| Binary | Flags |
| --- | --- |
| `mrc-node` | `--port 7001 --bind 127.0.0.1 --standalone --chunk-keys 512 --chunk-pause-ms 0` |
| `mrc-coordinator` | `--nodes A,B,C --vnodes 100 --port 7000 --bind 127.0.0.1` |
| `mrc-router` | `--port 6379 --bind 127.0.0.1 --coordinator 127.0.0.1:7000 --poll-ms 500` |
| `cluster-ctl` | `[--coordinator ADDR] add-node ADDR \| remove-node ADDR \| status`; exits 0 once a change has finished, 1 if it failed |

**Scripts:**

| Script | What it does |
| --- | --- |
| `scripts/start-cluster.sh` | Starts a coordinator, nodes and routers (`NODES`, `VNODES`, `ROUTERS`, `BIND`, `HOST`, `NODE_ARGS`) |
| `scripts/start-node.sh` | Starts one fresh node and prints its address: the checker's `--start-node` |
| `scripts/stop-node.sh` | Stops one node: the checker's `--stop-node` |
| `scripts/stop-cluster.sh` | Stops everything |
| `scripts/verify.sh` | **Every check in this project, with a PASS/FAIL summary** (`--quick` to skip the long runs) |
| `scripts/requirements.sh` | 58 live checks, one per requirement (see [TESTING.md](TESTING.md)) |
| `scripts/check.sh` | Runs `mrc-check` against a fresh cluster |
| `scripts/test-planted-bugs.sh` | Shows each planted bug is caught |
| `scripts/bench-router.sh` | Router-overhead benchmark |
| `scripts/plots.py` | Redraws `docs/*.png` from `docs/data/` |

**Limitations.** No replication, persistence or crash recovery, and no
fault-tolerant coordinator, all as the spec allows. No blocking pops and no
databases other than 0. The router doesn't pipeline to nodes. There's no
authentication, so don't expose the ports beyond a trusted network.

Three consequences worth stating precisely, because an independent review of
this code went looking for them:

* **A node that dies and restarts on the same address is not recovered.**
  Nothing re-installs a ring on it, so it answers `no-ring`, and the router
  keeps retrying its keys until `give_up` (60 s) and then returns
  `-TRYAGAIN`. Reads are retried a few times after a dropped connection,
  since re-running a read is always safe, but a write whose connection broke
  while its node is still a member is reported rather than retried: the
  router cannot tell whether it ran. Making this better means crash
  recovery, which the spec excludes.
* **No timeout on an internal call.** A node that accepts a connection and
  then never answers would stall a membership change indefinitely, because
  the coordinator waits for every freeze. The failure model has no such node.
* **A migration freezes a whole range at once.** A key that is moving is
  unavailable for the length of the copy, not just its own transfer. Copying
  one range at a time would shorten that, and the correctness argument
  applies unchanged range by range.
