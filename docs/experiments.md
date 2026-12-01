# Experiments: full results

The README has the short version. Every number here comes from the commands shown; raw data is in `docs/data/`.

Machine: one 2-vCPU Linux VM, with the cluster, the clients and the benchmark
tool all on it. Absolute numbers are modest; the comparisons are the point.
Raw data in `docs/data/`; rerun with the commands under each heading.

## Balance vs virtual nodes

`target/release/mrc-bench balance`: 1,000,000 keys (`key:<i>`), 10 nodes,
mean of 5 rings with different node names.

| vnodes per node | fullest node ÷ average | emptiest ÷ average | std dev ÷ average |
| ---: | ---: | ---: | ---: |
| 1 | 2.30 | 0.11 | 0.68 |
| 10 | 1.63 | 0.59 | 0.33 |
| 100 | 1.15 | 0.84 | 0.09 |
| 1,000 | 1.05 | 0.97 | 0.02 |

![Balance](balance.png)

With one token per node, the fullest node holds 2.3 times its fair share and
the emptiest a tenth. The spread shrinks roughly as 1/√vnodes. The default of
100 keeps every node within about 15% of the average, and token lookup is a
binary search either way.

## Keys moved by a change

`target/release/mrc-bench movement`: 1,000,000 keys, 100 vnodes.

| Change | Our ring | Ideal (1/N) | `hash mod N` |
| --- | ---: | ---: | ---: |
| add 2 → 3 | 0.343 | 0.333 | 0.668 |
| add 3 → 4 | 0.252 | 0.250 | 0.750 |
| add 5 → 6 | 0.165 | 0.167 | 0.834 |
| add 9 → 10 | 0.106 | 0.100 | 0.900 |
| remove 4 → 3 | 0.253 | 0.250 | 0.750 |
| remove 10 → 9 | 0.106 | 0.100 | 0.900 |

![Movement](movement.png)

The ring moves about 1/N of the keys, all of them to (or from) the node that
joins (or leaves). `hash mod N` moves (N−1)/N, almost everything. A live run
agrees: adding a fourth node to 3 nodes holding 200,000 keys copied 59,699
keys (29.8%). That's a little above 1/4, matching this ring's balance for
that node set.

## Latency during an add

`target/release/mrc-bench migration`: 200,000 keys preloaded, 16 clients doing
50/50 `GET`/`SET` through one router. Half the clients use only keys that will
move and half only keys that won't, so a client stuck on a moving key can't
hide how the others are doing. Then a fourth node is added. Each phase is
classified by when a request started. Three runs:

| Run | Change took | Moving keys, during: p50 / p99 | Non-moving keys, during: p50 / p99 | All keys, before: p50 / p99 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 98 ms | 1.4 ms / 100 ms | 0.40 ms / 7.5 ms | 0.25 ms / 0.86 ms |
| 2 | 104 ms | 0.8 ms / 109 ms | 0.32 ms / 4.9 ms | 0.29 ms / 0.97 ms |
| 3 | 145 ms | 0.6 ms / 176 ms | 0.39 ms / 6.7 ms | 0.29 ms / 0.70 ms |

![Latency around an add](migration-latency.png)

* **Moving keys** stall for up to the whole change (p99 roughly equals the
  change's duration). That is the price of freeze-copy-flip: here about 100 ms
  to copy 60,000 keys. Requests on moving keys that started before the freeze
  finish normally, which is why their p50 stays low.
* **Non-moving keys** keep their usual median. Their p99 rises to 5–7 ms
  because on two CPUs the copy competes with everything else. They are never
  refused, and never wait for a lock held across the copy (the copy takes the
  lock one chunk at a time).
* Afterwards both groups are back to normal.

To shorten the stall, freeze and copy one range at a time, so each key is
frozen only while its own range is copied. The argument above still works
range by range.

## Router overhead

`scripts/bench-router.sh`: `redis-benchmark -t set,get -c 50 -n 200000
-r 100000`, median of 5 interleaved rounds, against a single node with
`--standalone` (a plain Micro-Redis) and against a router in front of 1 or 3
nodes.

| Setup | SET/s | GET/s | SET/s, pipelined 16 | GET/s, pipelined 16 |
| --- | ---: | ---: | ---: | ---: |
| single Micro-Redis | 106k | 111k | 504k | 536k |
| router + 1 node | 56k | 61k | 116k | 127k |
| router + 3 nodes | 54k | 50k | 91k | 95k |

One request at a time, the router roughly halves throughput. Every request
now makes two network round trips and wakes two processes, on a machine whose
two cores also run the benchmark. With pipelining the gap is about 4.5×, because
the router forwards each client's requests one at a time instead of pipelining
them to the nodes. The spec doesn't require pipelining, so I kept the router
simple; forwarding batches per node is the obvious next step.
