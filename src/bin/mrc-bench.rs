//! Experiments for the README. Each subcommand prints CSV on stdout and a
//! summary on stderr.
//!
//!   mrc-bench balance   [--keys 1000000] [--nodes 10] [--trials 5]
//!   mrc-bench movement  [--keys 1000000] [--vnodes 100] [--max-nodes 16]
//!   mrc-bench migration --router HOST:PORT --coordinator HOST:PORT --add HOST:PORT
//!                       [--keys 200000] [--clients 16] [--before-ms 2000] [--after-ms 2000]
//!
//! `balance` and `movement` use the real ring code on synthetic keys
//! (`key:<i>`); no servers are needed. `migration` drives a live cluster.

use bytes::Bytes;
use hdrhistogram::Histogram;
use micro_redis_cluster::args::{Args, die};
use micro_redis_cluster::client::{Client, call_once};
use micro_redis_cluster::resp::Frame;
use micro_redis_cluster::ring::{Ring, key_hash};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const USAGE: &str =
    "usage: mrc-bench balance|movement|migration [options]  (see the source for options)";

fn members(n: usize, trial: usize) -> Vec<String> {
    (0..n)
        .map(|i| format!("10.0.{trial}.{}:7000", i + 1))
        .collect()
}

/// Keys per node, as a fraction of the average: (max/avg, min/avg, stddev/avg).
fn spread(ring: &Ring, hashes: &[u64]) -> (f64, f64, f64) {
    let mut count = vec![0usize; ring.members.len()];
    for &h in hashes {
        count[ring.owner_index_of_hash(h).unwrap()] += 1;
    }
    let avg = hashes.len() as f64 / count.len() as f64;
    let max = *count.iter().max().unwrap() as f64;
    let min = *count.iter().min().unwrap() as f64;
    let var = count.iter().map(|&c| (c as f64 - avg).powi(2)).sum::<f64>() / count.len() as f64;
    (max / avg, min / avg, var.sqrt() / avg)
}

fn hashes(n: usize) -> Vec<u64> {
    (0..n)
        .map(|i| key_hash(format!("key:{i}").as_bytes()))
        .collect()
}

fn balance(a: &Args) {
    let keys: usize = a.num("keys", 1_000_000).unwrap_or_else(|e| die(&e, USAGE));
    let nodes: usize = a.num("nodes", 10).unwrap_or_else(|e| die(&e, USAGE));
    let trials: usize = a.num("trials", 5).unwrap_or_else(|e| die(&e, USAGE));
    let hs = hashes(keys);
    println!("vnodes,trial,max_over_avg,min_over_avg,stddev_over_avg");
    for vnodes in [1u32, 3, 10, 30, 100, 300, 1000] {
        let mut sum = (0.0, 0.0, 0.0);
        for t in 0..trials {
            let ring = Ring::new(1, vnodes, members(nodes, t));
            let s = spread(&ring, &hs);
            println!("{vnodes},{t},{:.4},{:.4},{:.4}", s.0, s.1, s.2);
            sum = (sum.0 + s.0, sum.1 + s.1, sum.2 + s.2);
        }
        let k = trials as f64;
        eprintln!(
            "vnodes {vnodes:>5}: fullest/average {:.2}, emptiest/average {:.2}, stddev/average {:.3}",
            sum.0 / k,
            sum.1 / k,
            sum.2 / k
        );
    }
}

fn movement(a: &Args) {
    let keys: usize = a.num("keys", 1_000_000).unwrap_or_else(|e| die(&e, USAGE));
    let vnodes: u32 = a.num("vnodes", 100).unwrap_or_else(|e| die(&e, USAGE));
    let max_nodes: usize = a.num("max-nodes", 16).unwrap_or_else(|e| die(&e, USAGE));
    let hs = hashes(keys);
    println!("change,nodes_before,ring_moved,ideal,mod_n_moved");
    for n in 1..max_nodes {
        // Add one node: n -> n+1.
        let before = Ring::new(1, vnodes, members(n, 0));
        let after = Ring::new(2, vnodes, members(n + 1, 0));
        let moved = hs
            .iter()
            .filter(|&&h| {
                before.owner_index_of_hash(h)
                    != after.owner_of_hash(h).and_then(|m| before.index_of(m))
            })
            .count();
        let modn = hs
            .iter()
            .filter(|&&h| h % n as u64 != h % (n + 1) as u64)
            .count();
        let (m, i, x) = (
            moved as f64 / keys as f64,
            1.0 / (n + 1) as f64,
            modn as f64 / keys as f64,
        );
        println!("add,{n},{m:.4},{i:.4},{x:.4}");
        eprintln!(
            "add    {n:>2} -> {:>2}: ring moved {:.3}, ideal 1/{} = {:.3}, hash mod N moved {:.3}",
            n + 1,
            m,
            n + 1,
            i,
            x
        );
    }
    for n in 2..=max_nodes {
        // Remove one node (the first): n -> n-1.
        let before = Ring::new(1, vnodes, members(n, 0));
        let after = before.without_member(&before.members[0]);
        let moved = hs
            .iter()
            .filter(|&&h| before.owner_of_hash(h) != after.owner_of_hash(h))
            .count();
        let modn = hs
            .iter()
            .filter(|&&h| h % n as u64 != h % (n - 1) as u64)
            .count();
        let (m, i, x) = (
            moved as f64 / keys as f64,
            1.0 / n as f64,
            modn as f64 / keys as f64,
        );
        println!("remove,{n},{m:.4},{i:.4},{x:.4}");
        eprintln!(
            "remove {n:>2} -> {:>2}: ring moved {:.3}, ideal 1/{} = {:.3}, hash mod N moved {:.3}",
            n - 1,
            m,
            n,
            i,
            x
        );
    }
}

async fn fetch_ring(coord: &str) -> Ring {
    match call_once(coord, &["MRC.RING"]).await {
        Ok(Frame::Array(items)) => {
            let args: Vec<Bytes> = items
                .into_iter()
                .filter_map(|f| {
                    if let Frame::Bulk(b) = f {
                        Some(b)
                    } else {
                        None
                    }
                })
                .collect();
            Ring::from_args(&args).expect("ring")
        }
        other => panic!("MRC.RING: {other:?}"),
    }
}

struct Sample {
    at_us: u64,
    lat_us: u64,
    key: u32,
}

async fn migration(a: &Args) {
    let router = a
        .get("router")
        .unwrap_or_else(|| die("--router is required", USAGE))
        .to_string();
    let coord = a
        .get("coordinator")
        .unwrap_or_else(|| die("--coordinator is required", USAGE))
        .to_string();
    let add = a
        .get("add")
        .unwrap_or_else(|| die("--add is required", USAGE))
        .to_string();
    let keys: usize = a.num("keys", 200_000).unwrap_or_else(|e| die(&e, USAGE));
    let clients: usize = a.num("clients", 16).unwrap_or_else(|e| die(&e, USAGE));
    let before_ms: u64 = a.num("before-ms", 2000).unwrap_or_else(|e| die(&e, USAGE));
    let after_ms: u64 = a.num("after-ms", 2000).unwrap_or_else(|e| die(&e, USAGE));
    let name = |i: usize| format!("bench:{i}");

    // Preload.
    let t = Instant::now();
    let mut loaders = Vec::new();
    for c in 0..clients {
        let router = router.clone();
        loaders.push(tokio::spawn(async move {
            let mut cl = Client::connect(&router).await.unwrap();
            for i in (c..keys).step_by(clients) {
                let r = cl
                    .call(&["SET", &name(i), "0123456789abcdef"])
                    .await
                    .unwrap();
                assert_eq!(r, Frame::ok());
            }
        }));
    }
    for l in loaders {
        l.await.unwrap();
    }
    eprintln!("loaded {keys} keys in {:?}", t.elapsed());

    // Which keys will move is known in advance: the ring after the change
    // is the current one plus the new node. Half the clients use only keys
    // that will move, half only keys that won't, so a client stuck on a
    // moving key can't hide how the other keys behave.
    let old = fetch_ring(&coord).await;
    let next = old.with_member(&add);
    let (mov_keys, stay_keys): (Vec<usize>, Vec<usize>) =
        (0..keys).partition(|&i| old.owner(name(i).as_bytes()) != next.owner(name(i).as_bytes()));
    let sets = Arc::new([mov_keys, stay_keys]);
    let stop = Arc::new(AtomicBool::new(false));
    let t0 = Instant::now();
    let mut workers = Vec::new();
    for c in 0..clients {
        let (router, stop, sets) = (router.clone(), Arc::clone(&stop), Arc::clone(&sets));
        workers.push(tokio::spawn(async move {
            let set = &sets[c % 2];
            let mut cl = Client::connect(&router).await.unwrap();
            let mut out = Vec::new();
            let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ c as u64;
            while !stop.load(Ordering::Relaxed) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let k = set[(x % set.len() as u64) as usize];
                let s = Instant::now();
                let r = if x & (1 << 40) == 0 {
                    cl.call(&["GET", &name(k)]).await.unwrap()
                } else {
                    cl.call(&["SET", &name(k), "0123456789abcdef"])
                        .await
                        .unwrap()
                };
                assert!(!matches!(r, Frame::Error(_)), "{r:?}");
                out.push(Sample {
                    at_us: (s - t0).as_micros() as u64,
                    lat_us: s.elapsed().as_micros() as u64,
                    key: k as u32,
                });
            }
            out
        }));
    }
    tokio::time::sleep(Duration::from_millis(before_ms)).await;
    let add_start = t0.elapsed().as_micros() as u64;
    let reply = call_once(&coord, &["MRC.ADD", &add]).await.unwrap();
    let add_end = t0.elapsed().as_micros() as u64;
    eprintln!("add-node: {reply:?}");
    tokio::time::sleep(Duration::from_millis(after_ms)).await;
    stop.store(true, Ordering::Relaxed);
    let mut samples = Vec::new();
    for w in workers {
        samples.extend(w.await.unwrap());
    }
    let new = fetch_ring(&coord).await;
    assert_eq!(new, next, "the ring changed differently than expected");
    let moving: Vec<bool> = (0..keys)
        .map(|i| old.owner(name(i).as_bytes()) != new.owner(name(i).as_bytes()))
        .collect();
    eprintln!(
        "{} of {keys} keys moved ({:.1}%); the change took {:.1} ms",
        moving.iter().filter(|m| **m).count(),
        100.0 * moving.iter().filter(|m| **m).count() as f64 / keys as f64,
        (add_end - add_start) as f64 / 1000.0
    );

    // Summary: before / during / after the change, moving vs other keys.
    let hist = |from: u64, to: u64, mov: bool| {
        let mut h = Histogram::<u64>::new(3).unwrap();
        for s in samples
            .iter()
            .filter(|s| s.at_us >= from && s.at_us < to && moving[s.key as usize] == mov)
        {
            h.record(s.lat_us.max(1)).unwrap();
        }
        h
    };
    let end = u64::MAX;
    println!("phase,keys,ops,p50_us,p99_us,max_us");
    for (phase, from, to) in [
        ("before", 0, add_start),
        ("during", add_start, add_end),
        ("after", add_end, end),
    ] {
        for (label, mov) in [("moving", true), ("not-moving", false)] {
            let h = hist(from, to, mov);
            println!(
                "{phase},{label},{},{},{},{}",
                h.len(),
                h.value_at_quantile(0.5),
                h.value_at_quantile(0.99),
                h.max()
            );
            eprintln!(
                "{phase:>6} {label:>10}: {:>7} ops  p50 {:>6} us  p99 {:>7} us  max {:>7} us",
                h.len(),
                h.value_at_quantile(0.5),
                h.value_at_quantile(0.99),
                h.max()
            );
        }
    }
    // Raw samples near the change, for the plot.
    if let Some(path) = a.get("samples") {
        let lo = add_start.saturating_sub(300_000);
        let hi = add_end + 300_000;
        let mut csv = String::from("at_ms,latency_ms,moving\n");
        for s in samples.iter().filter(|s| s.at_us >= lo && s.at_us <= hi) {
            csv.push_str(&format!(
                "{:.3},{:.3},{}\n",
                (s.at_us as f64 - add_start as f64) / 1000.0,
                s.lat_us as f64 / 1000.0,
                moving[s.key as usize] as u8
            ));
        }
        csv.push_str(&format!(
            "# change took {:.3} ms\n",
            (add_end - add_start) as f64 / 1000.0
        ));
        std::fs::write(path, csv).unwrap();
    }
}

#[tokio::main]
async fn main() {
    let mut argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.is_empty() {
        die("expected a subcommand", USAGE);
    }
    let sub = argv.remove(0);
    let a = Args::parse(
        argv,
        &[
            "keys",
            "nodes",
            "trials",
            "vnodes",
            "max-nodes",
            "router",
            "coordinator",
            "add",
            "clients",
            "before-ms",
            "after-ms",
            "samples",
        ],
        &[],
    )
    .unwrap_or_else(|e| die(&e, USAGE));
    match sub.as_str() {
        "balance" => balance(&a),
        "movement" => movement(&a),
        "migration" => migration(&a).await,
        _ => die(&format!("unknown subcommand {sub}"), USAGE),
    }
}
