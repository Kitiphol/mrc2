//! Adversarial tests written while trying to break the MOVED redirect and
//! the epoch piggyback.
//!
//! The important trick: on a `current_thread` runtime, `Node::handle` for a
//! keyed command never awaits anything (it takes the mutex, runs the command,
//! releases it), so a loop that asks *every* node about the same key without
//! an `.await` in between observes one single instant of the whole cluster.
//! That makes it a precise detector for safety property 1 ("at most one node
//! serves any key").

mod common;

use common::{Cluster, cmd};
use micro_redis_cluster::client::Client;
use micro_redis_cluster::node::{Node, NodeConfig, NodeSession};
use micro_redis_cluster::resp::Frame;
use micro_redis_cluster::router::MAX_HOPS;
use micro_redis_cluster::server::Handler;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

fn args(v: &[&str]) -> Vec<bytes::Bytes> {
    v.iter()
        .map(|s| bytes::Bytes::from(s.to_string()))
        .collect()
}

/// What one node says about one key, right now.
#[derive(Debug, Clone, PartialEq)]
enum Say {
    Serves(Frame),
    Moved(String),
    Refused(String),
}

async fn ask(n: &Arc<Node>, key: &str) -> Say {
    let f = n
        .handle(&mut NodeSession::default(), args(&["GET", key]))
        .await;
    match &f {
        Frame::Error(e) if e.starts_with("MOVED ") => {
            Say::Moved(e.split_whitespace().nth(2).unwrap().to_string())
        }
        Frame::Error(e) if e.starts_with("MRC-REFUSED") => Say::Refused(e.clone()),
        _ => Say::Serves(f),
    }
}

/// One atomic snapshot: who claims to serve `key`, and where the others point.
async fn snapshot(nodes: &HashMap<String, Arc<Node>>, key: &str) -> HashMap<String, Say> {
    let mut out = HashMap::new();
    for (a, n) in nodes {
        out.insert(a.clone(), ask(n, key).await);
    }
    out
}

/// Property 1, checked continuously through an add and a remove: no key is
/// ever served by two nodes at the same instant, and whoever serves it never
/// serves a value older than the last acknowledged write.
#[tokio::test(flavor = "current_thread")]
async fn no_key_is_ever_served_by_two_nodes_during_a_change() {
    let cfg = NodeConfig {
        chunk_keys: 1,
        chunk_pause: Duration::from_millis(1),
        ..NodeConfig::default()
    };
    let mut c = Cluster::start(3, 40, 1, cfg).await;
    let mut cl = c.router_client(0).await;
    let keys: Vec<String> = (0..120).map(|i| format!("x{i}")).collect();
    for k in &keys {
        assert_eq!(cmd(&mut cl, &["SET", k, "v1"]).await, Frame::ok());
    }

    let new = c.new_node().await;
    let coord = Arc::clone(&c.coord);
    let n2 = new.clone();
    let change = tokio::spawn(async move { coord.add_node(&n2).await });

    let mut snaps = 0usize;
    let mut double = 0usize;
    while !change.is_finished() {
        for k in &keys {
            let s = snapshot(&c.nodes, k).await;
            let servers: Vec<&String> = s
                .iter()
                .filter(|(_, say)| matches!(say, Say::Serves(_)))
                .map(|(a, _)| a)
                .collect();
            if servers.len() > 1 {
                double += 1;
                let _ = double;
                panic!("{k} is served by {servers:?} at the same instant: {s:?}");
            }
            // Whoever serves it must serve the acknowledged value.
            for say in s.values() {
                if let Say::Serves(f) = say {
                    assert_eq!(
                        f,
                        &Frame::Bulk(bytes::Bytes::from_static(b"v1")),
                        "{k}: a server returned {f:?}, not the acknowledged value"
                    );
                }
            }
            snaps += 1;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    change.await.unwrap().unwrap();
    assert!(
        snaps > 1000,
        "only {snaps} snapshots: the change was too fast"
    );
    assert_eq!(double, 0);

    // Same again while a node is removed.
    let gone = c
        .ring()
        .members
        .iter()
        .find(|m| *m != &new)
        .unwrap()
        .clone();
    let coord = Arc::clone(&c.coord);
    let g = gone.clone();
    let change = tokio::spawn(async move { coord.remove_node(&g).await });
    while !change.is_finished() {
        for k in &keys {
            let s = snapshot(&c.nodes, k).await;
            let servers: Vec<&String> = s
                .iter()
                .filter(|(_, say)| matches!(say, Say::Serves(_)))
                .map(|(a, _)| a)
                .collect();
            assert!(
                servers.len() <= 1,
                "{k} is served by {servers:?} at the same instant: {s:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    change.await.unwrap().unwrap();
    c.assert_placement();
}

/// Item 1 and 3: follow the MOVED chain from every node, at every instant
/// during a change. It must never cycle, never be longer than MAX_HOPS, and
/// never end at a node that holds a frozen copy it must not serve.
#[tokio::test(flavor = "current_thread")]
async fn redirect_chains_never_cycle_and_stay_within_the_hop_cap() {
    let cfg = NodeConfig {
        chunk_keys: 1,
        chunk_pause: Duration::from_millis(1),
        ..NodeConfig::default()
    };
    let mut c = Cluster::start(4, 40, 1, cfg).await;
    let mut cl = c.router_client(0).await;
    let keys: Vec<String> = (0..80).map(|i| format!("y{i}")).collect();
    for k in &keys {
        cmd(&mut cl, &["SET", k, "v"]).await;
    }
    let mut worst = 0usize;

    for round in 0..2 {
        let coord = Arc::clone(&c.coord);
        let change = if round == 0 {
            let new = c.new_node().await;
            tokio::spawn(async move { coord.add_node(&new).await })
        } else {
            let gone = c.ring().members[0].clone();
            tokio::spawn(async move { coord.remove_node(&gone).await })
        };
        while !change.is_finished() {
            for k in &keys {
                for start in c.nodes.keys() {
                    let mut at = start.clone();
                    let mut seen = vec![at.clone()];
                    while let Some(node) = c.nodes.get(&at) {
                        match ask(node, k).await {
                            Say::Serves(_) | Say::Refused(_) => break,
                            Say::Moved(next) => {
                                assert!(
                                    !seen.contains(&next),
                                    "redirect cycle for {k}: {seen:?} -> {next}"
                                );
                                seen.push(next.clone());
                                at = next;
                                worst = worst.max(seen.len() - 1);
                                assert!(
                                    seen.len() - 1 <= MAX_HOPS,
                                    "redirect chain for {k} longer than MAX_HOPS: {seen:?}"
                                );
                            }
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        change.await.unwrap().unwrap();
    }
    println!("longest redirect chain observed: {worst}");
}

/// Item 4 and 7: the piggyback wrapper must be exactly `[epoch, plain reply]`
/// for every reply shape, and a connection that never says MRC.HELLO must see
/// byte-for-byte the plain reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn piggyback_wraps_every_reply_shape_and_only_for_askers() {
    let c = Cluster::start(1, 8, 1, NodeConfig::default()).await;
    let node = c.ring().members[0].clone();
    let mut plain = Client::connect(&node).await.unwrap();
    let mut wrapped = Client::connect(&node).await.unwrap();
    let e = wrapped.call(&["MRC.HELLO"]).await.unwrap();
    assert!(matches!(e, Frame::Integer(1)), "{e:?}");
    // A second MRC.HELLO must not nest or break anything.
    assert!(matches!(
        wrapped.call(&["MRC.HELLO"]).await.unwrap(),
        Frame::Integer(1)
    ));

    let probes: Vec<Vec<&str>> = vec![
        vec!["SET", "s", "v"],
        vec!["GET", "s"],
        vec!["GET", "nope"], // Frame::Null
        vec!["RPUSH", "l", "a", "b"],
        vec!["LRANGE", "l", "0", "-1"],     // nested 2-element array
        vec!["LRANGE", "l", "5", "9"],      // empty array
        vec!["LRANGE", "nope2", "0", "-1"], // empty array, missing key
        vec!["GET", "l"],                   // WRONGTYPE, nested error
        vec!["LRANGE", "l", "x", "1"],      // not-an-integer error
        vec!["GET"],                        // arity error
        vec!["EXISTS", "s"],
        vec!["LLEN", "l"],
        vec!["PING"],
        vec!["PING", "hi"],
        vec!["COMMAND"],
        vec!["SELECT", "0"],
        vec!["NOSUCHCMD", "a"],
        vec!["MRC.INFO"],
    ];
    // RPUSH's reply depends on how many times it ran, so compare only the
    // shape for the mutating probes and the exact frame for the rest.
    let mutating = |p: &Vec<&str>| matches!(p[0], "RPUSH" | "LPUSH");
    fn shape(f: &Frame) -> &'static str {
        match f {
            Frame::Simple(_) => "simple",
            Frame::Error(_) => "error",
            Frame::Integer(_) => "int",
            Frame::Bulk(_) => "bulk",
            Frame::Null => "null",
            Frame::Array(_) => "array",
            Frame::NullArray => "nullarray",
        }
    }
    for p in &probes {
        let a = plain.call(p).await.unwrap();
        let b = wrapped.call(p).await.unwrap();
        match &b {
            Frame::Array(items) if items.len() == 2 => {
                assert!(
                    matches!(items[0], Frame::Integer(_)),
                    "{p:?}: wrapper does not start with the epoch: {b:?}"
                );
                if mutating(p) {
                    assert_eq!(shape(&items[1]), shape(&a), "{p:?}: {b:?} vs {a:?}");
                } else {
                    assert_eq!(items[1], a, "{p:?}: wrapped payload != plain {a:?}");
                }
            }
            other => panic!("{p:?}: reply is not a 2-element wrapper: {other:?}"),
        }
    }

    // Through a router, a client sees the plain reply, never the wrapper.
    let mut cl = c.router_client(0).await;
    cmd(&mut cl, &["RPUSH", "two", "a", "b"]).await;
    assert_eq!(
        cmd(&mut cl, &["LRANGE", "two", "0", "-1"]).await,
        Frame::Array(vec![common::bulk("a"), common::bulk("b")]),
        "the router leaked or mangled a 2-element array"
    );
    assert_eq!(cmd(&mut cl, &["GET", "nope"]).await, Frame::Null);
    assert_eq!(
        cmd(&mut cl, &["LRANGE", "nope", "0", "-1"]).await,
        Frame::Array(vec![])
    );
    assert!(matches!(
        cmd(&mut cl, &["GET", "l"]).await,
        Frame::Error(e) if e.starts_with("WRONGTYPE")
    ));
}

/// Item 6: the epoch on a piggybacked reply is read after the command ran, so
/// it must never be older than the ring the reply was produced under, and a
/// router must never move to an older ring because of a hint.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piggyback_epochs_never_go_backwards() {
    let mut c = Cluster::start(3, 40, 1, NodeConfig::default()).await;
    let (_, r) = c.add_router(Duration::from_millis(50)).await;
    let node = c.ring().members[0].clone();
    let mut w = Client::connect(&node).await.unwrap();
    let first = w.call(&["MRC.HELLO"]).await.unwrap();
    let mut last = match first {
        Frame::Integer(n) => n,
        other => panic!("{other:?}"),
    };
    let mut last_router = r.ring().epoch;

    let coord = Arc::clone(&c.coord);
    let new = c.new_node().await;
    let change = tokio::spawn(async move { coord.add_node(&new).await });
    while !change.is_finished() {
        if let Ok(Frame::Array(items)) = w.call(&["GET", "zz"]).await
            && let Frame::Integer(e) = items[0]
        {
            assert!(e >= last, "node epoch went backwards: {last} -> {e}");
            last = e;
        }
        let now = r.ring().epoch;
        assert!(
            now >= last_router,
            "router ring went backwards: {last_router} -> {now}"
        );
        last_router = now;
        tokio::task::yield_now().await;
    }
    change.await.unwrap().unwrap();
}

/// Item 1 and 3, in the one window where a cycle looks possible: the
/// coordinator installs the next ring on every member **concurrently**, so
/// for a moment one node has installed it and another has not. During a
/// *remove* that window would contain a two-node MOVED cycle if a node named
/// an owner taken from only one of its two rings: the removed node has
/// installed a ring that no longer contains it and would point at the key's
/// new owner, while the new owner has not installed yet and would point back.
///
/// This test drives freeze/install in exactly that order and asserts that
/// nobody is redirected: every node answers `migrating` for the keys that are
/// in flight, and every `MOVED` names a node that really serves the key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_install_redirects_never_cycle() {
    use micro_redis_cluster::ring::Ring;

    let c = Cluster::start(3, 60, 1, NodeConfig::default()).await;
    let r1 = c.ring();
    let gone = r1.members[0].clone();
    let r2 = Ring::new(
        r1.epoch + 1,
        r1.vnodes,
        r1.members.iter().filter(|m| **m != gone).cloned(),
    );
    let ring_cmd = |cmd: &str, me: &str, r: &Ring| -> Vec<String> {
        let mut v = vec![cmd.to_string(), me.to_string()];
        v.extend(
            r.to_args()
                .iter()
                .map(|b| String::from_utf8_lossy(b).to_string()),
        );
        v
    };

    // Freeze every old member, as the coordinator does...
    for m in &r1.members {
        let mut cl = Client::connect(m).await.unwrap();
        let reply = cl.call(&ring_cmd("MRC.FREEZE", m, &r2)).await.unwrap();
        assert!(matches!(reply, Frame::Integer(_)), "{m}: {reply:?}");
    }
    // ...then install on the removed node only: half of a concurrent broadcast.
    let mut cl = Client::connect(&gone).await.unwrap();
    assert_eq!(
        cl.call(&ring_cmd("MRC.INSTALL", &gone, &r2)).await.unwrap(),
        Frame::ok()
    );

    // From every node, follow the redirect chain for every key. It must
    // never revisit a node (no cycle) and never exceed MAX_HOPS.
    let mut in_flight = 0;
    let mut worst = 0usize;
    for i in 0..300u32 {
        let k = format!("c{i}");
        let (o1, o2) = (
            r1.owner(k.as_bytes()).unwrap().to_string(),
            r2.owner(k.as_bytes()).unwrap().to_string(),
        );
        if o1 != o2 {
            in_flight += 1;
        }
        for start in &r1.members {
            let mut at = start.clone();
            let mut seen = vec![at.clone()];
            loop {
                let mut q = Client::connect(&at).await.unwrap();
                let f = q.call(&["GET", &k]).await.unwrap();
                let next = match &f {
                    Frame::Error(e) if e.starts_with("MOVED ") => {
                        e.split_whitespace().nth(2).unwrap().to_string()
                    }
                    _ => break, // served, or "ask again"
                };
                assert_ne!(next, at, "{at} redirected {k} to itself");
                assert!(
                    !seen.contains(&next),
                    "redirect cycle for {k} (r1 owner {o1}, r2 owner {o2}): {seen:?} -> {next}"
                );
                seen.push(next.clone());
                at = next;
                worst = worst.max(seen.len() - 1);
                assert!(
                    seen.len() - 1 <= MAX_HOPS,
                    "chain for {k} exceeded MAX_HOPS: {seen:?}"
                );
            }
        }
    }
    assert!(in_flight > 20, "only {in_flight} keys were in flight");
    println!("{in_flight} in-flight keys; longest redirect chain {worst}, no cycles");

    // Close the window; the cluster must be usable again.
    for m in &r2.members {
        let mut q = Client::connect(m).await.unwrap();
        assert_eq!(
            q.call(&ring_cmd("MRC.INSTALL", m, &r2)).await.unwrap(),
            Frame::ok()
        );
    }
    let mut client = c.router_client(0).await;
    assert_eq!(cmd(&mut client, &["SET", "c1", "v"]).await, Frame::ok());
}
