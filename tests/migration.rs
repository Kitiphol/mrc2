//! The migration protocol, tested against a whole in-process cluster.
//!
//! Each test checks one claim the README's correctness argument depends on.
//! The two planted bugs (cargo features) each break one step of the
//! protocol, and the tests marked below must then fail:
//!
//! * `bug-no-freeze`: the old owner keeps serving keys while it copies them.
//! * `bug-trust-router`: nodes run whatever routers send, without checking
//!   ownership.

mod common;

use common::{Cluster, bulk, cmd};
use micro_redis_cluster::client::Client;
use micro_redis_cluster::node::NodeConfig;
use micro_redis_cluster::resp::Frame;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// A node config whose migrations take a while: one key per chunk, with a
/// pause after each, so writes really do race with the copy.
fn slow_copy(pause_ms: u64) -> NodeConfig {
    NodeConfig {
        chunk_keys: 2,
        chunk_pause: Duration::from_millis(pause_ms),
        ..NodeConfig::default()
    }
}

/// What a writer had acknowledged by the end.
#[derive(Default)]
struct Acked {
    last_set: HashMap<String, String>,
    pushes: HashMap<String, Vec<String>>,
}

/// `writers` clients write until `stop`: each owns its own string keys and
/// list keys, so "the last acknowledged write" of a key is well defined.
fn spawn_writers(
    c: &Cluster,
    writers: usize,
    keys_each: usize,
    stop: Arc<AtomicBool>,
) -> Vec<tokio::task::JoinHandle<Acked>> {
    (0..writers)
        .map(|w| {
            let router = c.routers[w % c.routers.len()].0.clone();
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                let mut cl = Client::connect(&router).await.unwrap();
                let mut acked = Acked::default();
                let mut seq = 0;
                while !stop.load(Ordering::SeqCst) {
                    let k = seq % keys_each;
                    let (sk, lk, v) = (
                        format!("w{w}:s{k}"),
                        format!("w{w}:l{k}"),
                        format!("v{seq}"),
                    );
                    let r = cl.call(&["SET", &sk, &v]).await.unwrap();
                    assert_eq!(r, Frame::ok(), "SET failed");
                    acked.last_set.insert(sk, v.clone());
                    let r = cl.call(&["RPUSH", &lk, &v]).await.unwrap();
                    assert!(matches!(r, Frame::Integer(_)), "RPUSH failed: {r:?}");
                    acked.pushes.entry(lk).or_default().push(v);
                    seq += 1;
                }
                acked
            })
        })
        .collect()
}

/// After the cluster is quiet, every acknowledged write is visible through
/// every router: each string holds its last acknowledged value, each list
/// holds exactly its acknowledged pushes, in order.
async fn assert_nothing_lost(c: &Cluster, acked: Vec<Acked>) {
    for i in 0..c.routers.len() {
        let mut cl = c.router_client(i).await;
        for a in &acked {
            for (k, v) in &a.last_set {
                assert_eq!(
                    cmd(&mut cl, &["GET", k]).await,
                    bulk(v),
                    "lost write on {k}"
                );
            }
            for (k, items) in &a.pushes {
                let want = Frame::Array(items.iter().map(|s| bulk(s)).collect());
                assert_eq!(
                    cmd(&mut cl, &["LRANGE", k, "0", "-1"]).await,
                    want,
                    "list {k} is wrong"
                );
            }
        }
    }
}

/// Adding a node while clients write: no acknowledged write is lost, and
/// afterwards every key is on exactly one node, its owner.
/// Fails with `bug-no-freeze` (writes acknowledged after a key was copied
/// are left behind) and usually with `bug-trust-router`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn add_node_under_load_loses_no_acknowledged_write() {
    let mut c = Cluster::start(3, 50, 2, slow_copy(5)).await;
    let stop = Arc::new(AtomicBool::new(false));
    let writers = spawn_writers(&c, 8, 40, Arc::clone(&stop));
    tokio::time::sleep(Duration::from_millis(300)).await;

    let new = c.new_node().await;
    let changed = c.coord.add_node(&new).await.unwrap();
    assert!(changed.copied > 0, "nothing moved: {changed:?}");
    // Keep writing a while: stale routers (until they poll) must be refused.
    tokio::time::sleep(Duration::from_millis(800)).await;
    stop.store(true, Ordering::SeqCst);
    let mut acked = vec![];
    for w in writers {
        acked.push(w.await.unwrap());
    }
    assert_nothing_lost(&c, acked).await;
    c.assert_placement();
}

/// Removing a node while clients write: it hands over every key, and no
/// acknowledged write is lost. Fails with `bug-no-freeze`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_node_under_load_drains_it() {
    let c = Cluster::start(4, 50, 2, slow_copy(5)).await;
    let stop = Arc::new(AtomicBool::new(false));
    let writers = spawn_writers(&c, 8, 40, Arc::clone(&stop));
    tokio::time::sleep(Duration::from_millis(300)).await;

    let gone = c.ring().members[0].clone();
    c.coord.remove_node(&gone).await.unwrap();
    assert!(!c.ring().contains(&gone));
    assert_eq!(
        c.nodes[&gone].key_count(),
        0,
        "the removed node still holds keys"
    );
    tokio::time::sleep(Duration::from_millis(800)).await;
    stop.store(true, Ordering::SeqCst);
    let mut acked = vec![];
    for w in writers {
        acked.push(w.await.unwrap());
    }
    assert_nothing_lost(&c, acked).await;
    c.assert_placement();
}

/// A router that missed a change still sends a moved key to its old owner.
/// The old owner must not serve it: it answers `-MOVED <epoch> <addr>`, and
/// the router follows that to the right node. The point of this test is that
/// it works **without the coordinator**: the router is frozen, so it cannot
/// fetch a ring at all, and its own view stays at the old epoch the whole
/// time. Fails with `bug-trust-router`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_router_follows_redirects_without_the_coordinator() {
    let mut c = Cluster::start(3, 50, 1, NodeConfig::default()).await;
    let (stale_addr, stale) = c.add_router(Duration::from_secs(3600)).await;
    let mut cl = Client::connect(&stale_addr).await.unwrap();
    // Write through it first, so its node connections already exist and were
    // handshaked at the old epoch.
    for i in 0..200 {
        assert_eq!(
            cmd(&mut cl, &["SET", &format!("r{i}"), "before"]).await,
            Frame::ok()
        );
    }
    stale.set_stale(true); // from here it cannot learn a ring, by any route
    let fetches_before = stale.fetches();
    let before = c.ring();

    let new = c.new_node().await;
    c.coord.add_node(&new).await.unwrap();
    let after = c.ring();

    // The keys that moved to the new node, as the router still misroutes them.
    let moved: Vec<String> = (0..200)
        .map(|i| format!("r{i}"))
        .filter(|k| after.owner(k.as_bytes()) == Some(new.as_str()))
        .collect();
    assert!(
        moved.len() > 10,
        "too few keys moved to test with: {}",
        moved.len()
    );

    // Asked directly, the old owner names the new one instead of serving it.
    let old_owner = before.owner(moved[0].as_bytes()).unwrap().to_string();
    let mut direct = Client::connect(&old_owner).await.unwrap();
    assert_eq!(
        cmd(&mut direct, &["GET", &moved[0]]).await,
        Frame::error(format!("MOVED 2 {new}"))
    );

    // Through the stale router: every moved key reads and writes correctly,
    // purely by following redirects.
    for k in &moved {
        assert_eq!(
            cmd(&mut cl, &["GET", k]).await,
            bulk("before"),
            "read of {k}"
        );
        assert_eq!(
            cmd(&mut cl, &["SET", k, "after"]).await,
            Frame::ok(),
            "write of {k}"
        );
    }
    for k in &moved {
        assert_eq!(cmd(&mut cl, &["GET", k]).await, bulk("after"));
    }
    assert_eq!(
        stale.fetches(),
        fetches_before,
        "the router asked the coordinator even though redirects were enough"
    );
    assert_eq!(
        stale.ring().epoch,
        before.epoch,
        "the router is still stale"
    );

    // The writes landed on the new owner, not back on the old one.
    let held = c.nodes[&new].dump();
    for k in &moved {
        assert!(
            held.iter().any(|(hk, _)| hk.as_ref() == k.as_bytes()),
            "{k} is not on its new owner"
        );
        assert!(
            !c.nodes[&old_owner]
                .dump()
                .iter()
                .any(|(hk, _)| hk.as_ref() == k.as_bytes()),
            "{k} is still on the old owner"
        );
    }
    c.assert_placement();
}

/// Epoch piggyback: a router learns about a change from an ordinary reply on
/// a key that did **not** move, with no refusal, no redirect and no poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piggyback_tells_a_router_about_a_change_without_a_refusal() {
    let mut c = Cluster::start(3, 50, 1, NodeConfig::default()).await;
    // Poll effectively never, so polling cannot be the source of the news.
    let (addr, r) = c.add_router(Duration::from_secs(3600)).await;
    let mut cl = Client::connect(&addr).await.unwrap();
    for i in 0..200 {
        cmd(&mut cl, &["SET", &format!("p{i}"), "v"]).await;
    }
    assert_eq!(r.ring().epoch, 1);
    let fetches_before = r.fetches();

    let new = c.new_node().await;
    c.coord.add_node(&new).await.unwrap();
    let after = c.ring();
    assert_eq!(after.epoch, 2);

    // A key that did not move: its owner serves it as usual. The only way
    // the router can hear about epoch 2 is the epoch on that reply.
    let staying = (0..200)
        .map(|i| format!("p{i}"))
        .find(|k| after.owner(k.as_bytes()) != Some(new.as_str()))
        .unwrap();
    assert_eq!(cmd(&mut cl, &["GET", &staying]).await, bulk("v"));

    // The hint is handled in the background, so give it a moment.
    let deadline = Instant::now() + Duration::from_secs(5);
    while r.ring().epoch < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        r.ring().epoch,
        2,
        "piggyback did not bring the router up to date"
    );
    assert_eq!(
        r.fetches(),
        fetches_before + 1,
        "exactly one fetch, triggered by the piggybacked epoch"
    );
}

/// While a node is being added, keys that aren't moving are served as fast
/// as usual; keys that are moving wait until the change completes, then
/// succeed. (A slow copy makes the change last about a second.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_moving_keys_wait_during_a_change() {
    let mut c = Cluster::start(3, 50, 1, slow_copy(20)).await;
    let mut cl = c.router_client(0).await;
    for i in 0..300 {
        cmd(&mut cl, &["SET", &format!("k{i}"), "v"]).await;
    }
    let new = c.new_node().await;
    let next = c.ring().with_member(&new);
    let (moving, staying): (Vec<String>, Vec<String>) = (0..300)
        .map(|i| format!("k{i}"))
        .partition(|k| next.owner(k.as_bytes()) == Some(new.as_str()));
    assert!(moving.len() > 20 && staying.len() > 100);

    let coord = Arc::clone(&c.coord);
    let change = tokio::spawn(async move { coord.add_node(&new).await });
    tokio::time::sleep(Duration::from_millis(100)).await; // the copy is under way

    let mut slowest = Duration::ZERO;
    for k in staying.iter().take(100) {
        let t = Instant::now();
        assert_eq!(cmd(&mut cl, &["GET", k]).await, bulk("v"));
        slowest = slowest.max(t.elapsed());
    }
    assert!(
        !change.is_finished(),
        "the change finished too fast to measure anything"
    );
    assert!(
        slowest < Duration::from_millis(50),
        "a non-moving key waited {slowest:?}"
    );

    let t = Instant::now();
    assert_eq!(
        cmd(&mut cl, &["GET", &moving[moving.len() - 1]]).await,
        bulk("v")
    );
    let waited = t.elapsed();
    assert!(change.is_finished() || waited > Duration::from_millis(20));
    change.await.unwrap().unwrap();
    for k in &moving {
        assert_eq!(cmd(&mut cl, &["GET", k]).await, bulk("v"));
    }
    c.assert_placement();
}

/// Membership changes run one at a time: two requested at once both
/// succeed, one after the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_run_one_at_a_time() {
    let mut c = Cluster::start(2, 20, 1, slow_copy(2)).await;
    let mut cl = c.router_client(0).await;
    for i in 0..200 {
        cmd(&mut cl, &["RPUSH", &format!("l{i}"), "a", "b"]).await;
    }
    let (a, b) = (c.new_node().await, c.new_node().await);
    let (ca, cb) = (Arc::clone(&c.coord), Arc::clone(&c.coord));
    let (ra, rb) = tokio::join!(
        tokio::spawn(async move { ca.add_node(&a).await }),
        tokio::spawn(async move { cb.add_node(&b).await })
    );
    let mut epochs = [
        ra.unwrap().unwrap().ring.epoch,
        rb.unwrap().unwrap().ring.epoch,
    ];
    epochs.sort();
    assert_eq!(epochs, [2, 3]);
    assert_eq!(c.ring().members.len(), 4);
    for i in 0..200 {
        assert_eq!(
            cmd(&mut cl, &["LLEN", &format!("l{i}")]).await,
            Frame::Integer(2)
        );
    }
    c.assert_placement();
}

/// The coordinator rejects changes that make no sense, and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_changes_are_rejected() {
    let mut c = Cluster::start(2, 10, 1, NodeConfig::default()).await;
    let m = c.ring().members.clone();
    assert!(
        c.coord
            .add_node(&m[0])
            .await
            .unwrap_err()
            .contains("already a member")
    );
    assert!(
        c.coord
            .remove_node("10.9.9.9:1")
            .await
            .unwrap_err()
            .contains("not a member")
    );
    let mut cl = c.router_client(0).await;
    for i in 0..60 {
        cmd(&mut cl, &["SET", &format!("x{i}"), "1"]).await;
    }
    // A node that was added, drained and removed can be added back: it holds
    // no keys, and the change hands it the current ring.
    let used = c.new_node().await;
    c.coord.add_node(&used).await.unwrap();
    c.coord.remove_node(&used).await.unwrap();
    assert_eq!(
        c.nodes[&used].key_count(),
        0,
        "a removed node should be empty"
    );
    let again = c.coord.add_node(&used).await.unwrap();
    assert_eq!(again.ring.epoch, 4);
    assert!(c.nodes[&used].key_count() > 0, "it got no keys back");
    for i in 0..60 {
        assert_eq!(cmd(&mut cl, &["GET", &format!("x{i}")]).await, bulk("1"));
    }
    c.assert_placement();
    // A node that still holds data is refused: its keys would be unreachable.
    let dirty = c.new_node().await;
    let solo = micro_redis_cluster::ring::Ring::new(1, 8, [dirty.clone()]);
    let mut direct = Client::connect(&dirty).await.unwrap();
    let mut install = vec!["MRC.INSTALL".to_string(), dirty.clone()];
    install.extend(
        solo.to_args()
            .iter()
            .map(|a| String::from_utf8_lossy(a).to_string()),
    );
    assert_eq!(
        cmd(
            &mut direct,
            &install.iter().map(String::as_str).collect::<Vec<_>>()
        )
        .await,
        Frame::ok()
    );
    assert_eq!(
        cmd(&mut direct, &["SET", "stowaway", "v"]).await,
        Frame::ok()
    );
    let e = c.coord.add_node(&dirty).await.unwrap_err();
    assert!(e.contains("already holds 1 keys"), "{e}");
    // Drain down to a single node; that one cannot be removed.
    while c.ring().members.len() > 1 {
        let victim = c.ring().members[0].clone();
        c.coord.remove_node(&victim).await.unwrap();
    }
    let last = c.ring().members[0].clone();
    let e = c.coord.remove_node(&last).await.unwrap_err();
    assert!(e.contains("last node"), "{e}");
    // Everything written at the start survived every one of those changes.
    for i in 0..60 {
        assert_eq!(cmd(&mut cl, &["GET", &format!("x{i}")]).await, bulk("1"));
    }
    // No assert_placement here: this test deliberately leaves a node outside
    // the cluster holding a key, which is exactly what that check forbids.
}

/// Many changes in a row, with traffic: still nothing lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_changes_lose_nothing() {
    let mut c = Cluster::start(3, 30, 2, slow_copy(1)).await;
    let stop = Arc::new(AtomicBool::new(false));
    let writers = spawn_writers(&c, 6, 30, Arc::clone(&stop));
    for _ in 0..4 {
        let new = c.new_node().await;
        c.coord.add_node(&new).await.unwrap();
        let oldest = c
            .ring()
            .members
            .iter()
            .find(|m| *m != &new)
            .unwrap()
            .clone();
        c.coord.remove_node(&oldest).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(700)).await;
    stop.store(true, Ordering::SeqCst);
    let mut acked = vec![];
    for w in writers {
        acked.push(w.await.unwrap());
    }
    assert_eq!(c.ring().epoch, 9);
    assert_nothing_lost(&c, acked).await;
    c.assert_placement();
}
