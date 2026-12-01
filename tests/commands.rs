//! Commands through a router on a static cluster: they behave like Redis
//! (and like Micro-Redis), whichever node holds the key.

mod common;

use common::{Cluster, bulk, cmd};
use micro_redis_cluster::client::Client;
use micro_redis_cluster::node::NodeConfig;
use micro_redis_cluster::resp::Frame;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_key_lands_on_its_owner() {
    let c = Cluster::start(3, 50, 1, NodeConfig::default()).await;
    let mut cl = c.router_client(0).await;
    for i in 0..300 {
        assert_eq!(
            cmd(&mut cl, &["SET", &format!("k{i}"), "v"]).await,
            Frame::ok()
        );
    }
    c.assert_placement();
    // All three nodes got some.
    for n in c.nodes.values() {
        assert!(n.key_count() > 30, "uneven: {}", n.key_count());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commands_behave_like_redis() {
    let c = Cluster::start(3, 50, 2, NodeConfig::default()).await;
    let mut a = c.router_client(0).await;
    let mut b = c.router_client(1).await;
    assert_eq!(cmd(&mut a, &["PING"]).await, Frame::Simple("PONG".into()));
    assert_eq!(cmd(&mut a, &["PING", "hi"]).await, bulk("hi"));
    assert_eq!(cmd(&mut a, &["SELECT", "0"]).await, Frame::ok());
    assert_eq!(
        cmd(&mut a, &["SELECT", "3"]).await,
        Frame::error("ERR DB index is out of range")
    );
    assert_eq!(cmd(&mut a, &["GET", "nope"]).await, Frame::Null);
    assert_eq!(cmd(&mut a, &["SET", "s", "1"]).await, Frame::ok());
    assert_eq!(
        cmd(&mut b, &["GET", "s"]).await,
        bulk("1"),
        "the other router sees it"
    );
    assert_eq!(
        cmd(&mut a, &["RPUSH", "l", "a", "b"]).await,
        Frame::Integer(2)
    );
    assert_eq!(cmd(&mut b, &["LPUSH", "l", "z"]).await, Frame::Integer(3));
    assert_eq!(
        cmd(&mut a, &["LRANGE", "l", "0", "-1"]).await,
        Frame::Array(vec![bulk("z"), bulk("a"), bulk("b")])
    );
    assert_eq!(
        cmd(&mut a, &["LRANGE", "l", "-1", "5"]).await,
        Frame::Array(vec![bulk("b")])
    );
    assert_eq!(cmd(&mut a, &["LLEN", "l"]).await, Frame::Integer(3));
    assert_eq!(cmd(&mut a, &["LLEN", "nope"]).await, Frame::Integer(0));
    // Errors come back from whichever node holds the key, as Redis words them.
    let wrongtype =
        Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value");
    assert_eq!(cmd(&mut a, &["RPUSH", "s", "x"]).await, wrongtype);
    assert_eq!(cmd(&mut a, &["GET", "l"]).await, wrongtype);
    assert_eq!(
        cmd(&mut a, &["LRANGE", "l", "x", "1"]).await,
        Frame::error("ERR value is not an integer or out of range")
    );
    assert_eq!(
        cmd(&mut a, &["GET"]).await,
        Frame::error("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(
        cmd(&mut a, &["SET", "s", "v", "EX", "10"]).await,
        Frame::error("ERR syntax error")
    );
    assert!(
        matches!(cmd(&mut a, &["BLPOP", "l", "0"]).await, Frame::Error(e) if e.starts_with("ERR unknown command"))
    );
}

/// Multi-key EXISTS: the router asks each key's owner and adds up, counting
/// a key named twice twice, as Redis does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exists_spans_nodes() {
    let c = Cluster::start(3, 50, 1, NodeConfig::default()).await;
    let mut cl = c.router_client(0).await;
    let keys: Vec<String> = (0..30).map(|i| format!("e{i}")).collect();
    for k in &keys[..20] {
        cmd(&mut cl, &["SET", k, "1"]).await;
    }
    let owners: std::collections::HashSet<_> = keys
        .iter()
        .map(|k| c.ring().owner(k.as_bytes()).unwrap().to_string())
        .collect();
    assert_eq!(owners.len(), 3, "the keys should span every node");
    let mut args = vec!["EXISTS"];
    args.extend(keys.iter().map(String::as_str));
    args.push("e0");
    assert_eq!(cmd(&mut cl, &args).await, Frame::Integer(21));
}

/// A node asked directly about a key it doesn't own refuses, and stores
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nodes_refuse_keys_they_do_not_own() {
    let c = Cluster::start(2, 20, 1, NodeConfig::default()).await;
    let ring = c.ring();
    let (a, b) = (&ring.members[0], &ring.members[1]);
    let k = (0..)
        .map(|i| format!("k{i}"))
        .find(|k| ring.owner(k.as_bytes()) == Some(b.as_str()))
        .unwrap();
    let mut direct = Client::connect(a).await.unwrap();
    assert_eq!(
        cmd(&mut direct, &["SET", &k, "v"]).await,
        Frame::error("MRC-REFUSED epoch=1 not-owner")
    );
    assert_eq!(c.nodes[a].key_count(), 0);
    let mut direct = Client::connect(b).await.unwrap();
    assert_eq!(cmd(&mut direct, &["SET", &k, "v"]).await, Frame::ok());
}

/// Real client libraries and tools: `redis-cli` talks to a router.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redis_cli_works_through_a_router() {
    if std::process::Command::new("redis-cli")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("SKIPPED: redis-cli is not installed");
        return;
    }
    let c = Cluster::start(3, 50, 1, NodeConfig::default()).await;
    let port = c.routers[0].0.rsplit(':').next().unwrap().to_string();
    let run = move |args: &[&str]| {
        let out = std::process::Command::new("redis-cli")
            .args(["-p", &port])
            .args(args)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    let out = tokio::task::spawn_blocking(move || {
        (
            run(&["SET", "greeting", "hello world"]),
            run(&["GET", "greeting"]),
            run(&["RPUSH", "q", "a", "b"]),
            run(&["LRANGE", "q", "0", "-1"]),
        )
    })
    .await
    .unwrap();
    assert_eq!(
        out,
        ("OK".into(), "hello world".into(), "2".into(), "a\nb".into())
    );
}

/// A router started before the coordinator has a ring for it waits, then
/// works.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routers_poll_for_changes() {
    let mut c = Cluster::start(2, 20, 1, NodeConfig::default()).await;
    let (_, r) = c.add_router(Duration::from_millis(20)).await;
    let new = c.new_node().await;
    c.coord.add_node(&new).await.unwrap();
    // No refusal is needed: polling alone brings the router up to date.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(r.ring().epoch, 2);
}
