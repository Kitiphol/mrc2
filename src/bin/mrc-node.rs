//! A storage node.

use micro_redis_cluster::args::{Args, die};
use micro_redis_cluster::node::{Node, NodeConfig};
use micro_redis_cluster::server;
use std::time::Duration;

const USAGE: &str = "usage: mrc-node [--port 7001] [--bind 127.0.0.1] [--standalone]
                [--chunk-keys 512] [--chunk-pause-ms 0]

  --port          TCP port                                  (default 7001)
  --bind          address to listen on; 0.0.0.0 for other machines (default 127.0.0.1)
  --standalone    serve every key with no ring: a plain single Micro-Redis
  --chunk-keys    keys per message when migrating           (default 512)
  --chunk-pause-ms  pause between migration chunks          (default 0)

A node starts empty and refuses every key until the coordinator gives it a ring.";

#[tokio::main]
async fn main() {
    let a = Args::parse(
        std::env::args().skip(1),
        &["port", "bind", "chunk-keys", "chunk-pause-ms"],
        &[('p', "port"), ('b', "bind")],
    )
    .unwrap_or_else(|e| die(&e, USAGE));
    if a.flag("help") {
        println!("{USAGE}");
        return;
    }
    a.only(&["standalone", "help"])
        .unwrap_or_else(|e| die(&e, USAGE));
    let addr = format!(
        "{}:{}",
        a.get_or("bind", "127.0.0.1"),
        a.num("port", 7001u16).unwrap_or_else(|e| die(&e, USAGE))
    );
    let cfg = NodeConfig {
        standalone: a.flag("standalone"),
        chunk_keys: a
            .num("chunk-keys", 512usize)
            .unwrap_or_else(|e| die(&e, USAGE))
            .max(1),
        chunk_pause: Duration::from_millis(
            a.num("chunk-pause-ms", 0u64)
                .unwrap_or_else(|e| die(&e, USAGE)),
        ),
    };
    server::init_logging();
    let listener = server::bind(&addr).await;
    tracing::info!(%addr, standalone = cfg.standalone, "storage node listening");
    server::serve(listener, Node::new(cfg)).await;
}
