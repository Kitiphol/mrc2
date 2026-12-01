//! A router.

use micro_redis_cluster::args::{Args, die};
use micro_redis_cluster::router::{Router, RouterConfig};
use micro_redis_cluster::server;
use std::time::Duration;

const USAGE: &str =
    "usage: mrc-router [--port 6379] [--bind 127.0.0.1] [--coordinator 127.0.0.1:7000]
                  [--poll-ms 500]

  --port         TCP port for clients                       (default 6379)
  --bind         address to listen on; 0.0.0.0 for other machines (default 127.0.0.1)
  --coordinator  where to fetch the ring from               (default 127.0.0.1:7000)
  --poll-ms      how often to fetch it without being asked  (default 500)";

#[tokio::main]
async fn main() {
    let a = Args::parse(
        std::env::args().skip(1),
        &["port", "bind", "coordinator", "poll-ms"],
        &[('p', "port"), ('b', "bind"), ('c', "coordinator")],
    )
    .unwrap_or_else(|e| die(&e, USAGE));
    if a.flag("help") {
        println!("{USAGE}");
        return;
    }
    a.only(&["help"]).unwrap_or_else(|e| die(&e, USAGE));
    let addr = format!(
        "{}:{}",
        a.get_or("bind", "127.0.0.1"),
        a.num("port", 6379u16).unwrap_or_else(|e| die(&e, USAGE))
    );
    let mut cfg = RouterConfig::new(a.get_or("coordinator", "127.0.0.1:7000"));
    cfg.poll = Duration::from_millis(
        a.num("poll-ms", 500u64)
            .unwrap_or_else(|e| die(&e, USAGE))
            .max(1),
    );
    server::init_logging();
    let listener = server::bind(&addr).await;
    let router = Router::new(cfg);
    router.start_polling();
    tracing::info!(%addr, "router listening");
    server::serve(listener, router).await;
}
