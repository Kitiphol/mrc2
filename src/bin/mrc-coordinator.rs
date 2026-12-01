//! The coordinator.

use micro_redis_cluster::args::{Args, die};
use micro_redis_cluster::coordinator::Coordinator;
use micro_redis_cluster::server;
use std::time::Duration;

const USAGE: &str = "usage: mrc-coordinator --nodes HOST:PORT,HOST:PORT,... [--vnodes 100]
                       [--port 7000] [--bind 127.0.0.1]

  --nodes    the storage nodes that form the first ring (they must be running)
  --vnodes   virtual nodes (tokens) per storage node      (default 100)
  --port     TCP port                                       (default 7000)
  --bind     address to listen on; 0.0.0.0 for other machines (default 127.0.0.1)";

#[tokio::main]
async fn main() {
    let a = Args::parse(
        std::env::args().skip(1),
        &["port", "bind", "nodes", "vnodes"],
        &[('p', "port"), ('b', "bind")],
    )
    .unwrap_or_else(|e| die(&e, USAGE));
    if a.flag("help") {
        println!("{USAGE}");
        return;
    }
    a.only(&["help"]).unwrap_or_else(|e| die(&e, USAGE));
    let nodes: Vec<String> = a
        .get("nodes")
        .unwrap_or_else(|| die("--nodes is required", USAGE))
        .split(',')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if nodes.is_empty() {
        die("--nodes needs at least one node", USAGE);
    }
    let vnodes: u32 = a.num("vnodes", 100).unwrap_or_else(|e| die(&e, USAGE));
    if vnodes == 0 {
        die("--vnodes must be at least 1", USAGE);
    }
    let addr = format!(
        "{}:{}",
        a.get_or("bind", "127.0.0.1"),
        a.num("port", 7000u16).unwrap_or_else(|e| die(&e, USAGE))
    );
    server::init_logging();
    let listener = server::bind(&addr).await;
    let coord = Coordinator::new(vnodes, nodes);
    if let Err(e) = coord.install_initial(Duration::from_secs(30)).await {
        eprintln!("{e}");
        std::process::exit(1);
    }
    tracing::info!(%addr, "coordinator listening");
    server::serve(listener, coord).await;
}
