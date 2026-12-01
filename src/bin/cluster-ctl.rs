//! cluster-ctl: change and inspect cluster membership.

use micro_redis_cluster::args::{Args, die};
use micro_redis_cluster::client::call_once;
use micro_redis_cluster::resp::Frame;

const USAGE: &str = "usage: cluster-ctl [--coordinator 127.0.0.1:7000] <command>

commands:
  add-node HOST:PORT      add a running, empty storage node; returns when all
                          keys are where they now belong
  remove-node HOST:PORT   drain a storage node and remove it; returns when it
                          can be shut down safely
  status                  epoch, nodes, keys per node, change in progress

The coordinator address can also come from $MRC_COORDINATOR.
Exit status: 0 on success, 1 if the change failed, 2 for a usage error.";

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let a = Args::parse(
        std::env::args().skip(1),
        &["coordinator"],
        &[('c', "coordinator")],
    )
    .unwrap_or_else(|e| die(&e, USAGE));
    if a.flag("help") {
        println!("{USAGE}");
        return;
    }
    a.only(&["help"]).unwrap_or_else(|e| die(&e, USAGE));
    let coord = a
        .get("coordinator")
        .map(str::to_string)
        .or_else(|| std::env::var("MRC_COORDINATOR").ok())
        .unwrap_or_else(|| "127.0.0.1:7000".into());
    let p: Vec<&str> = a.positional.iter().map(String::as_str).collect();
    let cmd: Vec<&str> = match p.as_slice() {
        ["add-node", addr] => vec!["MRC.ADD", addr],
        ["remove-node", addr] => vec!["MRC.REMOVE", addr],
        ["status"] => vec!["MRC.STATUS"],
        _ => die(
            "expected add-node HOST:PORT, remove-node HOST:PORT or status",
            USAGE,
        ),
    };
    match call_once(&coord, &cmd).await {
        Ok(Frame::Simple(s)) => println!("{s}"),
        Ok(Frame::Bulk(b)) => print!("{}", String::from_utf8_lossy(&b)),
        Ok(Frame::Error(e)) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
        Ok(other) => {
            eprintln!("unexpected reply: {other:?}");
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("cannot reach the coordinator at {coord}: {e}");
            std::process::exit(1);
        }
    }
}
