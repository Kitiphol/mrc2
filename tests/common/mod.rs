//! An in-process cluster for tests: nodes, a coordinator and routers, each
//! on its own port on 127.0.0.1, all in one tokio runtime.

#![allow(dead_code)]

use bytes::Bytes;
use micro_redis_cluster::client::Client;
use micro_redis_cluster::coordinator::Coordinator;
use micro_redis_cluster::node::{Node, NodeConfig};
use micro_redis_cluster::resp::Frame;
use micro_redis_cluster::ring::Ring;
use micro_redis_cluster::router::{Router, RouterConfig};
use micro_redis_cluster::server;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

pub struct Cluster {
    pub nodes: HashMap<String, Arc<Node>>,
    pub coord: Arc<Coordinator>,
    pub coord_addr: String,
    pub routers: Vec<(String, Arc<Router>)>,
    pub cfg: NodeConfig,
}

async fn listen() -> (TcpListener, String) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap().to_string();
    (l, a)
}

pub async fn start_node(cfg: &NodeConfig) -> (String, Arc<Node>) {
    let (l, a) = listen().await;
    let n = Node::new(cfg.clone());
    tokio::spawn(server::serve(l, Arc::clone(&n)));
    (a, n)
}

impl Cluster {
    /// `nodes` storage nodes with `vnodes` tokens each, and `routers` routers.
    pub async fn start(nodes: usize, vnodes: u32, routers: usize, cfg: NodeConfig) -> Cluster {
        let mut map = HashMap::new();
        for _ in 0..nodes {
            let (a, n) = start_node(&cfg).await;
            map.insert(a, n);
        }
        let coord = Coordinator::new(vnodes, map.keys().cloned().collect());
        coord.install_initial(Duration::from_secs(5)).await.unwrap();
        let (l, coord_addr) = listen().await;
        tokio::spawn(server::serve(l, Arc::clone(&coord)));
        let mut c = Cluster {
            nodes: map,
            coord,
            coord_addr,
            routers: vec![],
            cfg,
        };
        for _ in 0..routers {
            c.add_router(Duration::from_millis(500)).await;
        }
        c
    }

    pub async fn add_router(&mut self, poll: Duration) -> (String, Arc<Router>) {
        let mut rc = RouterConfig::new(self.coord_addr.clone());
        rc.poll = poll;
        let r = Router::new(rc);
        r.start_polling();
        let (l, a) = listen().await;
        tokio::spawn(server::serve(l, Arc::clone(&r)));
        // Wait until it has the ring.
        while r.ring().epoch == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.routers.push((a.clone(), Arc::clone(&r)));
        (a, r)
    }

    pub fn ring(&self) -> Arc<Ring> {
        self.coord.ring()
    }

    /// Start a fresh node (not yet a member).
    pub async fn new_node(&mut self) -> String {
        let (a, n) = start_node(&self.cfg).await;
        self.nodes.insert(a.clone(), n);
        a
    }

    pub async fn router_client(&self, i: usize) -> Client {
        Client::connect(&self.routers[i].0).await.unwrap()
    }

    /// Every key held by any node, with the nodes that hold it.
    pub fn holders(&self) -> HashMap<Bytes, Vec<String>> {
        let mut h: HashMap<Bytes, Vec<String>> = HashMap::new();
        for (a, n) in &self.nodes {
            for (k, _) in n.dump() {
                h.entry(k).or_default().push(a.clone());
            }
        }
        h
    }

    /// Each key is held by exactly one node, and it is the key's owner.
    pub fn assert_placement(&self) {
        let ring = self.ring();
        for (k, who) in self.holders() {
            assert_eq!(
                who.len(),
                1,
                "{:?} is held by {who:?}",
                String::from_utf8_lossy(&k)
            );
            assert_eq!(
                ring.owner(&k),
                Some(who[0].as_str()),
                "{:?} is on a node that doesn't own it",
                String::from_utf8_lossy(&k)
            );
        }
    }
}

pub fn bulk(s: &str) -> Frame {
    Frame::Bulk(Bytes::from(s.to_string()))
}

pub async fn cmd(c: &mut Client, args: &[&str]) -> Frame {
    c.call(args).await.unwrap()
}
