//! A router: speaks RESP2 to clients and forwards each command to the node
//! that owns its key, according to the router's own copy of the ring.
//!
//! That copy may be stale (the router was paused, or hasn't polled yet). The
//! router never needs to be right, because nodes check ownership themselves.
//! When a node refuses (`-MRC-REFUSED epoch=<e> ...`):
//!
//! * if the node knows a newer epoch than the router, the router fetches the
//!   ring from the coordinator and retries at once with the new owner;
//! * otherwise the key is in the middle of moving (or the node hasn't
//!   installed the new ring yet): wait a little and retry, with backoff
//!   from 1 ms up to 50 ms.
//!
//! Clients never see a refusal. A command is retried until it gets a real
//! answer, or for at most `give_up` (60 s), which a working cluster never
//! reaches. Refused commands didn't run, so retrying them is always safe.
//!
//! The router also polls the coordinator every `poll` (500 ms), so it
//! usually learns of a change before any node has to refuse it.

use crate::client::Client;
use crate::command::{self, Req};
use crate::node::REFUSED;
use crate::resp::Frame;
use crate::ring::Ring;
use crate::server::Handler;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct RouterConfig {
    pub coordinator: String,
    pub poll: Duration,
    pub give_up: Duration,
}

impl RouterConfig {
    pub fn new(coordinator: impl Into<String>) -> RouterConfig {
        RouterConfig {
            coordinator: coordinator.into(),
            poll: Duration::from_millis(500),
            give_up: Duration::from_secs(60),
        }
    }
}

pub struct Router {
    cfg: RouterConfig,
    ring: RwLock<Arc<Ring>>,
    /// Serializes fetches from the coordinator (and remembers when the last
    /// one happened, to fetch at most every 2 ms).
    fetching: tokio::sync::Mutex<Option<Instant>>,
    /// Set by tests to stop the router from catching up on its own.
    frozen: std::sync::atomic::AtomicBool,
}

/// Per-client-connection state: one connection to each node it has used.
#[derive(Default)]
pub struct Session {
    nodes: HashMap<String, Client>,
}

enum NodeError {
    /// Couldn't connect, so the command certainly didn't run.
    Connect,
    /// The connection broke after sending: the command may have run.
    Broken,
}

impl Session {
    async fn call(&mut self, node: &str, args: &[Bytes]) -> Result<Frame, NodeError> {
        if !self.nodes.contains_key(node) {
            let c = Client::connect(node)
                .await
                .map_err(|_| NodeError::Connect)?;
            self.nodes.insert(node.to_string(), c);
        }
        match self.nodes.get_mut(node).unwrap().call(args).await {
            Ok(f) => Ok(f),
            Err(_) => {
                self.nodes.remove(node);
                Err(NodeError::Broken)
            }
        }
    }
}

/// The epoch in `MRC-REFUSED epoch=<e> ...`, if this is a refusal.
fn refusal_epoch(f: &Frame) -> Option<u64> {
    let Frame::Error(e) = f else { return None };
    let rest = e
        .strip_prefix(REFUSED)?
        .trim_start()
        .strip_prefix("epoch=")?;
    rest.split_whitespace().next()?.parse().ok()
}

impl Router {
    pub fn new(cfg: RouterConfig) -> Arc<Router> {
        Arc::new(Router {
            cfg,
            ring: RwLock::new(Arc::new(Ring::empty())),
            fetching: tokio::sync::Mutex::new(None),
            frozen: false.into(),
        })
    }

    pub fn ring(&self) -> Arc<Ring> {
        Arc::clone(&self.ring.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Test hook: stop learning new rings (as if this router were paused
    /// between learning and using one). Requests are still forwarded.
    pub fn set_stale(&self, stale: bool) {
        self.frozen
            .store(stale, std::sync::atomic::Ordering::SeqCst);
    }

    /// Start polling the coordinator in the background.
    pub fn start_polling(self: &Arc<Self>) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                me.refresh(u64::MAX).await;
                tokio::time::sleep(me.cfg.poll).await;
            }
        });
    }

    /// Fetch the ring from the coordinator unless we already have epoch
    /// `want` or newer.
    async fn refresh(&self, want: u64) {
        if self.frozen.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let mut last = self.fetching.lock().await;
        if self.ring().epoch >= want {
            return; // someone else fetched it while we waited
        }
        if let Some(t) = *last {
            let min_gap = Duration::from_millis(2);
            if t.elapsed() < min_gap {
                tokio::time::sleep(min_gap - t.elapsed()).await;
            }
        }
        *last = Some(Instant::now());
        match crate::client::call_once(&self.cfg.coordinator, &["MRC.RING"]).await {
            Ok(Frame::Array(items)) => {
                let args: Vec<Bytes> = items
                    .into_iter()
                    .filter_map(|f| match f {
                        Frame::Bulk(b) => Some(b),
                        _ => None,
                    })
                    .collect();
                match Ring::from_args(&args) {
                    Ok(r) => {
                        let mut cur = self.ring.write().unwrap_or_else(|e| e.into_inner());
                        if r.epoch > cur.epoch {
                            tracing::info!(
                                "ring epoch {} -> {}: {:?}",
                                cur.epoch,
                                r.epoch,
                                r.members
                            );
                            *cur = Arc::new(r);
                        }
                    }
                    Err(e) => tracing::warn!("bad ring from coordinator: {e}"),
                }
            }
            Ok(other) => tracing::warn!("coordinator answered MRC.RING with {other:?}"),
            Err(e) => tracing::warn!("cannot reach coordinator: {e}"),
        }
    }

    /// Run one keyed command on the key's owner, catching up and retrying
    /// until it isn't refused.
    async fn forward(&self, s: &mut Session, key: &[u8], args: &[Bytes]) -> Frame {
        let started = Instant::now();
        let mut backoff = Duration::from_millis(1);
        loop {
            let ring = self.ring();
            let wait = match ring.owner(key) {
                None => {
                    self.refresh(ring.epoch + 1).await;
                    true
                }
                Some(owner) => match s.call(owner, args).await {
                    Ok(reply) => match refusal_epoch(&reply) {
                        None => return reply,
                        Some(node_epoch) => {
                            if node_epoch > ring.epoch {
                                self.refresh(node_epoch).await;
                            }
                            // Retry at once if we learned something new.
                            self.ring().epoch == ring.epoch
                        }
                    },
                    Err(NodeError::Connect) => {
                        // The node isn't reachable: perhaps it was removed and
                        // shut down. Catch up; nothing ran, so retrying is safe.
                        self.refresh(ring.epoch + 1).await;
                        true
                    }
                    Err(NodeError::Broken) => {
                        // Nodes don't crash, so a connection breaks only when
                        // a node is shut down, and that happens only after its
                        // removal finished. From its freeze on, a node being
                        // removed refuses every key; before that it answered
                        // each request as soon as it ran it (and we send one
                        // at a time). So if the node is no longer a member,
                        // this request got no reply because it never ran:
                        // retrying is safe. Otherwise we can't tell.
                        self.refresh(ring.epoch + 1).await;
                        if self.ring().contains(owner) {
                            return Frame::error(format!(
                                "ERR lost the connection to node {owner}; the command may or may not have run"
                            ));
                        }
                        tracing::info!("{owner} was removed and shut down; retrying elsewhere");
                        false
                    }
                },
            };
            if started.elapsed() > self.cfg.give_up {
                return Frame::error("TRYAGAIN the cluster did not answer in time");
            }
            if wait {
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_millis(50));
            }
        }
    }

    /// `EXISTS k1 k2 ...`: ask each key's owner and add up the answers.
    async fn exists(&self, s: &mut Session, keys: Vec<Bytes>) -> Frame {
        let mut total = 0;
        for k in keys {
            let args = [Bytes::from_static(b"EXISTS"), k.clone()];
            match self.forward(s, &k, &args).await {
                Frame::Integer(n) => total += n,
                other => return other,
            }
        }
        Frame::Integer(total)
    }
}

impl Handler for Router {
    type Session = Session;

    fn session(&self) -> Session {
        Session::default()
    }

    async fn handle(&self, s: &mut Session, args: Vec<Bytes>) -> Frame {
        let req = command::classify(&args);
        if let Some(f) = command::local_reply(&req) {
            return f;
        }
        match req {
            Req::Keyed(key) => self.forward(s, &key, &args).await,
            Req::Exists(keys) => self.exists(s, keys).await,
            Req::Internal if args[0].eq_ignore_ascii_case(b"MRC.EPOCH") => {
                Frame::Integer(self.ring().epoch as i64)
            }
            _ => command::unknown_command(&args),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_refusals() {
        assert_eq!(
            refusal_epoch(&Frame::error("MRC-REFUSED epoch=7 not-owner")),
            Some(7)
        );
        assert_eq!(
            refusal_epoch(&Frame::error("MRC-REFUSED epoch=0 no-ring")),
            Some(0)
        );
        assert_eq!(
            refusal_epoch(&Frame::error("ERR wrong number of arguments")),
            None
        );
        assert_eq!(refusal_epoch(&Frame::error("WRONGTYPE Operation")), None);
        assert_eq!(refusal_epoch(&Frame::Simple("OK".into())), None);
    }
}
