//! A router: speaks RESP2 to clients and forwards each command to the node
//! that owns its key, according to the router's own copy of the ring.
//!
//! That copy may be stale (the router was paused, or hasn't polled yet). The
//! router never needs to be right, because nodes check ownership themselves.
//! A node's answer about a key it won't serve is one of:
//!
//! * **`-MOVED <epoch> <addr>`** — the node names the owner, so the router
//!   retries straight at `<addr>`: no detour via the coordinator and no
//!   wait. Redirects are followed up to [`MAX_HOPS`] times, in case the node
//!   that named it is itself behind; after that the router falls back to
//!   fetching the ring.
//! * **`-MRC-REFUSED <epoch> migrating`** — the key is mid-move and nobody
//!   serves it. Wait and retry, backing off from 1 ms to 50 ms.
//! * **`-MRC-REFUSED <epoch> no-ring`** — the node has no ring yet, so it
//!   can't name anyone. Fetch if it is somehow ahead of us, else wait.
//!
//! Clients never see any of these. A command is retried until it gets a real
//! answer, or for at most `give_up` (60 s), which a working cluster never
//! reaches. Refused commands didn't run, so retrying them is always safe.
//!
//! # How the router learns the ring
//!
//! Three ways, cheapest first:
//!
//! 1. **Epoch piggyback.** Every node connection starts with `MRC.HELLO`,
//!    after which each reply carries the node's epoch. So ordinary traffic
//!    on keys that did *not* move still tells the router a change has
//!    happened, at no extra cost. The router refetches in the background
//!    while the client's request carries on.
//! 2. **A `MOVED` redirect**, which names the right node *and* carries the
//!    epoch, so the request succeeds without waiting for that refetch.
//! 3. **Polling** the coordinator every `poll` (500 ms), a backstop for a
//!    router with no traffic at all.
//!
//! Only the third needs the coordinator, so a busy router keeps serving
//! through a membership change even while the coordinator is unreachable.

use crate::client::Client;
use crate::command::{self, Req};
use crate::node::{MOVED, REFUSED};
use crate::resp::Frame;
use crate::ring::Ring;
use crate::server::Handler;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

/// How many `MOVED` redirects to follow before asking the coordinator
/// instead. A longer chain means several nodes are behind at once; the
/// fallback is always correct, just slower.
pub const MAX_HOPS: usize = 8;

/// How many times to retry a read whose connection broke before reporting
/// it. See the `NodeError::Broken` arm of [`Router::forward`].
pub const MAX_BROKEN_RETRIES: usize = 3;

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
    frozen: AtomicBool,
    /// Highest epoch any node has mentioned: what the background task tries
    /// to reach. Written by [`Router::hint`].
    wanted: AtomicU64,
    /// Wakes the background task when `wanted` grows.
    wake: tokio::sync::Notify,
    /// Rings fetched from the coordinator, for tests and observability: it
    /// shows redirects doing their job without the coordinator.
    fetches: AtomicU64,
}

/// One open connection to a storage node.
struct NodeConn {
    client: Client,
    /// The node agreed to put its epoch on every reply.
    piggyback: bool,
}

/// Per-client-connection state: one connection to each node it has used.
#[derive(Default)]
pub struct Session {
    nodes: HashMap<String, NodeConn>,
}

#[derive(Debug, PartialEq)]
enum NodeError {
    /// Couldn't connect, so the command certainly didn't run.
    Connect,
    /// The connection broke after sending: the command may have run.
    Broken,
    /// The node sent something this router cannot interpret. It may have
    /// run, so this is reported rather than retried.
    Protocol,
}

impl Session {
    /// Send one command to `node`, opening and handshaking a connection the
    /// first time. Any epoch the node reports goes to [`Router::hint`], and
    /// the reply is unwrapped, so the caller sees the same frame whether or
    /// not piggyback is on.
    async fn call(
        &mut self,
        router: &Router,
        node: &str,
        args: &[Bytes],
    ) -> Result<Frame, NodeError> {
        if !self.nodes.contains_key(node) {
            let mut client = Client::connect(node)
                .await
                .map_err(|_| NodeError::Connect)?;
            // One extra round trip per connection, after which every reply
            // carries the epoch. A node that doesn't know MRC.HELLO just
            // returns an error, and this connection stays in plain mode.
            let piggyback = match client.call(&["MRC.HELLO"]).await {
                Ok(Frame::Integer(epoch)) => {
                    router.hint(epoch.max(0) as u64);
                    true
                }
                Ok(_) => false,
                Err(_) => return Err(NodeError::Connect),
            };
            self.nodes
                .insert(node.to_string(), NodeConn { client, piggyback });
        }
        let conn = self.nodes.get_mut(node).unwrap();
        let piggyback = conn.piggyback;
        match conn.client.call(args).await {
            Ok(frame) if piggyback => unwrap_piggyback(frame, router).inspect_err(|_| {
                self.nodes.remove(node);
            }),
            Ok(frame) => Ok(frame),
            Err(_) => {
                self.nodes.remove(node);
                Err(NodeError::Broken)
            }
        }
    }
}

/// Split `[epoch, reply]` from a piggyback connection: report the epoch and
/// return the reply.
///
/// This is only called on a connection where *this router* sent `MRC.HELLO`
/// and the node answered with its epoch, so every reply on it is wrapped. A
/// reply of any other shape is therefore a protocol violation, and saying so
/// is better than guessing: there is no need to tell a wrapper apart from a
/// real reply by shape, and no risk of mistaking one for the other.
///
/// (For the record, no reply in this protocol is a two-element array
/// starting with an integer: `LRANGE` returns bulk strings, `MRC.INFO` has
/// four elements, and everything else is a scalar. So even guessing would
/// work today — but it would quietly break the moment a command returned
/// `[count, something]`.)
fn unwrap_piggyback(frame: Frame, router: &Router) -> Result<Frame, NodeError> {
    let Frame::Array(items) = &frame else {
        return Err(NodeError::Protocol);
    };
    let [Frame::Integer(epoch), reply] = items.as_slice() else {
        return Err(NodeError::Protocol);
    };
    router.hint((*epoch).max(0) as u64);
    Ok(reply.clone())
}

/// What a node said about a key it would not serve.
#[derive(Debug, PartialEq)]
enum Deferred {
    /// `-MOVED <epoch> <addr>`: ask `addr` instead.
    Moved { epoch: u64, addr: String },
    /// `-MRC-REFUSED <epoch> <reason>`: nobody serves it yet.
    Refused { epoch: u64 },
}

/// Read a `MOVED` or `MRC-REFUSED` reply. `None` for a real answer: a value,
/// or an error meant for the client such as `WRONGTYPE`.
fn deferred(f: &Frame) -> Option<Deferred> {
    let Frame::Error(e) = f else { return None };
    if let Some(rest) = e.strip_prefix(MOVED) {
        let mut parts = rest.split_whitespace();
        let epoch = parts.next()?.parse().ok()?;
        let addr = parts.next()?.to_string();
        return Some(Deferred::Moved { epoch, addr });
    }
    let rest = e.strip_prefix(REFUSED)?;
    Some(Deferred::Refused {
        epoch: rest.split_whitespace().next()?.parse().ok()?,
    })
}

impl Router {
    pub fn new(cfg: RouterConfig) -> Arc<Router> {
        Arc::new(Router {
            cfg,
            ring: RwLock::new(Arc::new(Ring::empty())),
            fetching: tokio::sync::Mutex::new(None),
            frozen: false.into(),
            wanted: AtomicU64::new(0),
            wake: tokio::sync::Notify::new(),
            fetches: AtomicU64::new(0),
        })
    }

    pub fn ring(&self) -> Arc<Ring> {
        Arc::clone(&self.ring.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Test hook: stop learning new rings (as if this router were paused
    /// between learning and using one). Requests are still forwarded.
    pub fn set_stale(&self, stale: bool) {
        self.frozen.store(stale, Ordering::SeqCst);
    }

    /// How many rings this router has fetched from the coordinator.
    pub fn fetches(&self) -> u64 {
        self.fetches.load(Ordering::SeqCst)
    }

    /// A node told us it is at `epoch`. If that is newer than our ring, ask
    /// the background task to refetch. Never blocks and never waits for the
    /// coordinator, so it is safe to call on the request path.
    pub fn hint(&self, epoch: u64) {
        if epoch <= self.ring().epoch {
            return;
        }
        if self.wanted.fetch_max(epoch, Ordering::SeqCst) < epoch {
            self.wake.notify_one();
        }
    }

    /// Start the background task: it refetches when [`Router::hint`] asks,
    /// and polls every `poll` regardless.
    pub fn start_polling(self: &Arc<Self>) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let want = me.wanted.load(Ordering::SeqCst).max(1);
                me.refresh(want.max(me.ring().epoch + 1)).await;
                // Whichever comes first: a hint, or the next poll.
                let _ = tokio::time::timeout(me.cfg.poll, me.wake.notified()).await;
            }
        });
    }

    /// Fetch the ring from the coordinator unless we already have epoch
    /// `want` or newer.
    async fn refresh(&self, want: u64) {
        if self.frozen.load(Ordering::SeqCst) {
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
        self.fetches.fetch_add(1, Ordering::SeqCst);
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

    /// Run one keyed command on the key's owner, following redirects and
    /// retrying until it isn't deferred.
    ///
    /// `target` is where to ask: normally the owner under our own ring, but
    /// the address from a `MOVED` once we have been redirected. Each loop
    /// either returns a real answer, follows a redirect (no wait), or waits
    /// and tries again.
    async fn forward(&self, s: &mut Session, key: &[u8], args: &[Bytes]) -> Frame {
        let started = Instant::now();
        let mut backoff = Duration::from_millis(1);
        let mut target: Option<String> = None;
        let mut hops = 0usize;
        let mut broken = 0usize;
        loop {
            let ring = self.ring();
            let node = match &target {
                Some(addr) => Some(addr.clone()),
                None => ring.owner(key).map(str::to_string),
            };
            let wait = match node {
                // We have no ring at all yet: the coordinator is the only
                // place to get one.
                None => {
                    self.refresh(ring.epoch + 1).await;
                    true
                }
                Some(node) => match s.call(self, &node, args).await {
                    Ok(reply) => match deferred(&reply) {
                        // A real answer (a value, or an error for the client).
                        None => return reply,
                        // The node named the owner: go straight there. The
                        // epoch came with it, so the background task is
                        // already refetching; this request needn't wait.
                        Some(Deferred::Moved { epoch, addr }) => {
                            self.hint(epoch);
                            hops += 1;
                            if addr == node || hops > MAX_HOPS {
                                // Pointed at itself, or a long chain of
                                // behind nodes: fall back to the ring.
                                tracing::debug!("{hops} redirects ending at {addr}; refetching");
                                target = None;
                                hops = 0;
                                self.refresh(epoch.max(ring.epoch + 1)).await;
                                self.ring().epoch == ring.epoch
                            } else {
                                target = Some(addr);
                                false
                            }
                        }
                        // Nobody serves this key right now (it is mid-move),
                        // or the node has no ring. Nothing to redirect to:
                        // report the epoch and try again shortly.
                        Some(Deferred::Refused { epoch }) => {
                            self.hint(epoch);
                            // Go back to our own ring: a node we reached by
                            // redirect may no longer be the right guess.
                            target = None;
                            hops = 0;
                            true
                        }
                    },
                    Err(NodeError::Connect) => {
                        // Unreachable: perhaps removed and shut down. Catch
                        // up; nothing ran, so retrying is safe.
                        target = None;
                        hops = 0;
                        self.refresh(ring.epoch + 1).await;
                        true
                    }
                    Err(NodeError::Protocol) => {
                        return Frame::error(format!(
                            "ERR node {node} sent an unreadable reply; the command may or may not have run"
                        ));
                    }
                    Err(NodeError::Broken) => {
                        // A read changes nothing, so running it twice is the
                        // same as running it once: safe to retry. A few quick
                        // attempts ride out a dropped connection to a node
                        // that is otherwise fine. It is deliberately bounded:
                        // retrying a read forever would turn a prompt error
                        // into a minute of silence, which is worse for the
                        // only case that gets here (a node that is really
                        // gone, which the failure model excludes anyway).
                        broken += 1;
                        if command::is_read_only(args) && broken <= MAX_BROKEN_RETRIES {
                            self.refresh(ring.epoch + 1).await;
                            target = None;
                            hops = 0;
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_millis(50));
                            continue;
                        }
                        // For a write: nodes don't crash, so a connection
                        // breaks only when a node is shut down, and that
                        // happens only after its removal finished. From its
                        // freeze on, a node being removed refuses every key;
                        // before that it answered each request as soon as it
                        // ran it (and we send one at a time). So if the node
                        // is no longer a member, this request got no reply
                        // because it never ran: retrying is safe. If it is
                        // still a member we cannot tell, and say so rather
                        // than risk applying it twice.
                        self.refresh(ring.epoch + 1).await;
                        if self.ring().contains(&node) {
                            return Frame::error(format!(
                                "ERR lost the connection to node {node}; the command may or may not have run"
                            ));
                        }
                        tracing::info!("{node} was removed and shut down; retrying elsewhere");
                        target = None;
                        hops = 0;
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
            // `[epoch, rings fetched from the coordinator, members]`. The
            // fetch count is the point: it shows redirects and piggybacked
            // epochs keeping the coordinator off the request path.
            Req::Internal if args[0].eq_ignore_ascii_case(b"MRC.STATS") => {
                let ring = self.ring();
                Frame::Array(vec![
                    Frame::Integer(ring.epoch as i64),
                    Frame::Integer(self.fetches() as i64),
                    Frame::Integer(ring.members.len() as i64),
                ])
            }
            _ => command::unknown_command(&args),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_redirects_and_refusals() {
        assert_eq!(
            deferred(&Frame::error("MOVED 7 127.0.0.1:7003")),
            Some(Deferred::Moved {
                epoch: 7,
                addr: "127.0.0.1:7003".into()
            })
        );
        assert_eq!(
            deferred(&Frame::error("MRC-REFUSED 4 migrating")),
            Some(Deferred::Refused { epoch: 4 })
        );
        assert_eq!(
            deferred(&Frame::error("MRC-REFUSED 0 no-ring")),
            Some(Deferred::Refused { epoch: 0 })
        );
        // Real answers, including errors that belong to the client.
        assert_eq!(deferred(&Frame::error("WRONGTYPE Operation")), None);
        assert_eq!(
            deferred(&Frame::error("ERR wrong number of arguments")),
            None
        );
        assert_eq!(deferred(&Frame::Simple("OK".into())), None);
        assert_eq!(deferred(&Frame::Integer(1)), None);
        // Malformed redirects are not treated as redirects.
        assert_eq!(deferred(&Frame::error("MOVED")), None);
        assert_eq!(deferred(&Frame::error("MOVED 7")), None);
        assert_eq!(deferred(&Frame::error("MOVED x 1.2.3.4:1")), None);
        assert_eq!(deferred(&Frame::error("MRC-REFUSED")), None);
        assert_eq!(deferred(&Frame::error("MRC-REFUSED x migrating")), None);
    }

    #[tokio::test]
    async fn hint_only_asks_for_newer_epochs() {
        let r = Router::new(RouterConfig::new("127.0.0.1:1"));
        // No ring yet (epoch 0), so epoch 0 is not news but 3 is.
        r.hint(0);
        assert_eq!(r.wanted.load(Ordering::SeqCst), 0);
        r.hint(3);
        assert_eq!(r.wanted.load(Ordering::SeqCst), 3);
        r.hint(2);
        assert_eq!(r.wanted.load(Ordering::SeqCst), 3, "never goes backwards");
        assert_eq!(r.fetches(), 0, "hint must not fetch by itself");
    }

    #[tokio::test]
    async fn unwraps_piggybacked_replies() {
        let r = Router::new(RouterConfig::new("127.0.0.1:1"));
        let wrap = |inner: Frame| Frame::Array(vec![Frame::Integer(5), inner]);
        // Every reply shape survives the round trip, including the awkward
        // ones: an array inside the wrapper, an error, and nil.
        for inner in [
            Frame::ok(),
            Frame::Integer(3),
            Frame::Null,
            Frame::Array(vec![]),
            Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"a"))]),
            Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value"),
            Frame::error("MOVED 5 127.0.0.1:7002"),
        ] {
            assert_eq!(unwrap_piggyback(wrap(inner.clone()), &r), Ok(inner));
        }
        assert_eq!(r.wanted.load(Ordering::SeqCst), 5, "the epoch was noticed");
        // On a piggyback connection an unwrapped reply is a protocol fault,
        // not something to guess at.
        for bad in [
            Frame::Integer(2),
            Frame::ok(),
            Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"a"))]),
            Frame::Array(vec![
                Frame::Integer(1),
                Frame::Integer(2),
                Frame::Integer(3),
            ]),
        ] {
            assert_eq!(unwrap_piggyback(bad, &r), Err(NodeError::Protocol));
        }
    }
}
