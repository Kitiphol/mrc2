//! A storage node: Micro-Redis plus an ownership check and the internal
//! commands that move keys between nodes.
//!
//! # What a node knows
//!
//! * `current`: the ring it serves under (epoch 0, empty, until the
//!   coordinator installs the first one).
//! * `pending`: while a membership change is in progress, the ring the
//!   cluster is moving to.
//!
//! # The ownership rule
//!
//! A node runs a command on key `k` only if
//!
//! ```text
//! owner(current, k) == me   and   (no pending ring, or owner(pending, k) == me)
//! ```
//!
//! and it checks this in the same critical section that runs the command.
//! It never trusts the router's idea of the ring. Otherwise it changes
//! nothing and answers one of:
//!
//! * `-MOVED <epoch> <addr>`: I don't own `k`; under my ring `<addr>` does.
//!   The sender can go straight there, with no detour via the coordinator.
//!   (Same meaning as Redis Cluster's `MOVED`, with an epoch in place of a
//!   slot number.)
//! * `-MRC-REFUSED <epoch> migrating`: `k` is in flight, so nobody serves it
//!   right now and there is no address worth sending anyone to. Wait and ask
//!   again. This covers both sides of a move: `k` is mine and leaving, and
//!   `k` is not mine but my two rings disagree about whose it is (its old
//!   owner has it frozen, and its new owner holds the copy but will not
//!   serve it until the change is installed).
//! * `-MRC-REFUSED <epoch> no-ring`: I have no ring, so I can't name anyone.
//!
//! # Epoch piggyback
//!
//! A client that sends `MRC.HELLO` once gets `:<epoch>` back, and from then
//! on **every** reply on that connection is `[<epoch>, <reply>]`: the node's
//! epoch beside the answer. Routers use it to notice a membership change
//! from ordinary traffic, without waiting for a poll or being refused.
//! Connections that never send `MRC.HELLO` (`redis-cli`, say) see plain
//! replies, so a node stays easy to inspect by hand.
//!
//! # Internal commands (sent by the coordinator, or by another node)
//!
//! * `MRC.FREEZE <me> <ring...>`: a change to `<ring>` begins. Set it as
//!   `pending`, which at once stops serving every key that is about to leave
//!   (the "freeze"). Then copy those keys, chunk by chunk, to their new
//!   owners with `MRC.IMPORT`, and reply with how many were copied.
//! * `MRC.IMPORT <epoch> <key> S <value> | <key> L <n> <items...> ...`:
//!   store copies of keys that are about to arrive. The node doesn't serve
//!   them yet, because under its current ring it doesn't own them.
//! * `MRC.INSTALL <me> <ring...>`: the change is complete; serve under
//!   `<ring>` from now on, then delete the keys that left.
//! * `MRC.INFO`: `[me, epoch, pending epoch, key count]`.

use crate::client::Client;
use crate::command::{self, Req};
use crate::resp::{Frame, parse_i64};
use crate::ring::Ring;
use crate::server::Handler;
use crate::store::{Key, Store, Value};
use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// Error code for "nobody serves this key right now; ask again".
pub const REFUSED: &str = "MRC-REFUSED";

/// Error code for "I don't own this key; `<addr>` does".
pub const MOVED: &str = "MOVED";

#[derive(Clone, Debug)]
pub struct NodeConfig {
    /// Serve every key, with no ring: a plain single Micro-Redis (used as the
    /// baseline for the router-overhead experiment).
    pub standalone: bool,
    /// Keys per `MRC.IMPORT` message while migrating.
    pub chunk_keys: usize,
    /// Pause between chunks (0 normally; tests use it to widen the
    /// migration window, and experiments to model a slow network).
    pub chunk_pause: Duration,
}

impl Default for NodeConfig {
    fn default() -> Self {
        NodeConfig {
            standalone: false,
            chunk_keys: 512,
            chunk_pause: Duration::ZERO,
        }
    }
}

pub struct Node {
    cfg: NodeConfig,
    state: Mutex<State>,
}

struct State {
    store: Store,
    /// My address, as the ring names me. Learned from the coordinator.
    me: Option<String>,
    current: Arc<Ring>,
    pending: Option<Arc<Ring>>,
}

#[derive(Debug, PartialEq)]
enum Refusal {
    NoRing,
    NotOwner,
    Migrating,
}

impl State {
    /// The ownership rule (see the module docs), for client commands.
    fn check(&self, standalone: bool, hash: u64) -> Result<(), Refusal> {
        if standalone || cfg!(feature = "bug-trust-router") {
            return Ok(());
        }
        self.owns(hash)
    }

    /// The ownership rule itself.
    fn owns(&self, hash: u64) -> Result<(), Refusal> {
        let Some(me) = self.me.as_deref() else {
            return Err(Refusal::NoRing);
        };
        if self.current.owner_of_hash(hash) != Some(me) {
            return Err(if self.current.is_empty() {
                Refusal::NoRing
            } else {
                Refusal::NotOwner
            });
        }
        if cfg!(not(feature = "bug-no-freeze"))
            && let Some(p) = &self.pending
            && p.owner_of_hash(hash) != Some(me)
        {
            return Err(Refusal::Migrating);
        }
        Ok(())
    }

    /// The newest epoch this node has heard of.
    fn known_epoch(&self) -> u64 {
        self.pending
            .as_ref()
            .map_or(self.current.epoch, |p| p.epoch.max(self.current.epoch))
    }

    /// The reply for a key this node will not serve: a redirect when it can
    /// name a settled owner, otherwise "ask again".
    ///
    /// A redirect is only sent when **both** rings this node knows agree on
    /// an owner that is not itself. If they disagree, the key is in flight:
    /// its old owner has it frozen and its new owner will not serve it until
    /// the change is installed, so there is no address worth sending anyone
    /// to. Naming one anyway would bounce the sender between two nodes that
    /// both decline, and would pair the pending epoch with an address taken
    /// from the older ring. The epoch reported is therefore always the epoch
    /// of a ring under which the named address really is the owner.
    fn refusal(&self, why: Refusal, hash: u64) -> Frame {
        let epoch = self.known_epoch();
        let settled = || {
            let now = self.current.owner_of_hash(hash)?;
            let next = match &self.pending {
                Some(p) => p.owner_of_hash(hash)?,
                None => now,
            };
            (now == next && Some(now) != self.me.as_deref()).then_some(now)
        };
        match why {
            Refusal::NoRing => Frame::error(format!("{REFUSED} {epoch} no-ring")),
            Refusal::NotOwner | Refusal::Migrating => match settled() {
                Some(owner) => Frame::error(format!("{MOVED} {epoch} {owner}")),
                None => Frame::error(format!("{REFUSED} {epoch} migrating")),
            },
        }
    }

    /// Learn (or confirm) my own name.
    fn set_me(&mut self, me: &str) -> Result<(), Frame> {
        match &self.me {
            Some(m) if m != me => Err(Frame::error(format!("ERR this node is {m}, not {me}"))),
            _ => {
                self.me = Some(me.to_string());
                Ok(())
            }
        }
    }
}

/// Parse `<me> <epoch> <vnodes> <members...>`.
fn me_and_ring(args: &[Bytes]) -> Result<(String, Ring), Frame> {
    if args.len() < 4 {
        return Err(Frame::error(
            "ERR expected <me> <epoch> <vnodes> <members...>",
        ));
    }
    let me = String::from_utf8(args[1].to_vec()).map_err(|_| Frame::error("ERR bad address"))?;
    let ring = Ring::from_args(&args[2..]).map_err(|e| Frame::error(format!("ERR {e}")))?;
    Ok((me, ring))
}

impl Node {
    pub fn new(cfg: NodeConfig) -> Arc<Node> {
        Arc::new(Node {
            cfg,
            state: Mutex::new(State {
                store: Store::default(),
                me: None,
                current: Arc::new(Ring::empty()),
                pending: None,
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // A panic while holding the lock aborts the process (panic = "abort"),
        // so the lock is never poisoned in practice.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Number of keys held (tests and tools).
    pub fn key_count(&self) -> usize {
        self.lock().store.len()
    }

    /// Copies of every key held (tests).
    pub fn dump(&self) -> Vec<(Bytes, Value)> {
        let st = self.lock();
        st.store
            .keys()
            .map(|k| (k.bytes.clone(), st.store.get_value(k).unwrap().clone()))
            .collect()
    }

    pub fn epoch(&self) -> u64 {
        self.lock().current.epoch
    }

    /// One keyed data command: check ownership and run it, atomically.
    fn keyed(&self, key: Bytes, args: &[Bytes]) -> Frame {
        let key = Key::new(key);
        let mut st = self.lock();
        if let Err(why) = st.check(self.cfg.standalone, key.hash) {
            return st.refusal(why, key.hash);
        }
        st.store.execute(&key, args)
    }

    /// `EXISTS k1 k2 ...` sent straight to a node: refused unless it owns
    /// every key. (Routers split multi-key EXISTS by owner.)
    fn exists(&self, keys: Vec<Bytes>) -> Frame {
        let keys: Vec<Key> = keys.into_iter().map(Key::new).collect();
        let st = self.lock();
        for k in &keys {
            if let Err(why) = st.check(self.cfg.standalone, k.hash) {
                return st.refusal(why, k.hash);
            }
        }
        let n = keys
            .iter()
            .filter(|k| st.store.get_value(k).is_some())
            .count();
        Frame::Integer(n as i64)
    }

    async fn internal(&self, args: Vec<Bytes>) -> Frame {
        let name = args[0].to_ascii_uppercase();
        match name.as_slice() {
            b"MRC.FREEZE" => match me_and_ring(&args) {
                Ok((me, ring)) => self.freeze(&me, ring).await,
                Err(e) => e,
            },
            b"MRC.IMPORT" => self.import(&args),
            b"MRC.INSTALL" => match me_and_ring(&args) {
                Ok((me, ring)) => self.install(&me, ring).await,
                Err(e) => e,
            },
            b"MRC.KEYS" => {
                // Debugging aid: every key this node holds, served or not.
                let st = self.lock();
                Frame::Array(
                    st.store
                        .keys()
                        .map(|k| Frame::Bulk(k.bytes.clone()))
                        .collect(),
                )
            }
            b"MRC.INFO" => {
                let st = self.lock();
                Frame::Array(vec![
                    Frame::Bulk(Bytes::from(st.me.clone().unwrap_or_default())),
                    Frame::Integer(st.current.epoch as i64),
                    Frame::Integer(st.pending.as_ref().map_or(0, |p| p.epoch) as i64),
                    Frame::Integer(st.store.len() as i64),
                ])
            }
            _ => command::unknown_command(&args),
        }
    }

    /// Start a change to `next`: freeze the keys that are leaving, copy them
    /// to their new owners, reply with how many were copied.
    async fn freeze(&self, me: &str, next: Ring) -> Frame {
        let next = Arc::new(next);
        let ranges = {
            let mut st = self.lock();
            if let Err(e) = st.set_me(me) {
                return e;
            }
            if next.epoch != st.current.epoch + 1 {
                return Frame::error(format!(
                    "ERR freeze for epoch {} but this node is at epoch {}",
                    next.epoch, st.current.epoch
                ));
            }
            if let Some(p) = &st.pending {
                return Frame::error(format!(
                    "ERR a change to epoch {} is already in progress",
                    p.epoch
                ));
            }
            // From this instant, keys that are leaving are refused. Every
            // write this node acknowledged for them happened before here, so
            // it is in the store and the copy below will include it.
            st.pending = Some(Arc::clone(&next));
            st.current.ranges_leaving(&next, me)
        };

        let mut peers: HashMap<String, Client> = HashMap::new();
        let mut copied = 0usize;
        for range in ranges {
            let mut after: Option<Key> = None;
            loop {
                // Frozen keys can't change, and no new key can appear in a
                // frozen range, so copying in chunks (letting other commands
                // run in between) still copies one consistent state.
                let chunk = self
                    .lock()
                    .store
                    .scan(range, after.as_ref(), self.cfg.chunk_keys);
                let Some((last, _)) = chunk.last() else { break };
                after = Some(last.clone());
                let n = chunk.len();
                let mut by_owner: HashMap<&str, Vec<(Key, Value)>> = HashMap::new();
                for (k, v) in chunk {
                    let owner = next.owner_of_hash(k.hash).expect("next ring is not empty");
                    by_owner.entry(owner).or_default().push((k, v));
                }
                for (owner, items) in by_owner {
                    if let Err(e) = send_import(&mut peers, owner, next.epoch, items).await {
                        return Frame::error(format!("ERR copying keys to {owner} failed: {e}"));
                    }
                }
                copied += n;
                if !self.cfg.chunk_pause.is_zero() {
                    tokio::time::sleep(self.cfg.chunk_pause).await;
                }
                if n < self.cfg.chunk_keys {
                    break;
                }
            }
        }
        Frame::Integer(copied as i64)
    }

    /// Store copies of keys that are about to arrive here.
    fn import(&self, args: &[Bytes]) -> Frame {
        let parsed = match parse_import(args) {
            Ok(p) => p,
            Err(e) => return e,
        };
        let mut st = self.lock();
        if parsed.0 <= st.current.epoch {
            return Frame::error(format!(
                "ERR import for epoch {} but this node is already at epoch {}",
                parsed.0, st.current.epoch
            ));
        }
        for (key, value) in parsed.1 {
            // A key this node is serving right now must never be overwritten
            // by a copy: that would mean two nodes own it.
            if !self.cfg.standalone && st.owns(key.hash).is_ok() {
                return Frame::error(format!(
                    "ERR protocol bug: importing {:?}, which this node serves",
                    String::from_utf8_lossy(&key.bytes)
                ));
            }
            st.store.put(key, value);
        }
        Frame::ok()
    }

    /// The change to `next` is complete: switch to it, then delete the keys
    /// this node no longer owns.
    async fn install(&self, me: &str, next: Ring) -> Frame {
        let (old, next) = {
            let mut st = self.lock();
            if let Err(e) = st.set_me(me) {
                return e;
            }
            if next.epoch < st.current.epoch {
                return Frame::error(format!(
                    "ERR stale ring: epoch {} but this node is at epoch {}",
                    next.epoch, st.current.epoch
                ));
            }
            if next.epoch == st.current.epoch {
                return Frame::ok(); // already installed
            }
            let leaving = st.current.ranges_leaving(&next, me);
            let frozen_for_this = st.pending.as_ref().is_some_and(|p| p.epoch == next.epoch);
            if !leaving.is_empty() && !frozen_for_this {
                // Installing would hand keys away that were never copied.
                return Frame::error(format!(
                    "ERR protocol bug: install of epoch {} before freeze",
                    next.epoch
                ));
            }
            let old = std::mem::replace(&mut st.current, Arc::new(next));
            st.pending = None;
            (old, Arc::clone(&st.current))
        };
        // These keys are no longer served here (and no change can bring them
        // back before this command answers), so delete them a chunk at a time.
        for range in old.ranges_leaving(&next, me) {
            while self.lock().store.delete_range(range, self.cfg.chunk_keys) > 0 {}
        }
        Frame::ok()
    }
}

/// Send keys to `owner` as one `MRC.IMPORT`.
async fn send_import(
    peers: &mut HashMap<String, Client>,
    owner: &str,
    epoch: u64,
    items: Vec<(Key, Value)>,
) -> std::io::Result<()> {
    let mut args: Vec<Bytes> = vec![
        Bytes::from_static(b"MRC.IMPORT"),
        Bytes::from(epoch.to_string()),
    ];
    for (k, v) in items {
        args.push(k.bytes);
        match v {
            Value::Str(s) => {
                args.push(Bytes::from_static(b"S"));
                args.push(s);
            }
            Value::List(l) => {
                args.push(Bytes::from_static(b"L"));
                args.push(Bytes::from(l.len().to_string()));
                args.extend(l);
            }
        }
    }
    if !peers.contains_key(owner) {
        peers.insert(owner.to_string(), Client::connect(owner).await?);
    }
    let reply = peers.get_mut(owner).unwrap().call(&args).await?;
    match reply {
        Frame::Simple(s) if s == "OK" => Ok(()),
        other => Err(std::io::Error::other(format!("{other:?}"))),
    }
}

fn parse_import(args: &[Bytes]) -> Result<(u64, Vec<(Key, Value)>), Frame> {
    let bad = || Frame::error("ERR malformed MRC.IMPORT");
    let num = |b: &Bytes| parse_i64(b).filter(|n| *n >= 0).ok_or_else(bad);
    let epoch = num(args.get(1).ok_or_else(bad)?)? as u64;
    let mut out = Vec::new();
    let mut i = 2;
    while i < args.len() {
        let key = Key::new(args[i].clone());
        let kind = args.get(i + 1).ok_or_else(bad)?;
        match kind.as_ref() {
            b"S" => {
                out.push((key, Value::Str(args.get(i + 2).ok_or_else(bad)?.clone())));
                i += 3;
            }
            b"L" => {
                let n = num(args.get(i + 2).ok_or_else(bad)?)? as usize;
                let items = args.get(i + 3..i + 3 + n).ok_or_else(bad)?;
                out.push((
                    key,
                    Value::List(items.iter().cloned().collect::<VecDeque<_>>()),
                ));
                i += 3 + n;
            }
            _ => return Err(bad()),
        }
    }
    Ok((epoch, out))
}

/// Per-connection state: whether this peer asked for epoch piggyback.
#[derive(Default)]
pub struct NodeSession {
    piggyback: bool,
}

impl Handler for Node {
    type Session = NodeSession;

    fn session(&self) -> NodeSession {
        NodeSession::default()
    }

    async fn handle(&self, s: &mut NodeSession, args: Vec<Bytes>) -> Frame {
        // The handshake replies with the epoch itself, so a router learns it
        // on connect; piggyback starts with the *next* reply.
        if args[0].eq_ignore_ascii_case(b"MRC.HELLO") {
            s.piggyback = true;
            return Frame::Integer(self.epoch() as i64);
        }
        let reply = self.dispatch(args).await;
        if s.piggyback {
            // The epoch is read after the command ran, so it is never older
            // than the state the reply describes.
            return Frame::Array(vec![Frame::Integer(self.epoch() as i64), reply]);
        }
        reply
    }
}

impl Node {
    async fn dispatch(&self, args: Vec<Bytes>) -> Frame {
        let req = command::classify(&args);
        if let Some(f) = command::local_reply(&req) {
            return f;
        }
        match req {
            Req::Keyed(key) => self.keyed(key, &args),
            Req::Exists(keys) => self.exists(keys),
            Req::Internal => self.internal(args).await,
            _ => unreachable!("handled by local_reply"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(v: &[&str]) -> Vec<Bytes> {
        v.iter().map(|s| Bytes::from(s.to_string())).collect()
    }

    fn ring_args(cmd: &str, me: &str, r: &Ring) -> Vec<Bytes> {
        let mut v = a(&[cmd, me]);
        v.extend(r.to_args());
        v
    }

    async fn run(n: &Node, v: &[&str]) -> Frame {
        n.handle(&mut NodeSession::default(), a(v)).await
    }

    /// The node declined to serve this key, by either route: a redirect to
    /// the owner, or "ask again later".
    fn not_served(f: &Frame) -> bool {
        matches!(f, Frame::Error(e) if e.starts_with(REFUSED) || e.starts_with(MOVED))
    }

    /// A key owned by `who` in `r`.
    fn key_of(r: &Ring, who: &str) -> String {
        (0..)
            .map(|i| format!("k{i}"))
            .find(|k| r.owner(k.as_bytes()) == Some(who))
            .unwrap()
    }

    #[tokio::test]
    async fn refuses_everything_before_it_has_a_ring() {
        let n = Node::new(NodeConfig::default());
        let f = run(&n, &["SET", "k", "v"]).await;
        assert_eq!(f, Frame::error("MRC-REFUSED 0 no-ring"));
        assert_eq!(run(&n, &["PING"]).await, Frame::Simple("PONG".into()));
    }

    #[tokio::test]
    async fn serves_only_keys_it_owns() {
        let r = Ring::new(1, 16, ["a:1".to_string(), "b:1".to_string()]);
        let n = Node::new(NodeConfig::default());
        assert_eq!(
            n.handle(
                &mut NodeSession::default(),
                ring_args("MRC.INSTALL", "a:1", &r)
            )
            .await,
            Frame::ok()
        );
        let mine = key_of(&r, "a:1");
        let theirs = key_of(&r, "b:1");
        assert_eq!(run(&n, &["SET", &mine, "v"]).await, Frame::ok());
        // Not mine: a redirect naming the owner, not a bare refusal.
        let f = run(&n, &["SET", &theirs, "v"]).await;
        assert_eq!(f, Frame::error("MOVED 1 b:1"));
        // A refused command changes nothing.
        assert_eq!(n.key_count(), 1);
        // EXISTS over a key it doesn't own is declined as a whole.
        assert!(not_served(&run(&n, &["EXISTS", &mine, &theirs]).await));
        assert_eq!(run(&n, &["EXISTS", &mine, &mine]).await, Frame::Integer(2));
    }

    /// Between FREEZE and INSTALL, keys that are leaving are refused by the
    /// old owner, keys that stay are served as usual, and the new owner
    /// holds a copy it doesn't serve yet.
    #[tokio::test]
    async fn freeze_copy_install() {
        let target = Node::new(NodeConfig::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let taddr = listener.local_addr().unwrap().to_string();
        tokio::spawn(crate::server::serve(listener, Arc::clone(&target)));

        let src = Node::new(NodeConfig::default());
        let r1 = Ring::new(1, 32, ["src:1".to_string()]);
        let r2 = r1.with_member(&taddr);
        src.handle(
            &mut NodeSession::default(),
            ring_args("MRC.INSTALL", "src:1", &r1),
        )
        .await;
        let leaving = key_of(&r2, &taddr);
        let staying = key_of(&r2, "src:1");
        run(&src, &["RPUSH", &leaving, "a", "b"]).await;
        run(&src, &["SET", &staying, "s"]).await;

        let copied = src
            .handle(
                &mut NodeSession::default(),
                ring_args("MRC.FREEZE", "src:1", &r2),
            )
            .await;
        assert_eq!(copied, Frame::Integer(1));
        assert_eq!(
            run(&src, &["RPUSH", &leaving, "c"]).await,
            Frame::error("MRC-REFUSED 2 migrating")
        );
        assert_eq!(
            run(&src, &["GET", &staying]).await,
            Frame::Bulk(Bytes::from("s"))
        );
        // The target has the copy but, still without a ring, refuses it.
        // It cannot redirect: with no ring it can't name an owner.
        assert_eq!(target.key_count(), 1);
        assert_eq!(
            run(&target, &["LLEN", &leaving]).await,
            Frame::error("MRC-REFUSED 0 no-ring")
        );

        // Commit: the target first, then the source.
        assert_eq!(
            target
                .handle(
                    &mut NodeSession::default(),
                    ring_args("MRC.INSTALL", &taddr, &r2)
                )
                .await,
            Frame::ok()
        );
        assert_eq!(
            src.handle(
                &mut NodeSession::default(),
                ring_args("MRC.INSTALL", "src:1", &r2)
            )
            .await,
            Frame::ok()
        );
        assert_eq!(
            run(&target, &["LRANGE", &leaving, "0", "-1"]).await,
            Frame::Array(vec![
                Frame::Bulk(Bytes::from("a")),
                Frame::Bulk(Bytes::from("b"))
            ])
        );
        assert_eq!(src.key_count(), 1, "the source deletes what it handed over");
        // Now that it has installed, the old owner redirects to the new one.
        assert_eq!(
            run(&src, &["LLEN", &leaving]).await,
            Frame::error(format!("MOVED 2 {taddr}"))
        );
    }

    #[tokio::test]
    async fn install_before_freeze_is_refused() {
        let n = Node::new(NodeConfig::default());
        let r1 = Ring::new(1, 8, ["a:1".to_string()]);
        let r2 = r1.with_member("b:1");
        n.handle(
            &mut NodeSession::default(),
            ring_args("MRC.INSTALL", "a:1", &r1),
        )
        .await;
        let f = n
            .handle(
                &mut NodeSession::default(),
                ring_args("MRC.INSTALL", "a:1", &r2),
            )
            .await;
        assert!(matches!(f, Frame::Error(e) if e.contains("before freeze")));
        // A stale install is refused; a repeated one is harmless.
        assert!(matches!(
            n.handle(
                &mut NodeSession::default(),
                ring_args("MRC.INSTALL", "a:1", &Ring::new(0, 8, ["a:1".to_string()]))
            )
            .await,
            Frame::Error(_)
        ));
        assert_eq!(
            n.handle(
                &mut NodeSession::default(),
                ring_args("MRC.INSTALL", "a:1", &r1)
            )
            .await,
            Frame::ok()
        );
    }

    #[tokio::test]
    async fn import_never_overwrites_a_served_key() {
        let n = Node::new(NodeConfig::default());
        let r = Ring::new(1, 8, ["a:1".to_string()]);
        n.handle(
            &mut NodeSession::default(),
            ring_args("MRC.INSTALL", "a:1", &r),
        )
        .await;
        let f = run(&n, &["MRC.IMPORT", "2", "k", "S", "v"]).await;
        assert!(matches!(f, Frame::Error(e) if e.contains("protocol bug")));
        let f = run(&n, &["MRC.IMPORT", "1", "k", "S", "v"]).await;
        assert!(matches!(f, Frame::Error(e) if e.contains("already at epoch")));
    }

    #[test]
    fn import_parsing() {
        let (e, items) = parse_import(&a(&[
            "MRC.IMPORT",
            "3",
            "s",
            "S",
            "v",
            "l",
            "L",
            "2",
            "x",
            "y",
        ]))
        .unwrap();
        assert_eq!(e, 3);
        assert_eq!(items[0].1, Value::Str(Bytes::from("v")));
        assert_eq!(
            items[1].1,
            Value::List([Bytes::from("x"), Bytes::from("y")].into_iter().collect())
        );
        assert!(parse_import(&a(&["MRC.IMPORT", "3", "l", "L", "5", "x"])).is_err());
        assert!(parse_import(&a(&["MRC.IMPORT", "3", "k", "Q", "v"])).is_err());
    }
}
