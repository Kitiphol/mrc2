//! The coordinator: keeps the authoritative ring and runs membership
//! changes, one at a time.
//!
//! A change from ring `R` (epoch `e`) to ring `R'` (epoch `e+1`):
//!
//! 1. **Freeze and copy.** Send `MRC.FREEZE R'` to every member of `R`, in
//!    parallel, and wait for all of them. Each one stops serving the keys it
//!    is about to lose and copies them to their owners in `R'`.
//! 2. **Install.** Only when every copy is done, send `MRC.INSTALL R'` to
//!    every node of `R` and `R'` (a removed node too), and wait for all.
//! 3. **Publish.** From now on, routers asking for the ring get `R'`.
//!
//! `add-node` and `remove-node` answer after step 3.
//!
//! Commands: `MRC.RING`, `MRC.ADD <addr>`, `MRC.REMOVE <addr>`,
//! `MRC.STATUS`, `PING`.

use crate::client::call_once;
use crate::command::unknown_command;
use crate::resp::Frame;
use crate::ring::Ring;
use crate::server::Handler;
use bytes::Bytes;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

pub struct Coordinator {
    ring: RwLock<Arc<Ring>>,
    /// Held for the whole of a change: changes queue up behind each other.
    changing: tokio::sync::Mutex<()>,
    progress: Mutex<Option<Progress>>,
}

struct Progress {
    what: String,
    phase: &'static str,
    started: Instant,
}

/// Outcome of one change.
#[derive(Debug)]
pub struct Changed {
    pub ring: Arc<Ring>,
    pub copied: u64,
    pub took: Duration,
}

impl Coordinator {
    /// A coordinator whose ring (epoch 1) has `members`. Call [`install_initial`]
    /// before serving clients.
    pub fn new(vnodes: u32, members: Vec<String>) -> Arc<Coordinator> {
        Arc::new(Coordinator {
            ring: RwLock::new(Arc::new(Ring::new(1, vnodes, members))),
            changing: tokio::sync::Mutex::new(()),
            progress: Mutex::new(None),
        })
    }

    pub fn ring(&self) -> Arc<Ring> {
        Arc::clone(&self.ring.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Install the first ring on the initial nodes, waiting up to `wait` for
    /// each to start answering.
    pub async fn install_initial(&self, wait: Duration) -> Result<(), String> {
        let ring = self.ring();
        let deadline = Instant::now() + wait;
        for m in &ring.members {
            loop {
                match call_once(m, &ring_cmd("MRC.INSTALL", m, &ring)).await {
                    Ok(Frame::Simple(_)) => break,
                    Ok(other) => return Err(format!("{m} refused the first ring: {other:?}")),
                    Err(e) if Instant::now() < deadline => {
                        tracing::info!("waiting for {m}: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(e) => return Err(format!("{m} is not answering: {e}")),
                }
            }
        }
        tracing::info!("installed {:?}", ring);
        Ok(())
    }

    fn set_progress(&self, p: Option<Progress>) {
        *self.progress.lock().unwrap_or_else(|e| e.into_inner()) = p;
    }

    fn set_phase(&self, phase: &'static str) {
        if let Some(p) = self
            .progress
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            p.phase = phase;
        }
    }

    pub async fn add_node(&self, addr: &str) -> Result<Changed, String> {
        let _one_at_a_time = self.changing.lock().await;
        let old = self.ring();
        if old.contains(addr) {
            return Err(format!("{addr} is already a member"));
        }
        // The node must be reachable and hold no keys. What its epoch says
        // does not matter: a node that was drained and removed is a fine
        // candidate to add back, and the install below hands it the current
        // ring. What must not be absorbed is a node that still holds data,
        // because those keys would either be unreachable (no node owns them
        // under the new ring) or shadow keys of the same name elsewhere.
        match call_once(addr, &["MRC.INFO"]).await {
            Ok(Frame::Array(info)) => {
                let int = |i: usize| match info.get(i) {
                    Some(Frame::Integer(n)) => *n,
                    _ => -1,
                };
                match (int(3), int(2)) {
                    (0, 0) => {}
                    (keys, _) if keys != 0 => {
                        return Err(format!(
                            "{addr} already holds {keys} keys, so it cannot be added; \
                             add a node that holds none"
                        ));
                    }
                    (_, pending) => {
                        return Err(format!(
                            "{addr} is in the middle of a change to epoch {pending}; \
                             try again once it has finished"
                        ));
                    }
                }
            }
            Ok(other) => return Err(format!("{addr} answered MRC.INFO with {other:?}")),
            Err(e) => return Err(format!("cannot reach {addr}: {e}")),
        }
        let next = old.with_member(addr);
        self.change(format!("add-node {addr}"), old, next).await
    }

    pub async fn remove_node(&self, addr: &str) -> Result<Changed, String> {
        let _one_at_a_time = self.changing.lock().await;
        let old = self.ring();
        if !old.contains(addr) {
            return Err(format!("{addr} is not a member"));
        }
        if old.members.len() == 1 {
            return Err(format!("{addr} is the last node; it can't be removed"));
        }
        let next = old.without_member(addr);
        self.change(format!("remove-node {addr}"), old, next).await
    }

    async fn change(&self, what: String, old: Arc<Ring>, next: Ring) -> Result<Changed, String> {
        let started = Instant::now();
        let next = Arc::new(next);
        tracing::info!("{what}: epoch {} -> {}", old.epoch, next.epoch);
        self.set_progress(Some(Progress {
            what: what.clone(),
            phase: "freezing and copying",
            started,
        }));
        let result = self.run_change(&old, &next).await;
        self.set_progress(None);
        match result {
            Ok(copied) => {
                let took = started.elapsed();
                tracing::info!("{what}: done, {copied} keys copied in {took:?}");
                Ok(Changed {
                    ring: next,
                    copied,
                    took,
                })
            }
            Err(e) => {
                // With no crashes and a reliable network this means a bug.
                // The change is not published; nodes may be left frozen.
                tracing::error!("{what} failed: {e}");
                Err(e)
            }
        }
    }

    async fn run_change(&self, old: &Arc<Ring>, next: &Arc<Ring>) -> Result<u64, String> {
        // 1. Freeze and copy, on every old member at once.
        let replies = broadcast(&old.members, "MRC.FREEZE", next).await;
        let mut copied = 0u64;
        for (m, r) in replies {
            match r {
                Ok(Frame::Integer(n)) => copied += n as u64,
                Ok(other) => return Err(format!("{m} failed to freeze: {other:?}")),
                Err(e) => return Err(format!("{m} failed to freeze: {e}")),
            }
        }
        // 2. Install, only after every copy has finished.
        self.set_phase("installing the new ring");
        let mut everyone: Vec<String> = next.members.clone();
        everyone.extend(old.members.iter().filter(|m| !next.contains(m)).cloned());
        for (m, r) in broadcast(&everyone, "MRC.INSTALL", next).await {
            match r {
                Ok(Frame::Simple(_)) => {}
                Ok(other) => return Err(format!("{m} failed to install: {other:?}")),
                Err(e) => return Err(format!("{m} failed to install: {e}")),
            }
        }
        // 3. Publish.
        *self.ring.write().unwrap_or_else(|e| e.into_inner()) = Arc::clone(next);
        Ok(copied)
    }

    pub async fn status(&self) -> String {
        let ring = self.ring();
        let mut s = format!("epoch: {}\nvnodes per node: {}\n", ring.epoch, ring.vnodes);
        let change = match self
            .progress
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            None => "none".to_string(),
            Some(p) => format!(
                "{}: {} ({} ms so far)",
                p.what,
                p.phase,
                p.started.elapsed().as_millis()
            ),
        };
        s.push_str(&format!(
            "change in progress: {change}\nnodes: {}\n",
            ring.members.len()
        ));
        let mut total = 0i64;
        for m in &ring.members {
            match call_once(m, &["MRC.INFO"]).await {
                Ok(Frame::Array(info)) => {
                    let int = |i: usize| match info.get(i) {
                        Some(Frame::Integer(n)) => *n,
                        _ => -1,
                    };
                    total += int(3);
                    let pending = if int(2) > 0 {
                        format!("  (moving to epoch {})", int(2))
                    } else {
                        String::new()
                    };
                    s.push_str(&format!(
                        "  {m:<24} keys {:>8}   epoch {}{pending}\n",
                        int(3),
                        int(1)
                    ));
                }
                other => s.push_str(&format!("  {m:<24} unreachable: {other:?}\n")),
            }
        }
        s.push_str(&format!("total keys: {total}\n"));
        s
    }
}

fn ring_cmd(cmd: &str, me: &str, ring: &Ring) -> Vec<Bytes> {
    let mut v = vec![Bytes::from(cmd.to_string()), Bytes::from(me.to_string())];
    v.extend(ring.to_args());
    v
}

/// Send `<cmd> <member> <ring>` to every member at once; replies in order.
async fn broadcast(
    members: &[String],
    cmd: &str,
    ring: &Arc<Ring>,
) -> Vec<(String, std::io::Result<Frame>)> {
    let mut set = JoinSet::new();
    for (i, m) in members.iter().enumerate() {
        let (m, args) = (m.clone(), ring_cmd(cmd, m, ring));
        set.spawn(async move { (i, m.clone(), call_once(&m, &args).await) });
    }
    let mut out: Vec<_> = set.join_all().await;
    out.sort_by_key(|(i, _, _)| *i);
    out.into_iter().map(|(_, m, r)| (m, r)).collect()
}

impl Handler for Coordinator {
    type Session = ();

    fn session(&self) {}

    async fn handle(&self, _: &mut (), args: Vec<Bytes>) -> Frame {
        let name = args[0].to_ascii_uppercase();
        let addr = || args.get(1).map(|a| String::from_utf8_lossy(a).to_string());
        match (name.as_slice(), args.len()) {
            (b"PING", 1) => Frame::Simple("PONG".into()),
            (b"MRC.RING", 1) => {
                Frame::Array(self.ring().to_args().into_iter().map(Frame::Bulk).collect())
            }
            (b"MRC.STATUS", 1) => Frame::Bulk(Bytes::from(self.status().await)),
            (b"MRC.ADD", 2) | (b"MRC.REMOVE", 2) => {
                let addr = addr().unwrap();
                let r = if name.as_slice() == b"MRC.ADD" {
                    self.add_node(&addr).await
                } else {
                    self.remove_node(&addr).await
                };
                match r {
                    Ok(c) => Frame::Simple(format!(
                        "OK epoch {}, {} nodes, {} keys copied in {} ms",
                        c.ring.epoch,
                        c.ring.members.len(),
                        c.copied,
                        c.took.as_millis()
                    )),
                    Err(e) => Frame::error(format!("ERR {e}")),
                }
            }
            _ => unknown_command(&args),
        }
    }
}
