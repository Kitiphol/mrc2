//! Micro-Redis Cluster: Micro-Redis sharded over a consistent-hash ring.
//!
//! * [`ring`]: the ring (xxh3 positions, Dynamo-style virtual nodes)
//! * [`store`]: one node's key space, ordered by ring position
//! * [`node`]: a storage node, with the ownership check and migration commands
//! * [`coordinator`]: the authoritative ring and membership changes
//! * [`router`]: forwards client commands; catches up when refused
//! * [`command`], [`server`], [`client`], [`resp`], [`args`]: plumbing

pub mod args;
pub mod client;
pub mod command;
pub mod coordinator;
pub mod node;
pub mod resp;
pub mod ring;
pub mod router;
pub mod server;
pub mod store;
