//! One node's key space: strings and lists, ordered by ring position.
//!
//! Keys are stored in a `BTreeMap` ordered by `(xxh3(key), key)`. A node can
//! then find every key in a range of the ring with one range scan, which is
//! what a migration needs, instead of hashing every key it holds.
//!
//! The data commands follow Redis (and Mini 2): same replies, same errors.

use crate::resp::{Frame, parse_i64};
use crate::ring::{Range, key_hash};
use bytes::Bytes;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;

/// A stored value. A list is never empty: like Redis, a key whose list
/// becomes empty is deleted (no command here can empty one, though).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Str(Bytes),
    List(VecDeque<Bytes>),
}

/// A key together with its ring position, ordered by position first.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub hash: u64,
    pub bytes: Bytes,
}

impl Key {
    pub fn new(bytes: Bytes) -> Key {
        Key {
            hash: key_hash(&bytes),
            bytes,
        }
    }
}

#[derive(Default)]
pub struct Store {
    map: BTreeMap<Key, Value>,
}

pub fn wrongtype() -> Frame {
    Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

pub fn not_an_integer() -> Frame {
    Frame::error("ERR value is not an integer or out of range")
}

pub fn wrong_arity(cmd: &str) -> Frame {
    Frame::error(format!(
        "ERR wrong number of arguments for '{}' command",
        cmd.to_ascii_lowercase()
    ))
}

fn int_arg(b: &[u8]) -> Result<i64, Frame> {
    parse_i64(b).ok_or_else(not_an_integer)
}

impl Store {
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn get_value(&self, key: &Key) -> Option<&Value> {
        self.map.get(key)
    }

    /// Insert or replace a whole value (used when importing migrated keys).
    pub fn put(&mut self, key: Key, value: Value) {
        self.map.insert(key, value);
    }

    /// Up to `max` keys with positions in `range`, in ring order, starting
    /// just after `after` (or at the start of the range), with copies of
    /// their values.
    pub fn scan(&self, range: Range, after: Option<&Key>, max: usize) -> Vec<(Key, Value)> {
        let start = match after {
            Some(k) => Bound::Excluded(k.clone()),
            None => Bound::Included(Key {
                hash: range.lo,
                bytes: Bytes::new(),
            }),
        };
        let end = if range.hi == u64::MAX {
            Bound::Unbounded
        } else {
            Bound::Excluded(Key {
                hash: range.hi + 1,
                bytes: Bytes::new(),
            })
        };
        self.map
            .range((start, end))
            .take(max)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// Delete up to `max` keys with positions in `range`; returns how many.
    pub fn delete_range(&mut self, range: Range, max: usize) -> usize {
        let doomed: Vec<Key> = self
            .scan(range, None, max)
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        for k in &doomed {
            self.map.remove(k);
        }
        doomed.len()
    }

    /// Every key, in ring order (tests and tools).
    pub fn keys(&self) -> impl Iterator<Item = &Key> {
        self.map.keys()
    }

    /// Run one data command whose key (`args[1]`) is `key`. The caller has
    /// already checked the command name and arity (see `command::classify`).
    pub fn execute(&mut self, key: &Key, args: &[Bytes]) -> Frame {
        let name = args[0].to_ascii_uppercase();
        match name.as_slice() {
            b"GET" => match self.map.get(key) {
                None => Frame::Null,
                Some(Value::Str(s)) => Frame::Bulk(s.clone()),
                Some(Value::List(_)) => wrongtype(),
            },
            b"SET" => {
                if args.len() != 3 {
                    return Frame::error("ERR syntax error");
                }
                self.map.insert(key.clone(), Value::Str(args[2].clone()));
                Frame::ok()
            }
            b"EXISTS" => Frame::Integer(self.map.contains_key(key) as i64),
            b"LPUSH" | b"RPUSH" => {
                let list = match self
                    .map
                    .entry(key.clone())
                    .or_insert_with(|| Value::List(VecDeque::new()))
                {
                    Value::List(l) => l,
                    Value::Str(_) => return wrongtype(),
                };
                for v in &args[2..] {
                    if name.as_slice() == b"LPUSH" {
                        list.push_front(v.clone());
                    } else {
                        list.push_back(v.clone());
                    }
                }
                Frame::Integer(list.len() as i64)
            }
            b"LLEN" => match self.map.get(key) {
                None => Frame::Integer(0),
                Some(Value::List(l)) => Frame::Integer(l.len() as i64),
                Some(Value::Str(_)) => wrongtype(),
            },
            b"LRANGE" => {
                let (start, stop) = match (int_arg(&args[2]), int_arg(&args[3])) {
                    (Ok(a), Ok(b)) => (a, b),
                    (Err(e), _) | (_, Err(e)) => return e,
                };
                match self.map.get(key) {
                    None => Frame::Array(vec![]),
                    Some(Value::Str(_)) => wrongtype(),
                    Some(Value::List(l)) => match range(l.len(), start, stop) {
                        None => Frame::Array(vec![]),
                        Some((s, e)) => {
                            Frame::Array(l.range(s..=e).cloned().map(Frame::Bulk).collect())
                        }
                    },
                }
            }
            _ => Frame::error(format!(
                "ERR unknown command '{}'",
                String::from_utf8_lossy(&args[0])
            )),
        }
    }
}

/// Redis-style start/stop (negative counts from the end), clamped; `None`
/// if the range selects nothing.
fn range(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
    let len = len as i64;
    let start = if start < 0 { len + start } else { start }.max(0);
    let stop = if stop < 0 { len + stop } else { stop }.min(len - 1);
    if start > stop || start >= len {
        return None;
    }
    Some((start as usize, stop as usize))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(s: &mut Store, args: &[&str]) -> Frame {
        let args: Vec<Bytes> = args.iter().map(|a| Bytes::from(a.to_string())).collect();
        let key = Key::new(args[1].clone());
        s.execute(&key, &args)
    }

    fn b(s: &str) -> Frame {
        Frame::Bulk(Bytes::from(s.to_string()))
    }

    #[test]
    fn strings() {
        let mut s = Store::default();
        assert_eq!(run(&mut s, &["GET", "k"]), Frame::Null);
        assert_eq!(run(&mut s, &["SET", "k", "v"]), Frame::ok());
        assert_eq!(run(&mut s, &["get", "k"]), b("v"));
        assert_eq!(run(&mut s, &["SET", "k", "w"]), Frame::ok());
        assert_eq!(run(&mut s, &["GET", "k"]), b("w"));
        assert_eq!(run(&mut s, &["EXISTS", "k"]), Frame::Integer(1));
        assert_eq!(run(&mut s, &["EXISTS", "nope"]), Frame::Integer(0));
        assert_eq!(
            run(&mut s, &["SET", "k", "v", "NX"]),
            Frame::error("ERR syntax error")
        );
    }

    #[test]
    fn lists() {
        let mut s = Store::default();
        assert_eq!(run(&mut s, &["RPUSH", "l", "a", "b"]), Frame::Integer(2));
        assert_eq!(run(&mut s, &["LPUSH", "l", "x", "y"]), Frame::Integer(4));
        let all = run(&mut s, &["LRANGE", "l", "0", "-1"]);
        assert_eq!(all, Frame::Array(vec![b("y"), b("x"), b("a"), b("b")]));
        assert_eq!(
            run(&mut s, &["LRANGE", "l", "1", "2"]),
            Frame::Array(vec![b("x"), b("a")])
        );
        assert_eq!(
            run(&mut s, &["LRANGE", "l", "-2", "100"]),
            Frame::Array(vec![b("a"), b("b")])
        );
        assert_eq!(
            run(&mut s, &["LRANGE", "l", "3", "1"]),
            Frame::Array(vec![])
        );
        assert_eq!(
            run(&mut s, &["LRANGE", "nope", "0", "-1"]),
            Frame::Array(vec![])
        );
        assert_eq!(run(&mut s, &["LLEN", "l"]), Frame::Integer(4));
        assert_eq!(run(&mut s, &["LLEN", "nope"]), Frame::Integer(0));
        assert_eq!(run(&mut s, &["LRANGE", "l", "a", "1"]), not_an_integer());
    }

    #[test]
    fn wrong_types() {
        let mut s = Store::default();
        run(&mut s, &["SET", "s", "v"]);
        run(&mut s, &["RPUSH", "l", "v"]);
        assert_eq!(run(&mut s, &["RPUSH", "s", "x"]), wrongtype());
        assert_eq!(run(&mut s, &["LRANGE", "s", "0", "1"]), wrongtype());
        assert_eq!(run(&mut s, &["LLEN", "s"]), wrongtype());
        assert_eq!(run(&mut s, &["GET", "l"]), wrongtype());
        // SET replaces a list, as in Redis.
        assert_eq!(run(&mut s, &["SET", "l", "v"]), Frame::ok());
        assert_eq!(run(&mut s, &["GET", "l"]), b("v"));
    }

    #[test]
    fn scan_and_delete_by_ring_range() {
        let mut s = Store::default();
        for i in 0..1000 {
            run(&mut s, &["SET", &format!("k{i}"), "v"]);
        }
        let r = Range {
            lo: u64::MAX / 4,
            hi: u64::MAX / 2,
        };
        let want: Vec<Key> = s.keys().filter(|k| r.contains(k.hash)).cloned().collect();
        // Scanning in small chunks visits exactly the keys in the range.
        let mut got = Vec::new();
        let mut after: Option<Key> = None;
        loop {
            let chunk = s.scan(r, after.as_ref(), 7);
            got.extend(chunk.iter().map(|(k, _)| k.clone()));
            match chunk.last() {
                Some((k, _)) if chunk.len() == 7 => after = Some(k.clone()),
                _ => break,
            }
        }
        assert_eq!(got, want);
        let mut deleted = 0;
        loop {
            let n = s.delete_range(r, 10);
            deleted += n;
            if n == 0 {
                break;
            }
        }
        assert_eq!(deleted, want.len());
        assert_eq!(s.len(), 1000 - want.len());
        assert!(s.keys().all(|k| !r.contains(k.hash)));
        // The top of the ring is included when hi == MAX.
        let top = Range {
            lo: 0,
            hi: u64::MAX,
        };
        assert_eq!(s.scan(top, None, usize::MAX).len(), s.len());
    }
}
