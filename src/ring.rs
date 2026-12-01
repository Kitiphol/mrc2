//! The consistent-hash ring.
//!
//! A key's position is the 64-bit xxh3 hash of its raw bytes, seed 0 (as the
//! spec requires). Each storage node owns `vnodes` positions ("tokens", as
//! the Dynamo paper calls them). Token `i` of node `addr` sits at
//! `xxh3("<addr>#<i>")`. A key belongs to the node owning the first token at
//! or after the key's position, wrapping around past the top of the ring.
//!
//! A ring is a pure function of `(vnodes, members)`: every process that knows
//! the same member list computes the same owners, so only that short list
//! (plus an epoch number) ever travels over the network.

use bytes::Bytes;
use std::fmt;
use xxhash_rust::xxh3::xxh3_64;

/// A key's position on the ring.
pub fn key_hash(key: &[u8]) -> u64 {
    xxh3_64(key)
}

/// Position of token `i` of node `member`.
pub fn token_hash(member: &str, i: u32) -> u64 {
    xxh3_64(format!("{member}#{i}").as_bytes())
}

/// One version of the ring.
#[derive(Clone, PartialEq, Eq)]
pub struct Ring {
    /// Version number. Every membership change makes a ring with a higher one.
    pub epoch: u64,
    /// Tokens per storage node.
    pub vnodes: u32,
    /// Node addresses, sorted, without duplicates.
    pub members: Vec<String>,
    /// `(position, index into members)`, sorted.
    tokens: Vec<(u64, u32)>,
}

/// An inclusive range `lo..=hi` of ring positions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub lo: u64,
    pub hi: u64,
}

impl Range {
    pub fn contains(&self, h: u64) -> bool {
        self.lo <= h && h <= self.hi
    }
}

impl Ring {
    pub fn new(epoch: u64, vnodes: u32, members: impl IntoIterator<Item = String>) -> Ring {
        let mut members: Vec<String> = members.into_iter().collect();
        members.sort();
        members.dedup();
        let mut tokens = Vec::with_capacity(members.len() * vnodes as usize);
        for (m, addr) in members.iter().enumerate() {
            for i in 0..vnodes {
                tokens.push((token_hash(addr, i), m as u32));
            }
        }
        // Ties (two tokens at the same position) are broken by member index,
        // so every process breaks them the same way.
        tokens.sort_unstable();
        Ring {
            epoch,
            vnodes,
            members,
            tokens,
        }
    }

    /// The ring before any node has joined.
    pub fn empty() -> Ring {
        Ring::new(0, 0, [])
    }

    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty()
    }

    /// Index (into `members`) of the owner of ring position `h`.
    pub fn owner_index_of_hash(&self, h: u64) -> Option<usize> {
        if self.tokens.is_empty() {
            return None;
        }
        let i = self.tokens.partition_point(|&(pos, _)| pos < h);
        let (_, m) = self.tokens[if i == self.tokens.len() { 0 } else { i }];
        Some(m as usize)
    }

    /// Address of the owner of ring position `h`.
    pub fn owner_of_hash(&self, h: u64) -> Option<&str> {
        self.owner_index_of_hash(h)
            .map(|i| self.members[i].as_str())
    }

    /// Address of the node that owns `key`.
    pub fn owner(&self, key: &[u8]) -> Option<&str> {
        self.owner_of_hash(key_hash(key))
    }

    pub fn index_of(&self, member: &str) -> Option<usize> {
        self.members
            .binary_search_by(|m| m.as_str().cmp(member))
            .ok()
    }

    pub fn contains(&self, member: &str) -> bool {
        self.index_of(member).is_some()
    }

    /// The next ring with `member` added.
    pub fn with_member(&self, member: &str) -> Ring {
        let members = self.members.iter().cloned().chain([member.to_string()]);
        Ring::new(self.epoch + 1, self.vnodes, members)
    }

    /// The next ring with `member` removed.
    pub fn without_member(&self, member: &str) -> Ring {
        let members = self.members.iter().filter(|m| *m != member).cloned();
        Ring::new(self.epoch + 1, self.vnodes, members)
    }

    /// The ranges of positions that `member` owns in `self` but not in
    /// `next`: exactly the keys `member` must hand over when the cluster goes
    /// from `self` to `next`. Sorted, not overlapping.
    pub fn ranges_leaving(&self, next: &Ring, member: &str) -> Vec<Range> {
        let (Some(a), Some(b)) = (self.index_of(member), Some(next.index_of(member))) else {
            return vec![];
        };
        let owned_before = |h: u64| self.owner_index_of_hash(h) == Some(a);
        let owned_after = |h: u64| b.is_some() && next.owner_index_of_hash(h) == b;
        // Between two consecutive token positions (taken from both rings),
        // the owner in each ring is constant: it is the owner of the upper
        // boundary. So checking one point per interval is enough.
        let mut cuts: Vec<u64> = self
            .tokens
            .iter()
            .chain(next.tokens.iter())
            .map(|&(p, _)| p)
            .collect();
        cuts.sort_unstable();
        cuts.dedup();
        let mut out: Vec<Range> = Vec::new();
        let mut push = |lo: u64, hi: u64| {
            if owned_before(hi) && !owned_after(hi) {
                match out.last_mut() {
                    Some(r) if r.hi.wrapping_add(1) == lo && r.hi != u64::MAX => r.hi = hi,
                    _ => out.push(Range { lo, hi }),
                }
            }
        };
        let mut lo = 0u64;
        for &c in &cuts {
            push(lo, c);
            if c == u64::MAX {
                return out;
            }
            lo = c + 1;
        }
        // Above the highest token the ring wraps to the first token.
        if !cuts.is_empty() {
            push(lo, u64::MAX);
        }
        out
    }

    /// Wire form: `[epoch, vnodes, member, member, ...]`.
    pub fn to_args(&self) -> Vec<Bytes> {
        let mut v = vec![
            Bytes::from(self.epoch.to_string()),
            Bytes::from(self.vnodes.to_string()),
        ];
        v.extend(self.members.iter().map(|m| Bytes::from(m.clone())));
        v
    }

    pub fn from_args(args: &[Bytes]) -> Result<Ring, String> {
        let num = |b: &Bytes| -> Result<u64, String> {
            std::str::from_utf8(b)
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| format!("bad number {:?}", String::from_utf8_lossy(b)))
        };
        if args.len() < 2 {
            return Err("ring needs at least an epoch and a vnode count".into());
        }
        let epoch = num(&args[0])?;
        let vnodes = u32::try_from(num(&args[1])?).map_err(|_| "too many vnodes")?;
        let members = args[2..]
            .iter()
            .map(|m| String::from_utf8(m.to_vec()).map_err(|_| "member is not UTF-8".to_string()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Ring::new(epoch, vnodes, members))
    }
}

impl fmt::Debug for Ring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Ring(epoch {}, {} vnodes, {:?})",
            self.epoch, self.vnodes, self.members
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addrs(n: usize) -> Vec<String> {
        (1..=n).map(|i| format!("127.0.0.1:{}", 7000 + i)).collect()
    }

    #[test]
    fn key_position_is_xxh3_seed_0() {
        // Reference values from the xxh3 specification's test vectors.
        assert_eq!(key_hash(b""), 0x2D06_8005_38D3_94C2);
        assert_eq!(key_hash(b"a"), xxh3_64(b"a"));
        assert_eq!(
            key_hash(b"a"),
            xxhash_rust::xxh3::xxh3_64_with_seed(b"a", 0)
        );
    }

    #[test]
    fn same_members_same_ring_whatever_the_order() {
        let a = Ring::new(1, 50, addrs(4));
        let mut rev = addrs(4);
        rev.reverse();
        let b = Ring::new(1, 50, rev);
        assert_eq!(a, b);
        for i in 0..1000 {
            let k = format!("key{i}");
            assert_eq!(a.owner(k.as_bytes()), b.owner(k.as_bytes()));
        }
    }

    #[test]
    fn every_key_has_exactly_one_owner_in_the_ring() {
        let r = Ring::new(1, 10, addrs(3));
        for i in 0..1000 {
            let o = r.owner(format!("k{i}").as_bytes()).unwrap();
            assert!(r.contains(o));
        }
        assert_eq!(Ring::empty().owner(b"x"), None);
    }

    #[test]
    fn owner_is_first_token_clockwise() {
        let r = Ring::new(1, 3, addrs(2));
        let top = r.tokens.last().unwrap();
        // Past the last token: wraps to the first.
        if top.0 < u64::MAX {
            assert_eq!(
                r.owner_index_of_hash(top.0 + 1),
                Some(r.tokens[0].1 as usize)
            );
        }
        // Exactly on a token: that token's node.
        for &(p, m) in &r.tokens {
            assert_eq!(r.owner_index_of_hash(p), Some(m as usize));
        }
        assert_eq!(r.owner_index_of_hash(0), Some(r.tokens[0].1 as usize));
    }

    #[test]
    fn adding_a_node_only_moves_keys_to_it() {
        let before = Ring::new(1, 100, addrs(4));
        let after = before.with_member("127.0.0.1:7005");
        assert_eq!(after.epoch, 2);
        let mut moved = 0;
        for i in 0..20_000 {
            let k = format!("k{i}");
            let (o1, o2) = (before.owner(k.as_bytes()), after.owner(k.as_bytes()));
            if o1 != o2 {
                moved += 1;
                assert_eq!(o2, Some("127.0.0.1:7005"), "{k} moved between old nodes");
            }
        }
        // Ideal is 1/5 of the keys.
        let frac = moved as f64 / 20_000.0;
        assert!((0.12..0.28).contains(&frac), "moved {frac}");
    }

    #[test]
    fn removing_a_node_only_moves_its_own_keys() {
        let before = Ring::new(1, 100, addrs(5));
        let gone = "127.0.0.1:7003";
        let after = before.without_member(gone);
        for i in 0..20_000 {
            let k = format!("k{i}");
            let (o1, o2) = (before.owner(k.as_bytes()), after.owner(k.as_bytes()));
            if o1 != o2 {
                assert_eq!(o1, Some(gone));
            }
            assert_ne!(o2, Some(gone));
        }
    }

    /// `ranges_leaving` must agree with asking the two rings point by point.
    #[test]
    fn ranges_leaving_matches_brute_force() {
        for (vn, n) in [(1, 2), (3, 3), (50, 4), (200, 6)] {
            let before = Ring::new(1, vn, addrs(n));
            for change in [
                before.with_member("10.0.0.9:7000"),
                before.without_member(&addrs(n)[0]),
            ] {
                for m in &before.members {
                    let ranges = change_ranges(&before, &change, m);
                    let check = |h: u64| {
                        let leaving = before.owner_of_hash(h) == Some(m.as_str())
                            && change.owner_of_hash(h) != Some(m.as_str());
                        assert_eq!(
                            ranges.iter().any(|r| r.contains(h)),
                            leaving,
                            "position {h:#x}, member {m}, vnodes {vn}"
                        );
                    };
                    for i in 0..3000u64 {
                        check(key_hash(&i.to_le_bytes()));
                    }
                    // Boundaries and their neighbours, the likely mistakes.
                    for &(p, _) in before.tokens.iter().chain(change.tokens.iter()) {
                        check(p);
                        check(p.wrapping_add(1));
                        check(p.wrapping_sub(1));
                    }
                    check(0);
                    check(u64::MAX);
                }
            }
        }
    }

    fn change_ranges(a: &Ring, b: &Ring, m: &str) -> Vec<Range> {
        let r = a.ranges_leaving(b, m);
        for w in r.windows(2) {
            assert!(w[0].hi < w[1].lo, "ranges overlap or are unsorted: {r:?}");
        }
        r
    }

    #[test]
    fn a_removed_node_hands_over_everything() {
        let before = Ring::new(1, 20, addrs(3));
        let after = before.without_member("127.0.0.1:7001");
        let r = before.ranges_leaving(&after, "127.0.0.1:7001");
        let total: u128 = r.iter().map(|r| (r.hi - r.lo) as u128 + 1).sum();
        let owned: u128 = (0..20_000u64)
            .filter(|i| before.owner(&i.to_le_bytes()) == Some("127.0.0.1:7001"))
            .count() as u128;
        assert!(total > 0 && owned > 0);
        for i in 0..20_000u64 {
            let h = key_hash(&i.to_le_bytes());
            let mine = before.owner_of_hash(h) == Some("127.0.0.1:7001");
            assert_eq!(r.iter().any(|r| r.contains(h)), mine);
        }
    }

    #[test]
    fn wire_form_round_trips() {
        let r = Ring::new(7, 128, addrs(3));
        assert_eq!(Ring::from_args(&r.to_args()).unwrap(), r);
        assert!(Ring::from_args(&[Bytes::from("x"), Bytes::from("1")]).is_err());
        assert!(Ring::from_args(&[Bytes::from("1")]).is_err());
    }
}
