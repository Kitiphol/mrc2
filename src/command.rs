//! Sorting a request into "answer it here", "it's about one key" (forward it
//! or run it), "it's about several keys" (EXISTS), or "internal".
//!
//! Routers and storage nodes share this, so both reject a malformed command
//! with the same Redis error before anything is forwarded.

use crate::resp::{Frame, parse_i64};
use crate::store::wrong_arity;
use bytes::Bytes;

#[derive(Debug, PartialEq)]
pub enum Req {
    /// `PING [message]`
    Ping(Option<Bytes>),
    /// `SELECT index`: only database 0 exists.
    Select,
    /// `COMMAND ...`, which `redis-cli` sends when it starts: an empty reply.
    Command,
    /// A data command about the key `args[1]`.
    Keyed(Bytes),
    /// `EXISTS key [key ...]`
    Exists(Vec<Bytes>),
    /// A cluster-internal command (`MRC.*`).
    Internal,
    /// Answer with this right away (an error).
    Reply(Frame),
}

/// `(name, minimum args including the name, maximum or 0 for no limit)`
const DATA: &[(&[u8], usize, usize)] = &[
    (b"GET", 2, 2),
    (b"SET", 3, 0),
    (b"LPUSH", 3, 0),
    (b"RPUSH", 3, 0),
    (b"LRANGE", 4, 4),
    (b"LLEN", 2, 2),
];

pub fn classify(args: &[Bytes]) -> Req {
    let name = args[0].to_ascii_uppercase();
    let n = args.len();
    let arity = |ok: bool| {
        if ok {
            None
        } else {
            Some(Req::Reply(wrong_arity(&String::from_utf8_lossy(&args[0]))))
        }
    };
    match name.as_slice() {
        b"PING" => arity(n <= 2).unwrap_or(Req::Ping(args.get(1).cloned())),
        b"SELECT" => arity(n == 2).unwrap_or_else(|| match parse_i64(&args[1]) {
            None => Req::Reply(Frame::error("ERR value is not an integer or out of range")),
            Some(0) => Req::Select,
            Some(_) => Req::Reply(Frame::error("ERR DB index is out of range")),
        }),
        b"COMMAND" => Req::Command,
        b"EXISTS" => arity(n >= 2).unwrap_or_else(|| Req::Exists(args[1..].to_vec())),
        _ if name.starts_with(b"MRC.") => Req::Internal,
        _ => match DATA.iter().find(|(c, _, _)| *c == name.as_slice()) {
            Some(&(_, min, max)) => arity(n >= min && (max == 0 || n <= max))
                .unwrap_or_else(|| Req::Keyed(args[1].clone())),
            None => Req::Reply(unknown_command(args)),
        },
    }
}

/// Does this command only read? Such a command can be retried even when we
/// cannot tell whether a previous attempt ran, because running it twice is
/// the same as running it once and it changes nothing either way.
pub fn is_read_only(args: &[Bytes]) -> bool {
    matches!(
        args[0].to_ascii_uppercase().as_slice(),
        b"GET" | b"LRANGE" | b"LLEN" | b"EXISTS" | b"PING"
    )
}

/// `-ERR unknown command 'FOO', with args beginning with: 'x' `
pub fn unknown_command(args: &[Bytes]) -> Frame {
    let mut msg = format!(
        "ERR unknown command '{}', with args beginning with: ",
        String::from_utf8_lossy(&args[0])
    );
    for a in args[1..].iter().take(16) {
        msg.push_str(&format!("'{}' ", String::from_utf8_lossy(a)));
    }
    Frame::error(msg)
}

/// Reply to the commands every process answers itself.
pub fn local_reply(req: &Req) -> Option<Frame> {
    match req {
        Req::Ping(None) => Some(Frame::Simple("PONG".into())),
        Req::Ping(Some(m)) => Some(Frame::Bulk(m.clone())),
        Req::Select => Some(Frame::ok()),
        Req::Command => Some(Frame::Array(vec![])),
        Req::Reply(f) => Some(f.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(args: &[&str]) -> Req {
        let v: Vec<Bytes> = args.iter().map(|a| Bytes::from(a.to_string())).collect();
        classify(&v)
    }

    #[test]
    fn sorts_requests() {
        assert_eq!(c(&["ping"]), Req::Ping(None));
        assert_eq!(c(&["GET", "k"]), Req::Keyed(Bytes::from("k")));
        assert_eq!(c(&["rpush", "l", "a", "b"]), Req::Keyed(Bytes::from("l")));
        assert_eq!(c(&["LRANGE", "l", "0", "-1"]), Req::Keyed(Bytes::from("l")));
        assert_eq!(
            c(&["EXISTS", "a", "b"]),
            Req::Exists(vec![Bytes::from("a"), Bytes::from("b")])
        );
        assert_eq!(c(&["SELECT", "0"]), Req::Select);
        assert_eq!(c(&["MRC.INFO"]), Req::Internal);
    }

    #[test]
    fn reads_are_told_from_writes() {
        let ro = |v: &[&str]| {
            is_read_only(
                &v.iter()
                    .map(|a| Bytes::from(a.to_string()))
                    .collect::<Vec<_>>(),
            )
        };
        assert!(ro(&["GET", "k"]));
        assert!(ro(&["lrange", "l", "0", "-1"]));
        assert!(ro(&["LLEN", "l"]));
        assert!(ro(&["EXISTS", "a", "b"]));
        assert!(!ro(&["SET", "k", "v"]));
        assert!(!ro(&["LPUSH", "l", "a"]));
        assert!(!ro(&["RPUSH", "l", "a"]));
    }

    #[test]
    fn errors_like_redis() {
        let err = |r: Req| match r {
            Req::Reply(Frame::Error(e)) => e,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            err(c(&["GET"])),
            "ERR wrong number of arguments for 'get' command"
        );
        assert_eq!(
            err(c(&["SET", "k"])),
            "ERR wrong number of arguments for 'set' command"
        );
        assert_eq!(
            err(c(&["LRANGE", "k", "0"])),
            "ERR wrong number of arguments for 'lrange' command"
        );
        assert_eq!(
            err(c(&["EXISTS"])),
            "ERR wrong number of arguments for 'exists' command"
        );
        assert_eq!(
            err(c(&["PING", "a", "b"])),
            "ERR wrong number of arguments for 'ping' command"
        );
        assert_eq!(err(c(&["SELECT", "1"])), "ERR DB index is out of range");
        assert_eq!(
            err(c(&["SELECT", "x"])),
            "ERR value is not an integer or out of range"
        );
        assert!(err(c(&["BLPOP", "q", "0"])).starts_with("ERR unknown command 'BLPOP'"));
    }
}
