//! A tiny command-line parser: `--name value`, `--name=value`, `-n value`,
//! `--flag`, and positional arguments.

use std::collections::HashMap;

pub struct Args {
    values: HashMap<String, String>,
    flags: Vec<String>,
    pub positional: Vec<String>,
}

impl Args {
    /// `takes_value`: the long names (without `--`) that take a value.
    /// `short`: single-letter aliases, e.g. `('p', "port")`.
    pub fn parse(
        args: impl IntoIterator<Item = String>,
        takes_value: &[&str],
        short: &[(char, &str)],
    ) -> Result<Args, String> {
        let mut out = Args {
            values: HashMap::new(),
            flags: Vec::new(),
            positional: Vec::new(),
        };
        let mut it = args.into_iter();
        while let Some(a) = it.next() {
            let name = if let Some(long) = a.strip_prefix("--") {
                long.to_string()
            } else if a.len() == 2 && a.starts_with('-') {
                let c = a.chars().nth(1).unwrap();
                match short.iter().find(|(s, _)| *s == c) {
                    Some((_, long)) => long.to_string(),
                    None => return Err(format!("unknown option {a}")),
                }
            } else {
                out.positional.push(a);
                continue;
            };
            let (name, inline) = match name.split_once('=') {
                Some((n, v)) => (n.to_string(), Some(v.to_string())),
                None => (name, None),
            };
            if takes_value.contains(&name.as_str()) {
                let v = match inline {
                    Some(v) => v,
                    None => it.next().ok_or(format!("--{name} needs a value"))?,
                };
                out.values.insert(name, v);
            } else if inline.is_none() {
                out.flags.push(name);
            } else {
                return Err(format!("--{name} takes no value"));
            }
        }
        Ok(out)
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(String::as_str)
    }

    pub fn get_or(&self, name: &str, default: &str) -> String {
        self.get(name).unwrap_or(default).to_string()
    }

    pub fn num<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T, String> {
        match self.get(name) {
            None => Ok(default),
            Some(v) => v
                .parse()
                .map_err(|_| format!("--{name}: not a number: {v}")),
        }
    }

    pub fn flag(&self, name: &str) -> bool {
        self.flags.iter().any(|f| f == name)
    }

    /// Fail on any flag not in `known`.
    pub fn only(&self, known: &[&str]) -> Result<(), String> {
        for f in &self.flags {
            if !known.contains(&f.as_str()) {
                return Err(format!("unknown option --{f}"));
            }
        }
        Ok(())
    }
}

/// Print `msg` and the usage, then exit with status 2.
pub fn die(msg: &str, usage: &str) -> ! {
    eprintln!("{msg}\n\n{usage}");
    std::process::exit(2);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(v: &[&str]) -> Result<Args, String> {
        Args::parse(
            v.iter().map(|s| s.to_string()),
            &["port", "nodes"],
            &[('p', "port")],
        )
    }

    #[test]
    fn parses() {
        let a = p(&[
            "--port",
            "7",
            "add-node",
            "--nodes=a,b",
            "x",
            "--standalone",
        ])
        .unwrap();
        assert_eq!(a.get("port"), Some("7"));
        assert_eq!(a.get("nodes"), Some("a,b"));
        assert_eq!(a.positional, vec!["add-node", "x"]);
        assert!(a.flag("standalone"));
        assert_eq!(p(&["-p", "9"]).unwrap().num("port", 0u16), Ok(9));
        assert!(p(&["--port"]).is_err());
        assert!(p(&["-q"]).is_err());
        assert!(p(&["--port", "x"]).unwrap().num("port", 0u16).is_err());
    }
}
