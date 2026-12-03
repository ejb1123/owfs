//! S3 users: access key → secret key and the POSIX identity requests run
//! as. File format, one user per line (`#` comments):
//!
//! ```text
//! <access-key> <secret-key> <uid> <gid> [<extra gid>,<extra gid>...]
//! ```

use owfs_vfs::Caller;
use s3s::auth::{S3Auth, SecretKey};
use s3s::{s3_error, S3Result};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Default)]
pub struct Users {
    map: HashMap<String, (String, Caller)>,
}

impl Users {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, access: &str, secret: &str, caller: Caller) {
        self.map.insert(access.to_string(), (secret.to_string(), caller));
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let mut u = Users::new();
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let f: Vec<&str> = line.split_whitespace().collect();
            if f.len() < 4 || f.len() > 5 {
                return Err(format!("line {}: want <access> <secret> <uid> <gid> [groups]", n + 1));
            }
            let num = |s: &str| s.parse::<u32>().map_err(|_| format!("line {}: bad id {s:?}", n + 1));
            let mut c = Caller::new(num(f[2])?, num(f[3])?);
            if let Some(g) = f.get(4) {
                c.groups = g.split(',').map(num).collect::<Result<_, _>>()?;
            }
            u.add(f[0], f[1], c);
        }
        Ok(u)
    }

    pub fn load(path: &str) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        Self::parse(&text)
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn caller(&self, access: &str) -> Option<Caller> {
        self.map.get(access).map(|(_, c)| c.clone())
    }
}

pub struct UsersAuth(pub Arc<Users>);

#[async_trait::async_trait]
impl S3Auth for UsersAuth {
    async fn get_secret_key(&self, access_key: &str) -> S3Result<SecretKey> {
        match self.0.map.get(access_key) {
            Some((secret, _)) => Ok(SecretKey::from(secret.as_str())),
            None => Err(s3_error!(InvalidAccessKeyId)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_users() {
        let u = Users::parse("# users\nAK1 secret1 1000 100\nAK2 s2 0 0 5,6\n").unwrap();
        assert_eq!(u.caller("AK1").unwrap(), Caller::new(1000, 100));
        assert_eq!(u.caller("AK2").unwrap().groups, vec![5, 6]);
        assert!(u.caller("nope").is_none());
        assert!(Users::parse("AK only two").is_err());
        assert!(Users::parse("AK s x 1").is_err());
    }
}
