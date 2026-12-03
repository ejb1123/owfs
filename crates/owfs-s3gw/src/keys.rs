//! Object keys ↔ paths. A key `a/b/c` is the file `c` in directory `a/b`
//! of the bucket; a key ending in `/` is a directory marker. Keys that
//! can't be paths are refused (the price of one shared namespace).

/// Names in a bucket's top directory that belong to the gateway.
pub const HIDDEN_PREFIX: &str = ".owfs-s3-";
pub const TMP_DIR: &str = ".owfs-s3-tmp";
pub const UPLOADS_DIR: &str = ".owfs-s3-uploads";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyPath<'a> {
    /// Directories leading to the object.
    pub dirs: Vec<&'a str>,
    /// The object's own name; `None` for a directory marker (`a/b/`).
    pub name: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyError {
    TooLong,
    Invalid,
}

/// Split and validate a key.
pub fn parse(key: &str) -> Result<KeyPath<'_>, KeyError> {
    if key.is_empty() || key.len() > 1024 {
        return Err(KeyError::TooLong);
    }
    let (body, marker) = match key.strip_suffix('/') {
        Some(b) => (b, true),
        None => (key, false),
    };
    let comps: Vec<&str> = body.split('/').collect();
    for (i, c) in comps.iter().enumerate() {
        if c.is_empty() || *c == "." || *c == ".." || c.contains('\0') {
            return Err(KeyError::Invalid);
        }
        if c.len() > owfs_vfs::NAME_MAX {
            return Err(KeyError::TooLong);
        }
        if i == 0 && c.starts_with(HIDDEN_PREFIX) {
            return Err(KeyError::Invalid);
        }
    }
    let mut dirs = comps;
    let name = if marker { None } else { dirs.pop() };
    Ok(KeyPath { dirs, name })
}

/// Hex encoding for opaque continuation tokens.
pub fn token_encode(kind: char, s: &str) -> String {
    format!("{kind}{}", hex::encode(s.as_bytes()))
}

pub fn token_decode(t: &str) -> Option<(char, String)> {
    let mut chars = t.chars();
    let kind = chars.next()?;
    let bytes = hex::decode(chars.as_str()).ok()?;
    Some((kind, String::from_utf8(bytes).ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys() {
        assert_eq!(parse("a").unwrap(), KeyPath { dirs: vec![], name: Some("a") });
        assert_eq!(parse("a/b/c").unwrap(), KeyPath { dirs: vec!["a", "b"], name: Some("c") });
        assert_eq!(parse("a/b/").unwrap(), KeyPath { dirs: vec!["a", "b"], name: None });
        for bad in ["", "/a", "a//b", "a/./b", "a/../b", "/", ".owfs-s3-tmp/x", "a/\0"] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
        assert!(parse("x/.owfs-s3-tmp").is_ok());
        assert_eq!(parse(&"x".repeat(256)).unwrap_err(), KeyError::TooLong);
        assert_eq!(token_decode(&token_encode('k', "a/b")), Some(('k', "a/b".into())));
        assert_eq!(token_decode("kzz"), None);
    }
}
