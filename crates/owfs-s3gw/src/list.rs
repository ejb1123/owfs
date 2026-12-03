//! ListObjects over a directory tree: a depth-first walk that yields keys in
//! S3 (byte) order. A directory `d` sorts as `d/`, so its subtree lands
//! exactly where its keys belong. The walk starts at the directory the
//! prefix names, prunes subtrees before the marker, and with delimiter `/`
//! reports a subdirectory as a common prefix without entering it.

use crate::keys::HIDDEN_PREFIX;
use owfs_vfs::{Attr, Caller, FileType, Ino, Vfs, VfsError, XattrFlag};

pub const MARKER_XATTR: &str = "user.s3.marker";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum After {
    /// Keys greater than this.
    Key(String),
    /// Keys greater than this that don't start with it (after a common prefix).
    Prefix(String),
}

impl After {
    fn passes(&self, key: &str) -> bool {
        match self {
            After::Key(m) => key > m.as_str(),
            After::Prefix(p) => key > p.as_str() && !key.starts_with(p.as_str()),
        }
    }
    /// Can the subtree whose keys all start with `dkey` hold a key that passes?
    fn subtree_may_pass(&self, dkey: &str) -> bool {
        let m = match self {
            After::Key(m) | After::Prefix(m) => m,
        };
        if let After::Prefix(p) = self {
            if dkey.starts_with(p.as_str()) {
                return false;
            }
        }
        dkey >= m.as_str() || m.starts_with(dkey)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Item {
    Object { key: String, attr: Attr },
    Prefix(String),
}

impl Item {
    pub fn key(&self) -> &str {
        match self {
            Item::Object { key, .. } => key,
            Item::Prefix(p) => p,
        }
    }
}

pub struct Params<'a> {
    pub prefix: &'a str,
    pub delimiter: Option<&'a str>,
    pub after: Option<After>,
    pub max: usize,
}

struct Frame {
    key_prefix: String,
    entries: Vec<(String, owfs_vfs::DirEntry)>,
    idx: usize,
}

struct Out<'a> {
    p: &'a Params<'a>,
    items: Vec<Item>,
    last_prefix: Option<String>,
}

impl Out<'_> {
    fn full(&self) -> bool {
        self.items.len() > self.p.max
    }
    fn emit(&mut self, key: String, attr: Attr) {
        if !key.starts_with(self.p.prefix) {
            return;
        }
        if let Some(d) = self.p.delimiter.filter(|d| !d.is_empty()) {
            let rest = &key[self.p.prefix.len()..];
            if let Some(i) = rest.find(d) {
                let cp = format!("{}{}", self.p.prefix, &rest[..i + d.len()]);
                return self.emit_prefix(cp);
            }
        }
        if self.p.after.as_ref().is_none_or(|a| a.passes(&key)) {
            self.items.push(Item::Object { key, attr });
        }
    }
    fn emit_prefix(&mut self, cp: String) {
        if self.last_prefix.as_deref() == Some(cp.as_str()) {
            return;
        }
        self.last_prefix = Some(cp.clone());
        let ok = match &self.p.after {
            None => true,
            Some(After::Key(m)) => cp.as_str() > m.as_str() && !m.starts_with(cp.as_str()),
            Some(After::Prefix(p)) => cp.as_str() > p.as_str() && !cp.starts_with(p.as_str()),
        };
        if ok {
            self.items.push(Item::Prefix(cp));
        }
    }
}

async fn entries<V: Vfs>(vfs: &V, c: &Caller, dir: Ino, top: bool) -> Result<Vec<(String, owfs_vfs::DirEntry)>, VfsError> {
    let mut out = Vec::new();
    let mut cookie = 0;
    loop {
        let page = vfs.readdir(c, dir, cookie, 1024, true).await?;
        for e in page.entries {
            cookie = e.cookie;
            if top && e.name.starts_with(HIDDEN_PREFIX) {
                continue;
            }
            match e.kind {
                FileType::Dir => out.push((format!("{}/", e.name), e)),
                FileType::File => out.push((e.name.clone(), e)),
                _ => {} // symlinks and special files aren't objects
            }
        }
        if page.eof {
            break;
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// Up to `max` items after `after`, and whether more exist.
pub async fn list<V: Vfs>(vfs: &V, c: &Caller, bucket: Ino, p: &Params<'_>) -> Result<(Vec<Item>, bool), VfsError> {
    // Start in the deepest directory the prefix names completely.
    let base_len = p.prefix.rfind('/').map_or(0, |i| i + 1);
    let mut dir = bucket;
    for comp in p.prefix[..base_len].split('/').filter(|s| !s.is_empty()) {
        match vfs.lookup(c, dir, comp).await {
            Ok(a) if a.kind == FileType::Dir => dir = a.ino,
            Ok(_) | Err(VfsError::NoEnt) | Err(VfsError::NotDir) | Err(VfsError::Inval) | Err(VfsError::NameTooLong) => {
                return Ok((Vec::new(), false))
            }
            Err(e) => return Err(e),
        }
    }
    let mut out = Out { p, items: Vec::new(), last_prefix: None };
    if base_len > 0 && vfs.getxattr(c, dir, MARKER_XATTR).await.is_ok() {
        // The start directory's own marker ("a/" when listing prefix "a/").
        out.emit(p.prefix[..base_len].to_string(), vfs.getattr(dir).await?);
    }
    let mut stack =
        vec![Frame { key_prefix: p.prefix[..base_len].to_string(), entries: entries(vfs, c, dir, base_len == 0).await?, idx: 0 }];
    let slash = p.delimiter == Some("/");
    while let Some(f) = stack.last_mut() {
        if out.full() {
            break;
        }
        let Some((_, e)) = f.entries.get(f.idx).cloned() else {
            stack.pop();
            continue;
        };
        f.idx += 1;
        let attr = e.attr.clone().expect("readdir with attrs");
        let key = format!("{}{}", f.key_prefix, e.name);
        if e.kind == FileType::File {
            out.emit(key, attr);
            continue;
        }
        let dkey = format!("{key}/");
        let inside = dkey.starts_with(p.prefix);
        if !inside && !p.prefix.starts_with(dkey.as_str()) {
            continue;
        }
        if p.after.as_ref().is_some_and(|a| !a.subtree_may_pass(&dkey)) {
            continue;
        }
        if slash && inside && dkey.len() > p.prefix.len() {
            out.emit_prefix(dkey);
            continue;
        }
        if inside {
            // A directory marker object ("dkey" itself) sorts before its contents.
            if vfs.getxattr(c, e.ino, MARKER_XATTR).await.is_ok() {
                out.emit(dkey.clone(), attr);
            }
        }
        let child = entries(vfs, c, e.ino, false).await?;
        stack.push(Frame { key_prefix: dkey, entries: child, idx: 0 });
    }
    let truncated = out.items.len() > p.max;
    out.items.truncate(p.max);
    Ok((out.items, truncated))
}

/// Mark a directory as a "dir/" object.
pub async fn set_marker<V: Vfs>(vfs: &V, c: &Caller, dir: Ino) -> Result<(), VfsError> {
    vfs.setxattr(c, dir, MARKER_XATTR, b"1", XattrFlag::Either).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use owfs_vfs::MemFs;

    async fn put(fs: &MemFs, root: Ino, key: &str) {
        let c = Caller::root();
        let kp = crate::keys::parse(key).unwrap();
        let mut d = root;
        for comp in kp.dirs {
            d = match fs.lookup(&c, d, comp).await {
                Ok(a) => a.ino,
                Err(_) => fs.mkdir(&c, d, comp, 0o755).await.unwrap().ino,
            };
        }
        match kp.name {
            Some(n) => {
                fs.create(&c, d, n, 0o644, false).await.unwrap();
            }
            None => set_marker(fs, &c, d).await.unwrap(),
        }
    }

    fn keys(items: &[Item]) -> Vec<String> {
        items
            .iter()
            .map(|i| match i {
                Item::Object { key, .. } => key.clone(),
                Item::Prefix(p) => format!("P:{p}"),
            })
            .collect()
    }

    async fn all(fs: &MemFs, root: Ino, prefix: &str, delim: Option<&str>, page: usize) -> Vec<String> {
        let mut got = Vec::new();
        let mut after = None;
        loop {
            let p = Params { prefix, delimiter: delim, after: after.clone(), max: page };
            let (items, more) = list(fs, &Caller::root(), root, &p).await.unwrap();
            got.extend(keys(&items));
            if !more {
                return got;
            }
            after = Some(match items.last().unwrap() {
                Item::Object { key, .. } => After::Key(key.clone()),
                Item::Prefix(p) => After::Prefix(p.clone()),
            });
        }
    }

    #[tokio::test]
    async fn order_prefix_delimiter_paging() {
        let fs = MemFs::new();
        let b = fs.mkdir(&Caller::root(), fs.root(), "b", 0o755).await.unwrap().ino;
        for k in ["a/b", "a-c", "a/a/x", "b", "a/", "c/d/e", "c/d/f", "z", "a/c"] {
            put(&fs, b, k).await;
        }
        fs.mkdir(&Caller::root(), b, ".owfs-s3-tmp", 0o700).await.unwrap();
        let flat = ["a-c", "a/", "a/a/x", "a/b", "a/c", "b", "c/d/e", "c/d/f", "z"];
        for page in [1, 2, 3, 100] {
            assert_eq!(all(&fs, b, "", None, page).await, flat, "page {page}");
        }
        assert_eq!(all(&fs, b, "", Some("/"), 100).await, ["a-c", "P:a/", "b", "P:c/", "z"]);
        for page in [1, 2] {
            assert_eq!(all(&fs, b, "", Some("/"), page).await, ["a-c", "P:a/", "b", "P:c/", "z"]);
        }
        assert_eq!(all(&fs, b, "a/", Some("/"), 100).await, ["a/", "P:a/a/", "a/b", "a/c"]);
        assert_eq!(all(&fs, b, "a", Some("/"), 100).await, ["a-c", "P:a/"]);
        assert_eq!(all(&fs, b, "c/d/", None, 1).await, ["c/d/e", "c/d/f"]);
        assert_eq!(all(&fs, b, "c/d/f", None, 10).await, ["c/d/f"]);
        assert_eq!(all(&fs, b, "nope/", None, 10).await, Vec::<String>::new());
        // A non-slash delimiter groups generically.
        assert_eq!(all(&fs, b, "", Some("-"), 100).await, ["P:a-", "a/", "a/a/x", "a/b", "a/c", "b", "c/d/e", "c/d/f", "z"]);
        // start-after a key inside a subtree.
        let p = Params { prefix: "", delimiter: None, after: Some(After::Key("a/b".into())), max: 100 };
        let (items, _) = list(&fs, &Caller::root(), b, &p).await.unwrap();
        assert_eq!(keys(&items), ["a/c", "b", "c/d/e", "c/d/f", "z"]);
    }
}
