//! Just enough XML for S3 responses: flat tag extraction, no attributes,
//! no namespaces beyond ignoring them.

/// Inner text of the first `<name>...</name>` (also `<name xmlns=...>`).
pub fn tag<'a>(s: &'a str, name: &str) -> Option<&'a str> {
    tags(s, name).into_iter().next()
}

/// Inner text of every `<name>...</name>`, in order (not nested in itself).
pub fn tags<'a>(s: &'a str, name: &str) -> Vec<&'a str> {
    let close = format!("</{name}>");
    let mut out = Vec::new();
    let mut rest = s;
    while let Some(i) = rest.find(&format!("<{name}")) {
        let after = &rest[i + name.len() + 1..];
        // `<name>` or `<name attr...>`, not `<nameOther>`.
        match after.chars().next() {
            Some('>') | Some(' ') => {}
            Some('/') => {
                // `<name/>`: empty
                rest = &after[1..];
                out.push("");
                continue;
            }
            _ => {
                rest = after;
                continue;
            }
        }
        let Some(gt) = after.find('>') else { break };
        let body = &after[gt + 1..];
        let Some(end) = body.find(&close) else { break };
        out.push(&body[..end]);
        rest = &body[end + close.len()..];
    }
    out
}

pub fn unescape(s: &str) -> String {
    s.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'").replace("&#34;", "\"").replace("&amp;", "&")
}

pub fn escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&apos;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract() {
        let x = r#"<?xml version="1.0"?><ListBucketResult xmlns="http://s3"><IsTruncated>false</IsTruncated>
            <Contents><Key>a&amp;b</Key><Size>3</Size></Contents><Contents><Key>c</Key><Size>4</Size></Contents>
            <KeyCount>2</KeyCount></ListBucketResult>"#;
        let c = tags(x, "Contents");
        assert_eq!(c.len(), 2);
        assert_eq!(unescape(tag(c[0], "Key").unwrap()), "a&b");
        assert_eq!(tag(c[1], "Size"), Some("4"));
        assert_eq!(tag(x, "IsTruncated"), Some("false"));
        assert_eq!(tag(x, "Key"), Some("a&amp;b"), "KeyCount is not Key");
        assert_eq!(tag(x, "Missing"), None);
        assert_eq!(unescape(&escape("<a&'\">")), "<a&'\">");
    }
}
