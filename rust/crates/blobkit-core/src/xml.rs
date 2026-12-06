//! Hardened, XXE-proof, depth-bounded XML parser and escaper for S3, Azure, and WebDAV.
//!
//! Security guarantees:
//! - Rejects `<!DOCTYPE`, `<!ENTITY`, and external entity declarations (zero XXE / billion-laughs).
//! - Enforces maximum document size (default 8 MiB) and maximum nesting depth (default 64).
//! - Zero `unsafe`, zero panics, zero direct slice indexing.

use crate::error::{Error, Kind, Result};

/// Maximum XML payload size accepted by [`parse_xml`] (8 MiB).
pub const MAX_XML_BYTES: usize = 8 * 1024 * 1024;
/// Maximum XML nesting depth accepted by [`parse_xml`].
pub const MAX_XML_DEPTH: usize = 64;

/// A parsed XML element node (namespace prefix stripped into `local_name`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XmlNode {
    pub name: String,
    pub local_name: String,
    pub text: String,
    pub children: Vec<XmlNode>,
}

impl XmlNode {
    /// Finds the first direct child matching `local_name` (case-sensitive).
    #[must_use]
    pub fn child(&self, local_name: &str) -> Option<&XmlNode> {
        self.children.iter().find(|c| c.local_name == local_name)
    }

    /// Returns the text content of the first direct child matching `local_name`.
    #[must_use]
    pub fn child_text(&self, local_name: &str) -> Option<&str> {
        self.child(local_name).map(|c| c.text.as_str())
    }

    /// Iterates over all direct children matching `local_name`.
    pub fn children_named<'a>(&'a self, local_name: &'a str) -> impl Iterator<Item = &'a XmlNode> {
        self.children
            .iter()
            .filter(move |c| c.local_name == local_name)
    }

    /// Recursively finds the first descendant (or self) matching `local_name`.
    #[must_use]
    pub fn find_descendant(&self, local_name: &str) -> Option<&XmlNode> {
        if self.local_name == local_name {
            return Some(self);
        }
        for c in &self.children {
            if let Some(found) = c.find_descendant(local_name) {
                return Some(found);
            }
        }
        None
    }
}

/// Escapes special XML characters in text or attribute values.
#[must_use]
pub fn escape_xml(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

/// Decodes standard XML predefined entities and numeric character references (`&#...;`, `&#x...;`).
#[must_use]
pub fn unescape_xml(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp) = rest.find('&') {
        if let Some(before) = rest.get(..amp) {
            out.push_str(before);
        }
        let after_amp = rest.get(amp.saturating_add(1)..).unwrap_or("");
        if let Some(semi) = after_amp.find(';') {
            let entity = after_amp.get(..semi).unwrap_or("");
            match entity {
                "amp" => out.push('&'),
                "lt" => out.push('<'),
                "gt" => out.push('>'),
                "quot" => out.push('"'),
                "apos" => out.push('\''),
                num if num.starts_with("#x") || num.starts_with("#X") => {
                    if let Some(hex_part) = num.get(2..)
                        && let Ok(code) = u32::from_str_radix(hex_part, 16)
                        && let Some(c) = char::from_u32(code)
                    {
                        out.push(c);
                    }
                }
                num if num.starts_with('#') => {
                    if let Some(dec_part) = num.get(1..)
                        && let Ok(code) = dec_part.parse::<u32>()
                        && let Some(c) = char::from_u32(code)
                    {
                        out.push(c);
                    }
                }
                _ => {
                    out.push('&');
                    out.push_str(entity);
                    out.push(';');
                }
            }
            rest = after_amp.get(semi.saturating_add(1)..).unwrap_or("");
        } else {
            out.push('&');
            rest = after_amp;
        }
    }
    out.push_str(rest);
    out
}

/// Parses an XML document into an [`XmlNode`] tree, rejecting DTD/XXE and excessive depth/size.
pub fn parse_xml(input: &str) -> Result<XmlNode> {
    if input.len() > MAX_XML_BYTES {
        return Err(Error::new(
            Kind::SecurityViolation,
            "xml document exceeds maximum allowed size",
        ));
    }
    let upper = input.to_ascii_uppercase();
    if upper.contains("<!DOCTYPE") || upper.contains("<!ENTITY") {
        return Err(Error::new(
            Kind::SecurityViolation,
            "xml DTD/ENTITY declarations are forbidden",
        ));
    }

    let mut stack: Vec<XmlNode> = Vec::new();
    let mut root: Option<XmlNode> = None;
    let mut rest = input;

    while !rest.is_empty() {
        let Some(lt) = rest.find('<') else {
            if let Some(top) = stack.last_mut() {
                top.text.push_str(&unescape_xml(rest));
            }
            break;
        };

        if lt > 0
            && let Some(text_seg) = rest.get(..lt)
            && let Some(top) = stack.last_mut()
        {
            top.text.push_str(&unescape_xml(text_seg));
        }

        let after_lt = rest.get(lt.saturating_add(1)..).unwrap_or("");

        // Processing instruction `<?...?>`
        if let Some(pi) = after_lt.strip_prefix('?') {
            let Some(end) = pi.find("?>") else {
                return Err(Error::new(Kind::Other, "unterminated xml processing instruction"));
            };
            rest = pi.get(end.saturating_add(2)..).unwrap_or("");
            continue;
        }

        // Comment `<!--...-->`
        if let Some(comment) = after_lt.strip_prefix("!--") {
            let Some(end) = comment.find("-->") else {
                return Err(Error::new(Kind::Other, "unterminated xml comment"));
            };
            rest = comment.get(end.saturating_add(3)..).unwrap_or("");
            continue;
        }

        // CDATA `<![CDATA[...]]>`
        if let Some(cdata) = after_lt.strip_prefix("![CDATA[") {
            let Some(end) = cdata.find("]]>") else {
                return Err(Error::new(Kind::Other, "unterminated xml CDATA section"));
            };
            if let Some(content) = cdata.get(..end)
                && let Some(top) = stack.last_mut()
            {
                top.text.push_str(content);
            }
            rest = cdata.get(end.saturating_add(3)..).unwrap_or("");
            continue;
        }

        let Some(gt) = find_tag_end(after_lt) else {
            return Err(Error::new(Kind::Other, "unterminated xml tag"));
        };
        let raw_tag = after_lt.get(..gt).unwrap_or("").trim();
        rest = after_lt.get(gt.saturating_add(1)..).unwrap_or("");

        if let Some(closing) = raw_tag.strip_prefix('/') {
            let close_name = closing.trim();
            let Some(finished) = stack.pop() else {
                return Err(Error::new(Kind::Other, format!("unexpected closing tag </{close_name}>")));
            };
            if finished.name != close_name {
                return Err(Error::new(
                    Kind::Other,
                    format!("mismatched closing tag: expected </{}>, got </{close_name}>", finished.name),
                ));
            }
            if let Some(parent) = stack.last_mut() {
                parent.children.push(finished);
            } else {
                root = Some(finished);
            }
            continue;
        }

        let self_closing = raw_tag.ends_with('/');
        let tag_body = raw_tag.strip_suffix('/').unwrap_or(raw_tag).trim();
        let name = tag_body
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_owned();
        if name.is_empty() {
            return Err(Error::new(Kind::Other, "empty xml tag name"));
        }
        let local_name = name
            .rsplit(':')
            .next()
            .unwrap_or(name.as_str())
            .to_owned();
        let node = XmlNode {
            name,
            local_name,
            text: String::new(),
            children: Vec::new(),
        };

        if self_closing {
            if let Some(parent) = stack.last_mut() {
                parent.children.push(node);
            } else {
                root = Some(node);
            }
        } else {
            if stack.len() >= MAX_XML_DEPTH {
                return Err(Error::new(
                    Kind::SecurityViolation,
                    "xml nesting depth exceeded",
                ));
            }
            stack.push(node);
        }
    }

    if !stack.is_empty() {
        return Err(Error::new(Kind::Other, "unclosed xml elements"));
    }
    root.ok_or_else(|| Error::new(Kind::Other, "empty xml document"))
}

fn find_tag_end(s: &str) -> Option<usize> {
    let mut quote: Option<u8> = None;
    for (idx, b) in s.bytes().enumerate() {
        match quote {
            Some(q) if b == q => quote = None,
            Some(_) => {}
            None if b == b'"' || b == b'\'' => quote = Some(b),
            None if b == b'>' => return Some(idx),
            None => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_namespaced_webdav_and_s3_xml() {
        let doc = r#"<?xml version="1.0" encoding="UTF-8"?>
        <D:multistatus xmlns:D="DAV:">
            <D:response>
                <D:href>/dav/a%20b.txt</D:href>
                <D:propstat>
                    <D:prop>
                        <D:getcontentlength>42</D:getcontentlength>
                        <D:getetag>&quot;abc&amp;123&quot;</D:getetag>
                    </D:prop>
                </D:propstat>
            </D:response>
        </D:multistatus>"#;
        let root = parse_xml(doc).unwrap();
        assert_eq!(root.local_name, "multistatus");
        let resp = root.child("response").unwrap();
        assert_eq!(resp.child_text("href"), Some("/dav/a%20b.txt"));
        let prop = resp.find_descendant("prop").unwrap();
        assert_eq!(prop.child_text("getcontentlength"), Some("42"));
        assert_eq!(prop.child_text("getetag"), Some("\"abc&123\""));
    }

    #[test]
    fn rejects_xxe_dtd_and_excessive_depth() {
        let xxe = r#"<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><r>&xxe;</r>"#;
        assert_eq!(parse_xml(xxe).unwrap_err().kind, Kind::SecurityViolation);

        let deep = format!(
            "{}{}",
            "<a>".repeat(MAX_XML_DEPTH + 2),
            "</a>".repeat(MAX_XML_DEPTH + 2)
        );
        assert_eq!(parse_xml(&deep).unwrap_err().kind, Kind::SecurityViolation);
    }
}
