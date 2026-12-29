//! Restricted XML for REST responses. No DTDs, entity declarations, or I/O.
//! Preserve text exactly: spaces are significant in keys and upload IDs.
use crate::http::error;
use rh_common_error::Result;

pub(super) struct Element<'a> {
    pub name: &'a str,
    pub text: String,
    pub children: Vec<Element<'a>>,
}

impl Element<'_> {
    pub fn get(&self, name: &str) -> Option<&str> {
        self.children
            .iter()
            .find(|e| e.name == name)
            .map(|e| e.text.as_str())
    }

    pub fn required(&self, name: &str) -> Result<&str> {
        self.get(name)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| error(format!("missing XML {name}")))
    }
}

pub(crate) fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('\r', "&#13;")
}

fn unescape(mut text: &str, out: &mut String) -> Result<()> {
    while let Some((prefix, rest)) = text.split_once('&') {
        let (entity, tail) = rest
            .split_once(';')
            .ok_or_else(|| error("unterminated XML entity"))?;
        out.push_str(prefix);
        out.push(match entity {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            _ => {
                let number = if let Some(hex) = entity.strip_prefix("#x") {
                    u32::from_str_radix(hex, 16).ok()
                } else {
                    entity.strip_prefix('#').and_then(|s| s.parse().ok())
                };
                number
                    .and_then(char::from_u32)
                    .filter(|c| *c != '\0')
                    .ok_or_else(|| error("invalid XML entity"))?
            }
        });
        text = tail;
    }
    out.push_str(text);
    Ok(())
}

fn until<'a>(input: &mut &'a str, delimiter: &str) -> Result<&'a str> {
    let (value, rest) = input
        .split_once(delimiter)
        .ok_or_else(|| error("truncated XML"))?;
    *input = rest;
    Ok(value)
}

fn element<'a>(input: &mut &'a str, depth: usize) -> Result<Element<'a>> {
    if depth > 32 {
        return Err(error("excessive XML nesting"));
    }
    let open = until(input, ">")?.trim_end();
    let name = open
        .trim_end_matches('/')
        .split_ascii_whitespace()
        .next()
        .filter(|name| !name.starts_with(['!', '?', '/']) && !name.contains('<'))
        .ok_or_else(|| error("invalid XML tag"))?;
    let mut node = Element {
        name: name.rsplit(':').next().unwrap_or(name),
        text: String::new(),
        children: Vec::new(),
    };
    if open.ends_with('/') {
        return Ok(node);
    }
    loop {
        unescape(until(input, "<")?, &mut node.text)?;
        if let Some(rest) = input.strip_prefix('/') {
            *input = rest;
            if until(input, ">")?.trim_end() != name {
                return Err(error("mismatched XML tags"));
            }
            return Ok(node);
        } else if let Some(rest) = input.strip_prefix("![CDATA[") {
            *input = rest;
            node.text.push_str(until(input, "]]>")?);
        } else if let Some(rest) = input.strip_prefix("!--") {
            *input = rest;
            until(input, "-->")?;
        } else {
            node.children.push(element(input, depth + 1)?);
        }
    }
}

pub(super) fn parse(bytes: &[u8]) -> Result<Element<'_>> {
    let mut input = std::str::from_utf8(bytes)
        .map_err(|_| error("invalid UTF-8 in XML"))?
        .trim_start_matches('\u{feff}')
        .trim();
    if input.starts_with("<?xml") {
        until(&mut input, "?>")?;
        input = input.trim_start();
    }
    input = input
        .strip_prefix('<')
        .ok_or_else(|| error("expected XML document"))?;
    let root = element(&mut input, 0)?;
    if !input.trim().is_empty() {
        return Err(error("trailing data in XML"));
    }
    if root.name == "Error" || root.children.iter().any(|child| child.name == "Error") {
        return Err(error("object store returned an XML error"));
    }
    Ok(root)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespaces_entities_and_untrusted_xml() {
        let doc = parse(br#"<?xml version="1.0"?><s:Root xmlns:s="ns"><!-- comment --><s:Key> &#x2b;&amp;<![CDATA[<x>]]></s:Key></s:Root>"#).unwrap();
        assert_eq!(doc.get("Key"), Some(" +&<x>"));
        for input in [
            "<Root>",
            "<Root></Other>",
            "<Root>&xxe;</Root>",
            "<!DOCTYPE a><a/>",
            "<DeleteResult><Error/></DeleteResult>",
        ] {
            assert!(parse(input.as_bytes()).is_err());
        }
    }
}
