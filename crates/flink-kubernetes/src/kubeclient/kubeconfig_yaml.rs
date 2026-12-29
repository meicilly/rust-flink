//! Kubeconfig YAML subset: block/flow maps and sequences, plain and quoted
//! scalars, and folded or literal certificate data. No tags or alias expansion.

use crate::config_error;
use rh_common_error::{Result, RhError};
use serde_json::{Map, Value};

fn invalid() -> RhError {
    // Do not echo lines containing credentials.
    config_error("invalid or unsupported kubeconfig YAML")
}

type Line<'a> = (usize, &'a str);

pub(super) fn parse(text: &str) -> Result<Value> {
    let mut lines = Vec::new();
    for raw in text.lines() {
        let line = raw.trim_start_matches(' ');
        if line.starts_with('\t') {
            return Err(invalid());
        }
        let indent = raw.len() - line.len();
        let line = split(line, '#')?.0.trim_end();
        if matches!(line, "" | "---" | "...") {
            continue;
        }
        // Normalize "- name: ..." and a dash on its own to the same form.
        if let Some(item) = line.strip_prefix("- ") {
            lines.push((indent, "-"));
            let item = item.trim_start();
            lines.push((indent + line.len() - item.len(), item));
        } else {
            lines.push((indent, line));
        }
    }
    let mut rest = lines.as_slice();
    let document = block(&mut rest, 0)?;
    if !rest.is_empty() {
        return Err(invalid());
    }
    Ok(document)
}

fn block(lines: &mut &[Line<'_>], depth: usize) -> Result<Value> {
    if depth > 48 {
        return Err(invalid());
    }
    let &(indent, first) = lines.first().ok_or_else(invalid)?;
    if first == "-" {
        let mut items = vec![];
        while lines.first() == Some(&(indent, "-")) {
            *lines = &lines[1..];
            if lines.first().is_none_or(|(i, _)| *i <= indent) {
                return Err(invalid());
            }
            items.push(block(lines, depth + 1)?);
        }
        return Ok(Value::Array(items));
    }
    if first.starts_with(['{', '[']) || !first.contains(':') {
        *lines = &lines[1..];
        return scalar(first, depth);
    }
    let mut object = Map::new();
    while let Some(&(i, line)) = lines.first() {
        if i != indent || line == "-" {
            break;
        }
        *lines = &lines[1..];
        let (key, rest) = split(line, ':')?;
        let value = rest.ok_or_else(invalid)?.trim();
        let value = if value.is_empty() {
            // kubectl commonly uses indentless sequences under top-level keys.
            if lines
                .first()
                .is_some_and(|&(j, next)| j > indent || (j == indent && next == "-"))
            {
                block(lines, depth + 1)?
            } else {
                Value::Null
            }
        } else if matches!(value, "|" | "|-" | "|+" | ">" | ">-" | ">+") {
            let mut parts = vec![];
            while let Some(&(j, text)) = lines.first() {
                if j <= indent {
                    break;
                }
                parts.push(text);
                *lines = &lines[1..];
            }
            Value::String(parts.join(if value.starts_with('|') { "\n" } else { " " }))
        } else {
            scalar(value, depth)?
        };
        insert(&mut object, key, value)?;
    }
    Ok(Value::Object(object))
}

fn insert(object: &mut Map<String, Value>, key: &str, value: Value) -> Result<()> {
    let key = unquote(key.trim())?;
    if key.is_empty() || object.insert(key, value).is_some() {
        return Err(invalid());
    }
    Ok(())
}

fn unquote(s: &str) -> Result<String> {
    if s.starts_with('"') {
        serde_json::from_str(s).map_err(|_| invalid())
    } else if let Some(rest) = s.strip_prefix('\'') {
        Ok(rest
            .strip_suffix('\'')
            .ok_or_else(invalid)?
            .replace("''", "'"))
    } else if s.starts_with(['!', '&', '*']) {
        Err(invalid())
    } else {
        Ok(s.into())
    }
}

fn scalar(text: &str, depth: usize) -> Result<Value> {
    if depth > 48 {
        return Err(invalid());
    }
    let map = text.starts_with('{');
    if !map && !text.starts_with('[') {
        return Ok(Value::String(unquote(text)?));
    }
    let mut rest = text[1..]
        .strip_suffix(if map { '}' } else { ']' })
        .ok_or_else(invalid)?
        .trim();
    let mut object = Map::new();
    let mut items = vec![];
    while !rest.is_empty() {
        let (item, next) = split(rest, ',')?;
        if map {
            let (key, value) = split(item, ':')?;
            insert(
                &mut object,
                key,
                scalar(value.ok_or_else(invalid)?.trim(), depth + 1)?,
            )?;
        } else {
            items.push(scalar(item.trim(), depth + 1)?);
        }
        rest = next.unwrap_or_default().trim();
    }
    if map {
        Ok(Value::Object(object))
    } else {
        Ok(Value::Array(items))
    }
}

// Split outside quotes and nested flow collections. '#' starts a comment
// only when separated from the preceding scalar by whitespace.
fn split(text: &str, delimiter: char) -> Result<(&str, Option<&str>)> {
    let mut quote = None;
    let mut escaped = false;
    let mut nesting = 0usize;
    for (i, ch) in text.char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if q == '"' && ch == '\\' {
                escaped = true;
            } else if ch == q {
                quote = None;
            }
        } else if ch == delimiter
            && nesting == 0
            && (ch != '#' || i == 0 || text[..i].ends_with(char::is_whitespace))
        {
            return Ok((&text[..i], Some(&text[i + 1..])));
        } else {
            match ch {
                '"' | '\'' => quote = Some(ch),
                '{' | '[' => nesting += 1,
                '}' | ']' => nesting = nesting.checked_sub(1).ok_or_else(invalid)?,
                _ => {}
            }
        }
    }
    if quote.is_some() || nesting != 0 {
        return Err(invalid());
    }
    Ok((text, None))
}
