//! Parse the dashboard's single jarfile field without interpreting binary
//! payloads as UTF-8 or treating a boundary prefix inside a file as a delimiter.
use super::query;
use crate::http::{Request, MAX_HEADERS};
use rh_common_error::{Result, RhError};

pub(super) fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 255
        || name.trim() != name
        || name.starts_with('.')
        || name.contains(['/', '\\', ':', '%', '"'])
        || name.chars().any(char::is_control)
    {
        return Err(query::invalid("Invalid upload filename or JAR ID"));
    }
    Ok(())
}

fn malformed() -> RhError {
    query::invalid("Malformed multipart upload; expected one jarfile with a filename")
}

fn media_type(header: &str) -> &str {
    header
        .split_once(';')
        .map_or(header, |(kind, _)| kind)
        .trim()
}

// Content-Type and Content-Disposition use the same parameter syntax.
// Quoted values can contain semicolons. Do not unescape path separators.
fn parameter<'a>(header: &'a str, key: &str) -> Result<Option<&'a str>> {
    let mut result = None;
    let mut rest = header;
    while let Some((_, tail)) = rest.split_once(';') {
        let (name, raw) = tail.split_once('=').ok_or_else(malformed)?;
        let raw = raw.trim_start();
        let value;
        if let Some(quoted) = raw.strip_prefix('"') {
            let (text, suffix) = quoted.split_once('"').ok_or_else(malformed)?;
            value = text;
            rest = suffix.trim_start();
            if !rest.is_empty() && !rest.starts_with(';') {
                return Err(malformed());
            }
        } else {
            let end = raw.find(';').unwrap_or(raw.len());
            value = raw[..end].trim_end();
            rest = &raw[end..];
        }
        if name.trim().eq_ignore_ascii_case(key) && result.replace(value).is_some() {
            return Err(malformed());
        }
    }
    Ok(result)
}

fn multipart<'a>(body: &'a [u8], boundary: &str) -> Result<(&'a str, &'a [u8])> {
    if !(1..=70).contains(&boundary.len())
        || !boundary.bytes().all(|b| b.is_ascii_graphic() || b == b' ')
    {
        return Err(malformed());
    }
    let delimiter = format!("\r\n--{boundary}");
    let delimiter = delimiter.as_bytes();
    let mut rest = body.strip_prefix(&delimiter[2..]).ok_or_else(malformed)?;
    let mut file = None;
    while !matches!(rest, b"--" | b"--\r\n") {
        rest = rest.strip_prefix(b"\r\n").ok_or_else(malformed)?;
        let end = rest[..rest.len().min(MAX_HEADERS)]
            .windows(4)
            .position(|s| s == b"\r\n\r\n")
            .ok_or_else(malformed)?;
        let headers = std::str::from_utf8(&rest[..end]).map_err(|_| malformed())?;
        let mut dispositions = headers.lines().filter_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-disposition")
                .then_some(value.trim())
        });
        let disposition = dispositions.next().ok_or_else(malformed)?;
        if dispositions.next().is_some()
            || !media_type(disposition).eq_ignore_ascii_case("form-data")
        {
            return Err(malformed());
        }
        let data = &rest[end + 4..];
        let end = data
            .windows(delimiter.len())
            .enumerate()
            .find_map(|(i, chunk)| {
                if chunk != delimiter {
                    return None;
                }
                let suffix = &data[i + delimiter.len()..];
                (suffix.starts_with(b"\r\n") || matches!(suffix, b"--" | b"--\r\n")).then_some(i)
            })
            .ok_or_else(malformed)?;
        if parameter(disposition, "name")? == Some("jarfile") {
            let name = parameter(disposition, "filename")?.ok_or_else(malformed)?;
            if file.replace((name, &data[..end])).is_some() {
                return Err(malformed());
            }
        }
        rest = &data[end + delimiter.len()..];
    }
    file.ok_or_else(malformed)
}

pub(super) fn extract<'a>(request: &'a Request, query: &str) -> Result<(String, &'a [u8])> {
    let content_type = request.content_type.as_deref().unwrap_or_default();
    let (name, data) = if media_type(content_type).eq_ignore_ascii_case("multipart/form-data") {
        let boundary = parameter(content_type, "boundary")?.ok_or_else(malformed)?;
        let (name, data) = multipart(&request.body, boundary)?;
        (name.to_owned(), data)
    } else {
        let data = request.body.as_slice();
        let disposition = request.content_disposition.as_deref().unwrap_or_default();
        let name = match parameter(disposition, "filename")? {
            Some(name) => name.to_owned(),
            None => query::parameter(query, "filename")?.unwrap_or_else(|| {
                if media_type(content_type).eq_ignore_ascii_case("application/json")
                    || data.trim_ascii_start().starts_with(b"{")
                {
                    "jobgraph.json".into()
                } else {
                    "upload.jar".into()
                }
            }),
        };
        (name, data)
    };
    validate_name(&name)?;
    if data.is_empty() {
        return Err(query::invalid("Empty JAR upload"));
    }
    Ok((name, data))
}
