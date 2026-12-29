use rh_common_error::{ErrorCode, Result, RhError};

pub(super) fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

/// Decode URL escapes once, preserving literal plus signs in paths and queries.
pub(super) fn decode(value: &str) -> Result<Vec<u8>> {
    let mut bytes = value.bytes();
    let mut decoded = Vec::with_capacity(value.len());
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let mut digit = || {
                bytes
                    .next()
                    .and_then(|b| char::from(b).to_digit(16))
                    .ok_or_else(|| invalid("Invalid URL escape"))
            };
            decoded.push((digit()? * 16 + digit()?) as u8);
        } else {
            decoded.push(byte);
        }
    }
    Ok(decoded)
}

pub(super) fn taskmanager_id(value: &str) -> Result<String> {
    String::from_utf8(decode(value)?).map_err(|_| invalid("Invalid TaskManager ID"))
}

// Decode names too, so an encoded key cannot bypass duplicate or mode checks.
pub(super) fn parameter(query: &str, name: &str) -> Result<Option<String>> {
    let mut found = None;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if decode(key)? == name.as_bytes() {
            if found.is_some() {
                return Err(invalid(format!("Duplicate {name} parameter")));
            }
            found = Some(
                String::from_utf8(decode(value)?).map_err(|_| invalid("Invalid UTF-8 in query"))?,
            );
        }
    }
    Ok(found)
}

pub(super) fn validate_cancel_mode(query: &str) -> Result<()> {
    // Preserve the cancellation endpoint's error for repeated or invalid modes.
    let mut seen = false;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if decode(key)? == b"mode" {
            if seen || decode(value)? != b"cancel" {
                return Err(invalid("Expected mode=cancel"));
            }
            seen = true;
        }
    }
    Ok(())
}

pub(super) fn limit(query: &str, key: &str) -> Result<Option<usize>> {
    parameter(query, key)?
        .map(|value| {
            let error = || invalid(format!("Expected a non-negative integer for {key}"));
            if !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(error());
            }
            value.parse().map_err(|_| error())
        })
        .transpose()
}

/// Return the newest complete UTF-8 suffix subject to both limits. A trailing
/// newline terminates the last line and does not count as a separate empty line.
pub(super) fn log_suffix(log: &str, query: &str) -> Result<usize> {
    let mut start = 0;
    if let Some(lines) = limit(query, "tail")? {
        let len: usize = log
            .split_inclusive('\n')
            .rev()
            .take(lines)
            .map(str::len)
            .sum();
        start = log.len() - len;
    }
    if let Some(bytes) = limit(query, "maxBytes")? {
        start = start.max(log.len().saturating_sub(bytes));
        while !log.is_char_boundary(start) {
            start += 1;
        }
    }
    Ok(start)
}
