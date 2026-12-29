//! Small synchronous HTTP/1.1 transport for Elasticsearch.
use super::{serialization, ElasticsearchConfig};
use crate::common::invalid;
use rh_common_error::{ErrorCode, Result, RhError};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv6Addr, TcpStream, ToSocketAddrs};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BODY: usize = 100 * 1024 * 1024;

pub(super) fn authority(host: &str) -> Result<&str> {
    let bad = || invalid("expected an Elasticsearch host of the form http://host[:port]");
    let address = host.strip_prefix("http://").ok_or_else(bad)?;
    let address = address.strip_suffix('/').unwrap_or(address);
    let port = if let Some(ipv6) = address.strip_prefix('[') {
        let (ip, suffix) = ipv6.split_once(']').ok_or_else(bad)?;
        ip.parse::<Ipv6Addr>().map_err(|_| bad())?;
        if suffix.is_empty() {
            None
        } else {
            Some(suffix.strip_prefix(':').ok_or_else(bad)?)
        }
    } else {
        let (name, port) = address
            .split_once(':')
            .map_or((address, None), |(h, p)| (h, Some(p)));
        if name.split('.').any(|s| {
            s.is_empty()
                || s.starts_with('-')
                || s.ends_with('-')
                || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        }) {
            return Err(bad());
        }
        port
    };
    if let Some(p) = port {
        if !p.bytes().all(|b| b.is_ascii_digit()) || p.parse::<u16>().unwrap_or(0) == 0 {
            return Err(bad());
        }
    }
    Ok(address)
}

// RFC 4648 with padding for HTTP Basic authentication.
fn basic(user: &str, password: &str) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::new();
    for chunk in format!("{user}:{password}").as_bytes().chunks(3) {
        let mut bytes = [0; 4];
        bytes[1..=chunk.len()].copy_from_slice(chunk);
        let bits = u32::from_be_bytes(bytes);
        for i in 0..4 {
            encoded.push(if i <= chunk.len() {
                ALPHABET[((bits >> (18 - 6 * i)) & 63) as usize] as char
            } else {
                '='
            });
        }
    }
    encoded
}

pub(super) fn request(
    config: &ElasticsearchConfig,
    attempt: usize,
    method: &str,
    path: &str,
    content_type: &str,
    body: &[u8],
) -> Result<Vec<u8>> {
    let host = authority(&config.hosts[attempt % config.hosts.len()])?;
    let socket = if host.ends_with(']') || !host.contains(':') {
        format!("{host}:80")
    } else {
        host.to_owned()
    };
    let mut last = None;
    for addr in socket.to_socket_addrs()? {
        match TcpStream::connect_timeout(&addr, TIMEOUT) {
            Ok(mut stream) => {
                stream.set_read_timeout(Some(TIMEOUT))?;
                stream.set_write_timeout(Some(TIMEOUT))?;
                let mut headers = format!(
                    "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nAccept: application/json\r\nConnection: close\r\n",
                    body.len()
                );
                if let (Some(user), Some(password)) = (&config.username, &config.password) {
                    headers.push_str(&format!(
                        "Authorization: Basic {}\r\n",
                        basic(user, password)
                    ));
                }
                headers.push_str("\r\n");
                stream.write_all(headers.as_bytes())?;
                stream.write_all(body)?;
                return response(BufReader::new(stream));
            }
            Err(error) => last = Some(error),
        }
    }
    Err(last.map_or_else(
        || RhError::new(ErrorCode::Network, "no Elasticsearch address"),
        RhError::from,
    ))
}

pub(super) fn retryable(status: u16) -> bool {
    matches!(status, 408 | 429 | 500..=599)
}

fn line(reader: &mut impl BufRead) -> Result<String> {
    let mut buf = String::new();
    reader.take(8192).read_line(&mut buf)?;
    if !buf.ends_with("\r\n") {
        return Err(serialization("invalid or incomplete HTTP header"));
    }
    buf.truncate(buf.len() - 2);
    Ok(buf)
}

fn read_body(reader: &mut impl Read, body: &mut Vec<u8>, size: usize) -> Result<()> {
    if size > MAX_BODY - body.len() {
        return Err(serialization("Elasticsearch response exceeds 100 MiB"));
    }
    let start = body.len();
    body.resize(start + size, 0);
    reader.read_exact(&mut body[start..])?;
    Ok(())
}

fn response(mut reader: impl BufRead) -> Result<Vec<u8>> {
    let status_line = line(&mut reader)?;
    let mut parts = status_line.split_whitespace();
    let status = match (
        parts.next(),
        parts.next().and_then(|s| s.parse::<u16>().ok()),
    ) {
        (Some("HTTP/1.1" | "HTTP/1.0"), Some(code @ 100..=599)) => code,
        _ => return Err(serialization("invalid HTTP status line")),
    };
    let mut length = None;
    let mut chunked = false;
    loop {
        let header = line(&mut reader)?;
        if header.is_empty() {
            break;
        }
        let (key, value) = header
            .split_once(':')
            .ok_or_else(|| serialization("bad HTTP header"))?;
        if key.eq_ignore_ascii_case("content-length") {
            length = Some(value.trim().parse::<usize>().map_err(serialization)?);
        }
        if key.eq_ignore_ascii_case("transfer-encoding") {
            chunked = value.trim().eq_ignore_ascii_case("chunked");
        }
    }
    if !(200..300).contains(&status) {
        let code = if retryable(status) {
            ErrorCode::Network
        } else {
            ErrorCode::State
        };
        return Err(RhError::new(code, format!("Elasticsearch HTTP {status}")));
    }

    let mut body = Vec::new();
    if chunked {
        loop {
            let header = line(&mut reader)?;
            let n = usize::from_str_radix(header.split(';').next().unwrap().trim(), 16)
                .map_err(serialization)?;
            if n == 0 {
                // The final chunk is followed by optional trailers and an empty line.
                while !line(&mut reader)?.is_empty() {}
                break;
            }
            read_body(&mut reader, &mut body, n)?;
            if !line(&mut reader)?.is_empty() {
                return Err(serialization("invalid HTTP chunk terminator"));
            }
        }
    } else if let Some(n) = length {
        read_body(&mut reader, &mut body, n)?;
    } else {
        reader.take(MAX_BODY as u64 + 1).read_to_end(&mut body)?;
        if body.len() > MAX_BODY {
            return Err(serialization("Elasticsearch response exceeds 100 MiB"));
        }
    }
    Ok(body)
}

#[test]
fn http_response_framing() -> Result<()> {
    let created = b"HTTP/1.1 201 Created\r\ncontent-length: 2\r\n\r\n{}";
    assert_eq!(response(&created[..])?, b"{}");
    let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: Chunked\r\n\r\n\
                    1;ext=x\r\n[\r\n1\r\n]\r\n0\r\nTrailer: value\r\n\r\n";
    assert_eq!(response(&chunked[..])?, b"[]");
    assert!(response(&chunked[..chunked.len() - 2]).is_err());
    Ok(())
}
