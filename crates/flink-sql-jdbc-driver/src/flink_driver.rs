use crate::{invalid, FlinkConnection, Properties, Result, RhError};
use std::{
    net::{Ipv4Addr, Ipv6Addr},
    str::FromStr,
};

/// Parsed connection options. An IPv6 host is stored without brackets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DriverUri {
    pub host: String,
    pub port: u16,
    pub catalog: Option<String>,
    pub database: Option<String>,
    pub properties: Properties,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct FlinkDriver;

impl FlinkDriver {
    /// Like JDBC's acceptsURL, this checks the subprotocol only.
    pub fn accepts_url(url: &str) -> bool {
        url.starts_with("jdbc:flink:")
    }

    pub fn parse_url(url: &str) -> Result<DriverUri> {
        url.parse()
    }

    pub async fn connect(url: &str, properties: Properties) -> Result<FlinkConnection> {
        let uri = Self::parse_url(url)?.with_properties(properties)?;
        FlinkConnection::open(uri).await
    }
}

impl DriverUri {
    pub fn parse(url: &str) -> Result<Self> {
        url.parse()
    }

    pub fn with_properties(mut self, properties: Properties) -> Result<Self> {
        for (key, value) in properties {
            if key.trim().is_empty() || self.properties.contains_key(&key) {
                return Err(invalid(format!(
                    "Empty or duplicate connection property '{key}'"
                )));
            }
            self.properties.insert(key, value);
        }
        Ok(self)
    }
}

impl FromStr for DriverUri {
    type Err = RhError;

    fn from_str(url: &str) -> Result<Self> {
        let rest = url
            .strip_prefix("jdbc:flink://")
            .ok_or_else(|| invalid("Expected jdbc:flink://host:port"))?;
        if rest.chars().any(|ch| ch.is_whitespace() || ch.is_control())
            || rest.contains(['#', '\\', '<', '>', '"', '{', '}', '|', '^', '`'])
        {
            return Err(invalid("Illegal character in JDBC URL"));
        }
        let (location, query) = match rest.split_once('?') {
            Some((location, query)) => (location, Some(query)),
            None => (rest, None),
        };
        let (authority, path) = location.split_once('/').unwrap_or((location, ""));
        let (host, port) = authority
            .rsplit_once(':')
            .ok_or_else(|| invalid("Missing JDBC port"))?;
        let host = match host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            Some(ip) if ip.parse::<Ipv6Addr>().is_ok() => ip,
            None if valid_host(host) => host,
            _ => return Err(invalid("Invalid JDBC host or IPv6 address")),
        };
        let port = port
            .parse::<u16>()
            .ok()
            .filter(|p| *p != 0 && port.bytes().all(|b| b.is_ascii_digit()))
            .ok_or_else(|| invalid("JDBC port must be in 1..=65535"))?;

        let mut parts = path.strip_suffix('/').unwrap_or(path).split('/');
        let first = parts.next().unwrap();
        let catalog = if path.is_empty() {
            None
        } else {
            Some(decode(first)?)
        };
        let database = parts.next().map(decode).transpose()?;
        if parts.next().is_some() || catalog.iter().chain(&database).any(|s| s.trim().is_empty()) {
            return Err(invalid("Expected /catalog[/database] in JDBC URL"));
        }

        let mut properties = Properties::new();
        if let Some(query) = query {
            for pair in query.split('&') {
                let (key, value) = pair
                    .split_once('=')
                    .filter(|(_, v)| !v.is_empty() && !v.contains('='))
                    .ok_or_else(|| invalid("Expected a key=value connection property"))?;
                let key = decode(key)?;
                if key.trim().is_empty() || properties.insert(key.clone(), decode(value)?).is_some()
                {
                    return Err(invalid(format!("Empty or duplicate URL property '{key}'")));
                }
            }
        }
        Ok(Self {
            host: host.into(),
            port,
            catalog,
            database,
            properties,
        })
    }
}

fn valid_host(host: &str) -> bool {
    if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return host.parse::<Ipv4Addr>().is_ok();
    }
    let host = host.strip_suffix('.').unwrap_or(host);
    host.len() <= 253
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

// Split components before decoding so escaped separators remain data.
// java.net.URI treats a literal '+' as '+', including in the query.
fn decode(value: &str) -> Result<String> {
    let mut bytes = value.bytes();
    let mut result = Vec::with_capacity(value.len());
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let mut hex = || {
                bytes
                    .next()
                    .and_then(|b| char::from(b).to_digit(16))
                    .ok_or_else(|| invalid("Malformed URL escape"))
            };
            result.push((hex()? * 16 + hex()?) as u8);
        } else {
            result.push(byte);
        }
    }
    String::from_utf8(result)
        .ok()
        .filter(|s| !s.contains('\0'))
        .ok_or_else(|| invalid("Invalid UTF-8 or NUL in JDBC URL"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uri_and_properties() -> Result<()> {
        let url = "jdbc:flink://[2001:db8::1]:8888/cat%20x/%E6%95%B0%E6%8D%AE/?a%26b=x%3Dy&key=a+b";
        assert!(FlinkDriver::accepts_url(url));
        let uri = FlinkDriver::parse_url(url)?;
        assert_eq!(uri.host, "2001:db8::1");
        assert_eq!(uri.port, 8888);
        assert_eq!(uri.catalog.as_deref(), Some("cat x"));
        assert_eq!(uri.database.as_deref(), Some("数据"));
        assert_eq!(uri.properties["a&b"], "x=y");
        assert_eq!(uri.properties["key"], "a+b");
        assert!(uri
            .with_properties(Properties::from([("key".into(), "z".into())]))
            .is_err());
        let uri = DriverUri::parse("jdbc:flink://gateway-1.example.org:65535/catalog/")?;
        assert_eq!(uri.catalog.as_deref(), Some("catalog"));
        assert_eq!(uri.database, None);
        for ending in ["", "/", "?x=y", "/?x=y"] {
            let uri = DriverUri::parse(&format!("jdbc:flink://127.0.0.1:1{ending}"))?;
            assert!(uri.catalog.is_none() && uri.database.is_none());
        }
        Ok(())
    }

    #[test]
    fn invalid_uris() {
        assert!(!FlinkDriver::accepts_url("flink://localhost:8083"));
        for url in [
            "jdbc:other://host:88",
            "jdbc:flink:",
            "jdbc:flink:/host:88",
            "jdbc:flink://localhost",
            "jdbc:flink://:88",
            "jdbc:flink://x:0",
            "jdbc:flink://x:65536",
            "jdbc:flink://x:+2",
            "jdbc:flink://x:bad",
            "jdbc:flink://bad host:5",
            "jdbc:flink://user@host:5",
            "jdbc:flink://a..b:5",
            "jdbc:flink://256.0.1.1:5",
            "jdbc:flink://[bad]:4",
            "jdbc:flink://::1:5",
            "jdbc:flink://host:3/a/b/c",
            "jdbc:flink://host:3//db",
            "jdbc:flink://x:4/a//",
            "jdbc:flink://x:4?x",
            "jdbc:flink://x:4?x=",
            "jdbc:flink://x:4?=y",
            "jdbc:flink://x:4?x=y&%78=z",
            "jdbc:flink://x:4/%xx",
            "jdbc:flink://x:4/%ff",
            "jdbc:flink://x:4?x=%",
            "jdbc:flink://x:4/#fragment",
        ] {
            assert!(DriverUri::parse(url).is_err(), "{url}");
        }
    }
}
