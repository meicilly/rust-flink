//! OTLP/HTTP JSON export. Counter deltas advance only on a successful POST.

use crate::{
    http, snapshot::variable_name, Labels, MetricReporter, MetricsSnapshot, ReadingValue,
    ReporterConfig,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    net::Ipv6Addr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::TcpStream,
    runtime::{Builder, Handle},
    sync::Mutex,
    time::timeout,
};

#[derive(Clone)]
pub struct OpenTelemetryReporterConfig {
    /// Plain HTTP only. An omitted path defaults to /v1/metrics.
    pub endpoint: String,
    pub service_name: String,
    pub resource_attributes: Labels,
    pub headers: Labels,
    pub timeout: Duration,
    /// Prepended verbatim to the logical, dot-separated Flink name.
    pub metric_prefix: String,
}

impl Default for OpenTelemetryReporterConfig {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:4318/v1/metrics".into(),
            service_name: "flink".into(),
            resource_attributes: Labels::new(),
            headers: Labels::new(),
            timeout: Duration::from_secs(10),
            metric_prefix: String::new(),
        }
    }
}

struct Endpoint {
    host: String,
    port: u16,
    authority: String,
    path: String,
}

impl Endpoint {
    fn parse(url: &str) -> Result<Self> {
        let invalid = || {
            RhError::new(
                ErrorCode::Config,
                "expected an HTTP OTLP endpoint with a valid host, port and path",
            )
        };
        let rest = url.strip_prefix("http://").ok_or_else(invalid)?;
        if rest
            .bytes()
            .any(|b| !b.is_ascii_graphic() || matches!(b, b'#' | b'\\'))
        {
            return Err(invalid());
        }
        let (authority, target) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
        let (host, port) = if let Some(literal) = authority.strip_prefix('[') {
            let (host, tail) = literal.split_once(']').ok_or_else(invalid)?;
            host.parse::<Ipv6Addr>().map_err(|_| invalid())?;
            (host, tail)
        } else {
            let (host, tail) = authority.split_at(authority.find(':').unwrap_or(authority.len()));
            if host.is_empty()
                || !host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
            {
                return Err(invalid());
            }
            (host, tail)
        };
        let port = if port.is_empty() {
            80
        } else {
            let digits = port.strip_prefix(':').ok_or_else(invalid)?;
            if !digits.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid());
            }
            digits
                .parse::<u16>()
                .ok()
                .filter(|&n| n != 0)
                .ok_or_else(invalid)?
        };
        let path = if target.starts_with('/') {
            target.to_owned()
        } else {
            format!("/v1/metrics{target}")
        };
        Ok(Self {
            host: host.into(),
            port,
            authority: authority.into(),
            path,
        })
    }
}

fn validate_headers(headers: &Labels) -> Result<()> {
    for (name, value) in headers {
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
            || matches!(
                name.to_ascii_lowercase().as_str(),
                "host"
                    | "content-length"
                    | "content-type"
                    | "transfer-encoding"
                    | "connection"
                    | "expect"
            )
            || value.bytes().any(|b| b.is_ascii_control() && b != b'\t')
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid or reserved OTLP HTTP header",
            ));
        }
    }
    Ok(())
}

fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

fn attributes(labels: &Labels) -> Vec<Value> {
    labels
        .iter()
        .map(|(key, value)| json!({"key":key, "value":{"stringValue":value}}))
        .collect()
}

// Protobuf JSON represents non-finite doubles as strings, not JSON null.
fn double(value: f64) -> Value {
    if value.is_nan() {
        json!("NaN")
    } else if value == f64::INFINITY {
        json!("Infinity")
    } else if value == f64::NEG_INFINITY {
        json!("-Infinity")
    } else {
        json!(value)
    }
}

struct Collection {
    time: u128,
    counters: BTreeMap<(String, Labels), i64>,
}

impl Collection {
    fn new() -> Self {
        Self {
            time: now_nanos(),
            counters: BTreeMap::new(),
        }
    }
}

pub struct OpenTelemetryReporter {
    config: OpenTelemetryReporterConfig,
    endpoint: Endpoint,
    started: u128,
    previous: Mutex<Collection>,
}

impl OpenTelemetryReporter {
    pub fn new(mut config: OpenTelemetryReporterConfig) -> Result<Self> {
        let endpoint = Endpoint::parse(&config.endpoint)?;
        validate_headers(&config.headers)?;
        if config.timeout.is_zero() || config.service_name.is_empty() {
            return Err(RhError::new(
                ErrorCode::Config,
                "OTLP requires a service name and a positive timeout",
            ));
        }
        config
            .resource_attributes
            .insert("service.name".into(), config.service_name.clone());
        let previous = Collection::new();
        Ok(Self {
            config,
            endpoint,
            started: previous.time,
            previous: Mutex::new(previous),
        })
    }

    /// Preview a collection without committing its counter deltas.
    pub async fn payload(&self, snapshot: &MetricsSnapshot) -> Value {
        let previous = self.previous.lock().await;
        self.collect(snapshot, &previous).0
    }

    fn collect(&self, snapshot: &MetricsSnapshot, previous: &Collection) -> (Value, Collection) {
        let mut current = Collection::new();
        let mut groups: BTreeMap<_, Vec<Value>> = BTreeMap::new();
        for sample in snapshot.readings() {
            let name = format!("{}{}", self.config.metric_prefix, sample.scoped_name);
            let mut labels: Labels = sample
                .labels
                .iter()
                .map(|(k, v)| (variable_name(k).to_owned(), v.clone()))
                .collect();
            if !sample.scope.is_empty() {
                labels
                    .entry("flink.scope".into())
                    .or_insert_with(|| sample.scope.to_owned());
            }
            let point = json!({"attributes": attributes(&labels), "timeUnixNano": current.time.to_string()});
            let mut gauge = |name, value| {
                let mut data = point.clone();
                data["asDouble"] = double(value);
                groups.entry((name, "gauge")).or_default().push(data);
            };
            let (name, count) = match sample.value {
                ReadingValue::Counter(n) => (name, n),
                ReadingValue::Gauge(v) => {
                    gauge(name, v);
                    continue;
                }
                ReadingValue::Meter { rate, count } => {
                    gauge(format!("{name}.rate"), rate);
                    (format!("{name}.count"), count)
                }
                ReadingValue::Histogram {
                    count,
                    quantiles,
                    statistics,
                } => {
                    let mut data = point;
                    data["startTimeUnixNano"] = json!(self.started.to_string());
                    data["count"] = json!(count.to_string());
                    let mut values = Vec::new();
                    if let Some(stats) = statistics {
                        data["sum"] = double(stats.sum as f64);
                        if count > 0 {
                            values.push(json!({"quantile":0.0,"value":stats.min}));
                        }
                    }
                    values.extend(
                        quantiles
                            .iter()
                            .map(|&(q, v)| json!({"quantile":q,"value":double(v)})),
                    );
                    if let Some(stats) = statistics.filter(|_| count > 0) {
                        values.push(json!({"quantile":1.0,"value":stats.max}));
                    }
                    data["quantileValues"] = Value::Array(values);
                    groups.entry((name, "summary")).or_default().push(data);
                    continue;
                }
            };
            let key = (name.clone(), labels);
            let old = previous.counters.get(&key).copied().unwrap_or(0);
            current.counters.insert(key, count);
            // As in Flink, a decrease resets the baseline. Never send a
            // negative delta for a monotonic OTLP sum.
            if let Some(delta) = count.checked_sub(old).filter(|&delta| delta >= 0) {
                let mut data = point;
                data["startTimeUnixNano"] = json!(previous.time.to_string());
                data["asInt"] = json!(delta.to_string());
                groups.entry((name, "sum")).or_default().push(data);
            }
        }
        let metrics: Vec<_> = groups
            .into_iter()
            .map(|((name, kind), points)| {
                let mut metric = json!({"name":name});
                metric[kind] = if kind == "sum" {
                    json!({"aggregationTemporality":1, "isMonotonic":true, "dataPoints":points})
                } else {
                    json!({"dataPoints":points})
                };
                metric
            })
            .collect();
        let body = json!({"resourceMetrics":[{
            "resource":{"attributes":attributes(&self.config.resource_attributes)},
            "scopeMetrics":[{
                "scope":{"name":"io.confluent.flink.common.metrics"},
                "metrics":metrics
            }]
        }]});
        (body, current)
    }

    /// Serialize overlapping exports so they cannot acknowledge the same delta.
    pub async fn flush(&self, snapshot: &MetricsSnapshot) -> Result<()> {
        timeout(self.config.timeout, async {
            let mut previous = self.previous.lock().await;
            let (body, current) = self.collect(snapshot, &previous);
            self.post(&body.to_string()).await?;
            *previous = current;
            Ok(())
        })
        .await
        .map_err(|_| RhError::new(ErrorCode::Network, "OTLP HTTP request timed out"))?
    }

    async fn post(&self, body: &str) -> Result<()> {
        let endpoint = &self.endpoint;
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port)).await?;
        let mut head = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
            endpoint.path, endpoint.authority, body.len()
        );
        for (name, value) in &self.config.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(body.as_bytes()).await?;
        let mut reader = BufReader::new(stream);
        loop {
            let line = http::first_line(&mut reader).await?;
            let mut parts = line.split(' ');
            let status = match (parts.next(), parts.next()) {
                (Some("HTTP/1.0" | "HTTP/1.1"), Some(digits))
                    if digits.len() == 3 && digits.bytes().all(|b| b.is_ascii_digit()) =>
                {
                    digits.parse::<u16>().ok()
                }
                _ => None,
            };
            match status {
                Some(200..=299) => return Ok(()),
                Some(100 | 102..=199) => continue,
                Some(code) => {
                    return Err(RhError::new(
                        ErrorCode::Network,
                        format!("OTLP HTTP status {code}"),
                    ))
                }
                None => {
                    return Err(RhError::new(
                        ErrorCode::Network,
                        "invalid OTLP HTTP status line",
                    ))
                }
            }
        }
    }
}

impl MetricReporter for OpenTelemetryReporter {
    fn name(&self) -> &str {
        "otel"
    }

    fn open(&mut self, config: &ReporterConfig) -> Result<()> {
        if self.config.metric_prefix.is_empty() {
            self.config.metric_prefix.clone_from(&config.prefix);
        }
        Ok(())
    }

    /// Blocks until the HTTP result is known. Use [`Self::flush`] in async
    /// code, especially if the collector runs on the same executor.
    fn report(&self, snapshot: &MetricsSnapshot) -> Result<()> {
        let run = || {
            let runtime = Builder::new_current_thread().enable_all().build()?;
            let result = runtime.block_on(self.flush(snapshot));
            runtime.shutdown_background();
            result
        };
        if Handle::try_current().is_err() {
            return run();
        }
        // A nested block_on would panic on a Tokio executor thread.
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .spawn_scoped(scope, run)?
                .join()
                .map_err(|_| RhError::new(ErrorCode::Internal, "OTLP reporting thread failed"))?
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_http_dns_and_bracketed_ipv6_endpoints() -> Result<()> {
        let endpoint = Endpoint::parse("http://collector.local")?;
        assert_eq!(endpoint.host, "collector.local");
        assert_eq!(endpoint.port, 80);
        assert_eq!(endpoint.path, "/v1/metrics");
        let endpoint = Endpoint::parse("http://[::1]:4318/push?tenant=a%20b")?;
        assert_eq!(endpoint.host, "::1");
        assert_eq!(endpoint.authority, "[::1]:4318");
        assert_eq!(endpoint.port, 4318);
        assert_eq!(endpoint.path, "/push?tenant=a%20b");
        Ok(())
    }
}
