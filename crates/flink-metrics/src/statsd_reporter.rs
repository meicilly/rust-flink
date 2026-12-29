//! StatsD datagrams. Each packet contains one or more complete metric lines.

use crate::{
    snapshot::variable_name, Labels, MetricReporter, MetricsSnapshot, ReadingValue, ReporterConfig,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use tokio::net::UdpSocket as AsyncUdpSocket;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatsDTagFormat {
    /// Classic StatsD, with no tags.
    None,
    /// Append `|#key:value,key:value` after the metric type.
    DogStatsD,
    /// Place `,key=value,key=value` immediately after the metric name.
    InfluxDb,
}

#[derive(Clone, Debug)]
pub struct StatsDReporterConfig {
    pub host: String,
    pub port: u16,
    pub prefix: String,
    pub max_packet_size: usize,
    pub tag_format: StatsDTagFormat,
    /// Restrict identifiers to ASCII letters, digits, dots, underscores and
    /// hyphens. Protocol separators and whitespace are always replaced.
    pub sanitize: bool,
}

impl Default for StatsDReporterConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 8125,
            prefix: String::new(),
            max_packet_size: 1432,
            tag_format: StatsDTagFormat::DogStatsD,
            sanitize: true,
        }
    }
}

pub struct StatsDReporter {
    config: StatsDReporterConfig,
    remote: SocketAddr,
    socket: UdpSocket,
}

impl StatsDReporter {
    pub fn new(config: StatsDReporterConfig) -> Result<Self> {
        if config.host.is_empty()
            || config.port == 0
            || !(1..=65507).contains(&config.max_packet_size)
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid StatsD host, port or UDP packet size",
            ));
        }
        let remote = (config.host.as_str(), config.port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| RhError::new(ErrorCode::Config, "StatsD host has no addresses"))?;
        let socket = UdpSocket::bind(bind_addr(remote))?;
        Ok(Self {
            config,
            remote,
            socket,
        })
    }

    fn sanitize(&self, raw: &str) -> String {
        raw.chars()
            .map(|c| {
                let allowed = if self.config.sanitize {
                    c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')
                } else {
                    !(c.is_whitespace() || c.is_control() || ":|@,#=".contains(c))
                };
                if allowed {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    }

    fn tags(&self, labels: &Labels) -> (String, String) {
        let separator = match self.config.tag_format {
            StatsDTagFormat::None => return (String::new(), String::new()),
            StatsDTagFormat::DogStatsD => ':',
            StatsDTagFormat::InfluxDb => '=',
        };
        let tags = labels
            .iter()
            .map(|(key, value)| {
                format!(
                    "{}{separator}{}",
                    self.sanitize(variable_name(key)),
                    self.sanitize(value)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        if tags.is_empty() {
            (String::new(), String::new())
        } else if self.config.tag_format == StatsDTagFormat::DogStatsD {
            (String::new(), format!("|#{tags}"))
        } else {
            (format!(",{tags}"), String::new())
        }
    }

    pub fn format_lines(&self, snapshot: &MetricsSnapshot) -> Vec<String> {
        let mut lines = Vec::new();
        let prefix = self.config.prefix.trim_end_matches('.');
        for sample in snapshot.readings() {
            let name = if prefix.is_empty() {
                self.sanitize(sample.scoped_name)
            } else {
                self.sanitize(&format!("{prefix}.{}", sample.scoped_name))
            };
            let (before, after) = self.tags(sample.labels);
            let mut emit = |suffix: &str, value: String, kind: &str| {
                // StatsD treats a signed gauge as a relative change.
                if kind == "g" && value.starts_with('-') {
                    lines.push(format!("{name}{suffix}{before}:0|g{after}"));
                }
                lines.push(format!("{name}{suffix}{before}:{value}|{kind}{after}"));
            };
            match sample.value {
                ReadingValue::Counter(n) => emit("", n.to_string(), "c"),
                ReadingValue::Gauge(x) => emit("", x.to_string(), "g"),
                ReadingValue::Meter { count, rate } => {
                    emit(".rate", rate.to_string(), "g");
                    emit(".count", count.to_string(), "c");
                }
                ReadingValue::Histogram {
                    count,
                    quantiles,
                    statistics,
                } => {
                    emit(".count", count.to_string(), "g");
                    if let Some(stats) = statistics.filter(|_| count > 0) {
                        emit(".min", stats.min.to_string(), "g");
                        emit(".max", stats.max.to_string(), "g");
                        emit(".mean", stats.mean.to_string(), "g");
                        emit(".stddev", stats.stddev.to_string(), "g");
                    }
                    for &(q, value) in quantiles {
                        let percentile = if q == 0.999 {
                            999
                        } else {
                            (q * 100.0).round() as u16
                        };
                        emit(&format!(".p{percentile}"), value.to_string(), "g");
                    }
                }
            }
        }
        lines
    }

    /// Reject a line longer than the configured limit before any packets
    /// are sent. A line split across datagrams is not a valid StatsD message.
    pub fn packets(&self, snapshot: &MetricsSnapshot) -> Result<Vec<String>> {
        let mut packets: Vec<String> = Vec::new();
        for line in self.format_lines(snapshot) {
            if line.len() > self.config.max_packet_size {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!(
                        "StatsD line of {} bytes exceeds max_packet_size {}",
                        line.len(),
                        self.config.max_packet_size
                    ),
                ));
            }
            if let Some(packet) = packets
                .last_mut()
                .filter(|p| p.len() + line.len() < self.config.max_packet_size)
            {
                packet.push('\n');
                packet.push_str(&line);
            } else {
                packets.push(line);
            }
        }
        Ok(packets)
    }

    pub async fn flush(&self, snapshot: &MetricsSnapshot) -> Result<()> {
        let packets = self.packets(snapshot)?;
        let socket = AsyncUdpSocket::bind(bind_addr(self.remote)).await?;
        for packet in packets {
            socket.send_to(packet.as_bytes(), self.remote).await?;
        }
        Ok(())
    }
}

fn bind_addr(remote: SocketAddr) -> &'static str {
    if remote.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    }
}

impl MetricReporter for StatsDReporter {
    fn name(&self) -> &str {
        "statsd"
    }

    fn open(&mut self, config: &ReporterConfig) -> Result<()> {
        if self.config.prefix.is_empty() {
            self.config.prefix.clone_from(&config.prefix);
        }
        Ok(())
    }

    fn report(&self, snapshot: &MetricsSnapshot) -> Result<()> {
        for packet in self.packets(snapshot)? {
            self.socket.send_to(packet.as_bytes(), self.remote)?;
        }
        Ok(())
    }
}
