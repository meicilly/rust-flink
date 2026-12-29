//! An in-process MBean server with an optional read-only JSON bridge.

use crate::{
    http::{Response, Server},
    object_name::NamePattern,
    snapshot::variable_name,
    Labels, MetricReading, MetricReporter, MetricsSnapshot, ObjectName, ReadingValue,
    ReporterConfig,
};
use parking_lot::RwLock;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc};
use tokio::net::ToSocketAddrs;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum JmxAttributeValue {
    Long(i64),
    Unsigned(u64),
    Double(f64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum JmxMBeanType {
    Counter,
    Gauge,
    Histogram,
    Meter,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct JmxMBean {
    pub object_name: ObjectName,
    pub mbean_type: JmxMBeanType,
    pub attributes: BTreeMap<String, JmxAttributeValue>,
}

impl JmxMBean {
    fn from_reading(object_name: ObjectName, value: ReadingValue<'_>) -> Self {
        use JmxAttributeValue::{Double, Long, Unsigned};
        let mut attributes = BTreeMap::new();
        let mbean_type = match value {
            ReadingValue::Counter(n) => {
                attributes.insert("Count".into(), Long(n));
                JmxMBeanType::Counter
            }
            ReadingValue::Gauge(value) => {
                attributes.insert("Value".into(), Double(value));
                JmxMBeanType::Gauge
            }
            ReadingValue::Meter { count, rate } => {
                attributes.insert("Count".into(), Long(count));
                attributes.insert("Rate".into(), Double(rate));
                JmxMBeanType::Meter
            }
            ReadingValue::Histogram {
                count,
                quantiles,
                statistics,
            } => {
                attributes.insert("Count".into(), Unsigned(count));
                if let Some(stats) = statistics.filter(|_| count > 0) {
                    attributes.insert("Min".into(), Long(stats.min));
                    attributes.insert("Max".into(), Long(stats.max));
                    attributes.insert("Mean".into(), Double(stats.mean));
                    attributes.insert("StdDev".into(), Double(stats.stddev));
                }
                for &(q, value) in quantiles {
                    let p = if q == 0.999 {
                        999
                    } else {
                        (q * 100.0).round() as u16
                    };
                    if p == 50 {
                        attributes.insert("Median".into(), Double(value));
                    }
                    attributes.insert(format!("{p}thPercentile"), Double(value));
                }
                JmxMBeanType::Histogram
            }
        };
        Self {
            object_name,
            mbean_type,
            attributes,
        }
    }
}

type Tree = BTreeMap<ObjectName, JmxMBean>;

/// Clones share one current tree. Readers keep an immutable snapshot while a
/// subsequent report builds and publishes the next tree.
#[derive(Clone, Default)]
pub struct JmxMBeanServer {
    tree: Arc<RwLock<Arc<Tree>>>,
}

impl JmxMBeanServer {
    pub fn get(&self, name: &str) -> Option<JmxMBean> {
        self.tree
            .read()
            .get(&name.parse::<ObjectName>().ok()?)
            .cloned()
    }

    pub fn list(&self) -> Vec<JmxMBean> {
        let tree = self.tree.read().clone();
        tree.values().cloned().collect()
    }

    /// A trailing ,* permits additional properties, as in JMX ObjectName
    /// queries. For example, org.apache.flink.*:job_name=batch-?,* .
    pub fn query(&self, pattern: &str) -> Result<Vec<JmxMBean>> {
        let pattern = NamePattern::parse(pattern)?;
        let tree = self.tree.read().clone();
        Ok(tree
            .values()
            .filter(|bean| pattern.matches(&bean.object_name))
            .cloned()
            .collect())
    }

    pub fn snapshot_json(&self) -> Value {
        json!({"beans": self.list()})
    }
}

#[derive(Debug, Clone)]
pub struct JmxReporterConfig {
    pub domain_prefix: String,
    pub metric_prefix: String,
}

impl Default for JmxReporterConfig {
    fn default() -> Self {
        Self {
            domain_prefix: "org.apache.flink".into(),
            metric_prefix: String::new(),
        }
    }
}

#[derive(Clone, Default)]
pub struct JmxReporter {
    config: JmxReporterConfig,
    server: JmxMBeanServer,
}

impl JmxReporter {
    pub fn new(config: JmxReporterConfig) -> Result<Self> {
        if config.domain_prefix.is_empty() || config.domain_prefix.contains([':', '\n', '*', '?']) {
            return Err(RhError::new(ErrorCode::Config, "invalid JMX domain prefix"));
        }
        Ok(Self {
            config,
            server: JmxMBeanServer::default(),
        })
    }

    pub fn server(&self) -> JmxMBeanServer {
        self.server.clone()
    }

    fn object_name(&self, sample: &MetricReading<'_>) -> Result<ObjectName> {
        let mut domain = self.config.domain_prefix.clone();
        if !sample.scope.is_empty() {
            domain.push('.');
            domain.push_str(&sanitize(sample.scope));
        }
        let mut properties = Labels::from([(
            "name".into(),
            format!("{}{}", self.config.metric_prefix, sample.name),
        )]);
        for (raw, value) in sample.labels {
            let mut key = sanitize(variable_name(raw));
            if key.is_empty() {
                key.push('_');
            }
            while properties.contains_key(&key) {
                key.insert_str(0, "label_");
            }
            properties.insert(key, value.clone());
        }
        ObjectName::new(domain, properties)
    }
}

fn sanitize(raw: &str) -> String {
    raw.chars()
        .map(|c| match c {
            ':' | '\n' | ',' | '=' | '*' | '?' | '"' | ' ' => '_',
            _ => c,
        })
        .collect()
}

impl MetricReporter for JmxReporter {
    fn name(&self) -> &str {
        "jmx"
    }

    fn open(&mut self, config: &ReporterConfig) -> Result<()> {
        if self.config.metric_prefix.is_empty() {
            self.config.metric_prefix.clone_from(&config.prefix);
        }
        Ok(())
    }

    fn report(&self, snapshot: &MetricsSnapshot) -> Result<()> {
        let mut next = Tree::new();
        for sample in snapshot.readings() {
            let name = self.object_name(&sample)?;
            let bean = JmxMBean::from_reading(name.clone(), sample.value);
            if next.insert(name, bean).is_some() {
                return Err(RhError::new(
                    ErrorCode::Config,
                    "duplicate JMX ObjectName after sanitization",
                ));
            }
        }
        *self.server.tree.write() = Arc::new(next);
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        *self.server.tree.write() = Arc::default();
        Ok(())
    }
}

pub struct JmxHttpBridge(Server);

impl JmxHttpBridge {
    pub async fn bind(addr: impl ToSocketAddrs, server: JmxMBeanServer) -> Result<Self> {
        let listener = Server::bind(addr, move |path, query| {
            if path != "/jmx" {
                return Response::error("404 Not Found");
            }
            let body = match query.split('&').find_map(|pair| pair.strip_prefix("qry=")) {
                None => server.snapshot_json(),
                Some(raw) => match decode(raw).and_then(|pattern| server.query(&pattern).ok()) {
                    Some(beans) => json!({"beans": beans}),
                    None => return Response::error("400 Bad Request"),
                },
            };
            Response::ok("application/json; charset=utf-8", body.to_string())
        })
        .await?;
        Ok(Self(listener))
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.0.local_addr()
    }

    pub async fn shutdown(self) -> Result<()> {
        self.0.shutdown().await
    }
}

fn decode(raw: &str) -> Option<String> {
    let mut bytes = raw.bytes();
    let mut decoded = Vec::with_capacity(raw.len());
    while let Some(byte) = bytes.next() {
        decoded.push(match byte {
            b'+' => b' ',
            b'%' => {
                let high = char::from(bytes.next()?).to_digit(16)?;
                let low = char::from(bytes.next()?).to_digit(16)?;
                (high * 16 + low) as u8
            }
            _ => byte,
        });
    }
    String::from_utf8(decoded).ok()
}
