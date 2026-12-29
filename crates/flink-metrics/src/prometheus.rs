//! Prometheus text exposition format 0.0.4.

use crate::{
    snapshot::variable_name, Labels, MetricReading, MetricReporter, MetricsSnapshot,
    PrometheusExporterConfig, ReadingValue, ReporterConfig,
};
use parking_lot::RwLock;
use rh_common_error::Result;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{Display, Write},
    sync::Arc,
};

/// Clones share the last completed payload, so callers can keep a read handle
/// when transferring ownership of a reporter to the registry.
#[derive(Default, Clone)]
pub struct PrometheusReporter {
    payload: Arc<RwLock<String>>,
    config: Option<PrometheusExporterConfig>,
}

impl PrometheusReporter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_config(config: PrometheusExporterConfig) -> Self {
        Self {
            config: Some(config),
            ..Self::default()
        }
    }

    pub fn last_rendered(&self) -> String {
        self.payload.read().clone()
    }

    pub fn render(&self, snapshot: &MetricsSnapshot) -> String {
        let mut families: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for sample in snapshot.readings() {
            let kind = match sample.value {
                ReadingValue::Counter(_) => "counter",
                ReadingValue::Gauge(_) => "gauge",
                ReadingValue::Histogram { .. } => "summary",
                ReadingValue::Meter { count, rate } => {
                    for (suffix, kind, value) in [
                        ("_rate", "gauge", ReadingValue::Gauge(rate)),
                        ("_count", "counter", ReadingValue::Counter(count)),
                    ] {
                        families
                            .entry((sample.scoped_name, suffix, kind))
                            .or_default()
                            .push(MetricReading { value, ..sample });
                    }
                    continue;
                }
            };
            families
                .entry((sample.scoped_name, "", kind))
                .or_default()
                .push(sample);
        }

        let prefix = self
            .config
            .as_ref()
            .map_or("", |cfg| cfg.metric_prefix.as_str());
        let mut used = BTreeSet::new();
        let mut sorted = BTreeMap::new();
        for ((raw_name, suffix, kind), samples) in families {
            let help = format!("{raw_name}{suffix}");
            let reserved: &[&str] = if kind != "summary" {
                &[]
            } else if samples.iter().any(|s| {
                matches!(
                    s.value,
                    ReadingValue::Histogram {
                        statistics: Some(_),
                        ..
                    }
                )
            }) {
                &["_count", "_sum"]
            } else {
                &["_count"]
            };
            let name = unique_name(
                sanitize(&format!("{prefix}{help}"), true),
                &mut used,
                reserved,
            );
            sorted.insert(name, (help, kind, samples));
        }
        let mut output = String::new();
        for (name, (help, kind, samples)) in sorted {
            writeln!(output, "# HELP {name} {}", escape(&help, false)).unwrap();
            writeln!(output, "# TYPE {name} {kind}").unwrap();
            render_family(&mut output, &name, kind, samples, self.config.as_ref());
        }
        output
    }
}

impl MetricReporter for PrometheusReporter {
    fn name(&self) -> &str {
        "prometheus"
    }

    fn open(&mut self, config: &ReporterConfig) -> Result<()> {
        // The original, unconfigured text reporter ignores registry prefixes.
        if let Some(exporter) = &mut self.config {
            if exporter.metric_prefix.is_empty() {
                exporter.metric_prefix.clone_from(&config.prefix);
            }
        }
        Ok(())
    }

    fn report(&self, snapshot: &MetricsSnapshot) -> Result<()> {
        let payload = self.render(snapshot);
        *self.payload.write() = payload;
        Ok(())
    }
}

fn sanitize(raw: &str, metric: bool) -> String {
    let mut name = String::new();
    if raw.is_empty() || raw.starts_with(|c: char| c.is_ascii_digit()) {
        name.push('_');
    }
    for c in raw.chars() {
        if c.is_ascii_alphanumeric() || c == '_' || (metric && c == ':') {
            name.push(c);
        } else {
            name.push('_');
        }
    }
    name
}

// Distinct raw names can sanitize to the same identifier. Reserve a summary's
// generated series too, so it can never shadow another family.
fn unique_name(base: String, used: &mut BTreeSet<String>, reserved: &[&str]) -> String {
    let mut name = base.clone();
    let mut suffix = 2;
    while used.contains(&name)
        || reserved
            .iter()
            .any(|suffix| used.contains(&format!("{name}{suffix}")))
    {
        name = format!("{base}_{suffix}");
        suffix += 1;
    }
    used.insert(name.clone());
    for suffix in reserved {
        used.insert(format!("{name}{suffix}"));
    }
    name
}

fn escape(raw: &str, label: bool) -> String {
    let mut escaped = String::with_capacity(raw.len());
    for c in raw.chars() {
        match c {
            '\\' => escaped.push_str("\\\\"),
            '\n' => escaped.push_str("\\n"),
            '"' if label => escaped.push_str("\\\""),
            _ => escaped.push(c),
        }
    }
    escaped
}

fn float(value: f64) -> String {
    if value == f64::INFINITY {
        "+Inf".into()
    } else if value == f64::NEG_INFINITY {
        "-Inf".into()
    } else {
        value.to_string()
    }
}

fn sample_line(out: &mut String, name: &str, labels: &Labels, value: impl Display) {
    out.push_str(name);
    if !labels.is_empty() {
        out.push('{');
        for (i, (key, value)) in labels.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            write!(out, "{key}=\"{}\"", escape(value, true)).unwrap();
        }
        out.push('}');
    }
    writeln!(out, " {value}").unwrap();
}

fn render_family(
    out: &mut String,
    name: &str,
    kind: &str,
    samples: Vec<MetricReading<'_>>,
    config: Option<&PrometheusExporterConfig>,
) {
    // Use the same label mapping throughout a family, including series with
    // different subsets of labels.
    let mut used = BTreeSet::new();
    if kind == "summary" {
        used.insert("quantile".to_owned());
    }
    let mut keys = BTreeMap::new();
    let mut series = BTreeMap::new();
    for sample in samples {
        let mut labels = Labels::new();
        for (key, value) in sample.labels {
            if config
                .and_then(|c| c.include_labels.as_ref())
                .is_some_and(|keys| !keys.contains(key))
            {
                continue;
            }
            let mapped = keys.entry(key).or_insert_with(|| {
                let raw = if config.is_some() {
                    variable_name(key)
                } else {
                    key
                };
                unique_name(sanitize(raw, false), &mut used, &[])
            });
            let value = if config.is_some_and(|c| c.filter_label_value_characters) {
                value
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == ':' {
                            c
                        } else {
                            '_'
                        }
                    })
                    .collect()
            } else {
                value.clone()
            };
            labels.insert(mapped.clone(), value);
        }
        series.insert(labels, sample.value);
    }

    for (mut labels, value) in series {
        match value {
            ReadingValue::Counter(n) => sample_line(out, name, &labels, n),
            ReadingValue::Gauge(x) | ReadingValue::Meter { rate: x, .. } => {
                sample_line(out, name, &labels, float(x))
            }
            ReadingValue::Histogram {
                count,
                quantiles,
                statistics,
            } => {
                for (q, value) in quantiles {
                    labels.insert("quantile".to_owned(), q.to_string());
                    sample_line(out, name, &labels, float(*value));
                }
                labels.remove("quantile");
                sample_line(out, &format!("{name}_count"), &labels, count);
                if let Some(stats) = statistics {
                    sample_line(out, &format!("{name}_sum"), &labels, stats.sum);
                }
            }
        }
    }
}
