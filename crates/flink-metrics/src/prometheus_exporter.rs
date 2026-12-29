//! Pull-based Prometheus exporter, with an optional registry-driven cache.

use crate::{
    http::{Response, Server},
    MetricsRegistry, PrometheusReporter,
};
use rh_common_error::Result;
use std::{collections::BTreeSet, net::SocketAddr, sync::Arc};

const TEXT_FORMAT: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Debug, Clone)]
pub struct PrometheusExporterConfig {
    pub host: String,
    pub port: u16,
    /// Prepended verbatim before Prometheus identifier sanitization.
    pub metric_prefix: String,
    /// Raw label keys to retain. None includes every label.
    pub include_labels: Option<BTreeSet<String>>,
    /// Replace characters outside Flink's [a-zA-Z0-9:_] set in label values.
    /// By default values are preserved and escaped for the wire format.
    pub filter_label_value_characters: bool,
}

impl Default for PrometheusExporterConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 9249,
            metric_prefix: String::new(),
            include_labels: None,
            filter_label_value_characters: false,
        }
    }
}

/// Dropping the handle stops the listener. Use [`Self::shutdown`] to wait
/// for in-flight requests and the release of the listening socket.
pub struct PrometheusHttpExporter(Server);

impl PrometheusHttpExporter {
    /// Read a fresh snapshot for each scrape, including newly registered metrics.
    pub async fn bind(
        config: PrometheusExporterConfig,
        registry: Arc<MetricsRegistry>,
    ) -> Result<Self> {
        let reporter = PrometheusReporter::with_config(config.clone());
        Self::serve(config, move || reporter.render(&registry.snapshot())).await
    }

    /// For push-based scheduling, register the returned reporter with
    /// [`crate::ReporterRegistry`]. Scrapes serve the last complete report.
    pub async fn bind_cached(
        config: PrometheusExporterConfig,
    ) -> Result<(Self, PrometheusReporter)> {
        let reporter = PrometheusReporter::with_config(config.clone());
        let cache = reporter.clone();
        let exporter = Self::serve(config, move || cache.last_rendered()).await?;
        Ok((exporter, reporter))
    }

    async fn serve(
        config: PrometheusExporterConfig,
        scrape: impl Fn() -> String + Send + Sync + 'static,
    ) -> Result<Self> {
        let server = Server::bind(
            (config.host.as_str(), config.port),
            move |path, _| match path {
                "/metrics" => Response::ok(TEXT_FORMAT, scrape()),
                "/" | "/healthz" => Response::ok("text/plain; charset=utf-8", "OK\n".into()),
                _ => Response::error("404 Not Found"),
            },
        )
        .await?;
        Ok(Self(server))
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.0.local_addr()
    }

    pub async fn shutdown(self) -> Result<()> {
        self.0.shutdown().await
    }
}
