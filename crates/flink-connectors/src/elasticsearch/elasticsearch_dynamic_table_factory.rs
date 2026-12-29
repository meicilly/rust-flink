use super::{
    serialization, BulkAction, ElasticsearchConfig, ElasticsearchFailureHandler, ElasticsearchSink,
    ElasticsearchSource, ElasticsearchStore, ElasticsearchVersion,
};
use crate::common::{invalid, keys, number, project, required};
use crate::{CommitRequest, Committer, Sink, SinkWriter};
use flink_formats::JsonFormatFactory;
use flink_table_common::{
    ChangelogMode, ConfigOption, DynamicTableFactory, DynamicTableFactoryContext as Context,
    DynamicTableSink, DynamicTableSinkFactory, DynamicTableSource, DynamicTableSourceFactory,
    Factory, FactoryUtil, RowData, RowDataSerializer, RowKind, Schema, SerializationFormatFactory,
};
use rh_common_error::Result;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Mutex;

pub struct ElasticsearchDynamicTableFactory {
    version: ElasticsearchVersion,
    stores: Mutex<BTreeMap<String, ElasticsearchStore>>,
}

impl Factory for ElasticsearchDynamicTableFactory {
    fn factory_identifier(&self) -> &str {
        self.version.identifier()
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        ["hosts", "index"].map(ConfigOption::new).into()
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        [
            "sink.bulk-flush.max-actions",
            "sink.bulk-flush.max-size",
            "sink.bulk-flush.interval",
            "sink.bulk-flush.back-off.max-retries",
            "sink.bulk-flush.back-off.delay",
            "sink.flush-on-checkpoint",
            "username",
            "password",
            "key-delimiter",
            "failure-handler",
            "scan.fetch-size",
            "scan.shards",
            "scan.query",
            "scan.scroll",
        ]
        .map(ConfigOption::new)
        .into()
    }
}

impl DynamicTableFactory for ElasticsearchDynamicTableFactory {}

fn quantity(c: &Context, key: &str, default: u64, units: &[(&str, u64)]) -> Result<u64> {
    let Some(value) = c.options().get(key) else {
        return Ok(default);
    };
    let value = value.trim();
    let (n, unit) = value.split_at(value.bytes().take_while(u8::is_ascii_digit).count());
    let unit = unit.trim();
    let scale = if unit.is_empty() {
        1
    } else {
        units
            .iter()
            .find(|(name, _)| unit.eq_ignore_ascii_case(name))
            .map(|(_, n)| *n)
            .ok_or_else(|| invalid(format!("invalid unit for {key}")))?
    };
    n.parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .ok_or_else(|| invalid(format!("invalid {key}")))
}

fn flag(c: &Context, key: &str, default: bool) -> Result<bool> {
    match c.options().get(key) {
        None => Ok(default),
        Some(s) if s.eq_ignore_ascii_case("true") => Ok(true),
        Some(s) if s.eq_ignore_ascii_case("false") => Ok(false),
        _ => Err(invalid(format!("invalid boolean for {key}"))),
    }
}

impl ElasticsearchDynamicTableFactory {
    pub fn new(version: ElasticsearchVersion) -> Self {
        Self {
            version,
            stores: Mutex::default(),
        }
    }

    pub fn config(&self, c: &Context) -> Result<ElasticsearchConfig> {
        FactoryUtil::validate_factory_options(self, c.options())?;
        let hosts = required(c, "hosts")?
            .split([';', ','])
            .map(|s| s.trim().to_owned())
            .collect();
        let mut config = ElasticsearchConfig::new(hosts, required(c, "index")?, self.version);
        config.username = c.options().get("username").cloned();
        config.password = c.options().get("password").cloned();
        if let Some(delimiter) = c.options().get("key-delimiter") {
            config.key_delimiter.clone_from(delimiter);
        }
        config.bulk_flush_max_actions = number(
            c,
            "sink.bulk-flush.max-actions",
            config.bulk_flush_max_actions,
        )?;
        config.bulk_flush_max_size_bytes = quantity(
            c,
            "sink.bulk-flush.max-size",
            config.bulk_flush_max_size_bytes as u64,
            &[
                ("b", 1),
                ("kb", 1024),
                ("kib", 1024),
                ("mb", 1 << 20),
                ("mib", 1 << 20),
                ("gb", 1 << 30),
                ("gib", 1 << 30),
            ],
        )?
        .try_into()
        .map_err(|_| invalid("bulk size overflow"))?;
        let times = &[
            ("ms", 1),
            ("s", 1000),
            ("m", 60000),
            ("min", 60000),
            ("h", 3600000),
        ];
        config.bulk_flush_interval_ms = quantity(
            c,
            "sink.bulk-flush.interval",
            config.bulk_flush_interval_ms,
            times,
        )?;
        config.bulk_flush_backoff_delay_ms = quantity(
            c,
            "sink.bulk-flush.back-off.delay",
            config.bulk_flush_backoff_delay_ms,
            times,
        )?;
        config.bulk_flush_backoff_max_retries = number(
            c,
            "sink.bulk-flush.back-off.max-retries",
            config.bulk_flush_backoff_max_retries,
        )?;
        config.flush_on_checkpoint =
            flag(c, "sink.flush-on-checkpoint", config.flush_on_checkpoint)?;
        config.failure_handler = match c.options().get("failure-handler").map(String::as_str) {
            None | Some("fail") => ElasticsearchFailureHandler::Fail,
            Some("ignore") => ElasticsearchFailureHandler::Ignore,
            _ => return Err(invalid("invalid Elasticsearch failure-handler")),
        };
        config.scan_fetch_size = number(c, "scan.fetch-size", config.scan_fetch_size)?;
        config.scan_shards = number(c, "scan.shards", config.scan_shards)?;
        config.scan_scroll = flag(c, "scan.scroll", config.scan_scroll)?;
        if let Some(query) = c.options().get("scan.query") {
            config.query =
                serde_json::from_str(query).map_err(|_| invalid("invalid scan.query JSON"))?;
        }
        if let Some(name) = config.hosts[0].strip_prefix("mem://") {
            if config.hosts.len() != 1 || name.is_empty() || name.contains(char::is_whitespace) {
                return Err(invalid("expected a single named mem:// host"));
            }
            config.validate_common()?;
        } else {
            config.validate()?;
        }
        Ok(config)
    }

    fn store(&self, config: &ElasticsearchConfig) -> Option<ElasticsearchStore> {
        let name = config.hosts[0].strip_prefix("mem://")?;
        Some(
            self.stores
                .lock()
                .unwrap()
                .entry(name.to_owned())
                .or_default()
                .clone(),
        )
    }
}

impl DynamicTableSourceFactory for ElasticsearchDynamicTableFactory {
    fn create_dynamic_table_source(&self, c: &Context) -> Result<Box<dyn DynamicTableSource>> {
        let config = self.config(c)?;
        let source = match self.store(&config) {
            Some(store) => ElasticsearchSource::with_store(config, c.schema().clone(), store)?,
            None => ElasticsearchSource::new(config, c.schema().clone())?,
        };
        Ok(Box::new(source))
    }
}

impl DynamicTableSinkFactory for ElasticsearchDynamicTableFactory {
    fn create_dynamic_table_sink(&self, c: &Context) -> Result<Box<dyn DynamicTableSink>> {
        let config = self.config(c)?;
        let sink = match self.store(&config) {
            Some(store) => ElasticsearchSink::with_store(config, store)?,
            None => ElasticsearchSink::new(config)?,
        };
        let format = JsonFormatFactory.create_encoding_format(c, &Default::default())?;
        let keys = keys(c.schema())?;
        let key_schema = Schema::new(
            keys.iter()
                .map(|&i| c.schema().columns[i].clone())
                .collect(),
        );
        Ok(Box::new(ElasticsearchTableSink {
            sink,
            encoder: format.create_runtime_encoder(c.schema())?,
            key_encoder: format.create_runtime_encoder(&key_schema)?,
            keys,
            key_names: c.schema().primary_key.clone(),
        }))
    }
}

struct ElasticsearchTableSink {
    sink: ElasticsearchSink,
    encoder: Box<dyn RowDataSerializer>,
    key_encoder: Box<dyn RowDataSerializer>,
    keys: Vec<usize>,
    key_names: Vec<String>,
}

impl ElasticsearchTableSink {
    fn action(&self, row: &RowData) -> Result<BulkAction> {
        if row.kind == RowKind::UpdateBefore
            || (self.keys.is_empty() && row.kind != RowKind::Insert)
        {
            return Err(invalid("unsupported Elasticsearch changelog row"));
        }
        // A tombstone may carry only the key, with null non-key columns.
        let (mut data, encoder) = if row.kind == RowKind::Delete {
            (project(row, &self.keys)?, &self.key_encoder)
        } else {
            (row.clone(), &self.encoder)
        };
        data.kind = RowKind::Insert;
        let doc: Value =
            serde_json::from_slice(&encoder.serialize(&data)?).map_err(serialization)?;
        if self.keys.is_empty() {
            return Ok(BulkAction::insert(doc));
        }
        let id = self
            .key_names
            .iter()
            .map(|name| match &doc[name] {
                Value::Null => Err(invalid("null Elasticsearch primary key")),
                Value::String(s) => Ok(s.clone()),
                value => Ok(value.to_string()),
            })
            .collect::<Result<Vec<_>>>()?
            .join(&self.sink.config().key_delimiter);
        if row.kind == RowKind::Delete {
            Ok(BulkAction::delete(id))
        } else {
            Ok(BulkAction::upsert(id, doc))
        }
    }
}

impl DynamicTableSink for ElasticsearchTableSink {
    fn as_summary_string(&self) -> String {
        self.sink.config().version.identifier().into()
    }

    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        if self.keys.is_empty() {
            ChangelogMode::insert_only()
        } else {
            ChangelogMode::upsert()
        }
    }

    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        let mut writer = self.sink.create_writer()?;
        for row in rows {
            writer.write(&self.action(row)?, None)?;
        }
        writer.flush(true)?;
        let mut requests: Vec<_> = writer
            .prepare_commit()?
            .into_iter()
            .map(CommitRequest::new)
            .collect();
        self.sink
            .create_committer()?
            .unwrap()
            .commit(&mut requests)?;
        writer.close()?;
        Ok(requests.iter().map(|r| r.committable.actions).sum())
    }
}
