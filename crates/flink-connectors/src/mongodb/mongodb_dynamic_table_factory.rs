use super::{
    serialization, MongoConfig, MongoDeliveryGuarantee, MongoPartitionStrategy, MongoSink,
    MongoSource, MongoStore, MongoWriteOperation,
};
use crate::common::{factory, invalid, keys, number, project, required};
use crate::{
    CommitRequest, Committer, InputStatus, ReaderOutput, Sink, SinkWriter, Source, SourceReader,
    SplitEnumerator,
};
use flink_formats::JsonFormatFactory;
use flink_table_common::{
    ChangelogMode, DeserializationFormatFactory, DynamicTableFactoryContext as Context,
    DynamicTableSink, DynamicTableSinkFactory, DynamicTableSource, DynamicTableSourceFactory,
    FactoryUtil, RowData, RowDataDeserializer, RowDataSerializer, RowKind, Schema,
    SerializationFormatFactory,
};
use rh_common_error::Result;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// A named mem:// cluster is shared by both factory roles in one registry.
#[derive(Default)]
pub struct MongoDynamicTableFactory {
    stores: Mutex<BTreeMap<String, MongoStore>>,
}

factory!(
    MongoDynamicTableFactory,
    "mongodb",
    ["uri", "database", "collection"],
    [
        "scan.fetch-size",
        "scan.partition.strategy",
        "scan.partition.record-size",
        "scan.partition.samples",
        "scan.filter",
        "scan.projection",
        "sink.buffer-flush.max-rows",
        "sink.buffer-flush.interval",
        "sink.max-retries",
        "sink.retry-backoff",
        "sink.delivery-guarantee",
        "sink.flush-on-checkpoint"
    ]
);

fn milliseconds(c: &Context, key: &str, default: u64) -> Result<u64> {
    let Some(value) = c.options().get(key) else {
        return Ok(default);
    };
    let value = value.trim();
    let (n, unit) = value.split_at(value.bytes().take_while(u8::is_ascii_digit).count());
    let scale = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "ms" => 1,
        "s" => 1_000,
        "m" | "min" => 60_000,
        "h" => 3_600_000,
        _ => return Err(invalid(format!("invalid unit for {key}"))),
    };
    n.parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .ok_or_else(|| invalid(format!("invalid {key}")))
}

impl MongoDynamicTableFactory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn config(&self, c: &Context) -> Result<MongoConfig> {
        FactoryUtil::validate_factory_options(self, c.options())?;
        let mut config = MongoConfig::new(
            required(c, "uri")?,
            required(c, "database")?,
            required(c, "collection")?,
        );
        config.fetch_size = number(c, "scan.fetch-size", config.fetch_size)?;
        if let Some(strategy) = c.options().get("scan.partition.strategy") {
            config.partition_strategy = MongoPartitionStrategy::parse(strategy)?;
        }
        config.partition_record_size = number(
            c,
            "scan.partition.record-size",
            config.partition_record_size,
        )?;
        config.partition_samples = number(c, "scan.partition.samples", config.partition_samples)?;
        if let Some(filter) = c.options().get("scan.filter") {
            config.filter =
                serde_json::from_str(filter).map_err(|_| invalid("invalid scan.filter JSON"))?;
        }
        if let Some(projection) = c.options().get("scan.projection") {
            let fields: Vec<_> = projection
                .split(',')
                .map(|name| name.trim().to_owned())
                .collect();
            if fields
                .iter()
                .any(|name| c.schema().index_of(name).is_none())
            {
                return Err(invalid("unknown scan.projection column"));
            }
            config.projection = Some(fields);
        }
        config.batch_size = number(c, "sink.buffer-flush.max-rows", config.batch_size)?;
        config.batch_interval_ms =
            milliseconds(c, "sink.buffer-flush.interval", config.batch_interval_ms)?;
        config.max_retries = number(c, "sink.max-retries", config.max_retries)?;
        config.retry_backoff_ms = milliseconds(c, "sink.retry-backoff", config.retry_backoff_ms)?;
        if let Some(guarantee) = c.options().get("sink.delivery-guarantee") {
            config.delivery_guarantee = MongoDeliveryGuarantee::parse(guarantee)?;
        }
        if let Some(flag) = c.options().get("sink.flush-on-checkpoint") {
            config.flush_on_checkpoint = flag
                .to_ascii_lowercase()
                .parse()
                .map_err(|_| invalid("invalid sink.flush-on-checkpoint boolean"))?;
        }
        if let Some(name) = config.uri.strip_prefix("mem://") {
            if name.is_empty()
                || name.contains(char::is_whitespace)
                || name.contains(['/', '?', '#'])
            {
                return Err(invalid("expected a single named mem:// MongoDB store"));
            }
            config.validate_common()?;
        } else {
            config.validate()?;
        }
        Ok(config)
    }

    fn store(&self, config: &MongoConfig) -> Option<MongoStore> {
        let name = config.uri.strip_prefix("mem://")?;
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

impl DynamicTableSourceFactory for MongoDynamicTableFactory {
    fn create_dynamic_table_source(&self, c: &Context) -> Result<Box<dyn DynamicTableSource>> {
        let config = self.config(c)?;
        let format = JsonFormatFactory.create_decoding_format(c, &Default::default())?;
        let decoder = match &config.projection {
            Some(fields) => {
                // find has already removed all other fields, including any
                // non-null columns that are absent from the projection.
                let columns = fields
                    .iter()
                    .map(|name| {
                        let index = c.schema().index_of(name).unwrap();
                        c.schema().columns[index].clone()
                    })
                    .collect();
                format.create_runtime_decoder(&Schema::new(columns))?
            }
            None => format.create_runtime_decoder(c.schema())?,
        };
        let source = match self.store(&config) {
            Some(store) => MongoSource::with_store(config, store)?,
            None => MongoSource::new(config)?,
        };
        Ok(Box::new(MongoTableSource { source, decoder }))
    }
}

struct MongoTableSource {
    source: MongoSource,
    decoder: Box<dyn RowDataDeserializer>,
}

struct RowOutput<'a> {
    decoder: &'a dyn RowDataDeserializer,
    rows: Vec<RowData>,
}

impl ReaderOutput<Value> for RowOutput<'_> {
    fn collect(&mut self, document: Value, _: Option<i64>) -> Result<()> {
        let bytes = serde_json::to_vec(&document).map_err(serialization)?;
        let row = self
            .decoder
            .deserialize(&bytes)?
            .ok_or_else(|| serialization("missing decoded MongoDB document"))?;
        self.rows.push(row);
        Ok(())
    }
}

impl DynamicTableSource for MongoTableSource {
    fn as_summary_string(&self) -> String {
        "mongodb".into()
    }

    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }

    fn scan_rows(&self) -> Result<Vec<RowData>> {
        let mut enumerator = self.source.create_enumerator()?;
        let mut reader = self.source.create_reader()?;
        let mut output = RowOutput {
            decoder: self.decoder.as_ref(),
            rows: Vec::new(),
        };
        loop {
            match reader.poll_next(&mut output)? {
                InputStatus::MoreAvailable => (),
                InputStatus::NothingAvailable => {
                    enumerator.handle_split_request(0)?.assign_to(&mut reader)?
                }
                InputStatus::EndOfInput => return Ok(output.rows),
            }
        }
    }
}

impl DynamicTableSinkFactory for MongoDynamicTableFactory {
    fn create_dynamic_table_sink(&self, c: &Context) -> Result<Box<dyn DynamicTableSink>> {
        let config = self.config(c)?;
        let sink = match self.store(&config) {
            Some(store) => MongoSink::with_store(config, store)?,
            None => MongoSink::new(config)?,
        };
        let format = JsonFormatFactory.create_encoding_format(c, &Default::default())?;
        let keys = keys(c.schema())?;
        if let Some(id) = c.schema().index_of("_id") {
            if !keys.is_empty() && keys != [id] {
                return Err(invalid(
                    "a declared _id must be the sole MongoDB primary key",
                ));
            }
        }
        let key_schema = Schema::new(
            keys.iter()
                .map(|&i| c.schema().columns[i].clone())
                .collect(),
        );
        Ok(Box::new(MongoTableSink {
            sink,
            encoder: format.create_runtime_encoder(c.schema())?,
            key_encoder: format.create_runtime_encoder(&key_schema)?,
            keys,
            key_names: c.schema().primary_key.clone(),
        }))
    }
}

struct MongoTableSink {
    sink: MongoSink,
    encoder: Box<dyn RowDataSerializer>,
    key_encoder: Box<dyn RowDataSerializer>,
    keys: Vec<usize>,
    key_names: Vec<String>,
}

impl MongoTableSink {
    fn operation(&self, row: &RowData) -> Result<MongoWriteOperation> {
        if row.kind == RowKind::UpdateBefore
            || (self.keys.is_empty() && row.kind != RowKind::Insert)
        {
            return Err(invalid("unsupported MongoDB changelog row"));
        }
        // A delete may contain nulls in otherwise required non-key fields.
        let (mut data, encoder) = if row.kind == RowKind::Delete {
            (project(row, &self.keys)?, &self.key_encoder)
        } else {
            (row.clone(), &self.encoder)
        };
        data.kind = RowKind::Insert;
        let document: Value =
            serde_json::from_slice(&encoder.serialize(&data)?).map_err(serialization)?;
        if self.keys.is_empty() {
            return Ok(MongoWriteOperation::insert_one(document));
        }
        if self.key_names.iter().any(|name| document[name].is_null()) {
            return Err(invalid("null MongoDB primary key"));
        }
        // Preserve key types. A compound key becomes a subdocument so field
        // values containing delimiters cannot collide.
        let id = if let [name] = self.key_names.as_slice() {
            document[name].clone()
        } else {
            Value::Object(
                self.key_names
                    .iter()
                    .map(|name| (name.clone(), document[name].clone()))
                    .collect(),
            )
        };
        if row.kind == RowKind::Delete {
            Ok(MongoWriteOperation::delete_one(
                serde_json::json!({"_id": id}),
            ))
        } else {
            Ok(MongoWriteOperation::upsert_by_id(id, document))
        }
    }
}

impl DynamicTableSink for MongoTableSink {
    fn as_summary_string(&self) -> String {
        "mongodb".into()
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
            writer.write(&self.operation(row)?, None)?;
        }
        writer.flush(true)?;
        let mut requests: Vec<_> = writer
            .prepare_commit()?
            .into_iter()
            .map(CommitRequest::new)
            .collect();
        let mut committer = self.sink.create_committer()?.unwrap();
        if let Err(error) = committer.commit(&mut requests) {
            for request in requests {
                if request.committable.transaction_id.is_some() {
                    let _ = committer.abort(&request.committable);
                }
            }
            return Err(error);
        }
        writer.close()?;
        Ok(rows.len() as u64)
    }
}
