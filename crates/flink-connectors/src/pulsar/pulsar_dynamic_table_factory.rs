use super::{
    key_hash, PulsarBroker, PulsarDeliveryGuarantee, PulsarMessage, PulsarMessageId,
    PulsarMessageRoutingMode, PulsarSink, PulsarSource, StartCursor, StopCursor, SubscriptionType,
};
use crate::{
    common::{factory, invalid, keys, project, required},
    CommitRequest, Committer, InputStatus, ReaderOutput, Sink, SinkWriter, Source, SourceReader,
    SplitEnumerator,
};
use flink_table_common::{
    ChangelogMode, DynamicTableFactoryContext as Context, DynamicTableSink,
    DynamicTableSinkFactory, DynamicTableSource, DynamicTableSourceFactory, FactoryRegistry,
    FactoryUtil, RowData, RowDataDeserializer, RowDataSerializer, Schema, FORMAT,
};
use rh_common_error::Result;
use std::collections::BTreeSet;

pub struct PulsarDynamicTableFactory {
    registry: FactoryRegistry,
}

factory!(
    PulsarDynamicTableFactory,
    "pulsar",
    ["service-url", "topics", "format"],
    [
        "subscription-name",
        "subscription-type",
        "source.start.message-id",
        "sink.delivery-guarantee",
        "sink.routing-mode"
    ]
);

impl PulsarDynamicTableFactory {
    pub fn new(registry: FactoryRegistry) -> Self {
        Self { registry }
    }
}

struct Options {
    broker: PulsarBroker,
    topics: Vec<String>,
    kind: SubscriptionType,
    start: Option<StartCursor>,
    guarantee: PulsarDeliveryGuarantee,
    routing: PulsarMessageRoutingMode,
}

impl Options {
    fn parse(c: &Context) -> Result<Self> {
        let topics: Vec<_> = required(c, "topics")?
            .split([',', ';'])
            .map(|t| t.trim().to_owned())
            .collect();
        let mut seen = BTreeSet::new();
        if topics
            .iter()
            .any(|t| t.is_empty() || t.contains(char::is_whitespace) || !seen.insert(t))
        {
            return Err(invalid("expected distinct, nonempty Pulsar topics"));
        }
        if c.options().contains_key("subscription-name") {
            required(c, "subscription-name")?;
        }
        let option = |key: &str, default: &str| {
            c.options()
                .get(key)
                .map_or(default, String::as_str)
                .trim()
                .to_ascii_lowercase()
        };
        let kind = match option("subscription-type", "exclusive").as_str() {
            "exclusive" => SubscriptionType::Exclusive,
            "shared" => SubscriptionType::Shared,
            "failover" => SubscriptionType::Failover,
            "key-shared" | "key_shared" | "keyshared" => SubscriptionType::KeyShared,
            _ => return Err(invalid("invalid Pulsar subscription-type")),
        };
        let guarantee = match option("sink.delivery-guarantee", "at-least-once").as_str() {
            "none" => PulsarDeliveryGuarantee::None,
            "at-least-once" => PulsarDeliveryGuarantee::AtLeastOnce,
            "exactly-once" => PulsarDeliveryGuarantee::ExactlyOnce,
            _ => return Err(invalid("invalid Pulsar sink.delivery-guarantee")),
        };
        let routing = match option("sink.routing-mode", "round-robin").as_str() {
            "single" => PulsarMessageRoutingMode::Single,
            "round-robin" => PulsarMessageRoutingMode::RoundRobin,
            "key-hash" => PulsarMessageRoutingMode::KeyHash,
            _ => return Err(invalid("invalid Pulsar sink.routing-mode")),
        };
        let start = c
            .options()
            .get("source.start.message-id")
            .map(|s| parse_start(s))
            .transpose()?;
        Ok(Self {
            broker: PulsarBroker::connect(required(c, "service-url")?)?,
            topics,
            kind,
            start,
            guarantee,
            routing,
        })
    }
}

fn parse_start(value: &str) -> Result<StartCursor> {
    let error = || {
        invalid("expected earliest, latest or ledger:entry:partition for source.start.message-id")
    };
    let value = value.trim();
    if value.eq_ignore_ascii_case("earliest") {
        return Ok(StartCursor::Earliest);
    }
    if value.eq_ignore_ascii_case("latest") {
        return Ok(StartCursor::Latest);
    }
    let mut parts = value.split(':');
    let ledger = parts
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(error)?;
    let entry = parts
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(error)?;
    let partition = parts
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(error)?;
    if parts.next().is_some() || partition < -1 || ledger != 0 {
        return Err(error());
    }
    Ok(StartCursor::MessageId(PulsarMessageId::new(
        ledger, entry, partition,
    )))
}

struct PulsarTableSource {
    source: PulsarSource,
    decoder: Box<dyn RowDataDeserializer>,
    mode: ChangelogMode,
}

impl DynamicTableSourceFactory for PulsarDynamicTableFactory {
    fn create_dynamic_table_source(&self, c: &Context) -> Result<Box<dyn DynamicTableSource>> {
        let mut helper = FactoryUtil::create_table_factory_helper(&self.registry, self, c);
        let format = helper.discover_decoding_format(FORMAT)?;
        helper.validate()?;
        let options = Options::parse(c)?;
        let mut source = PulsarSource::from_topics(
            options.broker,
            options.topics,
            required(c, "subscription-name")?,
        )
        .with_subscription_type(options.kind)
        .with_stop_cursor(StopCursor::Latest);
        if let Some(start) = options.start {
            source = source.with_start_cursor(start);
        }
        Ok(Box::new(PulsarTableSource {
            source,
            decoder: format.create_runtime_decoder(c.schema())?,
            mode: format.changelog_mode(),
        }))
    }
}

struct RowOutput<'a> {
    decoder: &'a dyn RowDataDeserializer,
    rows: Vec<RowData>,
}

impl ReaderOutput<PulsarMessage> for RowOutput<'_> {
    fn collect(&mut self, message: PulsarMessage, _: Option<i64>) -> Result<()> {
        self.rows
            .extend(self.decoder.deserialize_batch(&message.payload)?);
        Ok(())
    }
}

impl DynamicTableSource for PulsarTableSource {
    fn as_summary_string(&self) -> String {
        "pulsar".into()
    }

    fn changelog_mode(&self) -> ChangelogMode {
        self.mode.clone()
    }

    fn scan_rows(&self) -> Result<Vec<RowData>> {
        let splits = self.source.create_enumerator()?.snapshot_state(0)?;
        let mut reader = self.source.restore(splits)?;
        reader.notify_no_more_splits()?;
        let mut output = RowOutput {
            decoder: self.decoder.as_ref(),
            rows: vec![],
        };
        loop {
            match reader.poll_next(&mut output)? {
                InputStatus::MoreAvailable => (),
                InputStatus::NothingAvailable => {
                    return Err(invalid("Pulsar snapshot has unavailable messages"))
                }
                InputStatus::EndOfInput => {
                    reader.snapshot_state(0)?;
                    return Ok(output.rows);
                }
            }
        }
    }
}

struct PulsarTableSink {
    sink: PulsarSink,
    topics: Vec<String>,
    routing: PulsarMessageRoutingMode,
    encoder: Box<dyn RowDataSerializer>,
    key_encoder: Option<Box<dyn RowDataSerializer>>,
    keys: Vec<usize>,
    mode: ChangelogMode,
}

impl DynamicTableSinkFactory for PulsarDynamicTableFactory {
    fn create_dynamic_table_sink(&self, c: &Context) -> Result<Box<dyn DynamicTableSink>> {
        let mut helper = FactoryUtil::create_table_factory_helper(&self.registry, self, c);
        let format = helper.discover_encoding_format(FORMAT)?;
        helper.validate()?;
        let options = Options::parse(c)?;
        let keys = keys(c.schema())?;
        let key_encoder =
            if options.routing == PulsarMessageRoutingMode::KeyHash && !keys.is_empty() {
                let schema = Schema::new(
                    keys.iter()
                        .map(|&i| c.schema().columns[i].clone())
                        .collect(),
                );
                Some(format.create_runtime_encoder(&schema)?)
            } else {
                None
            };
        Ok(Box::new(PulsarTableSink {
            sink: PulsarSink::new(options.broker)
                .with_delivery_guarantee(options.guarantee)
                .with_routing_mode(options.routing),
            topics: options.topics,
            routing: options.routing,
            encoder: format.create_runtime_encoder(c.schema())?,
            key_encoder,
            keys,
            mode: format.changelog_mode(),
        }))
    }
}

impl DynamicTableSink for PulsarTableSink {
    fn as_summary_string(&self) -> String {
        "pulsar".into()
    }

    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        self.mode.clone()
    }

    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        let mut writer = self.sink.create_writer()?;
        for (i, row) in rows.iter().enumerate() {
            let payload = self.encoder.serialize(row)?;
            let key = self
                .key_encoder
                .as_ref()
                .map(|encoder| encoder.serialize(&project(row, &self.keys)?))
                .transpose()?;
            let index = match self.routing {
                PulsarMessageRoutingMode::RoundRobin => i,
                PulsarMessageRoutingMode::Single => 0,
                PulsarMessageRoutingMode::KeyHash => key.as_deref().map_or(0, key_hash) as usize,
            };
            let mut message = PulsarMessage::new(&self.topics[index % self.topics.len()], payload);
            message.key = key;
            writer.write(&message, None)?;
        }
        writer.flush(true)?;
        let mut batch: Vec<_> = writer
            .prepare_commit()?
            .into_iter()
            .map(CommitRequest::new)
            .collect();
        if let Some(mut committer) = self.sink.create_committer()? {
            if let Err(error) = committer.commit(&mut batch) {
                for request in batch {
                    let _ = committer.abort(&request.committable);
                }
                return Err(error);
            }
        }
        writer.close()?;
        Ok(rows.len() as u64)
    }
}
