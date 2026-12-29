use super::{KafkaBroker, KafkaRecord, KafkaSink, KafkaSource, Request};
use crate::{
    common::*, CollectingReaderOutput, CommitRequest, Committer, InputStatus, Sink, SinkWriter,
    Source, SourceReader, SplitEnumerator,
};
use flink_table_common::*;
use rh_common_error::Result;

pub struct KafkaDynamicTableFactory {
    registry: FactoryRegistry,
}
factory!(
    KafkaDynamicTableFactory,
    "kafka",
    ["topic", "properties.bootstrap.servers"],
    [
        "properties.group.id",
        "scan.startup.mode",
        "sink.delivery-guarantee",
        "format",
        "value.format"
    ]
);
impl KafkaDynamicTableFactory {
    pub fn new(registry: FactoryRegistry) -> Self {
        Self { registry }
    }
}
fn selector(c: &DynamicTableFactoryContext) -> Result<&'static str> {
    match (
        c.options().contains_key(FORMAT),
        c.options().contains_key(VALUE_FORMAT),
    ) {
        (true, false) => Ok(FORMAT),
        (false, true) => Ok(VALUE_FORMAT),
        _ => Err(invalid("specify exactly one of format and value.format")),
    }
}
enum Startup {
    Earliest,
    Latest,
    Group,
}
struct KafkaTableSource {
    broker: KafkaBroker,
    topic: String,
    group: Option<String>,
    startup: Startup,
    decoder: Box<dyn RowDataDeserializer>,
    mode: ChangelogMode,
}
impl DynamicTableSourceFactory for KafkaDynamicTableFactory {
    fn create_dynamic_table_source(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        let mut helper = FactoryUtil::create_table_factory_helper(&self.registry, self, c);
        let format = helper.discover_decoding_format(selector(c)?)?;
        helper.validate()?;
        let group = c
            .options()
            .get("properties.group.id")
            .map(|_| required(c, "properties.group.id").map(str::to_owned))
            .transpose()?;
        let startup = match c.options().get("scan.startup.mode").map(String::as_str) {
            Some("earliest-offset") => Startup::Earliest,
            Some("latest-offset") => Startup::Latest,
            None if group.is_none() => Startup::Earliest,
            None | Some("group-offsets") if group.is_some() => Startup::Group,
            _ => {
                return Err(invalid(
                    "invalid scan.startup.mode or missing properties.group.id",
                ))
            }
        };
        Ok(Box::new(KafkaTableSource {
            broker: KafkaBroker::connect(required(c, "properties.bootstrap.servers")?),
            topic: required(c, "topic")?.into(),
            group,
            startup,
            decoder: format.create_runtime_decoder(c.schema())?,
            mode: format.changelog_mode(),
        }))
    }
}
impl DynamicTableSource for KafkaTableSource {
    fn as_summary_string(&self) -> String {
        "kafka".into()
    }
    fn changelog_mode(&self) -> ChangelogMode {
        self.mode.clone()
    }
    fn scan_rows(&self) -> Result<Vec<RowData>> {
        let source = KafkaSource::new(self.broker.clone(), &self.topic).with_boundedness(true);
        let mut splits = source.create_enumerator()?.snapshot_state(0)?;
        let mut offsets = vec![];
        for split in &mut splits {
            let end = split.end.unwrap();
            split.offset = match self.startup {
                Startup::Earliest => split.offset,
                Startup::Latest => end,
                Startup::Group => {
                    self.broker
                        .request(Request::Group(
                            self.group.clone().unwrap(),
                            split.topic_partition.clone(),
                        ))?
                        .number
                }
            };
            offsets.push((split.topic_partition.clone(), end));
        }
        let mut reader = source.restore(splits)?;
        reader.notify_no_more_splits()?;
        let mut output = CollectingReaderOutput::new();
        let mut rows = vec![];
        loop {
            match reader.poll_next(&mut output)? {
                InputStatus::MoreAvailable => {
                    for record in output.records.drain(..) {
                        rows.extend(self.decoder.deserialize_batch(&record.value.value)?);
                    }
                }
                InputStatus::EndOfInput => break,
                InputStatus::NothingAvailable => {
                    return Err(invalid("Kafka snapshot ended before its high watermark"))
                }
            }
        }
        if let Some(group) = &self.group {
            self.broker.request(Request::Save(group.clone(), offsets))?;
        }
        Ok(rows)
    }
}
struct KafkaTableSink {
    broker: KafkaBroker,
    topic: String,
    transactional: bool,
    encoder: Box<dyn RowDataSerializer>,
    mode: ChangelogMode,
}
impl DynamicTableSinkFactory for KafkaDynamicTableFactory {
    fn create_dynamic_table_sink(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        let mut helper = FactoryUtil::create_table_factory_helper(&self.registry, self, c);
        let format = helper.discover_encoding_format(selector(c)?)?;
        helper.validate()?;
        let transactional = match c
            .options()
            .get("sink.delivery-guarantee")
            .map(String::as_str)
        {
            Some("exactly-once") => true,
            None | Some("at-least-once" | "none") => false,
            _ => return Err(invalid("invalid sink.delivery-guarantee")),
        };
        Ok(Box::new(KafkaTableSink {
            broker: KafkaBroker::connect(required(c, "properties.bootstrap.servers")?),
            topic: required(c, "topic")?.into(),
            transactional,
            encoder: format.create_runtime_encoder(c.schema())?,
            mode: format.changelog_mode(),
        }))
    }
}
impl DynamicTableSink for KafkaTableSink {
    fn as_summary_string(&self) -> String {
        "kafka".into()
    }
    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        self.mode.clone()
    }
    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        let sink = KafkaSink::new(self.broker.clone());
        let mut writer = sink.create_writer()?;
        for row in rows {
            let record = KafkaRecord::new(&self.topic, 0, self.encoder.serialize(row)?);
            if self.transactional {
                writer.write(&record, None)?
            } else {
                self.broker.append(record)?
            }
        }
        if self.transactional {
            let mut batch: Vec<_> = writer
                .prepare_commit()?
                .into_iter()
                .map(CommitRequest::new)
                .collect();
            let mut committer = sink.create_committer()?.unwrap();
            if let Err(error) = committer.commit(&mut batch) {
                for req in batch {
                    let _ = committer.abort(&req.committable);
                }
                return Err(error);
            }
        }
        Ok(rows.len() as u64)
    }
}
