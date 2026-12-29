use super::*;
use crate::{
    common::SplitQueue, Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SourceSplit,
};
use std::collections::VecDeque;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaPartitionSplit {
    pub topic_partition: KafkaTopicPartition,
    pub offset: u64,
    pub end: Option<u64>,
    id: String,
}
impl KafkaPartitionSplit {
    pub fn new(p: KafkaTopicPartition, offset: u64, end: Option<u64>) -> Self {
        Self {
            id: format!("{}-{}", p.topic, p.partition),
            topic_partition: p,
            offset,
            end,
        }
    }
}
impl SourceSplit for KafkaPartitionSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}
#[derive(Clone)]
pub struct KafkaSource {
    broker: KafkaBroker,
    topic: String,
    bounded: bool,
}
impl KafkaSource {
    pub fn new(broker: KafkaBroker, topic: impl Into<String>) -> Self {
        Self {
            broker,
            topic: topic.into(),
            bounded: false,
        }
    }
    pub fn with_boundedness(mut self, bounded: bool) -> Self {
        self.bounded = bounded;
        self
    }
    pub fn restore(&self, splits: Vec<KafkaPartitionSplit>) -> Result<KafkaReader> {
        let mut reader = self.create_reader()?;
        reader.add_splits(splits)?;
        Ok(reader)
    }
}
impl Source<KafkaRecord> for KafkaSource {
    type Split = KafkaPartitionSplit;
    type EnumCheckpoint = Vec<KafkaPartitionSplit>;
    type Enumerator = SplitQueue<KafkaPartitionSplit>;
    type Reader = KafkaReader;
    fn boundedness(&self) -> Boundedness {
        if self.bounded {
            Boundedness::Bounded
        } else {
            Boundedness::ContinuousUnbounded
        }
    }
    fn create_enumerator(&self) -> Result<Self::Enumerator> {
        Ok(SplitQueue(
            self.broker
                .partitions(&self.topic)?
                .into_iter()
                .map(|(p, n)| {
                    let offset = self.broker.earliest_offset(&p)?;
                    Ok(KafkaPartitionSplit::new(
                        p,
                        offset,
                        self.bounded.then_some(n),
                    ))
                })
                .collect::<Result<_>>()?,
        ))
    }
    fn restore_enumerator(&self, s: Self::EnumCheckpoint) -> Result<Self::Enumerator> {
        Ok(SplitQueue(s.into()))
    }
    fn create_reader(&self) -> Result<KafkaReader> {
        Ok(KafkaReader {
            broker: self.broker.clone(),
            splits: VecDeque::new(),
            done: false,
        })
    }
}
pub struct KafkaReader {
    broker: KafkaBroker,
    splits: VecDeque<KafkaPartitionSplit>,
    done: bool,
}
impl SourceReader<KafkaRecord> for KafkaReader {
    type Split = KafkaPartitionSplit;
    fn poll_next(&mut self, out: &mut dyn ReaderOutput<KafkaRecord>) -> Result<InputStatus> {
        for _ in 0..self.splits.len() {
            let s = self.splits.front_mut().unwrap();
            if s.end.is_some_and(|n| n <= s.offset) {
                self.splits.pop_front();
                continue;
            }
            let mut reply =
                self.broker
                    .request(Request::Read(s.topic_partition.clone(), s.offset, 1))?;
            if let Some(r) = reply.records.pop() {
                // Skipping a transaction can take us beyond this bounded snapshot.
                if s.end.is_some_and(|end| r.offset >= end) {
                    self.splits.pop_front();
                    continue;
                }
                let next = r.offset + 1;
                let ts = r.timestamp;
                out.collect(r, ts)?;
                s.offset = next;
                if s.end == Some(s.offset) {
                    self.splits.pop_front();
                } else {
                    self.splits.rotate_left(1)
                }
                return Ok(InputStatus::MoreAvailable);
            }
            // Even an empty fetch can have consumed aborted batches or markers.
            s.offset = s.offset.max(reply.next_fetch_offset);
            if s.end.is_some_and(|end| s.offset >= end) {
                self.splits.pop_front();
            } else {
                self.splits.rotate_left(1);
            }
        }
        Ok(if self.done && self.splits.is_empty() {
            InputStatus::EndOfInput
        } else {
            InputStatus::NothingAvailable
        })
    }
    fn add_splits(&mut self, s: Vec<Self::Split>) -> Result<()> {
        self.splits.extend(s);
        Ok(())
    }
    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.done = true;
        Ok(())
    }
    fn snapshot_state(&self, _: u64) -> Result<Vec<Self::Split>> {
        Ok(self.splits.iter().cloned().collect())
    }
    fn close(&mut self) -> Result<()> {
        self.done = true;
        self.splits.clear();
        Ok(())
    }
}
