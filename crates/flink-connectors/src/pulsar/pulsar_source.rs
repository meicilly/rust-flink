use super::{
    broker::{ReadBounds, Request},
    PulsarAckType, PulsarBinaryClient, PulsarBroker, PulsarInitialPosition, PulsarMessage,
    PulsarMessageId,
};
use crate::{
    common::{invalid, SplitQueue},
    Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SourceSplit,
};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};

// Pulsar's earliest sentinel is (-1, -1) encoded as two uint64 values.
const EARLIEST: PulsarMessageId = PulsarMessageId {
    ledger_id: u64::MAX,
    entry_id: u64::MAX,
    partition: -1,
};

fn next_entry(mut id: PulsarMessageId) -> Result<PulsarMessageId> {
    id.entry_id = id
        .entry_id
        .checked_add(1)
        .ok_or_else(|| invalid("invalid Pulsar entry"))?;
    Ok(id)
}

fn at_or_after(current: PulsarMessageId, end: PulsarMessageId) -> bool {
    (current.ledger_id, current.entry_id) >= (end.ledger_id, end.entry_id)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubscriptionType {
    #[default]
    Exclusive,
    Shared,
    Failover,
    KeyShared,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum StartCursor {
    #[default]
    Earliest,
    Latest,
    /// Inclusive.
    MessageId(PulsarMessageId),
    /// Seek to the first publish time at or after this millisecond.
    Timestamp(i64),
}

impl StartCursor {
    fn initial_position(self) -> PulsarInitialPosition {
        match self {
            Self::Latest => PulsarInitialPosition::Latest,
            _ => PulsarInitialPosition::Earliest,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum StopCursor {
    #[default]
    Never,
    /// Freeze the partition's high watermark at discovery.
    Latest,
    /// Exclude the specified message.
    AtMessageId(PulsarMessageId),
    /// Exclude messages published at or after this millisecond.
    AtTimestamp(i64),
    /// Include equal event times. Missing event times fall back to publish time.
    AfterEventTime(i64),
}

impl StopCursor {
    pub(super) fn stop_before(self, message: &PulsarMessage) -> bool {
        match self {
            Self::AtTimestamp(t) => message.publish_time >= t,
            Self::AfterEventTime(t) => message.event_time.unwrap_or(message.publish_time) > t,
            _ => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PulsarPartitionSplit {
    pub topic: String,
    pub partition: i32,
    pub start_cursor: StartCursor,
    pub stop_cursor: StopCursor,
    /// Always the next unread entry, including in reader checkpoints.
    pub current_message_id: PulsarMessageId,
    id: String,
    end: Option<u64>,
    seek: Option<i64>,
    consumer: Option<u64>,
}

impl PulsarPartitionSplit {
    pub(super) fn plan(
        topic: &str,
        partition: i32,
        log: &[PulsarMessage],
        start: Option<StartCursor>,
        stop: StopCursor,
        checkpoint: Option<u64>,
    ) -> Result<Self> {
        let latest = log.len() as u64;
        let position = |id: PulsarMessageId, other: u64| {
            if id.partition < -1 || id.ledger_id != 0 {
                return Err(invalid("invalid Pulsar message id for the mock ledger"));
            }
            Ok(if id.partition == -1 || id.partition == partition {
                id.entry_id
            } else {
                other
            })
        };
        let offset = match start {
            None => checkpoint.unwrap_or(0),
            Some(StartCursor::Earliest) => 0,
            Some(StartCursor::Latest) => latest,
            Some(StartCursor::MessageId(id)) => position(id, 0)?.min(latest),
            Some(StartCursor::Timestamp(time)) => log
                .iter()
                .position(|m| m.publish_time >= time)
                .map_or(latest, |i| i as u64),
        };
        let end = match stop {
            StopCursor::Latest => Some(latest),
            StopCursor::AtMessageId(id) => Some(position(id, latest)?),
            _ => None,
        };
        Ok(Self {
            topic: topic.into(),
            partition,
            start_cursor: start.unwrap_or_default(),
            stop_cursor: stop,
            current_message_id: PulsarMessageId::new(0, offset, partition),
            id: format!("{topic}-{partition}"),
            end,
            seek: match start {
                Some(StartCursor::Timestamp(time)) if offset == latest => Some(time),
                _ => None,
            },
            consumer: None,
        })
    }

    fn finished(&self) -> bool {
        self.end
            .is_some_and(|end| self.current_message_id.entry_id >= end)
    }
}

impl SourceSplit for PulsarPartitionSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}

/// By default a named subscription resumes its last checkpoint, starting at
/// the beginning if new. A native exclusive subscription can seek to an
/// explicit start or a restored split. For other native subscription types,
/// the initial position only applies when the broker creates the subscription.
#[derive(Clone)]
pub struct PulsarSource {
    broker: PulsarBroker,
    topics: Vec<String>,
    subscription: String,
    kind: SubscriptionType,
    start: Option<StartCursor>,
    stop: StopCursor,
}

impl PulsarSource {
    pub fn new(
        broker: PulsarBroker,
        topic: impl Into<String>,
        subscription: impl Into<String>,
    ) -> Self {
        Self::from_topics(broker, vec![topic.into()], subscription)
    }

    pub fn from_topics(
        broker: PulsarBroker,
        topics: Vec<String>,
        subscription: impl Into<String>,
    ) -> Self {
        Self {
            broker,
            topics,
            subscription: subscription.into(),
            kind: SubscriptionType::Exclusive,
            start: None,
            stop: StopCursor::Never,
        }
    }

    pub fn with_subscription_type(mut self, kind: SubscriptionType) -> Self {
        self.kind = kind;
        self
    }

    pub fn with_start_cursor(mut self, start: StartCursor) -> Self {
        self.start = Some(start);
        self
    }

    pub fn with_stop_cursor(mut self, stop: StopCursor) -> Self {
        self.stop = stop;
        self
    }

    pub fn restore(&self, splits: Vec<PulsarPartitionSplit>) -> Result<PulsarReader> {
        let mut reader = self.create_reader()?;
        reader.add_splits(splits)?;
        Ok(reader)
    }

    fn validate(&self) -> Result<()> {
        let mut seen = BTreeSet::new();
        if self.subscription.trim().is_empty()
            || self.topics.is_empty()
            || self
                .topics
                .iter()
                .any(|t| t.trim().is_empty() || !seen.insert(t))
        {
            return Err(invalid(
                "expected distinct Pulsar topics and a subscription-name",
            ));
        }
        Ok(())
    }

    fn validate_split(&self, split: &PulsarPartitionSplit) -> Result<()> {
        let invalid_position = if self.broker.binary_url().is_some() {
            split.partition != -1 || split.consumer.is_some()
        } else {
            split.partition < 0
                || split.current_message_id.partition != split.partition
                || split.current_message_id.ledger_id != 0
        };
        if !self.topics.contains(&split.topic)
            || invalid_position
            || split.id != format!("{}-{}", split.topic, split.partition)
        {
            return Err(invalid("invalid Pulsar partition split"));
        }
        Ok(())
    }

    fn binary_split(&self, url: &str, topic: &str) -> Result<Option<PulsarPartitionSplit>> {
        let start = self.start.unwrap_or_default();
        let mut position = match start {
            StartCursor::MessageId(_) if self.kind != SubscriptionType::Exclusive => {
                return Err(invalid(
                    "native Pulsar message-id seek requires an exclusive subscription",
                ));
            }
            StartCursor::MessageId(id) => id,
            _ => EARLIEST,
        };
        let mut stop = self.stop;
        if start == StartCursor::Latest || stop == StopCursor::Latest {
            // Freeze the boundary at discovery, including across recovery.
            let mut client = PulsarBinaryClient::connect(url)?;
            client.subscribe(
                topic,
                &self.subscription,
                self.kind,
                start.initial_position(),
            )?;
            let (last, mark) = client.positions()?;
            client.close_consumer()?;
            if start == StartCursor::Latest && last.entry_id != u64::MAX {
                position = next_entry(last)?;
            }
            if stop == StopCursor::Latest {
                if last.entry_id == u64::MAX
                    || (self.start.is_none()
                        && mark.is_some_and(|m| m.entry_id != u64::MAX && at_or_after(m, last)))
                {
                    return Ok(None);
                }
                stop = StopCursor::AtMessageId(next_entry(last)?);
            }
        }
        if matches!(stop, StopCursor::AtMessageId(end) if position != EARLIEST && at_or_after(position, end))
        {
            return Ok(None);
        }
        Ok(Some(PulsarPartitionSplit {
            topic: topic.into(),
            partition: -1,
            id: format!("{topic}--1"),
            start_cursor: start,
            stop_cursor: stop,
            current_message_id: position,
            end: None,
            seek: match start {
                StartCursor::Timestamp(t) => Some(t),
                _ => None,
            },
            consumer: None,
        }))
    }
}

impl Source<PulsarMessage> for PulsarSource {
    type Split = PulsarPartitionSplit;
    type EnumCheckpoint = Vec<PulsarPartitionSplit>;
    type Enumerator = SplitQueue<PulsarPartitionSplit>;
    type Reader = PulsarReader;

    fn boundedness(&self) -> Boundedness {
        if self.stop == StopCursor::Never {
            Boundedness::ContinuousUnbounded
        } else {
            Boundedness::Bounded
        }
    }

    fn create_enumerator(&self) -> Result<Self::Enumerator> {
        self.validate()?;
        if let Some(url) = self.broker.binary_url() {
            let mut splits = VecDeque::new();
            for topic in &self.topics {
                if let Some(split) = self.binary_split(url, topic)? {
                    splits.push_back(split);
                }
            }
            return Ok(SplitQueue(splits));
        }
        let plan = self.broker.request(Request::Discover {
            topics: self.topics.clone(),
            subscription: self.subscription.clone(),
            start: self.start,
            stop: self.stop,
        })?;
        Ok(SplitQueue(plan.splits.into()))
    }

    fn restore_enumerator(&self, splits: Self::EnumCheckpoint) -> Result<Self::Enumerator> {
        self.validate()?;
        for split in &splits {
            self.validate_split(split)?;
        }
        Ok(SplitQueue(splits.into()))
    }

    fn create_reader(&self) -> Result<PulsarReader> {
        self.validate()?;
        Ok(PulsarReader {
            source: self.clone(),
            splits: VecDeque::new(),
            completed: vec![],
            native: BTreeMap::new(),
            pending: None,
            done: false,
        })
    }
}

pub struct PulsarReader {
    source: PulsarSource,
    splits: VecDeque<PulsarPartitionSplit>,
    // Keep completed subscriptions until checkpoint so the last record is acknowledged too.
    completed: Vec<u64>,
    // snapshot_state takes &self but must wait for ACK receipts on each socket.
    native: BTreeMap<String, RefCell<NativeConsumer>>,
    pending: Option<(u64, u64)>,
    done: bool,
}

struct NativeConsumer {
    client: PulsarBinaryClient,
    buffered: Option<PulsarMessage>,
    unacked: VecDeque<PulsarMessageId>,
    ack_type: PulsarAckType,
}

impl NativeConsumer {
    fn open(url: &str, source: &PulsarSource, split: &PulsarPartitionSplit) -> Result<Self> {
        let mut client = PulsarBinaryClient::connect(url)?;
        client.subscribe(
            &split.topic,
            &source.subscription,
            source.kind,
            split.start_cursor.initial_position(),
        )?;
        // SEEK resets the entire subscription. Only an exclusive reader can
        // safely rewind it. Other readers resume their broker-managed cursor.
        if source.kind == SubscriptionType::Exclusive
            && (split.current_message_id != EARLIEST || source.start.is_some())
        {
            client.seek(split.current_message_id)?;
        }
        let ack_type = match source.kind {
            SubscriptionType::Exclusive | SubscriptionType::Failover => PulsarAckType::Cumulative,
            SubscriptionType::Shared | SubscriptionType::KeyShared => PulsarAckType::Individual,
        };
        Ok(Self {
            client,
            ack_type,
            buffered: None,
            unacked: VecDeque::new(),
        })
    }

    fn checkpoint(&mut self) -> Result<()> {
        while let Some(&id) = self.unacked.front() {
            self.client.ack(id, self.ack_type)?;
            self.unacked.pop_front();
        }
        Ok(())
    }
}

impl PulsarReader {
    fn poll_native(&mut self, output: &mut dyn ReaderOutput<PulsarMessage>) -> Result<InputStatus> {
        for _ in 0..self.splits.len() {
            let split = self.splits.front_mut().unwrap();
            let consumer = self.native.get_mut(&split.topic).unwrap().get_mut();
            if consumer.buffered.is_none() {
                consumer.buffered = consumer.client.receive(Duration::from_millis(100))?;
            }
            let Some(message) = &consumer.buffered else {
                self.splits.rotate_left(1);
                continue;
            };
            let id = message.message_id;
            let end = match split.stop_cursor {
                StopCursor::AtMessageId(end) => Some(end),
                _ => None,
            };
            if split.stop_cursor.stop_before(message) || end.is_some_and(|e| at_or_after(id, e)) {
                self.splits.pop_front();
                continue;
            }
            let next = next_entry(id)?;
            let skip = split.seek.is_some_and(|t| message.publish_time < t);
            if !skip {
                let time = message.event_time.unwrap_or(message.publish_time);
                // Retain the delivery for retry if the downstream rejects it.
                output.collect(message.clone(), Some(time))?;
                split.seek = None;
            }
            consumer.buffered = None;
            if consumer.ack_type == PulsarAckType::Cumulative {
                consumer.unacked.clear();
            }
            consumer.unacked.push_back(id);
            split.current_message_id = next;
            if end.is_some_and(|e| at_or_after(next, e)) {
                self.splits.pop_front();
            } else {
                self.splits.rotate_left(1);
            }
            if !skip {
                return Ok(InputStatus::MoreAvailable);
            }
        }
        Ok(if self.done && self.splits.is_empty() {
            InputStatus::EndOfInput
        } else {
            InputStatus::NothingAvailable
        })
    }

    fn consumers(&self) -> Vec<u64> {
        self.splits
            .iter()
            .filter_map(|s| s.consumer)
            .chain(self.completed.iter().copied())
            .collect()
    }

    fn advance(&mut self) -> Result<()> {
        if let Some((consumer, next)) = self.pending {
            self.source
                .broker
                .request(Request::Advance(consumer, next))?;
            self.pending = None;
        }
        Ok(())
    }
}

impl SourceReader<PulsarMessage> for PulsarReader {
    type Split = PulsarPartitionSplit;

    fn add_splits(&mut self, mut splits: Vec<Self::Split>) -> Result<()> {
        if self.done {
            return Err(invalid("Pulsar reader has no more splits"));
        }
        let mut seen: BTreeSet<_> = self.splits.iter().map(SourceSplit::split_id).collect();
        for s in &splits {
            self.source.validate_split(s)?;
            if !seen.insert(s.split_id()) {
                return Err(invalid("duplicate Pulsar split"));
            }
        }
        if let Some(url) = self.source.broker.binary_url() {
            let mut joined = BTreeMap::new();
            for split in &splits {
                let consumer = NativeConsumer::open(url, &self.source, split)?;
                joined.insert(split.topic.clone(), RefCell::new(consumer));
            }
            self.native.extend(joined);
            self.splits.extend(splits);
            return Ok(());
        }
        let mut joined = vec![];
        for s in &mut splits {
            let key = (
                s.topic.clone(),
                s.partition,
                self.source.subscription.clone(),
            );
            let request = Request::Subscribe(
                key,
                self.source.kind,
                s.current_message_id.entry_id,
                s.consumer,
            );
            match self.source.broker.request(request) {
                Ok(reply) => {
                    s.consumer = Some(reply.id);
                    joined.push(reply.id);
                }
                Err(error) => {
                    let _ = self.source.broker.request(Request::Leave(joined));
                    return Err(error);
                }
            }
        }
        self.splits.extend(splits);
        Ok(())
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<PulsarMessage>) -> Result<InputStatus> {
        if self.source.broker.binary_url().is_some() {
            return self.poll_native(output);
        }
        // A lost advance reply must never result in a second collect.
        self.advance()?;
        for _ in 0..self.splits.len() {
            let split = self.splits.front_mut().unwrap();
            let consumer = split.consumer.unwrap();
            let bounds = ReadBounds {
                end: split.end,
                seek: split.seek,
                stop: split.stop_cursor,
            };
            let reply = self
                .source
                .broker
                .request(Request::Fetch(consumer, bounds))?;
            split.current_message_id.entry_id = reply.next;
            if reply.finished {
                self.completed.push(consumer);
                self.splits.pop_front();
                continue;
            }
            let Some(message) = reply.messages.into_iter().next() else {
                self.splits.rotate_left(1);
                continue;
            };
            let timestamp = message.event_time.unwrap_or(message.publish_time);
            output.collect(message, Some(timestamp))?;
            split.seek = None;
            split.current_message_id.entry_id += 1;
            self.pending = Some((consumer, split.current_message_id.entry_id));
            if split.finished() {
                self.completed.push(consumer);
                self.splits.pop_front();
            } else {
                self.splits.rotate_left(1);
            }
            self.advance()?;
            return Ok(InputStatus::MoreAvailable);
        }
        Ok(if self.done && self.splits.is_empty() {
            InputStatus::EndOfInput
        } else {
            InputStatus::NothingAvailable
        })
    }

    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.done = true;
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Vec<Self::Split>> {
        if self.source.broker.binary_url().is_some() {
            for consumer in self.native.values() {
                consumer.borrow_mut().checkpoint()?;
            }
            return Ok(self.splits.iter().cloned().collect());
        }
        if self.pending.is_some() {
            return Err(invalid("unconfirmed Pulsar delivery"));
        }
        // The source contract exposes snapshot_state as its checkpoint boundary.
        // Commit all accepted positions together, including finished partitions.
        let reply = self
            .source
            .broker
            .request(Request::Checkpoint(self.consumers()))?;
        let mut splits = vec![];
        for (mut split, next) in self.splits.iter().cloned().zip(reply.positions) {
            split.current_message_id.entry_id = next;
            if !split.finished() {
                splits.push(split);
            }
        }
        Ok(splits)
    }

    fn close(&mut self) -> Result<()> {
        for consumer in self.native.values_mut() {
            consumer.get_mut().client.close_consumer()?;
        }
        self.native.clear();
        let ids = self.consumers();
        if !ids.is_empty() {
            self.source.broker.request(Request::Leave(ids))?;
        }
        self.splits.clear();
        self.completed.clear();
        self.pending = None;
        self.done = true;
        Ok(())
    }
}

impl Drop for PulsarReader {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
