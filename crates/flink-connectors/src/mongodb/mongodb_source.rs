use super::{wire, MongoConfig, MongoCursorBatch, MongoFindRequest, MongoStore};
use crate::common::{invalid, SplitQueue};
use crate::{Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SourceSplit};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;

/// An ordered, half-open _id range, optionally restricted to a page of matches.
/// `offset` counts only records accepted by the output, relative to `skip`.
/// A live cursor may be ahead of that offset by an entire prefetched batch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MongoPartitionSplit {
    pub partition_id: String,
    pub database: String,
    pub collection: String,
    pub min_key: Option<Value>,
    pub max_key: Option<Value>,
    pub skip: usize,
    pub limit: Option<usize>,
    pub offset: usize,
    pub cursor_id: Option<u64>,
}

impl MongoPartitionSplit {
    pub fn key_range(
        partition_id: impl Into<String>,
        database: impl Into<String>,
        collection: impl Into<String>,
        min_key: Option<Value>,
        max_key: Option<Value>,
    ) -> Self {
        Self {
            partition_id: partition_id.into(),
            database: database.into(),
            collection: collection.into(),
            min_key,
            max_key,
            skip: 0,
            limit: None,
            offset: 0,
            cursor_id: None,
        }
    }

    pub fn paginated(
        partition_id: impl Into<String>,
        database: impl Into<String>,
        collection: impl Into<String>,
        skip: usize,
        limit: Option<usize>,
    ) -> Self {
        Self {
            skip,
            limit,
            ..Self::key_range(partition_id, database, collection, None, None)
        }
    }

    fn validate(&self, config: &MongoConfig) -> Result<()> {
        if self.database != config.database || self.collection != config.collection {
            return Err(invalid("MongoDB split belongs to another collection"));
        }
        if self.skip.checked_add(self.offset).is_none()
            || self.limit.is_some_and(|limit| self.offset > limit)
        {
            return Err(invalid("invalid MongoDB split offset"));
        }
        Ok(())
    }
}

impl SourceSplit for MongoPartitionSplit {
    fn split_id(&self) -> &str {
        &self.partition_id
    }
}

/// Bounded scan of JSON documents in ascending _id order. Offset recovery
/// requires a stable collection and filter for the duration of the scan.
#[derive(Clone)]
pub struct MongoSource {
    config: MongoConfig,
    store: Option<MongoStore>,
}

impl MongoSource {
    pub fn new(config: MongoConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            store: None,
        })
    }

    pub fn with_store(config: MongoConfig, store: MongoStore) -> Result<Self> {
        config.validate_common()?;
        Ok(Self {
            config,
            store: Some(store),
        })
    }

    pub fn config(&self) -> &MongoConfig {
        &self.config
    }

    pub fn ping(&self) -> Result<()> {
        if self.store.is_none() {
            wire::ping(&self.config)?;
        }
        Ok(())
    }

    pub fn restore(&self, splits: Vec<MongoPartitionSplit>) -> Result<MongoReader> {
        let mut reader = self.create_reader()?;
        reader.add_splits(splits)?;
        Ok(reader)
    }

    fn kill_cursor(&self, id: u64) -> Result<()> {
        match &self.store {
            Some(store) => {
                store.kill_cursor(id);
                Ok(())
            }
            None => wire::kill_cursors(&self.config, id),
        }
    }

    fn fetch(&self, split: &mut MongoPartitionSplit) -> Result<MongoCursorBatch> {
        let c = &self.config;
        c.retry(|attempt| {
            if let Some(id) = split.cursor_id.take() {
                let result = match &self.store {
                    Some(store) => store.get_more(&c.database, &c.collection, id, c.fetch_size),
                    None => wire::get_more(c, attempt, id, c.fetch_size),
                };
                // An interrupted getMore may have advanced the remote cursor.
                // Retry from the accepted offset, never by replaying getMore.
                match result {
                    Ok(batch) => return Ok(batch),
                    Err(e) if e.message.contains("CursorNotFound") => (),
                    Err(e) => {
                        let _ = self.kill_cursor(id);
                        return Err(e);
                    }
                }
            }
            let request = MongoFindRequest {
                database: c.database.clone(),
                collection: c.collection.clone(),
                filter: c.filter.clone(),
                projection: c.projection.clone(),
                min_key: split.min_key.clone(),
                max_key: split.max_key.clone(),
                skip: split.skip + split.offset,
                limit: split.limit.map(|limit| limit - split.offset),
                batch_size: c.fetch_size,
            };
            match &self.store {
                Some(store) => store.find(&request),
                None => wire::find(c, attempt, &request),
            }
        })
    }
}

impl Source<Value> for MongoSource {
    type Split = MongoPartitionSplit;
    type EnumCheckpoint = Vec<MongoPartitionSplit>;
    type Enumerator = SplitQueue<MongoPartitionSplit>;
    type Reader = MongoReader;

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn create_enumerator(&self) -> Result<Self::Enumerator> {
        let c = &self.config;
        let splits = match &self.store {
            Some(store) => store.plan_splits(
                &c.database,
                &c.collection,
                c.partition_strategy,
                c.partition_record_size,
                c.partition_samples,
                &c.filter,
            )?,
            None => wire::plan_splits(c)?,
        };
        self.restore_enumerator(splits)
    }

    fn restore_enumerator(&self, splits: Self::EnumCheckpoint) -> Result<Self::Enumerator> {
        for split in &splits {
            split.validate(&self.config)?;
        }
        Ok(SplitQueue(splits.into()))
    }

    fn create_reader(&self) -> Result<MongoReader> {
        Ok(MongoReader {
            source: self.clone(),
            splits: VecDeque::new(),
            batch: VecDeque::new(),
            no_more_splits: false,
        })
    }
}

pub struct MongoReader {
    source: MongoSource,
    splits: VecDeque<MongoPartitionSplit>,
    batch: VecDeque<Value>,
    no_more_splits: bool,
}

impl SourceReader<Value> for MongoReader {
    type Split = MongoPartitionSplit;

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<Value>) -> Result<InputStatus> {
        while let Some(split) = self.splits.front_mut() {
            if self.batch.is_empty() {
                let page = self.source.fetch(split)?;
                split.cursor_id = page.cursor_id;
                self.batch = page.documents.into();
            }
            let Some(document) = self.batch.front() else {
                if split.cursor_id.is_none() {
                    self.splits.pop_front();
                }
                continue;
            };
            output.collect(document.clone(), None)?;
            self.batch.pop_front();
            split.offset += 1;
            if self.batch.is_empty() && split.cursor_id.is_none() {
                self.splits.pop_front();
            }
            return Ok(InputStatus::MoreAvailable);
        }
        Ok(if self.no_more_splits {
            InputStatus::EndOfInput
        } else {
            InputStatus::NothingAvailable
        })
    }

    fn add_splits(&mut self, mut splits: Vec<Self::Split>) -> Result<()> {
        for split in &mut splits {
            split.validate(&self.source.config)?;
            // A checkpoint's cursor belongs to the previous reader. It may
            // have expired, advanced after the snapshot, or been reused.
            split.cursor_id = None;
        }
        self.splits.extend(splits);
        Ok(())
    }

    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.no_more_splits = true;
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Vec<Self::Split>> {
        Ok(self.splits.iter().cloned().collect())
    }

    fn close(&mut self) -> Result<()> {
        let cursor = self.splits.front().and_then(|split| split.cursor_id);
        self.no_more_splits = true;
        self.batch.clear();
        self.splits.clear();
        if let Some(id) = cursor {
            self.source.kill_cursor(id)?;
        }
        Ok(())
    }
}

impl Drop for MongoReader {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
