use super::{http, serialization, ElasticsearchConfig, ElasticsearchStore};
use crate::common::{invalid, SplitQueue};
use crate::{
    Boundedness, CollectingReaderOutput, InputStatus, ReaderOutput, Source, SourceReader,
    SourceSplit, SplitEnumerator,
};
use flink_formats::JsonFormatFactory;
use flink_table_common::{
    CatalogTable, ChangelogMode, DeserializationFormatFactory, DynamicTableFactoryContext,
    DynamicTableSource, ObjectIdentifier, RowData, RowDataDeserializer, Schema,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::Arc;

/// A bounded, ordered scan of one primary shard. The offset counts rows
/// accepted by the output, independent of the number of hits prefetched.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticsearchSplit {
    id: String,
    pub index: String,
    pub shard_id: usize,
    pub from: usize,
    pub scroll_id: Option<String>,
    /// Sort values of the last hit accepted by the output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_after: Option<Vec<Value>>,
}

impl ElasticsearchSplit {
    pub fn new(index: impl Into<String>, shard_id: usize) -> Self {
        let index = index.into();
        Self {
            id: format!("{index}-{shard_id}"),
            index,
            shard_id,
            from: 0,
            scroll_id: None,
            search_after: None,
        }
    }
}

impl SourceSplit for ElasticsearchSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}

/// Offset recovery assumes a stable index and shard layout for the bounded scan.
#[derive(Clone)]
pub struct ElasticsearchSource {
    config: ElasticsearchConfig,
    store: Option<ElasticsearchStore>,
    decoder: Arc<dyn RowDataDeserializer>,
    sort_field: Option<String>,
}

struct SearchPage {
    hits: VecDeque<Value>,
    scroll_id: Option<String>,
    last: bool,
}

impl ElasticsearchSource {
    pub fn new(config: ElasticsearchConfig, schema: Schema) -> Result<Self> {
        config.validate()?;
        Self::build(config, schema, None)
    }

    pub fn with_store(
        config: ElasticsearchConfig,
        schema: Schema,
        store: ElasticsearchStore,
    ) -> Result<Self> {
        config.validate_common()?;
        Self::build(config, schema, Some(store))
    }

    fn build(
        config: ElasticsearchConfig,
        schema: Schema,
        store: Option<ElasticsearchStore>,
    ) -> Result<Self> {
        let context = DynamicTableFactoryContext::new(
            ObjectIdentifier::new("elasticsearch", "default", &config.index),
            CatalogTable::new(schema, Default::default()),
        );
        let decoder = JsonFormatFactory
            .create_decoding_format(&context, &Default::default())?
            .create_runtime_decoder(context.schema())?;
        Ok(Self {
            config,
            store,
            decoder: decoder.into(),
            sort_field: None,
        })
    }

    /// Page an HTTP scan with search_after using a unique, non-null field
    /// with doc values (e.g. a numeric key). The index must stay stable.
    pub fn with_search_after(mut self, field: impl Into<String>) -> Result<Self> {
        let field = field.into();
        if self.store.is_some() || self.config.scan_scroll {
            return Err(invalid("search_after requires a non-scroll HTTP scan"));
        }
        if field.trim().is_empty()
            || matches!(field.as_str(), "_id" | "_doc" | "_shard_doc" | "_score")
        {
            return Err(invalid("search_after requires a unique sortable field"));
        }
        self.sort_field = Some(field);
        Ok(self)
    }

    pub fn config(&self) -> &ElasticsearchConfig {
        &self.config
    }

    pub fn restore(&self, splits: Vec<ElasticsearchSplit>) -> Result<ElasticsearchReader> {
        let mut reader = self.create_reader()?;
        reader.add_splits(splits)?;
        Ok(reader)
    }

    fn search(&self, split: &ElasticsearchSplit) -> Result<SearchPage> {
        let config = &self.config;
        if let Some(store) = &self.store {
            let hits = store.search(
                &config.index,
                split.shard_id,
                config.scan_shards,
                &config.query,
                split.from,
                config.scan_fetch_size,
            )?;
            return Ok(SearchPage {
                last: hits.len() < config.scan_fetch_size,
                hits: hits.into(),
                scroll_id: None,
            });
        }
        let (path, body) = if let Some(id) = &split.scroll_id {
            (
                "/_search/scroll".to_owned(),
                json!({"scroll":"1m","scroll_id":id}),
            )
        } else {
            let mut path = format!("/{}/_search", config.index);
            if config.scan_shards > 1 {
                path.push_str(&format!("?preference=_shards:{}%7Cflink", split.shard_id));
            }
            if config.scan_scroll {
                path.push(if config.scan_shards > 1 { '&' } else { '?' });
                path.push_str("scroll=1m");
            }
            let mut body = json!({"query":config.query, "size":config.scan_fetch_size});
            if let Some(field) = &self.sort_field {
                body["sort"] = json!([{(field): "asc"}]);
                if let Some(after) = &split.search_after {
                    body["search_after"] = json!(after);
                }
            } else {
                body["from"] = json!(split.from);
                body["sort"] = json!(["_doc"]);
            }
            (path, body)
        };
        let response = http::request(
            config,
            split.shard_id,
            "POST",
            &path,
            "application/json",
            body.to_string().as_bytes(),
        )?;
        let mut result: Value = serde_json::from_slice(&response).map_err(serialization)?;
        if result["timed_out"] == true || result["_shards"]["failed"].as_u64().unwrap_or(0) != 0 {
            return Err(RhError::new(
                ErrorCode::Network,
                "incomplete Elasticsearch search",
            ));
        }
        let scroll_id = result["_scroll_id"].as_str().map(str::to_owned);
        // A final full page can end exactly at index.max_result_window.
        // Only an exact total can prove there is no next page in that case.
        let total = &result["hits"]["total"];
        let exact_total = if total["relation"] == "eq" {
            total["value"].as_u64()
        } else {
            total.as_u64()
        };
        let hits = result
            .pointer_mut("/hits/hits")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| serialization("missing search hits"))?;
        if config.scan_scroll && !hits.is_empty() && scroll_id.is_none() {
            return Err(serialization("missing Elasticsearch scroll ID"));
        }
        let last = scroll_id.is_none()
            && (hits.len() < config.scan_fetch_size
                || exact_total == Some(split.from.saturating_add(hits.len()) as u64));
        Ok(SearchPage {
            hits: std::mem::take(hits).into(),
            scroll_id,
            last,
        })
    }

    // A scroll ID points past a whole page. It can expire or advance after
    // checkpointing. On reassignment replay a fresh scroll up to the first
    // unread row, without serializing potentially large pages into state.
    fn resume_scroll(&self, split: &ElasticsearchSplit) -> Result<SearchPage> {
        let mut resume = ElasticsearchSplit::new(&split.index, split.shard_id);
        loop {
            let mut page = self.search(&resume)?;
            let skip = split.from - resume.from;
            if skip == 0 || skip < page.hits.len() {
                page.hits.drain(..skip);
                return Ok(page);
            }
            if page.hits.is_empty() {
                return Err(RhError::new(
                    ErrorCode::Checkpoint,
                    "scroll ended before checkpoint",
                ));
            }
            resume.from += page.hits.len();
            resume.scroll_id = page.scroll_id;
        }
    }
}

impl Source<RowData> for ElasticsearchSource {
    type Split = ElasticsearchSplit;
    type EnumCheckpoint = Vec<ElasticsearchSplit>;
    type Enumerator = SplitQueue<ElasticsearchSplit>;
    type Reader = ElasticsearchReader;

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn create_reader(&self) -> Result<Self::Reader> {
        Ok(ElasticsearchReader {
            source: self.clone(),
            splits: VecDeque::new(),
            page: None,
            no_more_splits: false,
        })
    }

    fn create_enumerator(&self) -> Result<Self::Enumerator> {
        Ok(SplitQueue(
            (0..self.config.scan_shards)
                .map(|id| ElasticsearchSplit::new(&self.config.index, id))
                .collect(),
        ))
    }

    fn restore_enumerator(&self, splits: Self::EnumCheckpoint) -> Result<Self::Enumerator> {
        Ok(SplitQueue(splits.into()))
    }
}

pub struct ElasticsearchReader {
    source: ElasticsearchSource,
    splits: VecDeque<ElasticsearchSplit>,
    page: Option<SearchPage>,
    no_more_splits: bool,
}

impl SourceReader<RowData> for ElasticsearchReader {
    type Split = ElasticsearchSplit;

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<RowData>) -> Result<InputStatus> {
        while let Some(split) = self.splits.front_mut() {
            if self.page.as_ref().is_none_or(|p| p.hits.is_empty()) {
                let mut page = if self.page.is_none() && split.scroll_id.is_some() {
                    self.source.resume_scroll(split)?
                } else {
                    self.source.search(split)?
                };
                if page.hits.is_empty() {
                    self.splits.pop_front();
                    self.page = None;
                    continue;
                }
                split.scroll_id = page.scroll_id.take();
                self.page = Some(page);
            }
            let page = self.page.as_mut().unwrap();
            let hit = &page.hits[0];
            let after = if self.source.sort_field.is_some() {
                let sort = hit["sort"]
                    .as_array()
                    .filter(|v| v.len() == 1 && !v[0].is_null())
                    .ok_or_else(|| {
                        serialization(format!(
                            "missing sort value for {}/{}",
                            hit["_index"], hit["_id"]
                        ))
                    })?;
                if split.search_after.as_ref() == Some(sort) {
                    return Err(serialization("duplicate search_after sort value"));
                }
                Some(sort.clone())
            } else {
                None
            };
            let document = hit
                .get("_source")
                .ok_or_else(|| serialization("search hit has no _source"))?;
            let row = self
                .source
                .decoder
                .deserialize(&serde_json::to_vec(document).map_err(serialization)?)?
                .ok_or_else(|| serialization("missing decoded search hit"))?;
            output.collect(row, None)?;
            split.search_after = after;
            split.from += 1;
            page.hits.pop_front();
            if page.last && page.hits.is_empty() {
                self.splits.pop_front();
                self.page = None;
            }
            return Ok(InputStatus::MoreAvailable);
        }
        Ok(if self.no_more_splits {
            InputStatus::EndOfInput
        } else {
            InputStatus::NothingAvailable
        })
    }

    fn add_splits(&mut self, splits: Vec<Self::Split>) -> Result<()> {
        let config = &self.source.config;
        for split in &splits {
            if split.index != config.index || split.shard_id >= config.scan_shards {
                return Err(invalid("Elasticsearch split does not belong to this scan"));
            }
            if split.search_after.is_some() != (self.source.sort_field.is_some() && split.from > 0)
            {
                return Err(invalid("incompatible search_after checkpoint"));
            }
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
        self.no_more_splits = true;
        self.page = None;
        self.splits.clear();
        Ok(())
    }
}

impl DynamicTableSource for ElasticsearchSource {
    fn as_summary_string(&self) -> String {
        self.config.version.identifier().into()
    }

    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }

    fn scan_rows(&self) -> Result<Vec<RowData>> {
        let mut enumerator = self.create_enumerator()?;
        let mut reader = self.create_reader()?;
        let mut output = CollectingReaderOutput::new();
        loop {
            match reader.poll_next(&mut output)? {
                InputStatus::MoreAvailable => (),
                InputStatus::NothingAvailable => {
                    enumerator.handle_split_request(0)?.assign_to(&mut reader)?
                }
                InputStatus::EndOfInput => break,
            }
        }
        Ok(output.records.into_iter().map(|r| r.value).collect())
    }
}
