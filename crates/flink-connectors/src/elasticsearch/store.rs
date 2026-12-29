use super::{BulkAction, BulkItemResponse};
use crate::common::invalid;
use rh_common_error::Result;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

type Index = BTreeMap<String, Value>;

#[derive(Default)]
struct State {
    indices: BTreeMap<String, Index>,
    next_id: u64,
}

/// In-process cluster shared by cloned handles. Documents are ordered by ID.
#[derive(Clone, Default)]
pub struct ElasticsearchStore(Arc<Mutex<State>>);

impl ElasticsearchStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, index: &str, id: &str) -> Option<Value> {
        self.0.lock().unwrap().indices.get(index)?.get(id).cloned()
    }

    pub fn count(&self, index: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .indices
            .get(index)
            .map_or(0, Index::len)
    }

    pub(super) fn apply(&self, index: &str, action: &BulkAction) -> BulkItemResponse {
        let mut state = self.0.lock().unwrap();
        let id = match action.id() {
            Some(id) => id.to_owned(),
            None => loop {
                state.next_id += 1;
                let id = format!("auto-{}", state.next_id);
                if !state
                    .indices
                    .get(index)
                    .is_some_and(|docs| docs.contains_key(&id))
                {
                    break id;
                }
            },
        };
        let docs = state.indices.entry(index.into()).or_default();
        let status = match action {
            BulkAction::Index { document, .. } => {
                if docs.insert(id, document.clone()).is_some() {
                    200
                } else {
                    201
                }
            }
            BulkAction::Delete { .. } => {
                if docs.remove(&id).is_some() {
                    200
                } else {
                    404
                }
            }
            BulkAction::Update { document, .. } | BulkAction::Upsert { document, .. } => {
                if let Some(old) = docs.get_mut(&id) {
                    merge(old, document);
                    200
                } else if matches!(action, BulkAction::Upsert { .. }) {
                    docs.insert(id, document.clone());
                    201
                } else {
                    return BulkItemResponse {
                        status: 404,
                        error: Some(json!({"type":"document_missing_exception"})),
                    };
                }
            }
        };
        BulkItemResponse {
            status,
            error: None,
        }
    }

    pub(super) fn search(
        &self,
        index: &str,
        shard: usize,
        shards: usize,
        query: &Value,
        from: usize,
        size: usize,
    ) -> Result<Vec<Value>> {
        let term = if query["match_all"].is_object() {
            None
        } else {
            let (name, value) = query["term"]
                .as_object()
                .filter(|fields| fields.len() == 1)
                .and_then(|fields| fields.iter().next())
                .ok_or_else(|| {
                    invalid("the in-process store supports match_all and term queries")
                })?;
            Some((name.as_str(), value.get("value").unwrap_or(value)))
        };
        let state = self.0.lock().unwrap();
        let hits = state
            .indices
            .get(index)
            .into_iter()
            .flatten()
            .filter(|(id, _)| {
                let hash = id.bytes().fold(0usize, |hash, b| {
                    hash.wrapping_mul(31).wrapping_add(b as usize)
                });
                hash % shards == shard
            })
            .filter(|(_, doc)| term.is_none_or(|(field, value)| doc.get(field) == Some(value)))
            .skip(from)
            .take(size)
            .map(|(id, doc)| json!({"_id":id, "_source":doc}))
            .collect();
        Ok(hits)
    }
}

fn merge(old: &mut Value, patch: &Value) {
    if let (Some(old), Some(patch)) = (old.as_object_mut(), patch.as_object()) {
        for (key, value) in patch {
            merge(old.entry(key).or_insert(Value::Null), value);
        }
    } else {
        old.clone_from(patch);
    }
}
