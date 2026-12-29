use super::{
    bson, MongoBulkWriteResult, MongoPartitionSplit, MongoPartitionStrategy, MongoWriteOperation,
};
use crate::common::invalid;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Bound;
use std::sync::{Arc, Mutex};

/// Total ordering over JSON/BSON `_id` values matching MongoDB's BSON type comparison order:
/// Null < Numbers (compared numerically) < String < Object < Array < Boolean.
#[derive(Clone, Debug)]
pub(crate) enum MongoKey {
    Null,
    Int(i128),
    Float(u64),
    Str(String),
    Object(Vec<(String, MongoKey)>),
    Array(Vec<MongoKey>),
    Bool(bool),
}

impl MongoKey {
    pub(crate) fn from_value(v: &Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Self::Int(i128::from(i))
                } else if let Some(u) = n.as_u64() {
                    Self::Int(i128::from(u))
                } else {
                    let f = n.as_f64().unwrap_or(0.0);
                    if f.fract() == 0.0 && f >= (i128::MIN as f64) && f < (i128::MAX as f64) {
                        Self::Int(f as i128)
                    } else {
                        Self::Float(canonical_f64(f))
                    }
                }
            }
            Value::String(s) => Self::Str(s.clone()),
            Value::Object(map) => Self::Object(
                map.iter()
                    .map(|(k, val)| (k.clone(), Self::from_value(val)))
                    .collect(),
            ),
            Value::Array(items) => Self::Array(items.iter().map(Self::from_value).collect()),
            Value::Bool(b) => Self::Bool(*b),
        }
    }

    fn rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Int(_) | Self::Float(_) => 1,
            Self::Str(_) => 2,
            Self::Object(_) => 3,
            Self::Array(_) => 4,
            Self::Bool(_) => 5,
        }
    }

    fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(i) => Some(*i as f64),
            Self::Float(bits) => Some(decode_canonical_f64(*bits)),
            _ => None,
        }
    }
}

fn canonical_f64(v: f64) -> u64 {
    if v == 0.0 {
        return 0.0f64.to_bits() ^ (1u64 << 63);
    }
    if v.is_nan() {
        return u64::MAX;
    }
    let bits = v.to_bits();
    if bits & (1u64 << 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

fn decode_canonical_f64(encoded: u64) -> f64 {
    let bits = if encoded & (1u64 << 63) != 0 {
        encoded ^ (1u64 << 63)
    } else {
        !encoded
    };
    f64::from_bits(bits)
}

impl PartialEq for MongoKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for MongoKey {}

impl PartialOrd for MongoKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MongoKey {
    fn cmp(&self, other: &Self) -> Ordering {
        let r = self.rank().cmp(&other.rank());
        if r != Ordering::Equal {
            return r;
        }
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => a.cmp(b),
            (Self::Int(a), Self::Float(_)) => {
                let b = other.as_f64().unwrap();
                (*a as f64).total_cmp(&b)
            }
            (Self::Float(_), Self::Int(b)) => {
                let a = self.as_f64().unwrap();
                a.total_cmp(&(*b as f64))
            }
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            (Self::Object(a), Self::Object(b)) => a.cmp(b),
            (Self::Array(a), Self::Array(b)) => a.cmp(b),
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }
}

/// Explicit shard chunk `[min_key, max_key)` metadata for [`MongoPartitionStrategy::Sharded`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MongoShardChunk {
    pub shard: String,
    pub min_key: Option<Value>,
    pub max_key: Option<Value>,
}

impl MongoShardChunk {
    pub fn new(shard: impl Into<String>, min_key: Option<Value>, max_key: Option<Value>) -> Self {
        Self {
            shard: shard.into(),
            min_key,
            max_key,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MongoFindRequest {
    pub database: String,
    pub collection: String,
    pub filter: Value,
    pub projection: Option<Vec<String>>,
    pub min_key: Option<Value>,
    pub max_key: Option<Value>,
    pub skip: usize,
    pub limit: Option<usize>,
    pub batch_size: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MongoCursorBatch {
    pub cursor_id: Option<u64>,
    pub documents: Vec<Value>,
}

struct CursorState {
    database: String,
    collection: String,
    remaining: VecDeque<Value>,
}

enum TransactionState {
    Prepared {
        database: String,
        collection: String,
        operations: Vec<MongoWriteOperation>,
    },
    Committed,
    Aborted,
}

type Collection = BTreeMap<MongoKey, Value>;

#[derive(Default)]
struct State {
    collections: BTreeMap<(String, String), Collection>,
    shard_chunks: BTreeMap<(String, String), Vec<MongoShardChunk>>,
    cursors: HashMap<u64, CursorState>,
    transactions: BTreeMap<u64, TransactionState>,
    next_oid: u64,
    next_cursor_id: u64,
    next_txn_id: u64,
}

/// Thread-safe in-memory MongoDB store supporting collections, cursors, shard metadata,
/// bulkWrite operations, and staged checkpoint transactions.
#[derive(Clone, Default)]
pub struct MongoStore(Arc<Mutex<State>>);

impl MongoStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, database: &str, collection: &str, id: &Value) -> Option<Value> {
        let key = MongoKey::from_value(id);
        self.0
            .lock()
            .unwrap()
            .collections
            .get(&(database.into(), collection.into()))?
            .get(&key)
            .cloned()
    }

    pub(super) fn drop_collection(&self, database: &str, collection: &str) {
        let mut state = self.0.lock().unwrap();
        let ns = (database.to_owned(), collection.to_owned());
        state.collections.remove(&ns);
        state.shard_chunks.remove(&ns);
        state
            .cursors
            .retain(|_, c| c.database != database || c.collection != collection);
    }

    pub fn count(&self, database: &str, collection: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .collections
            .get(&(database.into(), collection.into()))
            .map_or(0, Collection::len)
    }

    pub fn all_documents(&self, database: &str, collection: &str) -> Vec<Value> {
        self.0
            .lock()
            .unwrap()
            .collections
            .get(&(database.into(), collection.into()))
            .map_or_else(Vec::new, |c| c.values().cloned().collect())
    }

    pub fn insert_many(
        &self,
        database: &str,
        collection: &str,
        documents: impl IntoIterator<Item = Value>,
    ) -> Result<MongoBulkWriteResult> {
        let ops: Vec<_> = documents
            .into_iter()
            .map(MongoWriteOperation::insert_one)
            .collect();
        self.bulk_write(database, collection, &ops)
    }

    pub fn set_shard_chunks(&self, database: &str, collection: &str, chunks: Vec<MongoShardChunk>) {
        self.0
            .lock()
            .unwrap()
            .shard_chunks
            .insert((database.into(), collection.into()), chunks);
    }

    pub fn active_cursors(&self) -> usize {
        self.0.lock().unwrap().cursors.len()
    }

    pub fn kill_cursor(&self, cursor_id: u64) -> bool {
        self.0.lock().unwrap().cursors.remove(&cursor_id).is_some()
    }

    pub fn plan_splits(
        &self,
        database: &str,
        collection: &str,
        strategy: MongoPartitionStrategy,
        record_size: usize,
        samples_per_partition: usize,
        filter: &Value,
    ) -> Result<Vec<MongoPartitionSplit>> {
        if record_size == 0 || samples_per_partition == 0 {
            return Err(invalid("partition size and sample count must be positive"));
        }
        validate_filter(filter)?;
        let state = self.0.lock().unwrap();
        let ns_key = (database.to_owned(), collection.to_owned());
        let coll = state.collections.get(&ns_key);

        let make_range_splits =
            |prefix: &str, boundaries: Vec<Value>| -> Vec<MongoPartitionSplit> {
                let mut splits = Vec::with_capacity(boundaries.len() + 1);
                let mut prev: Option<Value> = None;
                for (idx, bound) in boundaries.into_iter().enumerate() {
                    splits.push(MongoPartitionSplit::key_range(
                        format!("{database}.{collection}-{prefix}-{idx}"),
                        database,
                        collection,
                        prev,
                        Some(bound.clone()),
                    ));
                    prev = Some(bound);
                }
                let last_idx = splits.len();
                splits.push(MongoPartitionSplit::key_range(
                    format!("{database}.{collection}-{prefix}-{last_idx}"),
                    database,
                    collection,
                    prev,
                    None,
                ));
                splits
            };

        let exact_boundaries = || {
            coll.into_iter()
                .flatten()
                .skip(record_size)
                .step_by(record_size)
                .map(|(_, doc)| doc["_id"].clone())
                .collect()
        };
        let splits = match strategy {
            MongoPartitionStrategy::Single => make_range_splits("single", vec![]),
            MongoPartitionStrategy::SplitVector => {
                make_range_splits("splitvec", exact_boundaries())
            }
            MongoPartitionStrategy::Sample => {
                // Systematic sampling over the ordered index. Round each quantile
                // independently so the remainder is spread over the partitions.
                let count = coll.map_or(0, Collection::len);
                let partitions = count.div_ceil(record_size).max(1);
                let stride = (count / partitions / samples_per_partition).max(1);
                let samples: Vec<_> = coll
                    .into_iter()
                    .flatten()
                    .step_by(stride)
                    .map(|(_, doc)| &doc["_id"])
                    .collect();
                let boundaries = (1..partitions)
                    .map(|i| {
                        let index = (i * samples.len()).div_ceil(partitions);
                        samples[index].clone()
                    })
                    .collect();
                make_range_splits("sample", boundaries)
            }
            MongoPartitionStrategy::Sharded => {
                let Some(chunks) = state
                    .shard_chunks
                    .get(&ns_key)
                    .filter(|chunks| !chunks.is_empty())
                else {
                    return Ok(make_range_splits("shard", exact_boundaries()));
                };
                let mut chunks: Vec<_> = chunks.iter().collect();
                chunks.sort_by_cached_key(|chunk| chunk.min_key.as_ref().map(MongoKey::from_value));
                let mut splits = Vec::with_capacity(chunks.len());
                let mut previous_end = None;
                for (idx, chunk) in chunks.into_iter().enumerate() {
                    let min = chunk.min_key.as_ref().map(MongoKey::from_value);
                    let max = chunk.max_key.as_ref().map(MongoKey::from_value);
                    if min
                        .as_ref()
                        .zip(max.as_ref())
                        .is_some_and(|(lo, hi)| lo >= hi)
                        || (idx > 0 && (min.is_none() || min != previous_end))
                    {
                        return Err(invalid(
                            "MongoDB shard chunks must be contiguous and disjoint",
                        ));
                    }
                    previous_end = max;
                    splits.push(MongoPartitionSplit::key_range(
                        format!("{database}.{collection}-{}-{idx}", chunk.shard),
                        database,
                        collection,
                        chunk.min_key.clone(),
                        chunk.max_key.clone(),
                    ));
                }
                if let Some(coll) = coll {
                    let lower = splits[0].min_key.as_ref().map(MongoKey::from_value);
                    if lower
                        .as_ref()
                        .zip(coll.keys().next())
                        .is_some_and(|(lo, first)| lo > first)
                        || previous_end
                            .as_ref()
                            .zip(coll.keys().next_back())
                            .is_some_and(|(hi, last)| hi <= last)
                    {
                        return Err(invalid("MongoDB shard chunks do not cover the collection"));
                    }
                }
                splits
            }
            MongoPartitionStrategy::Pagination => {
                let matching_total = coll
                    .into_iter()
                    .flatten()
                    .filter(|(_, doc)| matches_filter(doc, filter))
                    .count();
                let pages = matching_total.div_ceil(record_size).max(1);
                (0..pages)
                    .map(|page| {
                        let skip = page * record_size;
                        let limit = (page + 1 < pages).then_some(record_size);
                        MongoPartitionSplit::paginated(
                            format!("{database}.{collection}-page-{page}"),
                            database,
                            collection,
                            skip,
                            limit,
                        )
                    })
                    .collect()
            }
        };
        Ok(splits)
    }

    pub fn find(&self, req: &MongoFindRequest) -> Result<MongoCursorBatch> {
        if req.batch_size == 0 {
            return Err(invalid("MongoDB find batchSize must be positive"));
        }
        validate_filter(&req.filter)?;
        let mut state = self.0.lock().unwrap();
        let lower = req.min_key.as_ref().map_or(Bound::Unbounded, |v| {
            Bound::Included(MongoKey::from_value(v))
        });
        let upper = req.max_key.as_ref().map_or(Bound::Unbounded, |v| {
            Bound::Excluded(MongoKey::from_value(v))
        });

        if let (Bound::Included(lo), Bound::Excluded(hi)) = (&lower, &upper) {
            if lo >= hi {
                return Ok(MongoCursorBatch {
                    cursor_id: None,
                    documents: vec![],
                });
            }
        }

        let mut matched: VecDeque<Value> = state
            .collections
            .get(&(req.database.clone(), req.collection.clone()))
            .map(|coll| coll.range((lower, upper)))
            .into_iter()
            .flatten()
            .map(|(_, doc)| doc)
            .filter(|doc| matches_filter(doc, &req.filter))
            .skip(req.skip)
            .take(req.limit.unwrap_or(usize::MAX))
            .map(|doc| project_document(doc, req.projection.as_deref()))
            .collect();

        let n = req.batch_size.min(matched.len());
        let first_batch: Vec<Value> = matched.drain(..n).collect();
        let cursor_id = if matched.is_empty() {
            None
        } else {
            state.next_cursor_id += 1;
            let cid = state.next_cursor_id;
            state.cursors.insert(
                cid,
                CursorState {
                    database: req.database.clone(),
                    collection: req.collection.clone(),
                    remaining: matched,
                },
            );
            Some(cid)
        };
        Ok(MongoCursorBatch {
            cursor_id,
            documents: first_batch,
        })
    }

    pub fn get_more(
        &self,
        database: &str,
        collection: &str,
        cursor_id: u64,
        batch_size: usize,
    ) -> Result<MongoCursorBatch> {
        if batch_size == 0 {
            return Err(invalid("MongoDB getMore batchSize must be positive"));
        }
        let mut state = self.0.lock().unwrap();
        let cursor = state.cursors.get_mut(&cursor_id).ok_or_else(|| {
            RhError::new(
                ErrorCode::State,
                format!("CursorNotFound (code 43): cursor id {cursor_id} not found"),
            )
        })?;
        if cursor.database != database || cursor.collection != collection {
            return Err(invalid("getMore namespace does not match cursor namespace"));
        }
        let n = batch_size.min(cursor.remaining.len());
        let next_batch: Vec<Value> = cursor.remaining.drain(..n).collect();
        let exhausted = cursor.remaining.is_empty();
        if exhausted {
            state.cursors.remove(&cursor_id);
        }
        Ok(MongoCursorBatch {
            cursor_id: (!exhausted).then_some(cursor_id),
            documents: next_batch,
        })
    }

    pub fn bulk_write(
        &self,
        database: &str,
        collection: &str,
        operations: &[MongoWriteOperation],
    ) -> Result<MongoBulkWriteResult> {
        for op in operations {
            op.validate()?;
        }
        let mut state = self.0.lock().unwrap();
        apply_operations(&mut state, database, collection, operations)
    }

    pub fn prepare_transaction(
        &self,
        txn_id: Option<u64>,
        database: &str,
        collection: &str,
        operations: &[MongoWriteOperation],
    ) -> Result<u64> {
        for op in operations {
            op.validate()?;
        }
        let mut state = self.0.lock().unwrap();
        let id = match txn_id {
            Some(existing) => {
                match state.transactions.get_mut(&existing) {
                    Some(TransactionState::Prepared {
                        database: db,
                        collection: coll,
                        operations: staged,
                    }) => {
                        if db != database || coll != collection {
                            return Err(invalid("transaction namespace mismatch"));
                        }
                        staged.extend_from_slice(operations);
                    }
                    _ => return Err(invalid("unknown, committed, or aborted transaction")),
                }
                existing
            }
            None => {
                state.next_txn_id += 1;
                let id = state.next_txn_id;
                state.transactions.insert(
                    id,
                    TransactionState::Prepared {
                        database: database.to_owned(),
                        collection: collection.to_owned(),
                        operations: operations.to_vec(),
                    },
                );
                id
            }
        };
        Ok(id)
    }

    /// Commits a prepared transaction. Returns `Ok(true)` if already committed on replay,
    /// or `Ok(false)` on first commit.
    pub fn commit_transaction(&self, txn_id: u64) -> Result<bool> {
        let mut state = self.0.lock().unwrap();
        match state.transactions.get(&txn_id) {
            Some(TransactionState::Committed) => return Ok(true),
            Some(TransactionState::Prepared { .. }) => {}
            Some(TransactionState::Aborted) => {
                return Err(RhError::new(
                    ErrorCode::State,
                    format!("MongoDB transaction {txn_id} was already aborted"),
                ))
            }
            None => {
                return Err(RhError::new(
                    ErrorCode::State,
                    format!("unknown MongoDB transaction {txn_id}"),
                ))
            }
        }
        let Some(TransactionState::Prepared {
            database,
            collection,
            operations,
        }) = state.transactions.remove(&txn_id)
        else {
            unreachable!()
        };
        match apply_operations(&mut state, &database, &collection, &operations) {
            Ok(_) => {
                state
                    .transactions
                    .insert(txn_id, TransactionState::Committed);
                Ok(false)
            }
            Err(err) => {
                state.transactions.insert(
                    txn_id,
                    TransactionState::Prepared {
                        database,
                        collection,
                        operations,
                    },
                );
                Err(err)
            }
        }
    }

    pub fn abort_transaction(&self, txn_id: u64) -> Result<()> {
        let mut state = self.0.lock().unwrap();
        match state.transactions.get_mut(&txn_id) {
            Some(TransactionState::Aborted) => Ok(()),
            Some(slot @ TransactionState::Prepared { .. }) => {
                *slot = TransactionState::Aborted;
                Ok(())
            }
            Some(TransactionState::Committed) => Err(RhError::new(
                ErrorCode::State,
                format!("cannot abort already committed MongoDB transaction {txn_id}"),
            )),
            None => Err(RhError::new(
                ErrorCode::State,
                format!("unknown MongoDB transaction {txn_id}"),
            )),
        }
    }
}

fn next_generated_id(next_oid: &mut u64, coll: &Collection) -> Value {
    loop {
        *next_oid += 1;
        let candidate = Value::String(format!("oid-{:016x}", *next_oid));
        if !coll.contains_key(&MongoKey::from_value(&candidate)) {
            return candidate;
        }
    }
}

fn find_first_matching_key(coll: &Collection, filter: &Value) -> Option<(MongoKey, Value)> {
    if let Some(obj) = filter.as_object() {
        if let Some(id_filter) = obj.get("_id") {
            if operators(id_filter).is_none() && !id_filter.is_null() {
                let key = MongoKey::from_value(id_filter);
                if let Some(doc) = coll.get(&key) {
                    if matches_filter(doc, filter) {
                        return Some((key, doc["_id"].clone()));
                    }
                }
                return None;
            }
        }
    }
    coll.iter()
        .find(|(_, doc)| matches_filter(doc, filter))
        .map(|(k, doc)| (k.clone(), doc["_id"].clone()))
}

fn extract_filter_equality_fields(filter: &Value, target: &mut Map<String, Value>) {
    let Some(obj) = filter.as_object() else {
        return;
    };
    for (k, v) in obj {
        if k.starts_with('$') {
            continue;
        }
        if let Some(op_map) = operators(v) {
            if let Some(eq_val) = op_map.get("$eq") {
                set_dotted_field(target, k, eq_val.clone());
            }
            continue;
        }
        set_dotted_field(target, k, v.clone());
    }
}

fn apply_operations(
    state: &mut State,
    database: &str,
    collection: &str,
    operations: &[MongoWriteOperation],
) -> Result<MongoBulkWriteResult> {
    let mut next_oid = state.next_oid;
    let ns = (database.to_owned(), collection.to_owned());
    let mut working = state.collections.get(&ns).cloned().unwrap_or_default();
    let mut result = MongoBulkWriteResult::default();

    for op in operations {
        match op {
            MongoWriteOperation::InsertOne { document } => {
                let mut doc = document.clone();
                let obj = doc
                    .as_object_mut()
                    .ok_or_else(|| invalid("InsertOne document must be a JSON object"))?;
                let id_val = match obj.get("_id") {
                    Some(v) if !v.is_null() => v.clone(),
                    _ => {
                        let gen = next_generated_id(&mut next_oid, &working);
                        obj.insert("_id".into(), gen.clone());
                        gen
                    }
                };
                let key = MongoKey::from_value(&id_val);
                if working.contains_key(&key) {
                    return Err(RhError::new(
                        ErrorCode::State,
                        format!("E11000 duplicate key error on _id: {id_val}"),
                    ));
                }
                working.insert(key, doc);
                result.inserted_count += 1;
            }
            MongoWriteOperation::ReplaceOne {
                filter,
                replacement,
                upsert,
            } => {
                let existing = find_first_matching_key(&working, filter);
                let matched = existing.is_some();
                let replacement_id = replacement.get("_id").filter(|v| !v.is_null());
                let id = if let Some((_, id)) = existing {
                    id
                } else if *upsert {
                    let mut seed = Map::new();
                    extract_filter_equality_fields(filter, &mut seed);
                    seed.remove("_id")
                        .filter(|v| !v.is_null())
                        .or_else(|| replacement_id.cloned())
                        .unwrap_or_else(|| next_generated_id(&mut next_oid, &working))
                } else {
                    continue;
                };
                let key = MongoKey::from_value(&id);
                if replacement_id.is_some_and(|value| MongoKey::from_value(value) != key) {
                    return Err(RhError::new(
                        ErrorCode::State,
                        "cannot replace immutable '_id' field",
                    ));
                }
                let mut new_doc = replacement.clone();
                new_doc["_id"] = id;
                if matched {
                    result.matched_count += 1;
                    if working.get(&key) != Some(&new_doc) {
                        working.insert(key, new_doc);
                        result.modified_count += 1;
                    }
                } else {
                    if working.contains_key(&key) {
                        return Err(RhError::new(
                            ErrorCode::State,
                            format!(
                                "E11000 duplicate key error on upsert _id: {}",
                                new_doc["_id"]
                            ),
                        ));
                    }
                    working.insert(key, new_doc);
                    result.upserted_count += 1;
                }
            }
            MongoWriteOperation::UpdateOne {
                filter,
                update,
                upsert,
            } => {
                if let Some((existing_key, existing_id)) = find_first_matching_key(&working, filter)
                {
                    let current = working.get(&existing_key).unwrap();
                    let mut updated = current.clone();
                    apply_update_doc(
                        updated.as_object_mut().unwrap(),
                        update,
                        &existing_id,
                        false,
                    )?;
                    result.matched_count += 1;
                    if &updated != current {
                        working.insert(existing_key, updated);
                        result.modified_count += 1;
                    }
                } else if *upsert {
                    let mut base = Map::new();
                    extract_filter_equality_fields(filter, &mut base);
                    let id_val = base
                        .get("_id")
                        .filter(|v| !v.is_null())
                        .cloned()
                        .unwrap_or_else(|| {
                            let gen = next_generated_id(&mut next_oid, &working);
                            base.insert("_id".into(), gen.clone());
                            gen
                        });
                    apply_update_doc(&mut base, update, &id_val, true)?;
                    base.insert("_id".into(), id_val.clone());
                    let key = MongoKey::from_value(&id_val);
                    if working.contains_key(&key) {
                        return Err(RhError::new(
                            ErrorCode::State,
                            format!("E11000 duplicate key error on upsert _id: {id_val}"),
                        ));
                    }
                    working.insert(key, Value::Object(base));
                    result.upserted_count += 1;
                }
            }
            MongoWriteOperation::DeleteOne { filter } => {
                if let Some((existing_key, _)) = find_first_matching_key(&working, filter) {
                    working.remove(&existing_key);
                    result.deleted_count += 1;
                }
            }
        }
    }

    state.next_oid = next_oid;
    state.collections.insert(ns, working);
    Ok(result)
}

fn apply_update_doc(
    target: &mut Map<String, Value>,
    update: &Value,
    expected_id: &Value,
    is_insert: bool,
) -> Result<()> {
    let update_obj = update
        .as_object()
        .ok_or_else(|| invalid("UpdateOne update must be a JSON object"))?;
    if update_obj.keys().any(|key| key.starts_with('$')) {
        for (op, spec) in update_obj {
            let fields = spec.as_object().ok_or_else(|| {
                invalid(format!("update operator {op} requires an object operand"))
            })?;
            for (path, value) in fields {
                match op.as_str() {
                    "$setOnInsert" if !is_insert => (),
                    "$set" | "$setOnInsert" => set_dotted_field(target, path, value.clone()),
                    "$unset" => unset_dotted_field(target, path),
                    "$inc" => inc_dotted_field(target, path, value)?,
                    _ => {
                        return Err(invalid(format!(
                            "unsupported MongoDB update operator: {op}"
                        )))
                    }
                }
            }
        }
    } else {
        for (path, value) in update_obj {
            set_dotted_field(target, path, value.clone());
        }
    }
    // Check the result so dotted paths inside a compound _id cannot change
    // the document without also changing its index key.
    if target.get("_id") != Some(expected_id) {
        return Err(RhError::new(
            ErrorCode::State,
            "cannot modify immutable '_id' field",
        ));
    }
    Ok(())
}

fn get_dotted_field<'a>(doc: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = doc;
    for segment in path.split('.') {
        cur = cur.as_object()?.get(segment)?;
    }
    Some(cur)
}

fn set_dotted_field(target: &mut Map<String, Value>, path: &str, value: Value) {
    let mut parts = path.split('.').peekable();
    let mut current = target;
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            current.insert(part.to_owned(), value);
            return;
        }
        let entry = current.entry(part.to_owned()).or_insert_with(|| json!({}));
        if !entry.is_object() {
            *entry = json!({});
        }
        current = entry.as_object_mut().unwrap();
    }
}

fn unset_dotted_field(target: &mut Map<String, Value>, path: &str) {
    let mut parts = path.split('.').peekable();
    let mut current = target;
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            current.remove(part);
            return;
        }
        let Some(next) = current.get_mut(part).and_then(Value::as_object_mut) else {
            return;
        };
        current = next;
    }
}

fn inc_dotted_field(target: &mut Map<String, Value>, path: &str, delta: &Value) -> Result<()> {
    let mut parts = path.split('.');
    let existing = target
        .get(parts.next().unwrap())
        .and_then(|first| parts.try_fold(first, |value, key| value.get(key)));
    let updated = match (existing, delta) {
        (None, Value::Number(d)) => Value::Number(d.clone()),
        (Some(Value::Number(cur)), Value::Number(d)) => {
            if let (Some(a), Some(b)) = (cur.as_i64(), d.as_i64()) {
                json!(a.saturating_add(b))
            } else {
                let a = cur.as_f64().unwrap_or(0.0);
                let b = d.as_f64().unwrap_or(0.0);
                json!(a + b)
            }
        }
        _ => return Err(invalid("$inc requires numeric field and numeric delta")),
    };
    set_dotted_field(target, path, updated);
    Ok(())
}

// Reject unsupported predicates before scanning or writing. Treating a bad
// predicate as a non-match could turn an update into an unintended upsert.
pub(super) fn validate_filter(filter: &Value) -> Result<()> {
    let fields = filter
        .as_object()
        .ok_or_else(|| invalid("MongoDB filter must be a JSON object"))?;
    for (key, condition) in fields {
        match key.as_str() {
            "$and" | "$or" | "$nor" => {
                let clauses = condition
                    .as_array()
                    .filter(|a| !a.is_empty())
                    .ok_or_else(|| invalid(format!("{key} expects a nonempty array of filters")))?;
                for clause in clauses {
                    validate_filter(clause)?;
                }
            }
            field if field.starts_with('$') => {
                return Err(invalid(format!("unknown MongoDB predicate {key}")))
            }
            _ => validate_condition(condition)?,
        }
    }
    Ok(())
}

fn operators(condition: &Value) -> Option<&Map<String, Value>> {
    condition.as_object().filter(|obj| {
        obj.keys().any(|k| k.starts_with('$')) && !bson::is_extended_literal(condition)
    })
}

fn validate_condition(condition: &Value) -> Result<()> {
    let Some(operators) = operators(condition) else {
        return Ok(());
    };
    for (op, arg) in operators {
        match op.as_str() {
            "$eq" | "$ne" | "$lt" | "$lte" | "$gt" | "$gte" => (),
            "$in" | "$nin" if arg.is_array() => (),
            "$exists" if arg.is_boolean() => (),
            "$not" if arg.is_object() => validate_condition(arg)?,
            _ => return Err(invalid(format!("invalid MongoDB filter operator {op}"))),
        }
    }
    Ok(())
}

fn matches_filter(doc: &Value, filter: &Value) -> bool {
    let Some(filter_obj) = filter.as_object() else {
        return false;
    };
    for (key, cond) in filter_obj {
        match key.as_str() {
            "$and" => {
                let Some(arr) = cond.as_array() else {
                    return false;
                };
                if !arr.iter().all(|sub| matches_filter(doc, sub)) {
                    return false;
                }
            }
            "$or" => {
                let Some(arr) = cond.as_array() else {
                    return false;
                };
                if !arr.iter().any(|sub| matches_filter(doc, sub)) {
                    return false;
                }
            }
            "$nor" => {
                let Some(arr) = cond.as_array() else {
                    return false;
                };
                if arr.iter().any(|sub| matches_filter(doc, sub)) {
                    return false;
                }
            }
            field => {
                let actual = get_dotted_field(doc, field);
                if !matches_field_condition(actual, cond) {
                    return false;
                }
            }
        }
    }
    true
}

fn matches_field_condition(actual: Option<&Value>, cond: &Value) -> bool {
    if let Some(op_obj) = operators(cond) {
        return op_obj.iter().all(|(op, operand)| match op.as_str() {
            "$eq" => value_eq(actual, operand),
            "$ne" => !value_eq(actual, operand),
            "$gt" => actual.is_some_and(|a| {
                same_bson_orderable(a, operand)
                    && MongoKey::from_value(a) > MongoKey::from_value(operand)
            }),
            "$gte" => actual.is_some_and(|a| {
                same_bson_orderable(a, operand)
                    && MongoKey::from_value(a) >= MongoKey::from_value(operand)
            }),
            "$lt" => actual.is_some_and(|a| {
                same_bson_orderable(a, operand)
                    && MongoKey::from_value(a) < MongoKey::from_value(operand)
            }),
            "$lte" => actual.is_some_and(|a| {
                same_bson_orderable(a, operand)
                    && MongoKey::from_value(a) <= MongoKey::from_value(operand)
            }),
            "$in" => operand
                .as_array()
                .is_some_and(|arr| arr.iter().any(|item| value_eq(actual, item))),
            "$nin" => operand
                .as_array()
                .is_some_and(|arr| !arr.iter().any(|item| value_eq(actual, item))),
            "$exists" => operand
                .as_bool()
                .is_some_and(|want| actual.is_some() == want),
            "$not" => !matches_field_condition(actual, operand),
            _ => false,
        });
    }
    value_eq(actual, cond)
}

fn same_bson_orderable(a: &Value, b: &Value) -> bool {
    !a.is_null() && !b.is_null() && MongoKey::from_value(a).rank() == MongoKey::from_value(b).rank()
}

fn value_eq(actual: Option<&Value>, expected: &Value) -> bool {
    match (actual, expected) {
        (None | Some(Value::Null), Value::Null) => true,
        (Some(a), b) => MongoKey::from_value(a) == MongoKey::from_value(b),
        (None, _) => false,
    }
}

pub(crate) fn project_document(doc: &Value, projection: Option<&[String]>) -> Value {
    let Some(fields) = projection else {
        return doc.clone();
    };
    let Some(src) = doc.as_object() else {
        return doc.clone();
    };
    let mut out = Map::new();
    for field in fields {
        if let Some(val) = get_dotted_field(doc, field) {
            set_dotted_field(&mut out, field, val.clone());
        } else if let Some(val) = src.get(field) {
            out.insert(field.clone(), val.clone());
        }
    }
    Value::Object(out)
}
