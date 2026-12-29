use super::{mock_server, CdcKey, CdcOffset, CdcTableId};
use crate::common::invalid;
use flink_table_common::{RowData, RowKind};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Mutex, OnceLock},
};

#[derive(Serialize, Deserialize)]
pub(super) struct Request {
    table: CdcTableId,
    key_index: usize,
    operation: Operation,
}

#[derive(Serialize, Deserialize)]
pub(super) enum Operation {
    Insert(RowData, i64),
    Update(RowData, i64),
    Delete(CdcKey, i64),
    Discover {
        chunk_size: Option<usize>,
        position: Option<u64>,
    },
    Snapshot {
        start: Option<CdcKey>,
        end: Option<CdcKey>,
        low: u64,
        high: Option<u64>,
    },
    Read {
        after: u64,
        until: Option<u64>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Image {
    pub key: CdcKey,
    pub row: RowData,
    pub timestamp: i64,
    pub position: u64,
    pub tx_id: u64,
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Reply {
    pub head: u64,
    position: u64,
    tx_id: u64,
    pub boundaries: Vec<CdcKey>,
    pub images: Vec<Image>,
}

impl Reply {
    pub fn offset(&self, origin: &CdcOffset) -> CdcOffset {
        origin.at(self.position, self.tx_id)
    }
}

#[derive(Default)]
struct TableState {
    key_index: usize,
    log: Vec<Image>,
    // Indices of committed versions, including tombstones. A checkpoint can
    // re-read any range as of its original high watermark without retaining
    // the entire table or serializing a reader's deduplication buffer.
    versions: BTreeMap<CdcKey, Vec<usize>>,
}

impl TableState {
    fn live_row(&self, key: &CdcKey) -> Option<&RowData> {
        let row = &self.log[*self.versions.get(key)?.last()?].row;
        (row.kind != RowKind::Delete).then_some(row)
    }

    fn append(&mut self, key: CdcKey, row: RowData, timestamp: i64, tx_id: u64) {
        if row.kind != RowKind::UpdateBefore {
            self.versions
                .entry(key.clone())
                .or_default()
                .push(self.log.len());
        }
        self.log.push(Image {
            key,
            row,
            timestamp,
            position: self.log.len() as u64 + 1,
            tx_id,
        });
    }

    fn execute(&mut self, op: Operation) -> Result<Reply> {
        let mut reply = Reply::default();
        let head = self.log.len() as u64;
        let mut position = head;
        let tx_id = self.log.last().map_or(1, |image| image.tx_id + 1);
        match op {
            Operation::Insert(mut row, time) => {
                let key = CdcKey::extract(&row, self.key_index)?;
                if self.live_row(&key).is_some() {
                    return Err(invalid("duplicate CDC primary key"));
                }
                row.kind = RowKind::Insert;
                self.append(key, row, time, tx_id);
                position += 1;
            }
            Operation::Update(mut row, time) => {
                let key = CdcKey::extract(&row, self.key_index)?;
                let mut before = self
                    .live_row(&key)
                    .ok_or_else(|| invalid("unknown CDC key"))?
                    .clone();
                before.kind = RowKind::UpdateBefore;
                row.kind = RowKind::UpdateAfter;
                // Both images are appended under the same lock. Discovery and
                // snapshot watermarks can never cut through this update.
                self.append(key.clone(), before, time, tx_id);
                self.append(key, row, time, tx_id);
                position += 2;
            }
            Operation::Delete(key, time) => {
                let mut row = self
                    .live_row(&key)
                    .ok_or_else(|| invalid("unknown CDC key"))?
                    .clone();
                row.kind = RowKind::Delete;
                self.append(key, row, time, tx_id);
                position += 1;
            }
            Operation::Discover {
                chunk_size,
                position: requested,
            } => {
                position = requested.unwrap_or(head);
                if let Some(size) = chunk_size {
                    if size == 0 {
                        return Err(invalid("CDC chunk size must be positive"));
                    }
                    reply.boundaries = self
                        .versions
                        .keys()
                        .filter(|key| self.live_row(key).is_some())
                        .step_by(size)
                        .skip(1)
                        .cloned()
                        .collect();
                }
            }
            Operation::Snapshot {
                start,
                end,
                low,
                high,
            } => {
                position = high.unwrap_or(head);
                if low > position
                    || start
                        .as_ref()
                        .zip(end.as_ref())
                        .is_some_and(|(a, b)| a >= b)
                {
                    return Err(invalid("invalid CDC snapshot bounds"));
                }
                let range = (
                    start.map_or(Unbounded, Included),
                    end.map_or(Unbounded, Excluded),
                );
                for indices in self.versions.range(range).map(|(_, v)| v) {
                    // Return the image at low and the committed changes in
                    // (low, high] for this key. Before-images aren't versions.
                    let base = indices.partition_point(|&i| i < low as usize);
                    let end = indices.partition_point(|&i| i < position as usize);
                    for &i in &indices[base.saturating_sub(1)..end] {
                        reply.images.push(self.log[i].clone());
                    }
                }
            }
            Operation::Read { after, until } => {
                position = until.unwrap_or(head);
                if after > position || position > head {
                    return Err(invalid("invalid CDC stream bounds"));
                }
                reply.images = self.log[after as usize..position as usize]
                    .iter()
                    .take(256)
                    .cloned()
                    .collect();
            }
        }
        if position > self.log.len() as u64 {
            return Err(invalid("CDC offset exceeds the end of the log"));
        }
        reply.position = position;
        reply.head = self.log.len() as u64;
        if position > 0 {
            reply.tx_id = self.log[position as usize - 1].tx_id;
        }
        Ok(reply)
    }
}

type Tables = Arc<Mutex<BTreeMap<CdcTableId, TableState>>>;

#[derive(Clone)]
enum Backend {
    Memory(Tables),
    Tcp(SocketAddr),
}

/// Each table has an append-only simulated log. Positions start at one, with
/// zero denoting the empty log. Clones share the same database.
#[derive(Clone)]
pub struct CdcDatabase(Backend);

impl Default for CdcDatabase {
    fn default() -> Self {
        Self(Backend::Memory(Tables::default()))
    }
}

impl CdcDatabase {
    pub fn new() -> Self {
        Self::default()
    }

    /// Connect to a named in-memory endpoint or a loopback CDC mock server.
    pub fn connect(hostname: &str, port: u16) -> Result<Self> {
        static DATABASES: OnceLock<Mutex<BTreeMap<(String, u16), CdcDatabase>>> = OnceLock::new();
        if port == 0 {
            return Err(invalid("CDC port must be positive"));
        }
        if let Some(name) = hostname.strip_prefix("mem://") {
            if name.is_empty()
                || name.contains(['/', '?', '#', ':'])
                || name.contains(char::is_whitespace)
            {
                return Err(invalid("invalid CDC mem:// hostname"));
            }
            return Ok(DATABASES
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .entry((name.into(), port))
                .or_default()
                .clone());
        }
        let host = if hostname == "localhost" {
            "127.0.0.1"
        } else {
            hostname
        };
        let addr = host
            .parse()
            .map(|ip| SocketAddr::new(ip, port))
            .ok()
            .filter(|addr| addr.ip().is_loopback())
            .ok_or_else(|| invalid("expected a mem:// or loopback CDC hostname"))?;
        Ok(Self(Backend::Tcp(addr)))
    }

    pub fn table(
        &self,
        database: impl Into<String>,
        schema: impl Into<String>,
        table: impl Into<String>,
    ) -> CdcTable {
        CdcTable {
            db: self.clone(),
            id: CdcTableId {
                database: database.into(),
                schema: schema.into(),
                table: table.into(),
            },
            key_index: 0,
        }
    }

    pub(super) fn request(&self, request: Request) -> Result<Reply> {
        match &self.0 {
            Backend::Tcp(address) => mock_server::exchange(address, &request),
            Backend::Memory(tables) => {
                let mut tables = tables.lock().unwrap();
                let table = tables.entry(request.table).or_insert_with(|| TableState {
                    key_index: request.key_index,
                    ..Default::default()
                });
                if table.key_index != request.key_index {
                    return Err(invalid("CDC primary key index differs from the table"));
                }
                table.execute(request.operation)
            }
        }
    }
}

/// Handle for seeding a table and committing changes concurrently with reads.
#[derive(Clone)]
pub struct CdcTable {
    db: CdcDatabase,
    pub(super) id: CdcTableId,
    key_index: usize,
}

impl CdcTable {
    /// The first column is the primary key unless configured otherwise.
    pub fn with_key_index(mut self, index: usize) -> Self {
        self.key_index = index;
        self
    }

    pub fn id(&self) -> &CdcTableId {
        &self.id
    }

    pub(super) fn request(&self, operation: Operation) -> Result<Reply> {
        self.db.request(Request {
            table: self.id.clone(),
            key_index: self.key_index,
            operation,
        })
    }

    pub fn insert(&self, row: RowData, timestamp: i64) -> Result<u64> {
        Ok(self.request(Operation::Insert(row, timestamp))?.position)
    }

    /// Replace the row with the same primary key, retaining both row images.
    pub fn update(&self, row: RowData, timestamp: i64) -> Result<u64> {
        Ok(self.request(Operation::Update(row, timestamp))?.position)
    }

    pub fn delete(&self, key: impl Into<CdcKey>, timestamp: i64) -> Result<u64> {
        Ok(self
            .request(Operation::Delete(key.into(), timestamp))?
            .position)
    }
}
