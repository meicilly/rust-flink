//! Streaming equivalent of `flink_state::storage::KeyedStore::encode`.
//! KeyedStore has no public cell iterator. Using an intermediate KeyedStore
//! would require materializing all cold values in memory at once.

mod restore;
pub(crate) use restore::restore;

use crate::{crc::Crc32, heap::Heap, lru::EntryKey, spill_store::Record};
use bytes::Bytes;
use flink_core::{KeyGroupRange, StateKind};
use flink_state::{
    CheckpointStreamFactory, CheckpointedStateScope, KeyGroupsStateHandle, KeyedStateHandle,
    SnapshotResult,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{io::Write, sync::Arc};

const HEADER: &[u8; 8] = b"FKGS\x00\x00\x00\x01";

fn invalid(reason: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, reason)
}

fn tag(kind: StateKind) -> u8 {
    match kind {
        StateKind::Value => 0,
        StateKind::List => 1,
        StateKind::Map => 2,
        StateKind::Reducing => 3,
        StateKind::Aggregating => 4,
    }
}

fn length(n: usize) -> Result<[u8; 4]> {
    Ok(u32::try_from(n)
        .map_err(|_| invalid("state field too large"))?
        .to_be_bytes())
}

enum FrozenValue {
    Hot(Bytes),
    Cold(Record),
}

struct Entry {
    key: EntryKey,
    kind: StateKind,
    value: FrozenValue,
}

impl Entry {
    fn scalar(&self) -> bool {
        !matches!(self.kind, StateKind::List | StateKind::Map)
    }

    fn encoded_size(&self) -> u64 {
        let state = &self.key.state;
        let payload = match &self.value {
            FrozenValue::Hot(bytes) => bytes.len(),
            FrozenValue::Cold(record) => record.len,
        };
        // Three length-prefixed key fields and a kind tag. List and map
        // payloads already carry their count and element length prefixes.
        13 + state.name.len() as u64
            + state.key.len() as u64
            + state.namespace.len() as u64
            + if self.scalar() { 4 } else { 0 }
            + payload as u64
    }
}

/// A frozen checkpoint cut. Hot bytes and append-only disk ranges are shared
/// immutably, with no disk reads, promotion or sorting under the state lock.
pub struct SpillableSnapshot {
    id: u64,
    range: KeyGroupRange,
    max_parallelism: i32,
    verify: bool,
    entries: Vec<Entry>,
}

impl SpillableSnapshot {
    pub(crate) fn freeze(heap: &Heap, id: u64, range: KeyGroupRange, max_parallelism: i32) -> Self {
        let hot = heap
            .hot
            .iter()
            .map(|(key, bytes)| (key, FrozenValue::Hot(bytes.clone())));
        let cold = heap
            .cold
            .iter()
            .map(|(key, record)| (key, FrozenValue::Cold(record.clone())));
        let entries = hot
            .chain(cold)
            .map(|(key, value)| Entry {
                kind: heap.kinds[&key.state.name],
                key: key.clone(),
                value,
            })
            .collect();
        Self {
            id,
            range,
            max_parallelism,
            verify: heap.options.verify_checksums,
            entries,
        }
    }

    pub(crate) fn write(
        mut self,
        id: u64,
        factory: &dyn CheckpointStreamFactory,
    ) -> Result<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        if self.id != id {
            return Err(invalid("snapshot barrier ID mismatch"));
        }
        self.entries.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        // Compute absolute group offsets from index lengths before opening
        // the forward-only checkpoint stream. Even an empty group has a count.
        let mut groups = vec![(0u32, 4u64); self.range.number_of_key_groups() as usize];
        for entry in &self.entries {
            let (count, size) = &mut groups[(entry.key.group - self.range.start()) as usize];
            *count = count
                .checked_add(1)
                .ok_or_else(|| invalid("too many keyed entries"))?;
            *size = size
                .checked_add(entry.encoded_size())
                .ok_or_else(|| invalid("key group too large"))?;
        }
        let mut offset = 20 + 8 * groups.len() as u64;
        let mut offsets = Vec::with_capacity(groups.len());
        for &(_, size) in &groups {
            offsets.push(offset);
            offset = offset
                .checked_add(size)
                .ok_or_else(|| invalid("snapshot too large"))?;
        }

        let mut stream =
            factory.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)?;
        let mut crc = Crc32::default();
        let mut write = |bytes: &[u8]| -> Result<()> {
            stream.write_all(bytes)?;
            crc.update(bytes);
            Ok(())
        };
        write(HEADER)?;
        write(&self.max_parallelism.to_be_bytes())?;
        write(&self.range.start().to_be_bytes())?;
        write(&self.range.end().to_be_bytes())?;
        for offset in &offsets {
            write(&offset.to_be_bytes())?;
        }
        let mut entries = self.entries.into_iter();
        for (count, _) in groups {
            write(&count.to_be_bytes())?;
            for entry in entries.by_ref().take(count as usize) {
                let state = &entry.key.state;
                write(&length(state.name.len())?)?;
                write(state.name.as_bytes())?;
                write(&[tag(entry.kind)])?;
                for bytes in [&state.key, &state.namespace] {
                    write(&length(bytes.len())?)?;
                    write(bytes)?;
                }
                let scalar = entry.scalar();
                let value = match entry.value {
                    FrozenValue::Hot(bytes) => bytes,
                    FrozenValue::Cold(record) => record.read(self.verify)?,
                };
                if scalar {
                    write(&length(value.len())?)?;
                }
                write(&value)?;
            }
        }
        stream.write_all(&crc.finish().to_be_bytes())?;
        let delegate = stream
            .close_and_get_handle()?
            .ok_or_else(|| invalid("missing checkpoint handle"))?;
        Ok(SnapshotResult::Snapshot {
            job_manager_owned_snapshot: Arc::new(KeyGroupsStateHandle {
                range: self.range,
                offsets,
                delegate,
            }),
            task_local_snapshot: None,
        })
    }
}
