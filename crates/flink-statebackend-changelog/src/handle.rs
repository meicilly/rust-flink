//! The state SPI has two portable handle representations. Use its incremental
//! manifest for changelog checkpoints so even an erased KeyedStateHandle can
//! cross checkpoint metadata serialization without a process-local registry.
use crate::{invalid, Handle};
use flink_core::{KeyGroupRange, KeyGroupRangeAssignment};
use flink_dstl::{crc32, SegmentMeta, SequenceNumber, StateChangelogHandle};
use flink_state::{
    HandleAndLocalPath, IncrementalRemoteKeyedStateHandle as Remote, KeyGroupsStateHandle,
    KeyedStateHandle, StreamStateHandle,
};
use rh_common_error::Result;
#[cfg(unix)]
use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
use std::{path::PathBuf, sync::Arc};

const IDENTIFIER: [u8; 16] = *b"FLINK-CHANGELOG1";

#[derive(Clone, Debug)]
pub struct ChangelogStateBackendHandle {
    pub materialized_handles: Vec<Handle>,
    pub non_materialized: Vec<StateChangelogHandle>,
    pub materialized_sqn: SequenceNumber,
    pub max_parallelism: i32,
    manifest: Remote,
}

impl ChangelogStateBackendHandle {
    pub fn checkpoint_id(&self) -> u64 {
        self.manifest.checkpoint_id
    }

    pub(crate) fn new(
        checkpoint_id: u64,
        range: KeyGroupRange,
        max_parallelism: i32,
        materialized_sqn: SequenceNumber,
        materialized_handles: Vec<Handle>,
        non_materialized: Vec<StateChangelogHandle>,
    ) -> Result<Self> {
        let mut meta = Vec::new();
        meta.extend(max_parallelism.to_be_bytes());
        meta.extend(materialized_sqn.0.to_be_bytes());
        // Keep materialized streams as shared references, including any
        // previously private files of a nested incremental backend.
        let mut shared_state = Vec::new();
        count(&mut meta, materialized_handles.len())?;
        for base in &materialized_handles {
            put_range(&mut meta, base.key_group_range());
            if let Some(full) = base.as_key_groups() {
                meta.push(0);
                count(&mut meta, full.offsets.len())?;
                for offset in &full.offsets {
                    meta.extend(offset.to_be_bytes());
                }
                shared_state.push(part(full.delegate.clone()));
            } else if let Some(remote) = base.as_incremental_remote() {
                meta.push(1);
                meta.extend(remote.backend_identifier);
                meta.extend(remote.checkpoint_id.to_be_bytes());
                meta.extend(remote.persisted_size_of_this_checkpoint.to_be_bytes());
                shared_state.push(part(remote.meta_state_handle.clone()));
                for parts in [&remote.shared_state, &remote.private_state] {
                    count(&mut meta, parts.len())?;
                    shared_state.extend_from_slice(parts);
                }
            } else {
                return Err(invalid("unsupported materialized handle"));
            }
        }

        count(&mut meta, non_materialized.len())?;
        for delta in &non_materialized {
            put_range(&mut meta, delta.key_group_range);
            meta.extend(delta.from_sqn.0.to_be_bytes());
            meta.extend(delta.to_sqn.0.to_be_bytes());
            meta.extend(delta.persisted_size.to_be_bytes());
            count(&mut meta, delta.segments.len())?;
            for segment in &delta.segments {
                #[cfg(unix)]
                let path = segment.path.as_os_str().as_bytes();
                #[cfg(not(unix))]
                let path = segment
                    .path
                    .to_str()
                    .ok_or_else(|| invalid("non-UTF-8 DSTL path"))?
                    .as_bytes();
                count(&mut meta, path.len())?;
                meta.extend(path);
                meta.extend(segment.offset.to_be_bytes());
                meta.extend(segment.length.to_be_bytes());
                meta.extend(segment.from_sqn.0.to_be_bytes());
                meta.extend(segment.to_sqn.0.to_be_bytes());
                put_range(&mut meta, segment.key_group_range);
            }
        }
        meta.extend(crc32(&meta).to_be_bytes());
        let manifest = Remote {
            backend_identifier: IDENTIFIER,
            range,
            checkpoint_id,
            shared_state,
            private_state: vec![],
            meta_state_handle: StreamStateHandle::Inline(meta.into()),
            persisted_size_of_this_checkpoint: non_materialized
                .iter()
                .map(|h| h.persisted_size)
                .sum(),
        };
        Ok(Self {
            materialized_handles,
            non_materialized,
            materialized_sqn,
            max_parallelism,
            manifest,
        })
    }

    pub(crate) fn is_changelog(handle: &dyn KeyedStateHandle) -> bool {
        handle
            .as_incremental_remote()
            .is_some_and(|h| h.backend_identifier == IDENTIFIER)
    }

    /// Reconstruct the typed handle from the runtime's portable representation.
    pub fn from_keyed(handle: &dyn KeyedStateHandle) -> Result<Self> {
        let remote = handle
            .as_incremental_remote()
            .filter(|h| h.backend_identifier == IDENTIFIER)
            .ok_or_else(|| invalid("expected a changelog checkpoint"))?;
        let StreamStateHandle::Inline(meta) = &remote.meta_state_handle else {
            return Err(invalid("missing inline changelog manifest"));
        };
        let (body, crc) = meta
            .split_last_chunk::<4>()
            .ok_or_else(|| invalid("short changelog manifest"))?;
        if crc32(body).to_be_bytes() != *crc {
            return Err(invalid("changelog manifest CRC32 mismatch"));
        }
        let mut input = Input(body);
        let max_parallelism = input.u32()? as i32;
        KeyGroupRangeAssignment::check_parallelism_preconditions(max_parallelism)?;
        if remote.range.is_empty() || remote.range.end() >= max_parallelism {
            return Err(invalid("changelog range outside max parallelism"));
        }
        let materialized_sqn = SequenceNumber(input.u64()?);
        let mut files = remote.shared_state.as_slice();
        let mut materialized_handles = Vec::<Handle>::new();
        for _ in 0..input.u32()? {
            let range = input.range()?;
            let delegate = take_parts(&mut files, 1)?[0].handle.clone();
            let base: Handle = match input.byte()? {
                0 => {
                    let count = input.u32()?;
                    if count != range.number_of_key_groups() as u32 {
                        return Err(invalid("invalid materialized key-group index"));
                    }
                    let offsets = (0..count).map(|_| input.u64()).collect::<Result<_>>()?;
                    Arc::new(KeyGroupsStateHandle {
                        range,
                        offsets,
                        delegate,
                    })
                }
                1 => Arc::new(Remote {
                    range,
                    backend_identifier: input.array()?,
                    checkpoint_id: input.u64()?,
                    persisted_size_of_this_checkpoint: input.u64()?,
                    meta_state_handle: delegate,
                    shared_state: take_parts(&mut files, input.u32()?)?.to_vec(),
                    private_state: take_parts(&mut files, input.u32()?)?.to_vec(),
                }),
                _ => return Err(invalid("unknown materialized handle type")),
            };
            if let Some(selected) = base.intersection(remote.range) {
                materialized_handles.push(selected);
            }
        }
        let mut non_materialized = Vec::new();
        for _ in 0..input.u32()? {
            let key_group_range = input.range()?.intersection(remote.range);
            let from_sqn = SequenceNumber(input.u64()?);
            let to_sqn = SequenceNumber(input.u64()?);
            let persisted_size = input.u64()?;
            let mut segments = Vec::new();
            for _ in 0..input.u32()? {
                let len = input.u32()?;
                #[cfg(unix)]
                let path = OsStr::from_bytes(input.take(len as usize)?);
                #[cfg(not(unix))]
                let path = std::str::from_utf8(input.take(len as usize)?)
                    .map_err(|_| invalid("invalid DSTL path"))?;
                segments.push(SegmentMeta {
                    path: PathBuf::from(path),
                    offset: input.u64()?,
                    length: input.u64()?,
                    from_sqn: SequenceNumber(input.u64()?),
                    to_sqn: SequenceNumber(input.u64()?),
                    key_group_range: input.range()?,
                });
            }
            if !key_group_range.is_empty() {
                non_materialized.push(StateChangelogHandle {
                    segments,
                    from_sqn,
                    to_sqn,
                    key_group_range,
                    persisted_size,
                });
            }
        }
        if !input.0.is_empty() || !files.is_empty() || !remote.private_state.is_empty() {
            return Err(invalid("trailing changelog manifest data"));
        }
        Ok(Self {
            materialized_handles,
            non_materialized,
            materialized_sqn,
            max_parallelism,
            manifest: remote.clone(),
        })
    }
}

impl KeyedStateHandle for ChangelogStateBackendHandle {
    fn key_group_range(&self) -> KeyGroupRange {
        self.manifest.range
    }

    fn as_incremental_remote(&self) -> Option<&Remote> {
        Some(&self.manifest)
    }

    fn state_size(&self) -> u64 {
        self.materialized_handles
            .iter()
            .map(|h| h.state_size())
            .sum::<u64>()
            + self
                .non_materialized
                .iter()
                .map(KeyedStateHandle::state_size)
                .sum::<u64>()
    }

    fn checkpointed_size(&self) -> u64 {
        self.manifest.persisted_size_of_this_checkpoint
    }

    fn intersection(self: Arc<Self>, range: KeyGroupRange) -> Option<Handle> {
        let range = self.key_group_range().intersection(range);
        if range.is_empty() {
            return None;
        }
        let mut part = (*self).clone();
        part.manifest.range = range;
        part.materialized_handles = self
            .materialized_handles
            .iter()
            .filter_map(|h| h.clone().intersection(range))
            .collect();
        part.non_materialized = self
            .non_materialized
            .iter()
            .filter_map(|h| h.select(range))
            .collect();
        Some(Arc::new(part))
    }
}

fn part(handle: StreamStateHandle) -> HandleAndLocalPath {
    HandleAndLocalPath {
        handle,
        local_path: String::new(),
    }
}

fn take_parts<'a>(
    files: &mut &'a [HandleAndLocalPath],
    count: u32,
) -> Result<&'a [HandleAndLocalPath]> {
    let (parts, rest) = files
        .split_at_checked(count as usize)
        .ok_or_else(|| invalid("missing materialized files"))?;
    *files = rest;
    Ok(parts)
}

fn count(out: &mut Vec<u8>, n: usize) -> Result<()> {
    out.extend(
        u32::try_from(n)
            .map_err(|_| invalid("oversized changelog field"))?
            .to_be_bytes(),
    );
    Ok(())
}

fn put_range(out: &mut Vec<u8>, range: KeyGroupRange) {
    out.extend(range.start().to_be_bytes());
    out.extend(range.end().to_be_bytes());
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (value, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| invalid("truncated changelog manifest"))?;
        self.0 = rest;
        Ok(value)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().unwrap())
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn range(&mut self) -> Result<KeyGroupRange> {
        KeyGroupRange::new(self.u32()? as i32, self.u32()? as i32)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flink_state::Bytes;

    fn stream(data: &'static [u8]) -> StreamStateHandle {
        StreamStateHandle::Inline(Bytes::from_static(data))
    }

    #[test]
    fn nested_incremental_handles_keep_both_file_scopes_and_ids() -> Result<()> {
        let range = KeyGroupRange::new(2, 5)?;
        let base = Remote {
            backend_identifier: [9; 16],
            range,
            checkpoint_id: 11,
            shared_state: vec![HandleAndLocalPath {
                handle: stream(b"table"),
                local_path: "table.sst".into(),
            }],
            private_state: vec![HandleAndLocalPath {
                handle: stream(b"index"),
                local_path: "index".into(),
            }],
            meta_state_handle: stream(b"manifest"),
            persisted_size_of_this_checkpoint: 13,
        };
        let handle = ChangelogStateBackendHandle::new(
            17,
            range,
            8,
            SequenceNumber(7),
            vec![Arc::new(base)],
            vec![],
        )?;
        let restored =
            ChangelogStateBackendHandle::from_keyed(handle.as_incremental_remote().unwrap())?;
        let nested = restored.materialized_handles[0]
            .as_incremental_remote()
            .unwrap();
        assert_eq!(nested.backend_identifier, [9; 16]);
        assert_eq!(nested.checkpoint_id, 11);
        assert_eq!(nested.shared_state[0].local_path, "table.sst");
        assert_eq!(nested.private_state[0].local_path, "index");
        assert_eq!(nested.meta_state_handle.state_size(), 8);
        assert_eq!(nested.checkpointed_size(), 13);
        assert_eq!(restored.checkpointed_size(), 0);
        Ok(())
    }

    #[test]
    fn corrupt_manifest_and_missing_base_stream_are_errors() -> Result<()> {
        let range = KeyGroupRange::new(0, 0)?;
        let base = KeyGroupsStateHandle {
            range,
            offsets: vec![1],
            delegate: stream(b"base"),
        };
        let handle = ChangelogStateBackendHandle::new(
            3,
            range,
            1,
            SequenceNumber(2),
            vec![Arc::new(base)],
            vec![],
        )?;
        let mut remote = handle.manifest;
        let StreamStateHandle::Inline(bytes) = &remote.meta_state_handle else {
            unreachable!()
        };
        let mut data = bytes.to_vec();
        data[0] ^= 1;
        let original = std::mem::replace(
            &mut remote.meta_state_handle,
            StreamStateHandle::Inline(data.into()),
        );
        assert!(ChangelogStateBackendHandle::from_keyed(&remote)
            .unwrap_err()
            .message
            .contains("CRC32"));
        remote.meta_state_handle = original;
        remote.shared_state.clear();
        assert!(ChangelogStateBackendHandle::from_keyed(&remote).is_err());
        Ok(())
    }
}
