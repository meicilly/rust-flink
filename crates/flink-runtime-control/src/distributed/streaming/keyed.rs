//! Keyed data lives in the Flink heap backend. The small index lets the sink
//! visit only keys assigned to this subtask, even for a sparse key space.
use super::{partition, StreamingPipeline, StreamingStateConfig, StreamingWorkload};
use flink_core::{
    BytesSerializer, IntSerializer, JobID, KeyGroupRange, LongSerializer, MapState,
    MapStateDescriptor, OperatorID, ValueState, ValueStateDescriptor,
};
use flink_state::{
    Bytes, HashMapKeyedStateBackend, HashMapStateBackend, KeyGroupsStateHandle,
    KeyedBackendParameters, KeyedStateBackend, MemoryManager, SnapshotStrategy, StateBackend,
    StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsDataOutputStream, FsPath, LocalFileSystem};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    sync::Arc,
};

const WINDOW_SIZE: u64 = 1024;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct KeyedOutput {
    pub(super) counts: BTreeMap<u64, u64>,
    pub(super) windows: BTreeMap<u64, BTreeMap<u64, u64>>,
}

#[derive(Serialize, Deserialize)]
struct Index {
    version: u8,
    workload: StreamingWorkload,
    num_keys: u64,
    value_size_bytes: usize,
    keys: BTreeSet<u64>,
    offsets: Vec<u64>,
}

pub(super) struct KeyedState {
    backend: HashMapKeyedStateBackend<i64>,
    aggregate: Arc<dyn ValueState<Bytes>>,
    windows: Arc<dyn MapState<i64, i64>>,
    index: Index,
    local_image: FsPath,
    wal: Option<Box<dyn FsDataOutputStream>>,
}

fn invalid() -> RhError {
    RhError::new(ErrorCode::Checkpoint, "incompatible streaming keyed state")
}

impl KeyedState {
    pub(super) fn new(
        pipeline: &StreamingPipeline,
        index: u32,
        width: u32,
        config: &StreamingStateConfig,
        job_id: JobID,
        restored: Option<&[u8]>,
    ) -> Result<Self> {
        // With max parallelism equal to the deployment width, each subtask
        // owns exactly the group selected by the shuffle's Flink key hash.
        let range = KeyGroupRange::new(index as i32, index as i32)?;
        let mut params = KeyedBackendParameters {
            operator_id: OperatorID::from_bytes(*job_id.as_bytes()),
            key_group_range: range,
            max_parallelism: width as i32,
            key_serializer: Arc::new(LongSerializer),
            memory_manager: Arc::new(MemoryManager::new(
                pipeline
                    .num_keys
                    .saturating_mul(pipeline.value_size_bytes as u64),
            )),
            restore_handles: Vec::new(),
        };
        let layout = if let Some(image) = restored {
            let (data, len) = image.split_last_chunk::<4>().ok_or_else(invalid)?;
            let start = data
                .len()
                .checked_sub(u32::from_be_bytes(*len) as usize)
                .ok_or_else(invalid)?;
            let (body, trailer) = data.split_at(start);
            let saved: Index = serde_json::from_slice(trailer).map_err(|_| invalid())?;
            if saved.version != 1
                || saved.workload != pipeline.workload
                || saved.num_keys != pipeline.num_keys
                || saved.value_size_bytes != pipeline.value_size_bytes
                || saved
                    .keys
                    .iter()
                    .any(|&k| k >= saved.num_keys || partition(k, width) != index)
            {
                return Err(invalid());
            }
            params.restore_handles.push(Arc::new(KeyGroupsStateHandle {
                range,
                offsets: saved.offsets.clone(),
                delegate: StreamStateHandle::Inline(Bytes::copy_from_slice(body)),
            }));
            saved
        } else {
            Index {
                version: 1,
                workload: pipeline.workload,
                num_keys: pipeline.num_keys,
                value_size_bytes: pipeline.value_size_bytes,
                keys: BTreeSet::new(),
                offsets: Vec::new(),
            }
        };
        let mut backend = HashMapStateBackend::default().create_keyed_state_backend(params)?;
        let aggregate = backend.get_value_state(
            0,
            Arc::new(IntSerializer),
            &ValueStateDescriptor::new("aggregate", Arc::new(BytesSerializer)),
        )?;
        let windows = backend.get_map_state(
            0,
            Arc::new(IntSerializer),
            &MapStateDescriptor::new(
                "windows",
                Arc::new(LongSerializer),
                Arc::new(LongSerializer),
            ),
        )?;
        let dir = FsPath::new(config.local_dir.join(job_id.to_string()));
        LocalFileSystem.mkdirs(&dir)?;
        let local_image = dir.join(format!("subtask-{index}.state"));
        let mut state = Self {
            backend,
            aggregate,
            windows,
            index: layout,
            local_image,
            wal: None,
        };
        if config.sync_wal {
            // Recovery starts at a global barrier. Replaying a former attempt's
            // uncommitted suffix here would count its re-shuffled events twice.
            state.reset_wal()?;
        }
        Ok(state)
    }

    fn reset_wal(&mut self) -> Result<()> {
        let path = FsPath::new(self.local_image.as_path().with_extension("wal"));
        self.wal = Some(LocalFileSystem.create(&path, true)?);
        Ok(())
    }

    pub(super) fn apply(&mut self, key: u64, event_time: u64, count: u64) -> Result<()> {
        if key >= self.index.num_keys || count == 0 {
            return Err(RhError::new(ErrorCode::State, "invalid keyed event"));
        }
        self.backend.set_current_key(key as i64)?;
        let size = self.index.value_size_bytes;
        let mut value = match self.aggregate.value()? {
            Some(value) if value.len() == 8 + size => value.to_vec(),
            Some(_) => return Err(invalid()),
            None => {
                self.index.keys.insert(key);
                let mut value = vec![0; 8 + size];
                // Initialize once, then retain and mutate the full payload on
                // every read-modify-write, including after a restore.
                for (offset, byte) in value[8..].iter_mut().enumerate() {
                    *byte = (offset as u8).wrapping_add(key as u8);
                }
                value
            }
        };
        let total = u64::from_be_bytes(value[..8].try_into().unwrap())
            .checked_add(count)
            .ok_or_else(invalid)?;
        value[..8].copy_from_slice(&total.to_be_bytes());
        if size != 0 {
            let byte = &mut value[8 + event_time as usize % size];
            *byte = byte.wrapping_add(count as u8);
        }
        if let Some(wal) = &mut self.wal {
            // A fixed-length redo record completely describes this mutation.
            let mut record = [0; 24];
            record[..8].copy_from_slice(&key.to_be_bytes());
            record[8..16].copy_from_slice(&event_time.to_be_bytes());
            record[16..].copy_from_slice(&count.to_be_bytes());
            wal.write_all(&record)?;
            wal.sync()?;
        }
        self.aggregate.update(value.into())?;
        if self.index.workload == StreamingWorkload::KeyedWindow {
            let start = (event_time / WINDOW_SIZE * WINDOW_SIZE) as i64;
            let current = self.windows.get(&start)?.unwrap_or_default() as u64;
            self.windows.put(
                start,
                current.checked_add(count).ok_or_else(invalid)? as i64,
            )?;
        }
        Ok(())
    }

    pub(super) fn snapshot(&mut self) -> Result<Vec<u8>> {
        // Keep the native key-group image (with its checksum) and append only
        // its handle offsets, layout and key index. Values are never JSON.
        let (mut image, offsets) = self.backend.sync_prepare_resources(0)?.encode()?;
        self.index.offsets = offsets;
        let trailer = serde_json::to_vec(&self.index).map_err(|_| invalid())?;
        let size = u32::try_from(trailer.len()).map_err(|_| invalid())?;
        image.reserve_exact(trailer.len() + 4);
        image.extend_from_slice(&trailer);
        image.extend_from_slice(&size.to_be_bytes());
        LocalFileSystem.atomic_write(&self.local_image, &image)?;
        if self.wal.is_some() {
            self.reset_wal()?;
        }
        Ok(image)
    }

    pub(super) fn output(&mut self) -> Result<KeyedOutput> {
        let mut output = KeyedOutput::default();
        for &key in &self.index.keys {
            self.backend.set_current_key(key as i64)?;
            let value = self.aggregate.value()?.ok_or_else(invalid)?;
            let (count, payload) = value.split_first_chunk().ok_or_else(invalid)?;
            if payload.len() != self.index.value_size_bytes {
                return Err(invalid());
            }
            output.counts.insert(key, u64::from_be_bytes(*count));
            if self.index.workload == StreamingWorkload::KeyedWindow {
                for (start, count) in self.windows.entries()? {
                    output
                        .windows
                        .entry(start as u64)
                        .or_default()
                        .insert(key, count as u64);
                }
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::PathBuf};

    struct Temp(PathBuf);

    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn pipeline(workload: StreamingWorkload) -> StreamingPipeline {
        StreamingPipeline {
            workload,
            record_count: 8192,
            num_keys: 1024,
            value_size_bytes: 1024,
            checkpoint_interval_records: 2048,
            sink_path: None,
            shuffle_buffer_bytes: None,
        }
    }

    #[test]
    fn full_keyed_image_round_trips_and_rejects_corruption_or_new_layout() -> Result<()> {
        let job = JobID::new();
        let root = Temp(std::env::temp_dir().join(job.to_string()));
        let config = StreamingStateConfig {
            local_dir: root.0.clone(),
            sync_wal: false,
        };
        let mut spec = pipeline(StreamingWorkload::KeyedState);
        let mut state = KeyedState::new(&spec, 0, 1, &config, job, None)?;
        for seq in 0..2048 {
            state.apply(seq % spec.num_keys, seq, 1)?;
        }
        let path = root.0.join(job.to_string()).join("subtask-0.state");
        assert!(!path.exists());
        let mut image = state.snapshot()?;
        assert!(image.len() > 1024 * 1024);
        assert_eq!(fs::read(&path)?, image);
        assert!(!path.with_extension("wal").exists());
        let mut restored = KeyedState::new(&spec, 0, 1, &config, job, Some(&image))?;
        assert_eq!(restored.snapshot()?, image);
        restored.apply(2, 2050, 1)?;
        let output = restored.output()?;
        assert_eq!(output.counts[&2], 3);
        assert_eq!(output.counts.len(), 1024);
        assert_eq!(output.counts.values().sum::<u64>(), 2049);
        assert!(output.windows.is_empty());

        spec.value_size_bytes /= 2;
        assert!(KeyedState::new(&spec, 0, 1, &config, job, Some(&image)).is_err());
        spec.value_size_bytes *= 2;
        image[500] ^= 1;
        assert!(KeyedState::new(&spec, 0, 1, &config, job, Some(&image)).is_err());
        Ok(())
    }

    #[test]
    fn word_counts_are_partitioned_and_coalesced_per_token() -> Result<()> {
        let job = JobID::new();
        let root = Temp(std::env::temp_dir().join(job.to_string()));
        let config = StreamingStateConfig {
            local_dir: root.0.clone(),
            sync_wal: false,
        };
        let spec = pipeline(StreamingWorkload::WordCount);
        let mut shards = [
            KeyedState::new(&spec, 0, 2, &config, job, None)?,
            KeyedState::new(&spec, 1, 2, &config, job, None)?,
        ];
        for (seq, token) in [0, 2, 2, 1, 0, 2].into_iter().enumerate() {
            let owner = partition(token, 2) as usize;
            assert!(shards[1 - owner].apply(token, seq as u64, 1).is_err());
            shards[owner].apply(token, seq as u64, 1)?;
        }
        let mut counts = shards[0].output()?.counts;
        counts.extend(shards[1].output()?.counts);
        assert_eq!(counts, BTreeMap::from([(0, 2), (1, 1), (2, 3)]));
        Ok(())
    }

    #[test]
    fn window_recovery_preserves_event_time_buckets_and_sync_wal_rotates() -> Result<()> {
        let job = JobID::new();
        let root = Temp(std::env::temp_dir().join(job.to_string()));
        let config = StreamingStateConfig {
            local_dir: root.0.clone(),
            sync_wal: true,
        };
        let spec = pipeline(StreamingWorkload::KeyedWindow);
        let index = partition(13, 2);
        let mut state = KeyedState::new(&spec, index, 2, &config, job, None)?;
        state.apply(13, 1024, 1)?;
        state.apply(13, 1023, 1)?;
        let wal = state.local_image.as_path().with_extension("wal");
        assert_eq!(fs::metadata(&wal)?.len(), 48);
        let image = state.snapshot()?;
        assert_eq!(fs::metadata(&wal)?.len(), 0);
        drop(state);
        let mut restored = KeyedState::new(&spec, index, 2, &config, job, Some(&image))?;
        restored.apply(13, 1025, 1)?;
        let output = restored.output()?;
        assert_eq!(output.counts[&13], 3);
        assert_eq!(output.windows[&0][&13], 1);
        assert_eq!(output.windows[&1024][&13], 2);
        Ok(())
    }
}
