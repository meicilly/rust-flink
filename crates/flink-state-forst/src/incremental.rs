//! A checkpoint cut owns immutable local files. Only a confirmed cut advances
//! the reusable baseline. Each retained checkpoint pins its complete file set
//! until subsumption, even if newer cells have displaced it from that baseline.
mod compaction;
mod restore;

use crate::format::{
    filename, invalid, Changes, Id, Index, Journal, Layout, Location, Part, References, Segment,
};
use crate::{ForStStats, ForStTuning};
use flink_core::StateFuture;
use flink_state::{
    storage::{blocking_io, KeyedStore},
    Bytes, CheckpointStreamFactory, CheckpointedStateScope, HandleAndLocalPath,
    IncrementalRemoteKeyedStateHandle, KeyedBackendParameters, KeyedStateHandle, SnapshotResult,
    StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    io::Write,
    sync::{Arc, Condvar, Mutex, MutexGuard},
};

#[derive(Clone)]
pub(crate) struct Segments {
    pub dir: FsPath,
    remote: Arc<dyn FileSystem>,
    layout: Layout,
    state: Arc<Mutex<State>>,
    tuning: ForStTuning,
    target_file_size: u64,
    idle: Arc<Condvar>,
}

struct Run {
    keys: Vec<Bytes>,
    compacted: bool,
}

#[derive(Default)]
struct State {
    index: Index,
    journal: Journal,
    runs: HashMap<Id, Run>,
    generation: u64,
    pending: BTreeMap<u64, Cut>,
    closed: bool,
    stats: ForStStats,
    compaction_error: Option<RhError>,
}

struct Cut {
    generation: u64,
    buffered_writes: usize,
    files: Vec<Part>,
    started: bool,
}

impl State {
    // Uploaded cuts can be confirmed after reopening. In either case a cut
    // may replace the live file list, so keep subsequent writes in the journal.
    fn has_pending(&self) -> bool {
        !self.pending.is_empty()
            || self
                .index
                .checkpoints
                .last_key_value()
                .is_some_and(|(&id, _)| Some(id) > self.index.confirmed)
    }
}

fn journal_bytes(journal: &Journal) -> u64 {
    if journal.is_empty() {
        return 0;
    }
    4 + journal
        .iter()
        .map(|(key, (_, value))| 8 + (key.len() + value.len()) as u64)
        .sum::<u64>()
}

impl Index {
    fn prune(&mut self, runs: &HashMap<Id, Run>) {
        // Keep the newest version of every cell, including tombstones. A
        // range-specific FKGS base has no cell index and is always needed.
        let mut covered = HashSet::new();
        self.live.reverse();
        self.live.retain(|part| {
            let Some(run) = runs.get(&part.id) else {
                return true;
            };
            let before = covered.len();
            covered.extend(&run.keys);
            covered.len() > before
        });
        self.live.reverse();
    }
}

impl Segments {
    pub fn open<K>(
        dir: FsPath,
        image: &FsPath,
        remote: Arc<dyn FileSystem>,
        params: &mut KeyedBackendParameters<K>,
        tuning: ForStTuning,
        target_file_size: u64,
    ) -> Result<(KeyedStore, Self)> {
        LocalFileSystem.mkdirs(&dir)?;
        let (store, layout, mut state) = restore::load(&dir, image, remote.as_ref(), params)?;
        state.stats.buffered_writes = state.journal.len();
        let segments = Self {
            dir,
            remote,
            layout,
            state: Arc::new(Mutex::new(state)),
            tuning,
            target_file_size,
            idle: Arc::new(Condvar::new()),
        };
        {
            let mut state = segments.lock()?;
            segments.schedule(&mut state);
        }
        Ok((store, segments))
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        let state = self
            .state
            .lock()
            .map_err(|_| RhError::new(ErrorCode::State, "ForSt checkpoint lock poisoned"))?;
        if state.closed {
            return Err(RhError::new(ErrorCode::State, "ForSt database shut down"));
        }
        Ok(state)
    }

    pub fn close(&self) -> Result<()> {
        let status = self.wait_for_compaction();
        let mut state = self.lock()?;
        state.closed = true;
        state.pending.clear();
        status
    }

    fn publish(&self, index: &Index, journal: &Journal) -> Result<()> {
        LocalFileSystem.atomic_write(
            &self.dir.join("MANIFEST"),
            &index.encode(self.layout, journal)?,
        )
    }

    fn write_delta(&self, journal: &Journal) -> Result<(Part, Run)> {
        let id = Id::new();
        let bytes = Segment::delta(id, journal)?;
        LocalFileSystem.atomic_write(&self.dir.join(filename(id)), &bytes)?;
        Ok((
            Part {
                id,
                location: Location::Local,
            },
            Run {
                keys: journal.keys().cloned().collect(),
                compacted: false,
            },
        ))
    }

    pub fn commit(&self, changes: Changes, writes: usize) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        let mut state = self.lock()?;
        let mut journal = state.journal.clone();
        journal.extend(
            changes
                .into_iter()
                .map(|(key, value)| (key, (state.generation, value))),
        );
        let writes = state.stats.buffered_writes.saturating_add(writes);
        if self.should_flush(&state, &journal, writes) {
            let (part, run) = self.write_delta(&journal)?;
            self.flush(&mut state, part, run)?;
            self.schedule(&mut state);
        } else {
            self.publish(&state.index, &journal)?;
            state.journal = journal;
            state.stats.buffered_writes = writes;
        }
        Ok(())
    }

    fn should_flush(&self, state: &State, journal: &Journal, writes: usize) -> bool {
        !state.has_pending()
            && (writes >= self.tuning.write_batch_size
                || journal_bytes(journal) >= self.tuning.write_buffer_size)
    }

    fn flush(&self, state: &mut State, part: Part, run: Run) -> Result<()> {
        let id = part.id;
        let mut index = state.index.clone();
        index.live.push(part);
        self.publish(&index, &Journal::new())?;
        state.index = index;
        state.runs.insert(id, run);
        state.journal.clear();
        state.stats.flushes += 1;
        state.stats.buffered_writes = 0;
        Ok(())
    }

    fn resume(&self, state: &mut State) -> Result<()> {
        if self.should_flush(state, &state.journal, state.stats.buffered_writes) {
            let (part, run) = self.write_delta(&state.journal)?;
            self.flush(state, part, run)?;
        }
        self.schedule(state);
        self.cleanup_locked(state).map(drop)
    }

    pub fn prepare(&self, id: u64) -> Result<()> {
        let mut state = self.lock()?;
        if state.pending.contains_key(&id)
            || state.index.checkpoints.contains_key(&id)
            || state.index.confirmed.is_some_and(|last| id <= last)
        {
            return Err(invalid("duplicate or outdated ForSt checkpoint"));
        }
        let mut files = state.index.live.clone();
        // The durable journal stays intact until confirmation. Concurrent cuts
        // therefore each get a private run of all still-unconfirmed mutations.
        if !state.journal.is_empty() {
            let (part, run) = self.write_delta(&state.journal)?;
            state.runs.insert(part.id, run);
            files.push(part);
        }
        let generation = state.generation;
        let buffered_writes = state.stats.buffered_writes;
        state.generation += 1;
        state.pending.insert(
            id,
            Cut {
                generation,
                buffered_writes,
                files,
                started: false,
            },
        );
        Ok(())
    }

    pub fn snapshot(
        &self,
        id: u64,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        let db = self.clone();
        // Bind the future to this cut even if it is first polled after an
        // abort and a retry using the same checkpoint ID.
        let generation = self.lock().and_then(|state| {
            state
                .pending
                .get(&id)
                .map(|cut| cut.generation)
                .ok_or_else(|| invalid("missing ForSt checkpoint"))
        });
        blocking_io(move || {
            let generation = generation?;
            let files = {
                let mut state = db.lock()?;
                let cut = state
                    .pending
                    .get_mut(&id)
                    .filter(|cut| !cut.started && cut.generation == generation)
                    .ok_or_else(|| invalid("missing or already started ForSt checkpoint"))?;
                cut.started = true;
                cut.files.clone()
            };
            // No database lock is held while reading segments or writing streams.
            let mut created = HashSet::new();
            let handle = match db.upload(id, generation, files, factory.as_ref(), &mut created) {
                Ok(handle) => handle,
                Err(error) => {
                    // A failing exclusive stream or a concurrent abort can leave
                    // new streams outside the index. The database may already
                    // have reopened, so only discard this upload's own files.
                    for path in created {
                        db.remote.delete(&path, false)?;
                    }
                    return Err(error);
                }
            };
            Ok(SnapshotResult::Snapshot {
                job_manager_owned_snapshot: Arc::new(handle) as Arc<dyn KeyedStateHandle>,
                task_local_snapshot: None,
            })
        })
    }

    fn upload(
        &self,
        id: u64,
        generation: u64,
        mut files: Vec<Part>,
        factory: &dyn CheckpointStreamFactory,
        created: &mut HashSet<FsPath>,
    ) -> Result<IncrementalRemoteKeyedStateHandle> {
        let mut shared_state = Vec::new();
        let mut persisted = 0;
        for part in &mut files {
            let local_path = filename(part.id);
            let handle = match &part.location {
                Location::File(path, size) => StreamStateHandle::File {
                    path: path.clone(),
                    size: *size,
                },
                location => {
                    let bytes = fs::read(self.dir.join(&local_path).as_path())?;
                    Segment::payload(part.id, &bytes)?;
                    if matches!(location, Location::Inline) {
                        StreamStateHandle::Inline(bytes.into())
                    } else {
                        let stream =
                            write_stream(factory, CheckpointedStateScope::Shared, &bytes, created)?;
                        part.location = Location::from_stream(&stream);
                        persisted += stream.state_size();
                        stream
                    }
                }
            };
            shared_state.push(HandleAndLocalPath { handle, local_path });
        }
        let meta_state_handle = write_stream(
            factory,
            CheckpointedStateScope::Exclusive,
            &self.layout.checkpoint(id, &files),
            created,
        )?;
        let metadata = Location::from_stream(&meta_state_handle).path().cloned();
        let mut state = self.lock()?;
        if state
            .pending
            .get(&id)
            .is_none_or(|cut| cut.generation != generation)
        {
            return Err(invalid(
                "ForSt checkpoint aborted or superseded during upload",
            ));
        }
        let mut index = state.index.clone();
        index.checkpoints.insert(id, References { files, metadata });
        index.owned.extend(created.iter().cloned());
        self.publish(&index, &state.journal)?;
        state.index = index;
        Ok(IncrementalRemoteKeyedStateHandle {
            backend_identifier: *self.layout.backend.as_bytes(),
            range: self.layout.range,
            checkpoint_id: id,
            shared_state,
            private_state: Vec::new(),
            persisted_size_of_this_checkpoint: persisted + meta_state_handle.state_size(),
            meta_state_handle,
        })
    }

    pub fn complete(&self, id: u64) -> Result<()> {
        let mut state = self.lock()?;
        let previous = state.index.confirmed;
        if previous.is_some_and(|last| id <= last) {
            return Ok(());
        }
        let Some(checkpoint) = state.index.checkpoints.get(&id) else {
            return if state.pending.contains_key(&id) {
                Err(invalid("ForSt checkpoint upload has not finished"))
            } else {
                Ok(())
            };
        };
        let mut index = state.index.clone();
        index.live = checkpoint.files.clone();
        let mut remaining = state.journal.clone();
        let buffered_writes = if let Some(cut) = state.pending.get(&id) {
            remaining.retain(|_, (generation, _)| *generation > cut.generation);
            state
                .stats
                .buffered_writes
                .saturating_sub(cut.buffered_writes)
        } else {
            self.recover_cut(&mut state, &index.live, &mut remaining)?;
            remaining.len()
        };
        index.prune(&state.runs);
        index.confirmed = Some(id);
        // Lower unconfirmed IDs are superseded. Retained completed IDs are
        // released separately by the checkpoint owner's subsumption notice.
        index
            .checkpoints
            .retain(|&other, _| other >= id || previous.is_some_and(|last| other <= last));
        self.publish(&index, &remaining)?;
        state.index = index;
        state.journal = remaining;
        let retired = state.stats.buffered_writes.saturating_sub(buffered_writes);
        state.stats.buffered_writes = buffered_writes;
        state.pending.retain(|&other, cut| {
            cut.buffered_writes = cut.buffered_writes.saturating_sub(retired);
            other > id
        });
        self.resume(&mut state)
    }

    pub fn abort(&self, id: u64) -> Result<()> {
        let mut state = self.lock()?;
        if state.index.confirmed.is_some_and(|last| id <= last) {
            return Ok(());
        }
        self.release(&mut state, id)
    }

    pub fn subsume(&self, id: u64) -> Result<()> {
        let mut state = self.lock()?;
        self.release(&mut state, id)
    }

    fn release(&self, state: &mut State, id: u64) -> Result<()> {
        if state.index.checkpoints.contains_key(&id) {
            let mut index = state.index.clone();
            index.checkpoints.remove(&id);
            self.publish(&index, &state.journal)?;
            state.index = index;
        }
        state.pending.remove(&id);
        self.resume(state)
    }

    pub fn cleanup(&self) -> Result<usize> {
        let mut state = self.lock()?;
        self.cleanup_locked(&mut state)
    }

    fn cleanup_locked(&self, state: &mut State) -> Result<usize> {
        let mut local = HashSet::new();
        let mut remote = HashSet::new();
        let index = &mut state.index;
        for part in index
            .live
            .iter()
            .chain(index.checkpoints.values().flat_map(|refs| &refs.files))
            .chain(state.pending.values().flat_map(|cut| &cut.files))
        {
            local.insert(part.id);
            remote.extend(part.location.path().cloned());
        }
        remote.extend(
            index
                .checkpoints
                .values()
                .filter_map(|refs| refs.metadata.clone()),
        );
        state.runs.retain(|id, _| local.contains(id));
        let names: HashSet<_> = local.into_iter().map(filename).collect();
        let mut removed = 0;
        for entry in fs::read_dir(self.dir.as_path())? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let segment = name.starts_with("seg-") && name.ends_with(".fst");
            let abandoned_merge = !state.stats.compaction_running
                && name.starts_with("compact-")
                && name.ends_with(".fst.pending");
            if abandoned_merge
                || name.ends_with(".tmp")
                || (segment && !names.contains(name.as_ref()))
            {
                fs::remove_file(entry.path())?;
                removed += 1;
            }
        }
        // Persist the release before deleting. A crash or I/O failure leaves
        // the old ownership entry available for a later cleanup retry.
        let expired: Vec<_> = index.owned.difference(&remote).cloned().collect();
        if !expired.is_empty() {
            for path in expired {
                if self.remote.exists(&path)? {
                    self.remote.delete(&path, false)?;
                    removed += 1;
                }
                index.owned.remove(&path);
            }
            self.publish(index, &state.journal)?;
        }
        Ok(removed)
    }
}

fn write_stream(
    factory: &dyn CheckpointStreamFactory,
    scope: CheckpointedStateScope,
    bytes: &[u8],
    created: &mut HashSet<FsPath>,
) -> Result<StreamStateHandle> {
    let mut stream = factory.create_checkpoint_state_output_stream(scope)?;
    stream.write_all(bytes)?;
    let handle = stream
        .close_and_get_handle()?
        .ok_or_else(|| invalid("missing ForSt stream handle"))?;
    if let StreamStateHandle::File { path, .. } = &handle {
        created.insert(path.clone());
    }
    Ok(handle)
}
