use crate::{
    format::{
        batch_bytes, cell_key, cell_value, entry_bytes, invalid, pack_batch, Batch, Handles,
        Manifest, Segment,
    },
    states::Cell,
    RocksDBOptions, RocksDBStats, RocksDBTuning,
};
use flink_core::OperatorID;
use flink_state::{
    storage::{KeyedStore, StateData, StateKey},
    Bytes, CheckpointStreamFactory, CheckpointedStateScope, HandleAndLocalPath,
    IncrementalRemoteKeyedStateHandle, KeyedBackendParameters, KeyedStateHandle, SnapshotResult,
    StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    io::{ErrorKind, Write},
    sync::{Arc, Condvar, Mutex, MutexGuard, Weak},
};

mod compaction;
mod restore;
mod staging;

pub(crate) use staging::SstStaging;
use staging::StagedSsts;

const MANIFEST: &str = "MANIFEST";

fn filename(id: OperatorID) -> String {
    format!("{id}.sst")
}

#[derive(Clone)]
pub(crate) struct Shared(Arc<Inner>);

struct Inner {
    db: Mutex<Option<Database>>,
    idle: Condvar,
}

impl Shared {
    pub fn new(db: Database) -> Result<Self> {
        let shared = Self(Arc::new(Inner {
            db: Mutex::new(Some(db)),
            idle: Condvar::new(),
        }));
        shared.with(|db| {
            shared.schedule(db);
            Ok(())
        })?;
        Ok(shared)
    }

    fn lock(&self) -> Result<MutexGuard<'_, Option<Database>>> {
        self.0
            .db
            .lock()
            .map_err(|_| RhError::new(ErrorCode::State, "RocksDB lock poisoned"))
    }

    pub fn with<T>(&self, f: impl FnOnce(&mut Database) -> Result<T>) -> Result<T> {
        let mut guard = self.lock()?;
        f(guard
            .as_mut()
            .ok_or_else(|| RhError::new(ErrorCode::State, "keyed backend disposed"))?)
    }

    pub fn close(&self) -> Result<()> {
        let status = self.wait_for_compaction();
        if let Some(mut db) = self.lock()?.take() {
            // A local reopen may precede the coordinator's completion notice.
            if let Some(cut) = db.local_cut.and_then(|id| db.pending.remove(&id)) {
                db.manifest = cut.manifest;
            }
            db.pending.clear();
            db.cleanup()?;
        }
        status
    }
}

struct Run {
    keys: Vec<Bytes>,
    compacted: bool,
}

pub(crate) struct Database {
    pub store: KeyedStore,
    pub current: Option<(i32, Bytes)>,
    dir: FsPath,
    incremental: bool,
    staging: SstStaging,
    batch_limit: u64,
    manifest: Manifest,
    // A prepared cut can already back the on-disk MANIFEST. Keep the live
    // baseline separate until completion confirms which uploads are reusable.
    local_cut: Option<u64>,
    // atomic_write can fail syncing the directory *after* the rename. Don't
    // reclaim any SST until another successful publication resolves ownership.
    publish_failed: std::cell::Cell<bool>,
    // Coalesce writes to the same cell. Only completion retires its generation,
    // so an aborted upload never rolls back live state or loses a deletion.
    dirty: Batch,
    generation: u64,
    shared: Handles,
    pending: BTreeMap<u64, Pending>,
    // An SST can be retired once every cell it contains has a newer version.
    runs: HashMap<OperatorID, Run>,
    tuning: RocksDBTuning,
    stats: RocksDBStats,
    compaction_error: Option<RhError>,
}

struct Pending {
    manifest: Manifest,
    generation: u64,
    uploaded: Option<Handles>,
    staged: Weak<StagedSsts>,
}

/// The synchronous cut pins immutable files, never the live database lock.
pub struct Snapshot {
    dir: FsPath,
    staged: Arc<StagedSsts>,
    manifest: Manifest,
    generation: u64,
    reuse: Handles,
    incremental: bool,
}

impl Database {
    pub fn open<K>(
        dir: FsPath,
        options: &RocksDBOptions,
        tuning: RocksDBTuning,
        staging: SstStaging,
        parameters: &mut KeyedBackendParameters<K>,
    ) -> Result<Self> {
        LocalFileSystem.mkdirs(&dir)?;
        let restored = restore::load(&dir, parameters)?;
        let db = Self {
            store: restored.store,
            current: None,
            dir,
            incremental: options.incremental_checkpoints,
            staging,
            batch_limit: tuning.batch_limit(options.write_batch_size),
            manifest: restored.manifest,
            local_cut: None,
            publish_failed: std::cell::Cell::new(false),
            stats: RocksDBStats {
                buffered_bytes: batch_bytes(&restored.dirty),
                ..Default::default()
            },
            dirty: restored.dirty,
            generation: 0,
            shared: restored.shared,
            pending: BTreeMap::new(),
            runs: restored.runs,
            tuning,
            compaction_error: None,
        };
        if restored.publish {
            db.publish(&db.manifest, &[], &db.shared)?;
        }
        Ok(db)
    }

    fn publish(&self, manifest: &Manifest, journal: &[u8], shared: &Handles) -> Result<()> {
        let bytes = manifest.encode(journal, shared)?;
        let result = LocalFileSystem.atomic_write(&self.dir.join(MANIFEST), &bytes);
        self.publish_failed.set(result.is_err());
        result
    }

    fn target(&self, cell: &Cell) -> Result<(i32, StateKey)> {
        let (group, key) = self
            .current
            .as_ref()
            .ok_or_else(|| RhError::new(ErrorCode::State, "no current key"))?;
        Ok((
            *group,
            StateKey {
                name: cell.name.clone(),
                key: key.clone(),
                namespace: cell.namespace.clone(),
            },
        ))
    }

    pub fn read<T>(
        &mut self,
        cell: &Cell,
        action: impl FnOnce(&mut StateData) -> Result<T>,
    ) -> Result<T> {
        let (group, key) = self.target(cell)?;
        self.store.with_cell(group, key, action)
    }

    pub fn write(
        &mut self,
        cell: &Cell,
        action: impl FnOnce(&mut StateData) -> Result<()>,
    ) -> Result<()> {
        let (group, key) = self.target(cell)?;
        let encoded = cell_key(group, &key, cell.kind)?;
        // Stage just the affected cell. A failing reducer, serializer or disk
        // write must not change what existing state views can read.
        let mut next = self
            .store
            .with_cell(group, key.clone(), |data| Ok(data.clone()))?;
        action(&mut next)?;
        let value = cell_value(&next)?;
        let buffered = self.stats.buffered_bytes;
        let added = entry_bytes(&encoded, &value);
        let old = self.dirty.insert(encoded.clone(), (self.generation, value));
        let replaced = old.as_ref().map_or(0, |(_, v)| entry_bytes(&encoded, v));
        self.stats.buffered_bytes = buffered.max(4) - replaced + added;
        if let Err(error) = self.persist_batch() {
            self.stats.buffered_bytes = buffered;
            if let Some(previous) = old {
                self.dirty.insert(encoded, previous);
            } else {
                self.dirty.remove(&encoded);
            }
            return Err(error);
        }
        self.store.with_cell(group, key, |data| {
            *data = next;
            Ok(())
        })
    }

    fn persist_batch(&mut self) -> Result<()> {
        if !self.flush_if_ready()? && self.tuning.write_sync_wal {
            self.publish_journal()?;
        }
        Ok(())
    }

    fn publish_journal(&mut self) -> Result<()> {
        self.publish(&self.manifest, &pack_batch(&self.dirty)?, &self.shared)?;
        self.local_cut = None;
        Ok(())
    }

    fn flush_if_ready(&mut self) -> Result<bool> {
        // An in-flight checkpoint can still replace the live manifest.
        if self.stats.buffered_bytes < self.batch_limit
            || self.dirty.is_empty()
            || !self.pending.is_empty()
        {
            return Ok(false);
        }
        self.flush_local()?;
        self.stats.flushes += 1;
        Ok(true)
    }

    fn flush_local(&mut self) -> Result<()> {
        let mut next = self.manifest.clone();
        self.flush(&mut next)?;
        self.publish(&next, &[], &self.shared)?;
        self.manifest = next;
        self.dirty.clear();
        self.stats.buffered_bytes = 0;
        Ok(())
    }

    fn flush(&mut self, manifest: &mut Manifest) -> Result<()> {
        let batch = pack_batch(&self.dirty)?;
        let id = OperatorID::new();
        LocalFileSystem.atomic_write(&self.dir.join(filename(id)), &Segment::delta(id, &batch))?;
        self.runs.insert(
            id,
            Run {
                keys: self.dirty.keys().cloned().collect(),
                compacted: false,
            },
        );
        manifest.files.push(id);
        Ok(())
    }

    pub fn prepare_savepoint(&mut self) -> Result<KeyedStore> {
        if !self.tuning.write_sync_wal && !self.dirty.is_empty() {
            if self.pending.is_empty() {
                self.flush_local()?;
            } else {
                // Keep generations intact until the pending checkpoint settles.
                self.publish_journal()?;
            }
        }
        Ok(self.store.clone())
    }

    pub fn prepare(&mut self, checkpoint: u64) -> Result<Snapshot> {
        if self.pending.contains_key(&checkpoint) {
            return Err(invalid("duplicate pending checkpoint"));
        }
        let mut manifest = self.manifest.clone();
        if !self.incremental {
            let id = OperatorID::new();
            LocalFileSystem.atomic_write(
                &self.dir.join(filename(id)),
                &Segment::base(id, &self.store)?,
            )?;
            manifest.files = vec![id];
        } else if !self.dirty.is_empty() {
            self.flush(&mut manifest)?;
        }
        let staged = self.stage_cut(&manifest, checkpoint)?;
        manifest.checkpoint = checkpoint;
        let generation = self.generation;
        self.generation += 1;
        self.pending.insert(
            checkpoint,
            Pending {
                manifest: manifest.clone(),
                generation,
                uploaded: None,
                staged: Arc::downgrade(&staged),
            },
        );
        Ok(Snapshot {
            dir: self.dir.clone(),
            staged,
            manifest,
            generation,
            reuse: self.shared.clone(),
            incremental: self.incremental,
        })
    }

    fn stage_cut(&mut self, manifest: &Manifest, checkpoint: u64) -> Result<Arc<StagedSsts>> {
        let staged = if self.incremental {
            let new_files = manifest
                .files
                .iter()
                .copied()
                .filter(|id| !self.shared.contains_key(id));
            StagedSsts::capture(&self.dir, new_files, self.staging).inspect_err(|_| {
                // Staging failed before publication. Only this cut's new
                // delta can be discarded without consulting the manifest.
                if let Some(&id) = manifest.files.get(self.manifest.files.len()) {
                    self.runs.remove(&id);
                    let _ = fs::remove_file(self.dir.join(filename(id)).as_path());
                }
            })?
        } else {
            StagedSsts::default()
        };
        if !self.tuning.write_sync_wal && !self.dirty.is_empty() {
            // Reuse the frozen SST for local recovery. Only completion may
            // advance the checkpoint ID or publish new shared destinations.
            self.publish(manifest, &[], &self.shared)?;
            self.local_cut = Some(checkpoint);
        }
        Ok(Arc::new(staged))
    }

    pub fn complete(&mut self, checkpoint: u64) -> Result<()> {
        let Some(pending) = self.pending.get(&checkpoint) else {
            return Ok(());
        };
        let uploaded = pending
            .uploaded
            .as_ref()
            .ok_or_else(|| invalid("checkpoint upload has not finished"))?;
        let mut next = pending.manifest.clone();
        // Walk newest first, including tombstones. A base image has no key
        // index and is always retained until the next full replacement.
        let mut seen = HashSet::<&Bytes>::new();
        next.files.reverse();
        next.files.retain(|id| {
            let Some(run) = self.runs.get(id) else {
                return true;
            };
            let before = seen.len();
            seen.extend(&run.keys);
            seen.len() > before
        });
        next.files.reverse();
        let remaining: Batch = self
            .dirty
            .iter()
            .filter(|(_, (generation, _))| *generation > pending.generation)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let shared = next
            .files
            .iter()
            .filter_map(|id| uploaded.get(id).map(|handle| (*id, handle.clone())))
            .collect();
        let journal = pack_batch(&remaining)?;
        self.publish(&next, &journal, &shared)?;
        self.local_cut = None;
        self.manifest = next;
        self.shared = shared;
        self.stats.buffered_bytes = if remaining.is_empty() {
            0
        } else {
            journal.len() as u64
        };
        self.dirty = remaining;
        self.pending.retain(|id, _| *id > checkpoint);
        self.flush_if_ready()?;
        self.cleanup().map(drop)
    }

    pub fn abort(&mut self, checkpoint: u64) -> Result<()> {
        if self.local_cut == Some(checkpoint) {
            // Detach the live journal before deleting the aborted cut's SST.
            self.publish_journal()?;
        }
        if self.pending.remove(&checkpoint).is_some() && self.pending.is_empty() {
            self.flush_if_ready()?;
        }
        self.cleanup().map(drop)
    }

    pub fn cleanup(&mut self) -> Result<usize> {
        if self.publish_failed.get() {
            return Ok(0);
        }
        let live: HashSet<_> = self
            .manifest
            .files
            .iter()
            .chain(self.pending.values().flat_map(|p| &p.manifest.files))
            .copied()
            .collect();
        self.runs.retain(|id, _| live.contains(id));
        let mut names: HashSet<_> = live.into_iter().map(filename).collect();
        for staged in self.pending.values().filter_map(|p| p.staged.upgrade()) {
            names.extend(staged.names().map(str::to_owned));
        }
        let mut removed = 0;
        for entry in fs::read_dir(self.dir.as_path())? {
            let entry = entry?;
            let path = entry.path();
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let abandoned_merge = !self.stats.compaction_running
                && name.starts_with("compact-")
                && name.ends_with(".sst.pending");
            if abandoned_merge
                || name.ends_with(".tmp")
                || (name.ends_with(".sst") && !names.contains(name.as_ref()))
            {
                match fs::remove_file(path) {
                    Ok(()) => removed += 1,
                    // A cancelled upload can drop its own staging files concurrently.
                    Err(e) if e.kind() == ErrorKind::NotFound && name.starts_with("cut-") => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(removed)
    }
}

fn upload(
    factory: &dyn CheckpointStreamFactory,
    scope: CheckpointedStateScope,
    bytes: &[u8],
) -> Result<StreamStateHandle> {
    let mut stream = factory.create_checkpoint_state_output_stream(scope)?;
    stream.write_all(bytes)?;
    stream
        .close_and_get_handle()?
        .ok_or_else(|| invalid("missing checkpoint stream handle"))
}

impl Snapshot {
    pub(crate) fn id(&self) -> u64 {
        self.manifest.checkpoint
    }

    fn read(&self, id: OperatorID) -> Result<Vec<u8>> {
        if let Some(path) = self.staged.path(id) {
            return Ok(fs::read(path)?);
        }
        Ok(fs::read(self.dir.join(filename(id)).as_path())?)
    }

    fn incremental_handle(
        &mut self,
        factory: &dyn CheckpointStreamFactory,
    ) -> Result<IncrementalRemoteKeyedStateHandle> {
        let mut shared_state = Vec::new();
        let mut persisted = 0;
        for &id in &self.manifest.files {
            let handle = if let Some(handle) = self.reuse.get(&id) {
                handle.clone()
            } else {
                let bytes = self.read(id)?;
                Segment::checked_payload(id, &bytes)?;
                let handle = upload(factory, CheckpointedStateScope::Shared, &bytes)?;
                persisted += handle.state_size();
                self.reuse.insert(id, handle.clone());
                handle
            };
            shared_state.push(HandleAndLocalPath {
                handle,
                local_path: filename(id),
            });
        }
        let meta_state_handle = upload(
            factory,
            CheckpointedStateScope::Exclusive,
            &self.manifest.encode(&[], &Handles::new())?,
        )?;
        Ok(IncrementalRemoteKeyedStateHandle {
            backend_identifier: *self.manifest.backend.as_bytes(),
            range: self.manifest.range,
            checkpoint_id: self.id(),
            shared_state,
            private_state: Vec::new(),
            persisted_size_of_this_checkpoint: persisted + meta_state_handle.state_size(),
            meta_state_handle,
        })
    }

    pub(crate) fn upload(
        mut self,
        db: Shared,
        factory: &dyn CheckpointStreamFactory,
    ) -> Result<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        let handle: Arc<dyn KeyedStateHandle> = if self.incremental {
            Arc::new(self.incremental_handle(factory)?)
        } else {
            let id = self.manifest.files[0];
            let Segment::Base(mut full) =
                Segment::decode(id, &self.read(id)?, self.manifest.range)?
            else {
                return Err(invalid("missing full snapshot image"));
            };
            let StreamStateHandle::Inline(bytes) = full.delegate else {
                return Err(invalid("invalid local base image"));
            };
            full.delegate = upload(factory, CheckpointedStateScope::Exclusive, &bytes)?;
            Arc::new(full)
        };
        db.with(|db| {
            let pending = db
                .pending
                .get_mut(&self.id())
                .filter(|p| p.generation == self.generation)
                .ok_or_else(|| invalid("checkpoint aborted or superseded"))?;
            pending.uploaded = Some(self.reuse);
            Ok(())
        })?;
        Ok(SnapshotResult::Snapshot {
            job_manager_owned_snapshot: handle,
            task_local_snapshot: None,
        })
    }
}
