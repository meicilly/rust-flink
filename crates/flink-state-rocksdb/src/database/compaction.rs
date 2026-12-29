//! Merge immutable delta runs outside the database lock. Publication replaces
//! only the captured prefix. A newer journal and any subsequent flushes survive.
use super::{filename, Database, Run, Shared};
use crate::{
    format::{invalid, Segment},
    RocksDBStats,
};
use flink_core::{KeyGroupRange, OperatorID};
use flink_state::{storage::pack_entries, Bytes};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{collections::BTreeMap, fs, io::Write, thread};

type Cells = BTreeMap<Bytes, Bytes>;

struct Output {
    id: OperatorID,
    keys: Vec<Bytes>,
    staged: Staged,
}

// Keep unfinished outputs outside the normal SST and .tmp sweeps. Only rename
// under the manifest lock. Its atomic publication also syncs this directory.
struct Staged(FsPath);

impl Staged {
    fn write(dir: &FsPath, id: OperatorID, bytes: &[u8]) -> Result<Self> {
        let path = dir.join(format!("compact-{id}.sst.pending"));
        let mut stream = LocalFileSystem.create(&path, false)?;
        let staged = Self(path);
        stream.write_all(bytes)?;
        stream.sync()?;
        Ok(staged)
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // A failed merge or a superseding checkpoint leaves the name in place.
        let _ = LocalFileSystem.delete(&self.0, false);
    }
}

fn read_runs(dir: &FsPath, range: KeyGroupRange, files: &[OperatorID]) -> Result<Cells> {
    let mut cells = Cells::new();
    for &id in files {
        let bytes = fs::read(dir.join(filename(id)).as_path())?;
        let Segment::Delta { entries, .. } = Segment::decode(id, &bytes, range)? else {
            return Err(invalid("unexpected base in RocksDB compaction"));
        };
        // Later segments replace whole cells. Retain tombstones, since the
        // unmodified FKGS base may still contain the deleted cells.
        cells.extend(entries);
    }
    Ok(cells)
}

fn merge(
    dir: &FsPath,
    range: KeyGroupRange,
    files: &[OperatorID],
    workers: usize,
    target: u64,
) -> Result<Vec<Output>> {
    let cells = if workers == 1 {
        read_runs(dir, range, files)?
    } else {
        thread::scope(|scope| -> Result<Cells> {
            let tasks = (0..workers)
                .map(|i| {
                    let chunk = &files[i * files.len() / workers..(i + 1) * files.len() / workers];
                    thread::Builder::new().spawn_scoped(scope, move || read_runs(dir, range, chunk))
                })
                .collect::<std::io::Result<Vec<_>>>()?;
            let mut cells = Cells::new();
            // Join in manifest order, irrespective of worker completion order.
            for task in tasks {
                cells.extend(
                    task.join()
                        .map_err(|_| invalid("RocksDB merge worker panicked"))??,
                );
            }
            Ok(cells)
        })?
    };
    let cells: Vec<_> = cells.into_iter().collect();
    let mut remaining = cells.as_slice();
    let mut outputs = Vec::new();
    while !remaining.is_empty() {
        // Magic, ID, record count, CRC, then two length-prefixed fields per cell.
        let mut bytes = 28u64;
        let mut count = 0;
        for (key, value) in remaining {
            bytes += 8 + (key.len() + value.len()) as u64;
            if count != 0 && bytes > target {
                break;
            }
            count += 1;
        }
        let (chunk, rest) = remaining.split_at(count);
        let id = OperatorID::new();
        let packed = pack_entries(chunk.iter().map(|(key, value)| (key, value)))?;
        outputs.push(Output {
            id,
            keys: chunk.iter().map(|(key, _)| key.clone()).collect(),
            staged: Staged::write(dir, id, &Segment::compacted(id, &packed))?,
        });
        remaining = rest;
    }
    Ok(outputs)
}

impl Database {
    fn l0_files(&self) -> usize {
        self.manifest
            .files
            .iter()
            .filter(|id| self.runs.get(id).is_some_and(|r| !r.compacted))
            .count()
    }

    pub(crate) fn stats(&self) -> Result<RocksDBStats> {
        Ok(RocksDBStats {
            live_files: self.manifest.files.len(),
            l0_files: self.l0_files(),
            ..self.stats
        })
    }

    fn install(&mut self, start: usize, end: usize, outputs: Vec<Output>) -> Result<()> {
        let mut next = self.manifest.clone();
        for output in &outputs {
            LocalFileSystem.rename(&output.staged.0, &self.dir.join(filename(output.id)))?;
        }
        next.files
            .splice(start..end, outputs.iter().map(|out| out.id));
        self.publish(&next, &super::pack_batch(&self.dirty)?, &self.shared)?;
        for id in &self.manifest.files[start..end] {
            self.shared.remove(id);
        }
        self.manifest = next;
        for output in outputs {
            self.runs.insert(
                output.id,
                Run {
                    keys: output.keys,
                    compacted: true,
                },
            );
        }
        self.stats.compactions += 1;
        self.cleanup().map(drop)
    }

    fn failed(&mut self, error: RhError) {
        self.stats.compaction_running = false;
        self.stats.compaction_failures += 1;
        self.compaction_error = Some(error);
    }
}

impl Shared {
    pub(crate) fn update<T>(&self, change: impl FnOnce(&mut Database) -> Result<T>) -> Result<T> {
        self.with(|db| {
            let result = change(db)?;
            self.schedule(db);
            Ok(result)
        })
    }

    pub(super) fn schedule(&self, db: &mut Database) {
        let tuning = db.tuning;
        if !tuning.async_compaction_enabled
            || db.stats.compaction_running
            || !db.pending.is_empty()
            || db.l0_files() < tuning.compaction_l0_trigger
        {
            return;
        }
        let files = db.manifest.files.clone();
        let start = usize::from(!db.runs.contains_key(&files[0]));
        let workers = tuning
            .max_background_compactions
            .min((files.len() - start) / 2);
        let dir = db.dir.clone();
        let range = db.manifest.range;
        let shared = self.clone();
        db.stats.compaction_running = true;
        db.compaction_error = None;
        let spawned = thread::Builder::new()
            .name("rocksdb-compaction".into())
            .spawn(move || {
                let merged = merge(
                    &dir,
                    range,
                    &files[start..],
                    workers,
                    tuning.compaction_target_file_size,
                );
                let _ = shared.with(|db| {
                    db.stats.compaction_running = false;
                    // Completion can replace or retire the inputs while we read.
                    // A pending cut still owns its exact manifest and wins the race.
                    if db.pending.is_empty() && db.manifest.files.starts_with(&files) {
                        if let Err(error) =
                            merged.and_then(|out| db.install(start, files.len(), out))
                        {
                            db.failed(error);
                        } else {
                            db.stats.last_compaction_workers = workers;
                        }
                    } else {
                        drop(merged);
                    }
                    if db.compaction_error.is_none() {
                        shared.schedule(db);
                    }
                    Ok(())
                });
                shared.0.idle.notify_all();
            });
        if let Err(error) = spawned {
            db.failed(error.into());
        }
    }

    pub(crate) fn wait_for_compaction(&self) -> Result<()> {
        let guard = self
            .0
            .idle
            .wait_while(self.lock()?, |db| {
                db.as_ref().is_some_and(|db| db.stats.compaction_running)
            })
            .map_err(|_| RhError::new(ErrorCode::State, "RocksDB lock poisoned"))?;
        if let Some(error) = guard.as_ref().and_then(|db| db.compaction_error.as_ref()) {
            return Err(RhError::new(error.code, &error.message));
        }
        Ok(())
    }
}
