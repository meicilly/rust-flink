//! Merge immutable local runs. The live manifest owns the result, while
//! retained checkpoints continue to own their original local and remote files.
use super::{journal_bytes, Run, Segments, State};
use crate::{
    format::{filename, invalid, Changes, Id, Location, Part, Segment},
    ForStStats,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{fs, io::Write, thread};

struct Output {
    id: Id,
    run: Run,
    staged: Staged,
}

// The merge worker writes and fsyncs before acquiring the manifest lock.
// A cancelled job drops its own staging file without touching live segments.
struct Staged(FsPath);

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = LocalFileSystem.delete(&self.0, false);
    }
}

impl State {
    fn l0_files(&self) -> usize {
        self.index
            .live
            .iter()
            .filter(|part| self.runs.get(&part.id).is_some_and(|r| !r.compacted))
            .count()
    }

    fn failed(&mut self, error: RhError) {
        self.stats.compaction_running = false;
        self.stats.compaction_failures += 1;
        self.compaction_error = Some(error);
    }
}

impl Segments {
    pub(crate) fn stats(&self) -> Result<ForStStats> {
        let state = self.lock()?;
        Ok(ForStStats {
            buffered_bytes: journal_bytes(&state.journal),
            l0_files: state.l0_files(),
            live_files: state.index.live.len(),
            ..state.stats
        })
    }

    fn read_runs(&self, ids: &[Id]) -> Result<Changes> {
        let mut cells = Changes::new();
        for &id in ids {
            let data = fs::read(self.dir.join(filename(id)).as_path())?;
            let Segment::Delta { entries, .. } = Segment::decode(id, &data, self.layout.range)?
            else {
                return Err(invalid("unexpected base in ForSt compaction"));
            };
            // Entries replace complete cells. Empty values mask older base data.
            cells.extend(entries);
        }
        Ok(cells)
    }

    fn merge(&self, ids: &[Id], workers: usize) -> Result<Vec<Output>> {
        let cells = if workers == 1 {
            self.read_runs(ids)?
        } else {
            thread::scope(|scope| -> Result<Changes> {
                let tasks = (0..workers)
                    .map(|i| {
                        let chunk = &ids[i * ids.len() / workers..(i + 1) * ids.len() / workers];
                        thread::Builder::new().spawn_scoped(scope, move || self.read_runs(chunk))
                    })
                    .collect::<std::io::Result<Vec<_>>>()?;
                let mut cells = Changes::new();
                // Manifest order determines the last write, irrespective of I/O order.
                for task in tasks {
                    cells.extend(
                        task.join()
                            .map_err(|_| invalid("ForSt merge worker panicked"))??,
                    );
                }
                Ok(cells)
            })?
        };
        if self.target_file_size == u64::MAX {
            return Ok(vec![self.stage(cells)?]);
        }
        // Magic, ID, record count and CRC occupy 28 bytes. A single cell
        // may exceed the target but must never be split across segments.
        let mut outputs = Vec::new();
        let mut chunk = Changes::new();
        let mut size = 28;
        for (key, value) in cells {
            let bytes = 8 + (key.len() + value.len()) as u64;
            if !chunk.is_empty() && size + bytes > self.target_file_size {
                outputs.push(self.stage(std::mem::take(&mut chunk))?);
                size = 28;
            }
            size += bytes;
            chunk.insert(key, value);
        }
        if !chunk.is_empty() {
            outputs.push(self.stage(chunk)?);
        }
        Ok(outputs)
    }

    fn stage(&self, cells: Changes) -> Result<Output> {
        let id = Id::new();
        let bytes = Segment::compacted(id, &cells)?;
        let path = self.dir.join(format!("compact-{id}.fst.pending"));
        let mut stream = LocalFileSystem.create(&path, false)?;
        let staged = Staged(path);
        stream.write_all(&bytes)?;
        stream.sync()?;
        Ok(Output {
            id,
            staged,
            run: Run {
                keys: cells.into_keys().collect(),
                compacted: true,
            },
        })
    }

    fn install(
        &self,
        state: &mut State,
        start: usize,
        end: usize,
        outputs: Vec<Output>,
    ) -> Result<()> {
        for output in &outputs {
            LocalFileSystem.rename(&output.staged.0, &self.dir.join(filename(output.id)))?;
        }
        let mut index = state.index.clone();
        index.live.splice(
            start..end,
            outputs.iter().map(|output| Part {
                id: output.id,
                location: Location::Local,
            }),
        );
        self.publish(&index, &state.journal)?;
        state.index = index;
        for output in outputs {
            state.runs.insert(output.id, output.run);
        }
        state.stats.compactions += 1;
        self.cleanup_locked(state).map(drop)
    }

    pub(super) fn schedule(&self, state: &mut State) {
        if !self.tuning.async_compaction_enabled
            || state.stats.compaction_running
            || state.has_pending()
            || state.l0_files() < self.tuning.compaction_l0_trigger
        {
            return;
        }
        let ids: Vec<_> = state.index.live.iter().map(|p| p.id).collect();
        let start = usize::from(!state.runs.contains_key(&ids[0]));
        let workers = self
            .tuning
            .max_background_compactions
            .min((ids.len() - start) / 2);
        state.stats.compaction_running = true;
        state.compaction_error = None;
        let db = self.clone();
        let spawned = thread::Builder::new()
            .name("forst-compaction".into())
            .spawn(move || {
                let merged = db.merge(&ids[start..], workers);
                if let Ok(mut state) = db.lock() {
                    state.stats.compaction_running = false;
                    // Writes may append files during a merge. A checkpoint may also
                    // replace the baseline entirely. Only splice an intact prefix.
                    if !state.has_pending()
                        && state
                            .index
                            .live
                            .iter()
                            .take(ids.len())
                            .map(|p| p.id)
                            .eq(ids.iter().copied())
                    {
                        if let Err(error) =
                            merged.and_then(|out| db.install(&mut state, start, ids.len(), out))
                        {
                            state.failed(error);
                        } else {
                            state.stats.last_compaction_workers = workers;
                        }
                    } else {
                        // Discard staging files before cleanup can sweep them.
                        drop(merged);
                    }
                    if state.compaction_error.is_none() {
                        db.schedule(&mut state);
                    }
                }
                db.idle.notify_all();
            });
        if let Err(error) = spawned {
            state.failed(error.into());
        }
    }

    pub(crate) fn wait_for_compaction(&self) -> Result<()> {
        let state = self
            .idle
            .wait_while(self.lock()?, |state| state.stats.compaction_running)
            .map_err(|_| RhError::new(ErrorCode::State, "ForSt checkpoint lock poisoned"))?;
        if let Some(error) = &state.compaction_error {
            return Err(RhError::new(error.code, &error.message));
        }
        Ok(())
    }
}
