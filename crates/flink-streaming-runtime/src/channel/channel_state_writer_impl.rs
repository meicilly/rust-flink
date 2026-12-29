//! A checkpoint owns a FIFO worker. The mailbox only detaches network leases
//! and enqueues requests. Neither a storage call nor a full output pool is on
//! the add/finish path. Input and output can finish independently.
use super::{
    data_buffer, invalid, owned_buffer,
    serializer::{Channel, ChannelStream, Key},
    ChannelStateHandle, ChannelStateWriteResult, ChannelStateWriter, InputChannelInfo,
    ResultSubpartitionInfo, SEQUENCE_NUMBER_UNKNOWN,
};
use flink_core::{Buffer, JobID, StateFuture, SubtaskIndex};
use flink_network::BarrierOptions;
use flink_state::{
    CheckpointStorageLocation, CheckpointStreamFactory, FsCheckpointStorage,
    FsCheckpointStorageLocation, StreamStateHandle,
};
use parking_lot::Mutex;
use rh_common_error::{Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{mpsc, Arc},
    thread::{self, JoinHandle},
};
use tokio::sync::oneshot;

#[derive(Clone)]
enum Storage {
    Factory(Arc<dyn CheckpointStreamFactory>),
    Registry(FsCheckpointStorage),
}

// A registry location can only be disposed as a whole. Give this attempt its
// own checkpoint directory so an abort never removes operator or sibling data.
enum Files {
    Local(Vec<FsPath>),
    Registry(FsCheckpointStorageLocation),
}

impl Storage {
    fn open(self, id: u64) -> Result<(Arc<dyn CheckpointStreamFactory>, Files)> {
        match self {
            Self::Factory(factory) => Ok((factory, Files::Local(Vec::new()))),
            Self::Registry(storage) => {
                let access = storage.create_access();
                let base = access
                    .storage_location(id, &FsPath::new(""))?
                    .location_reference();
                let path = base.join(format!("channels-{}/chk-{id}", JobID::new()));
                let location = access.storage_location(id, &path)?;
                Ok((Arc::new(location.clone()), Files::Registry(location)))
            }
        }
    }
}

impl Files {
    fn track<I>(&mut self, handles: &[ChannelStateHandle<I>]) {
        if let (Self::Local(paths), Some(StreamStateHandle::File { path, .. })) =
            (self, handles.first().map(|h| &h.delegate))
        {
            paths.push(path.clone());
        }
    }

    fn discard(self) -> Result<()> {
        match self {
            Self::Registry(location) => location.dispose_on_failure(),
            Self::Local(paths) => {
                let mut result = Ok(());
                for path in paths {
                    result = result.and(LocalFileSystem.exists(&path).and_then(|exists| {
                        if exists {
                            LocalFileSystem.delete(&path, false)
                        } else {
                            Ok(())
                        }
                    }));
                }
                result
            }
        }
    }
}

type Reply<I> = oneshot::Sender<Result<Vec<ChannelStateHandle<I>>>>;

fn promise<I: Send + 'static>() -> (Reply<I>, StateFuture<Vec<ChannelStateHandle<I>>>) {
    let (send, recv) = oneshot::channel();
    (
        send,
        Box::pin(async move { recv.await.map_err(|_| invalid("channel writer stopped"))? }),
    )
}

enum Request {
    Write(u8, Key, Vec<Buffer>),
    Finish(u8),
}

struct Worker {
    subtask: SubtaskIndex,
    id: u64,
    input: Option<Reply<InputChannelInfo>>,
    output: Option<Reply<ResultSubpartitionInfo>>,
    cancelled: Arc<Mutex<Option<String>>>,
}

impl Worker {
    fn run(mut self, storage: Storage, requests: mpsc::Receiver<Request>) -> Option<Files> {
        let result = storage.open(self.id).and_then(|(factory, mut files)| {
            let result = self.write(factory.as_ref(), requests, &mut files);
            if let Err(e) = result {
                files.discard()?;
                return Err(e);
            }
            Ok(files)
        });
        match result {
            Ok(files) => Some(files),
            Err(e) => {
                if let Some(input) = self.input.take() {
                    let _ = input.send(Err(RhError::new(e.code(), e.message.clone())));
                }
                if let Some(output) = self.output.take() {
                    let _ = output.send(Err(e));
                }
                None
            }
        }
    }

    fn write(
        &mut self,
        factory: &dyn CheckpointStreamFactory,
        requests: mpsc::Receiver<Request>,
        files: &mut Files,
    ) -> Result<()> {
        let mut streams: [Option<ChannelStream>; 2] = [None, None];
        while self.input.is_some() || self.output.is_some() {
            let request = requests.recv();
            if let Some(reason) = self.cancelled.lock().as_ref() {
                return Err(invalid(reason.clone()));
            }
            match request.map_err(|_| invalid("channel writer closed"))? {
                Request::Write(side, key, data) => {
                    let slot = &mut streams[side as usize];
                    if slot.is_none() {
                        *slot = Some(ChannelStream::new(factory, self.id, self.subtask, side)?);
                    }
                    slot.as_mut().unwrap().append(key, data)?;
                }
                Request::Finish(side) => {
                    let stream = streams[side as usize].take();
                    if side == 0 {
                        finish(stream, self.subtask, files, &mut self.input)?;
                    } else {
                        finish(stream, self.subtask, files, &mut self.output)?;
                    }
                }
            }
        }
        Ok(())
    }
}

fn finish<I: Channel>(
    stream: Option<ChannelStream>,
    subtask: SubtaskIndex,
    files: &mut Files,
    reply: &mut Option<Reply<I>>,
) -> Result<()> {
    let handles = match stream {
        Some(stream) => stream.finish(subtask)?,
        None => Vec::new(),
    };
    files.track(&handles);
    let _ = reply.take().unwrap().send(Ok(handles));
    Ok(())
}

struct Job {
    sender: mpsc::Sender<Request>,
    worker: JoinHandle<Option<Files>>,
    cancelled: Arc<Mutex<Option<String>>>,
    finished: [bool; 2],
    next_sequence: HashMap<(u8, Key), i64>,
}

impl Job {
    fn join(self, abort: Option<String>) -> Result<()> {
        let discard = abort.is_some();
        *self.cancelled.lock() = abort;
        drop(self.sender);
        let files = self
            .worker
            .join()
            .map_err(|_| invalid("channel writer panicked"))?;
        if let Some(files) = files.filter(|_| discard) {
            files.discard()?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct State {
    closed: bool,
    jobs: BTreeMap<u64, Job>,
    results: BTreeMap<u64, ChannelStateWriteResult>,
    cleanup_error: Option<RhError>,
}

impl State {
    fn job(&mut self, id: u64, side: u8) -> Result<&mut Job> {
        self.jobs
            .get_mut(&id)
            .filter(|job| !job.finished[side as usize])
            .ok_or_else(|| invalid("unknown checkpoint or finished channel stream"))
    }
}

pub struct ChannelStateWriterImpl {
    subtask: SubtaskIndex,
    storage: Storage,
    state: Mutex<State>,
}

impl ChannelStateWriterImpl {
    /// Inline or local streaming factory. For registered filesystems use
    /// `from_storage` so abort has access to the same registry as publication.
    pub fn new(subtask: SubtaskIndex, factory: Arc<dyn CheckpointStreamFactory>) -> Self {
        Self {
            subtask,
            storage: Storage::Factory(factory),
            state: Mutex::default(),
        }
    }

    pub fn from_storage(subtask: SubtaskIndex, storage: FsCheckpointStorage) -> Self {
        Self {
            subtask,
            storage: Storage::Registry(storage),
            state: Mutex::default(),
        }
    }

    /// Relinquish rollback ownership once the coordinator has committed.
    pub fn release_checkpoint(&self, id: u64) -> Result<()> {
        let mut state = self.state.lock();
        if state.results.contains_key(&id)
            || state.jobs.get(&id).is_some_and(|j| j.finished != [true; 2])
        {
            return Err(invalid("channel checkpoint not finalized"));
        }
        let job = state.jobs.remove(&id);
        drop(state);
        if let Some(job) = job {
            job.join(None)?;
        }
        Ok(())
    }

    fn add<I: Channel>(&self, id: u64, info: I, seq: i32, data: Vec<Buffer>) -> Result<()> {
        if seq < SEQUENCE_NUMBER_UNKNOWN || !data.iter().all(data_buffer) {
            return Err(invalid("invalid sequence or non-data channel buffer"));
        }
        let mut state = self.state.lock();
        let job = state.job(id, I::SIDE)?;
        if data.is_empty() {
            return Ok(());
        }
        let key = info.key();
        if seq >= 0 {
            let next = job.next_sequence.entry((I::SIDE, key)).or_default();
            if i64::from(seq) < *next {
                return Err(invalid("duplicate or out-of-order channel sequence"));
            }
            *next = i64::from(seq) + data.len() as i64;
        }
        // A slow remote store must never pin network credits or pool leases.
        let detached = data
            .iter()
            .map(|b| {
                let mut copy = owned_buffer(b.as_slice().to_vec());
                copy.data_type = b.data_type;
                copy.compressed = b.compressed;
                copy
            })
            .collect();
        job.sender
            .send(Request::Write(I::SIDE, key, detached))
            .map_err(|_| invalid("channel writer failed"))
    }

    fn finish(&self, id: u64, side: u8) -> Result<()> {
        let mut state = self.state.lock();
        let job = state.job(id, side)?;
        job.sender
            .send(Request::Finish(side))
            .map_err(|_| invalid("channel writer failed"))?;
        job.finished[side as usize] = true;
        Ok(())
    }
}

impl ChannelStateWriter for ChannelStateWriterImpl {
    fn start(&self, id: u64, _: BarrierOptions) -> Result<()> {
        let mut state = self.state.lock();
        if state.closed || state.jobs.contains_key(&id) || state.results.contains_key(&id) {
            return Err(invalid("closed writer or duplicate checkpoint"));
        }
        let (tx_in, input) = promise();
        let (tx_out, output) = promise();
        let (sender, requests) = mpsc::channel();
        let cancelled = Arc::new(Mutex::new(None));
        let worker = Worker {
            subtask: self.subtask,
            id,
            input: Some(tx_in),
            output: Some(tx_out),
            cancelled: cancelled.clone(),
        };
        let storage = self.storage.clone();
        let worker = thread::Builder::new()
            .name(format!("flink-channel-{id}"))
            .spawn(move || worker.run(storage, requests))?;
        state.jobs.insert(
            id,
            Job {
                sender,
                worker,
                cancelled,
                finished: [false; 2],
                next_sequence: HashMap::new(),
            },
        );
        state
            .results
            .insert(id, ChannelStateWriteResult { input, output });
        Ok(())
    }
    fn add_input_data(
        &self,
        id: u64,
        info: InputChannelInfo,
        seq: i32,
        data: Vec<Buffer>,
    ) -> Result<()> {
        self.add(id, info, seq, data)
    }
    fn add_output_data(
        &self,
        id: u64,
        info: ResultSubpartitionInfo,
        seq: i32,
        data: Vec<Buffer>,
    ) -> Result<()> {
        self.add(id, info, seq, data)
    }
    fn finish_input(&self, id: u64) -> Result<()> {
        self.finish(id, 0)
    }
    fn finish_output(&self, id: u64) -> Result<()> {
        self.finish(id, 1)
    }

    fn abort(&self, id: u64, cause: &RhError, cleanup: bool) {
        let job = {
            let mut state = self.state.lock();
            if cleanup {
                state.results.remove(&id);
            }
            state.jobs.remove(&id)
        };
        if let Some(job) = job {
            if let Err(error) = job.join(Some(cause.message.clone())) {
                self.state.lock().cleanup_error = Some(error);
            }
        }
    }
    fn get_and_remove_write_result(&self, id: u64) -> Result<ChannelStateWriteResult> {
        self.state
            .lock()
            .results
            .remove(&id)
            .ok_or_else(|| invalid("unknown or already claimed channel result"))
    }
    fn close(&self) -> Result<()> {
        let mut state = self.state.lock();
        state.closed = true;
        let mut result = state.cleanup_error.take().map_or(Ok(()), Err);
        let jobs = std::mem::take(&mut state.jobs);
        let results = std::mem::take(&mut state.results);
        drop(state);
        for (id, job) in jobs {
            let abort = (job.finished != [true; 2] || results.contains_key(&id))
                .then(|| "channel writer closed".into());
            result = result.and(job.join(abort));
        }
        result
    }
}

impl Drop for ChannelStateWriterImpl {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
