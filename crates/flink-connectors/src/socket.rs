//! A single TCP split. A checkpoint can restore the assignment and reconnect,
//! but TCP does not provide a replayable record position.

use crate::{
    Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SourceSplit, SplitAssignment,
    SplitEnumerator,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpStream,
    runtime::Handle,
    sync::mpsc::{self, error::TryRecvError},
    task::JoinHandle,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SocketSplit {
    pub address: String,
}

impl SourceSplit for SocketSplit {
    fn split_id(&self) -> &str {
        &self.address
    }
}

#[derive(Debug, Clone)]
pub struct SocketTextSource {
    split: SocketSplit,
    delimiter: char,
    max_retries: u32,
}

impl SocketTextSource {
    /// Accepts a host:port string or a socket address.
    pub fn new(address: impl ToString) -> Self {
        Self {
            split: SocketSplit {
                address: address.to_string(),
            },
            delimiter: '\n',
            max_retries: 0,
        }
    }

    pub fn with_delimiter(mut self, delimiter: char) -> Self {
        self.delimiter = delimiter;
        self
    }

    /// Additional connection attempts after network errors. A clean EOF
    /// always emits any unterminated final record and ends the input.
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    async fn run(&self, sender: &mpsc::Sender<Result<String>>) -> Result<()> {
        let mut retries = 0;
        loop {
            match self.read_connection(sender).await {
                Err(e) if e.code() == ErrorCode::Network && retries < self.max_retries => {
                    retries += 1;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                result => return result,
            }
        }
    }

    async fn read_connection(&self, sender: &mpsc::Sender<Result<String>>) -> Result<()> {
        let network_error = |e: std::io::Error| {
            RhError::new(ErrorCode::Network, format!("{}: {e}", self.split.address))
        };
        let stream = TcpStream::connect(&self.split.address)
            .await
            .map_err(network_error)?;
        let mut reader = BufReader::new(stream);
        let mut buf = Vec::new();
        let delimiter = self.delimiter.to_string();
        let last = delimiter.as_bytes()[delimiter.len() - 1];
        loop {
            let n = reader
                .read_until(last, &mut buf)
                .await
                .map_err(network_error)?;
            if n == 0 {
                if buf.is_empty() {
                    return Ok(());
                }
            } else if buf.ends_with(delimiter.as_bytes()) {
                buf.truncate(buf.len() - delimiter.len());
                if self.delimiter == '\n' && buf.last() == Some(&b'\r') {
                    buf.pop();
                }
            } else {
                // A different UTF-8 character can share the last byte. Keep
                // accumulating until the full delimiter or EOF is observed.
                continue;
            }
            let record = String::from_utf8(std::mem::take(&mut buf))
                .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))?;
            if sender.send(Ok(record)).await.is_err() || n == 0 {
                return Ok(());
            }
        }
    }
}

impl Source<String> for SocketTextSource {
    type Split = SocketSplit;
    type EnumCheckpoint = Option<u32>;
    type Reader = SocketTextReader;
    type Enumerator = SocketSplitEnumerator;

    fn boundedness(&self) -> Boundedness {
        Boundedness::ContinuousUnbounded
    }

    fn create_reader(&self) -> Result<Self::Reader> {
        Ok(SocketTextReader {
            source: self.clone(),
            runtime: None,
            assigned: false,
            no_more_splits: false,
            connection: None,
        })
    }

    fn create_enumerator(&self) -> Result<Self::Enumerator> {
        self.restore_enumerator(None)
    }

    fn restore_enumerator(&self, owner: Self::EnumCheckpoint) -> Result<Self::Enumerator> {
        Ok(SocketSplitEnumerator {
            split: self.split.clone(),
            owner,
        })
    }
}

pub struct SocketSplitEnumerator {
    split: SocketSplit,
    owner: Option<u32>,
}

impl SplitEnumerator for SocketSplitEnumerator {
    type Split = SocketSplit;
    type Checkpoint = Option<u32>;

    fn handle_split_request(&mut self, subtask_id: u32) -> Result<SplitAssignment<Self::Split>> {
        if self.owner.is_some() {
            return Ok(SplitAssignment::NoMoreSplits);
        }
        self.owner = Some(subtask_id);
        Ok(SplitAssignment::Split(self.split.clone()))
    }

    fn add_splits_back(&mut self, splits: Vec<Self::Split>, subtask_id: u32) -> Result<()> {
        if !splits.is_empty() {
            if self.owner != Some(subtask_id)
                || splits.as_slice() != std::slice::from_ref(&self.split)
            {
                return Err(RhError::new(ErrorCode::State, "unexpected socket split"));
            }
            self.owner = None;
        }
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Self::Checkpoint> {
        Ok(self.owner)
    }
}

struct Connection {
    task: JoinHandle<()>,
    records: mpsc::Receiver<Result<String>>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Cancel an idle read, connect or retry even if no more bytes arrive.
        self.task.abort();
    }
}

pub struct SocketTextReader {
    source: SocketTextSource,
    runtime: Option<Handle>,
    assigned: bool,
    no_more_splits: bool,
    connection: Option<Connection>,
}

impl SocketTextReader {
    fn connect_if_ready(&mut self) {
        if let Some(runtime) = &self.runtime {
            if self.assigned && self.connection.is_none() {
                let source = self.source.clone();
                let (sender, records) = mpsc::channel(32);
                let task = runtime.spawn(async move {
                    if let Err(error) = source.run(&sender).await {
                        let _ = sender.send(Err(error)).await;
                    }
                });
                self.connection = Some(Connection { task, records });
            }
        }
    }

    fn deliver(
        &mut self,
        record: Option<Result<String>>,
        output: &mut dyn ReaderOutput<String>,
    ) -> Result<InputStatus> {
        match record {
            Some(value) => {
                output.collect(value?, None)?;
                Ok(InputStatus::MoreAvailable)
            }
            None => {
                self.close()?;
                Ok(InputStatus::EndOfInput)
            }
        }
    }

    /// Wait for a record or EOF on an assigned socket without busy polling.
    pub async fn poll_next_async(
        &mut self,
        output: &mut impl ReaderOutput<String>,
    ) -> Result<InputStatus> {
        let Some(connection) = &mut self.connection else {
            return self.poll_next(output);
        };
        let record = connection.records.recv().await;
        self.deliver(record, output)
    }
}

impl SourceReader<String> for SocketTextReader {
    type Split = SocketSplit;

    fn start(&mut self) -> Result<()> {
        self.runtime = Some(
            Handle::try_current().map_err(|e| RhError::new(ErrorCode::Config, e.to_string()))?,
        );
        self.connect_if_ready();
        Ok(())
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<String>) -> Result<InputStatus> {
        let Some(connection) = &mut self.connection else {
            return Ok(if self.no_more_splits && !self.assigned {
                InputStatus::EndOfInput
            } else {
                InputStatus::NothingAvailable
            });
        };
        match connection.records.try_recv() {
            Ok(value) => self.deliver(Some(value), output),
            Err(TryRecvError::Empty) => Ok(InputStatus::NothingAvailable),
            Err(TryRecvError::Disconnected) => self.deliver(None, output),
        }
    }

    fn add_splits(&mut self, splits: Vec<Self::Split>) -> Result<()> {
        if splits.is_empty() {
            return Ok(());
        }
        if self.assigned
            || self.no_more_splits
            || splits.as_slice() != std::slice::from_ref(&self.source.split)
        {
            return Err(RhError::new(
                ErrorCode::State,
                "unexpected socket assignment",
            ));
        }
        self.assigned = true;
        self.connect_if_ready();
        Ok(())
    }

    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.no_more_splits = true;
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Vec<Self::Split>> {
        Ok(if self.assigned {
            vec![self.source.split.clone()]
        } else {
            Vec::new()
        })
    }

    fn close(&mut self) -> Result<()> {
        self.connection = None;
        self.runtime = None;
        self.assigned = false;
        self.no_more_splits = true;
        Ok(())
    }
}
