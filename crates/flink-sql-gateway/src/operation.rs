use crate::{engine, invalid, GatewayResult, RowData, Schema};
use flink_table_api::TableEnvironment;
use rh_common_error::{Result, RhError};
use serde::Serialize;
use tokio::sync::{watch, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OperationStatus {
    Initialized,
    Pending,
    Running,
    Finished,
    Canceled,
    Closed,
    Error,
}

impl OperationStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Finished | Self::Canceled | Self::Closed | Self::Error
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResultType {
    NotReady,
    Payload,
    Eos,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResultKind {
    Success,
    SuccessWithContent,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResultSet {
    pub result_type: ResultType,
    pub next_token: Option<u64>,
    pub schema: Schema,
    pub data: Vec<RowData>,
    pub is_query_result: bool,
    pub result_kind: ResultKind,
}

/// Only the most recent payload is replayable. A token is a page number, so
/// changing the fetch size between successive pages never skips any rows.
pub(crate) struct Cursor {
    schema: Schema,
    remaining: std::vec::IntoIter<RowData>,
    previous: Vec<RowData>,
    next: u64,
    query: bool,
    kind: ResultKind,
}

impl Cursor {
    pub fn new(schema: Schema, rows: Vec<RowData>, query: bool, kind: ResultKind) -> Self {
        Self {
            schema,
            remaining: rows.into_iter(),
            previous: Vec::new(),
            next: 0,
            query,
            kind,
        }
    }

    fn fetch(&mut self, token: u64, max_rows: usize) -> GatewayResult<ResultSet> {
        let eos = token == self.next && self.remaining.len() == 0;
        if token == self.next {
            if !eos {
                self.previous = self.remaining.by_ref().take(max_rows).collect();
                self.next += 1;
            }
        } else if self.next.checked_sub(1) != Some(token) {
            return Err(invalid(format!(
                "Invalid result token {token}, expected {}",
                self.next
            )));
        } else if max_rows < self.previous.len() {
            return Err(invalid("maxRows is smaller than the page being retried"));
        }
        Ok(ResultSet {
            result_type: if eos {
                ResultType::Eos
            } else {
                ResultType::Payload
            },
            next_token: (!eos).then_some(self.next),
            schema: self.schema.clone(),
            data: if eos {
                Vec::new()
            } else {
                self.previous.clone()
            },
            is_query_result: self.query,
            result_kind: self.kind,
        })
    }
}

pub(crate) struct Operation {
    status: watch::Sender<OperationStatus>,
    // Serialize terminal transitions with publication of catalog/table changes.
    result: Mutex<Option<Result<Cursor>>>,
}

impl Operation {
    pub fn new() -> Self {
        Self {
            status: watch::Sender::new(OperationStatus::Initialized),
            result: Mutex::new(None),
        }
    }

    pub fn enqueue(&self) {
        self.status.send_replace(OperationStatus::Pending);
    }

    pub fn status(&self) -> OperationStatus {
        *self.status.borrow()
    }

    pub async fn wait(&self) -> OperationStatus {
        self.status
            .subscribe()
            .wait_for(|s| s.is_terminal())
            .await
            .map(|status| *status)
            .expect("sender lives in self")
    }

    pub async fn run(&self, env: &TableEnvironment, sql: &str, changelog: bool) {
        {
            let _guard = self.result.lock().await;
            if self.status().is_terminal() {
                return;
            }
            self.status.send_replace(OperationStatus::Running);
        }
        // Planning and computing rows are side-effect free and can be dropped.
        let prepared = tokio::select! {
            _ = self.wait() => return,
            result = engine::prepare(env, sql, changelog) => result,
        };
        let mut guard = self.result.lock().await;
        if self.status().is_terminal() {
            return;
        }
        let result = match prepared {
            Ok(statement) => statement.commit(env).await,
            Err(err) => Err(err),
        };
        let status = if result.is_ok() {
            OperationStatus::Finished
        } else {
            OperationStatus::Error
        };
        *guard = Some(result);
        self.status.send_replace(status);
    }

    pub async fn cancel(&self) -> OperationStatus {
        let _guard = self.result.lock().await;
        if !self.status().is_terminal() {
            self.status.send_replace(OperationStatus::Canceled);
        }
        self.status()
    }

    pub async fn close(&self) {
        let mut guard = self.result.lock().await;
        *guard = None;
        self.status.send_replace(OperationStatus::Closed);
    }

    pub async fn fetch(&self, token: u64, max_rows: usize) -> GatewayResult<ResultSet> {
        if max_rows == 0 {
            return Err(invalid("maxRows must be positive"));
        }
        let mut guard = self.result.lock().await;
        match guard.as_mut() {
            Some(Ok(cursor)) => cursor.fetch(token, max_rows),
            Some(Err(err)) => Err(RhError::new(err.code(), err.message.clone()).into()),
            None if !self.status().is_terminal() && token == 0 => Ok(ResultSet {
                result_type: ResultType::NotReady,
                next_token: Some(0),
                schema: Schema::new(vec![]),
                data: Vec::new(),
                is_query_result: false,
                result_kind: ResultKind::Success,
            }),
            None => Err(invalid(format!(
                "Cannot fetch token {token} in state {:?}",
                self.status()
            ))),
        }
    }
}
