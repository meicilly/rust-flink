use crate::{
    invalid, state, ErrorCode, FieldValue, FlinkConnection, FlinkResultSet, Result, ResultKind,
    ResultPage, ResultType, RhError,
};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

/// A handle shared with the result set. Closing either owner invalidates both
/// views of the cursor. An in-flight fetch never holds the transition lock.
#[derive(Debug)]
pub(crate) struct Operation {
    connection: FlinkConnection,
    pub id: Uuid,
    transition: AsyncMutex<()>,
    closed: AtomicBool,
    canceled: AtomicBool,
}

impl Operation {
    fn new(connection: FlinkConnection, id: Uuid) -> Self {
        Self {
            connection,
            id,
            transition: AsyncMutex::new(()),
            closed: AtomicBool::new(false),
            canceled: AtomicBool::new(false),
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
            || self.canceled.load(Ordering::Acquire)
            || self.connection.is_closed()
    }

    pub fn ensure_open(&self) -> Result<()> {
        if self.canceled.load(Ordering::Acquire) {
            return Err(RhError::new(ErrorCode::Cancelled, "Statement was canceled"));
        }
        if self.is_closed() {
            return Err(state("Result set is closed"));
        }
        Ok(())
    }

    pub async fn close(&self) -> Result<()> {
        self.finish(false).await
    }

    async fn finish(&self, cancel: bool) -> Result<()> {
        let _guard = self.transition.lock().await;
        if self.closed.load(Ordering::Acquire) || self.connection.is_closed() {
            return Ok(());
        }
        let client = self.connection.client();
        let session = self.connection.session_handle();
        if cancel {
            client.cancel_operation(session, self.id).await?;
            self.canceled.store(true, Ordering::Release);
        }
        client.close_operation(session, self.id).await?;
        self.closed.store(true, Ordering::Release);
        Ok(())
    }

    pub async fn page(&self, token: u64, size: usize) -> Result<ResultPage> {
        let mut delay = Duration::from_millis(1);
        loop {
            self.ensure_open()?;
            // Fetch is also the gateway's diagnostic endpoint for ERROR. Polling
            // status alone would lose the SQL parser or execution error.
            let page = self
                .connection
                .client()
                .fetch_results(self.connection.session_handle(), self.id, token, size)
                .await;
            self.ensure_open()?;
            let page = page?;
            if page.result_type != ResultType::NotReady {
                return Ok(page);
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_millis(100));
        }
    }
}

#[derive(Debug, Clone)]
enum Outcome {
    Rows(FlinkResultSet),
    Count(i64),
}

#[derive(PartialEq, Eq)]
enum Mode {
    Any,
    Query,
    Update,
}

/// One active operation per statement. `cancel` and `close` can run while an
/// execution is awaiting its first page, including from another Tokio task.
#[derive(Debug)]
pub struct FlinkStatement {
    connection: FlinkConnection,
    closed: AtomicBool,
    executing: AsyncMutex<()>,
    active: AsyncMutex<Option<Arc<Operation>>>,
    current: Mutex<Option<Outcome>>,
    max_rows: AtomicUsize,
    fetch_size: AtomicUsize,
}

impl FlinkStatement {
    pub(crate) fn new(connection: FlinkConnection) -> Self {
        Self {
            connection,
            closed: AtomicBool::new(false),
            executing: AsyncMutex::new(()),
            active: AsyncMutex::new(None),
            current: Mutex::new(None),
            max_rows: AtomicUsize::new(0),
            fetch_size: AtomicUsize::new(0),
        }
    }

    pub(crate) fn ensure_open(&self) -> Result<()> {
        if self.is_closed() {
            return Err(state("Statement is closed"));
        }
        Ok(())
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire) || self.connection.is_closed()
    }

    pub fn get_max_rows(&self) -> usize {
        self.max_rows.load(Ordering::Relaxed)
    }

    /// Zero means unlimited. The limit applies across all pages.
    pub fn set_max_rows(&self, rows: usize) -> Result<()> {
        self.ensure_open()?;
        self.max_rows.store(rows, Ordering::Relaxed);
        Ok(())
    }

    pub fn get_fetch_size(&self) -> usize {
        self.fetch_size.load(Ordering::Relaxed)
    }

    /// Zero selects the gateway's default page size of 1000 rows.
    pub fn set_fetch_size(&self, rows: usize) -> Result<()> {
        self.ensure_open()?;
        self.fetch_size.store(rows, Ordering::Relaxed);
        Ok(())
    }

    pub fn get_result_set(&self) -> Result<FlinkResultSet> {
        self.ensure_open()?;
        match self.current.lock().unwrap().as_ref() {
            Some(Outcome::Rows(rows)) if !rows.is_closed() => Ok(rows.clone()),
            _ => Err(state("No open result set on this statement")),
        }
    }

    pub fn get_update_count(&self) -> Result<i64> {
        self.ensure_open()?;
        match self.current.lock().unwrap().as_ref() {
            Some(Outcome::Count(n)) => Ok(*n),
            Some(Outcome::Rows(_)) => Err(state("Update count is unavailable for a result set")),
            None => Ok(-1),
        }
    }

    pub async fn execute(&self, sql: &str) -> Result<bool> {
        Ok(matches!(self.run(sql, Mode::Any).await?, Outcome::Rows(_)))
    }

    pub async fn execute_query(&self, sql: &str) -> Result<FlinkResultSet> {
        match self.run(sql, Mode::Query).await? {
            Outcome::Rows(rows) => Ok(rows),
            Outcome::Count(_) => Err(invalid("Statement is not a query")),
        }
    }

    pub async fn execute_update(&self, sql: &str) -> Result<i64> {
        match self.run(sql, Mode::Update).await? {
            Outcome::Count(count) => Ok(count),
            Outcome::Rows(_) => Err(invalid("Statement produced a query result")),
        }
    }

    async fn run(&self, sql: &str, mode: Mode) -> Result<Outcome> {
        let _execution = self
            .executing
            .try_lock()
            .map_err(|_| state("Statement is already executing"))?;
        let limit = self.get_max_rows();
        let mut size = match self.get_fetch_size() {
            0 => 1000,
            size => size,
        };
        if limit != 0 {
            size = size.min(limit);
        }
        let operation = {
            // Serialize submission with cancel so it never misses the handle
            // between the POST and receipt of the operation UUID.
            let mut active = self.active.lock().await;
            self.ensure_open()?;
            if let Some(previous) = active.as_ref() {
                previous.close().await?;
            }
            *active = None;
            *self.current.lock().unwrap() = None;
            let id = self.connection.submit(sql).await?;
            let op = Arc::new(Operation::new(self.connection.clone(), id));
            *active = Some(op.clone());
            op
        };

        let first = operation.page(0, size).await;
        let mut active = self.active.lock().await;
        let outcome = operation.ensure_open().and_then(|()| {
            let page = first?;
            if mode == Mode::Query && !page.is_query_result {
                return Err(invalid("Statement is not a query"));
            }
            if mode == Mode::Update && page.is_query_result {
                return Err(invalid("Cannot execute a query as an update"));
            }
            if !page.is_query_result && page.result_kind == ResultKind::Success {
                return Ok(Outcome::Count(0));
            }
            if mode == Mode::Update {
                return match page.data.first().map(|row| row.fields.as_slice()) {
                    Some([FieldValue::BigInt(n)]) if *n >= 0 => Ok(Outcome::Count(*n)),
                    _ => Err(state("Gateway returned no affected-row count")),
                };
            }
            Ok(Outcome::Rows(FlinkResultSet::new(
                operation.clone(),
                page,
                size,
                limit,
            )))
        });

        if !matches!(outcome, Ok(Outcome::Rows(_))) {
            let closed = operation.close().await;
            if closed.is_ok() {
                *active = None;
            }
            if outcome.is_ok() {
                closed?;
            }
        }
        let outcome = outcome?;
        *self.current.lock().unwrap() = Some(outcome.clone());
        Ok(outcome)
    }

    pub async fn cancel(&self) -> Result<()> {
        let mut active = self.active.lock().await;
        self.ensure_open()?;
        if let Some(op) = active.as_ref() {
            op.finish(true).await?;
            *active = None;
            *self.current.lock().unwrap() = None;
        }
        Ok(())
    }

    pub async fn close(&self) -> Result<()> {
        let mut active = self.active.lock().await;
        if let Some(op) = active.as_ref() {
            op.close().await?;
        }
        *active = None;
        *self.current.lock().unwrap() = None;
        self.closed.store(true, Ordering::Release);
        Ok(())
    }
}
