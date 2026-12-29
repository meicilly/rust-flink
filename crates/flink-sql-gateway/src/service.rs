use crate::{
    engine, invalid, operation::Operation, Configuration, GatewayError, GatewayResult,
    OperationHandle, OperationStatus, ResultSet, RowData, SessionEnvironment, SessionHandle,
};
use flink_table_api::{
    ChangelogMode, ConfigOption, DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSink,
    DynamicTableSinkFactory, DynamicTableSource, DynamicTableSourceFactory, Factory,
    ObjectIdentifier, TableEnvironment,
};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};
use tokio::{
    sync::{mpsc, oneshot, RwLock},
    task::JoinHandle,
};
use uuid::Uuid;

const RESULT_MODE: &str = "sql-client.execution.result-mode";

type MemoryRows = Arc<Mutex<BTreeMap<ObjectIdentifier, Vec<RowData>>>>;

#[derive(Default)]
struct MemoryFactory {
    rows: MemoryRows,
}

impl MemoryFactory {
    fn open(&self, context: &DynamicTableFactoryContext) -> MemoryTable {
        MemoryTable {
            id: context.object_identifier().clone(),
            rows: self.rows.clone(),
        }
    }
}

impl Factory for MemoryFactory {
    fn factory_identifier(&self) -> &str {
        "memory"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        Vec::new()
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        Vec::new()
    }
}

impl DynamicTableFactory for MemoryFactory {}

impl DynamicTableSourceFactory for MemoryFactory {
    fn create_dynamic_table_source(
        &self,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        Ok(Box::new(self.open(context)))
    }
}

impl DynamicTableSinkFactory for MemoryFactory {
    fn create_dynamic_table_sink(
        &self,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        Ok(Box::new(self.open(context)))
    }
}

struct MemoryTable {
    id: ObjectIdentifier,
    rows: MemoryRows,
}

impl DynamicTableSource for MemoryTable {
    fn as_summary_string(&self) -> String {
        "memory source".into()
    }

    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::all()
    }

    fn scan_rows(&self) -> Result<Vec<RowData>> {
        Ok(self.rows.lock().get(&self.id).cloned().unwrap_or_default())
    }
}

impl DynamicTableSink for MemoryTable {
    fn as_summary_string(&self) -> String {
        "memory sink".into()
    }

    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        ChangelogMode::all()
    }

    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        self.rows
            .lock()
            .entry(self.id.clone())
            .or_default()
            .extend_from_slice(rows);
        Ok(rows.len() as u64)
    }
}

enum Command {
    Statement {
        operation: Arc<Operation>,
        sql: String,
        changelog: bool,
    },
    Insert {
        name: String,
        rows: Vec<RowData>,
        reply: oneshot::Sender<Result<usize>>,
    },
}

struct Session {
    environment: SessionEnvironment,
    operations: HashMap<OperationHandle, Arc<Operation>>,
    queue: mpsc::Sender<Command>,
    worker: JoinHandle<()>,
}

impl Session {
    fn new(environment: SessionEnvironment) -> Result<Self> {
        let env = TableEnvironment::new();
        let mut registry = env.factory_registry();
        flink_formats::register_builtin_format_factories(&mut registry)?;
        flink_connectors::register_builtin_connector_factories(&mut registry)?;

        let memory = Arc::new(MemoryFactory::default());
        env.register_table_source_factory(memory.clone())?;
        env.register_table_sink_factory(memory)?;

        let (queue, mut receiver) = mpsc::channel(128);
        // The actor exclusively owns this session's catalog and storage. A
        // subsequent statement sees all preceding successful writes in order.
        let worker = tokio::spawn(async move {
            while let Some(command) = receiver.recv().await {
                match command {
                    Command::Statement {
                        operation,
                        sql,
                        changelog,
                    } => {
                        operation.run(&env, &sql, changelog).await;
                    }
                    Command::Insert { name, rows, reply } => {
                        let _ = reply.send(engine::insert_rows(&env, &name, rows).await);
                    }
                }
            }
        });
        Ok(Self {
            environment,
            operations: HashMap::new(),
            queue,
            worker,
        })
    }

    fn submit(&self, command: Command) -> GatewayResult<()> {
        self.queue.try_send(command).map_err(|err| {
            let code = match err {
                mpsc::error::TrySendError::Full(_) => ErrorCode::Backpressure,
                mpsc::error::TrySendError::Closed(_) => ErrorCode::Internal,
            };
            RhError::new(code, format!("Cannot submit statement: {err}")).into()
        })
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

fn no_session(handle: SessionHandle) -> GatewayError {
    GatewayError::NotFound(format!("Unknown session {handle}"))
}

fn no_operation(handle: OperationHandle) -> GatewayError {
    GatewayError::NotFound(format!("Unknown operation {handle}"))
}

/// Clones share the same registry. A handle is only valid in its owning session.
#[derive(Clone, Default)]
pub struct SqlGatewayService {
    sessions: Arc<RwLock<HashMap<SessionHandle, Session>>>,
}

impl SqlGatewayService {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn open_session(
        &self,
        environment: SessionEnvironment,
    ) -> GatewayResult<SessionHandle> {
        let handle = SessionHandle(Uuid::new_v4());
        let session = Session::new(environment)?;
        self.sessions.write().await.insert(handle, session);
        Ok(handle)
    }

    pub async fn close_session(&self, handle: SessionHandle) -> GatewayResult<()> {
        let mut session = self
            .sessions
            .write()
            .await
            .remove(&handle)
            .ok_or_else(|| no_session(handle))?;
        session.worker.abort();
        let _ = (&mut session.worker).await;
        for operation in session.operations.values() {
            operation.close().await;
        }
        Ok(())
    }

    pub async fn get_session_config(&self, handle: SessionHandle) -> GatewayResult<Configuration> {
        let sessions = self.sessions.read().await;
        let session = sessions.get(&handle).ok_or_else(|| no_session(handle))?;
        Ok(session.environment.properties.clone())
    }

    /// Merge properties for future submissions. A statement's own options
    /// override session defaults for that operation only.
    pub async fn configure_session(
        &self,
        handle: SessionHandle,
        properties: Configuration,
    ) -> GatewayResult<()> {
        let mut sessions = self.sessions.write().await;
        let session = sessions
            .get_mut(&handle)
            .ok_or_else(|| no_session(handle))?;
        session.environment.properties.extend(properties);
        Ok(())
    }

    /// Submit a single statement. SQL diagnostics are reported through the
    /// ERROR operation and returned by fetch_results.
    pub async fn execute_statement(
        &self,
        handle: SessionHandle,
        sql: impl Into<String>,
        execution_config: Configuration,
    ) -> GatewayResult<OperationHandle> {
        let mut sessions = self.sessions.write().await;
        let session = sessions
            .get_mut(&handle)
            .ok_or_else(|| no_session(handle))?;
        let sql = sql.into();
        if sql.trim().is_empty() {
            return Err(invalid("Missing SQL statement"));
        }
        let changelog = execution_config
            .get(RESULT_MODE)
            .or_else(|| session.environment.properties.get(RESULT_MODE))
            .is_some_and(|mode| mode.eq_ignore_ascii_case("changelog"));
        let id = OperationHandle(Uuid::new_v4());
        let operation = Arc::new(Operation::new());
        operation.enqueue();
        session.submit(Command::Statement {
            operation: operation.clone(),
            sql,
            changelog,
        })?;
        session.operations.insert(id, operation);
        Ok(id)
    }

    /// Append a validated batch, including event timestamps or source retractions.
    pub async fn insert_table_rows(
        &self,
        handle: SessionHandle,
        name: impl Into<String>,
        rows: Vec<RowData>,
    ) -> GatewayResult<usize> {
        let (reply, result) = oneshot::channel();
        {
            let sessions = self.sessions.read().await;
            let session = sessions.get(&handle).ok_or_else(|| no_session(handle))?;
            session.submit(Command::Insert {
                name: name.into(),
                rows,
                reply,
            })?;
        }
        Ok(result.await.map_err(|_| no_session(handle))??)
    }

    async fn operation(
        &self,
        handle: SessionHandle,
        id: OperationHandle,
    ) -> GatewayResult<Arc<Operation>> {
        let sessions = self.sessions.read().await;
        let session = sessions.get(&handle).ok_or_else(|| no_session(handle))?;
        session
            .operations
            .get(&id)
            .cloned()
            .ok_or_else(|| no_operation(id))
    }

    pub async fn get_operation_status(
        &self,
        handle: SessionHandle,
        id: OperationHandle,
    ) -> GatewayResult<OperationStatus> {
        Ok(self.operation(handle, id).await?.status())
    }

    pub async fn wait_operation(
        &self,
        handle: SessionHandle,
        id: OperationHandle,
    ) -> GatewayResult<OperationStatus> {
        Ok(self.operation(handle, id).await?.wait().await)
    }

    pub async fn fetch_results(
        &self,
        handle: SessionHandle,
        id: OperationHandle,
        token: u64,
        max_rows: usize,
    ) -> GatewayResult<ResultSet> {
        self.operation(handle, id)
            .await?
            .fetch(token, max_rows)
            .await
    }

    /// Retrying a cancellation after completion leaves the terminal state intact.
    pub async fn cancel_operation(
        &self,
        handle: SessionHandle,
        id: OperationHandle,
    ) -> GatewayResult<OperationStatus> {
        Ok(self.operation(handle, id).await?.cancel().await)
    }

    /// Closing releases the cursor and unregisters the handle.
    pub async fn close_operation(
        &self,
        handle: SessionHandle,
        id: OperationHandle,
    ) -> GatewayResult<OperationStatus> {
        let operation = {
            let mut sessions = self.sessions.write().await;
            let session = sessions
                .get_mut(&handle)
                .ok_or_else(|| no_session(handle))?;
            session
                .operations
                .remove(&id)
                .ok_or_else(|| no_operation(id))?
        };
        operation.close().await;
        Ok(OperationStatus::Closed)
    }
}
