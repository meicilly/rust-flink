use super::*;
use crate::{CommitRequest, Committer, Sink, SinkWriter};
use flink_table_common::{ChangelogMode, DynamicTableSink};

#[derive(Clone)]
pub struct JdbcSink {
    pool: JdbcConnectionPool,
    table: String,
    keys: Vec<usize>,
    batch: usize,
    pub(super) retries: usize,
}
impl JdbcSink {
    pub fn new(
        pool: JdbcConnectionPool,
        table: impl Into<String>,
        keys: Vec<usize>,
        batch: usize,
    ) -> Self {
        Self {
            pool,
            table: table.into(),
            keys,
            batch: if batch == 0 { usize::MAX } else { batch },
            retries: 3,
        }
    }
    fn connection(&self) -> Result<JdbcConnection> {
        for _ in 0..self.retries {
            if let Ok(c) = self.pool.acquire() {
                return Ok(c);
            }
            std::thread::yield_now()
        }
        self.pool.acquire()
    }
}
impl DynamicTableSink for JdbcSink {
    fn as_summary_string(&self) -> String {
        "jdbc".into()
    }
    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        if self.keys.is_empty() {
            ChangelogMode::insert_only()
        } else {
            ChangelogMode::upsert()
        }
    }
    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        let mut conn = self.connection()?;
        for batch in rows.chunks(self.batch) {
            conn.begin()?;
            for r in batch {
                conn.write(&self.table, r, &self.keys)?
            }
            conn.commit()?
        }
        Ok(rows.len() as u64)
    }
}

impl Sink<RowData> for JdbcSink {
    type Committable = ();
    type Writer = JdbcSinkWriter;
    type Committer = JdbcCommitter;

    fn create_writer(&self) -> Result<JdbcSinkWriter> {
        Ok(JdbcSinkWriter {
            sink: self.clone(),
            transaction: None,
            count: 0,
            closed: false,
        })
    }

    fn create_committer(&self) -> Result<Option<JdbcCommitter>> {
        Ok(None)
    }
}

/// JDBC commits each batch on its writer's connection, with no second phase.
pub enum JdbcCommitter {}

impl Committer<()> for JdbcCommitter {
    fn commit(&mut self, _: &mut [CommitRequest<()>]) -> Result<()> {
        match *self {}
    }
}

pub struct JdbcSinkWriter {
    sink: JdbcSink,
    transaction: Option<JdbcConnection>,
    count: usize,
    closed: bool,
}

impl SinkWriter<RowData> for JdbcSinkWriter {
    type Committable = ();

    fn write(&mut self, row: &RowData, _: Option<i64>) -> Result<()> {
        if self.closed {
            return Err(invalid("JDBC writer closed"));
        }
        if self.transaction.is_none() {
            let mut conn = self.sink.connection()?;
            conn.begin()?;
            self.transaction = Some(conn);
        }
        let conn = self.transaction.as_mut().unwrap();
        if let Err(error) = conn.write(&self.sink.table, row, &self.sink.keys) {
            let _ = conn.rollback();
            self.transaction = None;
            self.count = 0;
            return Err(error);
        }
        self.count += 1;
        if self.count == self.sink.batch {
            self.flush(false)?;
        }
        Ok(())
    }

    fn flush(&mut self, _: bool) -> Result<()> {
        if let Some(mut conn) = self.transaction.take() {
            self.count = 0;
            conn.commit()?;
        }
        Ok(())
    }

    fn prepare_commit(&mut self) -> Result<Vec<()>> {
        self.flush(false)?;
        Ok(Vec::new())
    }

    fn close(&mut self) -> Result<()> {
        self.closed = true;
        self.flush(true)
    }
}
