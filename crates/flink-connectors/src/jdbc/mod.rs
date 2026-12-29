mod jdbc_dynamic_table_factory;
mod jdbc_row_data_lookup_function;
mod jdbc_sink;
mod jdbc_source;
pub mod pg_wire;
#[cfg(test)]
mod real_pg_tests;

use crate::common::{invalid, project};
use flink_table_common::{RowData, RowKind};
pub use jdbc_dynamic_table_factory::*;
pub use jdbc_row_data_lookup_function::*;
pub use jdbc_sink::*;
pub use jdbc_source::*;
pub use pg_wire::{PgColumn, PgConfig, PgQueryResult, PgWireClient};
use rh_common_error::Result;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

#[derive(Clone)]
pub struct JdbcConnectionPool(Arc<Pool>);
struct Pool {
    max: usize,
    active: AtomicUsize,
    tables: Mutex<BTreeMap<String, Vec<RowData>>>,
    postgres: Option<PostgresPool>,
}

struct PostgresPool {
    config: PgConfig,
    idle: Mutex<Vec<PgWireClient>>,
}

impl JdbcConnectionPool {
    pub fn new(max: usize) -> Result<Self> {
        Self::create(max, None)
    }

    pub fn connect_postgres(
        max: usize,
        addr: impl Into<String>,
        user: impl Into<String>,
        database: impl Into<String>,
    ) -> Result<Self> {
        Self::connect_postgres_with_config(max, PgConfig::new(addr, user, database))
    }

    pub fn connect_postgres_with_config(max: usize, config: PgConfig) -> Result<Self> {
        Self::create(max, Some(config))
    }

    fn create(max: usize, config: Option<PgConfig>) -> Result<Self> {
        if max == 0 {
            return Err(invalid("pool size must be positive"));
        }
        // Validate credentials now. Open additional sessions only on demand.
        let postgres = match config {
            Some(config) => Some(PostgresPool {
                idle: Mutex::new(vec![PgWireClient::connect(&config)?]),
                config,
            }),
            None => None,
        };
        Ok(Self(Arc::new(Pool {
            max,
            active: AtomicUsize::new(0),
            tables: Mutex::default(),
            postgres,
        })))
    }

    /// Run SQL on one checkout and concatenate the rows from all statements.
    pub fn execute_sql(&self, sql: &str) -> Result<Vec<RowData>> {
        self.acquire()?.execute_sql(sql)
    }

    pub fn active_connections(&self) -> usize {
        self.0.active.load(Ordering::Acquire)
    }
    pub fn acquire(&self) -> Result<JdbcConnection> {
        self.0
            .active
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.0.max).then(|| n + 1)
            })
            .map_err(|_| invalid("connection pool exhausted"))?;
        // Construct the guard before connecting so a failed handshake also
        // releases the slot. Never hold the idle lock across network I/O.
        let mut connection = JdbcConnection {
            pool: self.clone(),
            pending: None,
            postgres: None,
        };
        if let Some(pg) = &self.0.postgres {
            let idle = pg.idle.lock().unwrap().pop();
            let client = match idle {
                Some(client) => client,
                None => PgWireClient::connect(&pg.config)?,
            };
            connection.postgres = Some(Mutex::new(client));
        }
        Ok(connection)
    }
}
struct Mutation {
    table: String,
    row: RowData,
    keys: Vec<usize>,
}
impl Mutation {
    fn apply(self, rows: &mut Vec<RowData>) {
        let mut row = self.row;
        if !self.keys.is_empty() {
            let pos = rows
                .iter()
                .position(|old| self.keys.iter().all(|&k| old.get(k) == row.get(k)));
            if row.kind == RowKind::Delete {
                if let Some(i) = pos {
                    rows.remove(i);
                }
                return;
            }
            row.kind = RowKind::Insert;
            if let Some(i) = pos {
                rows[i] = row;
                return;
            }
        }
        rows.push(row);
    }
}
pub struct JdbcConnection {
    pool: JdbcConnectionPool,
    pending: Option<Vec<Mutation>>,
    postgres: Option<Mutex<PgWireClient>>,
}
impl Drop for JdbcConnection {
    fn drop(&mut self) {
        if let (Some(pg), Some(client)) = (&self.pool.0.postgres, self.postgres.take()) {
            // Closing a busy or failed session also rolls back any open transaction.
            if let Ok(client) = client.into_inner() {
                if client.transaction_status() == Some(b'I') {
                    pg.idle.lock().unwrap().push(client);
                }
            }
        }
        self.pool.0.active.fetch_sub(1, Ordering::Release);
    }
}
impl JdbcConnection {
    pub fn begin(&mut self) -> Result<()> {
        if let Some(pg) = &mut self.postgres {
            let client = pg.get_mut().unwrap();
            if matches!(client.transaction_status(), Some(b'T' | b'E')) {
                return Err(invalid("transaction active"));
            }
            client.simple_query("BEGIN")?;
            return Ok(());
        }
        if self.pending.is_some() {
            return Err(invalid("transaction active"));
        }
        self.pending = Some(vec![]);
        Ok(())
    }
    pub fn write(&mut self, table: &str, row: &RowData, keys: &[usize]) -> Result<()> {
        if row.kind == RowKind::UpdateBefore
            || (keys.is_empty() && row.kind != RowKind::Insert)
            || keys.iter().any(|&i| row.get(i).is_none_or(|v| v.is_null()))
        {
            return Err(invalid("invalid JDBC mutation or primary key"));
        }
        if let Some(pg) = &mut self.postgres {
            return write_postgres(pg.get_mut().unwrap(), table, row, keys);
        }
        let m = Mutation {
            table: table.into(),
            row: row.clone(),
            keys: keys.to_vec(),
        };
        if let Some(p) = self.pending.as_mut() {
            p.push(m)
        } else {
            m.apply(
                self.pool
                    .0
                    .tables
                    .lock()
                    .unwrap()
                    .entry(table.into())
                    .or_default(),
            )
        }
        Ok(())
    }
    pub fn commit(&mut self) -> Result<()> {
        if let Some(pg) = &mut self.postgres {
            let client = pg.get_mut().unwrap();
            if client.transaction_status() == Some(b'I') {
                return Err(invalid("no transaction"));
            }
            let results = client.simple_query("COMMIT")?;
            if results.first().is_none_or(|r| r.command_tag != "COMMIT") {
                return Err(invalid("PostgreSQL rolled back the failed transaction"));
            }
            return Ok(());
        }
        let pending = self
            .pending
            .take()
            .ok_or_else(|| invalid("no transaction"))?;
        let mut tables = self.pool.0.tables.lock().unwrap();
        for m in pending {
            let rows = tables.entry(m.table.clone()).or_default();
            m.apply(rows)
        }
        Ok(())
    }
    pub fn rollback(&mut self) -> Result<()> {
        if let Some(pg) = &mut self.postgres {
            let client = pg.get_mut().unwrap();
            if client.transaction_status() == Some(b'I') {
                return Err(invalid("no transaction"));
            }
            client.simple_query("ROLLBACK")?;
            return Ok(());
        }
        self.pending
            .take()
            .ok_or_else(|| invalid("no transaction"))?;
        Ok(())
    }
    /// Execute SQL on this connection, including any current transaction.
    pub fn execute_sql(&self, sql: &str) -> Result<Vec<RowData>> {
        let pg = self
            .postgres
            .as_ref()
            .ok_or_else(|| invalid("SQL requires a PostgreSQL pool"))?;
        let results = pg.lock().unwrap().simple_query(sql)?;
        Ok(results.into_iter().flat_map(|r| r.rows).collect())
    }

    /// Convenience API for callers expecting an infallible in-memory read.
    /// Panics on a database error. Use [Self::try_query] for fallible scans.
    pub fn query(&self, table: &str) -> Vec<RowData> {
        self.try_query(table).expect("JDBC query failed")
    }

    pub fn try_query(&self, table: &str) -> Result<Vec<RowData>> {
        if self.postgres.is_some() {
            return self.execute_sql(&format!("SELECT * FROM {} ORDER BY 1", quote_table(table)?));
        }
        let mut rows = self
            .pool
            .0
            .tables
            .lock()
            .unwrap()
            .get(table)
            .cloned()
            .unwrap_or_default();
        for m in self.pending.iter().flatten().filter(|m| m.table == table) {
            Mutation {
                table: m.table.clone(),
                row: m.row.clone(),
                keys: m.keys.clone(),
            }
            .apply(&mut rows)
        }
        Ok(rows)
    }
}

fn quote_identifier(name: &str) -> Result<String> {
    if name.is_empty() || name.contains('\0') {
        return Err(invalid("invalid PostgreSQL identifier"));
    }
    Ok(format!("\"{}\"", name.replace('"', "\"\"")))
}

fn quote_table(table: &str) -> Result<String> {
    Ok(table
        .split('.')
        .map(quote_identifier)
        .collect::<Result<Vec<_>>>()?
        .join("."))
}

fn write_postgres(
    client: &mut PgWireClient,
    table: &str,
    row: &RowData,
    keys: &[usize],
) -> Result<()> {
    let table = quote_table(table)?;
    let metadata = client.simple_query(&format!("SELECT * FROM {table} WHERE 1=0"))?;
    let columns = &metadata
        .first()
        .ok_or_else(|| invalid("missing PostgreSQL table metadata"))?
        .columns;
    let names = columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?;
    if keys.iter().any(|&k| k >= names.len()) {
        return Err(invalid("invalid PostgreSQL key column"));
    }
    if row.kind == RowKind::Delete {
        let conditions = keys
            .iter()
            .map(|&k| {
                Ok(format!(
                    "{} = {}",
                    names[k],
                    pg_wire::sql_literal(&row.fields[k])?
                ))
            })
            .collect::<Result<Vec<_>>>()?
            .join(" AND ");
        client.simple_query(&format!("DELETE FROM {table} WHERE {conditions}"))?;
        return Ok(());
    }
    if names.len() != row.arity() || names.is_empty() {
        return Err(invalid("JDBC row width does not match PostgreSQL table"));
    }
    let values = row
        .fields
        .iter()
        .map(pg_wire::sql_literal)
        .collect::<Result<Vec<_>>>()?;
    let mut sql = format!(
        "INSERT INTO {table} ({}) VALUES ({})",
        names.join(", "),
        values.join(", ")
    );
    if !keys.is_empty() {
        let key_names = keys.iter().map(|&k| names[k].as_str()).collect::<Vec<_>>();
        sql.push_str(&format!(" ON CONFLICT ({}) DO ", key_names.join(", ")));
        let updates = names
            .iter()
            .enumerate()
            .filter(|(i, _)| !keys.contains(i))
            .map(|(_, name)| format!("{name} = EXCLUDED.{name}"))
            .collect::<Vec<_>>();
        if updates.is_empty() {
            sql.push_str("NOTHING");
        } else {
            sql.push_str("UPDATE SET ");
            sql.push_str(&updates.join(", "));
        }
    }
    client.simple_query(&sql)?;
    Ok(())
}
