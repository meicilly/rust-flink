use super::super::{
    local::LocalMetastore,
    metastore::{Change, Metastore},
};
use super::binary::{protocol, Fields, Message, Value, CALL, EXCEPTION, REPLY};
use super::{metadata, IGNORE, TIMEOUT};
use crate::Result;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

/// An isolated, loopback-only TCP metastore. Dropping the handle stops it.
/// Clients connected to the same endpoint share metadata across catalogs.
pub struct MockHiveMetastoreServer {
    addr: SocketAddr,
    stopped: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl MockHiveMetastoreServer {
    pub fn start() -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let addr = listener.local_addr()?;
        let store = Arc::new(LocalMetastore::open(None, "default")?);
        let stopped = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&stopped);
        let worker = thread::Builder::new()
            .name("mock-hive-metastore".into())
            .spawn(move || {
                let mut clients: Vec<JoinHandle<()>> = Vec::new();
                for connection in listener.incoming() {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    let Ok(stream) = connection else { continue };
                    clients.retain(|client| !client.is_finished());
                    let store = Arc::clone(&store);
                    let stop = Arc::clone(&stop);
                    clients.push(thread::spawn(move || {
                        // A malformed frame or a disconnected peer affects this stream only.
                        let _ = serve_connection(stream, &*store, &stop);
                    }));
                }
                for client in clients {
                    let _ = client.join();
                }
            })?;
        Ok(Self {
            addr,
            stopped,
            worker: Some(worker),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn uri(&self) -> String {
        format!("thrift://{}", self.addr)
    }
}

impl Drop for MockHiveMetastoreServer {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        // Wake accept without a polling loop.
        let _ = TcpStream::connect_timeout(&self.addr, TIMEOUT);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn serve_connection(stream: TcpStream, store: &dyn Metastore, stopped: &AtomicBool) -> Result<()> {
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    while !stopped.load(Ordering::Acquire) {
        let request = Message::read(&stream)?;
        if request.kind != CALL || stopped.load(Ordering::Acquire) {
            return Err(protocol("expected Thrift CALL"));
        }
        let (kind, fields) = match dispatch(store, &request.method, &request.fields) {
            Ok(result) => (REPLY, result),
            Err(e) => (
                EXCEPTION,
                Fields::default()
                    .with(1, Value::Text(e.message))
                    .with(2, Value::I32(6)),
            ),
        };
        Message {
            kind,
            method: request.method,
            seq: request.seq,
            fields,
        }
        .write(&stream)?;
    }
    Ok(())
}

fn lookup(value: Option<Value>, missing: i16) -> Fields {
    match value {
        Some(v) => Fields::default().with(0, v),
        None => Fields::default().with(
            missing,
            Value::Struct(Fields::default().with(1, "object does not exist")),
        ),
    }
}

fn dispatch(store: &dyn Metastore, method: &str, args: &Fields) -> Result<Fields> {
    let ignore = args.flag(IGNORE, false)?;
    let result = Fields::default();
    let value = match method {
        "create_database" => {
            let db = args.object(1)?;
            store.change_database(
                db.text(1)?,
                Change::Create(metadata::read_database(db)?),
                ignore,
                false,
            )?;
            return Ok(result);
        }
        "get_database" => {
            let db = args.text(1)?;
            return Ok(lookup(
                store
                    .get_database(db)?
                    .map(|data| metadata::database(db, &data)),
                1,
            ));
        }
        "alter_database" => {
            let data = metadata::read_database(args.object(2)?)?;
            store.change_database(args.text(1)?, Change::Alter(data), ignore, false)?;
            return Ok(result);
        }
        "drop_database" => {
            store.change_database(args.text(1)?, Change::Drop, ignore, args.flag(3, false)?)?;
            return Ok(result);
        }
        "get_all_databases" => Value::Strings(store.list_databases()?),
        "create_table" => {
            let table = args.object(1)?;
            store.change_table(
                table.text(2)?,
                table.text(1)?,
                Change::Create(metadata::read_table(table)?),
                ignore,
            )?;
            return Ok(result);
        }
        "get_table" => {
            let (db, table) = (args.text(1)?, args.text(2)?);
            let data = store
                .get_table(db, table)?
                .map(|def| metadata::table(db, table, &def))
                .transpose()?;
            return Ok(lookup(data, 2));
        }
        "alter_table" => {
            let data = metadata::read_table(args.object(3)?)?;
            store.change_table(args.text(1)?, args.text(2)?, Change::Alter(data), ignore)?;
            return Ok(result);
        }
        "drop_table" => {
            store.change_table(args.text(1)?, args.text(2)?, Change::Drop, ignore)?;
            return Ok(result);
        }
        "get_all_tables" => Value::Strings(store.list_tables(args.text(1)?)?),
        "add_partition" => {
            let fields = args.object(1)?;
            let (db, table) = (fields.text(2)?, fields.text(3)?);
            let part = metadata::read_partition(fields)?;
            let data = metadata::partition(db, table, &part.values, &part.metadata);
            store.change_partition(
                db,
                table,
                part.values,
                Change::Create(part.metadata),
                ignore,
            )?;
            Value::Struct(data)
        }
        "get_partition" => {
            let (db, table, values) = (args.text(1)?, args.text(2)?, args.strings(3)?);
            let part = store
                .get_partition(db, table, values)?
                .map(|p| Value::Struct(metadata::partition(db, table, values, &p)));
            return Ok(lookup(part, 2));
        }
        "alter_partition" => {
            let part = metadata::read_partition(args.object(3)?)?;
            store.change_partition(
                args.text(1)?,
                args.text(2)?,
                part.values,
                Change::Alter(part.metadata),
                ignore,
            )?;
            return Ok(result);
        }
        "drop_partition" => {
            store.change_partition(
                args.text(1)?,
                args.text(2)?,
                args.strings(3)?.to_vec(),
                Change::Drop,
                ignore,
            )?;
            Value::Bool(true)
        }
        "list_partitions" | "get_partitions" => {
            let (db, table) = (args.text(1)?, args.text(2)?);
            let max = match args.get(3) {
                None | Some(Value::I16(-1)) => usize::MAX,
                Some(Value::I16(n)) if *n >= 0 => *n as usize,
                _ => return Err(protocol("invalid maximum partition count")),
            };
            Value::Structs(
                store
                    .list_partitions(db, table)?
                    .into_iter()
                    .take(max)
                    .map(|p| metadata::partition(db, table, &p.values, &p.metadata))
                    .collect(),
            )
        }
        _ => {
            return Err(protocol(format!(
                "unknown Hive metastore method '{method}'"
            )))
        }
    };
    Ok(result.with(0, value))
}
