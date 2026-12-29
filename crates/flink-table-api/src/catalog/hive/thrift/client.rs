use super::super::{
    metastore::{Change, Metastore, Partition},
    HiveDatabase, HivePartition,
};
use super::binary::{protocol, Fields, Message, Value, CALL, EXCEPTION, REPLY};
use super::{metadata, table_args, IGNORE, TIMEOUT};
use crate::{invalid, CatalogTable, Result, RhError};
use rh_common_error::ErrorCode;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicI32, Ordering};

pub(in super::super) struct Client {
    addresses: Vec<SocketAddr>,
    sequence: AtomicI32,
}

impl Client {
    pub fn new(uris: &str) -> Result<Self> {
        let mut addresses = Vec::new();
        for uri in uris.split(',').map(str::trim) {
            let bad_uri = || invalid(format!("expected thrift://host:port, got '{uri}'"));
            let address = uri.strip_prefix("thrift://").ok_or_else(bad_uri)?;
            let (host, port) = address.rsplit_once(':').ok_or_else(bad_uri)?;
            if host.is_empty()
                || host.contains(['/', '@', '?', '#'])
                || host.contains(char::is_whitespace)
                || !port.parse::<u16>().is_ok_and(|n| n != 0)
            {
                return Err(bad_uri());
            }
            addresses.extend(address.to_socket_addrs()?);
        }
        if addresses.is_empty() {
            return Err(invalid("no addresses resolved for metastore-uris"));
        }
        Ok(Self {
            addresses,
            sequence: AtomicI32::new(1),
        })
    }

    fn connect(&self) -> Result<TcpStream> {
        // Fail over only before sending. A lost reply to a mutation does
        // not establish that the operation failed on the original server.
        let mut last_error = String::new();
        for addr in &self.addresses {
            match TcpStream::connect_timeout(addr, TIMEOUT) {
                Ok(stream) => {
                    stream.set_read_timeout(Some(TIMEOUT))?;
                    stream.set_write_timeout(Some(TIMEOUT))?;
                    return Ok(stream);
                }
                Err(error) => {
                    last_error = format!("cannot connect to Hive metastore {addr}: {error}")
                }
            }
        }
        Err(RhError::new(ErrorCode::Network, last_error))
    }

    fn call(&self, method: &str, fields: Fields) -> Result<Fields> {
        let stream = self.connect()?;
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        Message {
            kind: CALL,
            method: method.into(),
            seq,
            fields,
        }
        .write(&stream)?;
        let reply = Message::read(&stream)?;
        if reply.method != method || reply.seq != seq {
            return Err(protocol(format!(
                "mismatched Thrift response for '{method}'"
            )));
        }
        match reply.kind {
            REPLY => {
                if let Some((field, message)) = reply.fields.result_exception()? {
                    // The only declared exceptions mapped to None are
                    // NoSuchObjectException on the three point lookups.
                    if !matches!(
                        (method, field),
                        ("get_database", 1) | ("get_table" | "get_partition", 2)
                    ) {
                        return Err(protocol(format!("{method}: {message}")));
                    }
                }
                Ok(reply.fields)
            }
            EXCEPTION => Err(protocol(format!("{method}: {}", reply.fields.text(1)?))),
            _ => Err(protocol("expected Thrift REPLY or EXCEPTION")),
        }
    }

    fn lookup<T>(
        &self,
        method: &str,
        fields: Fields,
        decode: fn(&Fields) -> Result<T>,
    ) -> Result<Option<T>> {
        let reply = self.call(method, fields)?;
        if reply.result_exception()?.is_some() {
            return Ok(None);
        }
        decode(reply.object(0)?).map(Some)
    }

    fn change(&self, method: &str, args: Fields, ignore: bool) -> Result<()> {
        let result = self.call(method, args.with(IGNORE, Value::Bool(ignore)))?;
        match method {
            "add_partition" => {
                metadata::read_partition(result.object(0)?)?;
            }
            "drop_partition" => {
                if !result.flag(0, false)? {
                    return Err(protocol("drop_partition failed"));
                }
            }
            _ if result.get(0).is_some() => {
                return Err(protocol("unexpected non-void Thrift result"))
            }
            _ => {}
        }
        Ok(())
    }
}

impl Metastore for Client {
    fn change_database(
        &self,
        db: &str,
        change: Change<HiveDatabase>,
        ignore: bool,
        cascade: bool,
    ) -> Result<()> {
        let args = Fields::default();
        let (method, args) = match change {
            Change::Create(data) => (
                "create_database",
                args.with(1, metadata::database(db, &data)),
            ),
            Change::Alter(data) => (
                "alter_database",
                args.with(1, db).with(2, metadata::database(db, &data)),
            ),
            Change::Drop => (
                "drop_database",
                args.with(1, db)
                    .with(2, Value::Bool(false))
                    .with(3, Value::Bool(cascade)),
            ),
        };
        self.change(method, args, ignore)
    }

    fn get_database(&self, db: &str) -> Result<Option<HiveDatabase>> {
        self.lookup(
            "get_database",
            Fields::default().with(1, db),
            metadata::read_database,
        )
    }

    fn list_databases(&self) -> Result<Vec<String>> {
        Ok(self
            .call("get_all_databases", Fields::default())?
            .strings(0)?
            .to_vec())
    }

    fn change_table(
        &self,
        db: &str,
        table: &str,
        change: Change<CatalogTable>,
        ignore: bool,
    ) -> Result<()> {
        let (method, args) = match change {
            Change::Create(def) => (
                "create_table",
                Fields::default().with(1, metadata::table(db, table, &def)?),
            ),
            Change::Alter(def) => (
                "alter_table",
                table_args(db, table).with(3, metadata::table(db, table, &def)?),
            ),
            Change::Drop => (
                "drop_table",
                table_args(db, table).with(3, Value::Bool(false)),
            ),
        };
        self.change(method, args, ignore)
    }

    fn get_table(&self, db: &str, table: &str) -> Result<Option<CatalogTable>> {
        self.lookup("get_table", table_args(db, table), metadata::read_table)
    }

    fn list_tables(&self, db: &str) -> Result<Vec<String>> {
        Ok(self
            .call("get_all_tables", Fields::default().with(1, db))?
            .strings(0)?
            .to_vec())
    }

    fn change_partition(
        &self,
        db: &str,
        table: &str,
        values: Vec<String>,
        change: Change<HivePartition>,
        ignore: bool,
    ) -> Result<()> {
        let part = |part| Value::Struct(metadata::partition(db, table, &values, part));
        let (method, args) = match change {
            Change::Create(data) => ("add_partition", Fields::default().with(1, part(&data))),
            Change::Alter(data) => (
                "alter_partition",
                table_args(db, table).with(3, part(&data)),
            ),
            Change::Drop => (
                "drop_partition",
                table_args(db, table)
                    .with(3, Value::Strings(values))
                    .with(4, Value::Bool(false)),
            ),
        };
        self.change(method, args, ignore)
    }

    fn get_partition(
        &self,
        db: &str,
        table: &str,
        values: &[String],
    ) -> Result<Option<HivePartition>> {
        let args = table_args(db, table).with(3, Value::Strings(values.to_vec()));
        self.lookup("get_partition", args, |fields| {
            Ok(metadata::read_partition(fields)?.metadata)
        })
    }

    fn list_partitions(&self, db: &str, table: &str) -> Result<Vec<Partition>> {
        let args = table_args(db, table).with(3, Value::I16(-1));
        self.call("list_partitions", args)?
            .objects(0)?
            .iter()
            .map(metadata::read_partition)
            .collect()
    }
}
