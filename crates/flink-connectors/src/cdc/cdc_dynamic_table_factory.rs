use super::{
    BinlogOffset, CdcDatabase, CdcOffset, CdcRecord, CdcSource, CdcSourceType, CdcStartupMode,
    MySqlCdcSource, PostgresCdcSource, PostgresWalOffset,
};
use crate::{
    common::{invalid, keys, number, required},
    InputStatus, ReaderOutput, Source, SourceReader, SplitEnumerator,
};
use flink_table_common::{
    ChangelogMode, ConfigOption, DynamicTableFactory, DynamicTableFactoryContext as Context,
    DynamicTableSource, DynamicTableSourceFactory, Factory, FactoryUtil, RowData,
};
use rh_common_error::Result;

const MODE: &str = "scan.startup.mode";
const CHUNK_SIZE: &str = "scan.incremental.snapshot.chunk.size";
const FILE: &str = "scan.startup.specific-offset.file";
const POS: &str = "scan.startup.specific-offset.pos";
const LSN: &str = "scan.startup.specific-offset.lsn";

/// Source-only factory. Credentials and MySQL server IDs are validated at
/// configuration time. The simulated endpoints do not perform authentication.
pub struct CdcDynamicTableFactory {
    kind: CdcSourceType,
}

impl CdcDynamicTableFactory {
    pub fn new(kind: CdcSourceType) -> Self {
        Self { kind }
    }
}

impl Factory for CdcDynamicTableFactory {
    fn factory_identifier(&self) -> &str {
        self.kind.identifier()
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        let identity = match self.kind {
            CdcSourceType::MySql => "server-id",
            CdcSourceType::Postgres => "slot.name",
        };
        [
            "hostname",
            "port",
            "username",
            "password",
            "database-name",
            "table-name",
            identity,
        ]
        .map(ConfigOption::new)
        .into()
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        let extra = match self.kind {
            CdcSourceType::MySql => [FILE, POS],
            CdcSourceType::Postgres => ["schema-name", LSN],
        };
        [MODE, CHUNK_SIZE, extra[0], extra[1]]
            .map(ConfigOption::new)
            .into()
    }
}

impl DynamicTableFactory for CdcDynamicTableFactory {}

impl DynamicTableSourceFactory for CdcDynamicTableFactory {
    fn create_dynamic_table_source(&self, c: &Context) -> Result<Box<dyn DynamicTableSource>> {
        FactoryUtil::validate_factory_options(self, c.options())?;
        required(c, "username")?;
        required(c, "password")?;
        let hostname = required(c, "hostname")?;
        let port = number(c, "port", 0u16)?;
        let database = required(c, "database-name")?;
        let table_name = required(c, "table-name")?;
        let mode = match c.options().get(MODE).map_or("initial", String::as_str) {
            "initial" => CdcStartupMode::Initial,
            "earliest-offset" => CdcStartupMode::EarliestOffset,
            "latest-offset" => CdcStartupMode::LatestOffset,
            "specific-offset" => CdcStartupMode::SpecificOffset,
            _ => return Err(invalid("invalid CDC scan.startup.mode")),
        };
        if mode != CdcStartupMode::SpecificOffset
            && [FILE, POS, LSN]
                .iter()
                .any(|key| c.options().contains_key(*key))
        {
            return Err(invalid(
                "specific offset requires scan.startup.mode=specific-offset",
            ));
        }
        let chunk_size = number(c, CHUNK_SIZE, 8096usize)?;
        let key = match keys(c.schema())?.as_slice() {
            [] => 0,
            [key] => *key,
            _ => return Err(invalid("CDC requires a single primary key column")),
        };
        let db = CdcDatabase::connect(hostname, port)?;
        let schema = match self.kind {
            CdcSourceType::MySql => database,
            CdcSourceType::Postgres if c.options().contains_key("schema-name") => {
                required(c, "schema-name")?
            }
            CdcSourceType::Postgres => "public",
        };
        let table = db.table(database, schema, table_name).with_key_index(key);
        match self.kind {
            CdcSourceType::MySql => {
                if number(c, "server-id", 0u32)? == 0 {
                    return Err(invalid("server-id must be a positive integer"));
                }
                let mut source = MySqlCdcSource::new(table)
                    .with_startup_mode(mode)
                    .with_chunk_size(chunk_size);
                if mode == CdcStartupMode::SpecificOffset {
                    source = source.with_specific_offset(BinlogOffset {
                        file: required(c, FILE)?.into(),
                        position: required(c, POS)?
                            .parse()
                            .map_err(|_| invalid(format!("invalid {POS}")))?,
                        gtid_set: None,
                    });
                }
                source.validate()?;
                Ok(Box::new(CdcTableSource {
                    source,
                    kind: self.kind,
                }))
            }
            CdcSourceType::Postgres => {
                let slot = required(c, "slot.name")?;
                let mut source = PostgresCdcSource::new(table, slot)
                    .with_startup_mode(mode)
                    .with_chunk_size(chunk_size);
                if mode == CdcStartupMode::SpecificOffset {
                    source = source.with_specific_offset(PostgresWalOffset {
                        lsn: required(c, LSN)?
                            .parse()
                            .map_err(|_| invalid(format!("invalid {LSN}")))?,
                        tx_id: 0,
                        slot_name: slot.into(),
                    });
                }
                source.validate()?;
                Ok(Box::new(CdcTableSource {
                    source,
                    kind: self.kind,
                }))
            }
        }
    }
}

struct CdcTableSource<O> {
    source: CdcSource<O>,
    kind: CdcSourceType,
}

struct Rows(Vec<RowData>);

impl ReaderOutput<CdcRecord> for Rows {
    fn collect(&mut self, record: CdcRecord, _: Option<i64>) -> Result<()> {
        self.0.push(record.row);
        Ok(())
    }
}

impl<O: Clone + Into<CdcOffset> + Send + Sync> DynamicTableSource for CdcTableSource<O> {
    fn as_summary_string(&self) -> String {
        self.kind.identifier().into()
    }

    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::all()
    }

    fn scan_rows(&self) -> Result<Vec<RowData>> {
        // The table API returns a finite vector even when writers stay active.
        let source = self.source.clone().with_boundedness(true);
        let mut enumerator = source.create_enumerator()?;
        let mut reader = source.create_reader()?;
        let mut output = Rows(Vec::new());
        loop {
            match reader.poll_next(&mut output)? {
                InputStatus::MoreAvailable => (),
                InputStatus::NothingAvailable => {
                    enumerator.handle_split_request(0)?.assign_to(&mut reader)?
                }
                InputStatus::EndOfInput => return Ok(output.0),
            }
        }
    }
}
