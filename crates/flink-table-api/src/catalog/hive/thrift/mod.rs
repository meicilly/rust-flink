//! Framed mock service. Each RPC follows the Hive method's argument field
//! layout. Field 100 on mutating calls carries IF [NOT] EXISTS atomically.
//! No Hadoop authentication or production metastore discovery is performed.
mod binary;
mod client;
mod metadata;
mod server;

pub(super) use client::Client;
pub use server::MockHiveMetastoreServer;

use binary::Fields;
use std::time::Duration;

const IGNORE: i16 = 100;
const TIMEOUT: Duration = Duration::from_secs(3);

fn table_args(db: &str, name: &str) -> Fields {
    Fields::default().with(1, db).with(2, name)
}
