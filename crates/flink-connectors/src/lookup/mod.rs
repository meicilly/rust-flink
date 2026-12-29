//! Asynchronous dimension-table lookups shared by the JDBC and HBase connectors.
//!
//! Use a factory's `create_lookup_table_source` to retain the lookup interface,
//! or configure a concrete source directly. The returned function shares its
//! cache and concurrency limit across all callers. Set `with_lookup_endpoint`
//! to use the [TCP lookup protocol](crate::JdbcRowDataLookupFunction::new_tcp).
//!
//! ```
//! use flink_connectors::{JdbcConnectionPool, JdbcSource, LookupContext, LookupTableSource};
//! use flink_table_common::{FieldValue, RowData};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> rh_common_error::Result<()> {
//! let pool = JdbcConnectionPool::new(4)?;
//! let id = FieldValue::Int(7);
//! let label = FieldValue::VarChar("east".into());
//! let row = RowData::insert(vec![id.clone(), label.clone()]);
//! pool.acquire()?.write("regions", &row, &[0])?;
//!
//! let source = JdbcSource::new(pool, "regions");
//! let lookup = source.create_async_lookup_function(&LookupContext {
//!     key_indices: vec![0],
//!     projected_fields: Some(vec![1]),
//! })?;
//! let groups = lookup.async_lookup_batch(&[vec![id], vec![FieldValue::Int(8)]]).await?;
//! assert_eq!(groups, [vec![RowData::insert(vec![label])], vec![]]);
//! # Ok(())
//! # }
//! ```

mod async_lookup_function;
mod cache;
mod lookup_table_source;
mod options;
mod tcp;

pub use async_lookup_function::*;
pub use cache::*;
pub use lookup_table_source::*;
pub use options::*;
pub(crate) use tcp::{TcpLookup, TcpTarget};

#[cfg(test)]
mod tests;
