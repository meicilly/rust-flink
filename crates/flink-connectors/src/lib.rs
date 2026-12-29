//! Source V2 and Sink V2 contracts and connectors for Rust-Flink.
//!
//! A source checkpoint consists of both the enumerator's state and each
//! reader's remaining splits. Restore the enumerator with the former and
//! pass the latter to [`SourceReader::add_splits`] on the recovering readers.
//! A sink checkpoint carries the committables returned by
//! [`SinkWriter::prepare_commit`] until the checkpoint completes.
//!
//! ```
//! use flink_connectors::*;
//! use flink_filesystems::FileSystemRegistry;
//! use flink_formats::JsonFormat;
//!
//! let registry = FileSystemRegistry::new();
//! let dir = "mem://job/output";
//! let sink = FileSink::new(&registry, dir, JsonFormat::<u64>::new())?;
//! let mut writer = sink.create_writer()?;
//! writer.write(&42, None)?;
//! writer.flush(true)?;
//! let mut batch: Vec<_> = writer.prepare_commit()?.into_iter().map(CommitRequest::new).collect();
//! sink.create_committer()?.unwrap().commit(&mut batch)?;
//!
//! let source = FileSource::new(&registry, dir, JsonFormat::<u64>::new())?;
//! let mut enumerator = source.create_enumerator()?;
//! let mut reader = source.create_reader()?;
//! enumerator.start()?;
//! reader.start()?;
//! let mut output = CollectingReaderOutput::new();
//! loop {
//!     match reader.poll_next(&mut output)? {
//!         InputStatus::NothingAvailable => enumerator.handle_split_request(0)?.assign_to(&mut reader)?,
//!         InputStatus::MoreAvailable => continue,
//!         InputStatus::EndOfInput => break,
//!     }
//! }
//! assert_eq!(output.records[0].value, 42);
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

pub mod file;
pub mod sink;
pub mod socket;
pub mod source;

pub use file::*;
pub use sink::*;
pub use socket::*;
pub use source::*;

#[cfg(test)]
mod tests;

pub mod cdc;
mod common;
pub mod datagen;
pub mod elasticsearch;
pub mod hbase;
pub mod jdbc;
pub mod kafka;
pub mod lookup;
pub mod mongodb;
pub mod pulsar;
pub use cdc::*;
pub use datagen::*;
pub use elasticsearch::*;
pub use hbase::*;
pub use jdbc::*;
pub use kafka::*;
pub use lookup::*;
pub use mongodb::{mock_server, *};
pub use pulsar::*;

/// Register the connector roles, leaving format registration to the caller.
pub fn register_builtin_connector_factories(
    registry: &mut flink_table_common::factories::FactoryRegistry,
) -> rh_common_error::Result<()> {
    use flink_table_common::{DynamicTableSinkFactory, DynamicTableSourceFactory, FactoryRegistry};
    use std::sync::Arc;
    fn both<F: DynamicTableSourceFactory + DynamicTableSinkFactory + 'static>(
        registry: &FactoryRegistry,
        factory: F,
    ) -> rh_common_error::Result<()> {
        let factory = Arc::new(factory);
        registry.register_table_source_factory(factory.clone())?;
        registry.register_table_sink_factory(factory)
    }
    both(registry, FileSystemTableFactory::new(registry.clone()))?;
    registry.register_table_source_factory(Arc::new(DatagenTableSourceFactory))?;
    for kind in [CdcSourceType::MySql, CdcSourceType::Postgres] {
        registry.register_table_source_factory(Arc::new(CdcDynamicTableFactory::new(kind)))?;
    }
    both(registry, KafkaDynamicTableFactory::new(registry.clone()))?;
    both(registry, PulsarDynamicTableFactory::new(registry.clone()))?;
    both(registry, HBaseDynamicTableFactory::default())?;
    both(registry, JdbcDynamicTableFactory::default())?;
    both(registry, MongoDynamicTableFactory::default())?;
    for version in [ElasticsearchVersion::V7, ElasticsearchVersion::V8] {
        both(registry, ElasticsearchDynamicTableFactory::new(version))?;
    }
    Ok(())
}
#[cfg(test)]
mod connector_tests;
