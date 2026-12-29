//! Delimited file connectors sharing a registry's filesystem handles.
//!
//! The default framing is one schema message per LF or CRLF terminated line.
//! The final record may omit its terminator. For messages containing literal
//! newlines, use the same distinct record delimiter on both connectors.

mod filesystem_table_factory;
pub use filesystem_table_factory::FileSystemTableFactory;
mod sink;
mod source;

pub use sink::{FileCommittable, FileCommitter, FileSink, FileSinkWriter};
pub use source::{
    FileSource, FileSourceEnumState, FileSourceEnumerator, FileSourceReader, FileSourceSplit,
};

// Persist the URI, including the authority, without serializing a filesystem client.
mod uri {
    use flink_filesystems::Path;
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(path: &Path, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(path)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Path, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}
