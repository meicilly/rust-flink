//! Public connector and format factory metadata.

pub mod connector_format_doc_generator;
mod options;

pub use connector_format_doc_generator::{
    ConnectorDocEntry, ConnectorFormatDocGenerator, ConnectorFormatIndex, FormatDocEntry,
};
