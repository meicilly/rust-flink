use super::options::describe;
use crate::{canonical_json, code, invalid, ConfigOptionMeta, ConfigOptionType, Result};
use flink_connectors as connectors;
use flink_formats as formats;
use serde::{Deserialize, Serialize};
use std::{any::type_name, collections::BTreeMap, fmt::Write};

/// SQL registration and concrete Rust types are independent. For example,
/// `SocketTextSource` is available without a table factory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorDocEntry {
    pub identifier: String,
    pub factory: Option<String>,
    pub table_source: bool,
    pub table_sink: bool,
    pub source_type: Option<String>,
    pub sink_type: Option<String>,
    /// Unprefixed WITH keys, excluding the common `connector` selector.
    pub options: Vec<ConfigOptionMeta>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormatDocEntry {
    pub identifier: String,
    pub factory: Option<String>,
    pub decoding: bool,
    pub encoding: bool,
    /// Factory-local keys. The SQL prefix is applied in the configuration tables.
    pub options: Vec<ConfigOptionMeta>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorFormatIndex {
    pub connectors: Vec<ConnectorDocEntry>,
    pub formats: Vec<FormatDocEntry>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorFormatDocGenerator;

// Resolve public types at compile time. The registry exposes IDs and roles,
// but its trait objects do not expose the concrete implementation names.
fn name<T>() -> String {
    let base = type_name::<T>().split('<').next().unwrap_or_default();
    base.rsplit("::").next().unwrap_or(base).to_owned()
}

impl ConnectorDocEntry {
    fn new(id: &str) -> Self {
        use connectors::*;
        let (factory, source_type, sink_type) = match id {
            "filesystem" => (
                Some(name::<FileSystemTableFactory>()),
                Some(name::<FileSource<u64, formats::JsonFormat<u64>>>()),
                Some(name::<FileSink<u64, formats::JsonFormat<u64>>>()),
            ),
            "socket" => (None, Some(name::<SocketTextSource>()), None),
            "datagen" => (
                Some(name::<DatagenTableSourceFactory>()),
                Some(name::<DatagenSource>()),
                None,
            ),
            "kafka" => (
                Some(name::<KafkaDynamicTableFactory>()),
                Some(name::<KafkaSource>()),
                Some(name::<KafkaSink>()),
            ),
            "hbase" => (
                Some(name::<HBaseDynamicTableFactory>()),
                Some(name::<HBaseTableSource>()),
                Some(name::<HBaseTableSink>()),
            ),
            "jdbc" => (
                Some(name::<JdbcDynamicTableFactory>()),
                Some(name::<JdbcSource>()),
                Some(name::<JdbcSink>()),
            ),
            // These labels are only used if the linked registry includes
            // MongoDB. Older connector builds do not export these types.
            "mongodb" => (
                Some("MongoDynamicTableFactory".into()),
                Some("MongoSource".into()),
                Some("MongoSink".into()),
            ),
            id if [ElasticsearchVersion::V7, ElasticsearchVersion::V8]
                .iter()
                .any(|version| version.identifier() == id) =>
            {
                (
                    Some(name::<ElasticsearchDynamicTableFactory>()),
                    Some(name::<ElasticsearchSource>()),
                    Some(name::<ElasticsearchSink>()),
                )
            }
            _ => (None, None, None),
        };
        Self {
            identifier: id.into(),
            factory,
            table_source: false,
            table_sink: false,
            source_type,
            sink_type,
            options: Vec::new(),
        }
    }
}

impl FormatDocEntry {
    fn new(id: &str) -> Self {
        use formats::*;
        let factory = match id {
            "avro" => Some(name::<AvroFormatFactory>()),
            "csv" => Some(name::<CsvFormatFactory>()),
            "json" => Some(name::<JsonFormatFactory>()),
            "orc" => Some(name::<OrcFileFormatFactory>()),
            "parquet" => Some(name::<ParquetFileFormatFactory>()),
            "protobuf" => Some(name::<PbFormatFactory>()),
            _ => None,
        };
        Self {
            identifier: id.into(),
            factory,
            decoding: false,
            encoding: false,
            options: Vec::new(),
        }
    }
}

impl ConnectorFormatDocGenerator {
    pub fn new() -> Self {
        Self
    }

    /// Discover every registered role, including new identifiers without a
    /// concrete type label. No factory creates a source, opens a file or connects.
    pub fn build_index(&self) -> Result<ConnectorFormatIndex> {
        let mut registry = Default::default();
        formats::register_builtin_format_factories(&mut registry)?;
        connectors::register_builtin_connector_factories(&mut registry)?;
        let mut connectors = BTreeMap::new();
        let mut formats = BTreeMap::new();

        // Each role returns a different trait object through the public
        // registration API. Keep the common option projection in one place.
        macro_rules! collect_role {
            ($map:ident, $entry:ident, $role:ident, $list:ident, $discover:ident) => {
                for id in registry.$list() {
                    let factory = registry.$discover(&id)?;
                    let entry = $map.entry(id.clone()).or_insert_with(|| $entry::new(&id));
                    let forward = factory.forward_options();
                    let mut options = Vec::new();
                    for (required, declared) in [
                        (true, factory.required_options()),
                        (false, factory.optional_options()),
                    ] {
                        for option in declared {
                            let mut meta = ConfigOptionMeta {
                                forward: forward.iter().any(|f| f.key == option.key),
                                key: option.key,
                                option_type: ConfigOptionType::String,
                                default_value: option.default_value,
                                description: option.description,
                                aliases: option.deprecated_keys,
                                required,
                            };
                            describe(&id, &mut meta);
                            options.push(meta);
                        }
                    }
                    options.sort_by(|a, b| a.key.cmp(&b.key));
                    if !entry.options.is_empty() && entry.options != options {
                        return Err(invalid(format!("inconsistent factory options for {id}")));
                    }
                    entry.options = options;
                    entry.$role = true;
                }
            };
        }
        collect_role!(
            connectors,
            ConnectorDocEntry,
            table_source,
            list_table_source_factories,
            discover_table_source_factory
        );
        collect_role!(
            connectors,
            ConnectorDocEntry,
            table_sink,
            list_table_sink_factories,
            discover_table_sink_factory
        );
        collect_role!(
            formats,
            FormatDocEntry,
            decoding,
            list_decoding_format_factories,
            discover_decoding_format_factory
        );
        collect_role!(
            formats,
            FormatDocEntry,
            encoding,
            list_encoding_format_factories,
            discover_encoding_format_factory
        );
        connectors
            .entry("socket".into())
            .or_insert_with(|| ConnectorDocEntry::new("socket"));
        Ok(ConnectorFormatIndex {
            connectors: connectors.into_values().collect(),
            formats: formats.into_values().collect(),
        })
    }
}

fn option_list(options: &[ConfigOptionMeta], required: bool) -> String {
    let names = options
        .iter()
        .filter(|o| o.required == required)
        .map(|o| code(&o.key))
        .collect::<Vec<_>>();
    if names.is_empty() {
        "—".into()
    } else {
        names.join(", ")
    }
}

fn label(name: &Option<String>) -> String {
    name.as_deref().map(code).unwrap_or_else(|| "—".into())
}

fn roles(read: bool, write: bool, reader: &str, writer: &str) -> String {
    match (read, write) {
        (true, true) => format!("{reader}, {writer}"),
        (true, false) => reader.into(),
        (false, true) => writer.into(),
        _ => "—".into(),
    }
}

impl ConnectorFormatIndex {
    fn sorted(&self) -> Self {
        let mut index = self.clone();
        index
            .connectors
            .sort_by(|a, b| a.identifier.cmp(&b.identifier));
        index
            .formats
            .sort_by(|a, b| a.identifier.cmp(&b.identifier));
        for options in index
            .connectors
            .iter_mut()
            .map(|e| &mut e.options)
            .chain(index.formats.iter_mut().map(|e| &mut e.options))
        {
            options.sort_by(|a, b| a.key.cmp(&b.key));
        }
        index
    }

    pub fn to_json(&self) -> Result<String> {
        canonical_json(&self.sorted())
    }

    pub fn to_markdown(&self) -> String {
        let index = self.sorted();
        let mut text = String::from(
            "# Connectors and formats\n\n## Connectors\n\n\
             Use `connector` to select a registered table factory. Socket is a DataStream source.\n\n\
             | Identifier | Table roles | Factory | Rust source | Rust sink | Required options | Optional options |\n\
             | --- | --- | --- | --- | --- | --- | --- |\n"
        );
        for e in index.connectors {
            writeln!(
                text,
                "| {} | {} | {} | {} | {} | {} | {} |",
                code(&e.identifier),
                roles(e.table_source, e.table_sink, "source", "sink"),
                label(&e.factory),
                label(&e.source_type),
                label(&e.sink_type),
                option_list(&e.options, true),
                option_list(&e.options, false)
            )
            .unwrap();
        }
        text.push_str(
            "\n## Formats\n\nPrefix each local option with the selected format, for example `json.pretty`.\n\n\
             | Identifier | Roles | Factory | Required options | Optional options |\n\
             | --- | --- | --- | --- | --- |\n"
        );
        for e in index.formats {
            writeln!(
                text,
                "| {} | {} | {} | {} | {} |",
                code(&e.identifier),
                roles(e.decoding, e.encoding, "decode", "encode"),
                label(&e.factory),
                option_list(&e.options, true),
                option_list(&e.options, false)
            )
            .unwrap();
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_in_registry_order_even_after_deserialization() -> Result<()> {
        let index = ConnectorFormatDocGenerator::new().build_index()?;
        let json = index.to_json()?;
        let mut other: ConnectorFormatIndex = serde_json::from_str(&json).unwrap();
        other.connectors.reverse();
        other.formats.reverse();
        for format in &mut other.formats {
            format.options.reverse();
        }
        assert_eq!(index.to_markdown(), other.to_markdown());
        assert_eq!(json, other.to_json()?);
        Ok(())
    }
}
