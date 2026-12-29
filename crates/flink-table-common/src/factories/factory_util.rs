//! Flink-style discovery with an explicit registry in place of a class loader.
pub use super::create_table_ddl::CreateTableDdl;
pub use super::factory_registry::FactoryRegistry;
use super::{
    invalid, ConfigOption, DecodingFormatFactory, DynamicTableFactoryContext,
    DynamicTableSinkFactory, DynamicTableSourceFactory, EncodingFormatFactory, Factory,
};
use crate::{DecodingFormat, DynamicTableSink, DynamicTableSource, EncodingFormat};
use rh_common_error::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub const CONNECTOR: &str = "connector";
pub const FORMAT: &str = "format";
pub const KEY_FORMAT: &str = "key.format";
pub const VALUE_FORMAT: &str = "value.format";
pub const FORMAT_SUFFIX: &str = ".format";
pub const PROPERTY_VERSION: &str = "property-version";

type Options = BTreeMap<String, String>;

/// Snapshot the declarations once so validation and discovery use the same
/// defaults. The catalog retains exactly the options written by the user.
struct FactoryOptions {
    identifier: String,
    required: Vec<ConfigOption>,
    optional: Vec<ConfigOption>,
    values: Options,
}

impl FactoryOptions {
    fn new<F: Factory + ?Sized>(factory: &F, mut values: Options) -> Self {
        let required = factory.required_options();
        let optional = factory.optional_options();
        for option in required.iter().chain(&optional) {
            for old in &option.deprecated_keys {
                if let Some(value) = values.remove(old) {
                    values.entry(option.key.clone()).or_insert(value);
                }
            }
            if let Some(default) = &option.default_value {
                values
                    .entry(option.key.clone())
                    .or_insert_with(|| default.clone());
            }
        }
        Self {
            identifier: factory.factory_identifier().into(),
            required,
            optional,
            values,
        }
    }

    fn declared_keys(&self) -> impl Iterator<Item = &str> {
        self.required
            .iter()
            .chain(&self.optional)
            .map(|option| option.key.as_str())
    }

    fn validate(&self, prefix: &str, consumed: impl Fn(&str) -> bool) -> Result<()> {
        let mut missing: Vec<_> = self
            .required
            .iter()
            .filter(|option| !self.values.contains_key(&option.key))
            .map(|option| format!("{prefix}{}", option.key))
            .collect();
        if !missing.is_empty() {
            missing.sort();
            return Err(invalid(format!(
                "missing required options for '{}': {}",
                self.identifier,
                missing.join(", ")
            )));
        }
        let declared: BTreeSet<_> = self.declared_keys().collect();
        let unsupported: Vec<_> = self
            .values
            .keys()
            .filter(|key| !declared.contains(key.as_str()) && !consumed(key))
            .map(|key| format!("{prefix}{key}"))
            .collect();
        if !unsupported.is_empty() {
            return Err(invalid(format!(
                "unsupported options for '{}': {}",
                self.identifier,
                unsupported.join(", ")
            )));
        }
        Ok(())
    }
}

fn implicit(key: &str) -> bool {
    matches!(key, CONNECTOR | PROPERTY_VERSION)
}

/// Binds a connector's options to the formats it explicitly discovers.
pub struct TableFactoryHelper<'a> {
    registry: &'a FactoryRegistry,
    context: &'a DynamicTableFactoryContext,
    options: FactoryOptions,
    consumed: BTreeSet<String>,
}

impl TableFactoryHelper<'_> {
    pub fn options(&self) -> &BTreeMap<String, String> {
        &self.options.values
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_except(&[])
    }

    pub fn validate_except(&self, prefixes_to_exclude: &[&str]) -> Result<()> {
        self.options.validate("", |key| {
            implicit(key)
                || self.consumed.contains(key)
                || prefixes_to_exclude
                    .iter()
                    .any(|prefix| key.starts_with(prefix))
        })
    }

    pub fn discover_decoding_format(
        &mut self,
        format_option_key: &str,
    ) -> Result<Box<dyn DecodingFormat>> {
        self.discover_optional_decoding_format(format_option_key)?
            .ok_or_else(|| {
                invalid(format!(
                    "missing required decoding format '{format_option_key}'"
                ))
            })
    }

    pub fn discover_optional_decoding_format(
        &mut self,
        format_option_key: &str,
    ) -> Result<Option<Box<dyn DecodingFormat>>> {
        self.discover_format(
            format_option_key,
            FactoryUtil::discover_decoding_format_factory,
            DecodingFormatFactory::create_decoding_format,
        )
    }

    pub fn discover_encoding_format(
        &mut self,
        format_option_key: &str,
    ) -> Result<Box<dyn EncodingFormat>> {
        self.discover_optional_encoding_format(format_option_key)?
            .ok_or_else(|| {
                invalid(format!(
                    "missing required encoding format '{format_option_key}'"
                ))
            })
    }

    pub fn discover_optional_encoding_format(
        &mut self,
        format_option_key: &str,
    ) -> Result<Option<Box<dyn EncodingFormat>>> {
        self.discover_format(
            format_option_key,
            FactoryUtil::discover_encoding_format_factory,
            EncodingFormatFactory::create_encoding_format,
        )
    }

    fn discover_format<F: Factory + ?Sized, T>(
        &mut self,
        key: &str,
        lookup: fn(&FactoryRegistry, &str) -> Result<Arc<F>>,
        create: impl FnOnce(&F, &DynamicTableFactoryContext, &Options) -> Result<T>,
    ) -> Result<Option<T>> {
        if key != FORMAT && !key.ends_with(FORMAT_SUFFIX) {
            return Err(invalid(format!(
                "expected 'format' or a key ending in '.format', got '{key}'"
            )));
        }
        let Some(identifier) = self.options().get(key) else {
            return Ok(None);
        };
        let factory = lookup(self.registry, identifier)?;
        // Replace only the final 'format': value.format=avro -> value.avro.*
        let prefix = format!("{}{identifier}.", &key[..key.len() - FORMAT.len()]);
        let projected = self
            .options()
            .iter()
            .filter_map(|(key, value)| {
                key.strip_prefix(&prefix)
                    .map(|suffix| (suffix.to_owned(), value.clone()))
            })
            .collect();
        let options = FactoryOptions::new(factory.as_ref(), projected);
        options.validate(&prefix, |_| false)?;
        let format = create(factory.as_ref(), self.context, &options.values)?;
        // Only consume keys after the nested factory has accepted them.
        self.consumed.extend(
            self.options
                .values
                .keys()
                .filter(|k| k.starts_with(&prefix))
                .cloned(),
        );
        Ok(Some(format))
    }

    fn validate_formats(&mut self, direction: Direction) -> Result<()> {
        let selectors: Vec<_> = self
            .options
            .declared_keys()
            .filter(|&key| key == FORMAT || key.ends_with(FORMAT_SUFFIX))
            .map(str::to_owned)
            .collect();
        for key in selectors {
            match direction {
                Direction::Source => {
                    self.discover_optional_decoding_format(&key)?;
                }
                Direction::Sink => {
                    self.discover_optional_encoding_format(&key)?;
                }
            }
        }
        self.validate()
    }
}

enum Direction {
    Source,
    Sink,
}

pub struct FactoryUtil;

impl FactoryUtil {
    pub fn create_table_factory_helper<'a, F: Factory + ?Sized>(
        registry: &'a FactoryRegistry,
        factory: &F,
        context: &'a DynamicTableFactoryContext,
    ) -> TableFactoryHelper<'a> {
        TableFactoryHelper {
            registry,
            context,
            options: FactoryOptions::new(factory, context.options().clone()),
            consumed: BTreeSet::new(),
        }
    }

    pub fn validate_factory_options<F: Factory + ?Sized>(
        factory: &F,
        options: &BTreeMap<String, String>,
    ) -> Result<()> {
        FactoryOptions::new(factory, options.clone()).validate("", implicit)
    }

    fn connector(options: &Options) -> Result<&str> {
        options
            .get(CONNECTOR)
            .map(String::as_str)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| invalid("missing required table option 'connector'"))
    }

    pub fn discover_table_source_factory(
        registry: &FactoryRegistry,
        options: &BTreeMap<String, String>,
    ) -> Result<Arc<dyn DynamicTableSourceFactory>> {
        registry.discover_table_source_factory(Self::connector(options)?)
    }

    pub fn discover_table_sink_factory(
        registry: &FactoryRegistry,
        options: &BTreeMap<String, String>,
    ) -> Result<Arc<dyn DynamicTableSinkFactory>> {
        registry.discover_table_sink_factory(Self::connector(options)?)
    }

    pub fn discover_decoding_format_factory(
        registry: &FactoryRegistry,
        format_identifier: &str,
    ) -> Result<Arc<dyn DecodingFormatFactory>> {
        registry.discover_decoding_format_factory(format_identifier)
    }

    pub fn discover_encoding_format_factory(
        registry: &FactoryRegistry,
        format_identifier: &str,
    ) -> Result<Arc<dyn EncodingFormatFactory>> {
        registry.discover_encoding_format_factory(format_identifier)
    }

    /// Check the registered capabilities before publishing a table in the
    /// catalog. No source or sink is opened during DDL validation.
    pub fn validate_table_options(
        registry: &FactoryRegistry,
        context: &DynamicTableFactoryContext,
    ) -> Result<()> {
        let id = Self::connector(context.options())?;
        let source = registry.discover_table_source_factory(id);
        let sink = registry.discover_table_sink_factory(id);
        if source.is_err() && sink.is_err() {
            return Err(invalid(format!(
                "unknown connector '{id}': no source or sink factory registered"
            )));
        }
        if let Ok(factory) = source {
            Self::create_table_factory_helper(registry, factory.as_ref(), context)
                .validate_formats(Direction::Source)?;
        }
        if let Ok(factory) = sink {
            Self::create_table_factory_helper(registry, factory.as_ref(), context)
                .validate_formats(Direction::Sink)?;
        }
        Ok(())
    }

    pub fn create_dynamic_table_source(
        registry: &FactoryRegistry,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        let factory = Self::discover_table_source_factory(registry, context.options())?;
        Self::create_table_factory_helper(registry, factory.as_ref(), context)
            .validate_formats(Direction::Source)?;
        factory.create_dynamic_table_source(context)
    }

    pub fn create_dynamic_table_sink(
        registry: &FactoryRegistry,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        let factory = Self::discover_table_sink_factory(registry, context.options())?;
        Self::create_table_factory_helper(registry, factory.as_ref(), context)
            .validate_formats(Direction::Sink)?;
        factory.create_dynamic_table_sink(context)
    }

    pub fn parse_create_table_with_options(sql: &str) -> Result<CreateTableDdl> {
        CreateTableDdl::parse(sql)
    }
}
