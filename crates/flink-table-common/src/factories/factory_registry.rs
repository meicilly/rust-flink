use super::{
    invalid, DecodingFormatFactory, DynamicTableSinkFactory, DynamicTableSourceFactory,
    EncodingFormatFactory, Factory,
};
use rh_common_error::Result;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

/// A role has its own namespace. Never invoke connector code under a registry
/// lock, including when reading a factory's identifier.
struct Factories<F: ?Sized> {
    role: &'static str,
    entries: RwLock<BTreeMap<String, Arc<F>>>,
}

impl<F: Factory + ?Sized> Factories<F> {
    fn new(role: &'static str) -> Arc<Self> {
        Arc::new(Self {
            role,
            entries: RwLock::default(),
        })
    }

    fn register(&self, factory: Arc<F>) -> Result<()> {
        let id = factory.factory_identifier().to_owned();
        if id.trim().is_empty() {
            return Err(invalid(format!("empty {} factory identifier", self.role)));
        }
        let mut entries = self
            .entries
            .write()
            .expect("factory registry lock poisoned");
        if entries.contains_key(&id) {
            return Err(invalid(format!(
                "{} factory '{id}' is already registered",
                self.role
            )));
        }
        entries.insert(id, factory);
        Ok(())
    }

    fn lookup(&self, id: &str) -> Result<Arc<F>> {
        let entries = self.entries.read().expect("factory registry lock poisoned");
        entries.get(id).cloned().ok_or_else(|| {
            let available = entries.keys().cloned().collect::<Vec<_>>();
            invalid(format!(
                "unknown {} '{id}'. Available factories: {available:?}",
                self.role
            ))
        })
    }

    fn list(&self) -> Vec<String> {
        self.entries
            .read()
            .expect("factory registry lock poisoned")
            .keys()
            .cloned()
            .collect()
    }
}

/// Clones share registrations. Identifiers are case-sensitive within a role.
#[derive(Clone)]
pub struct FactoryRegistry {
    sources: Arc<Factories<dyn DynamicTableSourceFactory>>,
    sinks: Arc<Factories<dyn DynamicTableSinkFactory>>,
    decoders: Arc<Factories<dyn DecodingFormatFactory>>,
    encoders: Arc<Factories<dyn EncodingFormatFactory>>,
}

impl Default for FactoryRegistry {
    fn default() -> Self {
        Self {
            sources: Factories::new("source connector"),
            sinks: Factories::new("sink connector"),
            decoders: Factories::new("decoding format"),
            encoders: Factories::new("encoding format"),
        }
    }
}

impl FactoryRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_table_source_factory(
        &self,
        factory: Arc<dyn DynamicTableSourceFactory>,
    ) -> Result<()> {
        self.sources.register(factory)
    }

    pub fn register_table_sink_factory(
        &self,
        factory: Arc<dyn DynamicTableSinkFactory>,
    ) -> Result<()> {
        self.sinks.register(factory)
    }

    pub fn register_decoding_format_factory(
        &self,
        factory: Arc<dyn DecodingFormatFactory>,
    ) -> Result<()> {
        self.decoders.register(factory)
    }

    pub fn register_encoding_format_factory(
        &self,
        factory: Arc<dyn EncodingFormatFactory>,
    ) -> Result<()> {
        self.encoders.register(factory)
    }

    pub fn discover_table_source_factory(
        &self,
        identifier: &str,
    ) -> Result<Arc<dyn DynamicTableSourceFactory>> {
        self.sources.lookup(identifier)
    }

    pub fn discover_table_sink_factory(
        &self,
        identifier: &str,
    ) -> Result<Arc<dyn DynamicTableSinkFactory>> {
        self.sinks.lookup(identifier)
    }

    pub fn discover_decoding_format_factory(
        &self,
        identifier: &str,
    ) -> Result<Arc<dyn DecodingFormatFactory>> {
        self.decoders.lookup(identifier)
    }

    pub fn discover_encoding_format_factory(
        &self,
        identifier: &str,
    ) -> Result<Arc<dyn EncodingFormatFactory>> {
        self.encoders.lookup(identifier)
    }

    pub fn list_table_source_factories(&self) -> Vec<String> {
        self.sources.list()
    }

    pub fn list_table_sink_factories(&self) -> Vec<String> {
        self.sinks.list()
    }

    pub fn list_decoding_format_factories(&self) -> Vec<String> {
        self.decoders.list()
    }

    pub fn list_encoding_format_factories(&self) -> Vec<String> {
        self.encoders.list()
    }
}
