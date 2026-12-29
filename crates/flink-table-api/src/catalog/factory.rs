use super::{HiveCatalogFactory, InMemoryCatalog, DEFAULT_DATABASE};
use crate::{invalid, Catalog, ConfigOption, Factory, Result, PROPERTY_VERSION};
use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

type Options = BTreeMap<String, String>;

/// The name, WITH options and session configuration provided to a catalog plugin.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogFactoryContext {
    pub name: String,
    pub options: Options,
    pub configuration: Options,
}

impl CatalogFactoryContext {
    pub fn new(name: impl Into<String>, options: Options) -> Self {
        Self {
            name: name.into(),
            options,
            configuration: Options::new(),
        }
    }

    pub fn with_configuration(mut self, configuration: Options) -> Self {
        self.configuration = configuration;
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn options(&self) -> &Options {
        &self.options
    }

    pub fn configuration(&self) -> &Options {
        &self.configuration
    }

    // Catalog discovery consumes "type". Unlike table factories, catalog
    // plugins must explicitly declare any connector or format options.
    fn resolve(&mut self, factory: &dyn CatalogFactory) -> Result<()> {
        if self.name.trim().is_empty() {
            return Err(invalid("catalog name cannot be empty"));
        }
        let id = factory.factory_identifier();
        let required = factory.required_options();
        let optional = factory.optional_options();
        let declared = || required.iter().chain(&optional);
        for option in declared() {
            for alias in &option.deprecated_keys {
                if let Some(value) = self.options.remove(alias) {
                    self.options.entry(option.key.clone()).or_insert(value);
                }
            }
            if let Some(value) = &option.default_value {
                self.options
                    .entry(option.key.clone())
                    .or_insert_with(|| value.clone());
            }
        }
        for option in &required {
            if self
                .options
                .get(&option.key)
                .is_none_or(|v| v.trim().is_empty())
            {
                return Err(invalid(format!(
                    "missing required catalog option '{}' for '{id}'",
                    option.key
                )));
            }
        }
        for key in self.options.keys() {
            if key != "type" && !declared().any(|option| option.key == *key) {
                return Err(invalid(format!(
                    "unsupported catalog option '{key}' for '{id}'"
                )));
            }
        }
        Ok(())
    }
}

pub trait CatalogFactory: Factory {
    fn create_catalog(&self, context: &CatalogFactoryContext) -> Result<Arc<dyn Catalog>>;
}

/// Cloning a registry shares its case-sensitive factory registrations.
/// Factories are never invoked under the registry lock.
#[derive(Clone, Default)]
pub struct CatalogRegistry {
    factories: Arc<RwLock<BTreeMap<String, Arc<dyn CatalogFactory>>>>,
}

impl CatalogRegistry {
    /// An empty registry. Table environments also install the built-in factories.
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_catalog_factory(&self, factory: Arc<dyn CatalogFactory>) -> Result<()> {
        self.register_all([factory])
    }

    fn register_all(
        &self,
        incoming: impl IntoIterator<Item = Arc<dyn CatalogFactory>>,
    ) -> Result<()> {
        let mut batch = BTreeMap::new();
        for factory in incoming {
            let id = factory.factory_identifier().to_owned();
            if id.trim().is_empty() {
                return Err(invalid("empty catalog factory identifier"));
            }
            if batch.insert(id.clone(), factory).is_some() {
                return Err(invalid(format!("duplicate catalog factory '{id}'")));
            }
        }
        let mut factories = self
            .factories
            .write()
            .expect("catalog registry lock poisoned");
        if let Some(id) = batch.keys().find(|id| factories.contains_key(*id)) {
            return Err(invalid(format!(
                "catalog factory '{id}' is already registered"
            )));
        }
        factories.append(&mut batch);
        Ok(())
    }

    pub fn unregister_catalog_factory(&self, id: &str) -> Result<()> {
        let removed = self
            .factories
            .write()
            .expect("catalog registry lock poisoned")
            .remove(id);
        removed
            .map(|_| ())
            .ok_or_else(|| invalid(format!("unknown catalog factory '{id}'")))
    }

    pub fn discover_catalog_factory(&self, id: &str) -> Result<Arc<dyn CatalogFactory>> {
        let factories = self
            .factories
            .read()
            .expect("catalog registry lock poisoned");
        factories.get(id).cloned().ok_or_else(|| {
            let available = factories.keys().collect::<Vec<_>>();
            invalid(format!(
                "unknown catalog type '{id}'. Available factories: {available:?}"
            ))
        })
    }

    pub fn list_catalog_factories(&self) -> Vec<String> {
        self.factories
            .read()
            .expect("catalog registry lock poisoned")
            .keys()
            .cloned()
            .collect()
    }

    pub fn create_catalog(
        &self,
        name: &str,
        options: impl Borrow<Options>,
    ) -> Result<Arc<dyn Catalog>> {
        self.create_catalog_with_context(CatalogFactoryContext::new(name, options.borrow().clone()))
    }

    pub fn create_catalog_with_context(
        &self,
        mut context: CatalogFactoryContext,
    ) -> Result<Arc<dyn Catalog>> {
        let id = context
            .options
            .get("type")
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| invalid("missing required catalog option 'type'"))?;
        let factory = self.discover_catalog_factory(id)?;
        context.resolve(factory.as_ref())?;
        let catalog = factory.create_catalog(&context)?;
        if catalog.name() != context.name {
            return Err(invalid(format!(
                "factory returned catalog '{}' instead of '{}'",
                catalog.name(),
                context.name
            )));
        }
        Ok(catalog)
    }
}

#[derive(Debug, Default)]
pub struct GenericInMemoryCatalogFactory;

impl Factory for GenericInMemoryCatalogFactory {
    fn factory_identifier(&self) -> &str {
        "generic_in_memory"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![
            ConfigOption::new("default-database").with_default(DEFAULT_DATABASE),
            ConfigOption::new(PROPERTY_VERSION),
        ]
    }
}

impl CatalogFactory for GenericInMemoryCatalogFactory {
    fn create_catalog(&self, context: &CatalogFactoryContext) -> Result<Arc<dyn Catalog>> {
        let database = context
            .options
            .get("default-database")
            .map_or(DEFAULT_DATABASE, String::as_str);
        if database.trim().is_empty() {
            return Err(invalid("default-database cannot be empty"));
        }
        Ok(Arc::new(InMemoryCatalog::with_default_database(
            &context.name,
            database,
        )))
    }
}

/// Install both built-ins together, leaving existing registrations intact on conflict.
pub fn register_builtin_catalog_factories(registry: &CatalogRegistry) -> Result<()> {
    let builtins: [Arc<dyn CatalogFactory>; 2] = [
        Arc::new(GenericInMemoryCatalogFactory),
        Arc::new(HiveCatalogFactory),
    ];
    registry.register_all(builtins)
}
