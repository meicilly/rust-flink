//! Provider-independent catalog metadata.

use crate::{invalid, ModelSchema, ObjectIdentifier, Result, Schema};
use std::collections::{btree_map::Entry, BTreeMap};

/// A validated, unnamed model definition. The same definition can be bound to
/// multiple fully qualified catalog identifiers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelDescriptor {
    provider: String,
    schema: ModelSchema,
    options: BTreeMap<String, String>,
    comment: Option<String>,
}

impl ModelDescriptor {
    /// Start a descriptor with no provider, schemas, options or comment.
    pub fn builder() -> ModelDescriptorBuilder {
        ModelDescriptorBuilder::default()
    }

    /// Exact registry name used to select the provider.
    pub fn provider(&self) -> &str {
        &self.provider
    }

    /// Input and output signature.
    pub fn schema(&self) -> &ModelSchema {
        &self.schema
    }

    /// Provider-specific settings in key order.
    pub fn options(&self) -> &BTreeMap<String, String> {
        &self.options
    }

    /// Optional human-readable description.
    pub fn comment(&self) -> Option<&str> {
        self.comment.as_deref()
    }
}

/// Builder for [ModelDescriptor]. The provider and both schemas are required.
#[derive(Debug, Default)]
pub struct ModelDescriptorBuilder {
    provider: String,
    input: Option<Schema>,
    output: Option<Schema>,
    options: BTreeMap<String, String>,
    comment: Option<String>,
}

impl ModelDescriptorBuilder {
    /// Select the provider by its registered name.
    pub fn provider(mut self, provider: impl Into<String>) -> Self {
        self.provider = provider.into();
        self
    }

    /// Set the ordered input columns.
    pub fn input_schema(mut self, schema: Schema) -> Self {
        self.input = Some(schema);
        self
    }

    /// Set the ordered output columns.
    pub fn output_schema(mut self, schema: Schema) -> Self {
        self.output = Some(schema);
        self
    }

    /// Set or replace a provider option. Values are passed through verbatim.
    pub fn option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.options.insert(key.into(), value.into());
        self
    }

    /// Set the catalog comment.
    pub fn comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// Check the definition without opening a provider or running inference.
    pub fn build(self) -> Result<ModelDescriptor> {
        if self.provider.trim().is_empty() {
            return Err(invalid("model provider is required"));
        }
        if self.options.keys().any(|key| key.trim().is_empty()) {
            return Err(invalid("model option key cannot be empty"));
        }
        Ok(ModelDescriptor {
            provider: self.provider,
            schema: ModelSchema::new(
                self.input
                    .ok_or_else(|| invalid("model input schema is required"))?,
                self.output
                    .ok_or_else(|| invalid("model output schema is required"))?,
            )?,
            options: self.options,
            comment: self.comment,
        })
    }
}

/// A named model with immutable catalog metadata. Cloning copies the definition
/// and does not open a prediction function or copy any runtime state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogModel {
    identifier: ObjectIdentifier,
    descriptor: ModelDescriptor,
}

impl CatalogModel {
    /// Bind a definition to a non-empty catalog, database and object name.
    pub fn new(identifier: ObjectIdentifier, descriptor: ModelDescriptor) -> Result<Self> {
        if [
            &identifier.catalog,
            &identifier.database,
            &identifier.object,
        ]
        .iter()
        .any(|part| part.trim().is_empty())
        {
            return Err(invalid(
                "model identifier requires catalog, database and object names",
            ));
        }
        Ok(Self {
            identifier,
            descriptor,
        })
    }

    /// Fully qualified model name.
    pub fn identifier(&self) -> &ObjectIdentifier {
        &self.identifier
    }

    /// Original definition, independent of the catalog name.
    pub fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    /// Name of the provider responsible for creating functions.
    pub fn provider(&self) -> &str {
        self.descriptor.provider()
    }

    /// Model input and output signature.
    pub fn schema(&self) -> &ModelSchema {
        self.descriptor.schema()
    }

    /// Ordered arguments for inference.
    pub fn input_schema(&self) -> &Schema {
        self.schema().input_schema()
    }

    /// Ordered result columns.
    pub fn output_schema(&self) -> &Schema {
        self.schema().output_schema()
    }

    /// Provider-specific model options.
    pub fn options(&self) -> &BTreeMap<String, String> {
        self.descriptor.options()
    }

    /// Optional model description.
    pub fn comment(&self) -> Option<&str> {
        self.descriptor.comment()
    }
}

/// In-memory directory keyed by the entire catalog, database and model path.
#[derive(Debug, Default)]
pub struct ModelCatalog {
    models: BTreeMap<ObjectIdentifier, CatalogModel>,
}

impl ModelCatalog {
    /// Create an empty directory.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register once. A duplicate leaves the original definition intact.
    pub fn register(&mut self, model: CatalogModel) -> Result<()> {
        match self.models.entry(model.identifier.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(model);
                Ok(())
            }
            Entry::Occupied(slot) => Err(invalid(format!("model {:?} already exists", slot.key()))),
        }
    }

    /// Resolve a qualified name, returning a configuration error if absent.
    pub fn lookup(&self, identifier: &ObjectIdentifier) -> Result<&CatalogModel> {
        self.models
            .get(identifier)
            .ok_or_else(|| invalid(format!("unknown model {identifier:?}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, LogicalType};

    fn schema() -> Schema {
        Schema::new(vec![Column::new("x", LogicalType::Int)])
    }

    fn builder() -> ModelDescriptorBuilder {
        ModelDescriptor::builder()
            .provider("local")
            .input_schema(schema())
            .output_schema(schema())
    }

    #[test]
    fn requires_provider_schemas_and_non_blank_names() -> Result<()> {
        assert!(builder().provider(" ").build().is_err());
        assert!(builder().option("", "v").build().is_err());
        let base = || ModelDescriptor::builder().provider("local");
        assert!(base().input_schema(schema()).build().is_err());
        assert!(base().output_schema(schema()).build().is_err());
        for id in [
            ObjectIdentifier::new("", "db", "m"),
            ObjectIdentifier::new("c", " ", "m"),
            ObjectIdentifier::new("c", "db", ""),
        ] {
            assert!(CatalogModel::new(id, builder().build()?).is_err());
        }
        Ok(())
    }

    #[test]
    fn exposes_the_bound_descriptor_and_last_option_value() -> Result<()> {
        let descriptor = builder()
            .option("version", "1")
            .option("version", "2")
            .comment("test")
            .build()?;
        let id = ObjectIdentifier::new("c", "db", "m");
        let model = CatalogModel::new(id.clone(), descriptor.clone())?;
        assert_eq!(model.identifier(), &id);
        assert_eq!(model.descriptor(), &descriptor);
        assert_eq!(model.provider(), "local");
        assert_eq!(model.input_schema(), &schema());
        assert_eq!(model.output_schema(), &schema());
        assert_eq!(model.comment(), Some("test"));
        assert_eq!(model.options()["version"], "2");
        assert_eq!(builder().build()?.comment(), None);
        Ok(())
    }

    #[test]
    fn registration_is_qualified_and_duplicates_leave_the_original_intact() -> Result<()> {
        let mut catalog = ModelCatalog::new();
        let a = ObjectIdentifier::new("c", "a", "score");
        let b = ObjectIdentifier::new("c", "b", "score");
        assert!(catalog.lookup(&a).is_err());
        catalog.register(CatalogModel::new(a.clone(), builder().build()?)?)?;
        let other = builder().provider("other").build()?;
        catalog.register(CatalogModel::new(b.clone(), other.clone())?)?;
        assert!(catalog
            .register(CatalogModel::new(a.clone(), other)?)
            .is_err());
        assert_eq!(catalog.lookup(&a)?.provider(), "local");
        assert_eq!(catalog.lookup(&b)?.provider(), "other");
        Ok(())
    }
}
