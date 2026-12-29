mod factories;
mod sql;

use crate::table::{validate_row, validate_schema};
use crate::{
    invalid, register_builtin_catalog_factories, Catalog, CatalogFactory, CatalogRegistry,
    CatalogTable, ChangelogMode, Column, DynamicTableFactoryContext, DynamicTableSink, Expression,
    FactoryRegistry, FactoryUtil, FieldValue, InMemoryCatalog, LogicalType, ObjectIdentifier,
    Result, RowData, Schema, Table, TableResult, CONNECTOR, DEFAULT_CATALOG, DEFAULT_DATABASE,
};
use std::borrow::Borrow;
use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

struct Session {
    catalogs: BTreeMap<String, Arc<dyn Catalog>>,
    catalog_factories: CatalogRegistry,
    catalog: String,
    database: String,
    views: BTreeMap<ObjectIdentifier, TableResult>,
    factories: FactoryRegistry,
    temporary_tables: BTreeSet<ObjectIdentifier>,
    // Catalog is a metadata contract. Row storage belongs to the local session.
    rows: BTreeMap<ObjectIdentifier, Vec<RowData>>,
}

/// Clones share a session. Paths are resolved as table, database.table or
/// catalog.database.table. A temporary view shadows the permanent object.
#[derive(Clone)]
pub struct TableEnvironment(Arc<Mutex<Session>>);

impl Default for TableEnvironment {
    fn default() -> Self {
        Self::new()
    }
}

impl TableEnvironment {
    pub fn new() -> Self {
        let catalog: Arc<dyn Catalog> = Arc::new(InMemoryCatalog::default());
        let catalog_factories = CatalogRegistry::new();
        register_builtin_catalog_factories(&catalog_factories)
            .expect("built-in catalog factory identifiers must be distinct");
        Self(Arc::new(Mutex::new(Session {
            catalogs: BTreeMap::from([(DEFAULT_CATALOG.into(), catalog)]),
            catalog_factories,
            catalog: DEFAULT_CATALOG.into(),
            database: DEFAULT_DATABASE.into(),
            views: BTreeMap::new(),
            factories: FactoryRegistry::new(),
            temporary_tables: BTreeSet::new(),
            rows: BTreeMap::new(),
        })))
    }

    fn session(&self) -> MutexGuard<'_, Session> {
        self.0.lock().expect("table session lock poisoned")
    }

    pub fn current_catalog(&self) -> String {
        self.session().catalog.clone()
    }
    pub fn current_database(&self) -> String {
        self.session().database.clone()
    }
    pub fn list_catalogs(&self) -> Vec<String> {
        self.session().catalogs.keys().cloned().collect()
    }

    pub fn catalog(&self, name: &str) -> Result<Arc<dyn Catalog>> {
        self.session()
            .catalogs
            .get(name)
            .cloned()
            .ok_or_else(|| invalid(format!("catalog '{name}' does not exist")))
    }

    pub fn register_catalog(&self, catalog: Arc<dyn Catalog>) -> Result<()> {
        self.register_catalog_if_absent(catalog, false)
    }

    fn register_catalog_if_absent(
        &self,
        catalog: Arc<dyn Catalog>,
        if_not_exists: bool,
    ) -> Result<()> {
        let name = catalog.name().to_owned();
        if name.trim().is_empty() {
            return Err(invalid("catalog name cannot be empty"));
        }
        let mut session = self.session();
        if session.catalogs.contains_key(&name) {
            if if_not_exists {
                return Ok(());
            }
            return Err(invalid(format!("catalog '{name}' already exists")));
        }
        session.catalogs.insert(name, catalog);
        Ok(())
    }

    pub fn catalog_registry(&self) -> CatalogRegistry {
        self.session().catalog_factories.clone()
    }

    pub fn register_catalog_factory(&self, factory: Arc<dyn CatalogFactory>) -> Result<()> {
        self.catalog_registry().register_catalog_factory(factory)
    }

    pub fn unregister_catalog_factory(&self, id: &str) -> Result<()> {
        self.catalog_registry().unregister_catalog_factory(id)
    }

    pub fn list_catalog_factories(&self) -> Vec<String> {
        self.catalog_registry().list_catalog_factories()
    }

    /// Create and register a catalog using the same options as CREATE CATALOG.
    pub fn create_catalog(
        &self,
        name: &str,
        options: impl Borrow<BTreeMap<String, String>>,
    ) -> Result<()> {
        self.create_catalog_with_options(name, options.borrow(), false)
    }

    /// With `if_not_exists`, skip factory invocation when the name is already registered.
    pub fn create_catalog_with_options(
        &self,
        name: &str,
        options: &BTreeMap<String, String>,
        if_not_exists: bool,
    ) -> Result<()> {
        // Avoid opening a metastore on a no-op. Recheck after the plugin
        // returns, since another session handle may have registered the name.
        if self.session().catalogs.contains_key(name) {
            if if_not_exists {
                return Ok(());
            }
            return Err(invalid(format!("catalog '{name}' already exists")));
        }
        let catalog = self.catalog_registry().create_catalog(name, options)?;
        self.register_catalog_if_absent(catalog, if_not_exists)
    }

    /// Unregister a catalog and forget its session objects. External metadata
    /// remains in the metastore and can be reopened under another name.
    pub fn drop_catalog(&self, name: &str, ignore_if_not_exists: bool) -> Result<()> {
        if name.trim().is_empty() {
            return Err(invalid("catalog name cannot be empty"));
        }
        let mut session = self.session();
        if session.catalog == name {
            return Err(invalid(format!(
                "cannot drop catalog '{name}' currently in use"
            )));
        }
        let Some(catalog) = session.catalogs.remove(name) else {
            return if ignore_if_not_exists {
                Ok(())
            } else {
                Err(invalid(format!("catalog '{name}' does not exist")))
            };
        };
        session.rows.retain(|id, _| id.catalog != name);
        session.views.retain(|id, _| id.catalog != name);
        session.temporary_tables.retain(|id| id.catalog != name);
        drop(session);
        drop(catalog);
        Ok(())
    }

    pub fn use_catalog(&self, name: &str) -> Result<()> {
        let catalog = self.catalog(name)?;
        let database = catalog.default_database().to_owned();
        let mut session = self.session();
        if !session
            .catalogs
            .get(name)
            .is_some_and(|c| Arc::ptr_eq(&catalog, c))
        {
            return Err(invalid("catalog changed while switching catalog"));
        }
        session.catalog = name.into();
        session.database = database;
        Ok(())
    }

    pub async fn use_database(&self, name: &str) -> Result<()> {
        let current = self.current_catalog();
        let databases = self.catalog(&current)?.list_databases().await?;
        if !databases.iter().any(|db| db == name) {
            return Err(invalid(format!(
                "database '{current}.{name}' does not exist"
            )));
        }
        let mut session = self.session();
        if session.catalog != current {
            return Err(invalid("catalog changed while switching database"));
        }
        session.database = name.into();
        Ok(())
    }

    pub fn resolve_path(&self, path: &str) -> Result<ObjectIdentifier> {
        let parts: Vec<_> = path.split('.').map(str::trim).collect();
        let session = self.session();
        if parts.iter().any(|s| s.is_empty()) {
            return Err(invalid(format!("invalid table path '{path}'")));
        }
        let id = match parts.as_slice() {
            [table] => ObjectIdentifier::new(&session.catalog, &session.database, *table),
            [db, table] => ObjectIdentifier::new(&session.catalog, *db, *table),
            [catalog, db, table] => ObjectIdentifier::new(*catalog, *db, *table),
            _ => return Err(invalid(format!("invalid table path '{path}'"))),
        };
        if !session.catalogs.contains_key(&id.catalog) {
            return Err(invalid(format!("catalog '{}' does not exist", id.catalog)));
        }
        Ok(id)
    }

    pub async fn create_table(&self, path: &str, definition: CatalogTable) -> Result<()> {
        let id = self.resolve_path(path)?;
        self.create_table_at(id, definition, false, false).await?;
        Ok(())
    }

    async fn create_table_at(
        &self,
        id: ObjectIdentifier,
        definition: CatalogTable,
        is_temporary: bool,
        if_not_exists: bool,
    ) -> Result<ObjectIdentifier> {
        let catalog = self.catalog(&id.catalog)?;
        if if_not_exists && catalog.get_table(&id.database, &id.object).await?.is_some() {
            return Ok(id);
        }
        validate_schema(&definition.schema)?;
        let context = DynamicTableFactoryContext::new(id, definition).with_temporary(is_temporary);
        if context.options().contains_key(CONNECTOR) {
            FactoryUtil::validate_table_options(&self.factory_registry(), &context)?;
        }
        let id = context.object_identifier;
        catalog
            .create_table(
                &id.database,
                &id.object,
                context.catalog_table,
                if_not_exists,
            )
            .await?;
        let mut session = self.session();
        session.rows.remove(&id);
        if is_temporary {
            session.temporary_tables.insert(id.clone());
        } else {
            session.temporary_tables.remove(&id);
        }
        Ok(id)
    }

    pub async fn drop_table(&self, path: &str) -> Result<()> {
        self.drop_table_with_options(path, false, false).await
    }

    async fn drop_table_with_options(
        &self,
        path: &str,
        temporary_only: bool,
        if_exists: bool,
    ) -> Result<()> {
        let id = self.resolve_path(path)?;
        {
            let session = self.session();
            if session.views.contains_key(&id) {
                return Err(invalid(format!("drop the temporary view '{path}' first")));
            }
            if temporary_only && !session.temporary_tables.contains(&id) {
                if if_exists {
                    return Ok(());
                }
                return Err(invalid(format!("temporary table '{path}' does not exist")));
            }
        }
        self.catalog(&id.catalog)?
            .drop_table(&id.database, &id.object, if_exists)
            .await?;
        let mut session = self.session();
        session.rows.remove(&id);
        session.temporary_tables.remove(&id);
        Ok(())
    }

    pub fn from_values(&self, schema: Schema, rows: Vec<RowData>) -> Result<Table> {
        validate_schema(&schema)?;
        for row in &rows {
            validate_row(&schema, row)?;
        }
        Ok(Table::new(self, schema, rows))
    }

    async fn table_context(&self, id: &ObjectIdentifier) -> Result<DynamicTableFactoryContext> {
        let table = self
            .catalog(&id.catalog)?
            .get_table(&id.database, &id.object)
            .await?
            .ok_or_else(|| invalid(format!("table '{}' does not exist", qualified(id))))?;
        let is_temporary = self.session().temporary_tables.contains(id);
        Ok(DynamicTableFactoryContext::new(id.clone(), table).with_temporary(is_temporary))
    }

    pub async fn from_table(&self, path: &str) -> Result<Table> {
        self.read_table(path, &[]).await
    }

    async fn read_table(&self, path: &str, projection: &[Expression]) -> Result<Table> {
        let id = self.resolve_path(path)?;
        if let Some(data) = self.session().views.get(&id).cloned() {
            return Ok(Table {
                env: self.clone(),
                data,
            });
        }
        let context = self.table_context(&id).await?;
        // Check names before opening a connector or copying session rows.
        for column in projection {
            column.bind(context.schema())?;
        }
        let rows = if context.options().contains_key(CONNECTOR) {
            let source =
                FactoryUtil::create_dynamic_table_source(&self.factory_registry(), &context)?;
            let mode = source.changelog_mode();
            let rows = source.scan_rows()?;
            if let Some(row) = rows.iter().find(|row| !mode.contains(&row.kind)) {
                return Err(invalid(format!(
                    "source for '{}' produced an undeclared row kind {:?}",
                    qualified(&id),
                    row.kind
                )));
            }
            rows
        } else {
            self.session().rows.get(&id).cloned().unwrap_or_default()
        };
        self.from_values(context.catalog_table.schema, rows)
    }

    pub fn create_temporary_view(&self, path: &str, table: impl Borrow<Table>) -> Result<()> {
        let id = self.resolve_path(path)?;
        let mut session = self.session();
        if session.views.contains_key(&id) {
            return Err(invalid(format!("temporary view '{path}' already exists")));
        }
        session.views.insert(id, table.borrow().data.clone());
        Ok(())
    }

    pub fn drop_temporary_view(&self, path: &str) -> Result<()> {
        let id = self.resolve_path(path)?;
        self.session()
            .views
            .remove(&id)
            .ok_or_else(|| invalid(format!("temporary view '{path}' does not exist")))?;
        Ok(())
    }

    pub fn create_statement_set(&self) -> StatementSet {
        StatementSet {
            env: self.clone(),
            inserts: Vec::new(),
        }
    }

    pub async fn execute_insert(
        &self,
        target_table: &str,
        table: impl Borrow<Table>,
    ) -> Result<TableResult> {
        self.create_statement_set()
            .add_insert(target_table, table)?
            .execute()
            .await
    }
}

fn qualified(id: &ObjectIdentifier) -> String {
    format!("{}.{}.{}", id.catalog, id.database, id.object)
}

/// A batch of inserts. Paths are bound at add time. Execution consumes the
/// pending statements and validates every target before publishing any rows.
pub struct StatementSet {
    env: TableEnvironment,
    inserts: Vec<(ObjectIdentifier, TableResult)>,
}

struct InsertTarget {
    index: usize,
    schema: Schema,
    sink: Option<Box<dyn DynamicTableSink>>,
}

impl InsertTarget {
    fn validate(&self, id: &ObjectIdentifier, source: &TableResult) -> Result<()> {
        if !self.schema.columns.iter().map(|c| &c.data_type).eq(source
            .schema()
            .columns
            .iter()
            .map(|c| &c.data_type))
        {
            return Err(invalid(format!(
                "incompatible schema for table '{}'",
                qualified(id)
            )));
        }
        let mut requested = ChangelogMode::new_builder();
        for row in source.rows() {
            validate_row(&self.schema, row)?;
            if self.sink.is_some() {
                requested.add_contained_kind(row.kind);
            }
        }
        if let Some(sink) = &self.sink {
            if !source.rows().is_empty() {
                let mode = requested.build()?;
                let accepted = sink.changelog_mode(&mode);
                if let Some(kind) = mode.kinds().iter().find(|kind| !accepted.contains(kind)) {
                    return Err(invalid(format!(
                        "sink for '{}' does not accept row kind {kind:?}",
                        qualified(id)
                    )));
                }
            }
        }
        Ok(())
    }
}

impl StatementSet {
    pub fn add_insert(
        &mut self,
        target_table: &str,
        table: impl Borrow<Table>,
    ) -> Result<&mut Self> {
        let id = self.env.resolve_path(target_table)?;
        self.inserts.push((id, table.borrow().data.clone()));
        Ok(self)
    }

    /// Returns a single row of BIGINT affected-row counts in target order.
    pub async fn execute(&mut self) -> Result<TableResult> {
        if self.inserts.is_empty() {
            return Err(invalid("statement set is empty"));
        }
        let inserts = std::mem::take(&mut self.inserts);
        let mut columns = Vec::new();
        let mut targets = BTreeMap::new();
        for (id, source) in &inserts {
            let target = match targets.entry(id) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let context = self.env.table_context(id).await?;
                    let sink = if context.options().contains_key(CONNECTOR) {
                        Some(FactoryUtil::create_dynamic_table_sink(
                            &self.env.factory_registry(),
                            &context,
                        )?)
                    } else {
                        None
                    };
                    let index = columns.len();
                    columns.push(Column::new(qualified(id), LogicalType::BigInt).not_null());
                    entry.insert(InsertTarget {
                        index,
                        schema: context.catalog_table.schema,
                        sink,
                    })
                }
            };
            target.validate(id, source)?;
        }
        {
            let session = self.env.session();
            if let Some(id) = targets.keys().find(|id| session.views.contains_key(**id)) {
                return Err(invalid(format!(
                    "cannot insert into temporary view '{}'",
                    qualified(id)
                )));
            }
        }

        // External writes have no rollback contract. Defer all local writes
        // until every sink has succeeded, and never call a sink under the lock.
        let mut counts = vec![0_i64; columns.len()];
        for (id, source) in &inserts {
            let target = &targets[id];
            let written = match &target.sink {
                Some(sink) => sink.write_rows(source.rows())?,
                None => source.row_count() as u64,
            };
            let count = &mut counts[target.index];
            *count = i64::try_from(written)
                .ok()
                .and_then(|n| count.checked_add(n))
                .ok_or_else(|| {
                    invalid(format!(
                        "affected row count overflow for '{}'",
                        qualified(id)
                    ))
                })?;
        }
        let mut session = self.env.session();
        for (id, source) in &inserts {
            if targets[id].sink.is_none() {
                session
                    .rows
                    .entry(id.clone())
                    .or_default()
                    .extend_from_slice(source.rows());
            }
        }
        let row = RowData::insert(counts.into_iter().map(FieldValue::BigInt).collect());
        Ok(TableResult::new(Schema::new(columns), vec![row]))
    }
}
