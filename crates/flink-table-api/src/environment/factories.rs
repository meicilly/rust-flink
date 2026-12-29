use super::TableEnvironment;
use crate::{
    invalid, DecodingFormatFactory, DynamicTableFactoryContext, DynamicTableSink,
    DynamicTableSinkFactory, DynamicTableSource, DynamicTableSourceFactory, EncodingFormatFactory,
    FactoryRegistry, FactoryUtil, ObjectIdentifier, Result,
};
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;

impl TableEnvironment {
    /// A shared handle. Factory callbacks run without holding the session lock.
    pub fn factory_registry(&self) -> FactoryRegistry {
        self.session().factories.clone()
    }

    pub fn register_table_source_factory(
        &self,
        factory: Arc<dyn DynamicTableSourceFactory>,
    ) -> Result<()> {
        self.factory_registry()
            .register_table_source_factory(factory)
    }

    pub fn register_table_sink_factory(
        &self,
        factory: Arc<dyn DynamicTableSinkFactory>,
    ) -> Result<()> {
        self.factory_registry().register_table_sink_factory(factory)
    }

    pub fn register_decoding_format_factory(
        &self,
        factory: Arc<dyn DecodingFormatFactory>,
    ) -> Result<()> {
        self.factory_registry()
            .register_decoding_format_factory(factory)
    }

    pub fn register_encoding_format_factory(
        &self,
        factory: Arc<dyn EncodingFormatFactory>,
    ) -> Result<()> {
        self.factory_registry()
            .register_encoding_format_factory(factory)
    }

    pub fn list_table_source_factories(&self) -> Vec<String> {
        self.factory_registry().list_table_source_factories()
    }

    pub fn list_table_sink_factories(&self) -> Vec<String> {
        self.factory_registry().list_table_sink_factories()
    }

    pub fn list_decoding_format_factories(&self) -> Vec<String> {
        self.factory_registry().list_decoding_format_factories()
    }

    pub fn list_encoding_format_factories(&self) -> Vec<String> {
        self.factory_registry().list_encoding_format_factories()
    }

    /// Blocking entry point for local catalogs. Use the async variant when the
    /// catalog needs the calling executor to make progress.
    pub fn execute_create_table_sql(&self, sql: &str) -> Result<ObjectIdentifier> {
        wait_for_catalog(self.execute_create_table_sql_async(sql))
    }

    pub async fn execute_create_table_sql_async(&self, sql: &str) -> Result<ObjectIdentifier> {
        let ddl = FactoryUtil::parse_create_table_with_options(sql)?;
        let id = self.resolve_path(&ddl.table_path)?;
        let (temporary, if_not_exists) = (ddl.is_temporary, ddl.if_not_exists);
        self.create_table_at(id, ddl.into_catalog_table(), temporary, if_not_exists)
            .await
    }

    async fn connector_context(&self, path: &str) -> Result<DynamicTableFactoryContext> {
        let id = self.resolve_path(path)?;
        if self.session().views.contains_key(&id) {
            return Err(invalid(format!("temporary view '{path}' has no connector")));
        }
        self.table_context(&id).await
    }

    /// Blocking counterpart of [Self::create_dynamic_table_source_async].
    pub fn create_dynamic_table_source(&self, path: &str) -> Result<Box<dyn DynamicTableSource>> {
        wait_for_catalog(self.create_dynamic_table_source_async(path))
    }

    pub async fn create_dynamic_table_source_async(
        &self,
        path: &str,
    ) -> Result<Box<dyn DynamicTableSource>> {
        let context = self.connector_context(path).await?;
        FactoryUtil::create_dynamic_table_source(&self.factory_registry(), &context)
    }

    /// Blocking counterpart of [Self::create_dynamic_table_sink_async].
    pub fn create_dynamic_table_sink(&self, path: &str) -> Result<Box<dyn DynamicTableSink>> {
        wait_for_catalog(self.create_dynamic_table_sink_async(path))
    }

    pub async fn create_dynamic_table_sink_async(
        &self,
        path: &str,
    ) -> Result<Box<dyn DynamicTableSink>> {
        let context = self.connector_context(path).await?;
        FactoryUtil::create_dynamic_table_sink(&self.factory_registry(), &context)
    }
}

// The public Catalog contract is asynchronous. A notifying waker also supports
// catalogs that suspend and complete on another thread.
pub(super) fn wait_for_catalog<T>(future: impl Future<Output = T>) -> T {
    struct Notify(thread::Thread);
    impl Wake for Notify {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Notify(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(result) => return result,
            Poll::Pending => thread::park(),
        }
    }
}
