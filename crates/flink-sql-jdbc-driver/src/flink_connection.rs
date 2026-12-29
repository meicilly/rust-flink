use crate::{
    http_client::missing_endpoint, invalid, quote_string, state, DriverUri, ErrorCode,
    FlinkPreparedStatement, FlinkStatement, Properties, RestClient, Result,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::sync::Mutex;
use uuid::Uuid;

const CATALOG: &str = "table.builtin-catalog-name";
const DATABASE: &str = "table.builtin-database-name";

#[derive(Debug)]
struct Session {
    client: RestClient,
    handle: Uuid,
    closed: AtomicBool,
    // The bounded Rust REST implementation has neither configure-session
    // nor GET session. Supply changed properties in executionConfig there.
    bounded: bool,
    properties: Mutex<Properties>,
}

/// All clones refer to the same gateway session. Closing any clone closes it
/// for all statements and results, including rows already buffered locally.
///
/// The bounded gateway has a single physical catalog and database. It accepts
/// the built-in name properties but only its default namespace is resolvable.
/// Full gateways use USE CATALOG, USE and SHOW CURRENT directly.
#[derive(Debug, Clone)]
pub struct FlinkConnection(Arc<Session>);

impl FlinkConnection {
    pub(crate) async fn open(uri: DriverUri) -> Result<Self> {
        let client = RestClient::new(&uri);
        let bounded = match client.advertised_versions().await {
            Ok(versions) if versions.iter().any(|v| v.eq_ignore_ascii_case("v2")) => false,
            Ok(_) => return Err(invalid("SQL Gateway does not advertise REST v2")),
            Err(e) if missing_endpoint(&e) => true,
            Err(e) => return Err(e),
        };
        let mut properties = uri.properties;
        if bounded {
            if let Some(catalog) = &uri.catalog {
                properties.insert(CATALOG.into(), catalog.clone());
            }
            if let Some(database) = &uri.database {
                properties.insert(DATABASE.into(), database.clone());
            }
        }
        let handle = client.open_session(&properties).await?;
        let connection = Self(Arc::new(Session {
            client,
            handle,
            closed: AtomicBool::new(false),
            bounded,
            properties: Mutex::new(properties),
        }));
        if !bounded {
            let init = async {
                if let Some(catalog) = uri.catalog {
                    connection.set_catalog(&catalog).await?;
                }
                if let Some(database) = uri.database {
                    connection.set_schema(&database).await?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = init {
                let _ = connection.close().await;
                return Err(error);
            }
        }
        Ok(connection)
    }

    pub fn session_handle(&self) -> Uuid {
        self.0.handle
    }

    pub(crate) fn client(&self) -> &RestClient {
        &self.0.client
    }

    pub(crate) fn ensure_open(&self) -> Result<()> {
        if self.is_closed() {
            return Err(state("Connection is closed"));
        }
        Ok(())
    }

    pub fn create_statement(&self) -> Result<FlinkStatement> {
        self.ensure_open()?;
        Ok(FlinkStatement::new(self.clone()))
    }

    pub fn prepare_statement(&self, sql: &str) -> Result<FlinkPreparedStatement> {
        FlinkPreparedStatement::new(self.create_statement()?, sql)
    }

    pub fn is_closed(&self) -> bool {
        self.0.closed.load(Ordering::Acquire)
    }

    pub async fn is_valid(&self) -> Result<bool> {
        if self.is_closed() {
            return Ok(false);
        }
        match self.client().heartbeat(self.session_handle()).await {
            Ok(()) => Ok(!self.is_closed()),
            Err(e) if matches!(e.code(), ErrorCode::State | ErrorCode::Network) => Ok(false),
            Err(e) => Err(e),
        }
    }

    pub async fn close(&self) -> Result<()> {
        let _guard = self.0.properties.lock().await;
        if self.is_closed() {
            return Ok(());
        }
        match self.client().close_session(self.session_handle()).await {
            Ok(()) => {}
            Err(e) if e.message.starts_with("HTTP 404: Unknown session ") => {}
            Err(e) => return Err(e),
        }
        self.0.closed.store(true, Ordering::Release);
        Ok(())
    }

    pub async fn get_client_properties(&self) -> Result<Properties> {
        let properties = self.0.properties.lock().await;
        self.ensure_open()?;
        if self.0.bounded {
            self.client().check_session(self.session_handle()).await?;
            Ok(properties.clone())
        } else {
            self.client()
                .get_session_config(self.session_handle())
                .await
        }
    }

    pub async fn get_client_info(&self, name: &str) -> Result<Option<String>> {
        Ok(self.get_client_properties().await?.remove(name))
    }

    pub async fn set_client_info(&self, name: &str, value: &str) -> Result<()> {
        if name.trim().is_empty() {
            return Err(invalid("Empty property name"));
        }
        let sql = format!("SET {}={};", quote_string(name), quote_string(value));
        self.configure(name, value, &sql).await
    }

    pub async fn set_catalog(&self, catalog: &str) -> Result<()> {
        self.set_namespace(CATALOG, "USE CATALOG", catalog).await
    }

    pub async fn set_schema(&self, database: &str) -> Result<()> {
        self.set_namespace(DATABASE, "USE", database).await
    }

    async fn set_namespace(&self, property: &str, command: &str, value: &str) -> Result<()> {
        if value.trim().is_empty() || value.contains('\0') {
            return Err(invalid("Expected a nonempty catalog or database name"));
        }
        let sql = format!("{command} `{}`;", value.replace('`', "``"));
        self.configure(property, value, &sql).await
    }

    async fn configure(&self, property: &str, value: &str, sql: &str) -> Result<()> {
        let mut properties = self.0.properties.lock().await;
        self.ensure_open()?;
        if self.0.bounded {
            self.client().check_session(self.session_handle()).await?;
            properties.insert(property.into(), value.into());
        } else {
            self.client()
                .configure_session(self.session_handle(), sql)
                .await?;
        }
        Ok(())
    }

    pub async fn get_catalog(&self) -> Result<String> {
        self.current(CATALOG, "default_catalog", "SHOW CURRENT CATALOG;")
            .await
    }

    pub async fn get_schema(&self) -> Result<String> {
        self.current(DATABASE, "default_database", "SHOW CURRENT DATABASE;")
            .await
    }

    async fn current(&self, key: &str, default: &str, sql: &str) -> Result<String> {
        if self.0.bounded {
            return Ok(self
                .get_client_info(key)
                .await?
                .unwrap_or_else(|| default.into()));
        }
        let statement = self.create_statement()?;
        let result = async {
            statement.execute(sql).await?;
            let rows = statement.get_result_set()?;
            if !rows.next().await? {
                return Err(state("Missing current namespace"));
            }
            let name = rows
                .get_string(1)?
                .ok_or_else(|| state("NULL current namespace"))?;
            if rows.next().await? {
                return Err(state("Multiple current namespaces"));
            }
            Ok(name)
        }
        .await;
        let closed = statement.close().await;
        let name = result?;
        closed?;
        Ok(name)
    }

    pub(crate) async fn submit(&self, sql: &str) -> Result<Uuid> {
        let properties = self.0.properties.lock().await;
        self.ensure_open()?;
        let empty = Properties::new();
        let config = if self.0.bounded { &*properties } else { &empty };
        self.client()
            .execute_statement(self.session_handle(), sql, config)
            .await
    }
}
