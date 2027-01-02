//! Pluggable catalog and query execution traits for [`crate::pgwire::PgWireServer`].

use std::net::SocketAddr;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use bytes::Bytes;
use vertebra_db::postgres::{Format, TypeCatalog};
use vertebra_db::{ArrowStreamSource, BoxFuture};

use super::error::PgWireError;

/// Authenticated session metadata passed to [`CatalogProvider`] and [`QueryExecutor`].
#[derive(Clone, Debug)]
pub struct SessionInfo {
    /// PostgreSQL startup username (`user` startup parameter).
    pub user: String,
    /// Target database name (`database` startup parameter, defaulting to `user`).
    pub database: String,
    /// Additional startup parameters supplied by the client (`application_name`, etc.).
    pub params: Vec<(String, String)>,
    /// Backend process identifier advertised in `BackendKeyData` and matched by `CancelRequest`.
    pub backend_pid: i32,
    /// `true` when the client upgraded the connection via `SSLRequest` TLS.
    pub is_tls: bool,
    /// Remote TCP peer address when available.
    pub peer_addr: Option<SocketAddr>,
}

/// Prepared statement metadata produced by [`QueryExecutor::prepare`].
#[derive(Clone, Debug)]
pub struct PreparedPlan {
    /// SQL text supplied by `Parse`.
    pub sql: String,
    /// Resolved parameter type OIDs returned in `ParameterDescription`.
    pub param_oids: Vec<u32>,
    /// Optional Arrow result schema returned in `RowDescription` (or `NoData` when `None`).
    pub result_schema: Option<SchemaRef>,
}

/// Outcome returned by [`CatalogProvider::try_handle_catalog_query`],
/// [`QueryExecutor::execute_simple`], or [`QueryExecutor::execute_portal`].
pub enum PgQueryOutcome {
    /// Stream Arrow [`arrow_array::RecordBatch`] rows in `Format::Text` or `Format::Binary`.
    Rows {
        schema: SchemaRef,
        stream: Box<dyn ArrowStreamSource>,
        command_tag: String,
    },
    /// Statement completed without returning rows (e.g. `SET`, `BEGIN`, `INSERT 0 1`).
    CommandComplete { tag: String },
    /// Empty query string (`EmptyQueryResponse`).
    Empty,
}

/// Pluggable PostgreSQL server parameter, type catalog, and metadata query interceptor.
pub trait CatalogProvider: Send + Sync {
    /// Return startup `ParameterStatus` key/value pairs sent after authentication.
    fn server_parameters(&self, session: &SessionInfo) -> Vec<(String, String)>;

    /// Return the session [`TypeCatalog`] used by Arrow-to-PostgreSQL encoders.
    fn type_catalog(&self) -> Arc<TypeCatalog>;

    /// Optionally intercept metadata/session queries (`SELECT version()`, `SET ...`, etc.)
    /// without invoking [`QueryExecutor`].
    fn try_handle_catalog_query(&self, session: &SessionInfo, sql: &str) -> Option<PgQueryOutcome>;
}

/// Default [`CatalogProvider`] advertising PostgreSQL 16 wire compatibility and UTF-8 defaults.
#[derive(Clone, Debug)]
pub struct DefaultCatalogProvider {
    catalog: Arc<TypeCatalog>,
    server_version: String,
}

impl Default for DefaultCatalogProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultCatalogProvider {
    /// Construct a default catalog provider backed by PostgreSQL built-in OIDs.
    #[must_use]
    pub fn new() -> Self {
        Self {
            catalog: Arc::new(TypeCatalog::new_with_builtins()),
            server_version: "16.0 (Vertebra)".to_string(),
        }
    }

    /// Override the `server_version` parameter advertised during startup.
    #[must_use]
    pub fn with_server_version(mut self, version: impl Into<String>) -> Self {
        self.server_version = version.into();
        self
    }
}

impl CatalogProvider for DefaultCatalogProvider {
    fn server_parameters(&self, _session: &SessionInfo) -> Vec<(String, String)> {
        vec![
            ("server_version".to_string(), self.server_version.clone()),
            ("server_encoding".to_string(), "UTF8".to_string()),
            ("client_encoding".to_string(), "UTF8".to_string()),
            ("DateStyle".to_string(), "ISO, MDY".to_string()),
            ("TimeZone".to_string(), "UTC".to_string()),
            ("integer_datetimes".to_string(), "on".to_string()),
            ("standard_conforming_strings".to_string(), "on".to_string()),
        ]
    }

    fn type_catalog(&self) -> Arc<TypeCatalog> {
        Arc::clone(&self.catalog)
    }

    fn try_handle_catalog_query(
        &self,
        _session: &SessionInfo,
        _sql: &str,
    ) -> Option<PgQueryOutcome> {
        None
    }
}

/// Pluggable SQL prepare and execute backend invoked by [`crate::pgwire::PgWireServer`].
pub trait QueryExecutor: Send + Sync {
    /// Prepare a statement for extended-query execution (`Parse`), returning inferred parameter
    /// OIDs and optional result schema for `Describe`.
    fn prepare(
        &self,
        session: &SessionInfo,
        sql: &str,
        param_oids: &[u32],
    ) -> BoxFuture<'_, Result<PreparedPlan, PgWireError>>;

    /// Execute a simple query (`Query('Q')`) whose result rows are streamed in `Format::Text`.
    fn execute_simple(
        &self,
        session: &SessionInfo,
        sql: &str,
    ) -> BoxFuture<'_, Result<PgQueryOutcome, PgWireError>>;

    /// Execute a bound portal (`Execute('E')`) using prepared metadata and wire parameter values.
    fn execute_portal(
        &self,
        session: &SessionInfo,
        plan: &PreparedPlan,
        params: &[Option<Bytes>],
        param_formats: &[Format],
    ) -> BoxFuture<'_, Result<PgQueryOutcome, PgWireError>>;
}
