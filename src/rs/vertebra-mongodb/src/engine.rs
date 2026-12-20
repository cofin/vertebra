//! Async `MongoEngine` wrapping `mongodb::Client` with lazy initialization and immediate shutdown.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bson::{Bson, Document, RawDocumentBuf, doc};
use mongodb::Client;
use tokio::sync::OnceCell;

use crate::bson_decode::DecodeOptions;
use crate::config::{MongoClientConfig, redact_uri};
use crate::cursor::MongoCursorHandle;
use crate::error::MongoError;
use crate::tls_ca::TempCaFile;

/// Parameters for [`MongoEngine::find`].
#[derive(Clone, Debug)]
pub struct FindParams {
    pub database: Option<String>,
    pub collection: String,
    pub filter: Document,
    pub projection: Option<Document>,
    pub sort: Option<Document>,
    pub limit: Option<i64>,
    pub skip: Option<u64>,
    pub max_time_ms: Option<u64>,
    pub batch_size: Option<u32>,
}

/// Parameters for [`MongoEngine::aggregate`].
#[derive(Clone, Debug)]
pub struct AggregateParams {
    pub database: Option<String>,
    pub collection: Option<String>,
    pub pipeline: Vec<Document>,
    pub max_time_ms: Option<u64>,
    pub allow_disk_use: Option<bool>,
    pub batch_size: Option<u32>,
}

struct InitializedClient {
    client: Client,
    _ca_file: Option<Arc<TempCaFile>>,
}

/// Pure-Rust async MongoDB execution engine owning lazy `mongodb::Client` initialization and
/// temporary CA file lifetime.
pub struct MongoEngine {
    config: Arc<MongoClientConfig>,
    uri_default_database: Option<String>,
    state: OnceCell<InitializedClient>,
    closed: AtomicBool,
}

fn percent_decode_segment(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| segment.to_string())
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn extract_uri_default_database(uri: &str) -> Option<String> {
    let lower = uri.to_ascii_lowercase();
    let after_scheme = if lower.starts_with("mongodb+srv://") {
        &uri["mongodb+srv://".len()..]
    } else if lower.starts_with("mongodb://") {
        &uri["mongodb://".len()..]
    } else {
        return None;
    };

    let slash_idx = after_scheme.find('/')?;
    let path_and_rest = &after_scheme[slash_idx + 1..];
    let path_end = path_and_rest
        .find(['?', '#'])
        .unwrap_or(path_and_rest.len());
    let raw_db = &path_and_rest[..path_end];
    let segment = raw_db.split('/').next().unwrap_or("");
    if segment.is_empty() {
        return None;
    }
    Some(percent_decode_segment(segment))
}

impl MongoEngine {
    /// Validate `config` without performing network I/O and construct a lazily initialized engine.
    pub fn new(config: MongoClientConfig) -> Result<Self, MongoError> {
        config.validate()?;
        let uri_default_database = extract_uri_default_database(&config.uri);
        Ok(Self {
            config: Arc::new(config),
            uri_default_database,
            state: OnceCell::new(),
            closed: AtomicBool::new(false),
        })
    }

    /// Return `true` after [`Self::close`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return the configured BSON decoding options.
    #[inline]
    pub fn decode_options(&self) -> DecodeOptions {
        self.config.decode_options
    }

    /// Return the configured URI with any embedded password masked.
    pub fn redacted_uri(&self) -> String {
        redact_uri(&self.config.uri)
    }

    #[inline]
    fn check_open(&self) -> Result<(), MongoError> {
        if self.is_closed() {
            return Err(MongoError::interface("MongoDB client is closed"));
        }
        Ok(())
    }

    /// Resolve the target database using precedence: `override_db`, `config.default_database`,
    /// URI default database (`ClientOptions::default_database`), else `ImproperConfiguration`.
    pub fn resolve_database_name(&self, override_db: Option<&str>) -> Result<String, MongoError> {
        if let Some(db) = override_db
            && !db.is_empty()
        {
            return Ok(db.to_string());
        }
        if let Some(ref db) = self.config.default_database
            && !db.is_empty()
        {
            return Ok(db.clone());
        }
        if let Some(init) = self.state.get()
            && let Some(db) = init.client.default_database()
            && !db.name().is_empty()
        {
            return Ok(db.name().to_string());
        }
        if let Some(ref db) = self.uri_default_database
            && !db.is_empty()
        {
            return Ok(db.clone());
        }
        Err(MongoError::config(
            "no database specified; pass `database`, configure `default_database`, or include a database name in the MongoDB URI",
        ))
    }

    /// Lazily construct and return the underlying [`mongodb::Client`].
    pub(crate) async fn ensure_client(&self) -> Result<&Client, MongoError> {
        self.check_open()?;
        let init = self
            .state
            .get_or_try_init(|| async {
                self.check_open()?;
                let (options, ca_file) = self.config.build_client_options().await?;
                let client = Client::with_options(options).map_err(MongoError::from)?;
                Ok::<InitializedClient, MongoError>(InitializedClient {
                    client,
                    _ca_file: ca_file,
                })
            })
            .await?;
        if self.is_closed() {
            init.client.clone().shutdown().immediate(true).await;
            return Err(MongoError::interface("MongoDB client is closed"));
        }
        Ok(&init.client)
    }

    /// Enforce `config.socket_timeout_ms` on an async MongoDB operation when configured.
    async fn with_socket_timeout<T, F>(&self, fut: F) -> Result<T, MongoError>
    where
        F: Future<Output = Result<T, MongoError>>,
    {
        crate::cursor::run_with_socket_timeout(self.config.socket_timeout_ms, fut).await
    }

    /// Execute `{ "ping": 1 }` against `database` (defaulting to `"admin"` when unset).
    pub async fn ping(&self, database: Option<&str>) -> Result<bool, MongoError> {
        let client = self.ensure_client().await?;
        let db_name = self
            .resolve_database_name(database)
            .unwrap_or_else(|_| "admin".to_string());
        let reply = self
            .with_socket_timeout(async {
                client
                    .database(&db_name)
                    .run_command(doc! { "ping": 1 })
                    .await
                    .map_err(MongoError::from)
            })
            .await?;
        let ok = match reply.get("ok") {
            Some(Bson::Double(v)) => *v != 0.0,
            Some(Bson::Int32(v)) => *v != 0,
            Some(Bson::Int64(v)) => *v != 0,
            Some(Bson::Boolean(v)) => *v,
            _ => true,
        };
        Ok(ok)
    }

    /// Run a database-level command document and return the server reply document.
    pub async fn run_command(
        &self,
        database: Option<&str>,
        command: Document,
    ) -> Result<Document, MongoError> {
        let client = self.ensure_client().await?;
        let db_name = self.resolve_database_name(database)?;
        self.with_socket_timeout(async {
            client
                .database(&db_name)
                .run_command(command)
                .await
                .map_err(MongoError::from)
        })
        .await
    }

    /// Run an already-validated raw BSON command buffer and return the decoded reply document
    /// without re-serializing the reply to bytes.
    pub(crate) async fn run_raw_command_doc(
        &self,
        database: Option<&str>,
        raw_cmd: RawDocumentBuf,
    ) -> Result<Document, MongoError> {
        let client = self.ensure_client().await?;
        let db_name = self.resolve_database_name(database)?;
        self.with_socket_timeout(async {
            client
                .database(&db_name)
                .run_raw_command(raw_cmd)
                .await
                .map_err(MongoError::from)
        })
        .await
    }

    /// Validate and run a raw BSON command buffer, returning the server reply as raw BSON bytes.
    pub async fn run_raw_command(
        &self,
        database: Option<&str>,
        command_bytes: Vec<u8>,
    ) -> Result<Vec<u8>, MongoError> {
        self.check_open()?;
        let raw_cmd = RawDocumentBuf::from_bytes(command_bytes).map_err(MongoError::from)?;
        for entry in raw_cmd.iter() {
            let _ = entry.map_err(MongoError::from)?;
        }
        let db_name = self.resolve_database_name(database)?;
        let reply = self.run_raw_command_doc(Some(&db_name), raw_cmd).await?;
        reply.to_vec().map_err(MongoError::from)
    }

    /// Run an already-validated raw BSON cursor-producing command and return a raw-BSON
    /// [`MongoCursorHandle`].
    pub(crate) async fn run_raw_cursor_command(
        &self,
        database: Option<&str>,
        raw_cmd: RawDocumentBuf,
        batch_size: Option<u32>,
    ) -> Result<MongoCursorHandle, MongoError> {
        let client = self.ensure_client().await?;
        let db_name = self.resolve_database_name(database)?;
        let db = client.database(&db_name);
        let mut action = db.run_raw_cursor_command(raw_cmd);
        if let Some(bs) = batch_size {
            action = action.batch_size(bs);
        }
        let cursor = self
            .with_socket_timeout(async { action.await.map_err(MongoError::from) })
            .await?
            .with_type::<RawDocumentBuf>();
        Ok(MongoCursorHandle::from_cursor(
            cursor,
            None,
            self.config.socket_timeout_ms,
        ))
    }

    /// Run an aggregation pipeline at database scope (`collection == None`) or collection scope.
    pub async fn aggregate(
        &self,
        params: AggregateParams,
    ) -> Result<MongoCursorHandle, MongoError> {
        self.check_open()?;
        if let Some(ref coll) = params.collection
            && coll.is_empty()
        {
            return Err(MongoError::config(
                "collection name must not be empty when specified for aggregate",
            ));
        }
        let db_name = self.resolve_database_name(params.database.as_deref())?;
        let client = self.ensure_client().await?;
        let db = client.database(&db_name);

        let cursor = if let Some(ref coll_name) = params.collection {
            let coll = db.collection::<RawDocumentBuf>(coll_name);
            let mut action = coll
                .aggregate(params.pipeline)
                .with_type::<RawDocumentBuf>();
            if let Some(ms) = params.max_time_ms {
                action = action.max_time(Duration::from_millis(ms));
            }
            if let Some(allow_disk_use) = params.allow_disk_use {
                action = action.allow_disk_use(allow_disk_use);
            }
            if let Some(bs) = params.batch_size {
                action = action.batch_size(bs);
            }
            self.with_socket_timeout(async { action.await.map_err(MongoError::from) })
                .await?
        } else {
            let mut action = db.aggregate(params.pipeline).with_type::<RawDocumentBuf>();
            if let Some(ms) = params.max_time_ms {
                action = action.max_time(Duration::from_millis(ms));
            }
            if let Some(allow_disk_use) = params.allow_disk_use {
                action = action.allow_disk_use(allow_disk_use);
            }
            if let Some(bs) = params.batch_size {
                action = action.batch_size(bs);
            }
            self.with_socket_timeout(async { action.await.map_err(MongoError::from) })
                .await?
        };

        Ok(MongoCursorHandle::from_cursor(
            cursor,
            None,
            self.config.socket_timeout_ms,
        ))
    }

    /// Execute a collection `find` query and return a raw-BSON [`MongoCursorHandle`].
    pub async fn find(&self, params: FindParams) -> Result<MongoCursorHandle, MongoError> {
        self.check_open()?;
        if params.collection.is_empty() {
            return Err(MongoError::config(
                "collection name must not be empty for find",
            ));
        }
        let db_name = self.resolve_database_name(params.database.as_deref())?;
        let client = self.ensure_client().await?;
        let coll = client
            .database(&db_name)
            .collection::<RawDocumentBuf>(&params.collection);

        let projection = params.projection.clone();
        let mut action = coll.find(params.filter);
        if let Some(proj) = params.projection {
            action = action.projection(proj);
        }
        if let Some(sort) = params.sort {
            action = action.sort(sort);
        }
        if let Some(limit) = params.limit {
            action = action.limit(limit);
        }
        if let Some(skip) = params.skip {
            action = action.skip(skip);
        }
        if let Some(ms) = params.max_time_ms {
            action = action.max_time(Duration::from_millis(ms));
        }
        if let Some(bs) = params.batch_size {
            action = action.batch_size(bs);
        }

        let cursor = self
            .with_socket_timeout(async { action.await.map_err(MongoError::from) })
            .await?;
        Ok(MongoCursorHandle::from_cursor(
            cursor,
            projection,
            self.config.socket_timeout_ms,
        ))
    }

    /// List databases visible to the client, optionally returning name-only documents.
    pub async fn list_databases(
        &self,
        filter: Option<Document>,
        name_only: Option<bool>,
    ) -> Result<Vec<Document>, MongoError> {
        let client = self.ensure_client().await?;
        if name_only == Some(true) {
            let mut action = client.list_database_names();
            if let Some(f) = filter {
                action = action.filter(f);
            }
            let names = self
                .with_socket_timeout(async { action.await.map_err(MongoError::from) })
                .await?;
            return Ok(names
                .into_iter()
                .map(|name| doc! { "name": name })
                .collect());
        }

        let mut action = client.list_databases();
        if let Some(f) = filter {
            action = action.filter(f);
        }
        let specs = self
            .with_socket_timeout(async { action.await.map_err(MongoError::from) })
            .await?;
        specs
            .iter()
            .map(|spec| bson::serialize_to_document(spec).map_err(MongoError::from))
            .collect()
    }

    /// List collections in `database` as [`bson::Document`] entries.
    pub async fn list_collections(
        &self,
        database: Option<&str>,
        filter: Option<Document>,
        name_only: Option<bool>,
        batch_size: Option<u32>,
    ) -> Result<Vec<Document>, MongoError> {
        let client = self.ensure_client().await?;
        let db_name = self.resolve_database_name(database)?;
        let db = client.database(&db_name);

        if name_only == Some(true) {
            let mut action = db.list_collection_names();
            if let Some(f) = filter {
                action = action.filter(f);
            }
            if let Some(bs) = batch_size {
                action = action.batch_size(bs);
            }
            let names = self
                .with_socket_timeout(async { action.await.map_err(MongoError::from) })
                .await?;
            return Ok(names
                .into_iter()
                .map(|name| doc! { "name": name })
                .collect());
        }

        let mut action = db.list_collections();
        if let Some(f) = filter {
            action = action.filter(f);
        }
        if let Some(bs) = batch_size {
            action = action.batch_size(bs);
        }
        let mut cursor = self
            .with_socket_timeout(async { action.await.map_err(MongoError::from) })
            .await?;
        let mut out = Vec::new();
        while self
            .with_socket_timeout(async { cursor.advance().await.map_err(MongoError::from) })
            .await?
        {
            let doc = Document::try_from(cursor.current()).map_err(MongoError::from)?;
            out.push(doc);
        }
        Ok(out)
    }

    /// List collection names in `database`.
    pub async fn list_collection_names(
        &self,
        database: Option<&str>,
        filter: Option<Document>,
    ) -> Result<Vec<String>, MongoError> {
        let client = self.ensure_client().await?;
        let db_name = self.resolve_database_name(database)?;
        let db = client.database(&db_name);
        let mut action = db.list_collection_names();
        if let Some(f) = filter {
            action = action.filter(f);
        }
        self.with_socket_timeout(async { action.await.map_err(MongoError::from) })
            .await
    }

    /// Idempotently close the engine using `shutdown().immediate(true)` so open cursor handles
    /// never block shutdown.
    pub async fn close(&self) {
        let was_closed = self.closed.swap(true, Ordering::AcqRel);
        if !was_closed && let Some(init) = self.state.get() {
            init.client.clone().shutdown().immediate(true).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_for(uri: &str) -> MongoClientConfig {
        MongoClientConfig {
            uri: uri.to_string(),
            ..MongoClientConfig::default()
        }
    }

    #[test]
    fn test_new_validates_without_network() {
        let engine = MongoEngine::new(config_for("mongodb://user:secret@127.0.0.1:1/app"))
            .expect("build engine without network");
        assert!(!engine.is_closed());
        assert_eq!(engine.redacted_uri(), "mongodb://user:***@127.0.0.1:1/app");
    }

    #[tokio::test]
    async fn test_closed_engine_returns_interface_error() {
        let engine = MongoEngine::new(config_for("mongodb://127.0.0.1:1/app")).unwrap();
        engine.close().await;
        engine.close().await;
        assert!(engine.is_closed());

        assert!(matches!(
            engine.ping(None).await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            engine.run_command(None, doc! { "ping": 1 }).await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            engine
                .find(FindParams {
                    database: None,
                    collection: "items".to_string(),
                    filter: doc! {},
                    projection: None,
                    sort: None,
                    limit: None,
                    skip: None,
                    max_time_ms: None,
                    batch_size: None,
                })
                .await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            engine
                .aggregate(AggregateParams {
                    database: None,
                    collection: Some("items".to_string()),
                    pipeline: vec![],
                    max_time_ms: None,
                    allow_disk_use: None,
                    batch_size: None,
                })
                .await,
            Err(MongoError::Interface { .. })
        ));
        assert!(matches!(
            engine.list_collection_names(None, None).await,
            Err(MongoError::Interface { .. })
        ));
    }

    #[test]
    fn test_resolve_database_name_precedence() {
        let mut cfg = config_for("mongodb://127.0.0.1:1/uri_db?retryWrites=false");
        cfg.default_database = Some("cfg_db".to_string());
        let engine = MongoEngine::new(cfg).unwrap();

        assert_eq!(
            engine.resolve_database_name(Some("override_db")).unwrap(),
            "override_db"
        );
        assert_eq!(engine.resolve_database_name(None).unwrap(), "cfg_db");

        let uri_only =
            MongoEngine::new(config_for("mongodb://127.0.0.1:1/uri_db?retryWrites=false")).unwrap();
        assert_eq!(uri_only.resolve_database_name(None).unwrap(), "uri_db");

        let missing =
            MongoEngine::new(config_for("mongodb://127.0.0.1:1/?retryWrites=false")).unwrap();
        assert!(matches!(
            missing.resolve_database_name(None),
            Err(MongoError::ImproperConfiguration { .. })
        ));
    }

    #[tokio::test]
    async fn test_run_raw_command_rejects_malformed_bson_offline() {
        let engine = MongoEngine::new(config_for("mongodb://127.0.0.1:1/app")).unwrap();
        let err = engine
            .run_raw_command(None, vec![1, 2])
            .await
            .expect_err("malformed BSON must fail offline");
        assert!(matches!(err, MongoError::Data { .. }));
    }

    #[tokio::test]
    async fn test_empty_collection_rejected_on_find() {
        let engine = MongoEngine::new(config_for("mongodb://127.0.0.1:1/app")).unwrap();
        let err = engine
            .find(FindParams {
                database: None,
                collection: String::new(),
                filter: doc! {},
                projection: None,
                sort: None,
                limit: None,
                skip: None,
                max_time_ms: None,
                batch_size: None,
            })
            .await
            .expect_err("empty collection must fail");
        assert!(matches!(err, MongoError::ImproperConfiguration { .. }));
    }

    #[tokio::test]
    async fn test_close_returns_while_cursor_handle_alive() {
        let mut cfg = config_for("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200");
        cfg.server_selection_timeout_ms = 200;
        let engine = MongoEngine::new(cfg).unwrap();

        let _client = engine
            .ensure_client()
            .await
            .expect("initialize mongodb::Client");
        let live_cursor_guard = MongoCursorHandle::new_closed(None);

        let result = tokio::time::timeout(Duration::from_secs(5), engine.close()).await;
        assert!(result.is_ok(), "engine.close() must return promptly");
        assert!(live_cursor_guard.is_closed());
        assert!(engine.is_closed());
    }

    #[tokio::test]
    async fn test_socket_timeout_ms_bounds_stalled_operations() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accept_task = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let mut cfg = config_for(&format!(
            "mongodb://127.0.0.1:{port}/app?directConnection=true"
        ));
        cfg.server_selection_timeout_ms = 5_000;
        cfg.connect_timeout_ms = Some(5_000);
        cfg.socket_timeout_ms = Some(60);
        let engine = MongoEngine::new(cfg).unwrap();

        let started = std::time::Instant::now();
        let err = engine
            .ping(Some("admin"))
            .await
            .expect_err("stalled socket must time out under socket_timeout_ms");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "socket_timeout_ms should abort stalled operation promptly, took {:?}",
            started.elapsed()
        );
        assert!(matches!(
            err,
            MongoError::Operational {
                is_transient: true,
                ..
            }
        ));
        assert!(err.to_string().contains("60 ms"));

        engine.close().await;
        accept_task.abort();
    }
}
