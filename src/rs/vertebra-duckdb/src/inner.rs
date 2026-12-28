use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use duckdb::core::{LogicalTypeHandle, LogicalTypeId};
use duckdb::types::Value as DuckValue;
use duckdb::{AccessMode, Config, Connection, InterruptHandle, Statement, params_from_iter};
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::ArrowFfiInput;
use vertebra_db::duckdb::DuckdbConfig;

use crate::errors::DuckDBClientError;
use crate::exec::{
    ArrowPayloadMode, execute_statement_on_conn, load_arrow_on_conn, query_arrow_payload_on_conn,
    query_rows_on_conn, stream_arrow_shm_batches_on_conn,
};
use crate::sql::{
    cacheable_single_statement, is_mutating_sql, leading_sql_keyword, normalize_named_sql,
    sql_returns_rows, validate_sql_identifier,
};

/// Maximum number of distinct SQL texts whose facts a pool caches before the cache is cleared.
pub const STATEMENT_FACTS_CAPACITY: usize = 256;
/// Number of prepared statements retained on each connection by default.
pub const DEFAULT_STATEMENT_CACHE_SIZE: usize = 256;
/// Default idle duration before excess reader connections are shrunk opportunistically.
const DEFAULT_IDLE_SHRINK_SECONDS: u64 = 60;

/// Parameter collection accepted by DuckDB statement execution.
#[derive(Clone, Debug, Default)]
pub enum BoundParams {
    /// No bound parameters.
    #[default]
    Empty,
    /// Positional parameters (`?`, `?1`, `$1`).
    Positional(Vec<DuckValue>),
    /// Named parameters (`$name` or `:name`).
    Named(HashMap<String, DuckValue>),
}

impl BoundParams {
    fn effective_sql<'a>(&self, sql: &'a str, named_sql: &'a str) -> &'a str {
        match self {
            Self::Named(_) => named_sql,
            _ => sql,
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::Positional(v) => v.is_empty(),
            Self::Named(m) => m.is_empty(),
        }
    }
}

/// Per-column decoding hint derived from DuckDB logical types.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnHint {
    Plain,
    Json,
    Uuid,
    TimestampTz,
    Nested(Arc<DataType>),
}

pub(crate) fn column_hint_for_field(field: &Field, logical_type: &LogicalTypeHandle) -> ColumnHint {
    if matches!(
        field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && logical_type
        .get_alias()
        .is_some_and(|alias| alias.eq_ignore_ascii_case("JSON"))
    {
        return ColumnHint::Json;
    }
    match logical_type.id() {
        LogicalTypeId::Uuid => ColumnHint::Uuid,
        LogicalTypeId::TimestampTZ => ColumnHint::TimestampTz,
        _ if matches!(
            field.data_type(),
            DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::ListView(_)
                | DataType::LargeListView(_)
                | DataType::Struct(_)
                | DataType::Map(_, _)
                | DataType::Union(_, _)
        ) =>
        {
            ColumnHint::Nested(Arc::new(field.data_type().clone()))
        }
        _ => ColumnHint::Plain,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NamedMemoryEngineSettings {
    read_only: bool,
    custom_config: BTreeMap<String, String>,
}

struct NamedMemorySeed {
    settings: NamedMemoryEngineSettings,
    seed: Mutex<Connection>,
}

static NAMED_MEMORY_REGISTRY: OnceLock<Mutex<HashMap<String, Weak<NamedMemorySeed>>>> =
    OnceLock::new();

fn named_memory_registry() -> &'static Mutex<HashMap<String, Weak<NamedMemorySeed>>> {
    NAMED_MEMORY_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn canonical_named_memory_settings(
    read_only: bool,
    custom_config: Option<&HashMap<String, String>>,
) -> NamedMemoryEngineSettings {
    let mut canonical = BTreeMap::new();
    if let Some(cfg_map) = custom_config {
        for (k, v) in cfg_map {
            canonical.insert(k.trim().to_ascii_lowercase(), v.clone());
        }
    }
    NamedMemoryEngineSettings {
        read_only,
        custom_config: canonical,
    }
}

fn open_named_memory(
    name: &str,
    settings: NamedMemoryEngineSettings,
    engine_config: Config,
) -> Result<(Connection, Arc<NamedMemorySeed>), DuckDBClientError> {
    let mut registry = named_memory_registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    registry.retain(|_, weak| weak.strong_count() > 0);
    if let Some(existing) = registry.get(name).and_then(Weak::upgrade) {
        if existing.settings != settings {
            return Err(DuckDBClientError::InvalidInput(format!(
                "Conflicting DuckDB engine settings for in-memory database ':memory:{name}'"
            )));
        }
        let conn = existing
            .seed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .try_clone()
            .map_err(DuckDBClientError::from_duckdb)?;
        return Ok((conn, existing));
    }
    let seed_conn = Connection::open_in_memory_with_flags(engine_config)
        .map_err(DuckDBClientError::from_duckdb)?;
    seed_conn.set_prepared_statement_cache_capacity(0);
    let primary_conn = seed_conn
        .try_clone()
        .map_err(DuckDBClientError::from_duckdb)?;
    let seed_arc = Arc::new(NamedMemorySeed {
        settings,
        seed: Mutex::new(seed_conn),
    });
    registry.insert(name.to_string(), Arc::downgrade(&seed_arc));
    Ok((primary_conn, seed_arc))
}

/// Result row representation returned from worker threads before GIL re-acquisition.
#[derive(Clone, Debug)]
pub struct QueryResultSet {
    /// Ordered column names.
    pub columns: Vec<String>,
    /// Per-column logical type hints. Empty when every column is `ColumnHint::Plain`.
    pub column_hints: Vec<ColumnHint>,
    /// Row values aligned with `columns`.
    pub rows: Vec<Vec<DuckValue>>,
}

/// Ordered column names and values for a single point-select row.
pub type PointRow = (Vec<String>, Vec<DuckValue>);

/// Column collection policy for point-select execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PointColumnMode {
    /// Do not collect column names.
    None,
    /// Collect column names only when a row is returned.
    OnHit,
    /// Collect column names even on a 0-row miss.
    Always,
}

/// Single-row result returned by point-select execution before GIL re-acquisition.
#[derive(Clone, Debug)]
pub struct PointQueryResult {
    /// Ordered column names.
    pub columns: Vec<String>,
    /// Per-column logical type hints. Empty when every column is `ColumnHint::Plain`.
    pub column_hints: Vec<ColumnHint>,
    /// First row values when present, or `None` on a 0-row miss.
    pub row: Option<Vec<DuckValue>>,
}

/// Facts derived from one SQL text, scanned once and cached per pool.
#[derive(Clone, Debug)]
pub struct StatementFacts {
    /// The statement can reuse a prepared handle on its connection.
    pub cacheable: bool,
    /// The statement can change the catalog or session settings.
    pub invalidates_schema: bool,
    /// The statement only reads and may run on a reader worker.
    pub read_only: bool,
    /// The statement changes data or catalog state.
    pub mutating: bool,
    /// The statement produces a result set.
    pub returns_rows: bool,
    /// The leading keyword may start a transaction-control statement.
    pub maybe_tx_control: bool,
    /// The SQL text with `:name` placeholders rewritten to `$name`.
    pub named_sql: Arc<str>,
}

impl StatementFacts {
    fn scan(sql: &str) -> Self {
        let keyword = leading_sql_keyword(sql);
        let maybe_tx_control = matches!(
            keyword.as_str(),
            "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT" | "SAVEPOINT" | "RELEASE"
        );
        let mutating = is_mutating_sql(sql);
        let cacheable = cacheable_single_statement(sql).is_some();
        let invalidates_schema = !cacheable && !sql.trim().is_empty();
        Self {
            cacheable,
            invalidates_schema,
            read_only: !invalidates_schema
                && !mutating
                && matches!(
                    keyword.as_str(),
                    "SELECT"
                        | "WITH"
                        | "SHOW"
                        | "DESCRIBE"
                        | "DESC"
                        | "EXPLAIN"
                        | "SUMMARIZE"
                        | "VALUES"
                ),
            mutating,
            returns_rows: sql_returns_rows(sql),
            maybe_tx_control,
            named_sql: Arc::from(normalize_named_sql(sql)),
        }
    }
}

/// Columns, rows, and changed-row count of one statement execution.
#[derive(Clone, Debug)]
pub struct StatementOutcome {
    /// Ordered column names, or `None` when the statement produces no result set.
    pub columns: Option<Vec<String>>,
    /// Per-column logical type hints. Empty when every column is `ColumnHint::Plain`.
    pub column_hints: Vec<ColumnHint>,
    /// Row values aligned with `columns`.
    pub rows: Vec<Vec<DuckValue>>,
    /// Changed-row count, or `-1` for a non-mutating result set.
    pub rowcount: i64,
}

/// Unregistered or inline Arrow IPC payload ready to wrap into `ArrowCursor`.
#[derive(Clone, Debug)]
pub enum ArrowResultPayload {
    /// Zero-copy `VTBARROW` shared-memory frame.
    Shm {
        shm_name: String,
        byte_len: usize,
        row_count: usize,
        region: Arc<ShmRegion>,
    },
    /// In-memory Arrow IPC stream bytes (used below `threshold_rows`).
    Inline {
        ipc_bytes: Vec<u8>,
        row_count: usize,
        columns: Vec<String>,
    },
}

/// Unregistered shared-memory Arrow IPC payload ready to wrap into `ArrowCursor`.
#[derive(Clone, Debug)]
pub struct ShmArrowPayload {
    pub shm_name: String,
    pub byte_len: usize,
    pub row_count: usize,
    pub region: Arc<ShmRegion>,
}

/// Bulk ingestion payload accepted by `load_from_arrow`.
#[derive(Debug)]
pub enum BulkLoadSource {
    /// Streaming Arrow C Data / C Stream Interface input.
    ArrowStream(ArrowFfiInput),
    /// Encapsulated Arrow IPC stream or file bytes.
    ArrowIpc(Vec<u8>),
    /// Row-oriented fallback values (`(column_names, rows)`).
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<DuckValue>>,
    },
}

/// Cloneable transaction-journal representation of a completed `load_from_arrow` operation
/// used solely for savepoint rollback replay.
#[derive(Clone, Debug)]
pub(crate) enum TxBulkLoadSource {
    ArrowBatches {
        schema: Arc<Schema>,
        batches: Arc<Vec<RecordBatch>>,
    },
    ArrowIpc(Vec<u8>),
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<DuckValue>>,
    },
}

/// Per-operation cancellation flag tagged with the pool's interrupt epoch at registration.
#[derive(Debug)]
pub struct CancelFlag {
    cancelled: AtomicBool,
    epoch: u64,
}

impl CancelFlag {
    #[inline]
    pub(crate) fn new(epoch: u64) -> Arc<Self> {
        Arc::new(Self {
            cancelled: AtomicBool::new(false),
            epoch,
        })
    }

    #[inline]
    pub(crate) fn load(&self, ordering: Ordering) -> bool {
        self.cancelled.load(ordering)
    }

    #[inline]
    pub(crate) fn store(&self, value: bool, ordering: Ordering) {
        self.cancelled.store(value, ordering);
    }

    #[inline]
    pub(crate) fn swap(&self, value: bool, ordering: Ordering) -> bool {
        self.cancelled.swap(value, ordering)
    }

    #[inline]
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }
}

struct WorkerSlot {
    conn: Mutex<Option<Connection>>,
    interrupt_handle: Mutex<Arc<InterruptHandle>>,
    observed_epoch: AtomicU64,
    busy: AtomicBool,
    active_checkouts: AtomicUsize,
    active_cancel: Mutex<Option<Arc<CancelFlag>>>,
    pool_closed: Arc<AtomicBool>,
    pool_cancel_epoch: Arc<AtomicU64>,
    created_at: Mutex<Instant>,
    last_used_at: Mutex<Instant>,
}

impl WorkerSlot {
    fn spawn(
        conn: Connection,
        pool_closed: Arc<AtomicBool>,
        pool_cancel_epoch: Arc<AtomicU64>,
    ) -> Self {
        let now = Instant::now();
        let interrupt_handle = conn.interrupt_handle();
        Self {
            conn: Mutex::new(Some(conn)),
            interrupt_handle: Mutex::new(interrupt_handle),
            observed_epoch: AtomicU64::new(0),
            busy: AtomicBool::new(false),
            active_checkouts: AtomicUsize::new(0),
            active_cancel: Mutex::new(None),
            pool_closed,
            pool_cancel_epoch,
            created_at: Mutex::new(now),
            last_used_at: Mutex::new(now),
        }
    }

    fn touch_last_used(&self, now: Instant) {
        *self
            .last_used_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = now;
    }

    fn age_exceeded(&self, now: Instant, max_age: Duration) -> bool {
        let created_at = *self
            .created_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        now.saturating_duration_since(created_at) >= max_age
    }

    fn idle_exceeded(&self, now: Instant, max_idle: Duration) -> bool {
        let last_used_at = *self
            .last_used_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        now.saturating_duration_since(last_used_at) >= max_idle
    }

    fn interrupt_now(&self) {
        let handle = Arc::clone(
            &self
                .interrupt_handle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        handle.interrupt();
    }

    fn interrupt_active(&self) {
        let active = self
            .active_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(flag) = active.as_ref() {
            flag.store(true, Ordering::Release);
        }
        drop(active);
        self.interrupt_now();
    }

    fn interrupt_if_matching(&self, cancel_flag: &Arc<CancelFlag>) -> bool {
        let active = self
            .active_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let matches = active
            .as_ref()
            .is_some_and(|flag| Arc::ptr_eq(flag, cancel_flag));
        drop(active);
        if matches {
            self.interrupt_now();
        }
        matches
    }

    fn clear_active_cancel(&self, cancel_flag: &Arc<CancelFlag>) {
        let mut active = self
            .active_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if active
            .as_ref()
            .is_some_and(|cur| Arc::ptr_eq(cur, cancel_flag))
        {
            *active = None;
        }
    }

    fn execute<T, F>(
        &self,
        cancel_flag: &Arc<CancelFlag>,
        schema_epoch: &AtomicU64,
        invalidates: bool,
        f: F,
    ) -> Result<T, DuckDBClientError>
    where
        F: FnOnce(&mut Connection) -> Result<T, DuckDBClientError>,
    {
        if self.pool_closed.load(Ordering::Acquire) {
            return Err(DuckDBClientError::Operational(
                "DuckDB worker connection is closed".to_string(),
            ));
        }
        if cancel_flag.load(Ordering::Acquire)
            || self.pool_cancel_epoch.load(Ordering::Acquire) != cancel_flag.epoch()
        {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query cancelled before execution".to_string(),
            ));
        }
        let mut conn_guard = self
            .conn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.pool_closed.load(Ordering::Acquire) {
            return Err(DuckDBClientError::Operational(
                "DuckDB worker connection is closed".to_string(),
            ));
        }
        let Some(conn) = conn_guard.as_mut() else {
            return Err(DuckDBClientError::Operational(
                "DuckDB worker connection is closed".to_string(),
            ));
        };
        {
            let mut active = self
                .active_cancel
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if cancel_flag.load(Ordering::Acquire)
                || self.pool_cancel_epoch.load(Ordering::Acquire) != cancel_flag.epoch()
            {
                return Err(DuckDBClientError::QueryTimeout(
                    "DuckDB query interrupted".into(),
                ));
            }
            *active = Some(Arc::clone(cancel_flag));
        }
        let epoch = schema_epoch.load(Ordering::Acquire);
        if epoch != self.observed_epoch.load(Ordering::Relaxed) {
            conn.flush_prepared_statement_cache();
            self.observed_epoch.store(epoch, Ordering::Relaxed);
        }
        self.busy.store(true, Ordering::Release);
        let outcome = f(conn);
        // A batch or savepoint replay can change the catalog before failing.
        if invalidates {
            schema_epoch.fetch_add(1, Ordering::Release);
        }
        self.clear_active_cancel(cancel_flag);
        self.busy.store(false, Ordering::Release);
        if outcome.is_err()
            && (cancel_flag.load(Ordering::Acquire)
                || self.pool_cancel_epoch.load(Ordering::Acquire) != cancel_flag.epoch())
        {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query interrupted".to_string(),
            ));
        }
        outcome
    }

    fn shutdown(&self) {
        self.interrupt_now();
        let _ = self
            .conn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
    }
}

struct CheckedOutWorker {
    slot: Arc<WorkerSlot>,
    is_reader: bool,
}

impl CheckedOutWorker {
    fn writer(slot: Arc<WorkerSlot>) -> Self {
        Self {
            slot,
            is_reader: false,
        }
    }

    fn reader(slot: Arc<WorkerSlot>) -> Self {
        slot.active_checkouts.fetch_add(1, Ordering::AcqRel);
        Self {
            slot,
            is_reader: true,
        }
    }
}

impl Drop for CheckedOutWorker {
    fn drop(&mut self) {
        if self.is_reader {
            self.slot.active_checkouts.fetch_sub(1, Ordering::Release);
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum TxLogOp {
    Execute {
        sql: String,
        params: BoundParams,
    },
    ExecuteMany {
        sql: String,
        param_sets: Vec<BoundParams>,
    },
    LoadArrow {
        table: String,
        source: TxBulkLoadSource,
        columns: Option<Vec<String>>,
        create_if_missing: bool,
    },
}

#[derive(Default)]
pub(crate) struct TxJournal {
    pub(crate) ops: Vec<TxLogOp>,
    pub(crate) savepoints: Vec<(String, usize)>,
}

/// Shared multi-connection DuckDB session pool state.
pub struct DuckDBInner {
    pub(crate) database: String,
    pub(crate) read_only: bool,
    pub(crate) is_in_memory: bool,
    pub(crate) max_connections: usize,
    pub(crate) min_connections: usize,
    pub(crate) pool_recycle_seconds: Option<u64>,
    pub(crate) bootstrap_statements: Vec<String>,
    extensions: Option<Vec<String>>,
    init_statements: Option<Vec<String>>,
    writer: Arc<WorkerSlot>,
    readers: RwLock<Vec<Arc<WorkerSlot>>>,
    clone_seed: Mutex<Option<Connection>>,
    named_memory_seed: Mutex<Option<Arc<NamedMemorySeed>>>,
    reader_cursor: AtomicUsize,
    pub(crate) in_transaction: AtomicBool,
    pub(crate) closed: Arc<AtomicBool>,
    cancel_epoch: Arc<AtomicU64>,
    tx_journal: Mutex<TxJournal>,
    pub(crate) statement_cache_size: usize,
    schema_epoch: AtomicU64,
    statement_facts: RwLock<HashMap<Box<str>, StatementFacts>>,
}

impl std::fmt::Debug for DuckDBInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDBInner")
            .field("database", &self.database)
            .field("read_only", &self.read_only)
            .field("is_in_memory", &self.is_in_memory)
            .field("max_connections", &self.max_connections)
            .field("min_connections", &self.min_connections)
            .field("pool_recycle_seconds", &self.pool_recycle_seconds)
            .field(
                "in_transaction",
                &self.in_transaction.load(Ordering::Acquire),
            )
            .field("closed", &self.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl DuckDBInner {
    pub fn open(
        database: &str,
        read_only: bool,
        max_connections: usize,
        max_memory_bytes: Option<u64>,
        threads: Option<usize>,
        temp_directory: Option<String>,
        parquet_metadata_cache: bool,
        httpfs_connection_caching: bool,
        enable_http_metadata_cache: bool,
        custom_config: Option<HashMap<String, String>>,
        extensions: Option<Vec<String>>,
        init_statements: Option<Vec<String>>,
    ) -> Result<Arc<Self>, DuckDBClientError> {
        Self::open_with_statement_cache_size(
            database,
            read_only,
            max_connections,
            max_memory_bytes,
            threads,
            temp_directory,
            parquet_metadata_cache,
            httpfs_connection_caching,
            enable_http_metadata_cache,
            custom_config,
            extensions,
            init_statements,
            DEFAULT_STATEMENT_CACHE_SIZE,
        )
    }

    pub fn open_with_statement_cache_size(
        database: &str,
        read_only: bool,
        max_connections: usize,
        max_memory_bytes: Option<u64>,
        threads: Option<usize>,
        temp_directory: Option<String>,
        parquet_metadata_cache: bool,
        httpfs_connection_caching: bool,
        enable_http_metadata_cache: bool,
        custom_config: Option<HashMap<String, String>>,
        extensions: Option<Vec<String>>,
        init_statements: Option<Vec<String>>,
        statement_cache_size: usize,
    ) -> Result<Arc<Self>, DuckDBClientError> {
        Self::open_with_pool_options(
            database,
            read_only,
            max_connections,
            max_memory_bytes,
            threads,
            temp_directory,
            parquet_metadata_cache,
            httpfs_connection_caching,
            enable_http_metadata_cache,
            custom_config,
            extensions,
            init_statements,
            statement_cache_size,
            1,
            None,
        )
    }

    pub fn open_with_pool_options(
        database: &str,
        read_only: bool,
        max_connections: usize,
        max_memory_bytes: Option<u64>,
        threads: Option<usize>,
        temp_directory: Option<String>,
        parquet_metadata_cache: bool,
        httpfs_connection_caching: bool,
        enable_http_metadata_cache: bool,
        custom_config: Option<HashMap<String, String>>,
        extensions: Option<Vec<String>>,
        init_statements: Option<Vec<String>>,
        statement_cache_size: usize,
        min_connections: usize,
        pool_recycle_seconds: Option<u64>,
    ) -> Result<Arc<Self>, DuckDBClientError> {
        if database.contains('\0') {
            return Err(DuckDBClientError::InvalidInput(
                "DuckDB database path must not contain NUL bytes".to_string(),
            ));
        }
        if max_connections == 0 {
            return Err(DuckDBClientError::InvalidInput(
                "DuckDB max_connections must be >= 1".to_string(),
            ));
        }
        if min_connections == 0 {
            return Err(DuckDBClientError::InvalidInput(
                "DuckDB min_connections must be >= 1".to_string(),
            ));
        }
        if min_connections > max_connections {
            return Err(DuckDBClientError::InvalidInput(
                "DuckDB min_connections must be <= max_connections".to_string(),
            ));
        }
        if matches!(pool_recycle_seconds, Some(0)) {
            return Err(DuckDBClientError::InvalidInput(
                "DuckDB pool_recycle_seconds must be >= 1".to_string(),
            ));
        }
        if let Some(ref td) = temp_directory
            && td.contains('\0')
        {
            return Err(DuckDBClientError::InvalidInput(
                "DuckDB temp_directory must not contain NUL bytes".to_string(),
            ));
        }
        if let Some(ref cfg_map) = custom_config {
            for (k, v) in cfg_map {
                if k.trim().is_empty() || k.contains('\0') || v.contains('\0') {
                    return Err(DuckDBClientError::InvalidInput(
                        "DuckDB config key and value must not be empty or contain NUL bytes"
                            .to_string(),
                    ));
                }
            }
        }
        if let Some(ref exts) = extensions {
            for ext in exts {
                if ext.contains('\0') {
                    return Err(DuckDBClientError::InvalidInput(
                        "DuckDB extension spec must not contain NUL bytes".to_string(),
                    ));
                }
            }
        }
        if let Some(ref inits) = init_statements {
            for stmt in inits {
                if stmt.contains('\0') {
                    return Err(DuckDBClientError::InvalidInput(
                        "DuckDB init_statement must not contain NUL bytes".to_string(),
                    ));
                }
            }
        }

        let trimmed = database.trim();
        let normalized_db = if trimmed.is_empty() {
            ":memory:".to_string()
        } else {
            trimmed.to_string()
        };
        let is_in_memory = normalized_db == ":memory:"
            || normalized_db.eq_ignore_ascii_case("memory")
            || normalized_db.starts_with(":memory:");
        let pool_size = max_connections;

        let memory_limit_mb = max_memory_bytes.map_or(2048, |bytes| {
            usize::try_from((bytes / (1024 * 1024)).max(64)).unwrap_or(2048)
        });
        let worker_threads = threads.unwrap_or(4).max(1);

        let duck_cfg = DuckdbConfig {
            path: normalized_db.clone(),
            memory_limit_mb,
            threads: worker_threads,
            parquet_metadata_cache,
            httpfs_connection_caching,
            enable_http_metadata_cache,
        };

        let mut bootstrap_stmts = duck_cfg.bootstrap_statements();
        if let Some(ref temp_dir) = temp_directory {
            let td = temp_dir.trim();
            if !td.is_empty() {
                let escaped = td.replace('\'', "''");
                bootstrap_stmts.push(format!("SET temp_directory = '{escaped}'"));
            }
        }

        let mut engine_config = Config::default();
        if read_only && !is_in_memory {
            engine_config = engine_config
                .access_mode(AccessMode::ReadOnly)
                .map_err(DuckDBClientError::from_duckdb)?;
        }
        if let Some(ref cfg_map) = custom_config {
            for (k, v) in cfg_map {
                let key_lower = k.trim().to_ascii_lowercase();
                if key_lower == "access_mode" && is_in_memory {
                    continue;
                }
                engine_config = engine_config
                    .with(k.as_str(), v.as_str())
                    .map_err(DuckDBClientError::from_duckdb)?;
            }
        }

        let named_memory_name = normalized_db
            .strip_prefix(":memory:")
            .filter(|name| !name.is_empty());

        let (mut primary_conn, named_memory_seed) = if let Some(name) = named_memory_name {
            let settings = canonical_named_memory_settings(read_only, custom_config.as_ref());
            let (conn, seed_arc) = open_named_memory(name, settings, engine_config)?;
            (conn, Some(seed_arc))
        } else if is_in_memory {
            (
                Connection::open_in_memory_with_flags(engine_config)
                    .map_err(DuckDBClientError::from_duckdb)?,
                None,
            )
        } else {
            (
                Connection::open_with_flags(&normalized_db, engine_config)
                    .map_err(DuckDBClientError::from_duckdb)?,
                None,
            )
        };

        let clone_seed = if pool_size > 1 {
            let seed = primary_conn
                .try_clone()
                .map_err(DuckDBClientError::from_duckdb)?;
            seed.set_prepared_statement_cache_capacity(0);
            Some(seed)
        } else {
            None
        };

        apply_session_bootstrap(
            &mut primary_conn,
            &bootstrap_stmts,
            extensions.as_deref(),
            init_statements.as_deref(),
        )?;
        primary_conn.set_prepared_statement_cache_capacity(statement_cache_size);

        let closed = Arc::new(AtomicBool::new(false));
        let cancel_epoch = Arc::new(AtomicU64::new(0));
        let writer = Arc::new(WorkerSlot::spawn(
            primary_conn,
            Arc::clone(&closed),
            Arc::clone(&cancel_epoch),
        ));

        Ok(Arc::new(Self {
            database: normalized_db,
            read_only,
            is_in_memory,
            max_connections: pool_size,
            min_connections,
            pool_recycle_seconds,
            bootstrap_statements: bootstrap_stmts,
            extensions,
            init_statements,
            writer,
            readers: RwLock::new(Vec::new()),
            clone_seed: Mutex::new(clone_seed),
            named_memory_seed: Mutex::new(named_memory_seed),
            reader_cursor: AtomicUsize::new(0),
            in_transaction: AtomicBool::new(false),
            closed,
            cancel_epoch,
            tx_journal: Mutex::new(TxJournal::default()),
            statement_cache_size,
            schema_epoch: AtomicU64::new(0),
            statement_facts: RwLock::new(HashMap::new()),
        }))
    }

    pub fn open_connections(&self) -> usize {
        if self.closed.load(Ordering::Acquire) {
            return 0;
        }
        1 + self
            .readers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    fn idle_shrink_duration(&self) -> Duration {
        Duration::from_secs(
            self.pool_recycle_seconds
                .unwrap_or(DEFAULT_IDLE_SHRINK_SECONDS),
        )
    }

    pub(crate) fn evict_idle_readers_at(&self, now: Instant) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut evicted = Vec::new();
        {
            let mut readers = self
                .readers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(recycle_secs) = self.pool_recycle_seconds {
                let max_age = Duration::from_secs(recycle_secs);
                let mut idx = 0;
                while idx < readers.len() {
                    let is_idle = !readers[idx].busy.load(Ordering::Acquire)
                        && readers[idx].active_checkouts.load(Ordering::Acquire) == 0;
                    if is_idle && readers[idx].age_exceeded(now, max_age) {
                        evicted.push(readers.swap_remove(idx));
                    } else {
                        idx += 1;
                    }
                }
            }
            let max_idle = self.idle_shrink_duration();
            let mut idx = 0;
            while 1 + readers.len() > self.min_connections && idx < readers.len() {
                let is_idle = !readers[idx].busy.load(Ordering::Acquire)
                    && readers[idx].active_checkouts.load(Ordering::Acquire) == 0;
                if is_idle && readers[idx].idle_exceeded(now, max_idle) {
                    evicted.push(readers.swap_remove(idx));
                } else {
                    idx += 1;
                }
            }
        }
        for reader in evicted {
            reader.shutdown();
        }
    }

    fn maybe_recycle_writer_at(&self, now: Instant) -> Result<(), DuckDBClientError> {
        let Some(recycle_secs) = self.pool_recycle_seconds else {
            return Ok(());
        };
        if self.in_transaction.load(Ordering::Acquire) || self.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let max_age = Duration::from_secs(recycle_secs);
        if !self.writer.age_exceeded(now, max_age) {
            return Ok(());
        }
        let mut guard = self
            .writer
            .conn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.in_transaction.load(Ordering::Acquire)
            || self.closed.load(Ordering::Acquire)
            || !self.writer.age_exceeded(now, max_age)
        {
            return Ok(());
        }
        let Some(existing_conn) = guard.as_ref() else {
            return Ok(());
        };
        let mut fresh = existing_conn
            .try_clone()
            .map_err(DuckDBClientError::from_duckdb)?;
        apply_session_bootstrap(
            &mut fresh,
            &self.bootstrap_statements,
            self.extensions.as_deref(),
            self.init_statements.as_deref(),
        )?;
        fresh.set_prepared_statement_cache_capacity(self.statement_cache_size);
        let new_interrupt_handle = fresh.interrupt_handle();
        *guard = Some(fresh);
        drop(guard);
        *self
            .writer
            .interrupt_handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = new_interrupt_handle;
        *self
            .writer
            .created_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = now;
        *self
            .writer
            .last_used_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = now;
        self.writer
            .observed_epoch
            .store(self.schema_epoch.load(Ordering::Acquire), Ordering::Release);
        Ok(())
    }

    fn ensure_open(&self) -> Result<(), DuckDBClientError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(DuckDBClientError::InvalidInput(
                "DuckDB client is closed".to_string(),
            ));
        }
        Ok(())
    }

    fn clear_tx_journal(&self) {
        let mut journal = self
            .tx_journal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        journal.ops.clear();
        journal.savepoints.clear();
    }

    fn record_tx_op(&self, op: TxLogOp) {
        if self.in_transaction.load(Ordering::Acquire) {
            let mut journal = self
                .tx_journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            journal.ops.push(op);
        }
    }

    pub(crate) fn register_cancel_flag(&self) -> Arc<CancelFlag> {
        CancelFlag::new(self.cancel_epoch.load(Ordering::SeqCst))
    }

    pub fn interrupt_matching(&self, cancel_flag: &Arc<CancelFlag>) {
        cancel_flag.store(true, Ordering::SeqCst);
        let mut matched = Vec::new();
        if self.writer.interrupt_if_matching(cancel_flag) {
            matched.push(Arc::clone(&self.writer));
        }
        let readers = self
            .readers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for reader in &readers {
            if reader.interrupt_if_matching(cancel_flag) {
                matched.push(Arc::clone(reader));
            }
        }
        if matched.is_empty() {
            return;
        }
        let flag = Arc::clone(cancel_flag);
        let _ = std::thread::Builder::new()
            .name("vertebra-duckdb-cancel".to_string())
            .spawn(move || {
                let mut delay = Duration::from_millis(1);
                while !matched.is_empty() {
                    std::thread::sleep(delay);
                    matched.retain(|slot| slot.interrupt_if_matching(&flag));
                    delay = (delay * 2).min(Duration::from_millis(20));
                }
            });
    }

    pub fn interrupt_all(&self) {
        self.cancel_epoch.fetch_add(1, Ordering::SeqCst);
        self.writer.interrupt_active();
        let readers = self
            .readers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for reader in &readers {
            reader.interrupt_active();
        }
    }

    pub fn close_all(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.in_transaction.store(false, Ordering::Release);
            self.clear_tx_journal();
            self.interrupt_all();
            let _ = self
                .clone_seed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            self.writer.shutdown();
            let drained = {
                let mut readers = self
                    .readers
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                std::mem::take(&mut *readers)
            };
            for reader in drained {
                reader.shutdown();
            }
            let named_seed = self
                .named_memory_seed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            drop(named_seed);
        }
    }

    pub(crate) fn clone_pinned_connection(&self) -> Result<Connection, DuckDBClientError> {
        self.ensure_open()?;
        let mut conn = {
            let seed_guard = self
                .clone_seed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(seed) = seed_guard.as_ref() {
                seed.try_clone().map_err(DuckDBClientError::from_duckdb)?
            } else {
                drop(seed_guard);
                let writer_guard = self
                    .writer
                    .conn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let writer_conn = writer_guard.as_ref().ok_or_else(|| {
                    DuckDBClientError::Operational("DuckDB worker connection is closed".to_string())
                })?;
                writer_conn
                    .try_clone()
                    .map_err(DuckDBClientError::from_duckdb)?
            }
        };
        apply_session_bootstrap(
            &mut conn,
            &self.bootstrap_statements,
            self.extensions.as_deref(),
            self.init_statements.as_deref(),
        )?;
        conn.set_prepared_statement_cache_capacity(self.statement_cache_size);
        Ok(conn)
    }

    pub(crate) fn begin_pinned_tx(
        self: &Arc<Self>,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<PinnedDuckTx, DuckDBClientError> {
        PinnedDuckTx::begin(Arc::clone(self), cancel_flag)
    }

    fn clone_reader_connection(&self) -> Result<Option<Connection>, DuckDBClientError> {
        let mut conn = {
            let guard = self
                .clone_seed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(seed) = guard.as_ref() else {
                return Ok(None);
            };
            seed.try_clone().map_err(DuckDBClientError::from_duckdb)?
        };
        apply_session_bootstrap(
            &mut conn,
            &self.bootstrap_statements,
            self.extensions.as_deref(),
            self.init_statements.as_deref(),
        )?;
        conn.set_prepared_statement_cache_capacity(self.statement_cache_size);
        Ok(Some(conn))
    }

    fn select_worker(
        &self,
        is_read_only_query: bool,
    ) -> Result<CheckedOutWorker, DuckDBClientError> {
        let now = Instant::now();
        self.evict_idle_readers_at(now);
        if !is_read_only_query
            || self.in_transaction.load(Ordering::Acquire)
            || self.max_connections == 1
        {
            self.maybe_recycle_writer_at(now)?;
            return Ok(CheckedOutWorker::writer(Arc::clone(&self.writer)));
        }
        if !self.writer.busy.load(Ordering::Acquire) {
            self.maybe_recycle_writer_at(now)?;
            return Ok(CheckedOutWorker::writer(Arc::clone(&self.writer)));
        }

        let mut can_grow = false;
        {
            let readers = self
                .readers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !readers.is_empty() {
                let start = self.reader_cursor.fetch_add(1, Ordering::Relaxed) % readers.len();
                for offset in 0..readers.len() {
                    let reader = &readers[(start + offset) % readers.len()];
                    if !reader.busy.load(Ordering::Acquire)
                        && reader.active_checkouts.load(Ordering::Acquire) == 0
                    {
                        return Ok(CheckedOutWorker::reader(Arc::clone(reader)));
                    }
                }
            }
            if 1 + readers.len() < self.max_connections {
                can_grow = true;
            }
        }

        if can_grow && let Some(fresh_conn) = self.clone_reader_connection()? {
            let mut readers = self
                .readers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.closed.load(Ordering::Acquire) {
                drop(fresh_conn);
                return Err(DuckDBClientError::InvalidInput(
                    "DuckDB client is closed".to_string(),
                ));
            }
            if 1 + readers.len() < self.max_connections {
                let slot = Arc::new(WorkerSlot::spawn(
                    fresh_conn,
                    Arc::clone(&self.closed),
                    Arc::clone(&self.cancel_epoch),
                ));
                let checkout = CheckedOutWorker::reader(Arc::clone(&slot));
                readers.push(slot);
                return Ok(checkout);
            }
            drop(fresh_conn);
            if !readers.is_empty() {
                let start = self.reader_cursor.fetch_add(1, Ordering::Relaxed) % readers.len();
                for offset in 0..readers.len() {
                    let reader = &readers[(start + offset) % readers.len()];
                    if !reader.busy.load(Ordering::Acquire)
                        && reader.active_checkouts.load(Ordering::Acquire) == 0
                    {
                        return Ok(CheckedOutWorker::reader(Arc::clone(reader)));
                    }
                }
                return Ok(CheckedOutWorker::reader(Arc::clone(&readers[start])));
            }
        }

        let readers = self
            .readers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if readers.is_empty() {
            return Ok(CheckedOutWorker::writer(Arc::clone(&self.writer)));
        }
        let idx = self.reader_cursor.fetch_add(1, Ordering::Relaxed) % readers.len();
        Ok(CheckedOutWorker::reader(Arc::clone(&readers[idx])))
    }

    fn run_with_worker<T, F>(
        &self,
        is_read_only_query: bool,
        invalidates: bool,
        cancel_flag: &Arc<CancelFlag>,
        f: F,
    ) -> Result<T, DuckDBClientError>
    where
        F: FnOnce(&mut Connection) -> Result<T, DuckDBClientError>,
    {
        let checkout = self.select_worker(is_read_only_query)?;
        let outcome = checkout
            .slot
            .execute(cancel_flag, &self.schema_epoch, invalidates, f);
        let now = Instant::now();
        checkout.slot.touch_last_used(now);
        drop(checkout);
        self.evict_idle_readers_at(now);
        outcome
    }

    /// Return the cached facts for `sql`, scanning the text only on a cache miss.
    pub fn statement_facts(&self, sql: &str) -> StatementFacts {
        {
            let cache = self
                .statement_facts
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(facts) = cache.get(sql) {
                return facts.clone();
            }
        }
        let facts = StatementFacts::scan(sql);
        let mut cache = self
            .statement_facts
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cache.len() >= STATEMENT_FACTS_CAPACITY && !cache.contains_key(sql) {
            cache.clear();
        }
        cache.insert(Box::from(sql), facts.clone());
        facts
    }

    /// Number of SQL texts currently held in the facts cache.
    pub fn statement_facts_len(&self) -> usize {
        self.statement_facts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Run one statement and report its columns, rows, and changed-row count.
    pub fn run_statement(
        &self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<StatementOutcome, DuckDBClientError> {
        let facts = self.checked_statement_facts(&sql)?;
        if !facts.returns_rows {
            let changed = self.execute_with_facts(sql, params, cancel_flag, &facts)?;
            return Ok(StatementOutcome {
                columns: None,
                column_hints: Vec::new(),
                rows: Vec::new(),
                rowcount: changed,
            });
        }
        let result = self.query_with_facts(sql, params, cancel_flag, &facts)?;
        let rowcount = if facts.mutating {
            i64::try_from(result.rows.len()).unwrap_or(i64::MAX)
        } else {
            -1
        };
        Ok(StatementOutcome {
            columns: Some(result.columns),
            column_hints: result.column_hints,
            rows: result.rows,
            rowcount,
        })
    }

    /// Run one statement once per parameter set and report the total changed-row count.
    pub fn run_statement_many(
        &self,
        sql: String,
        param_sets: Vec<BoundParams>,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<StatementOutcome, DuckDBClientError> {
        let total = self.execute_many_sql(sql, param_sets, cancel_flag)?;
        Ok(StatementOutcome {
            columns: None,
            column_hints: Vec::new(),
            rows: Vec::new(),
            rowcount: total,
        })
    }

    fn checked_statement_facts(&self, sql: &str) -> Result<StatementFacts, DuckDBClientError> {
        self.ensure_open()?;
        if sql.contains('\0') {
            return Err(DuckDBClientError::InvalidInput(
                "SQL statement must not contain NUL bytes".to_string(),
            ));
        }
        let facts = self.statement_facts(sql);
        if self.read_only && facts.mutating {
            return Err(DuckDBClientError::Programming(
                "Cannot execute mutating SQL statement in read-only mode".to_string(),
            ));
        }
        Ok(facts)
    }

    fn with_statement<T>(
        &self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
        facts: &StatementFacts,
        run: impl FnOnce(&mut Connection, &str, &BoundParams, bool) -> Result<T, DuckDBClientError>,
    ) -> Result<T, DuckDBClientError> {
        let result = self.run_with_worker(
            facts.read_only,
            facts.invalidates_schema,
            cancel_flag,
            |conn| {
                run(
                    conn,
                    params.effective_sql(&sql, &facts.named_sql),
                    &params,
                    self.statement_cache_size > 0 && facts.cacheable,
                )
            },
        )?;
        if facts.mutating || !facts.read_only {
            self.record_tx_op(TxLogOp::Execute { sql, params });
        }
        Ok(result)
    }

    fn execute_with_facts(
        &self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
        facts: &StatementFacts,
    ) -> Result<i64, DuckDBClientError> {
        if facts.maybe_tx_control && self.run_tx_control(&sql, cancel_flag)? {
            return Ok(0);
        }
        self.with_statement(sql, params, cancel_flag, facts, execute_statement_on_conn)
    }

    pub fn execute_sql(
        &self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<i64, DuckDBClientError> {
        let facts = self.checked_statement_facts(&sql)?;
        self.execute_with_facts(sql, params, cancel_flag, &facts)
    }

    /// Handle `sql` as a transaction-control statement, returning whether it was one.
    fn run_tx_control(
        &self,
        sql: &str,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<bool, DuckDBClientError> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let trimmed_upper = trimmed.to_ascii_uppercase();
        if trimmed_upper == "BEGIN"
            || trimmed_upper == "BEGIN TRANSACTION"
            || trimmed_upper == "START TRANSACTION"
        {
            self.begin_tx(cancel_flag)?;
            return Ok(true);
        }
        if trimmed_upper == "COMMIT" || trimmed_upper == "END TRANSACTION" {
            self.commit_tx(cancel_flag)?;
            return Ok(true);
        }
        if trimmed_upper == "ROLLBACK" || trimmed_upper == "ABORT" {
            self.rollback_tx(cancel_flag)?;
            return Ok(true);
        }
        if trimmed_upper.starts_with("SAVEPOINT ") {
            let sp_name = trimmed["SAVEPOINT ".len()..].trim();
            self.savepoint_tx(sp_name)?;
            return Ok(true);
        }
        if trimmed_upper.starts_with("ROLLBACK TO ") {
            let after_to = trimmed["ROLLBACK TO ".len()..].trim();
            let sp_name = if after_to.to_ascii_uppercase().starts_with("SAVEPOINT ") {
                after_to["SAVEPOINT ".len()..].trim()
            } else {
                after_to
            };
            self.rollback_to_savepoint_tx(sp_name, cancel_flag)?;
            return Ok(true);
        }
        if trimmed_upper.starts_with("RELEASE ") {
            let after_rel = trimmed["RELEASE ".len()..].trim();
            let sp_name = if after_rel.to_ascii_uppercase().starts_with("SAVEPOINT ") {
                after_rel["SAVEPOINT ".len()..].trim()
            } else {
                after_rel
            };
            self.release_savepoint_tx(sp_name)?;
            return Ok(true);
        }
        Ok(false)
    }

    pub fn execute_many_sql(
        &self,
        sql: String,
        param_sets: Vec<BoundParams>,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<i64, DuckDBClientError> {
        let facts = self.checked_statement_facts(&sql)?;
        if param_sets.is_empty() {
            return Ok(0);
        }
        let named_sql = facts.named_sql;
        let use_cache = self.statement_cache_size > 0 && facts.cacheable;
        let total = self.run_with_worker(false, facts.invalidates_schema, cancel_flag, |conn| {
            let mut total: i64 = 0;
            for params in &param_sets {
                if cancel_flag.load(Ordering::Acquire) {
                    return Err(DuckDBClientError::QueryTimeout(
                        "DuckDB execute_many interrupted".to_string(),
                    ));
                }
                total += execute_statement_on_conn(
                    conn,
                    params.effective_sql(&sql, &named_sql),
                    params,
                    use_cache,
                )?;
            }
            Ok(total)
        })?;
        self.record_tx_op(TxLogOp::ExecuteMany { sql, param_sets });
        Ok(total)
    }

    fn query_with_facts(
        &self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
        facts: &StatementFacts,
    ) -> Result<QueryResultSet, DuckDBClientError> {
        self.with_statement(
            sql,
            params,
            cancel_flag,
            facts,
            |conn, sql, params, use_cache| {
                query_rows_on_conn(conn, sql, params, cancel_flag, use_cache)
            },
        )
    }

    pub fn query_sql(
        &self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<QueryResultSet, DuckDBClientError> {
        let facts = self.checked_statement_facts(&sql)?;
        self.query_with_facts(sql, params, cancel_flag, &facts)
    }

    pub fn query_point_sql(
        &self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<Option<PointRow>, DuckDBClientError> {
        let facts = self.checked_statement_facts(&sql)?;
        if !facts.returns_rows {
            self.execute_with_facts(sql, params, cancel_flag, &facts)?;
            return Ok(None);
        }
        let outcome = self.with_statement(
            sql,
            params,
            cancel_flag,
            &facts,
            |conn, sql, params, use_cache| {
                query_point_on_conn(
                    conn,
                    sql,
                    params,
                    cancel_flag,
                    use_cache,
                    PointColumnMode::OnHit,
                    false,
                )
            },
        )?;
        Ok(outcome.row.map(|row| (outcome.columns, row)))
    }

    pub fn run_point_statement(
        &self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
        column_mode: PointColumnMode,
    ) -> Result<PointQueryResult, DuckDBClientError> {
        let facts = self.checked_statement_facts(&sql)?;
        if !facts.returns_rows {
            self.execute_with_facts(sql, params, cancel_flag, &facts)?;
            return Ok(PointQueryResult {
                columns: Vec::new(),
                column_hints: Vec::new(),
                row: None,
            });
        }
        self.with_statement(
            sql,
            params,
            cancel_flag,
            &facts,
            |conn, sql, params, use_cache| {
                query_point_on_conn(conn, sql, params, cancel_flag, use_cache, column_mode, true)
            },
        )
    }

    pub fn query_arrow_payload(
        &self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        threshold_rows: usize,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<ArrowResultPayload, DuckDBClientError> {
        self.query_arrow_payload_mode(
            sql,
            params,
            batch_size,
            ArrowPayloadMode::Auto { threshold_rows },
            cancel_flag,
        )
    }

    pub(crate) fn query_named_arrow_shm(
        &self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<ArrowResultPayload, DuckDBClientError> {
        self.query_arrow_payload_mode(
            sql,
            params,
            batch_size,
            ArrowPayloadMode::NamedShm,
            cancel_flag,
        )
    }

    fn query_arrow_payload_mode(
        &self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        mode: ArrowPayloadMode,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<ArrowResultPayload, DuckDBClientError> {
        let facts = self.checked_statement_facts(&sql)?;
        self.with_statement(
            sql,
            params,
            cancel_flag,
            &facts,
            |conn, sql, params, use_cache| {
                query_arrow_payload_on_conn(
                    conn,
                    sql,
                    params,
                    batch_size,
                    mode,
                    cancel_flag,
                    use_cache,
                )
            },
        )
    }

    pub fn stream_arrow_shm_batches(
        &self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<Vec<ShmArrowPayload>, DuckDBClientError> {
        let facts = self.checked_statement_facts(&sql)?;
        self.with_statement(
            sql,
            params,
            cancel_flag,
            &facts,
            |conn, sql, params, use_cache| {
                stream_arrow_shm_batches_on_conn(
                    conn,
                    sql,
                    params,
                    batch_size,
                    cancel_flag,
                    use_cache,
                )
            },
        )
    }

    pub fn load_arrow_bulk(
        &self,
        table: String,
        source: BulkLoadSource,
        columns: Option<Vec<String>>,
        create_if_missing: bool,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<i64, DuckDBClientError> {
        self.ensure_open()?;
        if table.contains('\0') {
            return Err(DuckDBClientError::InvalidInput(
                "Table name must not contain NUL bytes".to_string(),
            ));
        }
        if self.read_only {
            return Err(DuckDBClientError::Programming(
                "Cannot bulk load in read-only mode".to_string(),
            ));
        }
        let record_tx = self.in_transaction.load(Ordering::Acquire);
        let log_table = if record_tx { Some(table.clone()) } else { None };
        let log_cols = if record_tx { columns.clone() } else { None };
        if !record_tx {
            self.maybe_recycle_writer_at(Instant::now())?;
        }
        let (loaded, tx_source) =
            self.writer
                .execute(cancel_flag, &self.schema_epoch, true, |conn| {
                    load_arrow_on_conn(
                        conn,
                        &table,
                        source,
                        columns.as_deref(),
                        create_if_missing,
                        record_tx,
                        cancel_flag,
                    )
                })?;
        self.writer.touch_last_used(Instant::now());
        if let (Some(table_for_log), Some(source_for_log)) = (log_table, tx_source) {
            self.record_tx_op(TxLogOp::LoadArrow {
                table: table_for_log,
                source: source_for_log,
                columns: log_cols,
                create_if_missing,
            });
        }
        Ok(loaded)
    }

    pub fn begin_tx(&self, cancel_flag: &Arc<CancelFlag>) -> Result<(), DuckDBClientError> {
        self.ensure_open()?;
        if self.in_transaction.load(Ordering::Acquire) {
            return Err(DuckDBClientError::Transaction(
                "Cannot start a transaction within an active transaction".to_string(),
            ));
        }
        self.maybe_recycle_writer_at(Instant::now())?;
        self.writer
            .execute(cancel_flag, &self.schema_epoch, false, |conn| {
                conn.execute_batch("BEGIN TRANSACTION")
                    .map_err(DuckDBClientError::from_duckdb)
            })?;
        self.writer.touch_last_used(Instant::now());
        self.clear_tx_journal();
        self.in_transaction.store(true, Ordering::Release);
        Ok(())
    }

    pub fn commit_tx(&self, cancel_flag: &Arc<CancelFlag>) -> Result<(), DuckDBClientError> {
        self.ensure_open()?;
        let res = self
            .writer
            .execute(cancel_flag, &self.schema_epoch, true, |conn| {
                conn.execute_batch("COMMIT")
                    .map_err(DuckDBClientError::from_duckdb)
            });
        let now = Instant::now();
        self.writer.touch_last_used(now);
        let should_clear = match &res {
            Ok(()) => true,
            Err(err) => err
                .to_string()
                .to_ascii_lowercase()
                .contains("no transaction is active"),
        };
        if should_clear {
            self.clear_tx_journal();
            self.in_transaction.store(false, Ordering::Release);
        }
        self.evict_idle_readers_at(now);
        res
    }

    pub fn rollback_tx(&self, cancel_flag: &Arc<CancelFlag>) -> Result<(), DuckDBClientError> {
        self.ensure_open()?;
        let res = self
            .writer
            .execute(cancel_flag, &self.schema_epoch, true, |conn| {
                conn.execute_batch("ROLLBACK")
                    .map_err(DuckDBClientError::from_duckdb)
            });
        let now = Instant::now();
        self.writer.touch_last_used(now);
        let should_clear = match &res {
            Ok(()) => true,
            Err(err) => err
                .to_string()
                .to_ascii_lowercase()
                .contains("no transaction is active"),
        };
        if should_clear {
            self.clear_tx_journal();
            self.in_transaction.store(false, Ordering::Release);
        }
        self.evict_idle_readers_at(now);
        res
    }

    pub fn savepoint_tx(&self, name: &str) -> Result<(), DuckDBClientError> {
        self.ensure_open()?;
        validate_sql_identifier(name, "savepoint")?;
        if !self.in_transaction.load(Ordering::Acquire) {
            return Err(DuckDBClientError::Programming(
                "savepoint requires an active transaction".to_string(),
            ));
        }
        let clean = name.trim().to_string();
        let mut journal = self
            .tx_journal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let op_idx = journal.ops.len();
        journal.savepoints.push((clean, op_idx));
        Ok(())
    }

    pub fn release_savepoint_tx(&self, name: &str) -> Result<(), DuckDBClientError> {
        self.ensure_open()?;
        validate_sql_identifier(name, "savepoint")?;
        if !self.in_transaction.load(Ordering::Acquire) {
            return Err(DuckDBClientError::Programming(
                "release_savepoint requires an active transaction".to_string(),
            ));
        }
        let clean = name.trim();
        let mut journal = self
            .tx_journal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(pos) = journal
            .savepoints
            .iter()
            .rposition(|(sp_name, _)| sp_name == clean)
        else {
            return Err(DuckDBClientError::Programming(format!(
                "Savepoint {clean:?} does not exist"
            )));
        };
        journal.savepoints.truncate(pos);
        Ok(())
    }

    pub fn rollback_to_savepoint_tx(
        &self,
        name: &str,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<(), DuckDBClientError> {
        self.ensure_open()?;
        validate_sql_identifier(name, "savepoint")?;
        if !self.in_transaction.load(Ordering::Acquire) {
            return Err(DuckDBClientError::Programming(
                "rollback_to_savepoint requires an active transaction".to_string(),
            ));
        }
        let clean = name.trim();
        let replay_ops = {
            let mut journal = self
                .tx_journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(pos) = journal
                .savepoints
                .iter()
                .rposition(|(sp_name, _)| sp_name == clean)
            else {
                return Err(DuckDBClientError::Programming(format!(
                    "Savepoint {clean:?} does not exist"
                )));
            };
            let target_op_len = journal.savepoints[pos].1;
            journal.savepoints.truncate(pos + 1);
            journal.ops.truncate(target_op_len);
            journal.ops.clone()
        };
        let replay_ops: Vec<(TxLogOp, Option<Arc<str>>)> = replay_ops
            .into_iter()
            .map(|op| {
                let named_sql = match &op {
                    TxLogOp::Execute { sql, .. } | TxLogOp::ExecuteMany { sql, .. } => {
                        Some(self.statement_facts(sql).named_sql)
                    }
                    TxLogOp::LoadArrow { .. } => None,
                };
                (op, named_sql)
            })
            .collect();
        let res = self
            .writer
            .execute(cancel_flag, &self.schema_epoch, true, move |conn| {
                replay_tx_ops(conn, replay_ops, cancel_flag)
            });
        self.writer.touch_last_used(Instant::now());
        res
    }
}

impl Drop for DuckDBInner {
    fn drop(&mut self) {
        self.close_all();
    }
}

fn replay_tx_ops(
    conn: &mut Connection,
    replay_ops: Vec<(TxLogOp, Option<Arc<str>>)>,
    cancel_flag: &Arc<CancelFlag>,
) -> Result<(), DuckDBClientError> {
    conn.execute_batch("ROLLBACK; BEGIN TRANSACTION")
        .map_err(DuckDBClientError::from_duckdb)?;
    for (op, named_sql) in replay_ops {
        let named_sql = named_sql.as_deref().unwrap_or_default();
        match op {
            TxLogOp::Execute { sql, params } => {
                execute_statement_on_conn(
                    conn,
                    params.effective_sql(&sql, named_sql),
                    &params,
                    false,
                )?;
            }
            TxLogOp::ExecuteMany { sql, param_sets } => {
                for params in &param_sets {
                    execute_statement_on_conn(
                        conn,
                        params.effective_sql(&sql, named_sql),
                        params,
                        false,
                    )?;
                }
            }
            TxLogOp::LoadArrow {
                table,
                source,
                columns,
                create_if_missing,
            } => {
                let replay_source = match source {
                    TxBulkLoadSource::ArrowBatches { schema, batches } => {
                        BulkLoadSource::ArrowStream(ArrowFfiInput::from_batches(
                            schema,
                            (*batches).clone(),
                        ))
                    }
                    TxBulkLoadSource::ArrowIpc(bytes) => BulkLoadSource::ArrowIpc(bytes),
                    TxBulkLoadSource::Rows {
                        columns: cols,
                        rows,
                    } => BulkLoadSource::Rows {
                        columns: cols,
                        rows,
                    },
                };
                let _ = load_arrow_on_conn(
                    conn,
                    &table,
                    replay_source,
                    columns.as_deref(),
                    create_if_missing,
                    false,
                    cancel_flag,
                )?;
            }
        }
    }
    Ok(())
}

/// Per-lease pinned DuckDB transaction holding a dedicated cloned connection and `TxJournal`.
pub(crate) struct PinnedDuckTx {
    conn: Connection,
    journal: TxJournal,
    inner: Arc<DuckDBInner>,
    observed_epoch: u64,
    active: bool,
    interrupt_handle: Arc<InterruptHandle>,
}

impl PinnedDuckTx {
    fn begin(
        inner: Arc<DuckDBInner>,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<Self, DuckDBClientError> {
        inner.ensure_open()?;
        if cancel_flag.load(Ordering::Acquire) {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query cancelled before execution".to_string(),
            ));
        }
        let conn = inner.clone_pinned_connection()?;
        let interrupt_handle = conn.interrupt_handle();
        let observed_epoch = inner.schema_epoch.load(Ordering::Acquire);
        conn.execute_batch("BEGIN TRANSACTION")
            .map_err(DuckDBClientError::from_duckdb)?;
        Ok(Self {
            conn,
            journal: TxJournal::default(),
            inner,
            observed_epoch,
            active: true,
            interrupt_handle,
        })
    }

    pub(crate) fn interrupt_handle(&self) -> Arc<InterruptHandle> {
        Arc::clone(&self.interrupt_handle)
    }

    fn sync_statement_cache(&mut self) {
        let epoch = self.inner.schema_epoch.load(Ordering::Acquire);
        if epoch != self.observed_epoch {
            self.conn.flush_prepared_statement_cache();
            self.observed_epoch = epoch;
        }
    }

    fn ensure_active(&self) -> Result<(), DuckDBClientError> {
        self.inner.ensure_open()?;
        if !self.active {
            return Err(DuckDBClientError::Transaction(
                "No active pinned transaction".to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) fn execute_sql(
        &mut self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<i64, DuckDBClientError> {
        self.ensure_active()?;
        if cancel_flag.load(Ordering::Acquire) {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query cancelled before execution".to_string(),
            ));
        }
        let facts = self.inner.checked_statement_facts(&sql)?;
        if facts.maybe_tx_control {
            let trimmed = sql.trim().trim_end_matches(';').trim();
            let trimmed_upper = trimmed.to_ascii_uppercase();
            if trimmed_upper == "BEGIN"
                || trimmed_upper == "BEGIN TRANSACTION"
                || trimmed_upper == "START TRANSACTION"
            {
                return Err(DuckDBClientError::Transaction(
                    "Cannot start a transaction within an active transaction".to_string(),
                ));
            }
            if trimmed_upper.starts_with("SAVEPOINT ") {
                let sp_name = trimmed["SAVEPOINT ".len()..].trim();
                self.savepoint(sp_name)?;
                return Ok(0);
            }
            if trimmed_upper.starts_with("ROLLBACK TO ") {
                let after_to = trimmed["ROLLBACK TO ".len()..].trim();
                let sp_name = if after_to.to_ascii_uppercase().starts_with("SAVEPOINT ") {
                    after_to["SAVEPOINT ".len()..].trim()
                } else {
                    after_to
                };
                self.rollback_to_savepoint(sp_name, cancel_flag)?;
                return Ok(0);
            }
            if trimmed_upper.starts_with("RELEASE ") {
                let after_rel = trimmed["RELEASE ".len()..].trim();
                let sp_name = if after_rel.to_ascii_uppercase().starts_with("SAVEPOINT ") {
                    after_rel["SAVEPOINT ".len()..].trim()
                } else {
                    after_rel
                };
                self.release_savepoint(sp_name)?;
                return Ok(0);
            }
        }
        self.sync_statement_cache();
        let use_cache = self.inner.statement_cache_size > 0 && facts.cacheable;
        let changed = execute_statement_on_conn(
            &mut self.conn,
            params.effective_sql(&sql, &facts.named_sql),
            &params,
            use_cache,
        )?;
        if facts.invalidates_schema {
            self.inner.schema_epoch.fetch_add(1, Ordering::Release);
        }
        if facts.mutating || !facts.read_only {
            self.journal.ops.push(TxLogOp::Execute { sql, params });
        }
        Ok(changed)
    }

    pub(crate) fn query_sql(
        &mut self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<QueryResultSet, DuckDBClientError> {
        self.ensure_active()?;
        if cancel_flag.load(Ordering::Acquire) {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query cancelled before execution".to_string(),
            ));
        }
        let facts = self.inner.checked_statement_facts(&sql)?;
        self.sync_statement_cache();
        let use_cache = self.inner.statement_cache_size > 0 && facts.cacheable;
        let res = query_rows_on_conn(
            &mut self.conn,
            params.effective_sql(&sql, &facts.named_sql),
            &params,
            cancel_flag,
            use_cache,
        )?;
        if facts.invalidates_schema {
            self.inner.schema_epoch.fetch_add(1, Ordering::Release);
        }
        if facts.mutating || !facts.read_only {
            self.journal.ops.push(TxLogOp::Execute { sql, params });
        }
        Ok(res)
    }

    pub(crate) fn query_named_arrow_shm(
        &mut self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<ArrowResultPayload, DuckDBClientError> {
        self.ensure_active()?;
        if cancel_flag.load(Ordering::Acquire) {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query cancelled before execution".to_string(),
            ));
        }
        let facts = self.inner.checked_statement_facts(&sql)?;
        self.sync_statement_cache();
        let use_cache = self.inner.statement_cache_size > 0 && facts.cacheable;
        let res = query_arrow_payload_on_conn(
            &mut self.conn,
            params.effective_sql(&sql, &facts.named_sql),
            &params,
            batch_size,
            ArrowPayloadMode::NamedShm,
            cancel_flag,
            use_cache,
        )?;
        if facts.invalidates_schema {
            self.inner.schema_epoch.fetch_add(1, Ordering::Release);
        }
        if facts.mutating || !facts.read_only {
            self.journal.ops.push(TxLogOp::Execute { sql, params });
        }
        Ok(res)
    }

    pub(crate) fn savepoint(&mut self, name: &str) -> Result<(), DuckDBClientError> {
        self.ensure_active()?;
        validate_sql_identifier(name, "savepoint")?;
        let clean = name.trim().to_string();
        let op_idx = self.journal.ops.len();
        self.journal.savepoints.push((clean, op_idx));
        Ok(())
    }

    pub(crate) fn release_savepoint(&mut self, name: &str) -> Result<(), DuckDBClientError> {
        self.ensure_active()?;
        validate_sql_identifier(name, "savepoint")?;
        let clean = name.trim();
        let Some(pos) = self
            .journal
            .savepoints
            .iter()
            .rposition(|(sp_name, _)| sp_name == clean)
        else {
            return Err(DuckDBClientError::Programming(format!(
                "Savepoint {clean:?} does not exist"
            )));
        };
        self.journal.savepoints.truncate(pos);
        Ok(())
    }

    pub(crate) fn rollback_to_savepoint(
        &mut self,
        name: &str,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<(), DuckDBClientError> {
        self.ensure_active()?;
        validate_sql_identifier(name, "savepoint")?;
        let clean = name.trim();
        let Some(pos) = self
            .journal
            .savepoints
            .iter()
            .rposition(|(sp_name, _)| sp_name == clean)
        else {
            return Err(DuckDBClientError::Programming(format!(
                "Savepoint {clean:?} does not exist"
            )));
        };
        let target_op_len = self.journal.savepoints[pos].1;
        self.journal.savepoints.truncate(pos + 1);
        self.journal.ops.truncate(target_op_len);
        let replay_ops: Vec<(TxLogOp, Option<Arc<str>>)> = self
            .journal
            .ops
            .iter()
            .cloned()
            .map(|op| {
                let named_sql = match &op {
                    TxLogOp::Execute { sql, .. } | TxLogOp::ExecuteMany { sql, .. } => {
                        Some(self.inner.statement_facts(sql).named_sql)
                    }
                    TxLogOp::LoadArrow { .. } => None,
                };
                (op, named_sql)
            })
            .collect();
        let res = replay_tx_ops(&mut self.conn, replay_ops, cancel_flag);
        self.inner.schema_epoch.fetch_add(1, Ordering::Release);
        res
    }

    pub(crate) fn commit(mut self, cancel_flag: &Arc<CancelFlag>) -> Result<(), DuckDBClientError> {
        if !self.active {
            return Ok(());
        }
        if cancel_flag.load(Ordering::Acquire) {
            let _ = self.conn.execute_batch("ROLLBACK");
            self.active = false;
            self.journal.ops.clear();
            self.journal.savepoints.clear();
            self.inner.schema_epoch.fetch_add(1, Ordering::Release);
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query cancelled before execution".to_string(),
            ));
        }
        let res = self
            .conn
            .execute_batch("COMMIT")
            .map_err(DuckDBClientError::from_duckdb);
        if res.is_err() {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
        self.active = false;
        self.journal.ops.clear();
        self.journal.savepoints.clear();
        self.inner.schema_epoch.fetch_add(1, Ordering::Release);
        self.inner.evict_idle_readers_at(Instant::now());
        res
    }

    pub(crate) fn rollback(mut self) -> Result<(), DuckDBClientError> {
        if !self.active {
            return Ok(());
        }
        let res = self
            .conn
            .execute_batch("ROLLBACK")
            .map_err(DuckDBClientError::from_duckdb);
        self.active = false;
        self.journal.ops.clear();
        self.journal.savepoints.clear();
        self.inner.schema_epoch.fetch_add(1, Ordering::Release);
        self.inner.evict_idle_readers_at(Instant::now());
        match res {
            Ok(()) => Ok(()),
            Err(err)
                if err
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("no transaction is active") =>
            {
                Ok(())
            }
            Err(err) => Err(err),
        }
    }
}

impl Drop for PinnedDuckTx {
    fn drop(&mut self) {
        if self.active {
            let _ = self.conn.execute_batch("ROLLBACK");
            self.active = false;
        }
    }
}

fn apply_session_bootstrap(
    conn: &mut Connection,
    bootstrap_stmts: &[String],
    extensions: Option<&[String]>,
    init_statements: Option<&[String]>,
) -> Result<(), DuckDBClientError> {
    for stmt in bootstrap_stmts {
        conn.execute_batch(stmt)
            .map_err(DuckDBClientError::from_duckdb)?;
    }
    if let Some(exts) = extensions {
        for ext in exts {
            let clean = ext.trim();
            if !clean.is_empty() {
                let parts: Vec<&str> = clean.split_whitespace().collect();
                if parts.len() == 3 && parts[1].eq_ignore_ascii_case("FROM") {
                    validate_sql_identifier(parts[0], "extension")?;
                    validate_sql_identifier(parts[2], "extension repository")?;
                    let install_load_sql =
                        format!("INSTALL {} FROM {}; LOAD {}", parts[0], parts[2], parts[0]);
                    conn.execute_batch(&install_load_sql)
                        .map_err(DuckDBClientError::from_duckdb)?;
                } else {
                    validate_sql_identifier(clean, "extension")?;
                    if conn.execute_batch(&format!("LOAD {clean}")).is_err() {
                        conn.execute_batch(&format!("INSTALL {clean}; LOAD {clean}"))
                            .map_err(DuckDBClientError::from_duckdb)?;
                    }
                }
            }
        }
    }
    if let Some(inits) = init_statements {
        for stmt in inits {
            let clean = stmt.trim();
            if !clean.is_empty() {
                conn.execute_batch(clean)
                    .map_err(DuckDBClientError::from_duckdb)?;
            }
        }
    }
    Ok(())
}

fn resolve_point_params<'a>(
    stmt: &Statement<'_>,
    params: &'a BoundParams,
) -> Result<Vec<&'a DuckValue>, DuckDBClientError> {
    let expected = stmt.parameter_count();
    match params {
        BoundParams::Empty => {
            if expected != 0 {
                return Err(DuckDBClientError::Programming(format!(
                    "Statement expects {expected} parameters, but none were supplied"
                )));
            }
            Ok(Vec::new())
        }
        BoundParams::Positional(values) => {
            if expected == 0 && values.is_empty() {
                return Ok(Vec::new());
            }
            let mut has_explicit_indices = true;
            let mut resolved = Vec::with_capacity(expected);
            for idx in 1..=expected {
                if let Ok(name) = stmt.parameter_name(idx)
                    && let Ok(parsed_pos) = name.parse::<usize>()
                    && parsed_pos >= 1
                    && parsed_pos <= values.len()
                {
                    resolved.push(&values[parsed_pos - 1]);
                } else {
                    has_explicit_indices = false;
                    break;
                }
            }
            if has_explicit_indices && resolved.len() == expected {
                return Ok(resolved);
            }
            if values.len() != expected {
                return Err(DuckDBClientError::Programming(format!(
                    "Invalid parameter count: passed {}, expected {expected}",
                    values.len()
                )));
            }
            Ok(values.iter().collect())
        }
        BoundParams::Named(map) => {
            let mut ordered = Vec::with_capacity(expected);
            for idx in 1..=expected {
                let raw_name = stmt
                    .parameter_name(idx)
                    .map_err(DuckDBClientError::from_duckdb)?;
                let clean = raw_name
                    .strip_prefix('$')
                    .or_else(|| raw_name.strip_prefix(':'))
                    .unwrap_or(&raw_name);
                let val = map
                    .get(clean)
                    .or_else(|| map.get(&format!("${clean}")))
                    .or_else(|| map.get(&format!(":{clean}")))
                    .ok_or_else(|| {
                        DuckDBClientError::Programming(format!(
                            "Missing named parameter {clean:?} for statement"
                        ))
                    })?;
                ordered.push(val);
            }
            Ok(ordered)
        }
    }
}

fn query_point_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
    cancel_flag: &Arc<CancelFlag>,
    use_statement_cache: bool,
    column_mode: PointColumnMode,
    collect_hints: bool,
) -> Result<PointQueryResult, DuckDBClientError> {
    if use_statement_cache {
        let mut stmt = conn
            .prepare_cached(sql)
            .map_err(DuckDBClientError::from_duckdb)?;
        let res = collect_point_row(&mut stmt, params, cancel_flag, column_mode, collect_hints);
        if res.is_err() {
            stmt.discard();
        }
        res
    } else {
        let mut stmt = conn.prepare(sql).map_err(DuckDBClientError::from_duckdb)?;
        collect_point_row(&mut stmt, params, cancel_flag, column_mode, collect_hints)
    }
}

fn collect_point_row(
    stmt: &mut Statement<'_>,
    params: &BoundParams,
    cancel_flag: &Arc<CancelFlag>,
    column_mode: PointColumnMode,
    collect_hints: bool,
) -> Result<PointQueryResult, DuckDBClientError> {
    let ordered = resolve_point_params(stmt, params)?;
    stmt.execute(params_from_iter(ordered))
        .map_err(DuckDBClientError::from_duckdb)?;

    let schema = stmt.schema();
    let fields = schema.fields();
    let col_count = fields.len();
    let mut rows = stmt.raw_query();
    let first_row = match rows.next().map_err(DuckDBClientError::from_duckdb)? {
        Some(row) => {
            if cancel_flag.load(Ordering::Acquire) {
                return Err(DuckDBClientError::QueryTimeout(
                    "DuckDB query interrupted while fetching rows".to_string(),
                ));
            }
            let mut row_vals = Vec::with_capacity(col_count);
            for (idx, field) in fields.iter().enumerate() {
                let val: DuckValue = if matches!(field.data_type(), DataType::Null) {
                    DuckValue::Null
                } else {
                    row.get(idx).map_err(DuckDBClientError::from_duckdb)?
                };
                row_vals.push(val);
            }
            Some(row_vals)
        }
        None => None,
    };
    drop(rows);

    let need_columns = match column_mode {
        PointColumnMode::None => false,
        PointColumnMode::OnHit => first_row.is_some(),
        PointColumnMode::Always => true,
    };
    let mut columns = if need_columns {
        Vec::with_capacity(col_count)
    } else {
        Vec::new()
    };
    let mut column_hints = Vec::new();
    let need_hints = collect_hints && first_row.is_some();
    if need_columns || need_hints {
        for (idx, field) in fields.iter().enumerate() {
            if need_columns {
                columns.push(field.name().clone());
            }
            if need_hints {
                let logical_type = stmt.column_logical_type(idx);
                let hint = column_hint_for_field(field, &logical_type);
                if hint != ColumnHint::Plain {
                    column_hints.resize(col_count, ColumnHint::Plain);
                    column_hints[idx] = hint;
                }
            }
        }
    }

    Ok(PointQueryResult {
        columns,
        column_hints,
        row: first_row,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::parse_arrow_ipc_batches;
    use arrow_schema::Field;
    use vertebra_db::arrow_shm::ShmArrowFrameHeader;

    fn make_pool(max_connections: usize) -> Arc<DuckDBInner> {
        DuckDBInner::open(
            ":memory:",
            false,
            max_connections,
            Some(256 * 1024 * 1024),
            Some(2),
            None,
            false,
            false,
            false,
            None,
            None,
            None,
        )
        .expect("in-memory pool should open")
    }

    #[test]
    fn test_cacheable_single_statement_classification() {
        for (sql, expected) in [
            ("SELECT 1", Some("SELECT 1")),
            ("  SELECT ?  ", Some("SELECT ?")),
            ("SELECT 'a;b'", Some("SELECT 'a;b'")),
            ("SELECT 1; SELECT 2", None),
            ("", None),
            ("   ", None),
            ("-- note\nALTER TABLE t ADD COLUMN c INT", None),
            ("/* x */ DROP TABLE t", None),
            ("SET schema = 'alt'", None),
            ("create table t(a int)", None),
        ] {
            assert_eq!(cacheable_single_statement(sql), expected, "{sql:?}");
        }
    }

    #[test]
    fn test_named_parameters_preserve_quoted_utf8_and_comments() {
        let sql = r#"SELECT 'café :v', "α:β", $tag$:v;$tag$, :v::INT /* 外 /* :v */ :v */ -- Å"#;
        assert_eq!(
            normalize_named_sql(sql),
            r#"SELECT 'café :v', "α:β", $tag$:v;$tag$, $v::INT /* 外 /* :v */ :v */ -- Å"#
        );
        assert_eq!(cacheable_single_statement(sql), Some(sql));
    }

    #[test]
    fn escape_literals_only_consume_backslashes_after_an_e_prefix() {
        for literal in [
            r"E'it\'s ; :inside'",
            r"e'it\'s \\'",
            r"'plain\'",
            r"name'plain\'",
        ] {
            let sql = format!("SELECT {literal}, :v");
            assert_eq!(normalize_named_sql(&sql), format!("SELECT {literal}, $v"));
            assert_eq!(cacheable_single_statement(&sql), Some(sql.as_str()));
            assert_eq!(
                cacheable_single_statement(&format!("{sql}; DROP TABLE t")),
                None
            );
        }
    }

    #[test]
    fn test_statement_facts_report_cacheable_and_schema_flags() {
        let pool = make_pool(1);
        assert!(pool.statement_facts("SELECT 1").cacheable);
        for sql in ["DROP TABLE t", "SELECT 1; DROP TABLE t"] {
            let facts = pool.statement_facts(sql);
            assert!(facts.invalidates_schema);
            assert!(!facts.cacheable);
        }
    }

    #[test]
    fn test_cached_statements_survive_schema_changes_across_workers() {
        let pool = make_pool(2);
        let flag = CancelFlag::new(0);
        let execute = |sql: &str| {
            pool.execute_sql(sql.into(), BoundParams::Empty, &flag)
                .unwrap()
        };
        let read = || {
            // Hold the writer while routing the read through a lazily cloned reader.
            pool.writer
                .execute(&flag, &pool.schema_epoch, false, |_| {
                    pool.query_sql("SELECT * FROM t".into(), BoundParams::Empty, &flag)
                })
                .unwrap()
        };
        execute("CREATE TABLE t(a INT)");
        execute("INSERT INTO t VALUES (1)");
        for _ in 0..3 {
            assert_eq!(read().rows[0], [DuckValue::Int(1)]);
        }
        execute("ALTER TABLE t ADD COLUMN extra INTEGER");
        assert_eq!(read().columns, ["a", "extra"]);
        execute("DROP TABLE t");
        execute("CREATE TABLE t(a VARCHAR)");
        execute("INSERT INTO t VALUES ('new')");
        assert_eq!(read().rows[0], [DuckValue::Text("new".into())]);
        let reader_epoch = pool
            .readers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)[0]
            .observed_epoch
            .load(Ordering::Relaxed);
        assert_eq!(reader_epoch, pool.schema_epoch.load(Ordering::Acquire));
    }

    #[test]
    fn test_cached_statement_rollback_and_savepoint_invalidation() {
        let pool = make_pool(2);
        let flag = CancelFlag::new(0);
        let read = || pool.query_sql("SELECT count(*) FROM r".into(), BoundParams::Empty, &flag);
        for savepoint in [false, true] {
            pool.begin_tx(&flag).unwrap();
            if savepoint {
                pool.savepoint_tx("sp").unwrap();
            }
            pool.execute_sql("CREATE TABLE r(a INT)".into(), BoundParams::Empty, &flag)
                .unwrap();
            assert_eq!(read().unwrap().rows[0], [DuckValue::BigInt(0)]);
            if savepoint {
                pool.rollback_to_savepoint_tx("sp", &flag).unwrap();
            } else {
                pool.rollback_tx(&flag).unwrap();
            }
            assert!(matches!(read(), Err(DuckDBClientError::Programming(_))));
        }
        pool.rollback_tx(&flag).unwrap();
    }

    #[test]
    fn test_failed_cached_statement_is_discarded() {
        let pool = make_pool(1);
        let flag = CancelFlag::new(0);
        let cast = |s: &str| {
            pool.query_sql(
                "SELECT CAST(? AS INTEGER)".into(),
                BoundParams::Positional(vec![DuckValue::Text(s.into())]),
                &flag,
            )
        };
        assert!(matches!(cast("x"), Err(DuckDBClientError::Data(_))));
        assert_eq!(cast("7").unwrap().rows[0], [DuckValue::Int(7)]);
    }

    #[test]
    fn test_statement_cache_disabled_with_zero_capacity() {
        let pool = DuckDBInner::open_with_statement_cache_size(
            ":memory:",
            false,
            1,
            None,
            Some(2),
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            0,
        )
        .unwrap();
        assert_eq!(pool.statement_cache_size, 0);
        let flag = CancelFlag::new(0);
        pool.execute_sql(
            "CREATE TABLE t AS SELECT 1 AS a".into(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
        let read = || {
            pool.query_sql(
                "SELECT * FROM t WHERE a = ?".into(),
                BoundParams::Positional(vec![DuckValue::Int(1)]),
                &flag,
            )
            .unwrap()
        };
        assert_eq!(read().columns, ["a"]);
        assert_eq!(read().rows[0], [DuckValue::Int(1)]);
        pool.execute_sql(
            "ALTER TABLE t RENAME COLUMN a TO b".into(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
        assert_eq!(
            pool.query_sql("SELECT * FROM t".into(), BoundParams::Empty, &flag)
                .unwrap()
                .columns,
            ["b"]
        );
    }

    #[test]
    fn test_pool_bootstrap_and_shared_catalog() {
        let pool = make_pool(4);
        assert!(pool.is_in_memory);
        assert_eq!(pool.max_connections, 4);
        assert!(
            pool.bootstrap_statements
                .iter()
                .any(|s| s.contains("memory_limit"))
        );

        let flag = pool.register_cancel_flag();
        pool.execute_sql(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, label VARCHAR, score DOUBLE)".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .expect("DDL should succeed");

        let sets = vec![
            BoundParams::Positional(vec![
                DuckValue::Int(1),
                DuckValue::Text("alpha".to_string()),
                DuckValue::Double(1.5),
            ]),
            BoundParams::Positional(vec![
                DuckValue::Int(2),
                DuckValue::Text("beta".to_string()),
                DuckValue::Double(2.5),
            ]),
        ];
        let inserted = pool
            .execute_many_sql(
                "INSERT INTO items VALUES (?, ?, ?)".to_string(),
                sets,
                &flag,
            )
            .expect("execute_many should succeed");
        assert_eq!(inserted, 2);

        let mut named = HashMap::new();
        named.insert("min_score".to_string(), DuckValue::Double(2.0));
        let res = pool
            .query_sql(
                "SELECT id, label FROM items WHERE score >= :min_score".to_string(),
                BoundParams::Named(named),
                &flag,
            )
            .expect("named query should succeed");
        assert_eq!(res.columns, vec!["id", "label"]);
        assert_eq!(res.rows.len(), 1);
    }

    #[test]
    fn test_transactions_and_error_classification() {
        let pool = make_pool(2);
        let flag = pool.register_cancel_flag();
        pool.execute_sql(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER)".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();

        pool.begin_tx(&flag).unwrap();
        assert!(pool.in_transaction.load(Ordering::Acquire));
        pool.execute_sql(
            "INSERT INTO accounts VALUES (1, 100)".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
        pool.rollback_tx(&flag).unwrap();
        assert!(!pool.in_transaction.load(Ordering::Acquire));

        let res = pool
            .query_sql(
                "SELECT COUNT(*) AS cnt FROM accounts".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .unwrap();
        assert_eq!(res.rows[0][0], DuckValue::BigInt(0));

        pool.begin_tx(&flag).unwrap();
        pool.execute_sql(
            "INSERT INTO accounts VALUES (1, 250)".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
        pool.commit_tx(&flag).unwrap();

        let dup_err = pool
            .execute_sql(
                "INSERT INTO accounts VALUES (1, 500)".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .unwrap_err();
        assert!(matches!(dup_err, DuckDBClientError::Integrity(_)));

        let syntax_err = pool
            .execute_sql("SELEC BROKEN".to_string(), BoundParams::Empty, &flag)
            .unwrap_err();
        assert!(matches!(syntax_err, DuckDBClientError::Programming(_)));
    }

    #[test]
    fn test_arrow_shm_and_appender_roundtrip() {
        let pool = make_pool(2);
        let flag = pool.register_cancel_flag();
        pool.execute_sql(
            "CREATE TABLE metrics (id INTEGER, name VARCHAR, val DOUBLE)".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
        pool.execute_sql(
            "INSERT INTO metrics VALUES (1, 'cpu', 0.75), (2, 'mem', 0.50), (3, 'io', 0.25)"
                .to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();

        let (shm_name, byte_len, row_count, region) = match pool
            .query_arrow_payload(
                "SELECT id, name, val FROM metrics ORDER BY id".to_string(),
                BoundParams::Empty,
                2,
                0,
                &flag,
            )
            .expect("query_arrow_payload should succeed")
        {
            ArrowResultPayload::Shm {
                shm_name,
                byte_len,
                row_count,
                region,
            } => (shm_name, byte_len, row_count, region),
            ArrowResultPayload::Inline { .. } => {
                panic!("expected shared-memory VTBARROW payload for threshold_rows = 0")
            }
        };
        assert_eq!(row_count, 3);
        assert!(byte_len > 0);

        assert!(shm_name.len() <= 31);
        let full_region_len = region.len();
        assert!(full_region_len >= ShmArrowFrameHeader::SIZE + byte_len);
        // SAFETY: `region` maps `full_region_len` readable bytes immobilized by `Arc`.
        let full_slice = unsafe { std::slice::from_raw_parts(region.as_ptr(), full_region_len) };
        assert_eq!(&full_slice[..8], b"VTBARROW");

        let loaded = pool
            .load_arrow_bulk(
                "metrics_copy".to_string(),
                BulkLoadSource::ArrowIpc(full_slice.to_vec()),
                None,
                true,
                &flag,
            )
            .expect("load_arrow_bulk should succeed on page-padded VTBARROW slice");
        assert_eq!(loaded, 3);

        let verify = pool
            .query_sql(
                "SELECT COUNT(*) FROM metrics_copy".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .unwrap();
        assert_eq!(verify.rows[0][0], DuckValue::BigInt(3));
    }

    #[test]
    fn test_mutating_cte_journal_and_arrow_ipc_file_padding() {
        let pool = make_pool(2);
        let flag = pool.register_cancel_flag();
        pool.execute_sql(
            "CREATE TABLE cte_tbl (id INTEGER PRIMARY KEY, label VARCHAR)".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();

        pool.begin_tx(&flag).unwrap();
        pool.savepoint_tx("sp_before_cte").unwrap();
        let cte_res = pool
            .query_sql(
                "/* lead comment */ WITH src AS (SELECT 10 AS id, 'cte_row' AS label) INSERT INTO cte_tbl SELECT * FROM src RETURNING id".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .unwrap();
        assert_eq!(cte_res.rows.len(), 1);
        pool.savepoint_tx("sp_after_cte").unwrap();
        pool.execute_sql(
            "INSERT INTO cte_tbl VALUES (20, 'discarded')".to_string(),
            BoundParams::Empty,
            &flag,
        )
        .unwrap();
        pool.rollback_to_savepoint_tx("sp_after_cte", &flag)
            .unwrap();
        pool.commit_tx(&flag).unwrap();

        let kept = pool
            .query_sql(
                "SELECT id, label FROM cte_tbl ORDER BY id".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .unwrap();
        assert_eq!(kept.rows.len(), 1);
        assert_eq!(kept.rows[0][0], DuckValue::Int(10));

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(arrow_array::Int32Array::from(vec![7, 8]))],
        )
        .unwrap();
        let mut file_bytes = Vec::new();
        {
            let mut fw = arrow_ipc::writer::FileWriter::try_new(&mut file_bytes, &schema).unwrap();
            fw.write(&batch).unwrap();
            fw.finish().unwrap();
        }
        let header = ShmArrowFrameHeader {
            magic: *b"VTBARROW",
            byte_len: file_bytes.len() as u64,
        };
        let mut padded_frame = Vec::with_capacity(4096);
        padded_frame.extend_from_slice(&header.to_bytes());
        padded_frame.extend_from_slice(&file_bytes);
        padded_frame.resize(4096, 0);
        let (parsed_schema, parsed_batches) = parse_arrow_ipc_batches(&padded_frame)
            .expect("page-padded VTBARROW wrapping Arrow IPC File should parse");
        assert_eq!(parsed_schema.fields().len(), 1);
        assert_eq!(parsed_batches[0].num_rows(), 2);
    }

    #[test]
    fn test_shared_secret_catalog_across_pooled_workers() {
        let pool = make_pool(3);
        let flag = pool.register_cancel_flag();
        pool.execute_sql(
            "CREATE OR REPLACE SECRET test_http_secret (TYPE http, BEARER_TOKEN 'tok_v1')"
                .to_string(),
            BoundParams::Empty,
            &flag,
        )
        .expect("CREATE OR REPLACE SECRET TYPE http should succeed");

        for _ in 0..4 {
            let res = pool
                .query_sql(
                    "SELECT name, type FROM duckdb_secrets() WHERE name = 'test_http_secret'"
                        .to_string(),
                    BoundParams::Empty,
                    &flag,
                )
                .expect("reader worker should see shared SecretManager catalog");
            assert_eq!(res.rows.len(), 1);
            assert_eq!(
                res.rows[0][0],
                DuckValue::Text("test_http_secret".to_string())
            );
            assert_eq!(res.rows[0][1], DuckValue::Text("http".to_string()));
        }
    }

    fn run(pool: &DuckDBInner, sql: &str, params: BoundParams) -> StatementOutcome {
        let flag = pool.register_cancel_flag();
        pool.run_statement(sql.to_string(), params, &flag)
            .unwrap_or_else(|err| panic!("{sql} should succeed: {err}"))
    }

    #[test]
    fn test_run_statement_outcomes() {
        let pool = make_pool(2);

        let query = run(&pool, "SELECT 1 AS a", BoundParams::Empty);
        assert_eq!(query.columns, Some(vec!["a".to_string()]));
        assert_eq!(query.rows.len(), 1);
        assert_eq!(query.rowcount, -1);

        let ddl = run(
            &pool,
            "CREATE TABLE outcome_tbl (id INTEGER PRIMARY KEY, label VARCHAR)",
            BoundParams::Empty,
        );
        assert_eq!(ddl.columns, None);
        assert!(ddl.rows.is_empty());
        assert_eq!(ddl.rowcount, 0);

        let empty = run(
            &pool,
            "SELECT id, label FROM outcome_tbl WHERE 1 = 0",
            BoundParams::Empty,
        );
        assert_eq!(
            empty.columns,
            Some(vec!["id".to_string(), "label".to_string()])
        );
        assert!(empty.rows.is_empty());
        assert_eq!(empty.rowcount, -1);

        let insert = run(
            &pool,
            "INSERT INTO outcome_tbl VALUES (1, 'a'), (2, 'b')",
            BoundParams::Empty,
        );
        assert_eq!(insert.columns, None);
        assert!(insert.rows.is_empty());
        assert_eq!(insert.rowcount, 2);

        let returning = run(
            &pool,
            "INSERT INTO outcome_tbl VALUES (3, 'c'), (4, 'd') RETURNING id",
            BoundParams::Empty,
        );
        assert_eq!(returning.columns, Some(vec!["id".to_string()]));
        assert_eq!(returning.rows.len(), 2);
        assert_eq!(returning.rowcount, 2);

        let mut named = HashMap::new();
        named.insert("v".to_string(), DuckValue::Int(7));
        let named_res = run(&pool, "SELECT $v AS v", BoundParams::Named(named));
        assert_eq!(named_res.columns, Some(vec!["v".to_string()]));
        assert_eq!(named_res.rows, vec![vec![DuckValue::Int(7)]]);

        let mut colon_named = HashMap::new();
        colon_named.insert("min_id".to_string(), DuckValue::Int(3));
        let colon_res = run(
            &pool,
            "SELECT id FROM outcome_tbl WHERE id >= :min_id ORDER BY id",
            BoundParams::Named(colon_named),
        );
        assert_eq!(colon_res.rows.len(), 2);
    }

    #[test]
    fn test_run_statement_transaction_control_and_many() {
        let pool = make_pool(2);
        run(
            &pool,
            "CREATE TABLE tx_tbl (id INTEGER PRIMARY KEY)",
            BoundParams::Empty,
        );

        let begin = run(&pool, "BEGIN", BoundParams::Empty);
        assert_eq!(begin.columns, None);
        assert_eq!(begin.rowcount, 0);
        assert!(pool.in_transaction.load(Ordering::Acquire));
        let inserted = run(&pool, "INSERT INTO tx_tbl VALUES (1)", BoundParams::Empty);
        assert_eq!(inserted.rowcount, 1);
        let rollback = run(&pool, "ROLLBACK;", BoundParams::Empty);
        assert_eq!(rollback.columns, None);
        assert_eq!(rollback.rowcount, 0);
        assert!(!pool.in_transaction.load(Ordering::Acquire));
        let count = run(&pool, "SELECT COUNT(*) FROM tx_tbl", BoundParams::Empty);
        assert_eq!(count.rows[0][0], DuckValue::BigInt(0));

        let flag = pool.register_cancel_flag();
        let sets = (1..=3)
            .map(|id| BoundParams::Positional(vec![DuckValue::Int(id)]))
            .collect();
        let many = pool
            .run_statement_many("INSERT INTO tx_tbl VALUES (?)".to_string(), sets, &flag)
            .expect("run_statement_many should succeed");
        assert_eq!(many.columns, None);
        assert!(many.rows.is_empty());
        assert_eq!(many.rowcount, 3);

        let none = pool
            .run_statement_many(
                "INSERT INTO tx_tbl VALUES (?)".to_string(),
                Vec::new(),
                &flag,
            )
            .expect("empty run_statement_many should succeed");
        assert_eq!(none.rowcount, 0);
        let count = run(&pool, "SELECT COUNT(*) FROM tx_tbl", BoundParams::Empty);
        assert_eq!(count.rows[0][0], DuckValue::BigInt(3));
    }

    #[test]
    fn test_run_statement_rejects_mutation_on_read_only_database() {
        let dir = tempfile::tempdir().expect("tempdir should be created");
        let path = dir.path().join("ro.duckdb");
        let path_str = path.to_str().expect("tempdir path should be UTF-8");
        let open = |read_only: bool| {
            DuckDBInner::open(
                path_str, read_only, 1, None, None, None, false, false, false, None, None, None,
            )
            .expect("file-backed pool should open")
        };
        let writer = open(false);
        run(
            &writer,
            "CREATE TABLE ro_tbl (id INTEGER)",
            BoundParams::Empty,
        );
        writer.close_all();
        drop(writer);

        let reader = open(true);
        let flag = reader.register_cancel_flag();
        for sql in [
            "INSERT INTO ro_tbl VALUES (1)",
            "INSERT INTO ro_tbl VALUES (1) RETURNING id",
        ] {
            let err = reader
                .run_statement(sql.to_string(), BoundParams::Empty, &flag)
                .unwrap_err();
            assert!(
                matches!(err, DuckDBClientError::Programming(_)),
                "{sql}: {err}"
            );
        }
        let many_err = reader
            .run_statement_many(
                "INSERT INTO ro_tbl VALUES (?)".to_string(),
                vec![BoundParams::Positional(vec![DuckValue::Int(1)])],
                &flag,
            )
            .unwrap_err();
        assert!(matches!(many_err, DuckDBClientError::Programming(_)));
        let rows = run(&reader, "SELECT COUNT(*) FROM ro_tbl", BoundParams::Empty);
        assert_eq!(rows.rows[0][0], DuckValue::BigInt(0));
    }

    #[test]
    fn test_temporary_secret_ddl_allowed_on_read_only_database() {
        assert!(!is_mutating_sql(
            "CREATE TEMPORARY SECRET s1 (TYPE http, BEARER_TOKEN 'tok')"
        ));
        assert!(!is_mutating_sql(
            "CREATE OR REPLACE TEMPORARY SECRET s1 (TYPE http, BEARER_TOKEN 'tok');"
        ));
        assert!(!is_mutating_sql(
            "CREATE OR REPLACE TEMP SECRET s1 (TYPE http, BEARER_TOKEN 'tok')"
        ));
        assert!(!is_mutating_sql("DROP TEMPORARY SECRET IF EXISTS s1"));
        assert!(!is_mutating_sql("DROP TEMP SECRET IF EXISTS s1"));
        assert!(is_mutating_sql(
            "CREATE SECRET s1 (TYPE http, BEARER_TOKEN 'tok')"
        ));
        assert!(is_mutating_sql(
            "CREATE PERSISTENT SECRET s1 (TYPE http, BEARER_TOKEN 'tok')"
        ));
        assert!(is_mutating_sql("DROP SECRET s1"));
        assert!(is_mutating_sql("CREATE TEMPORARY TABLE tmp_t (id INTEGER)"));
        assert!(is_mutating_sql(
            "CREATE TEMPORARY SECRET s1 (TYPE http); INSERT INTO t VALUES (1)"
        ));

        let dir = tempfile::tempdir().expect("tempdir should be created");
        let path = dir.path().join("ro_secret.duckdb");
        let path_str = path.to_str().expect("tempdir path should be UTF-8");
        let writer = DuckDBInner::open(
            path_str, false, 1, None, None, None, false, false, false, None, None, None,
        )
        .expect("writer pool should open");
        run(
            &writer,
            "CREATE TABLE ro_sec_tbl (id INTEGER)",
            BoundParams::Empty,
        );
        writer.close_all();
        drop(writer);

        let reader = DuckDBInner::open(
            path_str, true, 1, None, None, None, false, false, false, None, None, None,
        )
        .expect("read-only pool should open");
        let flag = reader.register_cancel_flag();
        reader
            .execute_sql(
                "CREATE OR REPLACE TEMPORARY SECRET ro_http (TYPE http, BEARER_TOKEN 'tok1')"
                    .to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("temporary secret creation should succeed on read-only connection");
        let visible = reader
            .query_sql(
                "SELECT name FROM duckdb_secrets() WHERE name = 'ro_http'".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("duckdb_secrets query should succeed");
        assert_eq!(visible.rows.len(), 1);
        reader
            .execute_sql(
                "DROP TEMPORARY SECRET ro_http".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("temporary secret drop should succeed on read-only connection");
    }

    #[test]
    fn test_statement_facts_cache() {
        let pool = make_pool(1);
        assert_eq!(pool.statement_facts_len(), 0);
        run(&pool, "SELECT 1 AS a", BoundParams::Empty);
        run(&pool, "SELECT 1 AS a", BoundParams::Empty);
        assert_eq!(pool.statement_facts_len(), 1);

        let select = pool.statement_facts("SELECT :v AS v");
        assert!(select.read_only && select.returns_rows);
        assert!(!select.mutating && !select.maybe_tx_control);
        assert_eq!(&*select.named_sql, "SELECT $v AS v");
        let insert = pool.statement_facts("INSERT INTO t VALUES (1)");
        assert!(insert.mutating && !insert.read_only && !insert.returns_rows);
        for sql in [
            "BEGIN",
            "START TRANSACTION",
            "COMMIT",
            "END TRANSACTION",
            "ROLLBACK TO sp",
            "ABORT",
            "SAVEPOINT sp",
            "RELEASE sp",
        ] {
            assert!(pool.statement_facts(sql).maybe_tx_control, "{sql}");
        }

        let fresh = make_pool(1);
        for idx in 0..=STATEMENT_FACTS_CAPACITY {
            fresh.statement_facts(&format!("SELECT {idx}"));
        }
        assert_eq!(fresh.statement_facts_len(), 1);
    }

    #[test]
    fn test_load_arrow_ffi_stream_and_savepoint_replay() {
        use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
        use arrow_array::{Int64Array, RecordBatchIterator, RecordBatchReader, StringArray};

        let inner = DuckDBInner::open(
            ":memory:",
            false,
            1,
            None,
            Some(1),
            None,
            false,
            false,
            false,
            None,
            None,
            None,
        )
        .expect("open duckdb");
        let cancel = CancelFlag::new(0);
        inner
            .execute_sql(
                "CREATE TABLE ffi_items (id BIGINT, label VARCHAR)".to_string(),
                BoundParams::Empty,
                &cancel,
            )
            .expect("create table");

        let make_stream = |ids: Vec<i64>, labels: Vec<&str>| -> ArrowFfiInput {
            let schema = Arc::new(Schema::new(vec![
                Field::new("label", DataType::Utf8, false),
                Field::new("id", DataType::Int64, false),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(labels)),
                    Arc::new(Int64Array::from(ids)),
                ],
            )
            .expect("batch");
            let reader: Box<dyn RecordBatchReader + Send> =
                Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema));
            let mut ffi_stream = FFI_ArrowArrayStream::new(reader);
            // SAFETY: freshly constructed FFI_ArrowArrayStream.
            let stream_reader = unsafe { RecordBatchStreamReader::from_raw(&raw mut ffi_stream) }
                .expect("stream reader");
            ArrowFfiInput::from_stream(stream_reader)
        };

        inner.begin_tx(&cancel).expect("begin");
        let n1 = inner
            .load_arrow_bulk(
                "ffi_items".to_string(),
                BulkLoadSource::ArrowStream(make_stream(vec![1, 2], vec!["a", "b"])),
                Some(vec!["id".to_string(), "label".to_string()]),
                false,
                &cancel,
            )
            .expect("first ffi load");
        assert_eq!(n1, 2);

        inner.savepoint_tx("sp1").expect("savepoint");
        let n2 = inner
            .load_arrow_bulk(
                "ffi_items".to_string(),
                BulkLoadSource::ArrowStream(make_stream(vec![3], vec!["c"])),
                Some(vec!["id".to_string(), "label".to_string()]),
                false,
                &cancel,
            )
            .expect("second ffi load");
        assert_eq!(n2, 1);

        inner
            .rollback_to_savepoint_tx("sp1", &cancel)
            .expect("rollback savepoint");
        inner.commit_tx(&cancel).expect("commit");

        let res = inner
            .query_sql(
                "SELECT id, label FROM ffi_items ORDER BY id".to_string(),
                BoundParams::Empty,
                &cancel,
            )
            .expect("query");
        assert_eq!(
            res.rows,
            vec![
                vec![DuckValue::BigInt(1), DuckValue::Text("a".to_string())],
                vec![DuckValue::BigInt(2), DuckValue::Text("b".to_string())],
            ]
        );
    }

    #[test]
    fn test_lazy_pool_startup_opens_single_writer_and_validates_options() {
        let pool = DuckDBInner::open_with_pool_options(
            ":memory:",
            false,
            6,
            Some(256 * 1024 * 1024),
            Some(2),
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            DEFAULT_STATEMENT_CACHE_SIZE,
            3,
            None,
        )
        .expect("lazy pool should open");
        assert_eq!(pool.open_connections(), 1);
        assert_eq!(pool.min_connections, 3);
        assert_eq!(pool.pool_recycle_seconds, None);
        pool.close_all();
        assert_eq!(pool.open_connections(), 0);

        for (max_c, min_c, recycle) in [(0, 1, None), (4, 0, None), (4, 5, None), (4, 1, Some(0))] {
            let err = DuckDBInner::open_with_pool_options(
                ":memory:",
                false,
                max_c,
                None,
                None,
                None,
                false,
                false,
                false,
                None,
                None,
                None,
                DEFAULT_STATEMENT_CACHE_SIZE,
                min_c,
                recycle,
            )
            .unwrap_err();
            assert!(
                matches!(err, DuckDBClientError::InvalidInput(_)),
                "max={max_c}, min={min_c}, recycle={recycle:?}: {err}"
            );
        }
    }

    #[test]
    fn test_lazy_pool_contention_scales_readers_with_bootstrap() {
        let pool = DuckDBInner::open_with_pool_options(
            ":memory:",
            false,
            4,
            Some(256 * 1024 * 1024),
            Some(2),
            None,
            false,
            false,
            false,
            None,
            None,
            Some(vec!["SET default_null_order = 'nulls_first'".to_string()]),
            DEFAULT_STATEMENT_CACHE_SIZE,
            2,
            None,
        )
        .expect("pool with init_statements should open");
        assert_eq!(pool.open_connections(), 1);
        let flag = CancelFlag::new(0);
        let barrier = Arc::new(std::sync::Barrier::new(3));
        pool.writer
            .execute(&flag, &pool.schema_epoch, false, |_| {
                std::thread::scope(|scope| {
                    let mut handles = Vec::new();
                    for _ in 0..2 {
                        let pool = Arc::clone(&pool);
                        let flag = Arc::clone(&flag);
                        let barrier = Arc::clone(&barrier);
                        handles.push(scope.spawn(move || {
                            barrier.wait();
                            pool.query_sql(
                                "SELECT current_setting('default_null_order')".to_string(),
                                BoundParams::Empty,
                                &flag,
                            )
                            .expect("concurrent reader query should succeed")
                        }));
                    }
                    barrier.wait();
                    for handle in handles {
                        let res = handle.join().expect("thread should join");
                        assert_eq!(res.rows[0], [DuckValue::Text("NULLS_FIRST".to_string())]);
                    }
                });
                Ok(())
            })
            .expect("writer execute should succeed");
        let open = pool.open_connections();
        assert!(
            (2..=4).contains(&open),
            "expected reader scale-up between 2 and 4, got {open}"
        );
    }

    #[test]
    fn test_opportunistic_idle_shrink_with_synthetic_instant() {
        let pool = DuckDBInner::open_with_pool_options(
            ":memory:",
            false,
            4,
            Some(256 * 1024 * 1024),
            Some(2),
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            DEFAULT_STATEMENT_CACHE_SIZE,
            2,
            None,
        )
        .expect("pool should open");
        let flag = CancelFlag::new(0);
        let barrier = Arc::new(std::sync::Barrier::new(4));
        pool.writer
            .execute(&flag, &pool.schema_epoch, false, |_| {
                std::thread::scope(|scope| {
                    let mut handles = Vec::new();
                    for _ in 0..3 {
                        let pool = Arc::clone(&pool);
                        let flag = Arc::clone(&flag);
                        let barrier = Arc::clone(&barrier);
                        handles.push(scope.spawn(move || {
                            let checkout = pool.select_worker(true).expect("reader checkout");
                            checkout
                                .slot
                                .execute(&flag, &pool.schema_epoch, false, |_| {
                                    barrier.wait();
                                    Ok(())
                                })
                                .expect("reader execute");
                        }));
                    }
                    barrier.wait();
                    for handle in handles {
                        handle.join().expect("thread should join");
                    }
                });
                Ok(())
            })
            .expect("writer execute should succeed");
        assert_eq!(pool.open_connections(), 4);

        let pinned_reader = {
            let readers = pool
                .readers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Arc::clone(&readers[0])
        };
        pinned_reader.busy.store(true, Ordering::Release);
        let expired_now = Instant::now() + Duration::from_secs(DEFAULT_IDLE_SHRINK_SECONDS + 1);
        pool.evict_idle_readers_at(expired_now);
        assert_eq!(pool.open_connections(), 2);
        {
            let readers = pool
                .readers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            assert_eq!(readers.len(), 1);
            assert!(Arc::ptr_eq(&readers[0], &pinned_reader));
        }

        pinned_reader.busy.store(false, Ordering::Release);
        pool.evict_idle_readers_at(expired_now);
        assert_eq!(pool.open_connections(), 2);
    }

    #[test]
    fn test_opportunistic_age_recycle_and_writer_tx_guard() {
        let pool = DuckDBInner::open_with_pool_options(
            ":memory:",
            false,
            4,
            Some(256 * 1024 * 1024),
            Some(2),
            None,
            false,
            false,
            false,
            None,
            None,
            None,
            DEFAULT_STATEMENT_CACHE_SIZE,
            2,
            Some(5),
        )
        .expect("pool with recycle should open");
        let flag = CancelFlag::new(0);
        run(
            &pool,
            "CREATE TABLE mem_keep (id INTEGER)",
            BoundParams::Empty,
        );
        run(
            &pool,
            "INSERT INTO mem_keep VALUES (42)",
            BoundParams::Empty,
        );

        pool.writer
            .execute(&flag, &pool.schema_epoch, false, |_| {
                pool.query_sql(
                    "SELECT count(*) FROM mem_keep".to_string(),
                    BoundParams::Empty,
                    &flag,
                )
            })
            .expect("reader query should succeed");
        assert_eq!(pool.open_connections(), 2);

        let after_recycle = Instant::now() + Duration::from_secs(6);
        pool.evict_idle_readers_at(after_recycle);
        assert_eq!(pool.open_connections(), 1);

        let initial_handle = Arc::clone(
            &pool
                .writer
                .interrupt_handle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        pool.begin_tx(&flag).expect("begin_tx should succeed");
        run(
            &pool,
            "INSERT INTO mem_keep VALUES (99)",
            BoundParams::Empty,
        );
        pool.maybe_recycle_writer_at(after_recycle)
            .expect("writer recycle check inside tx should succeed as no-op");
        let mid_tx_handle = Arc::clone(
            &pool
                .writer
                .interrupt_handle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        assert!(
            Arc::ptr_eq(&initial_handle, &mid_tx_handle),
            "writer must never recycle mid-transaction"
        );
        pool.commit_tx(&flag).expect("commit_tx should succeed");

        pool.maybe_recycle_writer_at(after_recycle)
            .expect("writer recycle after commit should succeed");
        let recycled_handle = Arc::clone(
            &pool
                .writer
                .interrupt_handle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        assert!(
            !Arc::ptr_eq(&initial_handle, &recycled_handle),
            "writer interrupt handle should refresh on recycle"
        );

        let res = run(
            &pool,
            "SELECT id FROM mem_keep ORDER BY id",
            BoundParams::Empty,
        );
        assert_eq!(
            res.rows,
            vec![vec![DuckValue::Int(42)], vec![DuckValue::Int(99)]]
        );
    }

    #[test]
    fn interrupt_matching_retries_until_worker_stops_across_startup_races() {
        let pool = make_pool(1);
        for iter in 0..200_u64 {
            let cancel_flag = pool.register_cancel_flag();
            let pool_q = Arc::clone(&pool);
            let flag_q = Arc::clone(&cancel_flag);
            let (tx, rx) = std::sync::mpsc::channel();
            let worker = std::thread::spawn(move || {
                let res = pool_q.query_sql(
                    "SELECT max(random() * i) FROM range(100000000000) t(i)".to_string(),
                    BoundParams::Empty,
                    &flag_q,
                );
                let _ = tx.send(res);
            });
            let delay_us = (iter % 20) * 50;
            if delay_us > 0 {
                std::thread::sleep(Duration::from_micros(delay_us));
            }
            pool.interrupt_matching(&cancel_flag);
            let res = rx
                .recv_timeout(Duration::from_secs(5))
                .expect("cancelled DuckDB query must finish within 5s");
            worker.join().expect("worker thread should exit cleanly");
            assert!(
                matches!(res, Err(DuckDBClientError::QueryTimeout(_))),
                "iteration {iter} (delay {delay_us}us) returned {res:?}"
            );
            let follow_flag = pool.register_cancel_flag();
            let follow = pool
                .query_sql("SELECT 1".to_string(), BoundParams::Empty, &follow_flag)
                .expect("SELECT 1 after interrupt must succeed");
            assert_eq!(follow.rows, vec![vec![DuckValue::Int(1)]]);
        }
    }

    #[test]
    fn interrupt_all_cancels_queued_operations_waiting_on_slot() {
        let pool = make_pool(1);
        let queued_flag = pool.register_cancel_flag();
        pool.interrupt_all();
        let res = pool.query_sql("SELECT 1".to_string(), BoundParams::Empty, &queued_flag);
        assert!(
            matches!(res, Err(DuckDBClientError::QueryTimeout(_))),
            "queued op registered before interrupt_all must abort: {res:?}"
        );
        let fresh_flag = pool.register_cancel_flag();
        let fresh = pool
            .query_sql("SELECT 7".to_string(), BoundParams::Empty, &fresh_flag)
            .expect("operation registered after interrupt_all must succeed");
        assert_eq!(fresh.rows, vec![vec![DuckValue::Int(7)]]);
    }

    #[test]
    fn test_query_point_sql_hit_miss_params_and_read_only() {
        let pool = make_pool(2);
        let flag = CancelFlag::new(0);
        run(
            &pool,
            "CREATE TABLE pt_users (id INTEGER PRIMARY KEY, name VARCHAR, note VARCHAR)",
            BoundParams::Empty,
        );
        run(
            &pool,
            "INSERT INTO pt_users VALUES (1, 'alice', NULL), (2, 'bob', 'vip')",
            BoundParams::Empty,
        );

        let sql_pos = "SELECT id, name, note FROM pt_users WHERE id = ?".to_string();
        let hit = pool
            .query_point_sql(
                sql_pos.clone(),
                BoundParams::Positional(vec![DuckValue::Int(1)]),
                &flag,
            )
            .expect("positional point select should succeed")
            .expect("row id=1 should exist");
        assert_eq!(hit.0, vec!["id", "name", "note"]);
        assert_eq!(
            hit.1,
            vec![
                DuckValue::Int(1),
                DuckValue::Text("alice".to_string()),
                DuckValue::Null,
            ]
        );

        let miss = pool
            .query_point_sql(
                sql_pos,
                BoundParams::Positional(vec![DuckValue::Int(999)]),
                &flag,
            )
            .expect("0-row miss should succeed");
        assert!(miss.is_none());

        let mut named = HashMap::new();
        named.insert("id".to_string(), DuckValue::Int(2));
        let named_hit = pool
            .query_point_sql(
                "SELECT id, name FROM pt_users WHERE id = :id".to_string(),
                BoundParams::Named(named),
                &flag,
            )
            .expect("named point select should succeed")
            .expect("row id=2 should exist");
        assert_eq!(named_hit.0, vec!["id", "name"]);
        assert_eq!(
            named_hit.1,
            vec![DuckValue::Int(2), DuckValue::Text("bob".to_string())]
        );

        for expected in [0_i64, 0_i64] {
            let first = pool
                .query_point_sql(
                    "SELECT i FROM range(10) t(i) ORDER BY i".to_string(),
                    BoundParams::Empty,
                    &flag,
                )
                .expect("multi-row point select should stop cleanly after first row")
                .expect("range(10) should yield a first row");
            assert_eq!(first.1, vec![DuckValue::BigInt(expected)]);
        }

        let nul_err = pool
            .query_point_sql("SELECT 1\0".to_string(), BoundParams::Empty, &flag)
            .expect_err("NUL byte must be rejected");
        assert!(matches!(nul_err, DuckDBClientError::InvalidInput(_)));

        let tmp = tempfile::NamedTempFile::new().expect("temp file path");
        let path = tmp.path().to_str().expect("utf8 path").to_string();
        drop(tmp);
        {
            let rw = DuckDBInner::open(
                &path, false, 1, None, None, None, false, false, false, None, None, None,
            )
            .expect("rw file db should open");
            run(&rw, "CREATE TABLE ro_pt (id INT)", BoundParams::Empty);
        }
        let ro = DuckDBInner::open(
            &path, true, 1, None, None, None, false, false, false, None, None, None,
        )
        .expect("ro file db should open");
        let ro_err = ro
            .query_point_sql(
                "INSERT INTO ro_pt VALUES (1) RETURNING id".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect_err("mutating statement in read-only mode must fail");
        assert!(matches!(ro_err, DuckDBClientError::Programming(_)));
    }

    #[test]
    fn test_named_memory_sharing_isolation_conflicts_and_last_close_reset() {
        let open_named = |db: &str, read_only: bool, cfg: Option<HashMap<String, String>>| {
            DuckDBInner::open(
                db, read_only, 2, None, None, None, false, false, false, cfg, None, None,
            )
        };

        let p1 = open_named(":memory:t07_shared", false, None).expect("first open");
        let p2 = open_named(":memory:t07_shared", false, None).expect("second open");
        let other = open_named(":memory:t07_other", false, None).expect("other named db");
        let anon1 = open_named(":memory:", false, None).expect("anon 1");
        let anon2 = open_named("", false, None).expect("anon 2");

        run(&p1, "CREATE TABLE items (id INT)", BoundParams::Empty);
        run(&p1, "INSERT INTO items VALUES (42)", BoundParams::Empty);

        let flag = CancelFlag::new(0);
        let shared_res = p2
            .query_sql(
                "SELECT id FROM items".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("second handle sees committed rows");
        assert_eq!(shared_res.rows, vec![vec![DuckValue::Int(42)]]);

        assert!(
            other
                .query_sql(
                    "SELECT id FROM items".to_string(),
                    BoundParams::Empty,
                    &flag
                )
                .is_err(),
            "different named memory DB must be isolated"
        );
        run(&anon1, "CREATE TABLE priv (id INT)", BoundParams::Empty);
        assert!(
            anon2
                .query_sql("SELECT id FROM priv".to_string(), BoundParams::Empty, &flag)
                .is_err(),
            "anonymous :memory: DBs must remain private"
        );

        let ro_conflict = open_named(":memory:t07_shared", true, None)
            .expect_err("conflicting read_only flag must fail");
        assert!(matches!(ro_conflict, DuckDBClientError::InvalidInput(_)));

        let mut custom = HashMap::new();
        custom.insert("max_expression_depth".to_string(), "500".to_string());
        let cfg_conflict = open_named(":memory:t07_shared", false, Some(custom))
            .expect_err("conflicting custom_config must fail");
        assert!(matches!(cfg_conflict, DuckDBClientError::InvalidInput(_)));

        let mut bad_cfg = HashMap::new();
        bad_cfg.insert(
            "nonexistent_duckdb_setting_xyz".to_string(),
            "1".to_string(),
        );
        assert!(open_named(":memory:t07_failed_open", false, Some(bad_cfg)).is_err());
        let after_fail =
            open_named(":memory:t07_failed_open", false, None).expect("failed open not cached");
        after_fail.close_all();

        let barrier = Arc::new(std::sync::Barrier::new(4));
        let mut threads = Vec::new();
        for idx in 0..4 {
            let b = Arc::clone(&barrier);
            threads.push(std::thread::spawn(move || {
                b.wait();
                let h = DuckDBInner::open(
                    ":memory:t07_concurrent",
                    false,
                    2,
                    None,
                    None,
                    None,
                    false,
                    false,
                    false,
                    None,
                    None,
                    None,
                )
                .expect("concurrent named open");
                let _ = run(
                    &h,
                    &format!("CREATE TABLE IF NOT EXISTS c_{idx} (v INT)"),
                    BoundParams::Empty,
                );
                h
            }));
        }
        let handles: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        for h in handles {
            h.close_all();
        }

        p1.close_all();
        let still_alive = p2
            .query_sql(
                "SELECT id FROM items".to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("closing one handle keeps shared memory alive");
        assert_eq!(still_alive.rows, vec![vec![DuckValue::Int(42)]]);

        p2.close_all();
        drop(p1);
        drop(p2);

        let reopened = open_named(":memory:t07_shared", false, None).expect("reopen after reset");
        assert!(
            reopened
                .query_sql(
                    "SELECT id FROM items".to_string(),
                    BoundParams::Empty,
                    &flag
                )
                .is_err(),
            "closing last handle must reset named memory DB"
        );
        reopened.close_all();
        other.close_all();
        anon1.close_all();
        anon2.close_all();
    }
}
