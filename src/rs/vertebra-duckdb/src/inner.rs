use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use duckdb::core::{LogicalTypeHandle, LogicalTypeId};
use duckdb::types::Value as DuckValue;
use duckdb::{AccessMode, Config, Connection, InterruptHandle, Statement, params_from_iter};
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::ArrowFfiInput;
use vertebra_db::duckdb::DuckdbConfig;
use vertebra_db::py_cursor::PlanLruCache;

use crate::errors::DuckDBClientError;
use crate::exec::{
    ArrowPayloadMode, execute_statement_on_conn, load_arrow_on_conn, query_arrow_payload_on_conn,
    query_rows_on_conn, stream_arrow_shm_batches_on_conn,
};
use crate::sql::{
    cacheable_single_statement, is_mutating_sql, leading_sql_keyword, normalize_named_sql,
    sql_returns_rows, validate_sql_identifier,
};
use crate::worker_slot::WorkerSlot;

/// Maximum number of distinct SQL texts whose facts a pool caches before evicting the least recently used entry.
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

struct PendingCancel {
    slots: Vec<Arc<WorkerSlot>>,
    flag: Arc<CancelFlag>,
    next_fire: Instant,
    delay: Duration,
}

struct CancelTimerHub {
    queue: Mutex<Vec<PendingCancel>>,
    wake: Condvar,
}

static CANCEL_TIMER_HUB: OnceLock<Arc<CancelTimerHub>> = OnceLock::new();

fn cancel_timer_hub() -> &'static Arc<CancelTimerHub> {
    CANCEL_TIMER_HUB.get_or_init(|| {
        let hub = Arc::new(CancelTimerHub {
            queue: Mutex::new(Vec::new()),
            wake: Condvar::new(),
        });
        let worker_hub = Arc::clone(&hub);
        let _ = std::thread::Builder::new()
            .name("vertebra-duckdb-cancel".to_string())
            .spawn(move || {
                let mut queue = worker_hub
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                loop {
                    let now = Instant::now();
                    let mut idx = 0;
                    let mut earliest: Option<Instant> = None;
                    while idx < queue.len() {
                        if queue[idx].next_fire <= now {
                            let entry = &mut queue[idx];
                            let flag = &entry.flag;
                            entry.slots.retain(|slot| slot.interrupt_if_matching(flag));
                            if entry.slots.is_empty() {
                                queue.swap_remove(idx);
                                continue;
                            }
                            let next_delay = (entry.delay * 2).min(Duration::from_millis(20));
                            entry.delay = next_delay;
                            entry.next_fire = now + next_delay;
                        }
                        earliest = Some(match earliest {
                            Some(prev) => prev.min(queue[idx].next_fire),
                            None => queue[idx].next_fire,
                        });
                        idx += 1;
                    }
                    queue = match earliest {
                        Some(deadline) => {
                            let wait = deadline.saturating_duration_since(Instant::now());
                            if wait.is_zero() {
                                queue
                            } else {
                                worker_hub
                                    .wake
                                    .wait_timeout(queue, wait)
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .0
                            }
                        }
                        None => worker_hub
                            .wake
                            .wait(queue)
                            .unwrap_or_else(std::sync::PoisonError::into_inner),
                    };
                }
            });
        hub
    })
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
    statement_facts: Mutex<PlanLruCache<StatementFacts>>,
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
            statement_facts: Mutex::new(PlanLruCache::new(STATEMENT_FACTS_CAPACITY)),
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
        self.writer.reset_timestamps(now);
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
        let hub = cancel_timer_hub();
        let delay = Duration::from_millis(1);
        {
            let mut queue = hub
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            queue.push(PendingCancel {
                slots: matched,
                flag: Arc::clone(cancel_flag),
                next_fire: Instant::now() + delay,
                delay,
            });
        }
        hub.wake.notify_one();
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
        if let Some(facts) = self
            .statement_facts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(sql)
        {
            return facts;
        }
        let facts = StatementFacts::scan(sql);
        self.statement_facts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(Box::from(sql), facts)
    }

    /// Number of SQL texts currently held in the facts cache.
    pub fn statement_facts_len(&self) -> usize {
        self.statement_facts
            .lock()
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
#[path = "inner_tests.rs"]
mod tests;
