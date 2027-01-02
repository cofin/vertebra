//! Shared-memory broker backend and PyCapsule entrypoint for SQLite.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
use rusqlite::{Connection, InterruptHandle};
use vertebra_core::broker::DIALECT_TAG_SQLITE;
use vertebra_db::arrow_shm::ShmArrowFrameHeader;
use vertebra_db::broker_capsule::{BrokerEngineBackend, BrokerPoolBackend};
use vertebra_db::broker_state::{
    BrokerArrowPage, BrokerArrowResult, BrokerDialect, BrokerExecOutcome, BrokerPinnedOp,
    BrokerRequestContext, BrokerUnpinnedOp, GenericBrokerEngine, split_ipc_into_pages,
};
#[cfg(feature = "pyo3")]
use vertebra_db::new_broker_engine_pycapsule;
use vertebra_db::{DbRpcScalar, PlaceholderStyle, normalize_placeholders};

use crate::arrow_bridge::ArrowResultPayload;
use crate::config::SqliteClientConfig;
use crate::errors::SqliteClientError;
use crate::value::{BoundParams, SqliteValue};
use crate::worker::{
    OpCancel, SqlitePool, execute_on_conn, normalize_begin_sql, select_to_arrow_named_on_conn,
};

fn scalar_to_sqlite_value(scalar: &DbRpcScalar) -> SqliteValue {
    match scalar {
        DbRpcScalar::Null => SqliteValue::Null,
        DbRpcScalar::Bool(b) => SqliteValue::Integer(if *b { 1 } else { 0 }),
        DbRpcScalar::Int(i) => SqliteValue::Integer(*i),
        DbRpcScalar::UInt(u) => SqliteValue::Integer(*u as i64),
        DbRpcScalar::Float(f) => SqliteValue::Real(*f),
        DbRpcScalar::Str(s) => SqliteValue::Text(s.clone()),
        DbRpcScalar::Bytes(b) => SqliteValue::Blob(b.clone()),
    }
}

fn sqlite_err_class(err: &SqliteClientError) -> &'static str {
    match err {
        SqliteClientError::InvalidInput(_) => "InterfaceError",
        SqliteClientError::Operational { .. } | SqliteClientError::ShmArrow(_) => {
            "OperationalError"
        }
        SqliteClientError::Integrity { .. } => "IntegrityError",
        SqliteClientError::Programming { .. } => "ProgrammingError",
        SqliteClientError::Data { .. } => "DataError",
        SqliteClientError::NotFound(_) => "NotFoundError",
        SqliteClientError::Cancelled(_) => "QueryCancelledError",
    }
}

fn parse_begin_mode(raw_sql: Option<&str>, is_plain_in_memory: bool) -> String {
    match raw_sql {
        Some(raw) => {
            let trimmed = raw.trim().trim_end_matches(';').trim();
            let upper = trimmed.to_ascii_uppercase();
            let mode = if upper == "BEGIN" {
                ""
            } else if let Some(rest) = upper.strip_prefix("BEGIN ") {
                rest.trim()
            } else {
                upper.as_str()
            };
            if mode == "TRANSACTION" {
                String::new()
            } else if let Some(prefix) = mode.strip_suffix(" TRANSACTION") {
                prefix.trim().to_string()
            } else if upper == "BEGIN" || upper.starts_with("BEGIN ") {
                mode.to_string()
            } else {
                trimmed.to_string()
            }
        }
        None => {
            if is_plain_in_memory {
                "IMMEDIATE".to_string()
            } else {
                "DEFERRED".to_string()
            }
        }
    }
}

fn prepare_sql_and_params(
    sql: &str,
    params: &[DbRpcScalar],
    named_params: Option<&BTreeMap<String, DbRpcScalar>>,
) -> (String, BoundParams) {
    if let Some(named_map) = named_params {
        let pairs: HashMap<String, SqliteValue> = named_map
            .iter()
            .map(|(k, v)| (k.clone(), scalar_to_sqlite_value(v)))
            .collect();
        (sql.to_owned(), BoundParams::Named(pairs))
    } else {
        let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::QuestionMark);
        let bound = if params.is_empty() {
            BoundParams::Empty
        } else {
            BoundParams::Positional(params.iter().map(scalar_to_sqlite_value).collect())
        };
        (norm_sql, bound)
    }
}

fn is_select_like(sql: &str) -> bool {
    let upper = sql.trim_start().to_ascii_uppercase();
    upper.starts_with("SELECT") || upper.starts_with("EXPLAIN") || upper.starts_with("WITH")
}

fn arrow_payload_to_outcome(
    payload: ArrowResultPayload,
    chunk_rows: u64,
) -> Result<BrokerExecOutcome, SqliteClientError> {
    if chunk_rows == 0 {
        return Ok(match payload {
            ArrowResultPayload::Shm {
                shm_name,
                row_count,
                region,
                ..
            } => BrokerExecOutcome::ArrowShm {
                rowcount: i64::try_from(row_count).unwrap_or(i64::MAX),
                columns: Vec::new(),
                shm_name,
                region,
            },
            ArrowResultPayload::Inline {
                ipc_bytes,
                row_count,
                columns,
            } => {
                let mut pages = VecDeque::with_capacity(1);
                pages.push_back(BrokerArrowPage {
                    ipc_bytes,
                    row_count,
                });
                BrokerExecOutcome::Arrow(BrokerArrowResult { columns, pages })
            }
        });
    }

    let chunk_size = usize::try_from(chunk_rows).unwrap_or(usize::MAX).max(1);
    let (columns, pages) = match payload {
        ArrowResultPayload::Inline { ipc_bytes, .. } => {
            split_ipc_into_pages(&ipc_bytes, chunk_size).map_err(SqliteClientError::data)?
        }
        ArrowResultPayload::Shm { region, .. } => {
            // SAFETY: `region` is exclusively owned by this `ArrowIpcDelivery::Shm` after worker
            // completion, is immutable, and remains mapped for the duration of the call.
            let slice = unsafe { region.as_slice() };
            let header =
                ShmArrowFrameHeader::from_slice(slice).map_err(SqliteClientError::operational)?;
            let len = usize::try_from(header.byte_len).map_err(|_| {
                SqliteClientError::operational(
                    "corrupted ShmArrowFrameHeader byte_len overflows usize",
                )
            })?;
            let end = ShmArrowFrameHeader::SIZE
                .checked_add(len)
                .filter(|&total| total <= slice.len() && total <= isize::MAX as usize)
                .ok_or_else(|| {
                    SqliteClientError::operational(
                        "corrupted ShmArrowFrameHeader byte_len exceeds region size",
                    )
                })?;
            split_ipc_into_pages(&slice[ShmArrowFrameHeader::SIZE..end], chunk_size)
                .map_err(SqliteClientError::data)?
        }
    };
    Ok(BrokerExecOutcome::Arrow(BrokerArrowResult {
        columns,
        pages,
    }))
}

enum ActiveSqliteOp {
    Pool(OpCancel),
    Dedicated(Arc<InterruptHandle>),
}

struct SqliteBrokerPool {
    pool: Arc<SqlitePool>,
    memory_tx_active: AtomicBool,
    memory_gate: Mutex<()>,
    operations: Mutex<HashMap<(u32, u64, u64), ActiveSqliteOp>>,
}

fn cancellation_key(ctx: BrokerRequestContext) -> (u32, u64, u64) {
    (ctx.lease_slot, ctx.lease_generation, ctx.request_id)
}

struct BrokerOperation<'a> {
    owner: &'a SqliteBrokerPool,
    key: (u32, u64, u64),
    op: OpCancel,
}

impl Drop for BrokerOperation<'_> {
    fn drop(&mut self) {
        self.owner.operations.lock().remove(&self.key);
    }
}

struct DedicatedOperation<'a> {
    owner: &'a SqliteBrokerPool,
    key: (u32, u64, u64),
}

impl Drop for DedicatedOperation<'_> {
    fn drop(&mut self) {
        self.owner.operations.lock().remove(&self.key);
    }
}

impl SqliteBrokerPool {
    fn register(
        &self,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerOperation<'_>, SqliteClientError> {
        let key = cancellation_key(ctx);
        let mut operations = self.operations.lock();
        let std::collections::hash_map::Entry::Vacant(entry) = operations.entry(key) else {
            return Err(SqliteClientError::operational(
                "duplicate active SQLite broker request",
            ));
        };
        let op = self.pool.next_op_id();
        entry.insert(ActiveSqliteOp::Pool(op.clone()));
        Ok(BrokerOperation {
            owner: self,
            key,
            op,
        })
    }

    fn register_dedicated(
        &self,
        ctx: BrokerRequestContext,
        handle: Arc<InterruptHandle>,
    ) -> Result<DedicatedOperation<'_>, SqliteClientError> {
        let key = cancellation_key(ctx);
        let mut operations = self.operations.lock();
        let std::collections::hash_map::Entry::Vacant(entry) = operations.entry(key) else {
            return Err(SqliteClientError::operational(
                "duplicate active SQLite broker request",
            ));
        };
        entry.insert(ActiveSqliteOp::Dedicated(handle));
        Ok(DedicatedOperation { owner: self, key })
    }

    fn cancel_all_active(&self) {
        let pool_ops: Vec<OpCancel> = {
            let operations = self.operations.lock();
            let mut ops = Vec::new();
            for op in operations.values() {
                match op {
                    ActiveSqliteOp::Pool(token) => ops.push(token.clone()),
                    ActiveSqliteOp::Dedicated(handle) => handle.interrupt(),
                }
            }
            ops
        };
        for op in &pool_ops {
            self.pool.cancel_operation(op);
        }
    }
}

enum SqlitePinnedConn {
    Dedicated {
        conn: Connection,
        interrupt: Arc<InterruptHandle>,
    },
    Memory,
}

struct SqliteBrokerDialect;

impl BrokerDialect for SqliteBrokerDialect {
    type Pool = SqliteBrokerPool;
    type Conn = SqlitePinnedConn;
    type CancelToken = ();
    type Error = SqliteClientError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_SQLITE
    }

    fn dialect_name(&self) -> &'static str {
        "sqlite"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn supports_named_params(&self) -> bool {
        true
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        let trimmed = dsn.trim();
        let path = if trimmed.is_empty() || trimmed == ":memory:" {
            ":memory:".to_string()
        } else if let Some((scheme, rest)) = trimmed.split_once("://") {
            let lower = scheme.to_ascii_lowercase();
            if lower != "sqlite" && lower != "file" {
                return Err(format!("invalid SQLite DSN scheme `{scheme}://`"));
            }
            rest.split_once('?')
                .map_or(rest, |(p, _)| p)
                .trim()
                .to_string()
        } else {
            trimmed.to_string()
        };

        let config = SqliteClientConfig {
            path,
            max_readers: (max_size as usize).max(1),
            ..Default::default()
        };
        let pool = SqlitePool::open(config).map_err(|e| e.to_string())?;
        Ok(Arc::new(SqliteBrokerPool {
            pool,
            memory_tx_active: AtomicBool::new(false),
            memory_gate: Mutex::new(()),
            operations: Mutex::new(HashMap::new()),
        }))
    }

    fn begin_close_pool(&self, pool: &Arc<Self::Pool>) {
        pool.cancel_all_active();
    }

    fn close_pool(&self, pool: Arc<Self::Pool>) {
        pool.cancel_all_active();
        pool.pool.close();
    }

    fn validate_begin_sql(
        &self,
        pool: &Arc<Self::Pool>,
        sql: Option<&str>,
    ) -> Result<(), Self::Error> {
        let mode = parse_begin_mode(sql, pool.pool.is_plain_in_memory());
        normalize_begin_sql(&mode).map(|_| ())
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        if pool.pool.is_plain_in_memory() {
            let _gate = pool.memory_gate.lock();
            if pool
                .memory_tx_active
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Err(SqliteClientError::operational(
                    "cannot BEGIN on plain :memory: pool: another lease holds the active writer transaction",
                ));
            }
            Ok(SqlitePinnedConn::Memory)
        } else {
            pool.pool.open_pinned_connection().map(|conn| {
                let interrupt = Arc::new(conn.get_interrupt_handle());
                SqlitePinnedConn::Dedicated { conn, interrupt }
            })
        }
    }

    fn execute_pinned(
        &self,
        pool: &Arc<Self::Pool>,
        conn: &mut Self::Conn,
        op: BrokerPinnedOp<'_>,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        let batch_size = if ctx.chunk_rows > 0 {
            usize::try_from(ctx.chunk_rows)
                .unwrap_or(8192)
                .clamp(1, 8192)
        } else {
            8192
        };
        match conn {
            SqlitePinnedConn::Dedicated {
                conn: raw,
                interrupt,
            } => {
                // Keep Rollback unregistered so eviction cleanup cannot collide with an active
                // unpinned (0, 0, 0) request or be aborted mid-rollback.
                let _operation = if matches!(op, BrokerPinnedOp::Rollback) {
                    None
                } else {
                    Some(pool.register_dedicated(ctx, Arc::clone(interrupt))?)
                };
                match op {
                    BrokerPinnedOp::Begin(sql) => {
                        let mode = parse_begin_mode(sql, false);
                        let begin_sql = normalize_begin_sql(&mode)?;
                        raw.execute_batch(begin_sql)
                            .map_err(SqliteClientError::from_rusqlite)?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Execute {
                        sql,
                        params,
                        named_params,
                    } => {
                        let (exec_sql, bound) = prepare_sql_and_params(sql, params, named_params);
                        if is_select_like(&exec_sql) {
                            let payload =
                                select_to_arrow_named_on_conn(raw, &exec_sql, &bound, batch_size)?;
                            arrow_payload_to_outcome(payload, ctx.chunk_rows)
                        } else {
                            let affected = execute_on_conn(raw, &exec_sql, &bound)?;
                            Ok(BrokerExecOutcome::Count {
                                rowcount: affected as i64,
                                lastrowid: None,
                            })
                        }
                    }
                    BrokerPinnedOp::ExecuteMany {
                        sql,
                        params,
                        named_params,
                    } => {
                        let (exec_sql, bound) = prepare_sql_and_params(sql, params, named_params);
                        let affected = execute_on_conn(raw, &exec_sql, &bound)?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: affected as i64,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Commit => {
                        let res = raw
                            .execute_batch("COMMIT")
                            .map_err(SqliteClientError::from_rusqlite);
                        if res.is_err() {
                            let _ = raw.execute_batch("ROLLBACK");
                        }
                        res?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Rollback => {
                        raw.execute_batch("ROLLBACK")
                            .map_err(SqliteClientError::from_rusqlite)?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Savepoint(ident) => {
                        execute_on_conn(
                            raw,
                            &format!("SAVEPOINT \"{ident}\""),
                            &BoundParams::Empty,
                        )?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::ReleaseSavepoint(ident) => {
                        execute_on_conn(
                            raw,
                            &format!("RELEASE SAVEPOINT \"{ident}\""),
                            &BoundParams::Empty,
                        )?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::RollbackToSavepoint(ident) => {
                        execute_on_conn(
                            raw,
                            &format!("ROLLBACK TO SAVEPOINT \"{ident}\""),
                            &BoundParams::Empty,
                        )?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                }
            }
            SqlitePinnedConn::Memory => {
                if matches!(op, BrokerPinnedOp::Rollback) {
                    let _gate = pool.memory_gate.lock();
                    pool.pool.rollback()?;
                    return Ok(BrokerExecOutcome::Count {
                        rowcount: 0,
                        lastrowid: None,
                    });
                }
                let operation = pool.register(ctx)?;
                let _gate = pool.memory_gate.lock();
                match op {
                    BrokerPinnedOp::Begin(sql) => {
                        let mode = parse_begin_mode(sql, true);
                        pool.pool.begin_with_op_id(&operation.op, mode)?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Execute {
                        sql,
                        params,
                        named_params,
                    } => {
                        let (exec_sql, bound) = prepare_sql_and_params(sql, params, named_params);
                        if is_select_like(&exec_sql) {
                            let payload = pool.pool.select_to_arrow_named_with_op_id(
                                &operation.op,
                                exec_sql,
                                bound,
                                batch_size,
                            )?;
                            arrow_payload_to_outcome(payload, ctx.chunk_rows)
                        } else {
                            let affected =
                                pool.pool
                                    .execute_with_op_id(&operation.op, exec_sql, bound)?;
                            Ok(BrokerExecOutcome::Count {
                                rowcount: affected as i64,
                                lastrowid: None,
                            })
                        }
                    }
                    BrokerPinnedOp::ExecuteMany {
                        sql,
                        params,
                        named_params,
                    } => {
                        let (exec_sql, bound) = prepare_sql_and_params(sql, params, named_params);
                        let affected =
                            pool.pool
                                .execute_with_op_id(&operation.op, exec_sql, bound)?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: affected as i64,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Commit => {
                        let res = pool.pool.commit_with_op_id(&operation.op);
                        if res.is_err() {
                            let _ = pool.pool.rollback();
                        }
                        res?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Rollback => {
                        unreachable!("handled before registering cancellable operation")
                    }
                    BrokerPinnedOp::Savepoint(ident) => {
                        pool.pool.execute_with_op_id(
                            &operation.op,
                            format!("SAVEPOINT \"{ident}\""),
                            BoundParams::Empty,
                        )?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::ReleaseSavepoint(ident) => {
                        pool.pool.execute_with_op_id(
                            &operation.op,
                            format!("RELEASE SAVEPOINT \"{ident}\""),
                            BoundParams::Empty,
                        )?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::RollbackToSavepoint(ident) => {
                        pool.pool.execute_with_op_id(
                            &operation.op,
                            format!("ROLLBACK TO SAVEPOINT \"{ident}\""),
                            BoundParams::Empty,
                        )?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                }
            }
        }
    }

    fn execute_unpinned(
        &self,
        pool: &Arc<Self::Pool>,
        op: BrokerUnpinnedOp<'_>,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        let (sql, params, named_params, allow_query) = match op {
            BrokerUnpinnedOp::Execute {
                sql,
                params,
                named_params,
            } => (sql, params, named_params, true),
            BrokerUnpinnedOp::ExecuteMany {
                sql,
                params,
                named_params,
            } => (sql, params, named_params, false),
        };
        let (exec_sql, bound) = prepare_sql_and_params(sql, params, named_params);
        let is_query = allow_query && is_select_like(&exec_sql);
        let batch_size = if ctx.chunk_rows > 0 {
            usize::try_from(ctx.chunk_rows)
                .unwrap_or(8192)
                .clamp(1, 8192)
        } else {
            8192
        };

        let operation = pool.register(ctx)?;
        let memory_gate = pool
            .pool
            .is_plain_in_memory()
            .then(|| pool.memory_gate.lock());
        if memory_gate.is_some()
            && pool.memory_tx_active.load(Ordering::Acquire)
            && (!is_query || !pool.pool.statement_facts(&exec_sql).read_only)
        {
            return Err(SqliteClientError::operational(
                "cannot execute mutating statement on plain :memory: pool while another lease holds an active transaction",
            ));
        }

        if is_query {
            let payload = pool.pool.select_to_arrow_named_with_op_id(
                &operation.op,
                exec_sql,
                bound,
                batch_size,
            )?;
            arrow_payload_to_outcome(payload, ctx.chunk_rows)
        } else {
            let affected = pool
                .pool
                .execute_with_op_id(&operation.op, exec_sql, bound)?;
            Ok(BrokerExecOutcome::Count {
                rowcount: affected as i64,
                lastrowid: None,
            })
        }
    }

    fn reset_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn) {
        match conn {
            SqlitePinnedConn::Dedicated { conn: raw, .. } => drop(raw),
            SqlitePinnedConn::Memory => {
                let _gate = pool.memory_gate.lock();
                if pool.pool.in_transaction() {
                    let _ = pool.pool.rollback();
                }
                pool.memory_tx_active
                    .store(pool.pool.in_transaction(), Ordering::Release);
            }
        }
    }

    fn discard_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn) {
        self.reset_connection(pool, conn);
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        let pool_op = {
            let operations = pool.operations.lock();
            match operations.get(&cancellation_key(ctx)) {
                Some(ActiveSqliteOp::Pool(op)) => Some(op.clone()),
                Some(ActiveSqliteOp::Dedicated(handle)) => {
                    // Interrupt under the map lock so a completed op cannot drop and let
                    // the next statement on the same connection observe this signal.
                    handle.interrupt();
                    None
                }
                None => None,
            }
        };
        if let Some(op) = pool_op {
            pool.pool.cancel_operation(&op);
        }
        Ok(())
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        (sqlite_err_class(err), err.sqlstate().map(ToOwned::to_owned))
    }
}

/// Shared-memory broker backend for SQLite (`DIALECT_TAG_SQLITE = 3`).
pub struct SqliteBrokerBackend {
    engine: GenericBrokerEngine<SqliteBrokerDialect>,
}

impl Default for SqliteBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl SqliteBrokerBackend {
    /// Construct a new [`SqliteBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            engine: GenericBrokerEngine::new(SqliteBrokerDialect),
        }
    }

    /// Release and unlink a retained `VTBARROW` shared-memory segment by name.
    pub fn release_shm(&self, shm_name: &str) -> bool {
        self.engine.release_shm(shm_name)
    }

    /// Return the number of retained `VTBARROW` SHM segments currently held open.
    #[must_use]
    pub fn active_shm_count(&self) -> usize {
        self.engine.active_shm_count()
    }

    /// Close all pools and release all retained shared-memory segments.
    pub fn close(&self) {
        self.engine.close();
    }
}

impl BrokerEngineBackend for SqliteBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        self.engine.dialect_tag()
    }

    fn dialect_name(&self) -> &'static str {
        self.engine.dialect_name()
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.engine.normalize_statement(sql)
    }
}

impl BrokerPoolBackend for SqliteBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        self.engine.open_pool(dsn, max_size)
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        self.engine.execute(pool_id, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        self.engine.close_pool(pool_id);
    }
}

/// Return a PyCapsule wrapping a BrokerPoolBackend for SQLite.
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(SqliteBrokerBackend::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_db::arrow_shm::read_shm_arrow_frame;
    use vertebra_test_support::broker::{decode_response, encode_request_frame};

    #[test]
    fn late_memory_cancel_preserves_the_next_request_on_the_same_lease() {
        let dialect = SqliteBrokerDialect;
        let pool = dialect.open_pool(":memory:", 1).unwrap();
        let ctx = BrokerRequestContext {
            pool_id: 1,
            lease_slot: 2,
            lease_generation: 1,
            request_id: 5,
            chunk_rows: 0,
        };
        let previous = pool.register(ctx).unwrap();
        pool.pool
            .execute_with_op_id(&previous.op, "CREATE TABLE t(n)".into(), BoundParams::Empty)
            .unwrap();
        drop(previous);
        let active = pool
            .register(BrokerRequestContext {
                request_id: 6,
                ..ctx
            })
            .unwrap();
        dialect.cancel_request(&pool, ctx).unwrap();
        assert_eq!(
            pool.pool
                .execute_with_op_id(
                    &active.op,
                    "INSERT INTO t VALUES (1)".into(),
                    BoundParams::Empty
                )
                .unwrap(),
            1
        );
    }

    #[test]
    fn queued_memory_lease_can_be_cancelled_before_gate_opens() {
        let dialect = SqliteBrokerDialect;
        let pool = dialect.open_pool(":memory:", 1).unwrap();
        let ctx = BrokerRequestContext {
            pool_id: 1,
            lease_slot: 2,
            lease_generation: 1,
            request_id: 5,
            chunk_rows: 0,
        };
        std::thread::scope(|scope| {
            let gate = pool.memory_gate.lock();
            let task = scope.spawn(|| {
                dialect.execute_pinned(
                    &pool,
                    &mut SqlitePinnedConn::Memory,
                    BrokerPinnedOp::Begin(None),
                    ctx,
                )
            });
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !pool.operations.lock().contains_key(&cancellation_key(ctx)) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "operation failed to register before gate"
                );
                std::thread::yield_now();
            }
            dialect.cancel_request(&pool, ctx).unwrap();
            drop(gate);
            assert!(matches!(
                task.join().unwrap(),
                Err(SqliteClientError::Cancelled(_))
            ));
        });
        assert!(pool.operations.lock().is_empty());
    }

    #[test]
    fn broker_cancel_targets_only_the_matching_memory_operation() {
        let dialect = SqliteBrokerDialect;
        let pool = dialect.open_pool(":memory:", 1).unwrap();
        let ctx = BrokerRequestContext {
            pool_id: 1,
            lease_slot: 0,
            lease_generation: 0,
            request_id: 5,
            chunk_rows: 0,
        };
        let sibling = pool
            .register(BrokerRequestContext {
                request_id: 6,
                ..ctx
            })
            .unwrap();
        let target = pool.register(ctx).unwrap();
        let pinned = pool
            .register(BrokerRequestContext {
                lease_generation: 1,
                ..ctx
            })
            .unwrap();
        dialect.cancel_request(&pool, ctx).unwrap();
        let run = |op: &OpCancel| {
            pool.pool.execute_with_op_id(
                op,
                format!("CREATE TABLE t{}(n)", op.op_id()),
                BoundParams::Empty,
            )
        };
        assert!(matches!(
            run(&target.op),
            Err(SqliteClientError::Cancelled(_))
        ));
        run(&sibling.op).unwrap();
        run(&pinned.op).unwrap();
        drop((target, sibling, pinned));
        assert!(pool.operations.lock().is_empty());
    }

    #[test]
    fn test_sqlite_broker_retains_shm_and_dispatches_control_ops_without_sql() {
        let backend = SqliteBrokerBackend::new();
        let pool_id = backend.open_pool(":memory:", 2).unwrap();

        let begin_resp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 1, 0, 1, None, None),
                )
                .unwrap(),
        );
        assert_eq!(begin_resp.status, 0);

        let create_resp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        2,
                        0,
                        1,
                        Some("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)"),
                        None,
                    ),
                )
                .unwrap(),
        );
        assert_eq!(create_resp.status, 0);

        let sp_resp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Savepoint, 3, 0, 1, None, Some("sp1")),
                )
                .unwrap(),
        );
        assert_eq!(sp_resp.status, 0);

        backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    4,
                    0,
                    1,
                    Some("INSERT INTO items VALUES (1, 'discarded')"),
                    None,
                ),
            )
            .unwrap();

        let rb_sp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::RollbackToSavepoint, 5, 0, 1, None, Some("sp1")),
                )
                .unwrap(),
        );
        assert_eq!(rb_sp.status, 0);

        let rel_sp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::ReleaseSavepoint, 6, 0, 1, None, Some("sp1")),
                )
                .unwrap(),
        );
        assert_eq!(rel_sp.status, 0);

        backend
            .execute(
                pool_id,
                &encode_request_frame(
                    DbRpcOp::Execute,
                    7,
                    0,
                    1,
                    Some("INSERT INTO items VALUES (2, 'kept')"),
                    None,
                ),
            )
            .unwrap();

        let commit_resp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Commit, 8, 0, 1, None, None),
                )
                .unwrap(),
        );
        assert_eq!(commit_resp.status, 0);

        let sel_resp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        9,
                        0,
                        1,
                        Some("SELECT id, name FROM items"),
                        None,
                    ),
                )
                .unwrap(),
        );
        assert_eq!(sel_resp.status, 0);
        assert!(!sel_resp.has_more);
        assert_eq!(backend.active_shm_count(), 1);
        let shm_name = sel_resp.arrow_shm.expect("arrow_shm");
        let ipc = read_shm_arrow_frame(&shm_name).expect("SHM segment must remain attached");
        assert!(!ipc.is_empty());

        let close_resp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Close, 9, 0, 1, None, None),
                )
                .unwrap(),
        );
        assert_eq!(close_resp.status, 0);
        assert_eq!(backend.active_shm_count(), 0);
        assert!(backend.engine.has_pools());

        backend.close_pool(pool_id);
        assert!(!backend.engine.has_pools());
    }

    #[test]
    fn memory_rollback_ignores_colliding_zero_request_and_keeps_tx_flag_accurate() {
        let dialect = SqliteBrokerDialect;
        let pool = dialect.open_pool(":memory:", 1).unwrap();
        let begin_ctx = BrokerRequestContext {
            pool_id: 1,
            lease_slot: 1,
            lease_generation: 1,
            request_id: 10,
            chunk_rows: 0,
        };
        let mut conn = dialect.acquire_native(&pool, begin_ctx).unwrap();
        dialect
            .execute_pinned(&pool, &mut conn, BrokerPinnedOp::Begin(None), begin_ctx)
            .unwrap();
        assert!(pool.pool.in_transaction());

        // Simulate an active unpinned (0, 0, 0) request colliding with eviction cleanup ctx.
        let zero_ctx = BrokerRequestContext {
            pool_id: 1,
            lease_slot: 0,
            lease_generation: 0,
            request_id: 0,
            chunk_rows: 0,
        };
        let _active_zero = pool.register(zero_ctx).unwrap();
        dialect
            .execute_pinned(&pool, &mut conn, BrokerPinnedOp::Rollback, zero_ctx)
            .expect("rollback must not fail on (0, 0, 0) collision");
        dialect.reset_connection(&pool, conn);
        assert!(!pool.pool.in_transaction());
        assert!(!pool.memory_tx_active.load(Ordering::Acquire));

        // If a :memory: tx is still open when reset_connection runs, it rolls back first.
        let mut conn2 = dialect.acquire_native(&pool, begin_ctx).unwrap();
        dialect
            .execute_pinned(&pool, &mut conn2, BrokerPinnedOp::Begin(None), begin_ctx)
            .unwrap();
        dialect.discard_connection(&pool, conn2);
        assert!(!pool.pool.in_transaction());
        assert!(!pool.memory_tx_active.load(Ordering::Acquire));

        // If rollback cannot clear an open transaction (pool closed), memory_tx_active stays true.
        let mut conn3 = dialect.acquire_native(&pool, begin_ctx).unwrap();
        dialect
            .execute_pinned(&pool, &mut conn3, BrokerPinnedOp::Begin(None), begin_ctx)
            .unwrap();
        pool.pool.close();
        dialect.discard_connection(&pool, conn3);
        assert!(pool.pool.in_transaction());
        assert!(pool.memory_tx_active.load(Ordering::Acquire));
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn sqlite_fetch_structs_return_raw_on_mismatch_executes_once_and_max_rows_drains() {
        Python::initialize();
        Python::attach(|py| {
            let client = crate::client::SyncSQLiteClient::new(
                py, ":memory:", true, "NORMAL", 0, 5000, 1, true,
            )
            .expect("open client");
            client
                .execute(
                    py,
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)",
                    None,
                )
                .expect("create table");
            let module = pyo3::types::PyModule::from_code(
                py,
                pyo3::ffi::c_str!(
                    "import msgspec\nclass Wrong(msgspec.Struct):\n    missing: int\n"
                ),
                c"sqlite_mismatch.py",
                c"sqlite_mismatch",
            )
            .unwrap();
            let wrong = module.getattr("Wrong").unwrap();
            let raw = client
                .fetch_structs(
                    py,
                    "INSERT INTO items (label) VALUES ('once') RETURNING id, label",
                    None,
                    &wrong,
                    "decode",
                    true,
                )
                .expect("raw fallback");
            let (rows, cols): (Vec<(i64, String)>, (String, String)) = raw.extract().unwrap();
            assert_eq!(rows, vec![(1, "once".to_string())]);
            assert_eq!(cols, ("id".to_string(), "label".to_string()));

            let first = client
                .fetch_dict(
                    py,
                    "INSERT INTO items (label) VALUES ('two'), ('three') RETURNING id, label",
                    None,
                )
                .expect("fetch_dict");
            let first_label: String = first.bind(py).get_item("label").unwrap().extract().unwrap();
            assert_eq!(first_label, "two");

            let count_row = client
                .fetch_dict(py, "SELECT COUNT(*) AS n FROM items", None)
                .expect("count");
            let count: i64 = count_row.bind(py).get_item("n").unwrap().extract().unwrap();
            assert_eq!(count, 3);
            client.close(py).unwrap();
        });
    }
}
