//! Shared-memory broker backend and PyCapsule entrypoint for SQLite.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use rusqlite::{Connection, InterruptHandle};
use vertebra_core::broker::DIALECT_TAG_SQLITE;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, normalize_shm_name, read_shm_arrow_frame,
    release_owned_shm_arrow_region,
};
use vertebra_db::broker_capsule::{BrokerEngineBackend, BrokerPoolBackend};
use vertebra_db::broker_state::{
    BrokerArrowPage, BrokerArrowResult, BrokerDialect, BrokerExecOutcome, BrokerPinnedOp,
    BrokerRequestContext, BrokerUnpinnedOp, GenericBrokerEngine, split_ipc_into_pages,
};
use vertebra_db::{
    DbRpcScalar, PlaceholderStyle, new_broker_engine_pycapsule, normalize_placeholders,
};

use crate::arrow_bridge::ArrowResultPayload;
use crate::config::SqliteClientConfig;
use crate::errors::SqliteClientError;
use crate::value::{BoundParams, SqliteValue};
use crate::worker::{SqlitePool, execute_on_conn, normalize_begin_sql, select_to_arrow_on_conn};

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
    let ipc_bytes = match payload {
        ArrowResultPayload::Inline { ipc_bytes, .. } => ipc_bytes,
        ArrowResultPayload::Shm {
            shm_name, region, ..
        } => {
            let norm = normalize_shm_name(&shm_name);
            ACTIVE_ARROW_SHM_REGIONS.insert(norm.clone(), Arc::clone(&region));
            let read_res = read_shm_arrow_frame(&norm);
            let _ = release_owned_shm_arrow_region(&norm, &region);
            read_res.map_err(SqliteClientError::operational)?
        }
    };
    let (columns, pages) =
        split_ipc_into_pages(&ipc_bytes, chunk_size).map_err(SqliteClientError::data)?;
    Ok(BrokerExecOutcome::Arrow(BrokerArrowResult {
        columns,
        pages,
    }))
}

struct SqliteBrokerPool {
    pool: Arc<SqlitePool>,
    memory_tx_active: AtomicBool,
    memory_gate: Mutex<()>,
    operations: Mutex<HashMap<(u32, u64, u64), u64>>,
}

fn cancellation_key(ctx: BrokerRequestContext) -> (u32, u64, u64) {
    (ctx.lease_slot, ctx.lease_generation, ctx.request_id)
}

struct BrokerOperation<'a> {
    owner: &'a SqliteBrokerPool,
    key: (u32, u64, u64),
    id: u64,
}

impl Drop for BrokerOperation<'_> {
    fn drop(&mut self) {
        self.owner.operations.lock().remove(&self.key);
        self.owner.pool.discard_op(self.id);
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
        let id = self.pool.next_op_id();
        entry.insert(id);
        Ok(BrokerOperation {
            owner: self,
            key,
            id,
        })
    }
}

enum SqlitePinnedConn {
    Dedicated(Connection),
    Memory,
}

struct SqliteBrokerDialect;

impl BrokerDialect for SqliteBrokerDialect {
    type Pool = SqliteBrokerPool;
    type Conn = SqlitePinnedConn;
    type CancelToken = Arc<InterruptHandle>;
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

    fn close_pool(&self, pool: Arc<Self::Pool>) {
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
            pool.pool
                .open_pinned_connection()
                .map(SqlitePinnedConn::Dedicated)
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
            SqlitePinnedConn::Dedicated(raw) => match op {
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
                        let payload = select_to_arrow_on_conn(raw, &exec_sql, &bound, batch_size)?;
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
                    execute_on_conn(raw, &format!("SAVEPOINT \"{ident}\""), &BoundParams::Empty)?;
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
            },
            SqlitePinnedConn::Memory => {
                let operation = pool.register(ctx)?;
                let _gate = pool.memory_gate.lock();
                match op {
                    BrokerPinnedOp::Begin(sql) => {
                        let mode = parse_begin_mode(sql, true);
                        pool.pool.begin_with_op_id(operation.id, mode)?;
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
                            let payload = pool.pool.select_to_arrow_with_op_id(
                                operation.id,
                                exec_sql,
                                bound,
                                batch_size,
                            )?;
                            arrow_payload_to_outcome(payload, ctx.chunk_rows)
                        } else {
                            let affected =
                                pool.pool
                                    .execute_with_op_id(operation.id, exec_sql, bound)?;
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
                                .execute_with_op_id(operation.id, exec_sql, bound)?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: affected as i64,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Commit => {
                        let res = pool.pool.commit_with_op_id(operation.id);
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
                        pool.pool.rollback_with_op_id(operation.id)?;
                        Ok(BrokerExecOutcome::Count {
                            rowcount: 0,
                            lastrowid: None,
                        })
                    }
                    BrokerPinnedOp::Savepoint(ident) => {
                        pool.pool.execute_with_op_id(
                            operation.id,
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
                            operation.id,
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
                            operation.id,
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
            let payload =
                pool.pool
                    .select_to_arrow_with_op_id(operation.id, exec_sql, bound, batch_size)?;
            arrow_payload_to_outcome(payload, ctx.chunk_rows)
        } else {
            let affected = pool
                .pool
                .execute_with_op_id(operation.id, exec_sql, bound)?;
            Ok(BrokerExecOutcome::Count {
                rowcount: affected as i64,
                lastrowid: None,
            })
        }
    }

    fn reset_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn) {
        match conn {
            SqlitePinnedConn::Dedicated(raw) => drop(raw),
            SqlitePinnedConn::Memory => {
                pool.memory_tx_active.store(false, Ordering::Release);
            }
        }
    }

    fn discard_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn) {
        self.reset_connection(pool, conn);
    }

    fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
        match conn {
            SqlitePinnedConn::Dedicated(raw) => Some(Arc::new(raw.get_interrupt_handle())),
            SqlitePinnedConn::Memory => None,
        }
    }

    fn trigger_cancel(&self, token: &Self::CancelToken) {
        token.interrupt();
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        if let Some(&id) = pool.operations.lock().get(&cancellation_key(ctx)) {
            pool.pool.cancel_operation(id);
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

    /// Retain `region` in the active SHM map until explicit release or backend/pool close.
    pub fn retain_shm(&self, pool_id: u64, shm_name: &str, region: Arc<ShmRegion>) -> String {
        self.engine.retain_shm(pool_id, shm_name, region)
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
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(SqliteBrokerBackend::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_db::arrow_shm::read_shm_arrow_frame;
    use vertebra_db::dbrpc_test_codec::{decode_response, encode_request_frame};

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
            .execute_with_op_id(previous.id, "CREATE TABLE t(n)".into(), BoundParams::Empty)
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
                    active.id,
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
        let run = |id| {
            pool.pool
                .execute_with_op_id(id, format!("CREATE TABLE t{id}(n)"), BoundParams::Empty)
        };
        assert!(matches!(
            run(target.id),
            Err(SqliteClientError::Cancelled(_))
        ));
        run(sibling.id).unwrap();
        run(pinned.id).unwrap();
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
}
