//! SQLite connection pool with 1 writer and N readers, executed on the calling thread.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use arrow_schema::DataType;

use parking_lot::{Mutex, RwLock};
use rusqlite::backup::Backup;
use rusqlite::{Connection, InterruptHandle, OpenFlags};

use vertebra_db::arrow_ffi::ArrowFfiInput;

use crate::arrow_bridge::{
    ArrowResultPayload, execute_load_from_arrow, execute_load_from_arrow_input,
    execute_select_to_arrow, execute_select_to_arrow_named,
};
use crate::config::SqliteClientConfig;
use crate::errors::SqliteClientError;
use crate::value::{
    BoundParams, JsonColumn, PipelineResultItem, QueryResult, SqliteValue, StatementOutcome,
};

const STATEMENT_CACHE_CAPACITY: usize = 256;
const PROGRESS_HANDLER_INTERVAL: i32 = 1024;

/// Per-operation cancellation token backed by an atomic flag instead of a global map.
#[derive(Clone, Debug)]
pub struct OpCancel {
    op_id: u64,
    cancelled: Arc<AtomicBool>,
}

impl OpCancel {
    /// Return the unique numeric operation identifier.
    #[inline]
    #[must_use]
    pub fn op_id(&self) -> u64 {
        self.op_id
    }

    /// Return `true` if this operation has been cancelled.
    #[inline]
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    #[inline]
    fn as_ref(&self) -> OpRef<'_> {
        OpRef {
            op_id: self.op_id,
            cancel: Some(&self.cancelled),
        }
    }
}

#[derive(Clone, Copy)]
struct OpRef<'a> {
    op_id: u64,
    cancel: Option<&'a AtomicBool>,
}

impl OpRef<'_> {
    #[inline]
    fn sync(op_id: u64) -> Self {
        Self {
            op_id,
            cancel: None,
        }
    }
}

struct SlotInterrupt {
    handle: Arc<InterruptHandle>,
    running_op: Arc<AtomicU64>,
    cancelled_op: Arc<AtomicU64>,
    cancelling: Arc<AtomicUsize>,
    interrupt_lock: Arc<Mutex<()>>,
}

struct CancellingGuard<'a>(&'a AtomicUsize);

impl Drop for CancellingGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct RunningOpGuard<'a> {
    running_op: &'a AtomicU64,
    cancelled_op: &'a AtomicU64,
    cancelling: &'a AtomicUsize,
    interrupt_lock: &'a Mutex<()>,
}

impl Drop for RunningOpGuard<'_> {
    fn drop(&mut self) {
        self.running_op.store(0, Ordering::SeqCst);
        if self.cancelling.load(Ordering::SeqCst) != 0 {
            let _guard = self.interrupt_lock.lock();
        }
        self.cancelled_op.store(0, Ordering::Release);
    }
}

pub(crate) fn normalize_begin_sql(mode: &str) -> Result<&'static str, SqliteClientError> {
    let trimmed = mode.trim();
    if trimmed.is_empty() {
        return Ok("BEGIN");
    }
    match trimmed.to_ascii_uppercase().as_str() {
        "DEFERRED" => Ok("BEGIN DEFERRED"),
        "IMMEDIATE" => Ok("BEGIN IMMEDIATE"),
        "EXCLUSIVE" => Ok("BEGIN EXCLUSIVE"),
        _ => Err(SqliteClientError::programming(format!(
            "invalid BEGIN transaction mode `{mode}`; expected '', 'DEFERRED', 'IMMEDIATE', or 'EXCLUSIVE'"
        ))),
    }
}

/// Column metadata shares the connection lock and never outlives the worker.
#[derive(Default)]
struct ColumnNameCache {
    schema_epoch: Arc<AtomicU64>,
    observed_epoch: u64,
    entries: HashMap<Box<str>, Arc<[String]>>,
}

impl ColumnNameCache {
    fn resolve_columns(&mut self, sql: &str, stmt: &rusqlite::Statement<'_>) -> Arc<[String]> {
        let epoch = self.schema_epoch.load(Ordering::Acquire);
        if self.observed_epoch != epoch {
            self.entries.clear();
            self.observed_epoch = epoch;
        }
        // Other connections may rename columns without advancing our pool epoch.
        if let Some(names) = self.entries.get(sql)
            && names.len() == stmt.column_count()
            && stmt.column_names().eq(names.iter().map(String::as_str))
        {
            return Arc::clone(names);
        }
        let names: Arc<[String]> = stmt.column_names().map(str::to_owned).collect();
        if self.entries.len() >= STATEMENT_CACHE_CAPACITY {
            self.entries.clear();
        }
        self.entries.insert(sql.into(), Arc::clone(&names));
        names
    }

    fn bump_schema_epoch(&self) {
        self.schema_epoch.fetch_add(1, Ordering::Release);
    }
}

/// One pooled SQLite connection.
struct WorkerSlot {
    conn: Mutex<Option<(Connection, ColumnNameCache)>>,
    running_op: Arc<AtomicU64>,
    cancelled_op: Arc<AtomicU64>,
    cancelling: Arc<AtomicUsize>,
    interrupt_lock: Arc<Mutex<()>>,
    last_rowid: Option<Arc<AtomicI64>>,
    in_transaction: Option<Arc<AtomicBool>>,
}

impl WorkerSlot {
    fn spawn(
        config: SqliteClientConfig,
        is_writer: bool,
        slots: &mut Vec<SlotInterrupt>,
        last_rowid: Option<Arc<AtomicI64>>,
        in_transaction: Option<Arc<AtomicBool>>,
        schema_epoch: Arc<AtomicU64>,
    ) -> Result<Self, SqliteClientError> {
        let mut conn = open_worker_connection(&config, is_writer)?;
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
        let interrupt_handle = Arc::new(conn.get_interrupt_handle());
        let running_op = Arc::new(AtomicU64::new(0));
        let cancelled_op = Arc::new(AtomicU64::new(0));
        let cancelling = Arc::new(AtomicUsize::new(0));
        let interrupt_lock = Arc::new(Mutex::new(()));
        slots.push(SlotInterrupt {
            handle: interrupt_handle,
            running_op: Arc::clone(&running_op),
            cancelled_op: Arc::clone(&cancelled_op),
            cancelling: Arc::clone(&cancelling),
            interrupt_lock: Arc::clone(&interrupt_lock),
        });
        let handler_running = Arc::clone(&running_op);
        let handler_cancelled = Arc::clone(&cancelled_op);
        conn.progress_handler(
            PROGRESS_HANDLER_INTERVAL,
            Some(move || {
                let active = handler_running.load(Ordering::Acquire);
                active != 0 && handler_cancelled.load(Ordering::Acquire) == active
            }),
        )
        .map_err(SqliteClientError::from_rusqlite)?;
        Ok(Self {
            conn: Mutex::new(Some((
                conn,
                ColumnNameCache {
                    schema_epoch,
                    observed_epoch: 0,
                    entries: HashMap::new(),
                },
            ))),
            running_op,
            cancelled_op,
            cancelling,
            interrupt_lock,
            last_rowid,
            in_transaction,
        })
    }

    /// Execute `f` directly on the calling thread while holding this slot's connection lock.
    fn with_conn<T>(
        &self,
        op: OpRef<'_>,
        f: impl FnOnce(&mut Connection, &mut ColumnNameCache) -> Result<T, SqliteClientError>,
    ) -> Result<T, SqliteClientError> {
        if op.cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
            return Err(SqliteClientError::Cancelled(
                "operation cancelled".to_string(),
            ));
        }
        let mut guard = self.conn.lock();
        let Some((conn, cache)) = guard.as_mut() else {
            return Err(SqliteClientError::operational(
                "SQLite connection is closed",
            ));
        };
        let res = run_flagged_op(
            op,
            &self.running_op,
            &self.cancelled_op,
            &self.cancelling,
            &self.interrupt_lock,
            || f(conn, cache),
        );
        if let Some(in_tx) = self.in_transaction.as_ref() {
            in_tx.store(!conn.is_autocommit(), Ordering::Release);
        }
        res
    }

    fn run_statement(
        &self,
        op: OpRef<'_>,
        sql: &str,
        params: &BoundParams,
        is_insert: impl FnOnce() -> bool,
        json_columns: Option<&mut Vec<JsonColumn>>,
        max_materialized_rows: Option<usize>,
    ) -> Result<StatementOutcome, SqliteClientError> {
        self.with_conn(op, |conn, cache| {
            let res = run_statement(
                conn,
                cache,
                sql,
                params,
                is_insert,
                json_columns,
                max_materialized_rows,
            );
            if res.is_ok()
                && let Some(lr) = self.last_rowid.as_ref()
            {
                lr.store(conn.last_insert_rowid(), Ordering::Relaxed);
            }
            res
        })
    }

    fn signal_close(&self) {
        drop(self.conn.lock().take());
    }
}

fn open_worker_connection(
    config: &SqliteClientConfig,
    is_writer: bool,
) -> Result<Connection, SqliteClientError> {
    let trimmed = config.path.trim();
    let mut flags = if is_writer {
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX
    };

    let use_uri = config.is_uri() || config.is_shared_in_memory();
    if use_uri {
        flags |= OpenFlags::SQLITE_OPEN_URI;
    }

    let open_path: Cow<'_, str> = if use_uri {
        let without_scheme = trimmed.strip_prefix("file:").unwrap_or(trimmed);
        if config.is_shared_in_memory() && without_scheme.starts_with('?') {
            Cow::Owned(format!("file::memory:{without_scheme}"))
        } else if trimmed.starts_with("file:") {
            Cow::Borrowed(trimmed)
        } else {
            Cow::Owned(format!("file:{trimmed}"))
        }
    } else {
        Cow::Borrowed(trimmed)
    };

    let conn = Connection::open_with_flags(open_path.as_ref(), flags)
        .map_err(SqliteClientError::from_rusqlite)?;

    conn.busy_timeout(Duration::from_millis(u64::from(config.busy_timeout_ms)))
        .map_err(SqliteClientError::from_rusqlite)?;

    let desired_mode = if config.is_in_memory() {
        None
    } else if config.wal_mode {
        Some("wal")
    } else {
        Some("delete")
    };

    // Apply initialization pragmas, skipping redundant journal_mode writes when already set.
    for pragma in config.initialization_pragmas() {
        if let Some(target_mode) = desired_mode
            && pragma.starts_with("PRAGMA journal_mode = ")
        {
            let current: Result<String, _> =
                conn.query_row("PRAGMA journal_mode", [], |row| row.get(0));
            if current.is_ok_and(|mode| mode.eq_ignore_ascii_case(target_mode)) {
                continue;
            }
        }
        conn.execute_batch(&pragma)
            .map_err(SqliteClientError::from_rusqlite)?;
    }

    Ok(conn)
}

fn run_flagged_op<T>(
    op: OpRef<'_>,
    running_op: &AtomicU64,
    cancelled_op: &AtomicU64,
    cancelling: &AtomicUsize,
    interrupt_lock: &Mutex<()>,
    f: impl FnOnce() -> Result<T, SqliteClientError>,
) -> Result<T, SqliteClientError> {
    cancelled_op.store(0, Ordering::Relaxed);
    running_op.store(op.op_id, Ordering::SeqCst);
    let _guard = RunningOpGuard {
        running_op,
        cancelled_op,
        cancelling,
        interrupt_lock,
    };
    if op.cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
        return Err(SqliteClientError::Cancelled(
            "operation cancelled".to_string(),
        ));
    }
    f()
}

fn execute_statement(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
) -> Result<usize, SqliteClientError> {
    let mut stmt = conn
        .prepare_cached(sql)
        .map_err(SqliteClientError::from_rusqlite)?;
    if let Err(err) = params.bind_to_stmt(&mut stmt) {
        stmt.clear_bindings();
        return Err(err);
    }

    // Step to completion (especially critical for statements with RETURNING)
    let step_res: Result<(), SqliteClientError> = (|| {
        let mut rows = stmt.raw_query();
        while rows
            .next()
            .map_err(SqliteClientError::from_rusqlite)?
            .is_some()
        {}
        Ok(())
    })();
    stmt.clear_bindings();
    step_res?;

    Ok(conn.changes() as usize)
}

fn execute_many_statement(
    conn: &mut Connection,
    sql: &str,
    params_seq: Vec<BoundParams>,
) -> Result<usize, SqliteClientError> {
    let is_autocommit = conn.is_autocommit();
    if is_autocommit {
        conn.execute_batch("BEGIN IMMEDIATE")
            .map_err(SqliteClientError::from_rusqlite)?;
    }

    let mut total_changes = 0;
    let mut exec_result = Ok(());

    {
        let mut stmt = match conn.prepare(sql).map_err(SqliteClientError::from_rusqlite) {
            Ok(s) => s,
            Err(e) => {
                if is_autocommit {
                    let _ = conn.execute_batch("ROLLBACK");
                }
                return Err(e);
            }
        };

        for params in params_seq {
            if let Err(e) = params.bind_to_stmt(&mut stmt) {
                stmt.clear_bindings();
                exec_result = Err(e);
                break;
            }
            let step_err = {
                let mut rows = stmt.raw_query();
                let mut err = None;
                loop {
                    match rows.next() {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(e) => {
                            err = Some(SqliteClientError::from_rusqlite(e));
                            break;
                        }
                    }
                }
                err
            };
            stmt.clear_bindings();
            if let Some(e) = step_err {
                exec_result = Err(e);
                break;
            }
            total_changes += conn.changes() as usize;
        }
    }

    match exec_result {
        Ok(()) => {
            if is_autocommit {
                conn.execute_batch("COMMIT")
                    .map_err(SqliteClientError::from_rusqlite)?;
            }
            Ok(total_changes)
        }
        Err(e) => {
            if is_autocommit {
                let _ = conn.execute_batch("ROLLBACK");
            }
            Err(e)
        }
    }
}

fn collect_rows(
    stmt: &mut rusqlite::Statement<'_>,
    max_materialized_rows: Option<usize>,
) -> Result<Vec<Vec<SqliteValue>>, SqliteClientError> {
    let result = (|| {
        let mut rows_out = Vec::new();
        let mut rows = stmt.raw_query();
        // SQLite can reprepare a cached statement on its first step after a schema change.
        let mut col_count = 0;
        while let Some(row) = rows.next().map_err(SqliteClientError::from_rusqlite)? {
            if max_materialized_rows.is_some_and(|limit| rows_out.len() >= limit) {
                // Keep stepping without decoding cells so RETURNING writes, lastrowid,
                // and late-row errors still complete.
                while rows
                    .next()
                    .map_err(SqliteClientError::from_rusqlite)?
                    .is_some()
                {}
                break;
            }
            if col_count == 0 {
                col_count = row.as_ref().column_count();
            }
            let mut row_values = Vec::with_capacity(col_count);
            for i in 0..col_count {
                let val_ref = row.get_ref(i).map_err(SqliteClientError::from_rusqlite)?;
                row_values.push(SqliteValue::from(val_ref));
            }
            rows_out.push(row_values);
        }
        Ok(rows_out)
    })();
    stmt.clear_bindings();
    result
}

fn fetch_all_query(
    conn: &mut Connection,
    cache: &mut ColumnNameCache,
    sql: &str,
    params: &BoundParams,
) -> Result<QueryResult, SqliteClientError> {
    let mut stmt = conn
        .prepare_cached(sql)
        .map_err(SqliteClientError::from_rusqlite)?;
    if let Err(err) = params.bind_to_stmt(&mut stmt) {
        stmt.clear_bindings();
        return Err(err);
    }

    let rows_out = collect_rows(&mut stmt, None)?;
    if !stmt.readonly() && invalidates_sqlite_schema(sql) {
        cache.bump_schema_epoch();
    }
    let columns = cache.resolve_columns(sql, &stmt);
    Ok(QueryResult {
        columns,
        rows: rows_out,
    })
}

fn run_statement(
    conn: &mut Connection,
    cache: &mut ColumnNameCache,
    sql: &str,
    params: &BoundParams,
    is_insert: impl FnOnce() -> bool,
    json_columns: Option<&mut Vec<JsonColumn>>,
    max_materialized_rows: Option<usize>,
) -> Result<StatementOutcome, SqliteClientError> {
    let mut stmt = conn
        .prepare_cached(sql)
        .map_err(SqliteClientError::from_rusqlite)?;
    if let Err(err) = params.bind_to_stmt(&mut stmt) {
        stmt.clear_bindings();
        return Err(err);
    }

    let read_only = stmt.readonly();
    let before = conn.total_changes();
    let rows_out = collect_rows(&mut stmt, max_materialized_rows)?;
    if !read_only && invalidates_sqlite_schema(sql) {
        cache.bump_schema_epoch();
    }
    let columns = (stmt.column_count() > 0).then(|| {
        if let Some(types) = json_columns {
            types.extend(
                stmt.columns()
                    .map(|col| JsonColumn::classify(col.name(), col.decl_type())),
            );
        }
        cache.resolve_columns(sql, &stmt)
    });

    let changed = conn.total_changes() != before;
    let rowcount = if read_only {
        -1
    } else if changed {
        conn.changes() as i64
    } else {
        0
    };
    let lastrowid = if changed && is_insert() {
        Some(conn.last_insert_rowid()).filter(|id| *id > 0)
    } else {
        None
    };

    Ok(StatementOutcome {
        columns,
        rows: rows_out,
        rowcount,
        lastrowid,
    })
}

pub(crate) fn execute_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
) -> Result<usize, SqliteClientError> {
    let mut cache = ColumnNameCache::default();
    let outcome = run_statement(conn, &mut cache, sql, params, || false, None, None)?;
    Ok(usize::try_from(outcome.rowcount).unwrap_or(0))
}

pub(crate) fn select_to_arrow_named_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
    batch_size: usize,
) -> Result<ArrowResultPayload, SqliteClientError> {
    execute_select_to_arrow_named(conn, sql, params, batch_size, None)
}

fn execute_pipeline_internal(
    conn: &mut Connection,
    cache: &mut ColumnNameCache,
    operations: Vec<(bool, String, BoundParams)>,
    use_savepoint: bool,
    op_id: u64,
) -> Result<Vec<PipelineResultItem>, SqliteClientError> {
    let savepoint_name = format!("vtb_pipe_{op_id}");
    let entered_tx = if use_savepoint {
        conn.execute_batch(&format!("SAVEPOINT {savepoint_name}"))
            .map_err(SqliteClientError::from_rusqlite)?;
        true
    } else if conn.is_autocommit() {
        conn.execute_batch("BEGIN IMMEDIATE")
            .map_err(SqliteClientError::from_rusqlite)?;
        true
    } else {
        false
    };

    let mut results = Vec::with_capacity(operations.len());
    let mut pipeline_err = None;
    let mut schema_changed = false;

    for (is_query, sql, params) in operations {
        if is_query {
            match fetch_all_query(conn, cache, &sql, &params) {
                Ok(qr) => results.push(PipelineResultItem::Query(qr)),
                Err(e) => {
                    pipeline_err = Some(e);
                    break;
                }
            }
        } else {
            match execute_statement(conn, &sql, &params) {
                Ok(n) => {
                    schema_changed |= invalidates_sqlite_schema(&sql);
                    results.push(PipelineResultItem::RowCount(n));
                }
                Err(e) => {
                    pipeline_err = Some(e);
                    break;
                }
            }
        }
    }

    if schema_changed {
        cache.bump_schema_epoch();
    }
    match pipeline_err {
        None => {
            if use_savepoint {
                conn.execute_batch(&format!("RELEASE {savepoint_name}"))
                    .map_err(SqliteClientError::from_rusqlite)?;
            } else if entered_tx {
                conn.execute_batch("COMMIT")
                    .map_err(SqliteClientError::from_rusqlite)?;
            }
            Ok(results)
        }
        Some(err) => {
            if use_savepoint {
                let _ = conn.execute_batch(&format!(
                    "ROLLBACK TO {savepoint_name}; RELEASE {savepoint_name};"
                ));
            } else if entered_tx {
                let _ = conn.execute_batch("ROLLBACK");
            }
            Err(err)
        }
    }
}

fn execute_backup_to(
    conn: &mut Connection,
    target_path: &str,
    pages_per_step: i32,
    sleep_ms: u64,
) -> Result<(), SqliteClientError> {
    let mut target_conn = Connection::open_with_flags(
        target_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(SqliteClientError::from_rusqlite)?;

    let backup = Backup::new(conn, &mut target_conn).map_err(SqliteClientError::from_rusqlite)?;
    let sleep_dur = Duration::from_millis(sleep_ms);
    backup
        .run_to_completion(pages_per_step, sleep_dur, None)
        .map_err(SqliteClientError::from_rusqlite)
}

fn execute_restore_from(
    conn: &mut Connection,
    source_path: &str,
    pages_per_step: i32,
    sleep_ms: u64,
) -> Result<(), SqliteClientError> {
    let source_conn = Connection::open_with_flags(
        source_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(SqliteClientError::from_rusqlite)?;

    let backup = Backup::new(&source_conn, conn).map_err(SqliteClientError::from_rusqlite)?;
    let sleep_dur = Duration::from_millis(sleep_ms);
    backup
        .run_to_completion(pages_per_step, sleep_dur, None)
        .map_err(SqliteClientError::from_rusqlite)
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_schema_keyword(token: &str) -> bool {
    [
        "ALTER", "CREATE", "DROP", "ATTACH", "DETACH", "VACUUM", "REINDEX", "PRAGMA", "ROLLBACK",
    ]
    .iter()
    .any(|word| token.eq_ignore_ascii_case(word))
}

fn invalidates_sqlite_schema(mut sql: &str) -> bool {
    loop {
        sql = sql.trim_ascii_start();
        if let Some(comment) = sql.strip_prefix("--") {
            sql = comment.split_once('\n').map_or("", |(_, rest)| rest);
        } else if let Some(comment) = sql.strip_prefix("/*") {
            sql = comment.split_once("*/").map_or("", |(_, rest)| rest);
        } else {
            break;
        }
    }
    if !sql.as_bytes().first().is_some_and(|&b| is_ident_start(b)) {
        return false;
    }
    let end = sql
        .bytes()
        .position(|b| !is_ident_continue(b))
        .unwrap_or(sql.len());
    is_schema_keyword(&sql[..end])
}

fn is_write_keyword(token: &str) -> bool {
    token.eq_ignore_ascii_case("INSERT")
        || token.eq_ignore_ascii_case("UPDATE")
        || token.eq_ignore_ascii_case("DELETE")
        || token.eq_ignore_ascii_case("REPLACE")
        || is_schema_keyword(token)
        || token.eq_ignore_ascii_case("BEGIN")
        || token.eq_ignore_ascii_case("COMMIT")
        || token.eq_ignore_ascii_case("SAVEPOINT")
        || token.eq_ignore_ascii_case("RELEASE")
}

fn skips_lazy_begin_first_token(token: &str) -> bool {
    token.eq_ignore_ascii_case("PRAGMA")
        || token.eq_ignore_ascii_case("BEGIN")
        || token.eq_ignore_ascii_case("COMMIT")
        || token.eq_ignore_ascii_case("END")
        || token.eq_ignore_ascii_case("ROLLBACK")
        || token.eq_ignore_ascii_case("RELEASE")
        || token.eq_ignore_ascii_case("ATTACH")
        || token.eq_ignore_ascii_case("DETACH")
        || token.eq_ignore_ascii_case("VACUUM")
}

fn analyze_statement_facts(sql: &str) -> StatementFacts {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut first_token: Option<&str> = None;
    let mut starts_read = false;
    let mut saw_write = false;

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            let quote = b;
            i += 1;
            while i < len {
                if bytes[i] == quote {
                    if i + 1 < len && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'[' {
            i += 1;
            while i < len && bytes[i] != b']' {
                i += 1;
            }
            if i < len {
                i += 1;
            }
            continue;
        }
        if (b == b':' || b == b'@' || b == b'$') && i + 1 < len && is_ident_continue(bytes[i + 1]) {
            i += 2;
            while i < len && is_ident_continue(bytes[i]) {
                i += 1;
            }
            continue;
        }
        if is_ident_start(b) {
            let start = i;
            i += 1;
            while i < len && is_ident_continue(bytes[i]) {
                i += 1;
            }
            let token = &sql[start..i];
            if first_token.is_none() {
                first_token = Some(token);
                starts_read = token.eq_ignore_ascii_case("SELECT")
                    || token.eq_ignore_ascii_case("EXPLAIN")
                    || token.eq_ignore_ascii_case("VALUES")
                    || token.eq_ignore_ascii_case("WITH");
                if !starts_read {
                    saw_write = true;
                    break;
                }
            } else if is_write_keyword(token) {
                saw_write = true;
                break;
            }
            continue;
        }
        i += 1;
    }

    let Some(first) = first_token else {
        return StatementFacts {
            read_only: false,
            needs_lazy_begin: false,
            is_insert: false,
        };
    };
    let read_only = starts_read && !saw_write;
    let needs_lazy_begin = !read_only && !skips_lazy_begin_first_token(first);
    let is_insert = first.eq_ignore_ascii_case("INSERT");
    StatementFacts {
        read_only,
        needs_lazy_begin,
        is_insert,
    }
}

/// Facts about one SQL text that decide routing, lazy_begin, and rowid reporting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StatementFacts {
    /// Whether the statement can run on a read-only reader connection.
    pub read_only: bool,
    /// Whether a `lazy_begin=True` cursor should open `BEGIN IMMEDIATE` before this statement.
    pub needs_lazy_begin: bool,
    /// Whether the statement is an `INSERT`.
    pub is_insert: bool,
}

/// SQLite thread pool managing a serialized writer and optional WAL readers.
pub struct SqlitePool {
    config: SqliteClientConfig,
    writer: WorkerSlot,
    readers: Vec<WorkerSlot>,
    in_transaction: Arc<AtomicBool>,
    closed: AtomicBool,
    reader_cursor: AtomicUsize,
    interrupt_slots: Arc<[SlotInterrupt]>,
    next_op_id: AtomicU64,
    last_rowid: Arc<AtomicI64>,
    statement_facts: RwLock<HashMap<Box<str>, StatementFacts>>,
}

impl SqlitePool {
    /// Initialize a new SQLite worker pool.
    pub fn open(config: SqliteClientConfig) -> Result<Arc<Self>, SqliteClientError> {
        config.validate()?;
        let mut slots = Vec::with_capacity(1 + config.max_readers);
        let last_rowid = Arc::new(AtomicI64::new(0));
        let in_transaction = Arc::new(AtomicBool::new(false));

        let schema_epoch = Arc::new(AtomicU64::new(0));
        let writer = WorkerSlot::spawn(
            config.clone(),
            true,
            &mut slots,
            Some(Arc::clone(&last_rowid)),
            Some(Arc::clone(&in_transaction)),
            Arc::clone(&schema_epoch),
        )?;

        let mut readers: Vec<WorkerSlot> = Vec::new();
        // Spawn reader connections for disk databases and shared in-memory URIs.
        if (!config.is_in_memory() || config.is_shared_in_memory()) && config.max_readers > 0 {
            for _ in 0..config.max_readers {
                match WorkerSlot::spawn(
                    config.clone(),
                    false,
                    &mut slots,
                    None,
                    None,
                    Arc::clone(&schema_epoch),
                ) {
                    Ok(slot) => readers.push(slot),
                    Err(err) => {
                        writer.signal_close();
                        for r in &readers {
                            r.signal_close();
                        }
                        return Err(err);
                    }
                }
            }
        }

        Ok(Arc::new(Self {
            config,
            writer,
            readers,
            in_transaction,
            closed: AtomicBool::new(false),
            reader_cursor: AtomicUsize::new(0),
            interrupt_slots: Arc::from(slots),
            next_op_id: AtomicU64::new(1),
            last_rowid,
            statement_facts: RwLock::new(HashMap::new()),
        }))
    }

    /// Return the cached facts for `sql`, computing and caching them on a miss.
    pub fn statement_facts(&self, sql: &str) -> StatementFacts {
        if let Some(facts) = self.statement_facts.read().get(sql) {
            return *facts;
        }
        let facts = analyze_statement_facts(sql);
        let mut cache = self.statement_facts.write();
        if cache.len() == STATEMENT_CACHE_CAPACITY {
            cache.clear();
        }
        cache.insert(sql.into(), facts);
        facts
    }

    /// Return the number of SQL texts held in the statement facts cache.
    #[must_use]
    pub fn statement_facts_len(&self) -> usize {
        self.statement_facts.read().len()
    }

    /// Return the most recent inserted rowid on the writer connection.
    #[must_use]
    pub fn last_insert_rowid(&self) -> i64 {
        self.last_rowid.load(Ordering::Relaxed)
    }

    /// Return the resolved database path.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.config.path
    }

    /// Return whether an explicit transaction is active.
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        self.in_transaction.load(Ordering::Acquire)
    }

    /// Return whether the pool has been closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[must_use]
    pub(crate) fn is_plain_in_memory(&self) -> bool {
        self.config.is_plain_in_memory()
    }

    pub(crate) fn open_pinned_connection(&self) -> Result<Connection, SqliteClientError> {
        if self.is_closed() {
            return Err(SqliteClientError::InvalidInput(
                "SQLite connection pool is closed".to_string(),
            ));
        }
        if self.is_plain_in_memory() {
            return Err(SqliteClientError::InvalidInput(
                "cannot open a separate pinned connection for plain :memory: SQLite database"
                    .to_string(),
            ));
        }
        let conn = open_worker_connection(&self.config, true)?;
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
        Ok(conn)
    }

    fn ensure_open(&self) -> Result<(), SqliteClientError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(SqliteClientError::InvalidInput(
                "SQLite connection pool is closed".to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) fn sync_op_id(&self) -> u64 {
        self.next_op_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Allocate a lock-free per-operation cancellation token for one `*_with_op_id` call.
    pub fn next_op_id(&self) -> OpCancel {
        OpCancel {
            op_id: self.sync_op_id(),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Route to a reader worker or fallback to writer.
    fn dispatch_read<T>(
        &self,
        task_maker: impl FnOnce(&WorkerSlot) -> Result<T, SqliteClientError>,
    ) -> Result<T, SqliteClientError> {
        self.ensure_open()?;
        if !self.in_transaction.load(Ordering::Acquire) && !self.readers.is_empty() {
            let idx = self.reader_cursor.fetch_add(1, Ordering::Relaxed) % self.readers.len();
            task_maker(&self.readers[idx])
        } else {
            task_maker(&self.writer)
        }
    }

    /// Route unconditionally to the single writer worker.
    fn dispatch_write<T>(
        &self,
        task_maker: impl FnOnce(&WorkerSlot) -> Result<T, SqliteClientError>,
    ) -> Result<T, SqliteClientError> {
        self.ensure_open()?;
        task_maker(&self.writer)
    }

    fn execute_inner(
        &self,
        op: OpRef<'_>,
        sql: String,
        params: BoundParams,
    ) -> Result<usize, SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, cache| {
                let res = execute_statement(conn, &sql, &params);
                if res.is_ok() && invalidates_sqlite_schema(&sql) {
                    cache.bump_schema_epoch();
                }
                if res.is_ok()
                    && let Some(lr) = slot.last_rowid.as_ref()
                {
                    lr.store(conn.last_insert_rowid(), Ordering::Relaxed);
                }
                res
            })
        })
    }

    /// Execute a DDL or DML statement.
    pub fn execute(&self, sql: String, params: BoundParams) -> Result<usize, SqliteClientError> {
        self.execute_inner(OpRef::sync(self.sync_op_id()), sql, params)
    }

    /// Execute a DDL or DML statement using a caller-allocated cancellation token.
    pub fn execute_with_op_id(
        &self,
        op: &OpCancel,
        sql: String,
        params: BoundParams,
    ) -> Result<usize, SqliteClientError> {
        self.execute_inner(op.as_ref(), sql, params)
    }

    fn execute_many_inner(
        &self,
        op: OpRef<'_>,
        sql: String,
        params_seq: Vec<BoundParams>,
    ) -> Result<usize, SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, cache| {
                let count = execute_many_statement(conn, &sql, params_seq)?;
                if invalidates_sqlite_schema(&sql) {
                    cache.bump_schema_epoch();
                }
                Ok(count)
            })
        })
    }

    /// Execute multiple parameter sets.
    pub fn execute_many(
        &self,
        sql: String,
        params_seq: Vec<BoundParams>,
    ) -> Result<usize, SqliteClientError> {
        self.execute_many_inner(OpRef::sync(self.sync_op_id()), sql, params_seq)
    }

    /// Execute multiple parameter sets using a caller-allocated cancellation token.
    pub fn execute_many_with_op_id(
        &self,
        op: &OpCancel,
        sql: String,
        params_seq: Vec<BoundParams>,
    ) -> Result<usize, SqliteClientError> {
        self.execute_many_inner(op.as_ref(), sql, params_seq)
    }

    fn execute_script_inner(
        &self,
        op: OpRef<'_>,
        sql_script: String,
    ) -> Result<(), SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, cache| {
                let result = conn.execute_batch(&sql_script);
                cache.bump_schema_epoch();
                result.map_err(SqliteClientError::from_rusqlite)
            })
        })
    }

    /// Execute a multi-statement SQL script.
    pub fn execute_script(&self, sql_script: String) -> Result<(), SqliteClientError> {
        self.execute_script_inner(OpRef::sync(self.sync_op_id()), sql_script)
    }

    /// Execute a multi-statement SQL script using a caller-allocated cancellation token.
    pub fn execute_script_with_op_id(
        &self,
        op: &OpCancel,
        sql_script: String,
    ) -> Result<(), SqliteClientError> {
        self.execute_script_inner(op.as_ref(), sql_script)
    }

    fn fetch_all_inner(
        &self,
        op: OpRef<'_>,
        sql: String,
        params: BoundParams,
    ) -> Result<QueryResult, SqliteClientError> {
        let is_ro = self.statement_facts(&sql).read_only;
        let run = |slot: &WorkerSlot| {
            slot.with_conn(op, |conn, cache| {
                let res = fetch_all_query(conn, cache, &sql, &params);
                if res.is_ok()
                    && let Some(lr) = slot.last_rowid.as_ref()
                {
                    let id = conn.last_insert_rowid();
                    if id > 0 {
                        lr.store(id, Ordering::Relaxed);
                    }
                }
                res
            })
        };
        if is_ro {
            self.dispatch_read(run)
        } else {
            self.dispatch_write(run)
        }
    }

    /// Fetch all rows of a query.
    pub fn fetch_all(
        &self,
        sql: String,
        params: BoundParams,
    ) -> Result<QueryResult, SqliteClientError> {
        self.fetch_all_inner(OpRef::sync(self.sync_op_id()), sql, params)
    }

    /// Fetch all rows of a query using a caller-allocated cancellation token.
    pub fn fetch_all_with_op_id(
        &self,
        op: &OpCancel,
        sql: String,
        params: BoundParams,
    ) -> Result<QueryResult, SqliteClientError> {
        self.fetch_all_inner(op.as_ref(), sql, params)
    }

    /// Run any statement and report its result set, changed-row count, and inserted rowid.
    pub fn run(
        &self,
        sql: &str,
        params: BoundParams,
    ) -> Result<StatementOutcome, SqliteClientError> {
        self.run_with_json_columns_inner(OpRef::sync(self.sync_op_id()), sql, params, None, None)
    }

    /// Run any statement using a caller-allocated cancellation token.
    pub fn run_with_op_id(
        &self,
        op: &OpCancel,
        sql: &str,
        params: BoundParams,
    ) -> Result<StatementOutcome, SqliteClientError> {
        self.run_with_json_columns_inner(op.as_ref(), sql, params, None, None)
    }

    /// Collect declared JSON types only for projections that use this metadata, and optionally
    /// cap how many rows are materialized while still stepping the statement to completion.
    pub(crate) fn run_with_json_columns(
        &self,
        op: Option<&OpCancel>,
        sql: &str,
        params: BoundParams,
        json_columns: Option<&mut Vec<JsonColumn>>,
        max_materialized_rows: Option<usize>,
    ) -> Result<StatementOutcome, SqliteClientError> {
        let op_ref = match op {
            Some(token) => token.as_ref(),
            None => OpRef::sync(self.sync_op_id()),
        };
        self.run_with_json_columns_inner(op_ref, sql, params, json_columns, max_materialized_rows)
    }

    fn run_with_json_columns_inner(
        &self,
        op: OpRef<'_>,
        sql: &str,
        params: BoundParams,
        json_columns: Option<&mut Vec<JsonColumn>>,
        max_materialized_rows: Option<usize>,
    ) -> Result<StatementOutcome, SqliteClientError> {
        self.ensure_open()?;
        let reader_eligible =
            !self.readers.is_empty() && !self.in_transaction.load(Ordering::Acquire);
        let known = reader_eligible.then(|| self.statement_facts(sql));
        let slot = if known.is_some_and(|facts| facts.read_only) {
            let idx = self.reader_cursor.fetch_add(1, Ordering::Relaxed) % self.readers.len();
            &self.readers[idx]
        } else {
            &self.writer
        };
        slot.run_statement(
            op,
            sql,
            &params,
            || {
                known.map_or_else(
                    || self.statement_facts(sql).is_insert,
                    |facts| facts.is_insert,
                )
            },
            json_columns,
            max_materialized_rows,
        )
    }

    /// Run one statement once per parameter set and report the total changed-row count.
    pub fn run_many(
        &self,
        sql: String,
        params_seq: Vec<BoundParams>,
    ) -> Result<StatementOutcome, SqliteClientError> {
        let count = if params_seq.is_empty() {
            0
        } else {
            self.execute_many(sql, params_seq)?
        };
        Ok(StatementOutcome {
            columns: None,
            rows: Vec::new(),
            rowcount: count as i64,
            lastrowid: None,
        })
    }

    /// Run one statement once per parameter set using a caller-allocated cancellation token.
    pub fn run_many_with_op_id(
        &self,
        op: &OpCancel,
        sql: String,
        params_seq: Vec<BoundParams>,
    ) -> Result<StatementOutcome, SqliteClientError> {
        let count = if params_seq.is_empty() {
            0
        } else {
            self.execute_many_with_op_id(op, sql, params_seq)?
        };
        Ok(StatementOutcome {
            columns: None,
            rows: Vec::new(),
            rowcount: count as i64,
            lastrowid: None,
        })
    }

    fn execute_pipeline_inner(
        &self,
        op: OpRef<'_>,
        operations: Vec<(bool, String, BoundParams)>,
        use_savepoint: bool,
    ) -> Result<Vec<PipelineResultItem>, SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, cache| {
                execute_pipeline_internal(conn, cache, operations, use_savepoint, op.op_id)
            })
        })
    }

    /// Execute atomic batch pipeline.
    pub fn execute_pipeline(
        &self,
        operations: Vec<(bool, String, BoundParams)>,
        use_savepoint: bool,
    ) -> Result<Vec<PipelineResultItem>, SqliteClientError> {
        self.execute_pipeline_inner(OpRef::sync(self.sync_op_id()), operations, use_savepoint)
    }

    /// Execute atomic batch pipeline using a caller-allocated cancellation token.
    pub fn execute_pipeline_with_op_id(
        &self,
        op: &OpCancel,
        operations: Vec<(bool, String, BoundParams)>,
        use_savepoint: bool,
    ) -> Result<Vec<PipelineResultItem>, SqliteClientError> {
        self.execute_pipeline_inner(op.as_ref(), operations, use_savepoint)
    }

    /// Select to Arrow shared memory.
    pub fn select_to_arrow(
        &self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
    ) -> Result<ArrowResultPayload, SqliteClientError> {
        self.select_to_arrow_inner(
            OpRef::sync(self.sync_op_id()),
            sql,
            params,
            batch_size,
            None,
            false,
        )
    }

    /// Select to Arrow shared memory with explicit column schema hints.
    pub fn select_to_arrow_with_schema(
        &self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        schema_hints: Option<&[(String, DataType)]>,
    ) -> Result<ArrowResultPayload, SqliteClientError> {
        self.select_to_arrow_inner(
            OpRef::sync(self.sync_op_id()),
            sql,
            params,
            batch_size,
            schema_hints,
            false,
        )
    }

    /// Select to Arrow shared memory using a caller-allocated cancellation token.
    pub fn select_to_arrow_with_op_id(
        &self,
        op: &OpCancel,
        sql: String,
        params: BoundParams,
        batch_size: usize,
    ) -> Result<ArrowResultPayload, SqliteClientError> {
        self.select_to_arrow_inner(op.as_ref(), sql, params, batch_size, None, false)
    }

    /// Select to named-only Arrow shared memory using a caller-allocated cancellation token.
    pub(crate) fn select_to_arrow_named_with_op_id(
        &self,
        op: &OpCancel,
        sql: String,
        params: BoundParams,
        batch_size: usize,
    ) -> Result<ArrowResultPayload, SqliteClientError> {
        self.select_to_arrow_inner(op.as_ref(), sql, params, batch_size, None, true)
    }

    /// Select to Arrow shared memory using a caller-allocated cancellation token and schema hints.
    pub fn select_to_arrow_with_op_id_and_schema(
        &self,
        op: &OpCancel,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        schema_hints: Option<&[(String, DataType)]>,
    ) -> Result<ArrowResultPayload, SqliteClientError> {
        self.select_to_arrow_inner(op.as_ref(), sql, params, batch_size, schema_hints, false)
    }

    fn select_to_arrow_inner(
        &self,
        op: OpRef<'_>,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        schema_hints: Option<&[(String, DataType)]>,
        named_only: bool,
    ) -> Result<ArrowResultPayload, SqliteClientError> {
        let is_ro = self.statement_facts(&sql).read_only;
        let run = |slot: &WorkerSlot| {
            slot.with_conn(op, |conn, _| {
                if named_only {
                    execute_select_to_arrow_named(conn, &sql, &params, batch_size, schema_hints)
                } else {
                    execute_select_to_arrow(conn, &sql, &params, batch_size, schema_hints)
                }
            })
        };
        if is_ro {
            self.dispatch_read(run)
        } else {
            self.dispatch_write(run)
        }
    }

    fn load_from_arrow_inner(
        &self,
        op: OpRef<'_>,
        table_name: String,
        arrow_ipc_bytes: Vec<u8>,
    ) -> Result<usize, SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, cache| {
                execute_load_from_arrow(conn, &table_name, &arrow_ipc_bytes)
                    .inspect(|_| cache.bump_schema_epoch())
            })
        })
    }

    /// Bulk ingest Arrow IPC stream bytes.
    pub fn load_from_arrow(
        &self,
        table_name: String,
        arrow_ipc_bytes: Vec<u8>,
    ) -> Result<usize, SqliteClientError> {
        self.load_from_arrow_inner(OpRef::sync(self.sync_op_id()), table_name, arrow_ipc_bytes)
    }

    /// Bulk ingest Arrow IPC stream bytes using a caller-allocated cancellation token.
    pub fn load_from_arrow_with_op_id(
        &self,
        op: &OpCancel,
        table_name: String,
        arrow_ipc_bytes: Vec<u8>,
    ) -> Result<usize, SqliteClientError> {
        self.load_from_arrow_inner(op.as_ref(), table_name, arrow_ipc_bytes)
    }

    fn load_from_arrow_input_inner(
        &self,
        op: OpRef<'_>,
        table_name: String,
        input: ArrowFfiInput,
        columns: Option<Vec<String>>,
    ) -> Result<usize, SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, cache| {
                execute_load_from_arrow_input(conn, &table_name, input, columns.as_deref())
                    .inspect(|_| cache.bump_schema_epoch())
            })
        })
    }

    /// Bulk ingest an [`ArrowFfiInput`] stream directly into `table_name`.
    pub fn load_from_arrow_input(
        &self,
        table_name: String,
        input: ArrowFfiInput,
        columns: Option<Vec<String>>,
    ) -> Result<usize, SqliteClientError> {
        self.load_from_arrow_input_inner(OpRef::sync(self.sync_op_id()), table_name, input, columns)
    }

    /// Bulk ingest an [`ArrowFfiInput`] stream using a caller-allocated cancellation token.
    pub fn load_from_arrow_input_with_op_id(
        &self,
        op: &OpCancel,
        table_name: String,
        input: ArrowFfiInput,
        columns: Option<Vec<String>>,
    ) -> Result<usize, SqliteClientError> {
        self.load_from_arrow_input_inner(op.as_ref(), table_name, input, columns)
    }

    fn backup_to_inner(
        &self,
        op: OpRef<'_>,
        target_path: String,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> Result<(), SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, _| {
                execute_backup_to(conn, &target_path, pages_per_step, sleep_ms)
            })
        })
    }

    /// Online backup to destination path.
    pub fn backup_to(
        &self,
        target_path: String,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> Result<(), SqliteClientError> {
        self.backup_to_inner(
            OpRef::sync(self.sync_op_id()),
            target_path,
            pages_per_step,
            sleep_ms,
        )
    }

    /// Online backup to destination path using a caller-allocated cancellation token.
    pub fn backup_to_with_op_id(
        &self,
        op: &OpCancel,
        target_path: String,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> Result<(), SqliteClientError> {
        self.backup_to_inner(op.as_ref(), target_path, pages_per_step, sleep_ms)
    }

    fn restore_from_inner(
        &self,
        op: OpRef<'_>,
        source_path: String,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> Result<(), SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, cache| {
                execute_restore_from(conn, &source_path, pages_per_step, sleep_ms)
                    .inspect(|_| cache.bump_schema_epoch())
            })
        })
    }

    /// Online restore from source path.
    pub fn restore_from(
        &self,
        source_path: String,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> Result<(), SqliteClientError> {
        self.restore_from_inner(
            OpRef::sync(self.sync_op_id()),
            source_path,
            pages_per_step,
            sleep_ms,
        )
    }

    /// Online restore from source path using a caller-allocated cancellation token.
    pub fn restore_from_with_op_id(
        &self,
        op: &OpCancel,
        source_path: String,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> Result<(), SqliteClientError> {
        self.restore_from_inner(op.as_ref(), source_path, pages_per_step, sleep_ms)
    }

    fn begin_inner(&self, op: OpRef<'_>, mode: String) -> Result<(), SqliteClientError> {
        let begin_sql = normalize_begin_sql(&mode)?;
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, _| {
                conn.execute_batch(begin_sql)
                    .map_err(SqliteClientError::from_rusqlite)
            })
        })
    }

    /// Begin an explicit transaction.
    pub fn begin(&self, mode: String) -> Result<(), SqliteClientError> {
        self.begin_inner(OpRef::sync(self.sync_op_id()), mode)
    }

    /// Begin an explicit transaction using a caller-allocated cancellation token.
    pub fn begin_with_op_id(&self, op: &OpCancel, mode: String) -> Result<(), SqliteClientError> {
        self.begin_inner(op.as_ref(), mode)
    }

    fn commit_inner(&self, op: OpRef<'_>) -> Result<(), SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, _| {
                conn.execute_batch("COMMIT")
                    .map_err(SqliteClientError::from_rusqlite)
            })
        })
    }

    /// Commit the active transaction.
    pub fn commit(&self) -> Result<(), SqliteClientError> {
        self.commit_inner(OpRef::sync(self.sync_op_id()))
    }

    /// Commit the active transaction using a caller-allocated cancellation token.
    pub fn commit_with_op_id(&self, op: &OpCancel) -> Result<(), SqliteClientError> {
        self.commit_inner(op.as_ref())
    }

    fn rollback_inner(&self, op: OpRef<'_>) -> Result<(), SqliteClientError> {
        self.dispatch_write(|slot| {
            slot.with_conn(op, |conn, cache| {
                conn.execute_batch("ROLLBACK")
                    .map_err(SqliteClientError::from_rusqlite)
                    .inspect(|_| cache.bump_schema_epoch())
            })
        })
    }

    /// Roll back the active transaction.
    pub fn rollback(&self) -> Result<(), SqliteClientError> {
        self.rollback_inner(OpRef::sync(self.sync_op_id()))
    }

    /// Roll back the active transaction using a caller-allocated cancellation token.
    pub fn rollback_with_op_id(&self, op: &OpCancel) -> Result<(), SqliteClientError> {
        self.rollback_inner(op.as_ref())
    }

    /// Cancel all in-flight operations by triggering `InterruptHandle::interrupt()`.
    pub fn cancel(&self) {
        for slot in self.interrupt_slots.iter() {
            slot.cancelling.fetch_add(1, Ordering::SeqCst);
            let _cancelling = CancellingGuard(&slot.cancelling);
            let _guard = slot.interrupt_lock.lock();
            let active = slot.running_op.load(Ordering::SeqCst);
            if active != 0 {
                slot.cancelled_op.store(active, Ordering::Release);
                slot.handle.interrupt();
            }
        }
    }

    /// Cancel a specific operation by its cancellation token.
    pub fn cancel_operation(&self, op: &OpCancel) -> bool {
        op.cancelled.store(true, Ordering::SeqCst);
        if op.op_id != 0 {
            for slot in self.interrupt_slots.iter() {
                if slot.running_op.load(Ordering::SeqCst) != op.op_id {
                    continue;
                }
                slot.cancelling.fetch_add(1, Ordering::SeqCst);
                let _cancelling = CancellingGuard(&slot.cancelling);
                let _guard = slot.interrupt_lock.lock();
                if slot.running_op.load(Ordering::SeqCst) == op.op_id {
                    slot.cancelled_op.store(op.op_id, Ordering::Release);
                    slot.handle.interrupt();
                    return true;
                }
            }
        }
        true
    }

    /// Close every pooled connection after interrupting in-flight operations.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancel();
        self.writer.signal_close();
        for reader in &self.readers {
            reader.signal_close();
        }
    }
}

impl Drop for SqlitePool {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_statement_reloads_json_metadata_after_schema_change() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE docs(json_label TEXT); INSERT INTO docs VALUES ('[1]');")
            .unwrap();
        let mut cache = ColumnNameCache::default();
        let mut select = |db: &mut Connection| {
            let mut kinds = Vec::new();
            let outcome = run_statement(
                db,
                &mut cache,
                "SELECT * FROM docs",
                &BoundParams::Empty,
                || false,
                Some(&mut kinds),
                None,
            )
            .unwrap();
            (outcome, kinds)
        };
        assert_eq!(select(&mut db).1, [JsonColumn::Plain]);
        db.execute_batch("ALTER TABLE docs ADD COLUMN data jSoN DEFAULT '[2]';")
            .unwrap();
        let (result, kinds) = select(&mut db);
        assert_eq!(&*result.columns.unwrap(), ["json_label", "data"]);
        assert_eq!(
            result.rows[0],
            [
                SqliteValue::Text("[1]".into()),
                SqliteValue::Text("[2]".into())
            ]
        );
        assert_eq!(kinds, [JsonColumn::Plain, JsonColumn::Declared]);
        db.execute_batch("DELETE FROM docs; ALTER TABLE docs DROP COLUMN json_label;")
            .unwrap();
        let (empty, kinds) = select(&mut db);
        assert!(empty.rows.is_empty());
        assert_eq!(&*empty.columns.unwrap(), ["data"]);
        assert_eq!(kinds, [JsonColumn::Declared]);
    }

    #[test]
    fn invalidates_sqlite_schema_lexical_classification() {
        for (sql, expected) in [
            ("ALTER TABLE t RENAME TO u", true),
            ("  -- c\ncreate table x(a)", true),
            ("/* c */ DROP TABLE x", true),
            ("PRAGMA foo", true),
            ("rollback to sp", true),
            ("SELECT 1", false),
            ("INSERT INTO t VALUES (1)", false),
            ("", false),
        ] {
            assert_eq!(invalidates_sqlite_schema(sql), expected, "{sql:?}");
        }
    }

    #[test]
    fn is_read_only_sql_lexical_classification() {
        assert!(analyze_statement_facts("SELECT 1").read_only);
        assert!(
            analyze_statement_facts(
                "SELECT id, created_at, updated_at, deleted_at FROM items WHERE id = ?"
            )
            .read_only
        );
        assert!(
            analyze_statement_facts("SELECT * FROM items WHERE status = :update AND tag = @delete")
                .read_only
        );
        assert!(analyze_statement_facts("/* trace */ SELECT 1").read_only);
        assert!(
            analyze_statement_facts(
                "-- leading note\nSELECT 'UPDATE', \"delete\", [insert] FROM items"
            )
            .read_only
        );
        assert!(analyze_statement_facts("WITH cte AS (SELECT 1) SELECT * FROM cte").read_only);
        assert!(analyze_statement_facts("EXPLAIN QUERY PLAN SELECT 1").read_only);
        assert!(analyze_statement_facts("VALUES (1, 2)").read_only);

        let ins = analyze_statement_facts("INSERT INTO items VALUES (1)");
        assert!(!ins.read_only && ins.needs_lazy_begin && ins.is_insert);
        let semi_ins = analyze_statement_facts("; INSERT INTO items VALUES (1)");
        assert!(!semi_ins.read_only && semi_ins.needs_lazy_begin && semi_ins.is_insert);
        assert!(!analyze_statement_facts("UPDATE items SET x = 1").read_only);
        assert!(!analyze_statement_facts("DELETE FROM items").read_only);
        assert!(!analyze_statement_facts("REPLACE INTO items VALUES (1)").read_only);
        let with_replace =
            analyze_statement_facts("WITH cte AS (SELECT 1) REPLACE INTO items VALUES (1)");
        assert!(!with_replace.read_only && with_replace.needs_lazy_begin);
        assert!(
            !analyze_statement_facts("WITH cte AS (SELECT 1) INSERT INTO items SELECT * FROM cte")
                .read_only
        );
        let pragma = analyze_statement_facts("PRAGMA read_uncommitted");
        assert!(!pragma.read_only && !pragma.needs_lazy_begin);
        let begin = analyze_statement_facts("BEGIN IMMEDIATE");
        assert!(!begin.read_only && !begin.needs_lazy_begin);
        let sp = analyze_statement_facts("SAVEPOINT sa_savepoint_1");
        assert!(!sp.read_only && sp.needs_lazy_begin);
        let empty = analyze_statement_facts("   -- only a comment");
        assert!(!empty.read_only && !empty.needs_lazy_begin);
        assert!(analyze_statement_facts("CREATE TABLE items (id INT)").needs_lazy_begin);
    }

    #[test]
    fn direct_with_conn_handles_cancellation_and_last_rowid() {
        let pool = SqlitePool::open(SqliteClientConfig::default()).expect("open memory pool");
        pool.execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT)".to_string(),
            BoundParams::default(),
        )
        .expect("create table");
        pool.execute(
            "INSERT INTO items (label) VALUES ('alpha')".to_string(),
            BoundParams::default(),
        )
        .expect("insert row");
        assert_eq!(pool.last_insert_rowid(), 1);

        let cancelled_op = pool.next_op_id();
        assert!(pool.cancel_operation(&cancelled_op));
        let err = pool
            .fetch_all_with_op_id(
                &cancelled_op,
                "SELECT id FROM items".to_string(),
                BoundParams::default(),
            )
            .expect_err("pre-cancelled op must return Cancelled");
        assert!(matches!(err, SqliteClientError::Cancelled(_)));
        pool.close();
    }

    #[test]
    fn queued_cancellations_survive_large_backlogs_and_late_callbacks() {
        let pool = SqlitePool::open(SqliteClientConfig::default()).unwrap();
        pool.execute_script("CREATE TABLE items (value INTEGER)".into())
            .unwrap();
        let queued: Vec<_> = (0..4100).map(|_| pool.next_op_id()).collect();
        for op in &queued {
            assert!(pool.cancel_operation(op));
        }
        for op in &queued {
            let result = pool.execute_with_op_id(
                op,
                "INSERT INTO items VALUES (1)".into(),
                BoundParams::Empty,
            );
            assert!(
                matches!(result, Err(SqliteClientError::Cancelled(_))),
                "operation {}: {result:?}",
                op.op_id()
            );
            pool.cancel_operation(op);
        }
        let rows = pool
            .run("SELECT count(*) FROM items", BoundParams::Empty)
            .unwrap()
            .rows;
        assert_eq!(rows, vec![vec![SqliteValue::Integer(0)]]);
    }

    #[test]
    fn queue_cleanup_handles_rejected_and_empty_operations() {
        let pool = SqlitePool::open(SqliteClientConfig::default()).unwrap();
        let rejected = pool.next_op_id();
        pool.cancel_operation(&rejected);
        assert!(
            pool.begin_with_op_id(&pool.next_op_id(), "invalid".into())
                .is_err()
        );
        pool.run_many_with_op_id(&pool.next_op_id(), "SELECT ?".into(), vec![])
            .unwrap();
        pool.close();
        assert!(pool.commit_with_op_id(&pool.next_op_id()).is_err());
    }

    #[test]
    fn precancelled_commit_and_rollback_preserve_in_transaction() {
        let pool = SqlitePool::open(SqliteClientConfig::default()).expect("open memory pool");
        pool.begin("IMMEDIATE".to_string()).expect("begin");
        assert!(pool.in_transaction());

        let cancel_commit = pool.next_op_id();
        assert!(pool.cancel_operation(&cancel_commit));
        let err = pool
            .commit_with_op_id(&cancel_commit)
            .expect_err("pre-cancelled commit must return Cancelled");
        assert!(matches!(err, SqliteClientError::Cancelled(_)));
        assert!(pool.in_transaction());

        let cancel_rollback = pool.next_op_id();
        assert!(pool.cancel_operation(&cancel_rollback));
        let err = pool
            .rollback_with_op_id(&cancel_rollback)
            .expect_err("pre-cancelled rollback must return Cancelled");
        assert!(matches!(err, SqliteClientError::Cancelled(_)));
        assert!(pool.in_transaction());

        pool.rollback().expect("uncancelled rollback");
        assert!(!pool.in_transaction());
        pool.close();
    }

    #[test]
    fn cancel_between_begin_op_and_step_interrupts_endless_query() {
        let pool = SqlitePool::open(SqliteClientConfig::default()).expect("open memory pool");
        let op = pool.next_op_id();
        let err = pool
            .writer
            .with_conn(op.as_ref(), |conn, _| {
                assert!(pool.cancel_operation(&op));
                let mut stmt = conn
                    .prepare(
                        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c",
                    )
                    .map_err(SqliteClientError::from_rusqlite)?;
                let mut rows = stmt.raw_query();
                while rows
                    .next()
                    .map_err(SqliteClientError::from_rusqlite)?
                    .is_some()
                {}
                Ok(())
            })
            .expect_err("mid-startup cancel must interrupt statement via progress_handler");
        assert_eq!(err.sqlstate(), Some("57014"));
        assert!(matches!(
            err,
            SqliteClientError::Operational { code: Some(9), .. }
        ));
        let after = pool
            .fetch_all("SELECT 2".to_string(), BoundParams::default())
            .expect("subsequent query after cancel must succeed");
        assert_eq!(after.rows.len(), 1);
        pool.close();
    }

    #[test]
    fn shared_in_memory_pools_share_tables_and_skip_wal() {
        let cfg = SqliteClientConfig {
            path: "file:mem_shared_test?mode=memory&cache=shared".to_string(),
            wal_mode: true,
            max_readers: 4,
            ..Default::default()
        };
        let pool_a = SqlitePool::open(cfg.clone()).expect("open shared pool A");
        let pool_b = SqlitePool::open(cfg).expect("open shared pool B");

        let mode_row = pool_a
            .fetch_all("PRAGMA journal_mode".to_string(), BoundParams::Empty)
            .expect("query journal_mode");
        assert_eq!(
            mode_row.rows,
            vec![vec![SqliteValue::Text("memory".to_string())]]
        );

        pool_a
            .execute(
                "CREATE TABLE shared_items (id INTEGER PRIMARY KEY, label TEXT)".to_string(),
                BoundParams::Empty,
            )
            .expect("create shared table on pool A");
        pool_a
            .execute(
                "INSERT INTO shared_items VALUES (1, 'from_a')".to_string(),
                BoundParams::Empty,
            )
            .expect("insert on pool A");

        let from_a_reader = pool_a
            .fetch_all(
                "SELECT id, label FROM shared_items ORDER BY id".to_string(),
                BoundParams::Empty,
            )
            .expect("read on pool A readers");
        assert_eq!(
            from_a_reader.rows,
            vec![vec![
                SqliteValue::Integer(1),
                SqliteValue::Text("from_a".to_string())
            ]]
        );

        let from_b_reader = pool_b
            .fetch_all(
                "SELECT id, label FROM shared_items ORDER BY id".to_string(),
                BoundParams::Empty,
            )
            .expect("read on pool B");
        assert_eq!(from_b_reader.rows, from_a_reader.rows);

        pool_b
            .execute(
                "INSERT INTO shared_items VALUES (2, 'from_b')".to_string(),
                BoundParams::Empty,
            )
            .expect("insert on pool B");
        let both_from_a = pool_a
            .fetch_all(
                "SELECT id, label FROM shared_items ORDER BY id".to_string(),
                BoundParams::Empty,
            )
            .expect("pool A sees pool B write");
        assert_eq!(
            both_from_a.rows,
            vec![
                vec![
                    SqliteValue::Integer(1),
                    SqliteValue::Text("from_a".to_string())
                ],
                vec![
                    SqliteValue::Integer(2),
                    SqliteValue::Text("from_b".to_string())
                ],
            ]
        );

        let hints = vec![("id".to_string(), DataType::Float64)];
        let arrow_payload = pool_b
            .select_to_arrow_with_schema(
                "SELECT id FROM shared_items WHERE 1 = 0".to_string(),
                BoundParams::Empty,
                8192,
                Some(&hints),
            )
            .expect("select_to_arrow_with_schema on shared pool");
        assert!(matches!(
            arrow_payload,
            ArrowResultPayload::Shm { row_count: 0, .. }
        ));

        pool_a.close();
        pool_b.close();

        let bare_cfg = SqliteClientConfig {
            path: "?mode=memory&cache=shared".to_string(),
            wal_mode: true,
            max_readers: 2,
            ..Default::default()
        };
        let bare_a = SqlitePool::open(bare_cfg.clone()).expect("open bare shared A");
        let bare_b = SqlitePool::open(bare_cfg).expect("open bare shared B");
        bare_a
            .execute(
                "CREATE TABLE bare_shared (v INTEGER)".to_string(),
                BoundParams::Empty,
            )
            .expect("create bare_shared");
        bare_a
            .execute(
                "INSERT INTO bare_shared VALUES (99)".to_string(),
                BoundParams::Empty,
            )
            .expect("insert bare_shared");
        let bare_rows = bare_b
            .fetch_all("SELECT v FROM bare_shared".to_string(), BoundParams::Empty)
            .expect("read bare_shared from pool B");
        assert_eq!(bare_rows.rows, vec![vec![SqliteValue::Integer(99)]]);
        bare_a.close();
        bare_b.close();
    }

    #[test]
    fn cancelled_fetch_and_run_statement_reset_cached_statement_bindings() {
        let pool = SqlitePool::open(SqliteClientConfig::default()).expect("open memory pool");
        let sql = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < COALESCE(?3, 1)) SELECT ?1 AS a, ?2 AS b, x FROM c";
        let big_params = BoundParams::Positional(vec![
            SqliteValue::Integer(111),
            SqliteValue::Integer(222),
            SqliteValue::Integer(10_000_000),
        ]);

        let op_fetch = pool.next_op_id();
        let err = pool
            .writer
            .with_conn(op_fetch.as_ref(), |conn, cache| {
                assert!(pool.cancel_operation(&op_fetch));
                fetch_all_query(conn, cache, sql, &big_params)
            })
            .expect_err("interrupted fetch_all_query must fail");
        assert!(matches!(
            err,
            SqliteClientError::Operational { code: Some(9), .. }
        ));

        let reused_fetch = pool
            .fetch_all(sql.to_string(), BoundParams::Empty)
            .expect("reused cached fetch_all_query must not leak dirty bindings");
        assert_eq!(
            reused_fetch.rows,
            vec![vec![
                SqliteValue::Null,
                SqliteValue::Null,
                SqliteValue::Integer(1),
            ]]
        );

        let op_run = pool.next_op_id();
        let err = pool
            .writer
            .with_conn(op_run.as_ref(), |conn, cache| {
                assert!(pool.cancel_operation(&op_run));
                run_statement(conn, cache, sql, &big_params, || false, None, None)
            })
            .expect_err("interrupted run_statement must fail");
        assert!(matches!(
            err,
            SqliteClientError::Operational { code: Some(9), .. }
        ));

        let reused_run = pool
            .run(sql, BoundParams::Empty)
            .expect("reused cached run_statement must not leak dirty bindings");
        assert_eq!(
            reused_run.rows,
            vec![vec![
                SqliteValue::Null,
                SqliteValue::Null,
                SqliteValue::Integer(1),
            ]]
        );

        pool.close();
    }
}
