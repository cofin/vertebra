use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pyo3::prelude::*;
use pyo3::types::PyAny;
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use vertebra_core::notify::SyncCompletionQueue;
use vertebra_db::arrow_ffi::{ArrowFfiInput, resolve_column_indices};
use vertebra_db::oracle::OracleSessionAttrs;
use vertebra_db::py_async::{TaskAwaitable, spawn_rust_db_task_with_attr};

use super::sql_facts::{
    is_ident_char, is_plsql_block, parse_returning_clause, strip_leading_sql_comments,
    validate_savepoint_identifier,
};
use super::{
    BindArgs, ORACLE_COMPLETION_DRAINER_ATTR, OutBindSpec, OutBindsPayload, PipelineOpSpec,
    WorkerPipelineStepOutcome, WorkerQueryOutcome,
};
use crate::config::OracleClientConfig;
use crate::dialer::{connect_oracledb, connect_oracledb_session};
use crate::errors::OracleError;
use crate::types::{
    OracleCellValue, OracleColumn, cell_to_oracledb_bind, decode_oracledb_row,
    out_bind_type_placeholder,
};

const ORACLE_BATCH_CHUNK_ROWS: usize = 16_384;
const ORACLE_MAX_ARROW_BATCH_ROWS: usize = 65_536;
static NEXT_WORKER_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) type BreakCallback = Arc<dyn Fn() + Send + Sync>;

/// Build an out-of-band break callback that cancels active SQL/PLSQL on `(sid, serial)` via a helper session.
pub(crate) fn spawn_cancel_sql_callback(
    cfg: Arc<OracleClientConfig>,
    sid: usize,
    serial: usize,
    fallback_socket: Option<Arc<TcpStream>>,
) -> BreakCallback {
    Arc::new(move || {
        let cfg = Arc::clone(&cfg);
        let fallback = fallback_socket.clone();
        let _ = thread::Builder::new()
            .name("vtb-ora-break".to_owned())
            .spawn(move || {
                let mut cancel_cfg = (*cfg).clone();
                cancel_cfg.cclass = None;
                cancel_cfg.connection_tag = None;
                cancel_cfg.call_timeout_ms = Some(3_000);
                let mut cancelled_server_side = false;
                if let Ok(mut helper) = connect_oracledb(&cancel_cfg) {
                    let cancel_sql = format!("ALTER SYSTEM CANCEL SQL '{sid}, {serial}'");
                    if helper.execute(&cancel_sql, &[]).is_ok() {
                        cancelled_server_side = true;
                    }
                    let _ = helper.close();
                }
                if !cancelled_server_side && let Some(ref sock) = fallback {
                    let _ = sock.shutdown(Shutdown::Both);
                }
            });
    })
}

/// Out-of-band cancellation handle shared between the caller and the worker thread.
pub struct OracleBreakHandle {
    in_flight: AtomicBool,
    cancelled: AtomicBool,
    state_lock: Mutex<()>,
    wait_lock: Mutex<()>,
    wait_cvar: Condvar,
    callback: Mutex<Option<BreakCallback>>,
}

impl Default for OracleBreakHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl OracleBreakHandle {
    /// Construct a new idle [`OracleBreakHandle`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            in_flight: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            state_lock: Mutex::new(()),
            wait_lock: Mutex::new(()),
            wait_cvar: Condvar::new(),
            callback: Mutex::new(None),
        }
    }

    /// Register an optional out-of-band break callback invoked when [`Self::break_execution`] fires.
    pub fn set_callback(&self, cb: Option<BreakCallback>) {
        let mut guard = self.callback.lock().unwrap_or_else(|e| e.into_inner());
        *guard = cb;
    }

    /// Arm the break handle before dispatching an operation to the worker thread.
    pub fn begin_operation(&self) {
        let _guard = self.state_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.cancelled.store(false, Ordering::SeqCst);
        self.in_flight.store(true, Ordering::SeqCst);
    }

    /// Disarm the break handle when an operation completes on the worker thread.
    pub fn end_operation(&self) {
        let _guard = self.state_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.in_flight.store(false, Ordering::SeqCst);
        self.cancelled.store(false, Ordering::SeqCst);
    }

    /// Trigger an out-of-band `break_execution()` if an operation is currently in flight.
    pub fn break_execution(&self) {
        {
            let _guard = self.state_lock.lock().unwrap_or_else(|e| e.into_inner());
            if !self.in_flight.load(Ordering::Acquire) {
                return;
            }
            self.cancelled.store(true, Ordering::SeqCst);
        }
        {
            let _guard = self.wait_lock.lock().unwrap_or_else(|e| e.into_inner());
            self.wait_cvar.notify_all();
        }
        let cb = self
            .callback
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(f) = cb {
            f();
        }
    }

    /// Return `true` if the active operation has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Consume any pending cancellation flag and return `Err(ORA-01013)` if set.
    pub fn check_cancelled(&self) -> Result<(), OracleError> {
        if self.cancelled.swap(false, Ordering::AcqRel) {
            return Err(OracleError::Server {
                code: 1013,
                message: "ORA-01013: user requested cancel of current operation".to_owned(),
            });
        }
        Ok(())
    }

    /// Wait up to `duration` or abort immediately with `ORA-01013` if [`Self::break_execution`] is called.
    pub fn wait_or_cancelled(&self, duration: Duration) -> Result<(), OracleError> {
        let start = Instant::now();
        let mut guard = self.wait_lock.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if self.cancelled.swap(false, Ordering::AcqRel) {
                return Err(OracleError::Server {
                    code: 1013,
                    message: "ORA-01013: user requested cancel of current operation".to_owned(),
                });
            }
            let elapsed = start.elapsed();
            if elapsed >= duration {
                return Ok(());
            }
            let remaining = duration.saturating_sub(elapsed);
            let (next_guard, _) = self
                .wait_cvar
                .wait_timeout(guard, remaining)
                .unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
        }
    }
}

#[allow(
    clippy::type_complexity,
    reason = "internal helper returns matrix of boxed Oracle dynamic bind values"
)]
fn try_build_uniform_batch_binds(
    chunk: &[BindArgs],
) -> Result<Option<Vec<Vec<Box<dyn oracledb::ToDbValue + Send + Sync>>>>, OracleError> {
    let Some(BindArgs::Positional(first_vals)) = chunk.first() else {
        return Ok(None);
    };
    let ncols = first_vals.len();
    if ncols == 0 {
        return Ok(None);
    }
    let mut raw_rows: Vec<Vec<Option<Box<dyn oracledb::ToDbValue + Send + Sync>>>> =
        Vec::with_capacity(chunk.len());
    let mut col_types: Vec<Option<&'static oracledb::DbType>> = vec![None; ncols];

    for item in chunk {
        let BindArgs::Positional(vals) = item else {
            return Ok(None);
        };
        if vals.len() != ncols {
            return Ok(None);
        }
        let mut row = Vec::with_capacity(ncols);
        for (col_idx, cell) in vals.iter().enumerate() {
            if matches!(cell, OracleCellValue::Null) {
                row.push(None);
                continue;
            }
            let bound = cell_to_oracledb_bind(cell)?;
            let dt = bound.db_type();
            if let Some(prev_dt) = col_types[col_idx] {
                if prev_dt != dt {
                    return Ok(None);
                }
            } else {
                col_types[col_idx] = Some(dt);
            }
            row.push(Some(bound));
        }
        raw_rows.push(row);
    }

    let mut bound_rows = Vec::with_capacity(raw_rows.len());
    for raw_row in raw_rows {
        let mut row = Vec::with_capacity(ncols);
        for (col_idx, maybe_val) in raw_row.into_iter().enumerate() {
            let val: Box<dyn oracledb::ToDbValue + Send + Sync> = match maybe_val {
                Some(v) => v,
                None => Box::new(col_types[col_idx].unwrap_or(oracledb::DB_TYPE_VARCHAR)),
            };
            row.push(val);
        }
        bound_rows.push(row);
    }
    Ok(Some(bound_rows))
}

pub(crate) const ORACLE_SESSIONLESS_TXID_MAX_BYTES: usize = 64;

pub(crate) fn validate_sessionless_txid(txid: &[u8]) -> Result<(), OracleError> {
    if txid.is_empty() || txid.len() > ORACLE_SESSIONLESS_TXID_MAX_BYTES {
        return Err(OracleError::Config(
            "Oracle sessionless transaction_id must contain 1..=64 bytes".to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn normalize_transaction_priority(priority: &str) -> Result<&'static str, OracleError> {
    match priority.trim().to_ascii_uppercase().as_str() {
        "DEFAULT" => Ok("DEFAULT"),
        "LOW" => Ok("LOW"),
        "MEDIUM" => Ok("MEDIUM"),
        "HIGH" => Ok("HIGH"),
        _ => Err(OracleError::Config(
            "Oracle transaction priority must be DEFAULT, LOW, MEDIUM, or HIGH".to_owned(),
        )),
    }
}

fn generate_sessionless_txid() -> Vec<u8> {
    let mut hasher = Sha256::new();
    for idx in 0..4u64 {
        let mut s = RandomState::new().build_hasher();
        s.write_u64(NEXT_WORKER_ID.fetch_add(1, Ordering::Relaxed));
        s.write_u64(idx);
        hasher.update(s.finish().to_le_bytes());
    }
    if let Ok(dur) = SystemTime::now().duration_since(UNIX_EPOCH) {
        hasher.update(dur.as_nanos().to_le_bytes());
    }
    hasher.finalize()[..16].to_vec()
}

pub(crate) enum WorkerCommand {
    Connect,
    Ping,
    Begin,
    Commit,
    Rollback,
    ResetIfDirty,
    Savepoint(String),
    RollbackToSavepoint(String),
    BeginSessionless {
        txid: Option<Vec<u8>>,
        timeout: u32,
        defer_round_trip: bool,
    },
    ResumeSessionless {
        txid: Vec<u8>,
        timeout: u32,
        defer_round_trip: bool,
    },
    SuspendSessionless,
    SetTransactionPriority(String),
    Query {
        sql: String,
        params: BindArgs,
        out_binds: OutBindSpec,
        fetch_decimals: bool,
        lowercase_column_names: bool,
        max_rows: Option<usize>,
    },
    Execute {
        sql: String,
        params: BindArgs,
        out_binds: OutBindSpec,
        fetch_decimals: bool,
        lowercase_column_names: bool,
        suspend_on_success: bool,
    },
    ExecuteMany {
        sql: String,
        params_seq: Vec<BindArgs>,
    },
    QueryArrow {
        sql: String,
        params: BindArgs,
        batch_size: usize,
        lowercase_column_names: bool,
    },
    LoadArrow {
        table_name: String,
        input: ArrowFfiInput,
        columns: Option<Vec<String>>,
        direct_path: bool,
        batch_size: usize,
    },
    PipelineBatch {
        ops: Vec<PipelineOpSpec>,
        continue_on_error: bool,
    },
    Close,
}

pub(crate) enum WorkerReply {
    Unit,
    Bytes(Vec<u8>),
    RowCount(usize),
    QueryOutcome(WorkerQueryOutcome),
    ArrowIpc {
        ipc_bytes: Vec<u8>,
        row_count: usize,
    },
    PipelineOutcomes(Vec<WorkerPipelineStepOutcome>),
}

enum ReplyChannel {
    Sync(Arc<SyncCompletionQueue<Result<WorkerReply, OracleError>>>),
    Async(oneshot::Sender<Result<WorkerReply, OracleError>>),
}

impl ReplyChannel {
    fn send(self, result: Result<WorkerReply, OracleError>) {
        match self {
            Self::Sync(queue) => queue.push(result),
            Self::Async(tx) => {
                let _ = tx.send(result);
            }
        }
    }
}

struct WorkerEnvelope {
    cmd: WorkerCommand,
    reply: ReplyChannel,
}

fn command_may_open_txn(cmd: &WorkerCommand) -> bool {
    match cmd {
        WorkerCommand::Connect
        | WorkerCommand::Ping
        | WorkerCommand::Commit
        | WorkerCommand::Rollback
        | WorkerCommand::ResetIfDirty
        | WorkerCommand::SuspendSessionless
        | WorkerCommand::SetTransactionPriority(_)
        | WorkerCommand::Close => false,
        WorkerCommand::Begin
        | WorkerCommand::BeginSessionless { .. }
        | WorkerCommand::ResumeSessionless { .. }
        | WorkerCommand::Savepoint(_)
        | WorkerCommand::RollbackToSavepoint(_)
        | WorkerCommand::Query { .. }
        | WorkerCommand::Execute { .. }
        | WorkerCommand::ExecuteMany { .. }
        | WorkerCommand::QueryArrow { .. }
        | WorkerCommand::LoadArrow { .. }
        | WorkerCommand::PipelineBatch { .. } => true,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PendingSessionless {
    Begin { txid: Vec<u8>, timeout: u32 },
    Resume { txid: Vec<u8>, timeout: u32 },
}

struct WorkerSession {
    config: Arc<OracleClientConfig>,
    conn: Option<oracledb::Connection>,
    upstream_socket: Option<Arc<TcpStream>>,
    savepoints: Vec<String>,
    in_transaction: Arc<AtomicBool>,
    may_have_open_txn: bool,
    pending_sessionless: Option<PendingSessionless>,
    pending_txn_priority: Option<String>,
    applied_txn_priority: Option<&'static str>,
    closed: Arc<AtomicBool>,
    break_handle: Arc<OracleBreakHandle>,
    pending_session_attrs: Arc<Mutex<Option<OracleSessionAttrs>>>,
    active_session_attrs: Arc<Mutex<OracleSessionAttrs>>,
    last_piggyback_frame: Arc<Mutex<Option<Vec<u8>>>>,
    #[cfg(test)]
    reset_rollbacks: usize,
}

impl Drop for WorkerSession {
    fn drop(&mut self) {
        self.break_handle.set_callback(None);
    }
}

fn is_unsupported_arrow_fetch_err(err: &oracledb::Error, mapped: &OracleError) -> bool {
    if matches!(mapped, OracleError::Server { .. }) {
        return false;
    }
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    msg.contains("DB_TYPE_")
        || lower.contains("unsupported")
        || (lower.contains("not supported") && lower.contains("type"))
        || lower.contains("fetching columns of type")
}

impl WorkerSession {
    fn discard_dead_connection_if_broken(&mut self, mapped: &OracleError) {
        if matches!(
            mapped,
            OracleError::Transport { .. }
                | OracleError::Server {
                    code: 3113 | 3114 | 3135 | 12537,
                    ..
                }
        ) {
            self.break_handle.set_callback(None);
            self.conn = None;
            self.upstream_socket = None;
            self.savepoints.clear();
            self.in_transaction.store(false, Ordering::Release);
            self.may_have_open_txn = false;
            self.pending_sessionless = None;
            self.pending_txn_priority = None;
            self.applied_txn_priority = None;
        }
    }

    fn note_autocommit(&mut self, statement_ok: bool, commit_ok: bool) {
        if statement_ok && commit_ok {
            self.may_have_open_txn = false;
        }
    }

    fn run_rollback(&mut self) -> Result<WorkerReply, OracleError> {
        if matches!(
            self.pending_sessionless,
            Some(PendingSessionless::Resume { .. })
        ) {
            let _ = self.ensure_connected_and_flush_attrs()?;
        }
        let res = self.conn.as_ref().map(|conn| conn.rollback());
        if let Some(Err(e)) = res {
            return Err(self.map_call_err(&e));
        }
        self.savepoints.clear();
        self.in_transaction.store(false, Ordering::Release);
        self.may_have_open_txn = false;
        self.pending_sessionless = None;
        Ok(WorkerReply::Unit)
    }

    fn execute_sessionless_start(
        conn: &oracledb::Connection,
        txid: &dyn oracledb::ToDbValue,
        timeout: &dyn oracledb::ToDbValue,
        is_resume: bool,
    ) -> Result<(), oracledb::Error> {
        let flag_expr = if is_resume {
            "DBMS_TRANSACTION.TRANSACTION_RESUME"
        } else {
            "DBMS_TRANSACTION.TRANSACTION_NEW"
        };
        let plsql = format!(
            "DECLARE v_gtrid VARCHAR2(128); BEGIN v_gtrid := DBMS_TRANSACTION.START_TRANSACTION(:1, DBMS_TRANSACTION.TRANSACTION_TYPE_SESSIONLESS, :2, {flag_expr}); END;"
        );
        let binds: [&dyn oracledb::ToDbValue; 2] = [txid, timeout];
        conn.execute(&plsql, &binds).map(|_| ())
    }

    fn execute_sessionless_suspend(conn: &oracledb::Connection) -> Result<(), oracledb::Error> {
        conn.execute("BEGIN DBMS_TRANSACTION.SUSPEND_TRANSACTION; END;", &[])
            .map(|_| ())
    }

    fn execute_txn_priority(
        conn: &oracledb::Connection,
        level: &str,
    ) -> Result<(), oracledb::Error> {
        let sql = format!("ALTER SESSION SET TXN_PRIORITY = {level}");
        conn.execute(&sql, &[]).map(|_| ())
    }

    fn flush_pending_txn_priority(&mut self) -> Result<(), OracleError> {
        if let Some(level) = self.pending_txn_priority.take() {
            let res = self
                .conn
                .as_ref()
                .map(|conn| Self::execute_txn_priority(conn, &level));
            if let Some(Err(e)) = res {
                return Err(self.map_call_err(&e));
            }
            if res.is_some() {
                let normalized = normalize_transaction_priority(&level)?;
                self.applied_txn_priority = (normalized != "DEFAULT").then_some(normalized);
            }
        }
        Ok(())
    }

    fn flush_pending_sessionless(&mut self) -> Result<(), OracleError> {
        if let Some(pending) = self.pending_sessionless.take() {
            let (txid, timeout, is_resume) = match pending {
                PendingSessionless::Begin { txid, timeout } => (txid, timeout, false),
                PendingSessionless::Resume { txid, timeout } => (txid, timeout, true),
            };
            let txid_bind = cell_to_oracledb_bind(&OracleCellValue::Bytes(txid))?;
            let timeout_bind = cell_to_oracledb_bind(&OracleCellValue::Int(i64::from(timeout)))?;
            let res = self.conn.as_ref().map(|conn| {
                Self::execute_sessionless_start(
                    conn,
                    txid_bind.as_ref(),
                    timeout_bind.as_ref(),
                    is_resume,
                )
            });
            if let Some(Err(e)) = res {
                return Err(self.map_call_err(&e));
            }
        }
        Ok(())
    }

    fn finish_suspend_sessionless(&mut self) -> Result<(), OracleError> {
        if self.conn.is_some() {
            let _ = self.ensure_connected_and_flush_attrs()?;
            let res = self.conn.as_ref().map(Self::execute_sessionless_suspend);
            if let Some(Err(e)) = res {
                return Err(self.map_call_err(&e));
            }
        } else {
            self.pending_sessionless = None;
        }
        self.savepoints.clear();
        self.in_transaction.store(false, Ordering::Release);
        self.may_have_open_txn = false;
        Ok(())
    }

    fn map_call_err(&mut self, err: &oracledb::Error) -> OracleError {
        let mapped = OracleError::from_oracledb(err);
        self.discard_dead_connection_if_broken(&mapped);
        if let Err(cancel_err) = self.break_handle.check_cancelled() {
            return cancel_err;
        }
        mapped
    }

    fn ensure_connected(&mut self) -> Result<&oracledb::Connection, OracleError> {
        if self.conn.is_none() {
            let dialed = connect_oracledb_session(&self.config)?;
            let fallback = dialed.upstream_socket.clone();
            if let (Ok(sid), Ok(serial)) = (dialed.conn.session_id(), dialed.conn.serial_num()) {
                let cb = spawn_cancel_sql_callback(Arc::clone(&self.config), sid, serial, fallback);
                self.break_handle.set_callback(Some(cb));
            } else if let Some(sock) = fallback {
                self.break_handle.set_callback(Some(Arc::new(move || {
                    let _ = sock.shutdown(Shutdown::Both);
                })));
            }
            self.upstream_socket = dialed.upstream_socket;
            self.conn = Some(dialed.conn);
        }
        self.conn.as_ref().ok_or_else(|| {
            OracleError::Interface("Oracle worker connection unavailable".to_owned())
        })
    }

    fn ensure_connected_and_flush_attrs(&mut self) -> Result<&oracledb::Connection, OracleError> {
        let _ = self.ensure_connected()?;
        let staged = {
            let mut guard = self
                .pending_session_attrs
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.take()
        };
        if let Some(attrs) = staged
            && (attrs.client_identifier.is_some()
                || attrs.module.is_some()
                || attrs.action.is_some()
                || attrs.ecid.is_some())
        {
            if let Some(ref conn) = self.conn {
                if let Some(ref cid) = attrs.client_identifier {
                    conn.set_client_identifier(cid)
                        .map_err(|e| OracleError::from_oracledb(&e))?;
                }
                if let Some(ref m) = attrs.module {
                    conn.set_module(m)
                        .map_err(|e| OracleError::from_oracledb(&e))?;
                }
                if let Some(ref a) = attrs.action {
                    conn.set_action(a)
                        .map_err(|e| OracleError::from_oracledb(&e))?;
                }
            }
            let frame = attrs.encode_ttc_piggyback_session_attrs();
            {
                let mut last_guard = self
                    .last_piggyback_frame
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                *last_guard = Some(frame.to_vec());
            }
            {
                let mut active_guard = self
                    .active_session_attrs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(cid) = attrs.client_identifier {
                    active_guard.client_identifier = (!cid.is_empty()).then_some(cid);
                }
                if let Some(m) = attrs.module {
                    active_guard.module = (!m.is_empty()).then_some(m);
                }
                if let Some(a) = attrs.action {
                    active_guard.action = (!a.is_empty()).then_some(a);
                }
                if let Some(e) = attrs.ecid {
                    active_guard.ecid = (!e.is_empty()).then_some(e);
                }
            }
        }
        self.flush_pending_txn_priority()?;
        self.flush_pending_sessionless()?;
        self.conn.as_ref().ok_or_else(|| {
            OracleError::Interface("Oracle worker connection unavailable".to_owned())
        })
    }

    fn handle_command(&mut self, cmd: WorkerCommand) -> Result<WorkerReply, OracleError> {
        match &cmd {
            WorkerCommand::Close => {}
            WorkerCommand::ResetIfDirty => {
                let _ = self.break_handle.check_cancelled();
            }
            _ => {
                self.break_handle.check_cancelled()?;
            }
        }
        if command_may_open_txn(&cmd) {
            self.may_have_open_txn = true;
        }
        match cmd {
            WorkerCommand::Connect => {
                let _ = self.ensure_connected_and_flush_attrs()?;
                Ok(WorkerReply::Unit)
            }
            WorkerCommand::Ping => {
                let res = {
                    let conn = self.ensure_connected_and_flush_attrs()?;
                    conn.ping()
                };
                if let Err(e) = res {
                    return Err(self.map_call_err(&e));
                }
                Ok(WorkerReply::Unit)
            }
            WorkerCommand::Begin => {
                self.in_transaction.store(true, Ordering::Release);
                Ok(WorkerReply::Unit)
            }
            WorkerCommand::Commit => {
                if matches!(
                    self.pending_sessionless,
                    Some(PendingSessionless::Resume { .. })
                ) {
                    let _ = self.ensure_connected_and_flush_attrs()?;
                }
                let res = self.conn.as_ref().map(|conn| conn.commit());
                if let Some(Err(e)) = res {
                    return Err(self.map_call_err(&e));
                }
                self.savepoints.clear();
                self.in_transaction.store(false, Ordering::Release);
                self.may_have_open_txn = false;
                self.pending_sessionless = None;
                Ok(WorkerReply::Unit)
            }
            WorkerCommand::Rollback => self.run_rollback(),
            WorkerCommand::ResetIfDirty => {
                self.pending_txn_priority = None;
                if self.in_transaction.load(Ordering::Acquire) || self.may_have_open_txn {
                    #[cfg(test)]
                    {
                        self.reset_rollbacks += 1;
                    }
                    self.run_rollback()?;
                }
                if self.applied_txn_priority.is_some() {
                    if let Some(ref conn) = self.conn
                        && let Err(e) = Self::execute_txn_priority(conn, "DEFAULT")
                    {
                        return Err(self.map_call_err(&e));
                    }
                    self.applied_txn_priority = None;
                }
                Ok(WorkerReply::Unit)
            }
            WorkerCommand::BeginSessionless {
                txid,
                timeout,
                defer_round_trip,
            } => {
                if timeout == 0 {
                    return Err(OracleError::Config(
                        "Oracle sessionless transaction timeout must be >= 1".to_owned(),
                    ));
                }
                let resolved = match txid {
                    Some(bytes) => {
                        validate_sessionless_txid(&bytes)?;
                        bytes
                    }
                    None => generate_sessionless_txid(),
                };
                if defer_round_trip {
                    self.pending_sessionless = Some(PendingSessionless::Begin {
                        txid: resolved.clone(),
                        timeout,
                    });
                    self.in_transaction.store(true, Ordering::Release);
                    self.may_have_open_txn = true;
                    return Ok(WorkerReply::Bytes(resolved));
                }
                self.pending_sessionless = None;
                let txid_bind = cell_to_oracledb_bind(&OracleCellValue::Bytes(resolved.clone()))?;
                let timeout_bind =
                    cell_to_oracledb_bind(&OracleCellValue::Int(i64::from(timeout)))?;
                let res = {
                    let conn = self.ensure_connected_and_flush_attrs()?;
                    Self::execute_sessionless_start(
                        conn,
                        txid_bind.as_ref(),
                        timeout_bind.as_ref(),
                        false,
                    )
                };
                if let Err(e) = res {
                    return Err(self.map_call_err(&e));
                }
                self.in_transaction.store(true, Ordering::Release);
                self.may_have_open_txn = true;
                Ok(WorkerReply::Bytes(resolved))
            }
            WorkerCommand::ResumeSessionless {
                txid,
                timeout,
                defer_round_trip,
            } => {
                validate_sessionless_txid(&txid)?;
                if defer_round_trip {
                    self.pending_sessionless = Some(PendingSessionless::Resume {
                        txid: txid.clone(),
                        timeout,
                    });
                    self.in_transaction.store(true, Ordering::Release);
                    self.may_have_open_txn = true;
                    return Ok(WorkerReply::Bytes(txid));
                }
                self.pending_sessionless = None;
                let txid_bind = cell_to_oracledb_bind(&OracleCellValue::Bytes(txid.clone()))?;
                let timeout_bind =
                    cell_to_oracledb_bind(&OracleCellValue::Int(i64::from(timeout)))?;
                let res = {
                    let conn = self.ensure_connected_and_flush_attrs()?;
                    Self::execute_sessionless_start(
                        conn,
                        txid_bind.as_ref(),
                        timeout_bind.as_ref(),
                        true,
                    )
                };
                if let Err(e) = res {
                    return Err(self.map_call_err(&e));
                }
                self.in_transaction.store(true, Ordering::Release);
                self.may_have_open_txn = true;
                Ok(WorkerReply::Bytes(txid))
            }
            WorkerCommand::SuspendSessionless => {
                self.finish_suspend_sessionless()?;
                Ok(WorkerReply::Unit)
            }
            WorkerCommand::SetTransactionPriority(priority) => {
                let normalized = normalize_transaction_priority(&priority)?;
                if self.conn.is_some() {
                    self.pending_txn_priority = None;
                    let res = {
                        let conn = self.ensure_connected_and_flush_attrs()?;
                        Self::execute_txn_priority(conn, normalized)
                    };
                    if let Err(e) = res {
                        return Err(self.map_call_err(&e));
                    }
                    self.applied_txn_priority = (normalized != "DEFAULT").then_some(normalized);
                } else {
                    self.pending_txn_priority = Some(normalized.to_owned());
                }
                Ok(WorkerReply::Unit)
            }
            WorkerCommand::Savepoint(name) => {
                validate_savepoint_identifier(&name)?;
                self.in_transaction.store(true, Ordering::Release);
                let stmt = format!("SAVEPOINT {name}");
                let res = {
                    let conn = self.ensure_connected_and_flush_attrs()?;
                    conn.execute(&stmt, &[])
                };
                if let Err(e) = res {
                    return Err(self.map_call_err(&e));
                }
                if !self
                    .savepoints
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case(&name))
                {
                    self.savepoints.push(name);
                }
                Ok(WorkerReply::Unit)
            }
            WorkerCommand::RollbackToSavepoint(name) => {
                validate_savepoint_identifier(&name)?;
                let stmt = format!("ROLLBACK TO SAVEPOINT {name}");
                match self.conn.as_ref().map(|conn| conn.execute(&stmt, &[])) {
                    Some(res) => {
                        if let Err(e) = res {
                            return Err(self.map_call_err(&e));
                        }
                        if let Some(pos) = self
                            .savepoints
                            .iter()
                            .position(|s| s.eq_ignore_ascii_case(&name))
                        {
                            self.savepoints.truncate(pos + 1);
                        }
                        self.in_transaction.store(true, Ordering::Release);
                        Ok(WorkerReply::Unit)
                    }
                    None => Err(OracleError::Server {
                        code: 1086,
                        message: format!(
                            "ORA-01086: savepoint '{name}' never established in this session or is invalid"
                        ),
                    }),
                }
            }
            WorkerCommand::Query {
                sql,
                params,
                out_binds,
                fetch_decimals,
                lowercase_column_names,
                max_rows,
            } => {
                let outcome = self.run_query_or_execute(
                    &sql,
                    &params,
                    &out_binds,
                    fetch_decimals,
                    lowercase_column_names,
                    max_rows,
                    true,
                    false,
                )?;
                Ok(WorkerReply::QueryOutcome(outcome))
            }
            WorkerCommand::Execute {
                sql,
                params,
                out_binds,
                fetch_decimals,
                lowercase_column_names,
                suspend_on_success,
            } => {
                let outcome = self.run_query_or_execute(
                    &sql,
                    &params,
                    &out_binds,
                    fetch_decimals,
                    lowercase_column_names,
                    None,
                    false,
                    suspend_on_success,
                )?;
                if suspend_on_success {
                    self.finish_suspend_sessionless()?;
                }
                Ok(WorkerReply::QueryOutcome(outcome))
            }
            WorkerCommand::ExecuteMany { sql, params_seq } => {
                if params_seq.is_empty() {
                    return Ok(WorkerReply::RowCount(0));
                }
                let clean = strip_leading_sql_comments(&sql);
                let can_try_batch = params_seq.len() > 1
                    && !is_plsql_block(clean)
                    && parse_returning_clause(clean).is_none();
                if can_try_batch
                    && let Some(bound_all) = try_build_uniform_batch_binds(&params_seq)?
                {
                    let auto_commit = !self.in_transaction.load(Ordering::Acquire);
                    let mut total = 0usize;
                    for chunk in bound_all.chunks(ORACLE_BATCH_CHUNK_ROWS) {
                        self.break_handle.check_cancelled()?;
                        let row_refs: Vec<Vec<&dyn oracledb::ToDbValue>> = chunk
                            .iter()
                            .map(|row| {
                                row.iter()
                                    .map(|b| &**b as &dyn oracledb::ToDbValue)
                                    .collect()
                            })
                            .collect();
                        let row_slices: Vec<&[&dyn oracledb::ToDbValue]> =
                            row_refs.iter().map(Vec::as_slice).collect();
                        let exec_res = {
                            let conn = self.ensure_connected_and_flush_attrs()?;
                            conn.execute_batch(&sql, row_slices.as_slice())
                        };
                        match exec_res {
                            Ok(res) => {
                                total = total.saturating_add(res.rows_affected() as usize);
                            }
                            Err(e) => {
                                if auto_commit {
                                    self.note_autocommit(false, false);
                                }
                                return Err(self.map_call_err(&e));
                            }
                        }
                    }
                    self.may_have_open_txn = true;
                    if auto_commit {
                        let commit_res = self.conn.as_ref().map(|conn| conn.commit());
                        match commit_res {
                            Some(Ok(())) => self.note_autocommit(true, true),
                            Some(Err(e)) => {
                                self.note_autocommit(true, false);
                                return Err(self.map_call_err(&e));
                            }
                            None => {}
                        }
                    }
                    return Ok(WorkerReply::RowCount(total));
                }

                let mut total = 0usize;
                for item_params in &params_seq {
                    let outcome = self.run_query_or_execute(
                        &sql,
                        item_params,
                        &OutBindSpec::None,
                        false,
                        self.config.enable_lowercase_column_names,
                        None,
                        false,
                        false,
                    )?;
                    total = total.saturating_add(outcome.rowcount);
                }
                self.may_have_open_txn = true;
                Ok(WorkerReply::RowCount(total))
            }
            WorkerCommand::LoadArrow {
                table_name,
                input,
                columns,
                direct_path,
                batch_size,
            } => {
                crate::arrow::validate_oracle_table_name(&table_name)?;
                if let Some(ref cols) = columns {
                    for col in cols {
                        crate::arrow::validate_oracle_column_name(col)?;
                    }
                }
                let schema = input.schema();
                let (col_names, col_indices) = resolve_column_indices(&schema, columns.as_deref())
                    .map_err(OracleError::Interface)?;
                let insert_sql =
                    crate::arrow::build_oracle_insert_sql(&table_name, &col_names, direct_path)?;
                let chunk_rows = batch_size.clamp(1, ORACLE_MAX_ARROW_BATCH_ROWS);
                let auto_commit = !self.in_transaction.load(Ordering::Acquire);
                let mut total = 0usize;
                let mut executed_any = false;

                for batch_res in input {
                    self.break_handle.check_cancelled()?;
                    let batch = batch_res
                        .map_err(|e| OracleError::data_error(format!("Arrow stream error: {e}")))?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let prepared = crate::arrow::prepare_batch_for_oracledb(&batch, &col_indices)?;
                    let num_rows = prepared.num_rows();
                    let mut offset = 0usize;
                    while offset < num_rows {
                        self.break_handle.check_cancelled()?;
                        let len = (num_rows - offset).min(chunk_rows);
                        let sub_batch = if offset == 0 && len == num_rows {
                            prepared.clone()
                        } else {
                            prepared.slice(offset, len)
                        };
                        let exec_res = {
                            let conn = self.ensure_connected_and_flush_attrs()?;
                            conn.execute_batch(&insert_sql, sub_batch)
                        };
                        match exec_res {
                            Ok(res) => {
                                executed_any = true;
                                total = total.saturating_add(res.rows_affected() as usize);
                            }
                            Err(e) => {
                                if auto_commit {
                                    self.note_autocommit(false, false);
                                }
                                return Err(self.map_call_err(&e));
                            }
                        }
                        offset += len;
                    }
                }

                if executed_any {
                    self.may_have_open_txn = true;
                    if auto_commit {
                        let commit_res = self.conn.as_ref().map(|conn| conn.commit());
                        match commit_res {
                            Some(Ok(())) => self.note_autocommit(true, true),
                            Some(Err(e)) => {
                                self.note_autocommit(true, false);
                                return Err(self.map_call_err(&e));
                            }
                            None => {}
                        }
                    }
                }
                Ok(WorkerReply::RowCount(total))
            }
            WorkerCommand::QueryArrow {
                sql,
                params,
                batch_size,
                lowercase_column_names,
            } => {
                let arrow_attempt = {
                    let break_clone = Arc::clone(&self.break_handle);
                    let res = {
                        let conn = self.ensure_connected_and_flush_attrs()?;
                        match &params {
                            BindArgs::Positional(vals) => {
                                let mut boxed = Vec::with_capacity(vals.len());
                                for v in vals {
                                    boxed.push(cell_to_oracledb_bind(v)?);
                                }
                                let refs: Vec<&dyn oracledb::ToDbValue> = boxed
                                    .iter()
                                    .map(|b| &**b as &dyn oracledb::ToDbValue)
                                    .collect();
                                let rows_slice = [refs.as_slice()];
                                Some(conn.query_arrow(&sql, rows_slice.as_slice()))
                            }
                            BindArgs::Named(pairs) if pairs.is_empty() => {
                                let empty_row: [&dyn oracledb::ToDbValue; 0] = [];
                                let rows_slice = [empty_row.as_slice()];
                                Some(conn.query_arrow(&sql, rows_slice.as_slice()))
                            }
                            BindArgs::Named(_) => None,
                        }
                    };
                    match res {
                        Some(Ok(batch)) => {
                            break_clone.check_cancelled()?;
                            let (ipc_bytes, row_count) =
                                crate::arrow::oracledb_batch_to_arrow_ipc_chunked(
                                    &batch,
                                    lowercase_column_names,
                                    batch_size,
                                )?;
                            Ok(Some((ipc_bytes, row_count)))
                        }
                        Some(Err(err)) => {
                            let mapped = OracleError::from_oracledb(&err);
                            if is_unsupported_arrow_fetch_err(&err, &mapped) {
                                break_clone.check_cancelled()?;
                                Ok(None)
                            } else {
                                self.discard_dead_connection_if_broken(&mapped);
                                break_clone.check_cancelled()?;
                                Err(mapped)
                            }
                        }
                        None => Ok(None),
                    }
                }?;

                if let Some((ipc_bytes, row_count)) = arrow_attempt {
                    return Ok(WorkerReply::ArrowIpc {
                        ipc_bytes,
                        row_count,
                    });
                }

                let outcome = self.run_query_or_execute(
                    &sql,
                    &params,
                    &OutBindSpec::None,
                    false,
                    lowercase_column_names,
                    None,
                    true,
                    false,
                )?;
                let (ipc_bytes, row_count) = crate::arrow::rows_to_arrow_ipc_chunked(
                    &outcome.columns,
                    &outcome.rows,
                    lowercase_column_names,
                    batch_size,
                )?;
                self.may_have_open_txn = true;
                Ok(WorkerReply::ArrowIpc {
                    ipc_bytes,
                    row_count,
                })
            }
            WorkerCommand::PipelineBatch {
                ops,
                continue_on_error,
            } => {
                let mut outcomes = Vec::with_capacity(ops.len());
                let mut aborted = false;
                for op in ops {
                    if aborted && !continue_on_error {
                        outcomes.push(WorkerPipelineStepOutcome::Skipped);
                        continue;
                    }
                    let clean = strip_leading_sql_comments(&op.sql).trim();
                    let upper = clean.to_ascii_uppercase();
                    let is_query = op.returns_rows.unwrap_or_else(|| {
                        upper.starts_with("SELECT") || upper.starts_with("WITH")
                    });
                    match self.run_query_or_execute(
                        &op.sql,
                        &op.params,
                        &OutBindSpec::None,
                        op.fetch_decimals,
                        op.lowercase_column_names,
                        None,
                        is_query,
                        false,
                    ) {
                        Ok(outcome) => outcomes.push(WorkerPipelineStepOutcome::Completed(outcome)),
                        Err(err) => {
                            outcomes.push(WorkerPipelineStepOutcome::Error(err));
                            aborted = true;
                        }
                    }
                }
                self.may_have_open_txn = true;
                Ok(WorkerReply::PipelineOutcomes(outcomes))
            }
            WorkerCommand::Close => {
                self.break_handle.set_callback(None);
                self.upstream_socket = None;
                if let Some(mut conn) = self.conn.take() {
                    let _ = conn.close();
                }
                self.savepoints.clear();
                self.in_transaction.store(false, Ordering::Release);
                self.may_have_open_txn = false;
                self.pending_sessionless = None;
                self.pending_txn_priority = None;
                self.applied_txn_priority = None;
                self.closed.store(true, Ordering::Release);
                Ok(WorkerReply::Unit)
            }
        }
    }

    fn run_query_or_execute(
        &mut self,
        sql: &str,
        params: &BindArgs,
        out_binds: &OutBindSpec,
        fetch_decimals: bool,
        lowercase_column_names: bool,
        max_rows: Option<usize>,
        is_query: bool,
        suspend_on_success: bool,
    ) -> Result<WorkerQueryOutcome, OracleError> {
        self.may_have_open_txn = true;
        let auto_commit = !suspend_on_success && !self.in_transaction.load(Ordering::Acquire);
        let break_handle = Arc::clone(&self.break_handle);
        let clean = strip_leading_sql_comments(sql);
        let starts_select = clean
            .get(..6)
            .is_some_and(|p| p.eq_ignore_ascii_case("SELECT"))
            && !clean.as_bytes().get(6).is_some_and(|&b| is_ident_char(b));
        let starts_with = clean
            .get(..4)
            .is_some_and(|p| p.eq_ignore_ascii_case("WITH"))
            && !clean.as_bytes().get(4).is_some_and(|&b| is_ident_char(b));
        let is_select =
            matches!(out_binds, OutBindSpec::None) && (is_query || starts_select || starts_with);
        if is_select && parse_returning_clause(clean).is_none() {
            let query_outcome: Result<(Vec<OracleColumn>, Vec<Vec<OracleCellValue>>), OracleError> = {
                let conn = self.ensure_connected_and_flush_attrs()?;
                let cursor_res = match params {
                    BindArgs::Positional(vals) => {
                        let mut boxed = Vec::with_capacity(vals.len());
                        for v in vals {
                            boxed.push(cell_to_oracledb_bind(v)?);
                        }
                        let refs: Vec<&dyn oracledb::ToDbValue> = boxed
                            .iter()
                            .map(|b| &**b as &dyn oracledb::ToDbValue)
                            .collect();
                        conn.query(sql, &refs)
                    }
                    BindArgs::Named(pairs) => {
                        let mut boxed = Vec::with_capacity(pairs.len());
                        for (k, v) in pairs {
                            boxed.push((k.as_str(), cell_to_oracledb_bind(v)?));
                        }
                        let refs: Vec<(&str, &dyn oracledb::ToDbValue)> = boxed
                            .iter()
                            .map(|(k, b)| (*k, &**b as &dyn oracledb::ToDbValue))
                            .collect();
                        conn.query_named(sql, &refs)
                    }
                };
                match cursor_res {
                    Err(e) => Err(OracleError::from_oracledb(&e)),
                    Ok(cursor) => {
                        let columns: Vec<OracleColumn> = cursor
                            .columns()
                            .iter()
                            .map(|m| OracleColumn::from_metadata(m, lowercase_column_names))
                            .collect();
                        let mut rows = Vec::new();
                        let mut fetch_err: Option<OracleError> = None;
                        for row_res in cursor {
                            if let Err(ce) = break_handle.check_cancelled() {
                                fetch_err = Some(ce);
                                break;
                            }
                            match row_res {
                                Err(e) => {
                                    fetch_err = Some(OracleError::from_oracledb(&e));
                                    break;
                                }
                                Ok(mut r) => {
                                    rows.push(decode_oracledb_row(&mut r, &columns)?);
                                    if let Some(lim) = max_rows
                                        && rows.len() >= lim
                                    {
                                        break;
                                    }
                                }
                            }
                        }
                        match fetch_err {
                            Some(err) => Err(err),
                            None => Ok((columns, rows)),
                        }
                    }
                }
            };
            match query_outcome {
                Ok((columns, rows)) => {
                    let rowcount = rows.len();
                    return Ok(WorkerQueryOutcome {
                        columns,
                        rows,
                        rowcount,
                        out_binds: OutBindsPayload::None,
                        lastrowid: None,
                        fetch_decimals,
                    });
                }
                Err(mapped) => {
                    self.discard_dead_connection_if_broken(&mapped);
                    self.break_handle.check_cancelled()?;
                    return Err(mapped);
                }
            }
        }

        let returning = parse_returning_clause(clean);
        let (exec_attempt, autocommit_ok) = {
            let conn = self.ensure_connected_and_flush_attrs()?;
            let res = match params {
                BindArgs::Positional(vals) => {
                    let mut boxed = Vec::with_capacity(vals.len());
                    for v in vals {
                        boxed.push(cell_to_oracledb_bind(v)?);
                    }
                    if let OutBindSpec::Positional(hints) = out_binds {
                        for h in hints {
                            boxed.push(out_bind_type_placeholder(h));
                        }
                    } else if let Some(ref ret) = returning {
                        for _ in &ret.out_vars {
                            boxed.push(out_bind_type_placeholder("VARCHAR2"));
                        }
                    }
                    let refs: Vec<&dyn oracledb::ToDbValue> = boxed
                        .iter()
                        .map(|b| &**b as &dyn oracledb::ToDbValue)
                        .collect();
                    conn.execute(sql, &refs)
                }
                BindArgs::Named(pairs) => {
                    let mut boxed: Vec<(String, Box<dyn oracledb::ToDbValue + Send + Sync>)> =
                        Vec::with_capacity(pairs.len());
                    for (k, v) in pairs {
                        boxed.push((k.clone(), cell_to_oracledb_bind(v)?));
                    }
                    if let OutBindSpec::Named(out_pairs) = out_binds {
                        for (k, h) in out_pairs {
                            let clean_k = k.strip_prefix(':').unwrap_or(k).to_owned();
                            if !boxed
                                .iter()
                                .any(|(ek, _)| ek.eq_ignore_ascii_case(&clean_k))
                            {
                                boxed.push((clean_k, out_bind_type_placeholder(h)));
                            }
                        }
                    } else if let Some(ref ret) = returning {
                        for var_name in &ret.out_vars {
                            if !boxed.iter().any(|(k, _)| k.eq_ignore_ascii_case(var_name)) {
                                boxed.push((
                                    var_name.clone(),
                                    out_bind_type_placeholder("VARCHAR2"),
                                ));
                            }
                        }
                    }
                    let refs: Vec<(&str, &dyn oracledb::ToDbValue)> = boxed
                        .iter()
                        .map(|(k, b)| (k.as_str(), &**b as &dyn oracledb::ToDbValue))
                        .collect();
                    conn.execute_named(sql, &refs)
                }
            };
            let commit_ok = if res.is_ok() && auto_commit {
                conn.commit().is_ok()
            } else {
                false
            };
            (res, commit_ok)
        };
        if auto_commit {
            self.note_autocommit(exec_attempt.is_ok(), autocommit_ok);
        }
        let mut exec_res = match exec_attempt {
            Ok(r) => r,
            Err(e) => return Err(self.map_call_err(&e)),
        };
        break_handle.check_cancelled()?;

        let rowcount = if is_plsql_block(sql) {
            0
        } else {
            exec_res.rows_affected() as usize
        };
        let mut columns = Vec::new();
        let mut rows = Vec::new();
        let mut out_payload = OutBindsPayload::None;

        let returned_rows = exec_res.returned_data();
        if !returned_rows.is_empty() {
            for (ridx, mut r) in returned_rows.into_iter().enumerate() {
                if ridx == 0 {
                    columns = r
                        .columns()
                        .iter()
                        .enumerate()
                        .map(|(i, m)| {
                            let mut col = OracleColumn::from_metadata(m, lowercase_column_names);
                            if let Some(ref ret) = returning
                                && let Some(ret_col) = ret.columns.get(i)
                            {
                                col.name = if lowercase_column_names {
                                    ret_col.to_ascii_lowercase()
                                } else {
                                    ret_col.to_ascii_uppercase()
                                };
                            }
                            col
                        })
                        .collect();
                }
                rows.push(decode_oracledb_row(&mut r, &columns)?);
            }
            if let Some(first_row) = rows.first() {
                if let OutBindSpec::Named(out_pairs) = out_binds {
                    let pairs = out_pairs
                        .iter()
                        .enumerate()
                        .map(|(idx, (k, _))| {
                            (
                                k.strip_prefix(':').unwrap_or(k).to_owned(),
                                first_row.get(idx).cloned().unwrap_or(OracleCellValue::Null),
                            )
                        })
                        .collect();
                    out_payload = OutBindsPayload::Named(pairs);
                } else if let Some(ref ret) = returning
                    && ret.out_vars.iter().any(|v| v.parse::<usize>().is_err())
                {
                    let pairs = ret
                        .out_vars
                        .iter()
                        .cloned()
                        .zip(first_row.iter().cloned())
                        .collect();
                    out_payload = OutBindsPayload::Named(pairs);
                } else {
                    out_payload = OutBindsPayload::Positional(first_row.clone());
                }
            }
        } else {
            let mut out_row = exec_res.out_bind_data();
            if !out_row.columns().is_empty() {
                let raw_names: Vec<String> = out_row
                    .columns()
                    .iter()
                    .map(|m| m.name().to_owned())
                    .collect();
                let out_cols: Vec<OracleColumn> = out_row
                    .columns()
                    .iter()
                    .map(|m| OracleColumn::from_metadata(m, lowercase_column_names))
                    .collect();
                let decoded = decode_oracledb_row(&mut out_row, &out_cols)?;
                out_payload = build_out_binds_payload(out_binds, raw_names, decoded);
            } else if let OutBindSpec::Named(out_pairs) = out_binds
                && !out_pairs.is_empty()
            {
                out_payload = build_out_binds_payload(out_binds, Vec::new(), Vec::new());
            }
        }

        Ok(WorkerQueryOutcome {
            columns,
            rows,
            rowcount,
            out_binds: out_payload,
            lastrowid: None,
            fetch_decimals,
        })
    }
}

fn build_out_binds_payload(
    out_binds: &OutBindSpec,
    raw_names: Vec<String>,
    decoded: Vec<OracleCellValue>,
) -> OutBindsPayload {
    match out_binds {
        OutBindSpec::Named(out_pairs) => {
            if out_pairs.is_empty() && !raw_names.is_empty() {
                let named = raw_names
                    .into_iter()
                    .map(|n| n.strip_prefix(':').unwrap_or(&n).to_ascii_lowercase())
                    .zip(decoded)
                    .collect();
                return OutBindsPayload::Named(named);
            }
            let mut remaining: Vec<(String, OracleCellValue)> =
                raw_names.into_iter().zip(decoded).collect();
            let mut named = Vec::with_capacity(out_pairs.len());
            for (k, _) in out_pairs {
                let clean = k.strip_prefix(':').unwrap_or(k).to_owned();
                let matched_val = remaining
                    .iter()
                    .position(|(meta_name, _)| {
                        meta_name
                            .strip_prefix(':')
                            .unwrap_or(meta_name)
                            .eq_ignore_ascii_case(&clean)
                    })
                    .map(|idx| remaining.remove(idx).1)
                    .unwrap_or(OracleCellValue::Null);
                named.push((clean, matched_val));
            }
            OutBindsPayload::Named(named)
        }
        OutBindSpec::Positional(_) => OutBindsPayload::Positional(decoded),
        OutBindSpec::None => {
            if raw_names.iter().any(|n| n.parse::<usize>().is_err()) {
                let named = raw_names
                    .into_iter()
                    .map(|n| n.to_ascii_lowercase())
                    .zip(decoded)
                    .collect();
                OutBindsPayload::Named(named)
            } else {
                OutBindsPayload::Positional(decoded)
            }
        }
    }
}

struct CancelOnDrop {
    break_handle: Arc<OracleBreakHandle>,
    armed: bool,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.break_handle.break_execution();
        }
    }
}

/// Handle to one `oracledb::Connection` session shared between synchronous callers, which run commands
/// on their own thread, and a dedicated `"vtb-ora-worker"` OS thread that serves asynchronous callers.
pub struct OracleWorkerHandle {
    id: u64,
    config: Arc<OracleClientConfig>,
    session: Arc<Mutex<WorkerSession>>,
    sender: Mutex<Option<mpsc::Sender<WorkerEnvelope>>>,
    join_handle: Mutex<Option<JoinHandle<()>>>,
    break_handle: Arc<OracleBreakHandle>,
    closed: Arc<AtomicBool>,
    in_transaction: Arc<AtomicBool>,
    created_at: Instant,
    last_used_at: Mutex<Instant>,
    last_health_check_at: Mutex<Instant>,
    purity: Mutex<String>,
    connection_tag: Mutex<Option<String>>,
    tag_matched: AtomicBool,
    was_created: AtomicBool,
    requested_tag: Mutex<Option<String>>,
    pending_session_attrs: Arc<Mutex<Option<OracleSessionAttrs>>>,
    active_session_attrs: Arc<Mutex<OracleSessionAttrs>>,
    last_piggyback_frame: Arc<Mutex<Option<Vec<u8>>>>,
}

impl OracleWorkerHandle {
    /// Spawn a dedicated worker thread for `config` without opening a socket at construction time.
    pub fn spawn(config: OracleClientConfig) -> Result<Self, OracleError> {
        let id = NEXT_WORKER_ID.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let initial_pending = if config.client_identifier.is_some()
            || config.module.is_some()
            || config.action.is_some()
            || config.ecid.is_some()
        {
            Some(OracleSessionAttrs {
                client_identifier: config.client_identifier.clone(),
                module: config.module.clone(),
                action: config.action.clone(),
                ecid: config.ecid.clone(),
            })
        } else {
            None
        };
        let initial_purity = config.purity.as_str().to_owned();
        let initial_tag = config.connection_tag.clone();
        let cfg = Arc::new(config);
        let break_handle = Arc::new(OracleBreakHandle::new());
        let closed = Arc::new(AtomicBool::new(false));
        let in_transaction = Arc::new(AtomicBool::new(false));
        let pending_session_attrs = Arc::new(Mutex::new(initial_pending));
        let active_session_attrs = Arc::new(Mutex::new(OracleSessionAttrs::default()));
        let last_piggyback_frame = Arc::new(Mutex::new(None));
        let (tx, rx) = mpsc::channel::<WorkerEnvelope>();

        let cfg_clone = Arc::clone(&cfg);
        let break_clone = Arc::clone(&break_handle);
        let closed_clone = Arc::clone(&closed);
        let in_tx_clone = Arc::clone(&in_transaction);
        let pending_clone = Arc::clone(&pending_session_attrs);
        let active_clone = Arc::clone(&active_session_attrs);
        let last_frame_clone = Arc::clone(&last_piggyback_frame);

        let session = Arc::new(Mutex::new(WorkerSession {
            config: cfg_clone,
            conn: None,
            upstream_socket: None,
            savepoints: Vec::new(),
            in_transaction: in_tx_clone,
            may_have_open_txn: false,
            pending_sessionless: None,
            pending_txn_priority: None,
            applied_txn_priority: None,
            closed: closed_clone,
            break_handle: break_clone,
            pending_session_attrs: pending_clone,
            active_session_attrs: active_clone,
            last_piggyback_frame: last_frame_clone,
            #[cfg(test)]
            reset_rollbacks: 0,
        }));
        let worker_session = Arc::clone(&session);
        let worker_break = Arc::clone(&break_handle);

        let join_handle = thread::Builder::new()
            .name("vtb-ora-worker".to_owned())
            .spawn(move || {
                while let Ok(envelope) = rx.recv() {
                    let is_close = matches!(envelope.cmd, WorkerCommand::Close);
                    let outcome = worker_session
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .handle_command(envelope.cmd);
                    worker_break.end_operation();
                    envelope.reply.send(outcome);
                    if is_close {
                        break;
                    }
                }
            })
            .map_err(|e| {
                OracleError::Interface(format!("failed to spawn Oracle worker thread: {e}"))
            })?;

        Ok(Self {
            id,
            config: cfg,
            session,
            sender: Mutex::new(Some(tx)),
            join_handle: Mutex::new(Some(join_handle)),
            break_handle,
            closed,
            in_transaction,
            created_at: now,
            last_used_at: Mutex::new(now),
            last_health_check_at: Mutex::new(now),
            purity: Mutex::new(initial_purity),
            connection_tag: Mutex::new(initial_tag),
            tag_matched: AtomicBool::new(false),
            was_created: AtomicBool::new(true),
            requested_tag: Mutex::new(None),
            pending_session_attrs,
            active_session_attrs,
            last_piggyback_frame,
        })
    }

    /// Return the unique numeric ID of this worker handle.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Return the timestamp when this worker session was created.
    #[must_use]
    pub fn created_at(&self) -> Instant {
        self.created_at
    }

    /// Return the timestamp when this worker session was last returned to or checked out from a pool.
    #[must_use]
    pub fn last_used_at(&self) -> Instant {
        *self.last_used_at.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Update the `last_used_at` timestamp to `Instant::now()`.
    pub fn touch_last_used(&self) {
        let mut guard = self.last_used_at.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Instant::now();
    }

    /// Return the timestamp when this worker session last passed a health check.
    #[must_use]
    pub fn last_health_check_at(&self) -> Instant {
        *self
            .last_health_check_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Update the `last_health_check_at` timestamp to `Instant::now()`.
    pub fn touch_health_check(&self) {
        let mut guard = self
            .last_health_check_at
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Instant::now();
    }

    /// Return the DRCP connection class (`cclass`) if configured.
    #[must_use]
    pub fn cclass(&self) -> Option<String> {
        self.config.cclass.clone()
    }

    /// Return the active DRCP purity (`"SELF"` or `"NEW"`).
    #[must_use]
    pub fn purity(&self) -> String {
        self.purity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Set the active DRCP purity (`"SELF"` or `"NEW"`).
    pub fn set_purity(&self, purity: String) {
        let mut guard = self.purity.lock().unwrap_or_else(|e| e.into_inner());
        *guard = purity;
    }

    /// Return the current DRCP connection tag.
    #[must_use]
    pub fn connection_tag(&self) -> Option<String> {
        self.connection_tag
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Update the DRCP connection tag.
    pub fn set_connection_tag(&self, tag: Option<String>) {
        let mut guard = self
            .connection_tag
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = tag;
    }

    /// Return `true` if the most recent pool checkout matched the requested `connection_tag`.
    #[must_use]
    pub fn tag_matched(&self) -> bool {
        self.tag_matched.load(Ordering::Acquire)
    }

    /// Set whether the most recent pool checkout matched the requested `connection_tag`.
    pub fn set_tag_matched(&self, matched: bool) {
        self.tag_matched.store(matched, Ordering::Release);
    }

    /// Return `true` if this worker session was newly created on the most recent pool checkout.
    #[must_use]
    pub fn was_created(&self) -> bool {
        self.was_created.load(Ordering::Acquire)
    }

    /// Record whether this worker session was newly created on the most recent pool checkout.
    pub fn set_was_created(&self, created: bool) {
        self.was_created.store(created, Ordering::Release);
    }

    /// Return the connection tag requested on the most recent pool checkout.
    #[must_use]
    pub fn requested_tag(&self) -> Option<String> {
        self.requested_tag
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Record the connection tag requested on the most recent pool checkout.
    pub fn set_requested_tag(&self, tag: Option<String>) {
        let mut guard = self.requested_tag.lock().unwrap_or_else(|e| e.into_inner());
        *guard = tag;
    }

    /// Clear prior session tag and active session attributes when checked out with `purity="NEW"`.
    pub fn reset_for_new_purity(&self) {
        self.set_connection_tag(None);
        self.set_tag_matched(false);
        let had_active = {
            let active = self
                .active_session_attrs
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            active.clone()
        };
        {
            let mut pending = self
                .pending_session_attrs
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *pending = Some(OracleSessionAttrs {
                client_identifier: had_active.client_identifier.map(|_| String::new()),
                module: had_active.module.map(|_| String::new()),
                action: had_active.action.map(|_| String::new()),
                ecid: had_active.ecid.map(|_| String::new()),
            });
        }
        {
            let mut active = self
                .active_session_attrs
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *active = OracleSessionAttrs::default();
        }
        {
            let mut frame = self
                .last_piggyback_frame
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *frame = None;
        }
    }

    /// Stage resets for any session attributes changed during an untagged pool lease back to pool defaults.
    pub fn reset_untagged_session_attrs(&self) {
        let active = self
            .active_session_attrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let pending = self
            .pending_session_attrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();

        let eff_cid = pending
            .as_ref()
            .and_then(|p| p.client_identifier.as_ref())
            .or(active.client_identifier.as_ref());
        let eff_mod = pending
            .as_ref()
            .and_then(|p| p.module.as_ref())
            .or(active.module.as_ref());
        let eff_act = pending
            .as_ref()
            .and_then(|p| p.action.as_ref())
            .or(active.action.as_ref());
        let eff_ecid = pending
            .as_ref()
            .and_then(|p| p.ecid.as_ref())
            .or(active.ecid.as_ref());

        let reset_cid = (eff_cid != self.config.client_identifier.as_ref())
            .then(|| self.config.client_identifier.clone().unwrap_or_default());
        let reset_mod = (eff_mod != self.config.module.as_ref())
            .then(|| self.config.module.clone().unwrap_or_default());
        let reset_act = (eff_act != self.config.action.as_ref())
            .then(|| self.config.action.clone().unwrap_or_default());
        let reset_ecid = (eff_ecid != self.config.ecid.as_ref())
            .then(|| self.config.ecid.clone().unwrap_or_default());

        if reset_cid.is_some() || reset_mod.is_some() || reset_act.is_some() || reset_ecid.is_some()
        {
            let mut guard = self
                .pending_session_attrs
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *guard = Some(OracleSessionAttrs {
                client_identifier: reset_cid,
                module: reset_mod,
                action: reset_act,
                ecid: reset_ecid,
            });
        }
    }

    /// Stage end-to-end tracing and session attributes in memory to be flushed on the next statement.
    pub fn stage_session_attrs(
        &self,
        client_identifier: Option<String>,
        module: Option<String>,
        action: Option<String>,
        ecid: Option<String>,
    ) {
        if client_identifier.is_none() && module.is_none() && action.is_none() && ecid.is_none() {
            return;
        }
        let mut guard = self
            .pending_session_attrs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = guard.get_or_insert_with(OracleSessionAttrs::default);
        if let Some(cid) = client_identifier {
            entry.client_identifier = Some(cid);
        }
        if let Some(m) = module {
            entry.module = Some(m);
        }
        if let Some(a) = action {
            entry.action = Some(a);
        }
        if let Some(e) = ecid {
            entry.ecid = Some(e);
        }
    }

    /// Return a snapshot of any staged `OracleSessionAttrs` awaiting flush.
    #[must_use]
    pub fn pending_session_attrs(&self) -> Option<OracleSessionAttrs> {
        self.pending_session_attrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Return a snapshot of the currently active `OracleSessionAttrs` on the session.
    #[must_use]
    pub fn active_session_attrs(&self) -> OracleSessionAttrs {
        self.active_session_attrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Return the raw bytes of the most recently flushed `[0x11, 0x6e, count, ...]` TTC piggyback frame.
    #[must_use]
    pub fn last_piggyback_frame(&self) -> Option<Vec<u8>> {
        self.last_piggyback_frame
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Return a reference to the validated [`OracleClientConfig`].
    #[must_use]
    pub fn config(&self) -> &OracleClientConfig {
        &self.config
    }

    /// Return a shared [`Arc<OracleClientConfig>`] for this worker session.
    #[must_use]
    pub fn config_arc(&self) -> Arc<OracleClientConfig> {
        Arc::clone(&self.config)
    }

    /// Return a shared reference to the out-of-band [`OracleBreakHandle`].
    #[must_use]
    pub fn break_handle(&self) -> &Arc<OracleBreakHandle> {
        &self.break_handle
    }

    /// Return `true` if this client has been closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return `true` if a transaction is currently open on this client.
    #[must_use]
    pub fn is_in_transaction(&self) -> bool {
        self.in_transaction.load(Ordering::Acquire)
    }

    /// Trigger an out-of-band `break_execution()` on any in-flight command.
    pub fn cancel(&self) {
        if !self.is_closed() {
            self.break_handle.break_execution();
        }
    }

    pub(super) fn ensure_open(&self) -> Result<(), OracleError> {
        if self.is_closed() {
            return Err(OracleError::Interface("Oracle client is closed".to_owned()));
        }
        Ok(())
    }

    pub(crate) fn dispatch_sync(&self, cmd: WorkerCommand) -> Result<WorkerReply, OracleError> {
        let is_close = matches!(cmd, WorkerCommand::Close);
        if !is_close {
            self.ensure_open()?;
        }
        let tx = {
            let mut guard = self.sender.lock().unwrap_or_else(|e| e.into_inner());
            if is_close {
                self.closed.store(true, Ordering::Release);
                self.in_transaction.store(false, Ordering::Release);
                guard.take()
            } else {
                guard.clone()
            }
        };
        let Some(sender) = tx else {
            if is_close {
                self.break_handle.end_operation();
                return Ok(WorkerReply::Unit);
            }
            return Err(OracleError::Interface("Oracle client is closed".to_owned()));
        };

        if !is_close {
            drop(sender);
            self.break_handle.begin_operation();
            let outcome = self
                .session
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .handle_command(cmd);
            self.break_handle.end_operation();
            return outcome;
        }

        let queue = Arc::new(SyncCompletionQueue::new());
        self.break_handle.begin_operation();
        if sender
            .send(WorkerEnvelope {
                cmd,
                reply: ReplyChannel::Sync(Arc::clone(&queue)),
            })
            .is_err()
        {
            self.break_handle.end_operation();
            return Err(OracleError::Interface(
                "Oracle worker thread terminated".to_owned(),
            ));
        }
        let outcome = queue.pop_blocking();
        self.break_handle.end_operation();
        outcome
    }

    pub(crate) fn dispatch_async<M>(
        &self,
        py: Python<'_>,
        cmd: WorkerCommand,
        map_ok: M,
    ) -> PyResult<TaskAwaitable>
    where
        M: FnOnce(Python<'_>, WorkerReply) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let is_close = matches!(cmd, WorkerCommand::Close);
        if !is_close && let Err(err) = self.ensure_open() {
            return Err(err.to_py_err(py));
        }

        let tx_opt = {
            let mut guard = self.sender.lock().unwrap_or_else(|e| e.into_inner());
            if is_close {
                self.closed.store(true, Ordering::Release);
                self.in_transaction.store(false, Ordering::Release);
                guard.take()
            } else {
                guard.clone()
            }
        };

        let Some(sender) = tx_opt else {
            if is_close {
                return spawn_rust_db_task_with_attr(
                    py,
                    async { Ok::<WorkerReply, OracleError>(WorkerReply::Unit) },
                    map_ok,
                    |py, err| err.to_py_err(py),
                    ORACLE_COMPLETION_DRAINER_ATTR,
                );
            }
            return Err(OracleError::Interface("Oracle client is closed".to_owned()).to_py_err(py));
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        self.break_handle.begin_operation();
        if sender
            .send(WorkerEnvelope {
                cmd,
                reply: ReplyChannel::Async(reply_tx),
            })
            .is_err()
        {
            self.break_handle.end_operation();
            return Err(
                OracleError::Interface("Oracle worker thread terminated".to_owned()).to_py_err(py),
            );
        }

        let break_for_drop = Arc::clone(&self.break_handle);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let mut cancel_guard = CancelOnDrop {
                    break_handle: break_for_drop,
                    armed: true,
                };
                let res = match reply_rx.await {
                    Ok(outcome) => outcome,
                    Err(_) => Err(OracleError::Interface(
                        "Oracle worker channel closed before reply".to_owned(),
                    )),
                };
                cancel_guard.armed = false;
                res
            },
            map_ok,
            |py, err| err.to_py_err(py),
            ORACLE_COMPLETION_DRAINER_ATTR,
        )
    }

    pub(crate) async fn dispatch_async_raw(
        &self,
        cmd: WorkerCommand,
    ) -> Result<WorkerReply, OracleError> {
        let is_close = matches!(cmd, WorkerCommand::Close);
        if !is_close {
            self.ensure_open()?;
        }

        let tx_opt = {
            let mut guard = self.sender.lock().unwrap_or_else(|e| e.into_inner());
            if is_close {
                self.closed.store(true, Ordering::Release);
                self.in_transaction.store(false, Ordering::Release);
                guard.take()
            } else {
                guard.clone()
            }
        };

        let Some(sender) = tx_opt else {
            if is_close {
                return Ok(WorkerReply::Unit);
            }
            return Err(OracleError::Interface("Oracle client is closed".to_owned()));
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        self.break_handle.begin_operation();
        if sender
            .send(WorkerEnvelope {
                cmd,
                reply: ReplyChannel::Async(reply_tx),
            })
            .is_err()
        {
            self.break_handle.end_operation();
            return Err(OracleError::Interface(
                "Oracle worker thread terminated".to_owned(),
            ));
        }

        let mut cancel_guard = CancelOnDrop {
            break_handle: Arc::clone(&self.break_handle),
            armed: true,
        };
        let res = match reply_rx.await {
            Ok(outcome) => outcome,
            Err(_) => Err(OracleError::Interface(
                "Oracle worker channel closed before reply".to_owned(),
            )),
        };
        cancel_guard.armed = false;
        res
    }

    /// Roll back uncommitted or potentially open transaction state within `timeout`, skipping the
    /// server round trip when the session is provably clean.
    pub fn reset_with_timeout(&self, timeout: Duration) -> Result<(), OracleError> {
        self.dispatch_channel_with_timeout(WorkerCommand::ResetIfDirty, timeout)
    }

    #[cfg(test)]
    pub(crate) fn reset_rollbacks(&self) -> usize {
        self.session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reset_rollbacks
    }

    #[cfg(test)]
    pub(crate) fn mark_may_have_open_txn(&self) {
        self.session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .may_have_open_txn = true;
    }

    #[cfg(test)]
    pub(crate) fn may_have_open_txn(&self) -> bool {
        self.session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .may_have_open_txn
    }

    fn dispatch_channel_with_timeout(
        &self,
        cmd: WorkerCommand,
        timeout: Duration,
    ) -> Result<(), OracleError> {
        self.ensure_open()?;
        let tx = {
            let guard = self.sender.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let Some(sender) = tx else {
            return Err(OracleError::Interface("Oracle client is closed".to_owned()));
        };
        let queue = Arc::new(SyncCompletionQueue::new());
        self.break_handle.begin_operation();
        if sender
            .send(WorkerEnvelope {
                cmd,
                reply: ReplyChannel::Sync(Arc::clone(&queue)),
            })
            .is_err()
        {
            self.break_handle.end_operation();
            return Err(OracleError::Interface(
                "Oracle worker thread terminated".to_owned(),
            ));
        }
        let reply = queue.pop_timeout(timeout);
        match reply {
            Some(Ok(_)) => {
                self.break_handle.end_operation();
                Ok(())
            }
            Some(Err(err)) => {
                self.break_handle.end_operation();
                let _ = self.close_sync();
                Err(err)
            }
            None => {
                let _ = self.close_sync();
                Err(OracleError::operational(
                    "Oracle session reset timed out during rollback",
                ))
            }
        }
    }

    /// Synchronously close the worker session and join the worker thread.
    pub fn close_sync(&self) -> Result<(), OracleError> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.in_transaction.store(false, Ordering::Release);
        self.break_handle.break_execution();
        let sender = {
            let mut guard = self.sender.lock().unwrap_or_else(|e| e.into_inner());
            guard.take()
        };
        if let Some(tx) = sender {
            let queue = Arc::new(SyncCompletionQueue::new());
            if tx
                .send(WorkerEnvelope {
                    cmd: WorkerCommand::Close,
                    reply: ReplyChannel::Sync(Arc::clone(&queue)),
                })
                .is_ok()
            {
                let _ = queue.pop_timeout(Duration::from_secs(2));
            }
        }
        let join = {
            let mut guard = self.join_handle.lock().unwrap_or_else(|e| e.into_inner());
            guard.take()
        };
        if let Some(handle) = join {
            let _ = handle.join();
        }
        self.break_handle.end_operation();
        Ok(())
    }
}

impl Drop for OracleWorkerHandle {
    fn drop(&mut self) {
        let _ = self.close_sync();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Duration;

    use tokio::sync::oneshot;

    use super::{
        BindArgs, OracleBreakHandle, OracleWorkerHandle, OutBindSpec, OutBindsPayload,
        ReplyChannel, WorkerCommand, WorkerEnvelope, build_out_binds_payload, command_may_open_txn,
    };
    use crate::config::{OracleClientConfig, RawOracleOptions};
    use crate::errors::OracleError;
    use crate::types::OracleCellValue;

    #[test]
    fn worker_zero_io_spawn_session_attr_staging_and_break_handle_lifecycle() {
        let cfg = OracleClientConfig::validate(RawOracleOptions {
            host: "localhost".to_owned(),
            ..Default::default()
        })
        .expect("valid oracle config");
        let worker = OracleWorkerHandle::spawn(cfg).expect("zero-I/O worker spawn");
        assert!(!worker.is_closed());
        assert!(!worker.is_in_transaction());

        worker.stage_session_attrs(
            Some("tenant-42".to_owned()),
            Some("vtb-test".to_owned()),
            Some("unit".to_owned()),
            None,
        );

        worker
            .dispatch_sync(WorkerCommand::Begin)
            .expect("begin marks worker in transaction without socket I/O");
        assert!(worker.is_in_transaction());
        worker
            .dispatch_sync(WorkerCommand::Commit)
            .expect("commit clears transaction flag on unconnected session");
        assert!(!worker.is_in_transaction());
        worker.close_sync().expect("close worker");
        assert!(worker.is_closed());

        let break_handle = Arc::new(OracleBreakHandle::new());
        let cb_fired = Arc::new(AtomicBool::new(false));
        let cb_flag = Arc::clone(&cb_fired);
        break_handle.set_callback(Some(Arc::new(move || {
            cb_flag.store(true, Ordering::SeqCst);
        })));
        break_handle.begin_operation();
        let bh_for_cancel = Arc::clone(&break_handle);
        let canceller = thread::spawn(move || {
            thread::sleep(Duration::from_millis(25));
            bh_for_cancel.break_execution();
        });
        let res = break_handle.wait_or_cancelled(Duration::from_secs(2));
        canceller.join().expect("join canceller");
        assert!(cb_fired.load(Ordering::SeqCst));
        assert!(matches!(res, Err(OracleError::Server { code: 1013, .. })));
        break_handle.end_operation();
        assert!(!break_handle.is_cancelled());
    }

    fn spawn_unconnected_worker() -> OracleWorkerHandle {
        let cfg = OracleClientConfig::validate(RawOracleOptions {
            host: "localhost".to_owned(),
            ..Default::default()
        })
        .expect("valid oracle config");
        OracleWorkerHandle::spawn(cfg).expect("zero-I/O worker spawn")
    }

    #[test]
    fn reset_with_timeout_skips_rollback_on_clean_worker() {
        let worker = spawn_unconnected_worker();
        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset on fresh worker succeeds without round trip");
        assert_eq!(worker.reset_rollbacks(), 0);
        assert!(!worker.is_in_transaction());
        worker.close_sync().expect("close worker");
    }

    #[test]
    fn reset_with_timeout_rolls_back_abandoned_transaction_and_clears_dirty_state() {
        let worker = spawn_unconnected_worker();
        worker
            .dispatch_sync(WorkerCommand::Begin)
            .expect("begin marks worker in transaction");
        assert!(worker.is_in_transaction());

        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset rolls back abandoned transaction");
        assert_eq!(worker.reset_rollbacks(), 1);
        assert!(!worker.is_in_transaction());

        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("subsequent reset on now-clean worker skips rollback");
        assert_eq!(worker.reset_rollbacks(), 1);

        worker
            .session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .may_have_open_txn = true;
        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset rolls back when may_have_open_txn is set without explicit begin");
        assert_eq!(worker.reset_rollbacks(), 2);
        worker.close_sync().expect("close worker");
    }

    #[test]
    fn reset_with_timeout_skips_rollback_after_commit_or_rollback() {
        let worker = spawn_unconnected_worker();
        worker
            .dispatch_sync(WorkerCommand::Begin)
            .expect("begin transaction");
        worker
            .dispatch_sync(WorkerCommand::Commit)
            .expect("commit clears dirty transaction state");
        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset after commit skips rollback");
        assert_eq!(worker.reset_rollbacks(), 0);
        assert!(!worker.is_in_transaction());

        worker
            .dispatch_sync(WorkerCommand::Begin)
            .expect("begin second transaction");
        worker
            .dispatch_sync(WorkerCommand::Rollback)
            .expect("rollback clears dirty transaction state");
        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset after rollback skips rollback");
        assert_eq!(worker.reset_rollbacks(), 0);
        assert!(!worker.is_in_transaction());
        worker.close_sync().expect("close worker");
    }

    #[test]
    fn reset_with_timeout_runs_through_worker_channel_after_queued_commands() {
        let worker = spawn_unconnected_worker();
        let tx = worker
            .sender
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .expect("worker sender");
        let (reply_tx, reply_rx) = oneshot::channel();
        worker.break_handle.begin_operation();
        tx.send(WorkerEnvelope {
            cmd: WorkerCommand::Begin,
            reply: ReplyChannel::Async(reply_tx),
        })
        .expect("enqueue begin on worker channel");

        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset drains behind queued begin");
        assert!(reply_rx.blocking_recv().expect("begin reply").is_ok());
        assert_eq!(worker.reset_rollbacks(), 1);
        assert!(!worker.is_in_transaction());
        worker.close_sync().expect("close worker");
    }

    #[test]
    fn note_autocommit_clears_dirty_flag_only_when_statement_and_commit_succeed() {
        let worker = spawn_unconnected_worker();
        let cases = [
            (false, false, true),
            (false, true, true),
            (true, false, true),
            (true, true, false),
        ];
        let mut expected_rollbacks = 0usize;
        for (statement_ok, commit_ok, expected_dirty) in cases {
            {
                let mut session = worker.session.lock().unwrap_or_else(|e| e.into_inner());
                session.may_have_open_txn = true;
                session.note_autocommit(statement_ok, commit_ok);
                assert_eq!(
                    session.may_have_open_txn, expected_dirty,
                    "unexpected dirty state for statement_ok={statement_ok}, commit_ok={commit_ok}"
                );
            }
            worker
                .reset_with_timeout(Duration::from_secs(2))
                .expect("reset after note_autocommit");
            if expected_dirty {
                expected_rollbacks += 1;
            }
            assert_eq!(worker.reset_rollbacks(), expected_rollbacks);
        }
        worker.close_sync().expect("close worker");
    }

    #[test]
    fn command_may_open_txn_classifies_every_worker_command() {
        assert!(!command_may_open_txn(&WorkerCommand::Connect));
        assert!(!command_may_open_txn(&WorkerCommand::Ping));
        assert!(!command_may_open_txn(&WorkerCommand::Commit));
        assert!(!command_may_open_txn(&WorkerCommand::Rollback));
        assert!(!command_may_open_txn(&WorkerCommand::Close));
        assert!(!command_may_open_txn(&WorkerCommand::ResetIfDirty));
        assert!(!command_may_open_txn(&WorkerCommand::SuspendSessionless));
        assert!(!command_may_open_txn(
            &WorkerCommand::SetTransactionPriority("HIGH".to_owned(),)
        ));

        assert!(command_may_open_txn(&WorkerCommand::Begin));
        assert!(command_may_open_txn(&WorkerCommand::BeginSessionless {
            txid: None,
            timeout: 60,
            defer_round_trip: true,
        }));
        assert!(command_may_open_txn(&WorkerCommand::ResumeSessionless {
            txid: b"tx-1".to_vec(),
            timeout: 60,
            defer_round_trip: true,
        }));
        assert!(command_may_open_txn(&WorkerCommand::Savepoint(
            "sp1".to_owned()
        )));
        assert!(command_may_open_txn(&WorkerCommand::RollbackToSavepoint(
            "sp1".to_owned()
        )));
        assert!(command_may_open_txn(&WorkerCommand::Query {
            sql: "SELECT 1 FROM dual".to_owned(),
            params: BindArgs::Positional(Vec::new()),
            out_binds: OutBindSpec::None,
            fetch_decimals: false,
            lowercase_column_names: true,
            max_rows: None,
        }));
        assert!(command_may_open_txn(&WorkerCommand::Execute {
            sql: "INSERT INTO t VALUES (1)".to_owned(),
            params: BindArgs::Positional(Vec::new()),
            out_binds: OutBindSpec::None,
            fetch_decimals: false,
            lowercase_column_names: true,
            suspend_on_success: false,
        }));
        assert!(command_may_open_txn(&WorkerCommand::ExecuteMany {
            sql: "INSERT INTO t VALUES (:1)".to_owned(),
            params_seq: Vec::new(),
        }));
        assert!(command_may_open_txn(&WorkerCommand::QueryArrow {
            sql: "SELECT 1 FROM dual".to_owned(),
            params: BindArgs::Positional(Vec::new()),
            batch_size: 1024,
            lowercase_column_names: true,
        }));
        assert!(command_may_open_txn(&WorkerCommand::PipelineBatch {
            ops: Vec::new(),
            continue_on_error: false,
        }));
    }

    #[test]
    fn reset_with_timeout_rolls_back_after_async_begin() {
        let worker = Arc::new(spawn_unconnected_worker());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime");

        rt.block_on(async {
            worker
                .dispatch_async_raw(WorkerCommand::Begin)
                .await
                .expect("async begin succeeds");
        });
        assert!(worker.is_in_transaction());

        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset rolls back after async begin");
        assert_eq!(worker.reset_rollbacks(), 1);
        assert!(!worker.is_in_transaction());

        worker.close_sync().expect("close worker");
    }

    #[test]
    fn reset_with_timeout_rolls_back_behind_queued_async_command() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let worker = Arc::new(spawn_unconnected_worker());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime");

        rt.block_on(async {
            let mut begin_fut = Box::pin(worker.dispatch_async_raw(WorkerCommand::Begin));
            let mut cx = Context::from_waker(Waker::noop());
            let initial_poll = begin_fut.as_mut().poll(&mut cx);

            let worker_for_reset = Arc::clone(&worker);
            tokio::task::spawn_blocking(move || {
                worker_for_reset.reset_with_timeout(Duration::from_secs(2))
            })
            .await
            .expect("blocking reset task joined")
            .expect("reset drains behind queued async begin");

            assert_eq!(worker.reset_rollbacks(), 1);
            assert!(!worker.is_in_transaction());

            if matches!(initial_poll, Poll::Pending) {
                begin_fut.await.expect("queued async begin completed");
            }
        });

        worker.close_sync().expect("close worker");
    }

    #[test]
    fn close_command_disarms_break_handle_and_ignores_stale_cancel() {
        let worker = spawn_unconnected_worker();
        worker.break_handle.begin_operation();
        worker.break_handle.break_execution();
        assert!(worker.break_handle.is_cancelled());

        worker
            .dispatch_sync(WorkerCommand::Close)
            .expect("close succeeds even when cancelled bit was set");
        assert!(worker.is_closed());
        assert!(!worker.break_handle.is_cancelled());
        assert!(!worker.break_handle.in_flight.load(Ordering::Acquire));

        worker
            .dispatch_sync(WorkerCommand::Close)
            .expect("second close is idempotent");
        assert!(!worker.break_handle.is_cancelled());
        assert!(!worker.break_handle.in_flight.load(Ordering::Acquire));
    }

    #[test]
    fn stale_cancel_flag_does_not_poison_reset_or_subsequent_commands() {
        let worker = spawn_unconnected_worker();
        worker
            .dispatch_sync(WorkerCommand::Begin)
            .expect("begin marks worker in transaction");
        assert!(worker.is_in_transaction());

        worker.break_handle.begin_operation();
        worker.break_handle.break_execution();
        assert!(worker.break_handle.is_cancelled());
        worker.break_handle.end_operation();
        assert!(!worker.break_handle.is_cancelled());

        worker.break_handle.begin_operation();
        worker.break_handle.break_execution();
        let cancelled_res = worker
            .session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .handle_command(WorkerCommand::Ping);
        assert!(matches!(
            cancelled_res,
            Err(OracleError::Server { code: 1013, .. })
        ));

        worker.break_handle.begin_operation();
        worker.break_handle.break_execution();
        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("ResetIfDirty clears stale cancel bit and rolls back dirty session");
        assert_eq!(worker.reset_rollbacks(), 1);
        assert!(!worker.is_in_transaction());
        assert!(!worker.break_handle.is_cancelled());

        worker
            .dispatch_sync(WorkerCommand::Begin)
            .expect("subsequent begin after cancel succeeds without ORA-01013");
        assert!(worker.is_in_transaction());
        worker
            .dispatch_sync(WorkerCommand::Commit)
            .expect("commit clears transaction");
        worker.close_sync().expect("close worker");
    }

    #[test]
    fn out_bind_spec_named_preserves_insertion_order_and_omitted_columns() {
        let spec = OutBindSpec::Named(vec![
            (":second".to_owned(), "NUMBER".to_owned()),
            ("FIRST".to_owned(), "VARCHAR2".to_owned()),
            ("omitted".to_owned(), "NUMBER".to_owned()),
        ]);

        let payload = build_out_binds_payload(
            &spec,
            vec!["first".to_owned(), "SECOND".to_owned()],
            vec![
                OracleCellValue::Str("Ada".to_owned()),
                OracleCellValue::Int(42),
            ],
        );
        match payload {
            OutBindsPayload::Named(pairs) => {
                assert_eq!(pairs.len(), 3);
                assert_eq!(pairs[0].0, "second");
                assert!(matches!(pairs[0].1, OracleCellValue::Int(42)));
                assert_eq!(pairs[1].0, "FIRST");
                assert!(matches!(pairs[1].1, OracleCellValue::Str(ref s) if s == "Ada"));
                assert_eq!(pairs[2].0, "omitted");
                assert!(matches!(pairs[2].1, OracleCellValue::Null));
            }
            other => panic!("expected Named payload, got {other:?}"),
        }

        let empty_meta = build_out_binds_payload(&spec, Vec::new(), Vec::new());
        match empty_meta {
            OutBindsPayload::Named(pairs) => {
                let keys: Vec<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
                assert_eq!(keys, vec!["second", "FIRST", "omitted"]);
                assert!(
                    pairs
                        .iter()
                        .all(|(_, v)| matches!(v, OracleCellValue::Null))
                );
            }
            other => {
                panic!("expected Named payload when metadata omits all columns, got {other:?}")
            }
        }
    }

    #[test]
    fn sessionless_begin_resume_suspend_and_priority_state_transitions() {
        use super::{PendingSessionless, WorkerReply};

        let worker = spawn_unconnected_worker();

        let generated_reply = worker
            .dispatch_sync(WorkerCommand::BeginSessionless {
                txid: None,
                timeout: 60,
                defer_round_trip: true,
            })
            .expect("deferred begin with generated txid succeeds");
        let generated_txid = match generated_reply {
            WorkerReply::Bytes(b) => b,
            _ => panic!("expected Bytes reply"),
        };
        assert_eq!(generated_txid.len(), 16);
        assert!(worker.is_in_transaction());
        {
            let session = worker.session.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(
                session.pending_sessionless,
                Some(PendingSessionless::Begin {
                    txid: generated_txid,
                    timeout: 60,
                })
            );
            assert!(session.may_have_open_txn);
        }

        worker
            .dispatch_sync(WorkerCommand::SuspendSessionless)
            .expect("suspend clears deferred sessionless transaction");
        assert!(!worker.is_in_transaction());
        {
            let session = worker.session.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(session.pending_sessionless, None);
            assert!(!session.may_have_open_txn);
        }
        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("reset after suspend does not roll back");
        assert_eq!(worker.reset_rollbacks(), 0);

        let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind port");
        let closed_port = closed_listener.local_addr().expect("local addr").port();
        drop(closed_listener);
        let closed_cfg = OracleClientConfig::validate(RawOracleOptions {
            host: "127.0.0.1".to_owned(),
            port: i32::from(closed_port),
            connect_timeout: 0.5,
            ..Default::default()
        })
        .expect("valid closed-port oracle config");
        let resume_worker = OracleWorkerHandle::spawn(closed_cfg).expect("zero-I/O worker spawn");

        let custom_txid = b"custom-sessionless-tx-1".to_vec();
        let resumed_reply = resume_worker
            .dispatch_sync(WorkerCommand::ResumeSessionless {
                txid: custom_txid.clone(),
                timeout: 0,
                defer_round_trip: true,
            })
            .expect("deferred resume with timeout=0 succeeds");
        match resumed_reply {
            WorkerReply::Bytes(b) => assert_eq!(b, custom_txid),
            _ => panic!("expected Bytes reply"),
        }
        assert!(resume_worker.is_in_transaction());
        {
            let session = resume_worker
                .session
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            assert_eq!(
                session.pending_sessionless,
                Some(PendingSessionless::Resume {
                    txid: custom_txid,
                    timeout: 0,
                })
            );
        }
        let commit_res = resume_worker.dispatch_sync(WorkerCommand::Commit);
        assert!(
            commit_res.is_err(),
            "commit with deferred resume must attempt server attach instead of no-op"
        );
        let rollback_res = resume_worker.dispatch_sync(WorkerCommand::Rollback);
        assert!(
            rollback_res.is_err(),
            "rollback with deferred resume must attempt server attach instead of no-op"
        );
        resume_worker
            .dispatch_sync(WorkerCommand::SuspendSessionless)
            .expect("suspend clears deferred resume when unconnected");
        assert!(!resume_worker.is_in_transaction());
        {
            let session = resume_worker
                .session
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            assert_eq!(session.pending_sessionless, None);
        }
        resume_worker.close_sync().expect("close resume worker");

        let begin_worker = spawn_unconnected_worker();
        begin_worker
            .dispatch_sync(WorkerCommand::BeginSessionless {
                txid: Some(b"tx-start-noop".to_vec()),
                timeout: 60,
                defer_round_trip: true,
            })
            .expect("deferred begin succeeds");
        begin_worker
            .dispatch_sync(WorkerCommand::Commit)
            .expect("commit with deferred begin remains a local no-op when unconnected");
        assert!(!begin_worker.is_in_transaction());
        begin_worker.close_sync().expect("close begin worker");

        worker
            .dispatch_sync(WorkerCommand::SetTransactionPriority(" medium ".to_owned()))
            .expect("priority staged when unconnected");
        {
            let session = worker.session.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(session.pending_txn_priority.as_deref(), Some("MEDIUM"));
        }
        worker
            .reset_with_timeout(Duration::from_secs(2))
            .expect("ResetIfDirty clears staged transaction priority");
        {
            let session = worker.session.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(session.pending_txn_priority, None);
            assert_eq!(session.applied_txn_priority, None);
        }

        for bad_txid in [Vec::new(), vec![b'x'; 65]] {
            let begin_res = worker.dispatch_sync(WorkerCommand::BeginSessionless {
                txid: Some(bad_txid.clone()),
                timeout: 10,
                defer_round_trip: true,
            });
            assert!(matches!(begin_res, Err(OracleError::Config(_))));

            let resume_res = worker.dispatch_sync(WorkerCommand::ResumeSessionless {
                txid: bad_txid,
                timeout: 10,
                defer_round_trip: true,
            });
            assert!(matches!(resume_res, Err(OracleError::Config(_))));
        }

        let zero_timeout_res = worker.dispatch_sync(WorkerCommand::BeginSessionless {
            txid: Some(b"tx-valid".to_vec()),
            timeout: 0,
            defer_round_trip: true,
        });
        assert!(matches!(zero_timeout_res, Err(OracleError::Config(_))));

        let bad_prio_res =
            worker.dispatch_sync(WorkerCommand::SetTransactionPriority("URGENT".to_owned()));
        assert!(matches!(bad_prio_res, Err(OracleError::Config(_))));

        worker.close_sync().expect("close worker");
    }

    #[test]
    fn reset_with_timeout_fires_break_handle_before_closing_on_timeout() {
        use std::sync::Condvar;

        let worker = Arc::new(spawn_unconnected_worker());
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let cb_fired = Arc::new(AtomicBool::new(false));

        let gate_cb = Arc::clone(&gate);
        let fired_cb = Arc::clone(&cb_fired);
        worker.break_handle.set_callback(Some(Arc::new(move || {
            fired_cb.store(true, Ordering::SeqCst);
            let (lock, cvar) = &*gate_cb;
            let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
            *released = true;
            cvar.notify_all();
        })));

        let session_lock_ready = Arc::new((Mutex::new(false), Condvar::new()));
        let worker_holder = Arc::clone(&worker);
        let ready_holder = Arc::clone(&session_lock_ready);
        let gate_holder = Arc::clone(&gate);
        let holder = thread::spawn(move || {
            let _session_guard = worker_holder
                .session
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            {
                let (lock, cvar) = &*ready_holder;
                let mut ready = lock.lock().unwrap_or_else(|e| e.into_inner());
                *ready = true;
                cvar.notify_all();
            }
            let (lock, cvar) = &*gate_holder;
            let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !*released {
                let (next, res) = cvar
                    .wait_timeout(released, Duration::from_secs(2))
                    .unwrap_or_else(|e| e.into_inner());
                released = next;
                if res.timed_out() {
                    break;
                }
            }
        });

        {
            let (lock, cvar) = &*session_lock_ready;
            let mut ready = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !*ready {
                ready = cvar.wait(ready).unwrap_or_else(|e| e.into_inner());
            }
        }

        let err = worker
            .reset_with_timeout(Duration::from_millis(20))
            .expect_err("reset must time out while session mutex is held");
        assert!(matches!(err, OracleError::Transport { .. }));
        assert!(
            cb_fired.load(Ordering::SeqCst),
            "close_sync must see break_handle armed on timeout and invoke callback"
        );
        assert!(worker.is_closed());
        assert!(!worker.break_handle.in_flight.load(Ordering::Acquire));
        holder.join().expect("holder thread joined");
    }

    #[test]
    fn stage_and_clear_session_attrs_stages_empty_string_resets() {
        let worker = spawn_unconnected_worker();
        worker.stage_session_attrs(
            Some("tenant-42".to_owned()),
            Some("apex-app".to_owned()),
            Some("page-1".to_owned()),
            Some("ecid-99".to_owned()),
        );
        let staged = worker.pending_session_attrs().expect("staged attrs");
        assert_eq!(staged.client_identifier.as_deref(), Some("tenant-42"));
        assert_eq!(staged.module.as_deref(), Some("apex-app"));
        assert_eq!(staged.action.as_deref(), Some("page-1"));
        assert_eq!(staged.ecid.as_deref(), Some("ecid-99"));

        worker.stage_session_attrs(
            Some(String::new()),
            Some(String::new()),
            Some(String::new()),
            Some(String::new()),
        );
        let cleared = worker
            .pending_session_attrs()
            .expect("empty-string clears must remain staged for flush");
        assert_eq!(cleared.client_identifier.as_deref(), Some(""));
        assert_eq!(cleared.module.as_deref(), Some(""));
        assert_eq!(cleared.action.as_deref(), Some(""));
        assert_eq!(cleared.ecid.as_deref(), Some(""));

        worker.stage_session_attrs(Some("tenant-77".to_owned()), None, None, None);
        let partial = worker
            .pending_session_attrs()
            .expect("partial update must preserve previously staged empty clears");
        assert_eq!(partial.client_identifier.as_deref(), Some("tenant-77"));
        assert_eq!(partial.module.as_deref(), Some(""));
        assert_eq!(partial.action.as_deref(), Some(""));
        assert_eq!(partial.ecid.as_deref(), Some(""));

        worker.stage_session_attrs(
            Some(String::new()),
            Some(String::new()),
            Some(String::new()),
            Some(String::new()),
        );
        let cleared_all = worker
            .pending_session_attrs()
            .expect("stage_session_attrs with empty strings must stage explicit resets");
        assert_eq!(cleared_all.client_identifier.as_deref(), Some(""));
        assert_eq!(cleared_all.module.as_deref(), Some(""));
        assert_eq!(cleared_all.action.as_deref(), Some(""));
        assert_eq!(cleared_all.ecid.as_deref(), Some(""));

        worker.close_sync().expect("close worker");
    }
}
