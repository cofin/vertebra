use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use vertebra_core::notify::SyncCompletionQueue;
use vertebra_db::arrow_ffi::{ArrowInputPayload, resolve_column_indices};
use vertebra_db::oracle::OracleSessionAttrs;
use vertebra_db::sync_util::lock_state;

use super::break_handle::{OracleBreakHandle, spawn_cancel_sql_callback};
use crate::client::sql_facts::{
    is_ident_char, is_plsql_block, parse_returning_clause, strip_leading_sql_comments,
    validate_describable_query_sql, validate_savepoint_identifier,
};
use crate::client::{
    BindArgs, OutBindSpec, OutBindsPayload, PipelineOpSpec, WorkerPipelineStepOutcome,
    WorkerQueryOutcome,
};
use crate::config::OracleClientConfig;
use crate::dialer::connect_oracledb_session;
use crate::errors::OracleError;
use crate::types::{
    OracleCellValue, OracleColumn, cell_to_oracledb_bind, decode_oracledb_row,
    out_bind_type_placeholder,
};

const ORACLE_BATCH_CHUNK_ROWS: usize = 16_384;
const ORACLE_MAX_ARROW_BATCH_ROWS: usize = 65_536;
pub(crate) static NEXT_WORKER_ID: AtomicU64 = AtomicU64::new(1);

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

pub enum WorkerCommand {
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
    Describe {
        sql: String,
        lowercase_column_names: bool,
    },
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
        force_shm: Option<bool>,
    },
    LoadArrow {
        table_name: String,
        input: ArrowInputPayload,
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

pub enum WorkerReply {
    Unit,
    Bytes(Vec<u8>),
    RowCount(usize),
    Columns(Vec<OracleColumn>),
    QueryOutcome(WorkerQueryOutcome),
    ArrowDelivery(vertebra_db::arrow_shm::ArrowIpcDelivery),
    PipelineOutcomes(Vec<WorkerPipelineStepOutcome>),
}

pub(crate) enum ReplyChannel {
    Sync(Arc<SyncCompletionQueue<Result<WorkerReply, OracleError>>>),
    Async(oneshot::Sender<Result<WorkerReply, OracleError>>),
}

impl ReplyChannel {
    pub(crate) fn send(self, result: Result<WorkerReply, OracleError>) {
        match self {
            Self::Sync(queue) => queue.push(result),
            Self::Async(tx) => {
                let _ = tx.send(result);
            }
        }
    }
}

pub(crate) struct WorkerEnvelope {
    pub(crate) cmd: WorkerCommand,
    pub(crate) reply: ReplyChannel,
}

pub(crate) fn command_may_open_txn(cmd: &WorkerCommand) -> bool {
    match cmd {
        WorkerCommand::Connect
        | WorkerCommand::Ping
        | WorkerCommand::Commit
        | WorkerCommand::Rollback
        | WorkerCommand::ResetIfDirty
        | WorkerCommand::SuspendSessionless
        | WorkerCommand::SetTransactionPriority(_)
        | WorkerCommand::Describe { .. }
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
pub(crate) enum PendingSessionless {
    Begin { txid: Vec<u8>, timeout: u32 },
    Resume { txid: Vec<u8>, timeout: u32 },
}

pub(crate) struct WorkerSession {
    pub(crate) config: Arc<OracleClientConfig>,
    pub(crate) conn: Option<oracledb::Connection>,
    pub(crate) upstream_socket: Option<Arc<TcpStream>>,
    pub(crate) savepoints: Vec<String>,
    pub(crate) in_transaction: Arc<AtomicBool>,
    pub(crate) may_have_open_txn: bool,
    pub(crate) pending_sessionless: Option<PendingSessionless>,
    pub(crate) pending_txn_priority: Option<String>,
    pub(crate) applied_txn_priority: Option<&'static str>,
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) break_handle: Arc<OracleBreakHandle>,
    pub(crate) pending_session_attrs: Arc<Mutex<Option<OracleSessionAttrs>>>,
    pub(crate) active_session_attrs: Arc<Mutex<OracleSessionAttrs>>,
    pub(crate) last_piggyback_frame: Arc<Mutex<Option<Vec<u8>>>>,
    #[cfg(test)]
    pub(crate) reset_rollbacks: usize,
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

    pub(crate) fn note_autocommit(&mut self, statement_ok: bool, commit_ok: bool) {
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
        let staged = lock_state(&self.pending_session_attrs).take();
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
                // Upstream blocker (oracledb 26.0.0-beta.7): Connection::set_ecid is not exposed;
                // attrs.ecid remains local-only diagnostic staging (updated in active_session_attrs
                // and last_piggyback_frame below and cleared on pool reset).
            }
            let frame = attrs.encode_ttc_piggyback_session_attrs();
            {
                let mut last_guard = lock_state(&self.last_piggyback_frame);
                *last_guard = Some(frame.to_vec());
            }
            {
                let mut active_guard = lock_state(&self.active_session_attrs);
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

    pub(crate) fn handle_command(
        &mut self,
        cmd: WorkerCommand,
    ) -> Result<WorkerReply, OracleError> {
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
            WorkerCommand::Describe {
                sql,
                lowercase_column_names,
            } => {
                validate_describable_query_sql(&sql)?;
                let cols_res: Result<Vec<OracleColumn>, OracleError> = {
                    let conn = self.ensure_connected_and_flush_attrs()?;
                    match conn
                        .statement(&sql)
                        .and_then(|builder| builder.exclude_from_cache().fetch_lobs().build())
                    {
                        Err(e) => Err(OracleError::from_oracledb(&e)),
                        Ok(mut stmt) => {
                            if stmt.is_ddl() || stmt.is_dml() || stmt.is_plsql() || !stmt.is_query()
                            {
                                Err(OracleError::Interface(
                                    "Oracle describe() only supports SELECT or WITH queries; refusing non-query statement before server parse"
                                        .to_owned(),
                                ))
                            } else {
                                match stmt.ensure_fully_parsed() {
                                    Ok(()) => Ok(stmt
                                        .out_metadata()
                                        .iter()
                                        .map(|m| {
                                            OracleColumn::from_metadata(m, lowercase_column_names)
                                        })
                                        .collect()),
                                    Err(e) => Err(OracleError::from_oracledb(&e)),
                                }
                            }
                        }
                    }
                };
                match cols_res {
                    Ok(cols) => Ok(WorkerReply::Columns(cols)),
                    Err(mapped) => {
                        self.discard_dead_connection_if_broken(&mapped);
                        self.break_handle.check_cancelled()?;
                        Err(mapped)
                    }
                }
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
                let input = match input {
                    ArrowInputPayload::Ffi(ffi) => ffi,
                    ArrowInputPayload::Ipc(bytes) => {
                        crate::arrow::decode_arrow_ipc_or_vtbarrow(&bytes)?
                    }
                };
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
                force_shm,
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
                            let delivery = crate::arrow::oracledb_batch_to_arrow_delivery(
                                &batch,
                                lowercase_column_names,
                                batch_size,
                                force_shm,
                            )?;
                            Ok(Some(delivery))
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

                if let Some(delivery) = arrow_attempt {
                    return Ok(WorkerReply::ArrowDelivery(delivery));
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
                let delivery = crate::arrow::rows_to_arrow_delivery(
                    &outcome.columns,
                    &outcome.rows,
                    lowercase_column_names,
                    batch_size,
                    force_shm,
                )?;
                self.may_have_open_txn = true;
                Ok(WorkerReply::ArrowDelivery(delivery))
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

pub(crate) fn build_out_binds_payload(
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
