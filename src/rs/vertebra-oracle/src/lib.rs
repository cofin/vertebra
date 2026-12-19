//! `vertebra-oracle` crate and `vertebra.db.adapters.oracle._native` PyO3 extension module.

pub mod arrow;
pub mod client;
pub mod config;
pub mod cursor;
pub mod dialer;
pub mod errors;
pub mod notify;
pub mod pool;
pub mod seps;
pub mod types;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use url::Url;
use vertebra_core::broker::DIALECT_TAG_ORACLE;
use vertebra_core::text::first_sql_keyword;
use vertebra_db::py_broker::BrokerPoolRegistry;
use vertebra_db::{
    BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest,
    DbRpcEncodedResponse, DbRpcScalar, PlaceholderStyle, dispatch_dbrpc_request,
    encode_dbrpc_response_frame, encode_stale_generation_err, new_broker_engine_pycapsule,
    normalize_placeholders,
};

use crate::client::{
    AsyncOracleClient, BindArgs, ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED, OracleBreakHandle,
    OraclePipelineOutcome, OracleWorkerHandle, OutBindSpec, SyncOracleClient, WorkerCommand,
    WorkerReply,
};
use crate::config::{OracleClientConfig, RawOracleOptions};
use crate::cursor::OracleOutBindVar;
use crate::errors::{OracleError, OracleErrorKind, classify_oracle_error};
use crate::notify::{AsyncOracleListener, OracleNotification, SyncOracleListener};
use crate::pool::{
    AsyncOraclePool, OracleCheckoutRequest, OraclePoolCore, OraclePoolOptions, SyncOraclePool,
};
use crate::types::{OracleCellValue, OracleColumn, OracleQueryResult};

pub use vertebra_db::py_broker::FREE_THREADED;

/// Whether this extension requires the Python GIL (`false` for free-threaded safety).
pub const GIL_USED: bool = false;

fn parse_oracle_broker_dsn(dsn: &str) -> Result<OracleClientConfig, String> {
    let trimmed = dsn.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err("Oracle DSN must not be empty or contain NUL bytes".to_string());
    }
    if trimmed.eq_ignore_ascii_case(":memory:") || trimmed.eq_ignore_ascii_case("memory") {
        return Err(
            "Oracle DSN `:memory:` is unsupported; configure a real Oracle TNS/EZConnect endpoint"
                .to_string(),
        );
    }

    let mut raw = RawOracleOptions {
        user: None,
        password: None,
        dsn: None,
        host: "localhost".to_string(),
        port: 1521,
        service_name: "FREEPDB1".to_string(),
        sid: None,
        tns_admin: None,
        connect_descriptor: None,
        protocol: "tcp".to_string(),
        ssl_server_dn_match: true,
        ssl_server_cert_dn: None,
        tls_profile: "compatible".to_string(),
        wallet_location: None,
        wallet_password: None,
        pem_cert_data: None,
        cwallet_sso_data: None,
        auth_mode: "password".to_string(),
        externalauth: false,
        access_token: None,
        token_auth_options: None,
        cclass: None,
        purity: "SELF".to_string(),
        connection_tag: None,
        stmtcachesize: 64,
        prefetchrows: 256,
        arraysize: 256,
        call_timeout_ms: None,
        connect_timeout: 10.0,
        enable_lowercase_column_names: true,
        client_identifier: None,
        module: None,
        action: None,
        ecid: None,
    };

    if let Some((scheme, _)) = trimmed.split_once("://") {
        let lower_scheme = scheme.to_ascii_lowercase();
        let rewritten = match lower_scheme.as_str() {
            "oracle" | "oracle+thin" | "oracle+vertebra" | "oracle+vtb" => {
                format!("oracle://{}", &trimmed[scheme.len() + 3..])
            }
            other => return Err(format!("unsupported Oracle DSN scheme `{other}://`")),
        };
        let parsed = Url::parse(&rewritten).map_err(|e| format!("invalid Oracle DSN: {e}"))?;
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| "Oracle DSN is missing a host".to_string())?;
        raw.host = host.trim_matches(['[', ']']).to_string();
        if let Some(p) = parsed.port() {
            raw.port = i32::from(p);
        }
        if !parsed.username().is_empty() {
            raw.user = Some(parsed.username().to_string());
        }
        if let Some(pw) = parsed.password() {
            raw.password = Some(pw.to_string());
        }
        let svc = parsed.path().trim_start_matches('/');
        if !svc.is_empty() {
            raw.service_name = svc.to_string();
        }
        for (k, v) in parsed.query_pairs() {
            match k.to_ascii_lowercase().as_str() {
                "service_name" if !v.is_empty() => raw.service_name = v.into_owned(),
                "sid" if !v.is_empty() => raw.sid = Some(v.into_owned()),
                "protocol" if !v.is_empty() => raw.protocol = v.into_owned(),
                "purity" if !v.is_empty() => raw.purity = v.into_owned(),
                "auth_mode" if !v.is_empty() => raw.auth_mode = v.into_owned(),
                "externalauth" if !v.is_empty() => {
                    raw.externalauth = v.eq_ignore_ascii_case("true") || v == "1";
                }
                _ => {}
            }
        }
        raw.dsn = Some(trimmed.to_string());
    } else {
        raw.dsn = Some(trimmed.to_string());
    }

    OracleClientConfig::validate(raw).map_err(|e| e.to_string())
}

fn scalar_to_oracle_cell(scalar: &DbRpcScalar) -> OracleCellValue {
    match scalar {
        DbRpcScalar::Null => OracleCellValue::Null,
        DbRpcScalar::Bool(b) => OracleCellValue::Bool(*b),
        DbRpcScalar::Int(v) => OracleCellValue::Int(*v),
        DbRpcScalar::UInt(v) => match i64::try_from(*v) {
            Ok(i) => OracleCellValue::Int(i),
            Err(_) => OracleCellValue::DecimalStr(v.to_string()),
        },
        DbRpcScalar::Float(v) => OracleCellValue::Float(*v),
        DbRpcScalar::Str(s) => OracleCellValue::Str(s.clone()),
        DbRpcScalar::Bytes(b) => OracleCellValue::Bytes(b.clone()),
    }
}

fn oracle_cell_to_scalar(cell: &OracleCellValue) -> DbRpcScalar {
    match cell {
        OracleCellValue::Null => DbRpcScalar::Null,
        OracleCellValue::Bool(b) => DbRpcScalar::Bool(*b),
        OracleCellValue::Int(v) => DbRpcScalar::Int(*v),
        OracleCellValue::Float(v) => DbRpcScalar::Float(*v),
        OracleCellValue::DecimalStr(s) | OracleCellValue::Str(s) => DbRpcScalar::Str(s.clone()),
        OracleCellValue::Bytes(b) | OracleCellValue::Oson(b) => DbRpcScalar::Bytes(b.clone()),
        OracleCellValue::Date { year, month, day } => {
            DbRpcScalar::Str(format!("{year:04}-{month:02}-{day:02}"))
        }
        OracleCellValue::Timestamp {
            year,
            month,
            day,
            hour,
            minute,
            second,
            nanosecond,
            tz_offset_seconds,
        } => DbRpcScalar::Str(match tz_offset_seconds {
            Some(off) => format!(
                "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{nanosecond:09}{:+03}:00",
                off / 3600
            ),
            None => format!(
                "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{nanosecond:09}"
            ),
        }),
        OracleCellValue::Vector(vec) => DbRpcScalar::Str(format!("{vec:?}")),
    }
}

fn oracle_sql_returns_rows(sql: &str) -> bool {
    matches!(
        first_sql_keyword(sql),
        Some(kw) if kw.eq_ignore_ascii_case("SELECT") || kw.eq_ignore_ascii_case("WITH")
    )
}

fn oracle_error_class_and_sqlstate(err: &OracleError) -> (&'static str, Option<String>) {
    match err {
        OracleError::Config(_) | OracleError::Interface(_) => ("InterfaceError", None),
        OracleError::Cancelled(_) => ("QueryCancelledError", Some("57014".to_string())),
        OracleError::PoolExhausted(_) => ("PoolExhaustedError", Some("53300".to_string())),
        OracleError::InvalidIdentifier(_) => ("ProgrammingError", Some("42602".to_string())),
        OracleError::Auth(_) => ("DatabaseError", Some("28P01".to_string())),
        OracleError::Transport { code, message } => {
            let c = classify_oracle_error(*code, message);
            let cls = match c.kind {
                OracleErrorKind::ConnectionFailure => "ConnectionFailure",
                OracleErrorKind::Operational => "OperationalError",
                OracleErrorKind::QueryCancelled => "QueryCancelledError",
                _ => "ConnectionFailure",
            };
            (cls, Some(c.sqlstate.to_string()))
        }
        OracleError::Server { code, message } => {
            let c = classify_oracle_error(Some(*code), message);
            let cls = match c.kind {
                OracleErrorKind::Integrity => "IntegrityError",
                OracleErrorKind::SerializationFailure => "SerializationFailure",
                OracleErrorKind::Operational => "OperationalError",
                OracleErrorKind::ConnectionFailure => "ConnectionFailure",
                OracleErrorKind::QueryCancelled => "QueryCancelledError",
                OracleErrorKind::PoolExhausted => "PoolExhaustedError",
                OracleErrorKind::NotFound => "NotFoundError",
                OracleErrorKind::Data => "DataError",
                OracleErrorKind::Programming => "ProgrammingError",
                OracleErrorKind::Interface => "InterfaceError",
            };
            (cls, Some(c.sqlstate.to_string()))
        }
    }
}

fn encode_oracle_err(request_id: u64, err: &OracleError) -> Vec<u8> {
    let (cls, sqlstate) = oracle_error_class_and_sqlstate(err);
    encode_dbrpc_response_frame(
        &DbRpcEncodedResponse::error(request_id, cls, err.to_string()).with_sqlstate(sqlstate),
    )
}

fn encode_worker_reply(request_id: u64, result: Result<WorkerReply, OracleError>) -> Vec<u8> {
    match result {
        Ok(WorkerReply::QueryOutcome(outcome)) => {
            let resp = if outcome.columns.is_empty() {
                DbRpcEncodedResponse::ok_count(
                    request_id,
                    i64::try_from(outcome.rowcount).unwrap_or(i64::MAX),
                    None,
                )
            } else {
                let cols = outcome.columns.into_iter().map(|c| c.name).collect();
                let rows = outcome
                    .rows
                    .iter()
                    .map(|r| r.iter().map(oracle_cell_to_scalar).collect())
                    .collect();
                DbRpcEncodedResponse::ok_rows(
                    request_id,
                    i64::try_from(outcome.rowcount).unwrap_or(i64::MAX),
                    cols,
                    rows,
                )
            };
            encode_dbrpc_response_frame(&resp)
        }
        Ok(WorkerReply::RowCount(n)) => encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(request_id, i64::try_from(n).unwrap_or(i64::MAX), None),
        ),
        Ok(
            WorkerReply::Unit
            | WorkerReply::Bytes(_)
            | WorkerReply::ArrowIpc { .. }
            | WorkerReply::PipelineOutcomes(_),
        ) => encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(request_id, 0, None)),
        Err(err) => encode_oracle_err(request_id, &err),
    }
}

fn build_oracle_execute_command(norm_sql: String, params: BindArgs) -> WorkerCommand {
    if oracle_sql_returns_rows(&norm_sql) {
        WorkerCommand::Query {
            sql: norm_sql,
            params,
            out_binds: OutBindSpec::None,
            fetch_decimals: false,
            lowercase_column_names: true,
            max_rows: None,
        }
    } else {
        WorkerCommand::Execute {
            sql: norm_sql,
            params,
            out_binds: OutBindSpec::None,
            fetch_decimals: false,
            lowercase_column_names: true,
            suspend_on_success: false,
        }
    }
}

type PinnedOracleConn = Arc<StdMutex<Option<(u64, Arc<OraclePoolCore>, Arc<OracleWorkerHandle>)>>>;

#[derive(Clone, Copy)]
struct LeaseTarget {
    pool_id: u64,
    slot: u32,
    generation: u64,
}

enum PinnedOpControl {
    Keep,
    Take,
}

struct PinnedActionSpec {
    op_name: &'static str,
    allow_missing_or_unleased: bool,
    control: PinnedOpControl,
    cmd: WorkerCommand,
}

#[derive(Default)]
struct PinnedSlotState {
    high_water_gen: u64,
    begin_seq: u64,
    entry: Option<PinnedOracleConn>,
    active_break: Option<(u64, Arc<OracleBreakHandle>)>,
}

enum PinnedActionLookup {
    Missing {
        allow: bool,
    },
    Active {
        pinned_conn: Option<PinnedOracleConn>,
        evicted: Option<PinnedOracleConn>,
        newer_evicted: bool,
    },
    Stale,
}

struct UnpinnedBreakGuard<'a> {
    backend: &'a OracleBrokerBackend,
    pool_id: u64,
    token: u64,
}

impl Drop for UnpinnedBreakGuard<'_> {
    fn drop(&mut self) {
        self.backend
            .unregister_unpinned_break(self.pool_id, self.token);
    }
}

type UnpinnedOracleBreaks = HashMap<u64, HashMap<u64, (u32, u64, Arc<OracleBreakHandle>)>>;

/// Shared-memory broker backend managing broker-hosted Oracle pools (`DIALECT_TAG_ORACLE = 4`).
pub struct OracleBrokerBackend {
    pools: BrokerPoolRegistry<OraclePoolCore>,
    pinned: StdMutex<HashMap<(u64, u32), PinnedSlotState>>,
    next_cancel_id: AtomicU64,
    unpinned_breaks: StdMutex<UnpinnedOracleBreaks>,
}

impl Default for OracleBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl OracleBrokerBackend {
    /// Construct a new [`OracleBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            pools: BrokerPoolRegistry::new(),
            pinned: StdMutex::new(HashMap::new()),
            next_cancel_id: AtomicU64::new(1),
            unpinned_breaks: StdMutex::new(HashMap::new()),
        }
    }

    fn register_unpinned_break(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        handle: Arc<OracleBreakHandle>,
    ) -> UnpinnedBreakGuard<'_> {
        let token = self.next_cancel_id.fetch_add(1, Ordering::Relaxed);
        let mut guard = self
            .unpinned_breaks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .entry(pool_id)
            .or_default()
            .insert(token, (lease_slot, lease_generation, handle));
        UnpinnedBreakGuard {
            backend: self,
            pool_id,
            token,
        }
    }

    fn unregister_unpinned_break(&self, pool_id: u64, token: u64) {
        let mut guard = self
            .unpinned_breaks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pool_map) = guard.get_mut(&pool_id) {
            pool_map.remove(&token);
            if pool_map.is_empty() {
                guard.remove(&pool_id);
            }
        }
    }

    fn stale_generation_err() -> OracleError {
        OracleError::Interface("stale lease generation for active pinned transaction".to_string())
    }

    fn encode_stale_generation(&self, pool_id: u64, req: &DbRpcDecodedRequest) -> Vec<u8> {
        let expected = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(pool_id, req.lease_slot))
            .map_or(req.lease_generation, |s| s.high_water_gen);
        encode_stale_generation_err(
            req.request_id,
            req.lease_slot,
            expected,
            req.lease_generation,
        )
    }

    fn check_active_pinned_generation(
        &self,
        pool_id: u64,
        req: &DbRpcDecodedRequest,
        op_name: &'static str,
    ) -> Result<(), Vec<u8>> {
        let guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = guard.get(&(pool_id, req.lease_slot)) else {
            return Err(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "InterfaceError",
                format!("cannot {op_name}: no transaction is in progress"),
            )));
        };
        if req.lease_generation < state.high_water_gen {
            let expected = state.high_water_gen;
            drop(guard);
            return Err(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                expected,
                req.lease_generation,
            ));
        }
        if state.entry.is_none() || req.lease_generation != state.high_water_gen {
            return Err(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "InterfaceError",
                format!("cannot {op_name}: no transaction is in progress"),
            )));
        }
        Ok(())
    }

    fn has_pool(&self, pool_id: u64) -> bool {
        self.pools.get(pool_id).is_some()
    }

    fn begin_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(u64, Option<PinnedOracleConn>), ()> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = guard.entry((pool_id, lease_slot)).or_default();
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        state.high_water_gen = lease_generation;
        state.begin_seq = state.begin_seq.wrapping_add(1);
        state.active_break = None;
        Ok((state.begin_seq, state.entry.take()))
    }

    fn inspect_pinned_for_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<(u64, PinnedOracleConn)>, ()> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Ok(None);
        };
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        if let Some(entry) = state.entry.as_ref() {
            return Ok(Some((state.begin_seq, Arc::clone(entry))));
        }
        if lease_generation > state.high_water_gen {
            state.high_water_gen = lease_generation;
            state.begin_seq = state.begin_seq.wrapping_add(1);
        }
        Ok(None)
    }

    fn clear_stale_pinned_after_eviction(
        &self,
        pool_id: u64,
        lease_slot: u32,
        new_gen: u64,
        target: &PinnedOracleConn,
    ) {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(state) = guard.get_mut(&(pool_id, lease_slot)) {
            state.high_water_gen = state.high_water_gen.max(new_gen);
            state.begin_seq = state.begin_seq.wrapping_add(1);
            if state
                .entry
                .as_ref()
                .is_some_and(|existing| Arc::ptr_eq(existing, target))
            {
                state.entry = None;
                state.active_break = None;
            }
        }
    }

    fn error_on_drained_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> OracleError {
        let guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard
            .get(&(pool_id, lease_slot))
            .is_some_and(|state| lease_generation < state.high_water_gen)
        {
            Self::stale_generation_err()
        } else {
            OracleError::Interface("pinned transaction was closed or superseded".to_string())
        }
    }

    fn take_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedOracleConn,
    ) -> Option<PinnedOracleConn> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = guard.get_mut(&(pool_id, lease_slot))?;
        if state
            .entry
            .as_ref()
            .is_some_and(|existing| Arc::ptr_eq(existing, target))
        {
            state.active_break = None;
            state.entry.take()
        } else {
            None
        }
    }

    fn install_pinned_entry(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        begin_seq: u64,
        entry: PinnedOracleConn,
        break_handle: Arc<OracleBreakHandle>,
    ) -> Result<Option<PinnedOracleConn>, ()> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Err(());
        };
        if state.high_water_gen > lease_generation || state.begin_seq != begin_seq {
            return Err(());
        }
        state.active_break = Some((lease_generation, break_handle));
        Ok(state.entry.replace(entry))
    }

    fn drain_pool_pinned(&self, pool_id: u64) -> Vec<PinnedOracleConn> {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let keys: Vec<(u64, u32)> = guard
            .keys()
            .copied()
            .filter(|(pid, _)| *pid == pool_id)
            .collect();
        keys.into_iter()
            .filter_map(|k| guard.remove(&k).and_then(|state| state.entry))
            .collect()
    }

    fn rollback_and_release(
        pool: &OraclePoolCore,
        worker: &Arc<OracleWorkerHandle>,
        force_discard: bool,
    ) {
        let rb_err = worker.dispatch_sync(WorkerCommand::Rollback).is_err();
        let _ = pool.release_sync(worker, None, force_discard || rb_err);
    }

    fn release_pinned_entry(entry: Option<PinnedOracleConn>, force_discard: bool) {
        if let Some(pinned_conn) = entry {
            let mut guard = pinned_conn
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((_, pool, worker)) = guard.take() {
                drop(guard);
                Self::rollback_and_release(&pool, &worker, force_discard);
            }
        }
    }

    fn lookup_pinned_action(
        &self,
        target: &LeaseTarget,
        allow_missing_or_unleased: bool,
        control: &PinnedOpControl,
    ) -> PinnedActionLookup {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = guard.get_mut(&(target.pool_id, target.slot)) else {
            if allow_missing_or_unleased && target.generation > 0 {
                guard.insert(
                    (target.pool_id, target.slot),
                    PinnedSlotState {
                        high_water_gen: target.generation,
                        begin_seq: 1,
                        entry: None,
                        active_break: None,
                    },
                );
            }
            return PinnedActionLookup::Missing {
                allow: allow_missing_or_unleased,
            };
        };
        if state.high_water_gen > 0 && target.generation == 0 && allow_missing_or_unleased {
            return PinnedActionLookup::Missing { allow: true };
        }
        if target.generation < state.high_water_gen {
            return PinnedActionLookup::Stale;
        }
        if state.entry.is_none() {
            if allow_missing_or_unleased {
                if target.generation >= state.high_water_gen && target.generation > 0 {
                    state.high_water_gen = target.generation;
                    state.begin_seq = state.begin_seq.wrapping_add(1);
                }
                return PinnedActionLookup::Missing { allow: true };
            }
            return PinnedActionLookup::Missing { allow: false };
        }
        if target.generation > state.high_water_gen && state.high_water_gen > 0 {
            state.high_water_gen = target.generation;
            state.begin_seq = state.begin_seq.wrapping_add(1);
            state.active_break = None;
            let evicted = state.entry.take();
            return PinnedActionLookup::Active {
                pinned_conn: None,
                evicted,
                newer_evicted: true,
            };
        }
        let pinned_conn = match control {
            PinnedOpControl::Keep => state.entry.as_ref().map(Arc::clone),
            PinnedOpControl::Take => {
                state.active_break = None;
                state.entry.take()
            }
        };
        PinnedActionLookup::Active {
            pinned_conn,
            evicted: None,
            newer_evicted: false,
        }
    }

    fn run_pinned_action(
        &self,
        target: LeaseTarget,
        spec: PinnedActionSpec,
    ) -> Result<(), OracleError> {
        let PinnedActionSpec {
            op_name,
            allow_missing_or_unleased,
            control,
            cmd,
        } = spec;
        let lookup = self.lookup_pinned_action(&target, allow_missing_or_unleased, &control);
        match lookup {
            PinnedActionLookup::Missing { allow: true } => Ok(()),
            PinnedActionLookup::Missing { allow: false } => Err(OracleError::Interface(format!(
                "cannot {op_name}: no transaction is in progress"
            ))),
            PinnedActionLookup::Stale => Err(Self::stale_generation_err()),
            PinnedActionLookup::Active {
                evicted: Some(evicted),
                newer_evicted: true,
                ..
            } => {
                Self::release_pinned_entry(Some(evicted), false);
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(OracleError::Interface(format!(
                        "cannot {op_name}: no transaction is in progress for lease generation"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_conn: None, ..
            } => {
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(OracleError::Interface(format!(
                        "cannot {op_name}: no transaction is in progress"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_conn: Some(pinned_conn),
                ..
            } => {
                let mut guard = pinned_conn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(pinned_gen) = guard.as_ref().map(|(g, _, _)| *g) else {
                    return if allow_missing_or_unleased {
                        Ok(())
                    } else {
                        Err(OracleError::Interface(format!(
                            "cannot {op_name}: no transaction is in progress"
                        )))
                    };
                };
                if target.generation < pinned_gen {
                    return Err(Self::stale_generation_err());
                }
                match control {
                    PinnedOpControl::Keep => {
                        if let Some((_, _, worker)) = guard.as_ref() {
                            worker.dispatch_sync(cmd)?;
                        }
                        Ok(())
                    }
                    PinnedOpControl::Take => {
                        if let Some((_, pool, worker)) = guard.take() {
                            drop(guard);
                            let out = worker.dispatch_sync(cmd);
                            let discard = out.is_err();
                            let _ = pool.release_sync(&worker, None, discard);
                            out.map(|_| ())
                        } else {
                            Ok(())
                        }
                    }
                }
            }
        }
    }

    fn execute_maybe_pinned(
        &self,
        pool: &Arc<OraclePoolCore>,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        pinned: Option<(u64, PinnedOracleConn)>,
        cmd: WorkerCommand,
    ) -> Result<WorkerReply, OracleError> {
        if let Some((_, pinned_conn)) = pinned {
            let mut stale_to_evict: Option<(Arc<OraclePoolCore>, Arc<OracleWorkerHandle>)> = None;
            {
                let mut guard = pinned_conn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some((pinned_gen, _stale_pool, worker)) = guard.as_ref() {
                    if *pinned_gen == lease_generation {
                        return worker.dispatch_sync(cmd);
                    }
                    if lease_generation > *pinned_gen && *pinned_gen > 0 {
                        if let Some((_, sp, sw)) = guard.take() {
                            stale_to_evict = Some((sp, sw));
                        }
                    } else {
                        return Err(Self::stale_generation_err());
                    }
                } else {
                    drop(guard);
                    return Err(self.error_on_drained_execute(
                        pool_id,
                        lease_slot,
                        lease_generation,
                    ));
                }
            }
            if let Some((stale_pool, stale_worker)) = stale_to_evict {
                self.clear_stale_pinned_after_eviction(
                    pool_id,
                    lease_slot,
                    lease_generation,
                    &pinned_conn,
                );
                Self::rollback_and_release(&stale_pool, &stale_worker, false);
            }
        }

        let worker = pool.acquire_sync(OracleCheckoutRequest::default())?;
        let _unpinned_guard = self.register_unpinned_break(
            pool_id,
            lease_slot,
            lease_generation,
            Arc::clone(worker.break_handle()),
        );
        let res = worker.dispatch_sync(cmd);
        drop(_unpinned_guard);
        let _ = pool.release_sync(&worker, None, res.is_err());
        res
    }

    fn cancel_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(), ()> {
        let mut handles: Vec<Arc<OracleBreakHandle>> = Vec::new();
        if lease_generation == 0 {
            let guard = self
                .unpinned_breaks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(pool_map) = guard.get(&pool_id) {
                for (_, active_gen, bh) in pool_map.values() {
                    if *active_gen == 0 {
                        handles.push(Arc::clone(bh));
                    }
                }
            }
        } else {
            {
                let guard = self
                    .pinned
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(state) = guard.get(&(pool_id, lease_slot)) {
                    if lease_generation < state.high_water_gen {
                        return Err(());
                    }
                    if let Some((pinned_gen, bh)) = state.active_break.as_ref()
                        && *pinned_gen == lease_generation
                    {
                        handles.push(Arc::clone(bh));
                    }
                }
            }
            let guard = self
                .unpinned_breaks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(pool_map) = guard.get(&pool_id) {
                for (slot, active_gen, bh) in pool_map.values() {
                    if *slot == lease_slot && *active_gen > 0 && *active_gen <= lease_generation {
                        handles.push(Arc::clone(bh));
                    }
                }
            }
        }
        for bh in handles {
            bh.break_execution();
        }
        Ok(())
    }
}

impl BrokerEngineBackend for OracleBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_ORACLE
    }

    fn dialect_name(&self) -> &'static str {
        "oracle"
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        normalize_placeholders(sql, PlaceholderStyle::ColonNumbered)
    }
}

struct OracleDbrpcDispatch<'a> {
    backend: &'a OracleBrokerBackend,
    pool_id: u64,
}

impl OracleDbrpcDispatch<'_> {
    fn require_pool(&self) -> Result<Arc<OraclePoolCore>, String> {
        self.backend
            .pools
            .get(self.pool_id)
            .ok_or_else(|| format!("unknown pool id {}", self.pool_id))
    }
}

impl BrokerDbrpcHandler for OracleDbrpcDispatch<'_> {
    fn handle_execute(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let req_id = req.request_id;
        let raw_sql = req
            .sql
            .as_deref()
            .ok_or_else(|| "DBRPC Execute frame missing SQL".to_string())?;
        let (norm_sql, _) = self.backend.normalize_statement(raw_sql);
        let bind_args =
            BindArgs::Positional(req.params.iter().map(scalar_to_oracle_cell).collect());
        let cmd = build_oracle_execute_command(norm_sql, bind_args);
        let pinned = if req.lease_generation > 0 {
            match self.backend.inspect_pinned_for_execute(
                self.pool_id,
                req.lease_slot,
                req.lease_generation,
            ) {
                Ok(found) => found,
                Err(()) => return Ok(self.backend.encode_stale_generation(self.pool_id, req)),
            }
        } else {
            None
        };
        let result = self.backend.execute_maybe_pinned(
            &pool,
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
            pinned,
            cmd,
        );
        Ok(encode_worker_reply(req_id, result))
    }

    fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "NotSupportedError",
            "EXECUTE_MANY is not supported in Oracle broker pool",
        )))
    }

    fn handle_begin(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let req_id = req.request_id;
        if req.lease_generation == 0 {
            return Err("DBRPC Begin frame requires non-zero lease_generation".to_string());
        }
        let (begin_seq, previous) =
            match self
                .backend
                .begin_pinned_slot(self.pool_id, req.lease_slot, req.lease_generation)
            {
                Ok(res) => res,
                Err(()) => return Ok(self.backend.encode_stale_generation(self.pool_id, req)),
            };
        OracleBrokerBackend::release_pinned_entry(previous, false);

        let worker = match pool.acquire_sync(OracleCheckoutRequest::default()) {
            Ok(w) => w,
            Err(err) => return Ok(encode_oracle_err(req_id, &err)),
        };
        if let Err(err) = worker.dispatch_sync(WorkerCommand::Begin) {
            let _ = pool.release_sync(&worker, None, true);
            return Ok(encode_oracle_err(req_id, &err));
        }

        let break_handle = Arc::clone(worker.break_handle());
        let entry: PinnedOracleConn = Arc::new(StdMutex::new(Some((
            req.lease_generation,
            Arc::clone(&pool),
            worker,
        ))));
        let pool_alive = self.backend.has_pool(self.pool_id);
        let stale = if pool_alive {
            self.backend
                .install_pinned_entry(
                    self.pool_id,
                    req.lease_slot,
                    req.lease_generation,
                    begin_seq,
                    Arc::clone(&entry),
                    break_handle,
                )
                .ok()
        } else {
            None
        };
        let installed = stale.is_some();
        let stale_entry = stale.flatten();
        let pool_still_alive = installed && self.backend.has_pool(self.pool_id);
        let raced = if installed && !pool_still_alive {
            self.backend
                .take_pinned_if_same(self.pool_id, req.lease_slot, &entry)
        } else {
            None
        };
        let reject_entry = if !installed { Some(entry) } else { None };
        OracleBrokerBackend::release_pinned_entry(reject_entry, !pool_alive);
        OracleBrokerBackend::release_pinned_entry(raced, true);
        OracleBrokerBackend::release_pinned_entry(stale_entry, false);

        if !pool_alive || (installed && !pool_still_alive) {
            return Err(format!("unknown pool id {}", self.pool_id));
        }
        if !installed {
            return Ok(self.backend.encode_stale_generation(self.pool_id, req));
        }
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req_id, 0, None),
        ))
    }

    fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
            target,
            PinnedActionSpec {
                op_name: "COMMIT",
                allow_missing_or_unleased: false,
                control: PinnedOpControl::Take,
                cmd: WorkerCommand::Commit,
            },
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_oracle_err(req.request_id, &err)),
        }
    }

    fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
            target,
            PinnedActionSpec {
                op_name: "ROLLBACK",
                allow_missing_or_unleased: true,
                control: PinnedOpControl::Take,
                cmd: WorkerCommand::Rollback,
            },
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_oracle_err(req.request_id, &err)),
        }
    }

    fn handle_savepoint(&self, req: &DbRpcDecodedRequest, name: &str) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
            target,
            PinnedActionSpec {
                op_name: "SAVEPOINT",
                allow_missing_or_unleased: false,
                control: PinnedOpControl::Keep,
                cmd: WorkerCommand::Savepoint(name.to_owned()),
            },
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_oracle_err(req.request_id, &err)),
        }
    }

    fn handle_release_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        _name: &str,
    ) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        if let Err(err_frame) =
            self.backend
                .check_active_pinned_generation(self.pool_id, req, "RELEASE SAVEPOINT")
        {
            return Ok(err_frame);
        }
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "NotSupportedError",
            "Oracle does not support RELEASE SAVEPOINT",
        )))
    }

    fn handle_rollback_to_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
            target,
            PinnedActionSpec {
                op_name: "ROLLBACK TO SAVEPOINT",
                allow_missing_or_unleased: false,
                control: PinnedOpControl::Keep,
                cmd: WorkerCommand::RollbackToSavepoint(name.to_owned()),
            },
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_oracle_err(req.request_id, &err)),
        }
    }

    fn handle_fetch_chunk(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "DataError",
            "unknown or exhausted cursor for FETCH_CHUNK",
        )))
    }

    fn handle_cancel(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        if self
            .backend
            .cancel_pinned_slot(self.pool_id, req.lease_slot, req.lease_generation)
            .is_err()
        {
            return Ok(self.backend.encode_stale_generation(self.pool_id, req));
        }
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }

    fn handle_close(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }
}

impl BrokerPoolBackend for OracleBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        if max_size == 0 {
            return Err("Oracle pool max_size must be >= 1".to_string());
        }
        let cfg = parse_oracle_broker_dsn(dsn)?;
        let opts = OraclePoolOptions::validate(
            cfg,
            0,
            i64::from(max_size),
            30.0,
            10.0,
            30.0,
            3600.0,
            600.0,
            30.0,
        )
        .map_err(|e| e.to_string())?;
        let core = Arc::new(OraclePoolCore::new(opts));
        Ok(self.pools.register(core))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let dispatch = OracleDbrpcDispatch {
            backend: self,
            pool_id,
        };
        dispatch_dbrpc_request(&dispatch, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        let removed = self.pools.remove(pool_id);
        let unpinned: Vec<Arc<OracleBreakHandle>> = self
            .unpinned_breaks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&pool_id)
            .map(|m| m.into_values().map(|(_, _, bh)| bh).collect())
            .unwrap_or_default();
        for bh in unpinned {
            bh.break_execution();
        }
        let drained = self.drain_pool_pinned(pool_id);
        for pinned in drained {
            Self::release_pinned_entry(Some(pinned), true);
        }
        if let Some(pool) = removed {
            let _ = pool.close_sync();
        }
    }
}

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for Oracle (`DIALECT_TAG_ORACLE = 4`).
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(OracleBrokerBackend::new()))
}

#[pymodule(name = "_native", gil_used = false)]
pub fn _oracle(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", GIL_USED)?;
    m.add(
        "ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED",
        ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED,
    )?;
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add_class::<OracleColumn>()?;
    m.add_class::<OracleQueryResult>()?;
    m.add_class::<OraclePipelineOutcome>()?;
    m.add_class::<OracleNotification>()?;
    m.add_class::<AsyncOracleListener>()?;
    m.add_class::<SyncOracleListener>()?;
    m.add_class::<SyncOracleClient>()?;
    m.add_class::<AsyncOracleClient>()?;
    m.add_class::<SyncOraclePool>()?;
    m.add_class::<AsyncOraclePool>()?;
    m.add_class::<OracleOutBindVar>()?;
    cursor::register(m)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_pool_core() -> Arc<OraclePoolCore> {
        let cfg = parse_oracle_broker_dsn("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1").unwrap();
        let opts =
            OraclePoolOptions::validate(cfg, 0, 4, 5.0, 5.0, 5.0, 3600.0, 600.0, 30.0).unwrap();
        Arc::new(OraclePoolCore::new(opts))
    }

    fn spawn_test_worker(pool: &OraclePoolCore) -> Arc<OracleWorkerHandle> {
        let cfg = parse_oracle_broker_dsn("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1").unwrap();
        let _ = pool;
        Arc::new(OracleWorkerHandle::spawn(cfg).expect("spawn worker"))
    }

    #[test]
    fn watermark_rejects_suspended_begin_cancelled_by_rollback_and_drained_execute() {
        let backend = OracleBrokerBackend::new();
        let pool_id = 42u64;
        let slot = 0u32;

        let (seq_1, prev_1) = backend.begin_pinned_slot(pool_id, slot, 1).unwrap();
        assert!(prev_1.is_none());

        backend
            .run_pinned_action(
                LeaseTarget {
                    pool_id,
                    slot,
                    generation: 2,
                },
                PinnedActionSpec {
                    op_name: "ROLLBACK",
                    allow_missing_or_unleased: true,
                    control: PinnedOpControl::Take,
                    cmd: WorkerCommand::Rollback,
                },
            )
            .unwrap();

        let pool = test_pool_core();
        let worker = spawn_test_worker(&pool);
        let break_handle = Arc::clone(worker.break_handle());
        let dummy_conn: PinnedOracleConn =
            Arc::new(StdMutex::new(Some((1, Arc::clone(&pool), worker))));
        assert!(
            backend
                .install_pinned_entry(
                    pool_id,
                    slot,
                    1,
                    seq_1,
                    Arc::clone(&dummy_conn),
                    break_handle
                )
                .is_err()
        );
        OracleBrokerBackend::release_pinned_entry(Some(dummy_conn), true);

        let (seq_2, prev_2) = backend.begin_pinned_slot(pool_id, slot, 2).unwrap();
        assert!(prev_2.is_none());
        let worker_2 = spawn_test_worker(&pool);
        let break_2 = Arc::clone(worker_2.break_handle());
        let active_conn: PinnedOracleConn =
            Arc::new(StdMutex::new(Some((2, Arc::clone(&pool), worker_2))));
        assert!(
            backend
                .install_pinned_entry(pool_id, slot, 2, seq_2, Arc::clone(&active_conn), break_2)
                .is_ok()
        );

        let (_, inspected) = backend
            .inspect_pinned_for_execute(pool_id, slot, 2)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&inspected, &active_conn));

        backend.clear_stale_pinned_after_eviction(pool_id, slot, 3, &active_conn);
        let err = backend.error_on_drained_execute(pool_id, slot, 2);
        assert!(err.to_string().contains("stale lease generation"));
        OracleBrokerBackend::release_pinned_entry(Some(active_conn), true);
    }

    #[test]
    fn pinned_worker_cancel_eviction_and_close_pool_drain_contract() {
        let backend = OracleBrokerBackend::new();
        let pool_id = backend
            .open_pool("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1", 2)
            .expect("open pool");
        let pool = backend.pools.get(pool_id).expect("pool registered");

        let slot = 1u32;
        let (seq, prev) = backend.begin_pinned_slot(pool_id, slot, 1).unwrap();
        assert!(prev.is_none());

        let w1 = spawn_test_worker(&pool);
        w1.dispatch_sync(WorkerCommand::Begin).unwrap();
        assert!(w1.is_in_transaction());

        let break_1 = Arc::clone(w1.break_handle());
        let entry_1: PinnedOracleConn =
            Arc::new(StdMutex::new(Some((1, Arc::clone(&pool), Arc::clone(&w1)))));
        assert!(
            backend
                .install_pinned_entry(pool_id, slot, 1, seq, entry_1, break_1)
                .is_ok()
        );

        // Stale Cancel (gen=0 is no-op, while installing gen=2 first checks stale vs match).
        w1.break_handle().begin_operation();
        assert!(backend.cancel_pinned_slot(pool_id, slot, 1).is_ok());
        assert!(w1.break_handle().is_cancelled());
        w1.break_handle().end_operation();

        // Higher-gen Commit evicts gen=1 pinned worker, rolls it back, and rejects with specific error.
        let evict_err = backend
            .run_pinned_action(
                LeaseTarget {
                    pool_id,
                    slot,
                    generation: 2,
                },
                PinnedActionSpec {
                    op_name: "COMMIT",
                    allow_missing_or_unleased: false,
                    control: PinnedOpControl::Take,
                    cmd: WorkerCommand::Commit,
                },
            )
            .unwrap_err();
        assert!(
            evict_err
                .to_string()
                .contains("no transaction is in progress for lease generation")
        );
        assert!(!w1.is_in_transaction());
        assert!(backend.cancel_pinned_slot(pool_id, slot, 1).is_err());
        let _ = w1.close_sync();

        // Active pinned worker on gen=2 is drained, rolled back, and discarded on close_pool.
        let (seq_2, _) = backend.begin_pinned_slot(pool_id, slot, 2).unwrap();
        let w2 = spawn_test_worker(&pool);
        w2.dispatch_sync(WorkerCommand::Begin).unwrap();
        assert!(w2.is_in_transaction());
        let entry_2: PinnedOracleConn =
            Arc::new(StdMutex::new(Some((2, Arc::clone(&pool), Arc::clone(&w2)))));
        assert!(
            backend
                .install_pinned_entry(
                    pool_id,
                    slot,
                    2,
                    seq_2,
                    entry_2,
                    Arc::clone(w2.break_handle())
                )
                .is_ok()
        );

        backend.close_pool(pool_id);
        assert!(pool.is_closed());
        assert!(!w2.is_in_transaction());
        assert!(w2.is_closed());
        assert!(backend.pinned.lock().unwrap().is_empty());
    }

    #[test]
    fn unpinned_cancel_breaks_only_unpinned_workers_without_touching_pinned_slots() {
        let backend = OracleBrokerBackend::new();
        let pool_id = backend
            .open_pool("oracle://scott:tiger@127.0.0.1:1521/FREEPDB1", 3)
            .expect("open pool");
        let pool = backend.pools.get(pool_id).expect("pool registered");

        let pinned_worker = spawn_test_worker(&pool);
        pinned_worker.dispatch_sync(WorkerCommand::Begin).unwrap();
        let (seq, _) = backend.begin_pinned_slot(pool_id, 0, 1).unwrap();
        let entry: PinnedOracleConn = Arc::new(StdMutex::new(Some((
            1,
            Arc::clone(&pool),
            Arc::clone(&pinned_worker),
        ))));
        backend
            .install_pinned_entry(
                pool_id,
                0,
                1,
                seq,
                entry,
                Arc::clone(pinned_worker.break_handle()),
            )
            .unwrap();

        let unpinned_a = spawn_test_worker(&pool);
        let unpinned_b = spawn_test_worker(&pool);
        let _guard_a =
            backend.register_unpinned_break(pool_id, 0, 0, Arc::clone(unpinned_a.break_handle()));
        let _guard_b =
            backend.register_unpinned_break(pool_id, 1, 0, Arc::clone(unpinned_b.break_handle()));

        pinned_worker.break_handle().begin_operation();
        unpinned_a.break_handle().begin_operation();
        unpinned_b.break_handle().begin_operation();

        assert!(backend.cancel_pinned_slot(pool_id, 0, 0).is_ok());
        assert!(
            unpinned_a.break_handle().is_cancelled(),
            "unpinned worker A must be broken on gen=0 Cancel"
        );
        assert!(
            unpinned_b.break_handle().is_cancelled(),
            "unpinned worker B must be broken on gen=0 Cancel"
        );
        assert!(
            !pinned_worker.break_handle().is_cancelled(),
            "gen=0 Cancel must not disturb unrelated pinned slot"
        );

        pinned_worker.break_handle().end_operation();
        unpinned_a.break_handle().end_operation();
        unpinned_b.break_handle().end_operation();
        drop(_guard_a);
        drop(_guard_b);
        let _ = unpinned_a.close_sync();
        let _ = unpinned_b.close_sync();
        backend.close_pool(pool_id);
    }
}
