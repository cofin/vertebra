//! Shared-memory broker backend and PyCapsule entrypoint for SQLite.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use rusqlite::{Connection, InterruptHandle};
use vertebra_core::broker::DIALECT_TAG_SQLITE;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, normalize_shm_name, release_shm_arrow_frame,
    write_shm_arrow_region_unregistered,
};
use vertebra_db::broker_capsule::{BrokerEngineBackend, BrokerPoolBackend};
use vertebra_db::py_broker::{BrokerPoolRegistry, next_shm_name};
use vertebra_db::{
    DbRpcEncodedResponse, DbRpcScalar, PlaceholderStyle, decode_dbrpc_request_frame,
    encode_dbrpc_response_frame, new_broker_engine_pycapsule, normalize_placeholders,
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

fn validate_savepoint_name(raw: &str) -> Result<String, SqliteClientError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(SqliteClientError::programming(format!(
            "invalid SQLite savepoint identifier `{raw}`"
        )));
    }
    Ok(trimmed.to_string())
}

type PinnedSqliteConn = Arc<Mutex<Option<(u64, Connection)>>>;

#[derive(Clone, Copy)]
struct LeaseTarget {
    pool_id: u64,
    slot: u32,
    generation: u64,
}

#[derive(Clone)]
enum PinnedEntry {
    Dedicated(PinnedSqliteConn),
    Memory(u64),
}

#[derive(Default)]
struct PinnedSlotState {
    high_water_gen: u64,
    begin_seq: u64,
    entry: Option<PinnedEntry>,
    interrupt_handle: Option<(u64, Arc<InterruptHandle>)>,
}

enum PinnedActionControl {
    Keep,
    Take,
}

enum PinnedActionSql {
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
}

struct PinnedActionSpec {
    op_name: &'static str,
    allow_missing_or_unleased: bool,
    control: PinnedActionControl,
    sql_op: PinnedActionSql,
}

enum PinnedActionLookup {
    Missing {
        allow: bool,
    },
    Active {
        entry: Option<PinnedEntry>,
        evicted: Option<PinnedEntry>,
        newer_evicted: bool,
    },
    Stale,
}

/// Shared-memory broker backend for SQLite (`DIALECT_TAG_SQLITE = 3`).
pub struct SqliteBrokerBackend {
    pools: BrokerPoolRegistry<SqlitePool>,
    active_shm: Mutex<HashMap<String, (u64, Arc<ShmRegion>)>>,
    pinned: Mutex<HashMap<(u64, u32), PinnedSlotState>>,
    memory_gates: Mutex<HashMap<u64, Arc<Mutex<()>>>>,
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
            pools: BrokerPoolRegistry::new(),
            active_shm: Mutex::new(HashMap::new()),
            pinned: Mutex::new(HashMap::new()),
            memory_gates: Mutex::new(HashMap::new()),
        }
    }

    fn stale_generation_err() -> SqliteClientError {
        SqliteClientError::InvalidInput(
            "stale lease generation for active pinned transaction".to_string(),
        )
    }

    fn encode_sqlite_err(request_id: u64, err: &SqliteClientError) -> Vec<u8> {
        encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            request_id,
            sqlite_err_class(err),
            err.to_string(),
        ))
    }

    fn encode_stale_generation_err(request_id: u64) -> Vec<u8> {
        Self::encode_sqlite_err(request_id, &Self::stale_generation_err())
    }

    fn has_pool(&self, pool_id: u64) -> bool {
        self.pools.get(pool_id).is_some()
    }

    fn memory_gate(&self, pool_id: u64) -> Arc<Mutex<()>> {
        Arc::clone(
            self.memory_gates
                .lock()
                .entry(pool_id)
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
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

    fn rollback_and_drop_dedicated(entry: PinnedSqliteConn) {
        let mut guard = entry.lock();
        if let Some((_, conn)) = guard.take() {
            drop(guard);
            let _ = conn.execute_batch("ROLLBACK");
        }
    }

    fn release_pinned_entry(pool: &SqlitePool, entry: Option<PinnedEntry>) {
        if let Some(item) = entry {
            match item {
                PinnedEntry::Dedicated(conn_arc) => Self::rollback_and_drop_dedicated(conn_arc),
                PinnedEntry::Memory(_) => {
                    let _ = pool.rollback();
                }
            }
        }
    }

    fn begin_dedicated_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(u64, Option<PinnedEntry>), ()> {
        let mut guard = self.pinned.lock();
        let state = guard.entry((pool_id, lease_slot)).or_default();
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        state.high_water_gen = lease_generation;
        state.begin_seq = state.begin_seq.wrapping_add(1);
        state.interrupt_handle = None;
        Ok((state.begin_seq, state.entry.take()))
    }

    fn install_dedicated_entry(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        begin_seq: u64,
        entry: PinnedSqliteConn,
        interrupt_handle: Arc<InterruptHandle>,
    ) -> Result<Option<PinnedEntry>, ()> {
        let mut guard = self.pinned.lock();
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Err(());
        };
        if state.high_water_gen > lease_generation || state.begin_seq != begin_seq {
            return Err(());
        }
        state.interrupt_handle = Some((lease_generation, interrupt_handle));
        Ok(state.entry.replace(PinnedEntry::Dedicated(entry)))
    }

    fn take_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedSqliteConn,
    ) -> Option<PinnedEntry> {
        let mut guard = self.pinned.lock();
        let state = guard.get_mut(&(pool_id, lease_slot))?;
        if matches!(
            state.entry.as_ref(),
            Some(PinnedEntry::Dedicated(existing)) if Arc::ptr_eq(existing, target)
        ) {
            state.interrupt_handle = None;
            state.entry.take()
        } else {
            None
        }
    }

    fn inspect_dedicated_for_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<PinnedSqliteConn>, ()> {
        let mut guard = self.pinned.lock();
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Ok(None);
        };
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        if let Some(PinnedEntry::Dedicated(entry)) = state.entry.as_ref() {
            return Ok(Some(Arc::clone(entry)));
        }
        if lease_generation > state.high_water_gen {
            state.high_water_gen = lease_generation;
            state.begin_seq = state.begin_seq.wrapping_add(1);
        }
        Ok(None)
    }

    fn clear_stale_dedicated_after_eviction(
        &self,
        pool_id: u64,
        lease_slot: u32,
        new_gen: u64,
        target: &PinnedSqliteConn,
    ) {
        let mut guard = self.pinned.lock();
        if let Some(state) = guard.get_mut(&(pool_id, lease_slot)) {
            state.high_water_gen = state.high_water_gen.max(new_gen);
            state.begin_seq = state.begin_seq.wrapping_add(1);
            if matches!(
                state.entry.as_ref(),
                Some(PinnedEntry::Dedicated(existing)) if Arc::ptr_eq(existing, target)
            ) {
                state.entry = None;
                state.interrupt_handle = None;
            }
        }
    }

    fn error_on_drained_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> SqliteClientError {
        let guard = self.pinned.lock();
        if guard
            .get(&(pool_id, lease_slot))
            .is_some_and(|state| lease_generation < state.high_water_gen)
        {
            Self::stale_generation_err()
        } else {
            SqliteClientError::InvalidInput(
                "pinned transaction was closed or superseded".to_string(),
            )
        }
    }

    fn lookup_pinned_action(
        &self,
        target: &LeaseTarget,
        allow_missing_or_unleased: bool,
        control: &PinnedActionControl,
    ) -> PinnedActionLookup {
        let mut guard = self.pinned.lock();
        let Some(state) = guard.get_mut(&(target.pool_id, target.slot)) else {
            if allow_missing_or_unleased && target.generation > 0 {
                guard.insert(
                    (target.pool_id, target.slot),
                    PinnedSlotState {
                        high_water_gen: target.generation,
                        begin_seq: 1,
                        entry: None,
                        interrupt_handle: None,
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
            state.interrupt_handle = None;
            let evicted = state.entry.take();
            return PinnedActionLookup::Active {
                entry: None,
                evicted,
                newer_evicted: true,
            };
        }
        let entry = match control {
            PinnedActionControl::Keep => state.entry.clone(),
            PinnedActionControl::Take => {
                state.interrupt_handle = None;
                state.entry.take()
            }
        };
        PinnedActionLookup::Active {
            entry,
            evicted: None,
            newer_evicted: false,
        }
    }

    fn apply_pinned_sql_on_conn(
        conn: &mut Connection,
        sql_op: &PinnedActionSql,
    ) -> Result<(), SqliteClientError> {
        match sql_op {
            PinnedActionSql::Commit => {
                let res = conn
                    .execute_batch("COMMIT")
                    .map_err(SqliteClientError::from_rusqlite);
                if res.is_err() {
                    let _ = conn.execute_batch("ROLLBACK");
                }
                res
            }
            PinnedActionSql::Rollback => conn
                .execute_batch("ROLLBACK")
                .map_err(SqliteClientError::from_rusqlite),
            PinnedActionSql::Savepoint(ident) => {
                execute_on_conn(conn, &format!("SAVEPOINT \"{ident}\""), &BoundParams::Empty)
                    .map(|_| ())
            }
            PinnedActionSql::RollbackToSavepoint(ident) => execute_on_conn(
                conn,
                &format!("ROLLBACK TO SAVEPOINT \"{ident}\""),
                &BoundParams::Empty,
            )
            .map(|_| ()),
        }
    }

    fn apply_pinned_sql_on_pool(
        pool: &SqlitePool,
        sql_op: &PinnedActionSql,
    ) -> Result<(), SqliteClientError> {
        match sql_op {
            PinnedActionSql::Commit => {
                let res = pool.commit();
                if res.is_err() {
                    let _ = pool.rollback();
                }
                res
            }
            PinnedActionSql::Rollback => pool.rollback(),
            PinnedActionSql::Savepoint(ident) => pool
                .execute(format!("SAVEPOINT \"{ident}\""), BoundParams::Empty)
                .map(|_| ()),
            PinnedActionSql::RollbackToSavepoint(ident) => pool
                .execute(
                    format!("ROLLBACK TO SAVEPOINT \"{ident}\""),
                    BoundParams::Empty,
                )
                .map(|_| ()),
        }
    }

    fn run_pinned_action(
        &self,
        pool: &SqlitePool,
        target: LeaseTarget,
        spec: PinnedActionSpec,
    ) -> Result<(), SqliteClientError> {
        if pool.is_plain_in_memory() {
            let gate = self.memory_gate(target.pool_id);
            let _gate_guard = gate.lock();
            return self.run_pinned_action_locked(pool, target, spec);
        }
        self.run_pinned_action_locked(pool, target, spec)
    }

    fn run_pinned_action_locked(
        &self,
        pool: &SqlitePool,
        target: LeaseTarget,
        spec: PinnedActionSpec,
    ) -> Result<(), SqliteClientError> {
        let PinnedActionSpec {
            op_name,
            allow_missing_or_unleased,
            control,
            sql_op,
        } = spec;
        let lookup = self.lookup_pinned_action(&target, allow_missing_or_unleased, &control);
        match lookup {
            PinnedActionLookup::Missing { allow: true } => Ok(()),
            PinnedActionLookup::Missing { allow: false } => Err(SqliteClientError::programming(
                format!("cannot {op_name}: no transaction is in progress"),
            )),
            PinnedActionLookup::Stale => Err(Self::stale_generation_err()),
            PinnedActionLookup::Active {
                evicted: Some(evicted),
                newer_evicted: true,
                ..
            } => {
                Self::release_pinned_entry(pool, Some(evicted));
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(SqliteClientError::programming(format!(
                        "cannot {op_name}: no transaction is in progress for lease generation"
                    )))
                }
            }
            PinnedActionLookup::Active { entry: None, .. } => {
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(SqliteClientError::programming(format!(
                        "cannot {op_name}: no transaction is in progress"
                    )))
                }
            }
            PinnedActionLookup::Active {
                entry: Some(PinnedEntry::Dedicated(conn_arc)),
                ..
            } => {
                let mut guard = conn_arc.lock();
                let Some(pinned_gen) = guard.as_ref().map(|(g, _)| *g) else {
                    return if allow_missing_or_unleased {
                        Ok(())
                    } else {
                        Err(SqliteClientError::programming(format!(
                            "cannot {op_name}: no transaction is in progress"
                        )))
                    };
                };
                if target.generation < pinned_gen {
                    return Err(Self::stale_generation_err());
                }
                match control {
                    PinnedActionControl::Keep => {
                        if let Some((_, conn)) = guard.as_mut() {
                            Self::apply_pinned_sql_on_conn(conn, &sql_op)?;
                        }
                        Ok(())
                    }
                    PinnedActionControl::Take => {
                        if let Some((_, mut conn)) = guard.take() {
                            drop(guard);
                            Self::apply_pinned_sql_on_conn(&mut conn, &sql_op)
                        } else {
                            Ok(())
                        }
                    }
                }
            }
            PinnedActionLookup::Active {
                entry: Some(PinnedEntry::Memory(pinned_gen)),
                ..
            } => {
                if target.generation < pinned_gen {
                    return Err(Self::stale_generation_err());
                }
                Self::apply_pinned_sql_on_pool(pool, &sql_op)
            }
        }
    }

    fn cancel_pinned_slot(
        &self,
        pool: &SqlitePool,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(), ()> {
        let mut cancel_memory_pool = false;
        let handle = {
            let guard = self.pinned.lock();
            let Some(state) = guard.get(&(pool_id, lease_slot)) else {
                return Ok(());
            };
            if lease_generation < state.high_water_gen {
                return Err(());
            }
            if pool.is_plain_in_memory() {
                if matches!(
                    state.entry,
                    Some(PinnedEntry::Memory(pinned_gen)) if pinned_gen == lease_generation
                ) {
                    cancel_memory_pool = true;
                }
                None
            } else {
                state
                    .interrupt_handle
                    .as_ref()
                    .filter(|(pinned_gen, _)| *pinned_gen == lease_generation)
                    .map(|(_, h)| Arc::clone(h))
            }
        };
        if cancel_memory_pool {
            pool.cancel();
        } else if let Some(h) = handle {
            h.interrupt();
        }
        Ok(())
    }

    fn drain_pool_pinned(&self, pool_id: u64) -> Vec<PinnedEntry> {
        let mut guard = self.pinned.lock();
        let keys: Vec<(u64, u32)> = guard
            .keys()
            .copied()
            .filter(|(pid, _)| *pid == pool_id)
            .collect();
        keys.into_iter()
            .filter_map(|k| guard.remove(&k).and_then(|state| state.entry))
            .collect()
    }

    fn encode_arrow_payload(
        &self,
        pool_id: u64,
        request_id: u64,
        payload: Result<ArrowResultPayload, SqliteClientError>,
    ) -> Vec<u8> {
        match payload {
            Ok(ArrowResultPayload::Shm {
                shm_name,
                row_count,
                region,
                ..
            }) => {
                let retained_name = self.retain_shm(pool_id, &shm_name, region);
                encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_arrow_shm(
                    request_id,
                    row_count as i64,
                    Vec::new(),
                    retained_name,
                ))
            }
            Ok(ArrowResultPayload::Inline {
                ipc_bytes,
                row_count,
                ..
            }) => {
                let candidate = next_shm_name("/vtb_sqlite_bkr", '_');
                match write_shm_arrow_region_unregistered(&candidate, &ipc_bytes) {
                    Ok((name, _, region)) => {
                        let retained_name = self.retain_shm(pool_id, &name, region);
                        encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_arrow_shm(
                            request_id,
                            row_count as i64,
                            Vec::new(),
                            retained_name,
                        ))
                    }
                    Err(err) => encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                        request_id,
                        "OperationalError",
                        err,
                    )),
                }
            }
            Err(e) => Self::encode_sqlite_err(request_id, &e),
        }
    }

    fn encode_count_result(request_id: u64, result: Result<usize, SqliteClientError>) -> Vec<u8> {
        match result {
            Ok(affected) => encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(
                request_id,
                affected as i64,
                None,
            )),
            Err(e) => Self::encode_sqlite_err(request_id, &e),
        }
    }

    /// Retain `region` in the active SHM map until explicit release or backend/pool close.
    pub fn retain_shm(&self, pool_id: u64, shm_name: &str, region: Arc<ShmRegion>) -> String {
        let norm = normalize_shm_name(shm_name);
        ACTIVE_ARROW_SHM_REGIONS.insert(norm.clone(), Arc::clone(&region));
        self.active_shm
            .lock()
            .insert(norm.clone(), (pool_id, region));
        norm
    }

    /// Release and unlink a retained `VTBARROW` shared-memory segment by name.
    pub fn release_shm(&self, shm_name: &str) -> bool {
        let norm = normalize_shm_name(shm_name);
        let removed_local = self.active_shm.lock().remove(&norm);
        let removed_global = release_shm_arrow_frame(&norm);
        if let Some((_, region)) = removed_local {
            #[cfg(unix)]
            let _ = region.unlink_now();
            drop(region);
            true
        } else {
            removed_global
        }
    }

    /// Return the number of retained `VTBARROW` SHM segments currently held open.
    #[must_use]
    pub fn active_shm_count(&self) -> usize {
        self.active_shm.lock().len()
    }

    fn release_pool_shm(&self, pool_id: u64) {
        let names: Vec<String> = {
            let guard = self.active_shm.lock();
            guard
                .iter()
                .filter_map(|(k, (pid, _))| (*pid == pool_id).then_some(k.clone()))
                .collect()
        };
        for name in names {
            self.release_shm(&name);
        }
    }

    /// Close all pools and release all retained shared-memory segments.
    pub fn close(&self) {
        let drained: Vec<PinnedEntry> = self
            .pinned
            .lock()
            .drain()
            .filter_map(|(_, state)| state.entry)
            .collect();
        for entry in drained {
            if let PinnedEntry::Dedicated(conn_arc) = entry {
                Self::rollback_and_drop_dedicated(conn_arc);
            }
        }
        self.memory_gates.lock().clear();
        self.pools.clear();
        let shms: Vec<(String, Arc<ShmRegion>)> = self
            .active_shm
            .lock()
            .drain()
            .map(|(k, (_, region))| (k, region))
            .collect();
        for (name, region) in shms {
            let _ = release_shm_arrow_frame(&name);
            #[cfg(unix)]
            let _ = region.unlink_now();
            drop(region);
        }
    }
}

impl Drop for SqliteBrokerBackend {
    fn drop(&mut self) {
        self.close();
    }
}

impl BrokerEngineBackend for SqliteBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_SQLITE
    }

    fn dialect_name(&self) -> &'static str {
        "sqlite"
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        normalize_placeholders(sql, PlaceholderStyle::QuestionMark)
    }
}

impl BrokerPoolBackend for SqliteBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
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
        Ok(self.pools.register(pool))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let pool = self
            .pools
            .get(pool_id)
            .ok_or_else(|| format!("unknown SQLite broker pool_id {pool_id}"))?;

        let req = decode_dbrpc_request_frame(frame)
            .map_err(|e| format!("DBRPC request decode error: {e:?}"))?;

        match req.op {
            DbRpcOp::Begin => {
                if req.lease_generation == 0 {
                    return Err("DBRPC Begin frame requires non-zero lease_generation".to_string());
                }
                let mode = Self::parse_begin_mode(req.sql.as_deref(), pool.is_plain_in_memory());
                let begin_sql = match normalize_begin_sql(&mode) {
                    Ok(sql) => sql,
                    Err(e) => return Ok(Self::encode_sqlite_err(req.request_id, &e)),
                };
                if pool.is_plain_in_memory() {
                    let gate = self.memory_gate(pool_id);
                    let _gate_guard = gate.lock();
                    let previous = {
                        let mut guard = self.pinned.lock();
                        if guard
                            .get(&(pool_id, req.lease_slot))
                            .is_some_and(|state| req.lease_generation < state.high_water_gen)
                        {
                            return Ok(Self::encode_stale_generation_err(req.request_id));
                        }
                        let other_active = guard.iter().any(|((pid, slot), state)| {
                            *pid == pool_id && *slot != req.lease_slot && state.entry.is_some()
                        });
                        if other_active {
                            return Ok(Self::encode_sqlite_err(
                                req.request_id,
                                &SqliteClientError::operational(
                                    "cannot BEGIN on plain :memory: pool: another lease holds the active writer transaction",
                                ),
                            ));
                        }
                        let state = guard.entry((pool_id, req.lease_slot)).or_default();
                        state.high_water_gen = req.lease_generation;
                        state.begin_seq = state.begin_seq.wrapping_add(1);
                        state.entry.take()
                    };
                    if previous.is_some() {
                        let _ = pool.rollback();
                    }
                    return match pool.begin(mode) {
                        Ok(()) => {
                            if !self.has_pool(pool_id) {
                                let _ = pool.rollback();
                                return Err(format!("unknown SQLite broker pool_id {pool_id}"));
                            }
                            let mut guard = self.pinned.lock();
                            if let Some(state) = guard.get_mut(&(pool_id, req.lease_slot)) {
                                state.entry = Some(PinnedEntry::Memory(req.lease_generation));
                            }
                            Ok(encode_dbrpc_response_frame(
                                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                            ))
                        }
                        Err(e) => Ok(Self::encode_sqlite_err(req.request_id, &e)),
                    };
                }

                let (begin_seq, previous) = match self.begin_dedicated_slot(
                    pool_id,
                    req.lease_slot,
                    req.lease_generation,
                ) {
                    Ok(res) => res,
                    Err(()) => return Ok(Self::encode_stale_generation_err(req.request_id)),
                };
                Self::release_pinned_entry(&pool, previous);
                let conn = match pool.open_pinned_connection() {
                    Ok(conn) => conn,
                    Err(e) => return Ok(Self::encode_sqlite_err(req.request_id, &e)),
                };
                if let Err(err) = conn
                    .execute_batch(begin_sql)
                    .map_err(SqliteClientError::from_rusqlite)
                {
                    return Ok(Self::encode_sqlite_err(req.request_id, &err));
                }
                let interrupt_handle = Arc::new(conn.get_interrupt_handle());
                let entry = Arc::new(Mutex::new(Some((req.lease_generation, conn))));
                let pool_alive = self.has_pool(pool_id);
                let stale = if pool_alive {
                    self.install_dedicated_entry(
                        pool_id,
                        req.lease_slot,
                        req.lease_generation,
                        begin_seq,
                        Arc::clone(&entry),
                        interrupt_handle,
                    )
                    .ok()
                } else {
                    None
                };
                let installed = stale.is_some();
                let stale_entry = stale.flatten();
                let pool_still_alive = installed && self.has_pool(pool_id);
                let raced = if installed && !pool_still_alive {
                    self.take_pinned_if_same(pool_id, req.lease_slot, &entry)
                } else {
                    None
                };
                let reject_entry = if !installed {
                    Some(PinnedEntry::Dedicated(entry))
                } else {
                    None
                };
                Self::release_pinned_entry(&pool, reject_entry);
                Self::release_pinned_entry(&pool, raced);
                Self::release_pinned_entry(&pool, stale_entry);
                if !pool_alive || (installed && !pool_still_alive) {
                    return Err(format!("unknown SQLite broker pool_id {pool_id}"));
                }
                if !installed {
                    return Ok(Self::encode_stale_generation_err(req.request_id));
                }
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            DbRpcOp::Commit => {
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                return match self.run_pinned_action(
                    &pool,
                    target,
                    PinnedActionSpec {
                        op_name: "COMMIT",
                        allow_missing_or_unleased: false,
                        control: PinnedActionControl::Take,
                        sql_op: PinnedActionSql::Commit,
                    },
                ) {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    )),
                    Err(e) => Ok(Self::encode_sqlite_err(req.request_id, &e)),
                };
            }
            DbRpcOp::Rollback => {
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                let res = if let Some(sp) = req.savepoint.as_deref().filter(|s| !s.is_empty()) {
                    validate_savepoint_name(sp).and_then(|ident| {
                        self.run_pinned_action(
                            &pool,
                            target,
                            PinnedActionSpec {
                                op_name: "ROLLBACK TO SAVEPOINT",
                                allow_missing_or_unleased: false,
                                control: PinnedActionControl::Keep,
                                sql_op: PinnedActionSql::RollbackToSavepoint(ident),
                            },
                        )
                    })
                } else {
                    self.run_pinned_action(
                        &pool,
                        target,
                        PinnedActionSpec {
                            op_name: "ROLLBACK",
                            allow_missing_or_unleased: true,
                            control: PinnedActionControl::Take,
                            sql_op: PinnedActionSql::Rollback,
                        },
                    )
                };
                return match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    )),
                    Err(e) => Ok(Self::encode_sqlite_err(req.request_id, &e)),
                };
            }
            DbRpcOp::Savepoint => {
                let raw_sp = req
                    .savepoint
                    .as_deref()
                    .or(req.sql.as_deref())
                    .ok_or_else(|| "DBRPC Savepoint frame missing savepoint name".to_string())?;
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                let res = validate_savepoint_name(raw_sp).and_then(|ident| {
                    self.run_pinned_action(
                        &pool,
                        target,
                        PinnedActionSpec {
                            op_name: "SAVEPOINT",
                            allow_missing_or_unleased: false,
                            control: PinnedActionControl::Keep,
                            sql_op: PinnedActionSql::Savepoint(ident),
                        },
                    )
                });
                return match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    )),
                    Err(e) => Ok(Self::encode_sqlite_err(req.request_id, &e)),
                };
            }
            DbRpcOp::FetchChunk => {
                if let Some(shm_name) = req.savepoint.as_deref().or(req.sql.as_deref())
                    && !shm_name.trim().is_empty()
                {
                    self.release_shm(shm_name);
                }
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            DbRpcOp::Cancel => {
                if req.lease_generation == 0 {
                    pool.cancel();
                } else if self
                    .cancel_pinned_slot(&pool, pool_id, req.lease_slot, req.lease_generation)
                    .is_err()
                {
                    return Ok(Self::encode_stale_generation_err(req.request_id));
                }
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            DbRpcOp::Close => {
                self.close_pool(pool_id);
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            DbRpcOp::Execute | DbRpcOp::ExecuteMany => {}
        }

        let raw_sql = req
            .sql
            .as_deref()
            .ok_or_else(|| "DBRPC request frame missing SQL".to_string())?;
        let (norm_sql, _) = self.normalize_statement(raw_sql);
        let params = if req.params.is_empty() {
            BoundParams::Empty
        } else {
            BoundParams::Positional(req.params.iter().map(scalar_to_sqlite_value).collect())
        };

        let trimmed = norm_sql.trim_start();
        let upper = trimmed.to_ascii_uppercase();
        let is_query = req.op == DbRpcOp::Execute
            && (upper.starts_with("SELECT")
                || upper.starts_with("EXPLAIN")
                || upper.starts_with("WITH"));

        if pool.is_plain_in_memory() {
            let gate = self.memory_gate(pool_id);
            let _gate_guard = gate.lock();
            let is_mutating = !is_query || !pool.statement_facts(&norm_sql).read_only;
            let mut need_rollback = false;
            {
                let mut guard = self.pinned.lock();
                if req.lease_generation > 0
                    && guard
                        .get(&(pool_id, req.lease_slot))
                        .is_some_and(|state| req.lease_generation < state.high_water_gen)
                {
                    return Ok(Self::encode_stale_generation_err(req.request_id));
                }
                let mut is_owner = false;
                if req.lease_generation > 0
                    && let Some(state) = guard.get_mut(&(pool_id, req.lease_slot))
                {
                    if let Some(PinnedEntry::Memory(pinned_gen)) = state.entry {
                        if req.lease_generation == pinned_gen {
                            is_owner = true;
                        } else if req.lease_generation > pinned_gen {
                            state.entry = None;
                            state.high_water_gen = req.lease_generation;
                            state.begin_seq = state.begin_seq.wrapping_add(1);
                            need_rollback = true;
                        }
                    } else if req.lease_generation > state.high_water_gen {
                        state.high_water_gen = req.lease_generation;
                        state.begin_seq = state.begin_seq.wrapping_add(1);
                    }
                }
                if !is_owner && is_mutating {
                    let other_active = guard
                        .iter()
                        .any(|((pid, _), state)| *pid == pool_id && state.entry.is_some());
                    if other_active {
                        return Ok(Self::encode_sqlite_err(
                            req.request_id,
                            &SqliteClientError::operational(
                                "cannot execute mutating statement on plain :memory: pool while another lease holds an active transaction",
                            ),
                        ));
                    }
                }
            }
            if need_rollback {
                let _ = pool.rollback();
            }
            return if is_query {
                let payload = pool.select_to_arrow(norm_sql, params, 8192);
                Ok(self.encode_arrow_payload(pool_id, req.request_id, payload))
            } else {
                Ok(Self::encode_count_result(
                    req.request_id,
                    pool.execute(norm_sql, params),
                ))
            };
        }

        let pinned = if req.lease_generation > 0 {
            match self.inspect_dedicated_for_execute(pool_id, req.lease_slot, req.lease_generation)
            {
                Ok(found) => found,
                Err(()) => return Ok(Self::encode_stale_generation_err(req.request_id)),
            }
        } else {
            None
        };

        if let Some(pinned_conn) = pinned {
            let mut stale_to_evict: Option<Connection> = None;
            {
                let mut guard = pinned_conn.lock();
                if let Some((pinned_gen, conn)) = guard.as_mut() {
                    if *pinned_gen == req.lease_generation {
                        return if is_query {
                            let payload = select_to_arrow_on_conn(conn, &norm_sql, &params, 8192);
                            Ok(self.encode_arrow_payload(pool_id, req.request_id, payload))
                        } else {
                            Ok(Self::encode_count_result(
                                req.request_id,
                                execute_on_conn(conn, &norm_sql, &params),
                            ))
                        };
                    }
                    if req.lease_generation > *pinned_gen && *pinned_gen > 0 {
                        if let Some((_, c)) = guard.take() {
                            stale_to_evict = Some(c);
                        }
                    } else {
                        return Ok(Self::encode_stale_generation_err(req.request_id));
                    }
                } else {
                    drop(guard);
                    let err = self.error_on_drained_execute(
                        pool_id,
                        req.lease_slot,
                        req.lease_generation,
                    );
                    return Ok(Self::encode_sqlite_err(req.request_id, &err));
                }
            }
            if let Some(stale) = stale_to_evict {
                self.clear_stale_dedicated_after_eviction(
                    pool_id,
                    req.lease_slot,
                    req.lease_generation,
                    &pinned_conn,
                );
                let _ = stale.execute_batch("ROLLBACK");
            }
        }

        if is_query {
            let payload = pool.select_to_arrow(norm_sql, params, 8192);
            Ok(self.encode_arrow_payload(pool_id, req.request_id, payload))
        } else {
            Ok(Self::encode_count_result(
                req.request_id,
                pool.execute(norm_sql, params),
            ))
        }
    }

    fn close_pool(&self, pool_id: u64) {
        let removed = self.pools.remove(pool_id);
        self.memory_gates.lock().remove(&pool_id);
        let drained = self.drain_pool_pinned(pool_id);
        for entry in drained {
            match entry {
                PinnedEntry::Dedicated(conn_arc) => Self::rollback_and_drop_dedicated(conn_arc),
                PinnedEntry::Memory(_) => {
                    if let Some(ref pool) = removed {
                        let _ = pool.rollback();
                    }
                }
            }
        }
        if let Some(pool) = removed {
            pool.close();
        }
        self.release_pool_shm(pool_id);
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
    use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader};
    use vertebra_db::arrow_shm::read_shm_arrow_frame;

    fn make_dbrpc_frame(
        op: DbRpcOp,
        request_id: u64,
        sql: Option<&str>,
        savepoint: Option<&str>,
    ) -> Vec<u8> {
        let hdr = DbRpcHeader::new(op, request_id, 0, 1);
        let mut frame = Vec::new();
        frame.extend_from_slice(&hdr.encode());
        frame.push(0x99); // 9-element array
        frame.push(DBRPC_VERSION as u8);
        frame.push(op as u8);
        frame.push(request_id as u8);
        frame.push(0);
        frame.push(1);
        match sql {
            Some(s) => {
                let b = s.as_bytes();
                frame.push(0xd9);
                frame.push(b.len() as u8);
                frame.extend_from_slice(b);
            }
            None => frame.push(0xc0),
        }
        frame.push(0x90); // empty params
        match savepoint {
            Some(sp) => {
                let b = sp.as_bytes();
                frame.push(0xd9);
                frame.push(b.len() as u8);
                frame.extend_from_slice(b);
            }
            None => frame.push(0xc0),
        }
        frame.push(0); // chunk_rows
        frame
    }

    #[test]
    fn test_sqlite_broker_retains_shm_and_dispatches_control_ops_without_sql() {
        let backend = SqliteBrokerBackend::new();
        let pool_id = backend.open_pool(":memory:", 2).unwrap();

        // Control ops without `req.sql` must succeed instead of failing with missing SQL.
        let begin_resp = backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Begin, 1, None, None))
            .unwrap();
        assert!(!begin_resp.is_empty());

        let create_resp = backend
            .execute(
                pool_id,
                &make_dbrpc_frame(
                    DbRpcOp::Execute,
                    2,
                    Some("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)"),
                    None,
                ),
            )
            .unwrap();
        assert!(!create_resp.is_empty());

        let sp_resp = backend
            .execute(
                pool_id,
                &make_dbrpc_frame(DbRpcOp::Savepoint, 3, None, Some("sp1")),
            )
            .unwrap();
        assert!(!sp_resp.is_empty());

        backend
            .execute(
                pool_id,
                &make_dbrpc_frame(
                    DbRpcOp::Execute,
                    4,
                    Some("INSERT INTO items VALUES (1, 'discarded')"),
                    None,
                ),
            )
            .unwrap();

        backend
            .execute(
                pool_id,
                &make_dbrpc_frame(DbRpcOp::Rollback, 5, None, Some("sp1")),
            )
            .unwrap();

        backend
            .execute(
                pool_id,
                &make_dbrpc_frame(
                    DbRpcOp::Execute,
                    6,
                    Some("INSERT INTO items VALUES (2, 'kept')"),
                    None,
                ),
            )
            .unwrap();

        backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Commit, 7, None, None))
            .unwrap();

        // SELECT over DBRPC must retain the Arrow SHM region until explicit release or close.
        let sel_resp = backend
            .execute(
                pool_id,
                &make_dbrpc_frame(
                    DbRpcOp::Execute,
                    8,
                    Some("SELECT id, name FROM items"),
                    None,
                ),
            )
            .unwrap();
        assert_eq!(backend.active_shm_count(), 1);
        let shm_name = {
            let guard = backend.active_shm.lock();
            guard.keys().next().unwrap().clone()
        };
        assert!(!sel_resp.is_empty());
        let ipc = read_shm_arrow_frame(&shm_name).expect("SHM segment must remain attached");
        assert!(!ipc.is_empty());

        // Release via FetchChunk control frame with shm_name in savepoint.
        backend
            .execute(
                pool_id,
                &make_dbrpc_frame(DbRpcOp::FetchChunk, 9, None, Some(&shm_name)),
            )
            .unwrap();
        assert_eq!(backend.active_shm_count(), 0);

        backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Cancel, 10, None, None))
            .unwrap();
        backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Close, 11, None, None))
            .unwrap();
        assert!(backend.pools.is_empty());
    }

    #[test]
    fn test_same_gen_rollback_during_suspended_begin_bumps_begin_seq() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let db_path = dir.path().join("watermark.db");
        let backend = SqliteBrokerBackend::new();
        let pool_id = backend
            .open_pool(db_path.to_str().unwrap(), 2)
            .expect("open WAL pool");

        let (begin_seq, previous) = backend
            .begin_dedicated_slot(pool_id, 0, 1)
            .expect("begin_dedicated_slot");
        assert!(previous.is_none());

        let rb_resp = backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Rollback, 2, None, None))
            .expect("same-gen rollback during suspended begin");
        assert!(!rb_resp.is_empty());

        let pool = backend.pools.get(pool_id).unwrap();
        let conn = pool.open_pinned_connection().expect("open pinned conn");
        let interrupt_handle = Arc::new(conn.get_interrupt_handle());
        let entry = Arc::new(Mutex::new(Some((1, conn))));
        assert!(
            backend
                .install_dedicated_entry(pool_id, 0, 1, begin_seq, entry, interrupt_handle)
                .is_err(),
            "suspended Begin must not install zombie pin after same-generation Rollback(None)"
        );

        let guard = backend.pinned.lock();
        let state = guard.get(&(pool_id, 0)).unwrap();
        assert!(state.entry.is_none());
        assert!(state.interrupt_handle.is_none());
        drop(guard);

        backend.close_pool(pool_id);
    }
}
