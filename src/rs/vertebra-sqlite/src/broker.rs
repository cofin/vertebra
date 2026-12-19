//! Shared-memory broker backend and PyCapsule entrypoint for SQLite.

use std::collections::{HashMap, VecDeque};
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use rusqlite::{Connection, InterruptHandle};
use vertebra_core::broker::DIALECT_TAG_SQLITE;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, normalize_shm_name, read_shm_arrow_frame, release_shm_arrow_frame,
    write_shm_arrow_region_unregistered,
};
use vertebra_db::broker_capsule::{BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend};
use vertebra_db::py_broker::{BrokerPoolRegistry, next_shm_name};
use vertebra_db::{
    DbRpcDecodedRequest, DbRpcEncodedResponse, DbRpcScalar, PlaceholderStyle,
    dispatch_dbrpc_request, encode_dbrpc_response_frame, encode_stale_generation_err,
    new_broker_engine_pycapsule, normalize_placeholders,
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

fn serialize_arrow_page(
    schema: &SchemaRef,
    batch: Option<&RecordBatch>,
) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, schema.as_ref())
        .map_err(|e| format!("failed to initialize Arrow IPC page writer: {e}"))?;
    if let Some(b) = batch {
        writer
            .write(b)
            .map_err(|e| format!("failed to write Arrow IPC page batch: {e}"))?;
    }
    writer
        .finish()
        .map_err(|e| format!("failed to finish Arrow IPC page writer: {e}"))?;
    Ok(buf)
}

fn split_ipc_into_pages(
    ipc_bytes: &[u8],
    chunk_rows: usize,
) -> Result<(SchemaRef, VecDeque<RecordBatch>), String> {
    let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None)
        .map_err(|e| format!("failed to read Arrow IPC stream for paging: {e}"))?;
    let schema = reader.schema();
    let mut pages = VecDeque::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| format!("failed to decode Arrow IPC batch: {e}"))?;
        let total = batch.num_rows();
        if total == 0 {
            continue;
        }
        let mut offset = 0usize;
        while offset < total {
            let take = (total - offset).min(chunk_rows);
            pages.push_back(batch.slice(offset, take));
            offset += take;
        }
    }
    Ok((schema, pages))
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
    ReleaseSavepoint(String),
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

type SqliteCursorKey = (u64, u32, u64, u64);

struct ArrowPageCursor {
    current_shm: String,
    schema: Option<SchemaRef>,
    columns: Vec<String>,
    remaining: VecDeque<RecordBatch>,
    chunk_rows: usize,
}

/// Shared-memory broker backend for SQLite (`DIALECT_TAG_SQLITE = 3`).
pub struct SqliteBrokerBackend {
    pools: BrokerPoolRegistry<SqlitePool>,
    active_shm: Mutex<HashMap<String, (u64, Arc<ShmRegion>)>>,
    arrow_cursors: Mutex<HashMap<SqliteCursorKey, ArrowPageCursor>>,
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
            arrow_cursors: Mutex::new(HashMap::new()),
            pinned: Mutex::new(HashMap::new()),
            memory_gates: Mutex::new(HashMap::new()),
        }
    }

    fn stale_generation_err() -> SqliteClientError {
        SqliteClientError::operational("stale lease generation for active pinned transaction")
    }

    fn encode_sqlite_err(request_id: u64, err: &SqliteClientError) -> Vec<u8> {
        encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::error(request_id, sqlite_err_class(err), err.to_string())
                .with_sqlstate(err.sqlstate().map(ToOwned::to_owned)),
        )
    }

    fn encode_stale_generation(req: &DbRpcDecodedRequest, expected: u64) -> Vec<u8> {
        encode_stale_generation_err(
            req.request_id,
            req.lease_slot,
            expected,
            req.lease_generation,
        )
    }

    fn check_not_stale_generation(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(), u64> {
        if lease_generation == 0 {
            return Ok(());
        }
        let guard = self.pinned.lock();
        if let Some(state) = guard.get(&(pool_id, lease_slot))
            && lease_generation < state.high_water_gen
        {
            return Err(state.high_water_gen);
        }
        Ok(())
    }

    fn retire_cursors_below(&self, pool_id: u64, lease_slot: u32, min_generation: u64) {
        if min_generation == 0 {
            return;
        }
        let shms_to_release: Vec<String> = {
            let mut cursors = self.arrow_cursors.lock();
            let keys: Vec<SqliteCursorKey> = cursors
                .keys()
                .copied()
                .filter(|&(pid, slot, generation, _)| {
                    pid == pool_id
                        && slot == lease_slot
                        && generation > 0
                        && generation < min_generation
                })
                .collect();
            keys.into_iter()
                .filter_map(|k| cursors.remove(&k).map(|c| c.current_shm))
                .collect()
        };
        for name in shms_to_release {
            self.release_shm(&name);
        }
    }

    fn cancel_cursors(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        request_id: u64,
    ) {
        let shms_to_release: Vec<String> = {
            let mut cursors = self.arrow_cursors.lock();
            if let Some(cursor) =
                cursors.remove(&(pool_id, lease_slot, lease_generation, request_id))
            {
                vec![cursor.current_shm]
            } else {
                let keys: Vec<SqliteCursorKey> = cursors
                    .keys()
                    .copied()
                    .filter(|&(pid, slot, generation, _)| {
                        pid == pool_id
                            && slot == lease_slot
                            && if lease_generation > 0 {
                                generation > 0 && generation <= lease_generation
                            } else {
                                generation == 0
                            }
                    })
                    .collect();
                keys.into_iter()
                    .filter_map(|k| cursors.remove(&k).map(|c| c.current_shm))
                    .collect()
            }
        };
        for name in shms_to_release {
            self.release_shm(&name);
        }
    }

    fn close_cursor(&self, key: SqliteCursorKey) {
        let removed = self.arrow_cursors.lock().remove(&key);
        if let Some(cursor) = removed {
            self.release_shm(&cursor.current_shm);
        }
    }

    fn drain_pool_cursors(&self, pool_id: u64) {
        let shms: Vec<String> = {
            let mut cursors = self.arrow_cursors.lock();
            let keys: Vec<SqliteCursorKey> = cursors
                .keys()
                .copied()
                .filter(|&(pid, _, _, _)| pid == pool_id)
                .collect();
            keys.into_iter()
                .filter_map(|k| cursors.remove(&k).map(|c| c.current_shm))
                .collect()
        };
        for name in shms {
            self.release_shm(&name);
        }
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
        let out = (state.begin_seq, state.entry.take());
        drop(guard);
        self.retire_cursors_below(pool_id, lease_slot, lease_generation);
        Ok(out)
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
            if lease_generation > 0 {
                drop(guard);
                self.retire_cursors_below(pool_id, lease_slot, lease_generation);
            }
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
            drop(guard);
            self.retire_cursors_below(pool_id, lease_slot, lease_generation);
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
        drop(guard);
        self.retire_cursors_below(pool_id, lease_slot, new_gen);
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
                drop(guard);
                self.retire_cursors_below(target.pool_id, target.slot, target.generation);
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
                    drop(guard);
                    self.retire_cursors_below(target.pool_id, target.slot, target.generation);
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
            drop(guard);
            self.retire_cursors_below(target.pool_id, target.slot, target.generation);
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
            PinnedActionSql::ReleaseSavepoint(ident) => execute_on_conn(
                conn,
                &format!("RELEASE SAVEPOINT \"{ident}\""),
                &BoundParams::Empty,
            )
            .map(|_| ()),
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
            PinnedActionSql::ReleaseSavepoint(ident) => pool
                .execute(format!("RELEASE SAVEPOINT \"{ident}\""), BoundParams::Empty)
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
        req: &DbRpcDecodedRequest,
        payload: Result<ArrowResultPayload, SqliteClientError>,
    ) -> Vec<u8> {
        let key = (
            pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        let payload = match payload {
            Ok(p) => p,
            Err(e) => return Self::encode_sqlite_err(req.request_id, &e),
        };

        if req.chunk_rows == 0 {
            let (retained_name, row_count, cols) = match payload {
                ArrowResultPayload::Shm {
                    shm_name,
                    row_count,
                    region,
                    ..
                } => (
                    self.retain_shm(pool_id, &shm_name, region),
                    row_count,
                    Vec::new(),
                ),
                ArrowResultPayload::Inline {
                    ipc_bytes,
                    row_count,
                    columns,
                } => {
                    let candidate = next_shm_name("/vtb_sqlite_bkr", '_');
                    match write_shm_arrow_region_unregistered(&candidate, &ipc_bytes) {
                        Ok((name, _, region)) => {
                            (self.retain_shm(pool_id, &name, region), row_count, columns)
                        }
                        Err(err) => {
                            return encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                                req.request_id,
                                "OperationalError",
                                err,
                            ));
                        }
                    }
                }
            };
            let prev = self.arrow_cursors.lock().insert(
                key,
                ArrowPageCursor {
                    current_shm: retained_name.clone(),
                    schema: None,
                    columns: cols.clone(),
                    remaining: VecDeque::new(),
                    chunk_rows: 0,
                },
            );
            if let Some(old) = prev {
                self.release_shm(&old.current_shm);
            }
            return encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_arrow_shm(
                    req.request_id,
                    i64::try_from(row_count).unwrap_or(i64::MAX),
                    cols,
                    retained_name,
                )
                .with_has_more(false),
            );
        }

        let chunk_size = usize::try_from(req.chunk_rows).unwrap_or(usize::MAX).max(1);
        let ipc_bytes = match payload {
            ArrowResultPayload::Inline { ipc_bytes, .. } => ipc_bytes,
            ArrowResultPayload::Shm {
                shm_name, region, ..
            } => {
                let norm = self.retain_shm(pool_id, &shm_name, region);
                let read_res = read_shm_arrow_frame(&norm);
                self.release_shm(&norm);
                match read_res {
                    Ok(bytes) => bytes,
                    Err(err) => {
                        return encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                            req.request_id,
                            "OperationalError",
                            err,
                        ));
                    }
                }
            }
        };

        let (schema, mut pages) = match split_ipc_into_pages(&ipc_bytes, chunk_size) {
            Ok(split) => split,
            Err(err) => {
                return encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "DataError",
                    err,
                ));
            }
        };
        let cols: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let first_batch = pages.pop_front();
        let page_rows = first_batch.as_ref().map_or(0, RecordBatch::num_rows);
        let page_ipc = match serialize_arrow_page(&schema, first_batch.as_ref()) {
            Ok(bytes) => bytes,
            Err(err) => {
                return encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "OperationalError",
                    err,
                ));
            }
        };
        let candidate = next_shm_name("/vtb_sqlite_bkr", '_');
        let retained_name = match write_shm_arrow_region_unregistered(&candidate, &page_ipc) {
            Ok((name, _, region)) => self.retain_shm(pool_id, &name, region),
            Err(err) => {
                return encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "OperationalError",
                    err,
                ));
            }
        };
        let has_more = !pages.is_empty();
        let prev = self.arrow_cursors.lock().insert(
            key,
            ArrowPageCursor {
                current_shm: retained_name.clone(),
                schema: Some(schema),
                columns: cols.clone(),
                remaining: pages,
                chunk_rows: chunk_size,
            },
        );
        if let Some(old) = prev {
            self.release_shm(&old.current_shm);
        }
        encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_arrow_shm(
                req.request_id,
                i64::try_from(page_rows).unwrap_or(i64::MAX),
                cols,
                retained_name,
            )
            .with_has_more(has_more),
        )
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
        self.arrow_cursors.lock().clear();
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

struct SqliteDbrpcDispatch<'a> {
    backend: &'a SqliteBrokerBackend,
    pool_id: u64,
}

impl SqliteDbrpcDispatch<'_> {
    fn require_pool(&self) -> Result<Arc<SqlitePool>, String> {
        self.backend
            .pools
            .get(self.pool_id)
            .ok_or_else(|| format!("unknown SQLite broker pool_id {}", self.pool_id))
    }

    fn execute_sql_request(
        &self,
        req: &DbRpcDecodedRequest,
        allow_query: bool,
    ) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let raw_sql = req
            .sql
            .as_deref()
            .ok_or_else(|| "DBRPC request frame missing SQL".to_string())?;
        let (exec_sql, params) = if let Some(named_map) = req.named_params.as_ref() {
            let pairs: HashMap<String, SqliteValue> = named_map
                .iter()
                .map(|(k, v)| (k.clone(), scalar_to_sqlite_value(v)))
                .collect();
            (raw_sql.to_owned(), BoundParams::Named(pairs))
        } else {
            let (norm_sql, _) = self.backend.normalize_statement(raw_sql);
            let bound = if req.params.is_empty() {
                BoundParams::Empty
            } else {
                BoundParams::Positional(req.params.iter().map(scalar_to_sqlite_value).collect())
            };
            (norm_sql, bound)
        };

        let trimmed = exec_sql.trim_start();
        let upper = trimmed.to_ascii_uppercase();
        let is_query = allow_query
            && (upper.starts_with("SELECT")
                || upper.starts_with("EXPLAIN")
                || upper.starts_with("WITH"));
        let batch_size = if req.chunk_rows > 0 {
            usize::try_from(req.chunk_rows)
                .unwrap_or(8192)
                .clamp(1, 8192)
        } else {
            8192
        };

        if pool.is_plain_in_memory() {
            let gate = self.backend.memory_gate(self.pool_id);
            let _gate_guard = gate.lock();
            let is_mutating = !is_query || !pool.statement_facts(&exec_sql).read_only;
            let mut need_rollback = false;
            let mut retire_gen = 0u64;
            {
                let mut guard = self.backend.pinned.lock();
                if req.lease_generation > 0
                    && let Some(state) = guard.get(&(self.pool_id, req.lease_slot))
                    && req.lease_generation < state.high_water_gen
                {
                    return Ok(SqliteBrokerBackend::encode_stale_generation(
                        req,
                        state.high_water_gen,
                    ));
                }
                let mut is_owner = false;
                if req.lease_generation > 0
                    && let Some(state) = guard.get_mut(&(self.pool_id, req.lease_slot))
                {
                    if let Some(PinnedEntry::Memory(pinned_gen)) = state.entry {
                        if req.lease_generation == pinned_gen {
                            is_owner = true;
                        } else if req.lease_generation > pinned_gen {
                            state.entry = None;
                            state.high_water_gen = req.lease_generation;
                            state.begin_seq = state.begin_seq.wrapping_add(1);
                            need_rollback = true;
                            retire_gen = req.lease_generation;
                        }
                    } else if req.lease_generation > state.high_water_gen {
                        state.high_water_gen = req.lease_generation;
                        state.begin_seq = state.begin_seq.wrapping_add(1);
                        retire_gen = req.lease_generation;
                    }
                } else if req.lease_generation > 0 {
                    retire_gen = req.lease_generation;
                }
                if !is_owner && is_mutating {
                    let other_active = guard
                        .iter()
                        .any(|((pid, _), state)| *pid == self.pool_id && state.entry.is_some());
                    if other_active {
                        return Ok(SqliteBrokerBackend::encode_sqlite_err(
                            req.request_id,
                            &SqliteClientError::operational(
                                "cannot execute mutating statement on plain :memory: pool while another lease holds an active transaction",
                            ),
                        ));
                    }
                }
            }
            if retire_gen > 0 {
                self.backend
                    .retire_cursors_below(self.pool_id, req.lease_slot, retire_gen);
            }
            if need_rollback {
                let _ = pool.rollback();
            }
            return if is_query {
                let payload = pool.select_to_arrow(exec_sql, params, batch_size);
                Ok(self
                    .backend
                    .encode_arrow_payload(self.pool_id, req, payload))
            } else {
                Ok(SqliteBrokerBackend::encode_count_result(
                    req.request_id,
                    pool.execute(exec_sql, params),
                ))
            };
        }

        let pinned = if req.lease_generation > 0 {
            match self.backend.inspect_dedicated_for_execute(
                self.pool_id,
                req.lease_slot,
                req.lease_generation,
            ) {
                Ok(found) => found,
                Err(()) => {
                    let expected = self
                        .backend
                        .check_not_stale_generation(
                            self.pool_id,
                            req.lease_slot,
                            req.lease_generation,
                        )
                        .err()
                        .unwrap_or(req.lease_generation);
                    return Ok(SqliteBrokerBackend::encode_stale_generation(req, expected));
                }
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
                            let payload =
                                select_to_arrow_on_conn(conn, &exec_sql, &params, batch_size);
                            Ok(self
                                .backend
                                .encode_arrow_payload(self.pool_id, req, payload))
                        } else {
                            Ok(SqliteBrokerBackend::encode_count_result(
                                req.request_id,
                                execute_on_conn(conn, &exec_sql, &params),
                            ))
                        };
                    }
                    if req.lease_generation > *pinned_gen && *pinned_gen > 0 {
                        if let Some((_, c)) = guard.take() {
                            stale_to_evict = Some(c);
                        }
                    } else {
                        return Ok(SqliteBrokerBackend::encode_stale_generation(
                            req,
                            *pinned_gen,
                        ));
                    }
                } else {
                    drop(guard);
                    let err = self.backend.error_on_drained_execute(
                        self.pool_id,
                        req.lease_slot,
                        req.lease_generation,
                    );
                    return Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &err));
                }
            }
            if let Some(stale) = stale_to_evict {
                self.backend.clear_stale_dedicated_after_eviction(
                    self.pool_id,
                    req.lease_slot,
                    req.lease_generation,
                    &pinned_conn,
                );
                let _ = stale.execute_batch("ROLLBACK");
            }
        }

        if is_query {
            let payload = pool.select_to_arrow(exec_sql, params, batch_size);
            Ok(self
                .backend
                .encode_arrow_payload(self.pool_id, req, payload))
        } else {
            Ok(SqliteBrokerBackend::encode_count_result(
                req.request_id,
                pool.execute(exec_sql, params),
            ))
        }
    }
}

impl BrokerDbrpcHandler for SqliteDbrpcDispatch<'_> {
    fn supports_named_params(&self) -> bool {
        true
    }

    fn handle_execute(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        self.execute_sql_request(req, true)
    }

    fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        if req.named_params.is_some() {
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "NotSupportedError",
                "EXECUTE_MANY does not support named parameters",
            )));
        }
        self.execute_sql_request(req, false)
    }

    fn handle_begin(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        if req.lease_generation == 0 {
            return Err("DBRPC Begin frame requires non-zero lease_generation".to_string());
        }
        let mode =
            SqliteBrokerBackend::parse_begin_mode(req.sql.as_deref(), pool.is_plain_in_memory());
        let begin_sql = match normalize_begin_sql(&mode) {
            Ok(sql) => sql,
            Err(e) => return Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &e)),
        };
        if pool.is_plain_in_memory() {
            let gate = self.backend.memory_gate(self.pool_id);
            let _gate_guard = gate.lock();
            let previous = {
                let mut guard = self.backend.pinned.lock();
                if let Some(state) = guard.get(&(self.pool_id, req.lease_slot))
                    && req.lease_generation < state.high_water_gen
                {
                    return Ok(SqliteBrokerBackend::encode_stale_generation(
                        req,
                        state.high_water_gen,
                    ));
                }
                let other_active = guard.iter().any(|((pid, slot), state)| {
                    *pid == self.pool_id && *slot != req.lease_slot && state.entry.is_some()
                });
                if other_active {
                    return Ok(SqliteBrokerBackend::encode_sqlite_err(
                        req.request_id,
                        &SqliteClientError::operational(
                            "cannot BEGIN on plain :memory: pool: another lease holds the active writer transaction",
                        ),
                    ));
                }
                let state = guard.entry((self.pool_id, req.lease_slot)).or_default();
                state.high_water_gen = req.lease_generation;
                state.begin_seq = state.begin_seq.wrapping_add(1);
                state.entry.take()
            };
            self.backend
                .retire_cursors_below(self.pool_id, req.lease_slot, req.lease_generation);
            if previous.is_some() {
                let _ = pool.rollback();
            }
            return match pool.begin(mode) {
                Ok(()) => {
                    if !self.backend.has_pool(self.pool_id) {
                        let _ = pool.rollback();
                        return Err(format!("unknown SQLite broker pool_id {}", self.pool_id));
                    }
                    let mut guard = self.backend.pinned.lock();
                    if let Some(state) = guard.get_mut(&(self.pool_id, req.lease_slot)) {
                        state.entry = Some(PinnedEntry::Memory(req.lease_generation));
                    }
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    ))
                }
                Err(e) => Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &e)),
            };
        }

        let (begin_seq, previous) = match self.backend.begin_dedicated_slot(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
        ) {
            Ok(res) => res,
            Err(()) => {
                let expected = self
                    .backend
                    .check_not_stale_generation(self.pool_id, req.lease_slot, req.lease_generation)
                    .err()
                    .unwrap_or(req.lease_generation);
                return Ok(SqliteBrokerBackend::encode_stale_generation(req, expected));
            }
        };
        SqliteBrokerBackend::release_pinned_entry(&pool, previous);
        let conn = match pool.open_pinned_connection() {
            Ok(conn) => conn,
            Err(e) => return Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &e)),
        };
        if let Err(err) = conn
            .execute_batch(begin_sql)
            .map_err(SqliteClientError::from_rusqlite)
        {
            return Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &err));
        }
        let interrupt_handle = Arc::new(conn.get_interrupt_handle());
        let entry = Arc::new(Mutex::new(Some((req.lease_generation, conn))));
        let pool_alive = self.backend.has_pool(self.pool_id);
        let stale = if pool_alive {
            self.backend
                .install_dedicated_entry(
                    self.pool_id,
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
        let pool_still_alive = installed && self.backend.has_pool(self.pool_id);
        let raced = if installed && !pool_still_alive {
            self.backend
                .take_pinned_if_same(self.pool_id, req.lease_slot, &entry)
        } else {
            None
        };
        let reject_entry = if !installed {
            Some(PinnedEntry::Dedicated(entry))
        } else {
            None
        };
        SqliteBrokerBackend::release_pinned_entry(&pool, reject_entry);
        SqliteBrokerBackend::release_pinned_entry(&pool, raced);
        SqliteBrokerBackend::release_pinned_entry(&pool, stale_entry);
        if !pool_alive || (installed && !pool_still_alive) {
            return Err(format!("unknown SQLite broker pool_id {}", self.pool_id));
        }
        if !installed {
            let expected = self
                .backend
                .check_not_stale_generation(self.pool_id, req.lease_slot, req.lease_generation)
                .err()
                .unwrap_or(req.lease_generation);
            return Ok(SqliteBrokerBackend::encode_stale_generation(req, expected));
        }
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }

    fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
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
            Err(e) => Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &e)),
        }
    }

    fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
            &pool,
            target,
            PinnedActionSpec {
                op_name: "ROLLBACK",
                allow_missing_or_unleased: true,
                control: PinnedActionControl::Take,
                sql_op: PinnedActionSql::Rollback,
            },
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(e) => Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &e)),
        }
    }

    fn handle_savepoint(&self, req: &DbRpcDecodedRequest, name: &str) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
            &pool,
            target,
            PinnedActionSpec {
                op_name: "SAVEPOINT",
                allow_missing_or_unleased: false,
                control: PinnedActionControl::Keep,
                sql_op: PinnedActionSql::Savepoint(name.to_owned()),
            },
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(e) => Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &e)),
        }
    }

    fn handle_release_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
            &pool,
            target,
            PinnedActionSpec {
                op_name: "RELEASE SAVEPOINT",
                allow_missing_or_unleased: false,
                control: PinnedActionControl::Keep,
                sql_op: PinnedActionSql::ReleaseSavepoint(name.to_owned()),
            },
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(e) => Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &e)),
        }
    }

    fn handle_rollback_to_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        match self.backend.run_pinned_action(
            &pool,
            target,
            PinnedActionSpec {
                op_name: "ROLLBACK TO SAVEPOINT",
                allow_missing_or_unleased: false,
                control: PinnedActionControl::Keep,
                sql_op: PinnedActionSql::RollbackToSavepoint(name.to_owned()),
            },
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(e) => Ok(SqliteBrokerBackend::encode_sqlite_err(req.request_id, &e)),
        }
    }

    fn handle_fetch_chunk(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        if let Err(expected) = self.backend.check_not_stale_generation(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
        ) {
            return Ok(SqliteBrokerBackend::encode_stale_generation(req, expected));
        }
        let key = (
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        let (schema, next_batch, cols, has_more) = {
            let mut cursors = self.backend.arrow_cursors.lock();
            let Some(cursor) = cursors.get_mut(&key) else {
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "DataError",
                    "unknown or exhausted Arrow cursor for FETCH_CHUNK",
                )));
            };
            if cursor.remaining.is_empty() {
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "DataError",
                    "exhausted Arrow cursor for FETCH_CHUNK",
                )));
            }
            let Some(schema) = cursor.schema.clone() else {
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "DataError",
                    "Arrow cursor has no remaining paged schema",
                )));
            };
            let Some(mut batch) = cursor.remaining.pop_front() else {
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "DataError",
                    "exhausted Arrow cursor for FETCH_CHUNK",
                )));
            };
            let req_limit = if req.chunk_rows > 0 {
                usize::try_from(req.chunk_rows).unwrap_or(usize::MAX).max(1)
            } else {
                cursor.chunk_rows.max(1)
            };
            if batch.num_rows() > req_limit {
                let tail = batch.slice(req_limit, batch.num_rows() - req_limit);
                batch = batch.slice(0, req_limit);
                cursor.remaining.push_front(tail);
            }
            let has_more = !cursor.remaining.is_empty();
            let cols = cursor.columns.clone();
            (schema, batch, cols, has_more)
        };

        let page_rows = next_batch.num_rows();
        let page_ipc = match serialize_arrow_page(&schema, Some(&next_batch)) {
            Ok(bytes) => bytes,
            Err(err) => {
                let mut cursors = self.backend.arrow_cursors.lock();
                if let Some(cursor) = cursors.get_mut(&key) {
                    cursor.remaining.push_front(next_batch);
                }
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "OperationalError",
                    err,
                )));
            }
        };
        let candidate = next_shm_name("/vtb_sqlite_bkr", '_');
        let retained_name = match write_shm_arrow_region_unregistered(&candidate, &page_ipc) {
            Ok((name, _, region)) => self.backend.retain_shm(self.pool_id, &name, region),
            Err(err) => {
                let mut cursors = self.backend.arrow_cursors.lock();
                if let Some(cursor) = cursors.get_mut(&key) {
                    cursor.remaining.push_front(next_batch);
                }
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "OperationalError",
                    err,
                )));
            }
        };

        let prev_shm = {
            let mut cursors = self.backend.arrow_cursors.lock();
            let Some(cursor) = cursors.get_mut(&key) else {
                drop(cursors);
                self.backend.release_shm(&retained_name);
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "DataError",
                    "Arrow cursor was closed or retired during FETCH_CHUNK",
                )));
            };
            std::mem::replace(&mut cursor.current_shm, retained_name.clone())
        };
        self.backend.release_shm(&prev_shm);

        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_arrow_shm(
                req.request_id,
                i64::try_from(page_rows).unwrap_or(i64::MAX),
                cols,
                retained_name,
            )
            .with_has_more(has_more),
        ))
    }

    fn handle_cancel(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let pool = self.require_pool()?;
        if req.lease_generation == 0 {
            pool.cancel();
        } else if self
            .backend
            .cancel_pinned_slot(&pool, self.pool_id, req.lease_slot, req.lease_generation)
            .is_err()
        {
            let expected = self
                .backend
                .check_not_stale_generation(self.pool_id, req.lease_slot, req.lease_generation)
                .err()
                .unwrap_or(req.lease_generation);
            return Ok(SqliteBrokerBackend::encode_stale_generation(req, expected));
        }
        self.backend.cancel_cursors(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }

    fn handle_close(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _pool = self.require_pool()?;
        self.backend.close_cursor((
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        ));
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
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
        let dispatch = SqliteDbrpcDispatch {
            backend: self,
            pool_id,
        };
        dispatch_dbrpc_request(&dispatch, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        let removed = self.pools.remove(pool_id);
        self.drain_pool_cursors(pool_id);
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
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_db::arrow_shm::read_shm_arrow_frame;
    use vertebra_db::dbrpc_test_codec::{decode_response, encode_request_frame};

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
        assert!(!backend.pools.is_empty());

        backend.close_pool(pool_id);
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
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 2, 0, 1, None, None),
            )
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
