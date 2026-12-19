use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, NullArray, RecordBatch,
    StringArray, UInt64Array,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use duckdb::InterruptHandle;
use duckdb::types::Value as DuckValue;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use vertebra_core::broker::DIALECT_TAG_DUCKDB;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, ShmArrowStreamWriter, release_shm_arrow_frame,
};
use vertebra_db::py_broker::{BrokerPoolRegistry, next_shm_name};
use vertebra_db::{
    BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest,
    DbRpcEncodedResponse, DbRpcScalar, PlaceholderStyle, dispatch_dbrpc_request,
    encode_dbrpc_response_frame, encode_stale_generation_err, new_broker_engine_pycapsule,
    normalize_placeholders,
};

use crate::errors::DuckDBClientError;
use crate::inner::{ArrowResultPayload, BoundParams, DuckDBInner, PinnedDuckTx};
use crate::sql::sql_returns_rows;

const DUCKDB_BROKER_ARROW_SPILL_ROWS: usize = 256;
const DUCKDB_MAX_ACTIVE_SHM: usize = 64;

struct DuckDBPoolEntry {
    inner: Arc<DuckDBInner>,
    active_shm: Mutex<VecDeque<String>>,
}

impl DuckDBPoolEntry {
    fn register_active_shm(&self, shm_name: &str, region: Arc<ShmRegion>) {
        let key = shm_name.to_string();
        ACTIVE_ARROW_SHM_REGIONS.insert(key.clone(), region);
        let evicted = {
            let mut guard = self
                .active_shm
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.retain(|existing| ACTIVE_ARROW_SHM_REGIONS.contains_key(existing));
            let oldest = (guard.len() >= DUCKDB_MAX_ACTIVE_SHM)
                .then(|| guard.pop_front())
                .flatten();
            guard.push_back(key);
            oldest
        };
        if let Some(old_name) = evicted {
            let _ = release_shm_arrow_frame(&old_name);
        }
    }
}

type PinnedDuckEntry = Arc<Mutex<Option<(u64, PinnedDuckTx)>>>;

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

enum PinnedTxOp {
    Commit,
    Rollback,
    Savepoint(String),
    ReleaseSavepoint(String),
    RollbackToSavepoint(String),
}

struct PinnedActionSpec {
    op_name: &'static str,
    allow_missing_or_unleased: bool,
    control: PinnedOpControl,
    tx_op: PinnedTxOp,
}

#[derive(Default)]
struct PinnedSlotState {
    high_water_gen: u64,
    begin_seq: u64,
    entry: Option<PinnedDuckEntry>,
    interrupt_handle: Option<(u64, Arc<InterruptHandle>)>,
    active_cancels: HashMap<u64, (u64, Arc<AtomicBool>)>,
}

enum PinnedActionLookup {
    Missing {
        allow: bool,
    },
    Active {
        pinned_entry: Option<PinnedDuckEntry>,
        evicted: Option<PinnedDuckEntry>,
        newer_evicted: bool,
    },
    Stale,
}

enum DuckExecTarget<'a> {
    Inner(&'a DuckDBInner),
    Pinned(&'a mut PinnedDuckTx),
}

impl DuckExecTarget<'_> {
    fn query_sql(
        &mut self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<AtomicBool>,
    ) -> Result<crate::inner::QueryResultSet, DuckDBClientError> {
        match self {
            Self::Inner(inner) => inner.query_sql(sql, params, cancel_flag),
            Self::Pinned(tx) => tx.query_sql(sql, params, cancel_flag),
        }
    }

    fn query_arrow_payload(
        &mut self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        threshold_rows: usize,
        cancel_flag: &Arc<AtomicBool>,
    ) -> Result<ArrowResultPayload, DuckDBClientError> {
        match self {
            Self::Inner(inner) => {
                inner.query_arrow_payload(sql, params, batch_size, threshold_rows, cancel_flag)
            }
            Self::Pinned(tx) => {
                tx.query_arrow_payload(sql, params, batch_size, threshold_rows, cancel_flag)
            }
        }
    }

    fn execute_sql(
        &mut self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<AtomicBool>,
    ) -> Result<i64, DuckDBClientError> {
        match self {
            Self::Inner(inner) => inner.execute_sql(sql, params, cancel_flag),
            Self::Pinned(tx) => tx.execute_sql(sql, params, cancel_flag),
        }
    }
}

/// Shared-memory broker backend managing single-writer DuckDB pools (`DIALECT_TAG_DUCKDB = 6`)
/// with per-lease pinned cloned connections for concurrent transactions.
pub struct DuckDBBrokerBackend {
    pools: BrokerPoolRegistry<DuckDBPoolEntry>,
    pinned: Mutex<HashMap<(u64, u32), PinnedSlotState>>,
    next_cancel_id: AtomicU64,
}

impl Default for DuckDBBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl DuckDBBrokerBackend {
    /// Construct a new [`DuckDBBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            pools: BrokerPoolRegistry::new(),
            pinned: Mutex::new(HashMap::new()),
            next_cancel_id: AtomicU64::new(1),
        }
    }

    fn arm_pinned_cancel(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> PinnedCancelGuard<'_> {
        let flag = Arc::new(AtomicBool::new(false));
        if lease_generation == 0 {
            return PinnedCancelGuard {
                backend: self,
                key: None,
                token: 0,
                flag,
            };
        }
        let token = self.next_cancel_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self
                .pinned
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(state) = guard.get_mut(&(pool_id, lease_slot)) {
                state
                    .active_cancels
                    .insert(token, (lease_generation, Arc::clone(&flag)));
            }
        }
        PinnedCancelGuard {
            backend: self,
            key: Some((pool_id, lease_slot)),
            token,
            flag,
        }
    }

    fn unregister_pinned_cancel(&self, key: (u64, u32), token: u64) {
        let mut guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(state) = guard.get_mut(&key) {
            state.active_cancels.remove(&token);
        }
    }

    fn stale_generation_err() -> DuckDBClientError {
        DuckDBClientError::Transaction(
            "stale lease generation for active pinned transaction".to_string(),
        )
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

    fn has_pool(&self, pool_id: u64) -> bool {
        self.pools.get(pool_id).is_some()
    }

    fn begin_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(u64, Option<PinnedDuckEntry>), ()> {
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
        state.interrupt_handle = None;
        Ok((state.begin_seq, state.entry.take()))
    }

    fn inspect_pinned_for_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<(u64, PinnedDuckEntry)>, ()> {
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
        target: &PinnedDuckEntry,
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
                state.interrupt_handle = None;
            }
        }
    }

    fn error_on_drained_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> DuckDBClientError {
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
            DuckDBClientError::Transaction(
                "pinned transaction was closed or superseded".to_string(),
            )
        }
    }

    fn take_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedDuckEntry,
    ) -> Option<PinnedDuckEntry> {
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
            state.interrupt_handle = None;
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
        entry: PinnedDuckEntry,
        interrupt_handle: Arc<InterruptHandle>,
    ) -> Result<Option<PinnedDuckEntry>, ()> {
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
        state.interrupt_handle = Some((lease_generation, interrupt_handle));
        Ok(state.entry.replace(entry))
    }

    fn drain_pool_pinned(&self, pool_id: u64) -> Vec<PinnedDuckEntry> {
        let (entries, handles, flags) = {
            let mut guard = self
                .pinned
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let keys: Vec<(u64, u32)> = guard
                .keys()
                .copied()
                .filter(|(pid, _)| *pid == pool_id)
                .collect();
            let mut entries = Vec::new();
            let mut handles = Vec::new();
            let mut flags = Vec::new();
            for k in keys {
                if let Some(state) = guard.remove(&k) {
                    if let Some((_, h)) = state.interrupt_handle {
                        handles.push(h);
                    }
                    for (_, f) in state.active_cancels.into_values() {
                        flags.push(f);
                    }
                    if let Some(entry) = state.entry {
                        entries.push(entry);
                    }
                }
            }
            (entries, handles, flags)
        };
        for flag in flags {
            flag.store(true, Ordering::Release);
        }
        for handle in handles {
            handle.interrupt();
        }
        entries
    }

    fn cancel_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(), ()> {
        let (handle, flags) = {
            let guard = self
                .pinned
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(state) = guard.get(&(pool_id, lease_slot)) else {
                return Ok(());
            };
            if lease_generation < state.high_water_gen {
                return Err(());
            }
            let flags: Vec<Arc<AtomicBool>> = state
                .active_cancels
                .values()
                .filter(|(flag_gen, _)| *flag_gen == lease_generation)
                .map(|(_, f)| Arc::clone(f))
                .collect();
            let handle = state
                .interrupt_handle
                .as_ref()
                .filter(|(pinned_gen, _)| *pinned_gen == lease_generation)
                .map(|(_, h)| Arc::clone(h));
            (handle, flags)
        };
        for flag in flags {
            flag.store(true, Ordering::Release);
        }
        if let Some(handle) = handle {
            handle.interrupt();
        }
        Ok(())
    }

    fn release_pinned_entry(entry: Option<PinnedDuckEntry>) -> Result<(), DuckDBClientError> {
        if let Some(pinned_entry) = entry {
            let mut guard = pinned_entry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((_, tx)) = guard.take() {
                drop(guard);
                return tx.rollback();
            }
        }
        Ok(())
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
                        interrupt_handle: None,
                        active_cancels: HashMap::new(),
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
                pinned_entry: None,
                evicted,
                newer_evicted: true,
            };
        }
        let pinned_entry = match control {
            PinnedOpControl::Keep => state.entry.as_ref().map(Arc::clone),
            PinnedOpControl::Take => {
                state.interrupt_handle = None;
                state.entry.take()
            }
        };
        PinnedActionLookup::Active {
            pinned_entry,
            evicted: None,
            newer_evicted: false,
        }
    }

    fn run_pinned_action(
        &self,
        target: LeaseTarget,
        spec: PinnedActionSpec,
        cancel_flag: &Arc<AtomicBool>,
    ) -> Result<(), DuckDBClientError> {
        let PinnedActionSpec {
            op_name,
            allow_missing_or_unleased,
            control,
            tx_op,
        } = spec;
        let lookup = self.lookup_pinned_action(&target, allow_missing_or_unleased, &control);
        match lookup {
            PinnedActionLookup::Missing { allow: true } => Ok(()),
            PinnedActionLookup::Missing { allow: false } => Err(DuckDBClientError::Transaction(
                format!("cannot {op_name}: no transaction is in progress"),
            )),
            PinnedActionLookup::Stale => Err(Self::stale_generation_err()),
            PinnedActionLookup::Active {
                evicted: Some(evicted),
                newer_evicted: true,
                ..
            } => {
                Self::release_pinned_entry(Some(evicted))?;
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(DuckDBClientError::Transaction(format!(
                        "cannot {op_name}: no transaction is in progress for lease generation"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_entry: None, ..
            } => {
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(DuckDBClientError::Transaction(format!(
                        "cannot {op_name}: no transaction is in progress"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_entry: Some(pinned_entry),
                ..
            } => {
                let mut guard = pinned_entry
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(pinned_gen) = guard.as_ref().map(|(g, _)| *g) else {
                    return if allow_missing_or_unleased {
                        Ok(())
                    } else {
                        Err(DuckDBClientError::Transaction(format!(
                            "cannot {op_name}: no transaction is in progress"
                        )))
                    };
                };
                if target.generation < pinned_gen {
                    return Err(Self::stale_generation_err());
                }
                match control {
                    PinnedOpControl::Keep => {
                        if let Some((_, tx)) = guard.as_mut() {
                            match tx_op {
                                PinnedTxOp::Savepoint(name) => tx.savepoint(&name)?,
                                PinnedTxOp::ReleaseSavepoint(name) => {
                                    tx.release_savepoint(&name)?;
                                }
                                PinnedTxOp::RollbackToSavepoint(name) => {
                                    tx.rollback_to_savepoint(&name, cancel_flag)?;
                                }
                                PinnedTxOp::Commit | PinnedTxOp::Rollback => {
                                    unreachable!("Keep only handles savepoint operations")
                                }
                            }
                        }
                        Ok(())
                    }
                    PinnedOpControl::Take => {
                        if let Some((_, tx)) = guard.take() {
                            drop(guard);
                            match tx_op {
                                PinnedTxOp::Commit => tx.commit(cancel_flag),
                                PinnedTxOp::Rollback => tx.rollback(),
                                PinnedTxOp::Savepoint(_)
                                | PinnedTxOp::ReleaseSavepoint(_)
                                | PinnedTxOp::RollbackToSavepoint(_) => {
                                    unreachable!("Take only handles Commit/Rollback")
                                }
                            }
                        } else {
                            Ok(())
                        }
                    }
                }
            }
        }
    }

    fn execute_on_target(
        mut target: DuckExecTarget<'_>,
        entry: &DuckDBPoolEntry,
        req_id: u64,
        norm_sql: String,
        bound: BoundParams,
        chunk_rows: u64,
        cancel_flag: &Arc<AtomicBool>,
    ) -> Vec<u8> {
        if sql_returns_rows(&norm_sql) {
            if chunk_rows > 0 {
                let batch_size = usize::try_from(chunk_rows.max(1024)).unwrap_or(65536);
                return match target.query_arrow_payload(norm_sql, bound, batch_size, 0, cancel_flag)
                {
                    Ok(ArrowResultPayload::Shm {
                        shm_name,
                        row_count,
                        region,
                        ..
                    }) => {
                        entry.register_active_shm(&shm_name, region);
                        encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_arrow_shm(
                            req_id,
                            i64::try_from(row_count).unwrap_or(i64::MAX),
                            Vec::new(),
                            shm_name,
                        ))
                    }
                    Ok(ArrowResultPayload::Inline { .. }) => {
                        unreachable!("threshold_rows=0 enforces SHM")
                    }
                    Err(err) => encode_duckdb_err(req_id, &err),
                };
            }
            match target.query_sql(norm_sql, bound, cancel_flag) {
                Ok(res) if res.rows.len() > DUCKDB_BROKER_ARROW_SPILL_ROWS => {
                    let row_count = res.rows.len();
                    match encode_rows_to_arrow_shm(&res.columns, &res.rows) {
                        Ok((shm_name, region)) => {
                            entry.register_active_shm(&shm_name, region);
                            encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_arrow_shm(
                                req_id,
                                i64::try_from(row_count).unwrap_or(i64::MAX),
                                res.columns,
                                shm_name,
                            ))
                        }
                        Err(err) => encode_duckdb_err(req_id, &err),
                    }
                }
                Ok(res) => {
                    let rows: Vec<Vec<DbRpcScalar>> = res
                        .rows
                        .iter()
                        .map(|row| row.iter().map(duck_value_to_scalar).collect())
                        .collect();
                    let rowcount = i64::try_from(rows.len()).unwrap_or(i64::MAX);
                    encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_rows(
                        req_id,
                        rowcount,
                        res.columns,
                        rows,
                    ))
                }
                Err(err) => encode_duckdb_err(req_id, &err),
            }
        } else {
            match target.execute_sql(norm_sql, bound, cancel_flag) {
                Ok(changed) => encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_count(
                    req_id, changed, None,
                )),
                Err(err) => encode_duckdb_err(req_id, &err),
            }
        }
    }
}

fn parse_duckdb_broker_dsn(dsn: &str) -> Result<String, String> {
    let trimmed = dsn.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err("DuckDB DSN must not be empty or contain NUL bytes".to_string());
    }
    if trimmed == ":memory:" {
        return Ok(":memory:".to_string());
    }
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        let lower_scheme = scheme.to_ascii_lowercase();
        if lower_scheme != "duckdb" && lower_scheme != "file" {
            return Err(format!("invalid DuckDB DSN scheme `{scheme}://`"));
        }
        let target = rest.split_once('?').map_or(rest, |(path, _)| path).trim();
        if target.is_empty()
            || target == ":memory:"
            || target == "/:memory:"
            || target.eq_ignore_ascii_case("memory")
        {
            return Ok(":memory:".to_string());
        }
        return Ok(target.to_string());
    }
    Ok(trimmed.to_string())
}

fn scalar_to_duck_value(scalar: &DbRpcScalar) -> DuckValue {
    match scalar {
        DbRpcScalar::Null => DuckValue::Null,
        DbRpcScalar::Bool(b) => DuckValue::Boolean(*b),
        DbRpcScalar::Int(v) => DuckValue::BigInt(*v),
        DbRpcScalar::UInt(v) => DuckValue::UBigInt(*v),
        DbRpcScalar::Float(v) => DuckValue::Double(*v),
        DbRpcScalar::Str(s) => DuckValue::Text(s.clone()),
        DbRpcScalar::Bytes(b) => DuckValue::Blob(b.clone()),
    }
}

fn duck_value_to_scalar(val: &DuckValue) -> DbRpcScalar {
    match val {
        DuckValue::Null => DbRpcScalar::Null,
        DuckValue::Boolean(b) => DbRpcScalar::Bool(*b),
        DuckValue::TinyInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::SmallInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::Int(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::BigInt(v) => DbRpcScalar::Int(*v),
        DuckValue::HugeInt(v) => match i64::try_from(*v) {
            Ok(i) => DbRpcScalar::Int(i),
            Err(_) => DbRpcScalar::Str(v.to_string()),
        },
        DuckValue::UTinyInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::USmallInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::UInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::UBigInt(v) => match i64::try_from(*v) {
            Ok(i) => DbRpcScalar::Int(i),
            Err(_) => DbRpcScalar::UInt(*v),
        },
        DuckValue::Float(v) => DbRpcScalar::Float(f64::from(*v)),
        DuckValue::Double(v) => DbRpcScalar::Float(*v),
        DuckValue::Decimal(d) => DbRpcScalar::Str(d.to_string()),
        DuckValue::Text(s) | DuckValue::Enum(s) => DbRpcScalar::Str(s.clone()),
        DuckValue::Blob(b) => DbRpcScalar::Bytes(b.clone()),
        DuckValue::Union(inner) => duck_value_to_scalar(inner),
        other => DbRpcScalar::Str(format!("{other:?}")),
    }
}

fn duckdb_error_class(err: &DuckDBClientError) -> &'static str {
    match err {
        DuckDBClientError::InvalidInput(_) => "InterfaceError",
        DuckDBClientError::Operational(_) | DuckDBClientError::ShmArrow(_) => "OperationalError",
        DuckDBClientError::Programming(_) => "ProgrammingError",
        DuckDBClientError::Integrity(_) => "IntegrityError",
        DuckDBClientError::Data(_) => "DataError",
        DuckDBClientError::NotFound(_) => "NotFoundError",
        DuckDBClientError::Transaction(_) => "SerializationFailure",
        DuckDBClientError::QueryTimeout(_) => "QueryCancelledError",
        DuckDBClientError::PoolExhausted(_) => "PoolExhaustedError",
        DuckDBClientError::NotSupported(_) => "NotSupportedError",
    }
}

fn encode_duckdb_err(request_id: u64, err: &DuckDBClientError) -> Vec<u8> {
    encode_dbrpc_response_frame(
        &DbRpcEncodedResponse::error(request_id, duckdb_error_class(err), err.to_string())
            .with_sqlstate(err.sqlstate().map(ToOwned::to_owned)),
    )
}

struct PinnedCancelGuard<'a> {
    backend: &'a DuckDBBrokerBackend,
    key: Option<(u64, u32)>,
    token: u64,
    flag: Arc<AtomicBool>,
}

impl Drop for PinnedCancelGuard<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            self.backend.unregister_pinned_cancel(key, self.token);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArrowColKind {
    Null,
    Bool,
    Int64,
    UInt64,
    Float64,
    Binary,
    Utf8,
}

fn duck_value_col_kind(val: &DuckValue) -> ArrowColKind {
    match val {
        DuckValue::Null => ArrowColKind::Null,
        DuckValue::Boolean(_) => ArrowColKind::Bool,
        DuckValue::TinyInt(_)
        | DuckValue::SmallInt(_)
        | DuckValue::Int(_)
        | DuckValue::BigInt(_) => ArrowColKind::Int64,
        DuckValue::UTinyInt(_)
        | DuckValue::USmallInt(_)
        | DuckValue::UInt(_)
        | DuckValue::UBigInt(_) => ArrowColKind::UInt64,
        DuckValue::Float(_) | DuckValue::Double(_) => ArrowColKind::Float64,
        DuckValue::Blob(_) => ArrowColKind::Binary,
        DuckValue::Union(inner) => duck_value_col_kind(inner),
        _ => ArrowColKind::Utf8,
    }
}

fn duck_value_to_string(val: &DuckValue) -> Option<String> {
    match val {
        DuckValue::Null => None,
        DuckValue::Boolean(b) => Some(b.to_string()),
        DuckValue::TinyInt(v) => Some(v.to_string()),
        DuckValue::SmallInt(v) => Some(v.to_string()),
        DuckValue::Int(v) => Some(v.to_string()),
        DuckValue::BigInt(v) => Some(v.to_string()),
        DuckValue::HugeInt(v) => Some(v.to_string()),
        DuckValue::UTinyInt(v) => Some(v.to_string()),
        DuckValue::USmallInt(v) => Some(v.to_string()),
        DuckValue::UInt(v) => Some(v.to_string()),
        DuckValue::UBigInt(v) => Some(v.to_string()),
        DuckValue::Float(v) => Some(v.to_string()),
        DuckValue::Double(v) => Some(v.to_string()),
        DuckValue::Decimal(d) => Some(d.to_string()),
        DuckValue::Text(s) | DuckValue::Enum(s) => Some(s.clone()),
        DuckValue::Blob(b) => Some(String::from_utf8_lossy(b).into_owned()),
        DuckValue::Union(inner) => duck_value_to_string(inner),
        other => Some(format!("{other:?}")),
    }
}

fn encode_rows_to_arrow_shm(
    columns: &[String],
    rows: &[Vec<DuckValue>],
) -> Result<(String, Arc<ShmRegion>), DuckDBClientError> {
    let row_count = rows.len();
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());

    for (col_idx, col_name) in columns.iter().enumerate() {
        let mut kind = ArrowColKind::Null;
        for row in rows {
            let cell = row.get(col_idx).unwrap_or(&DuckValue::Null);
            let cell_kind = duck_value_col_kind(cell);
            if cell_kind == ArrowColKind::Null {
                continue;
            }
            if kind == ArrowColKind::Null {
                kind = cell_kind;
            } else if kind != cell_kind {
                kind = ArrowColKind::Utf8;
                break;
            }
        }

        let (data_type, array): (DataType, ArrayRef) = match kind {
            ArrowColKind::Null => (DataType::Null, Arc::new(NullArray::new(row_count))),
            ArrowColKind::Bool => {
                let arr: BooleanArray = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::Boolean(b)) => Some(*b),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::Boolean(b) => Some(*b),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::Boolean, Arc::new(arr))
            }
            ArrowColKind::Int64 => {
                let arr: Int64Array = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::TinyInt(v)) => Some(i64::from(*v)),
                        Some(DuckValue::SmallInt(v)) => Some(i64::from(*v)),
                        Some(DuckValue::Int(v)) => Some(i64::from(*v)),
                        Some(DuckValue::BigInt(v)) => Some(*v),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::TinyInt(v) => Some(i64::from(*v)),
                            DuckValue::SmallInt(v) => Some(i64::from(*v)),
                            DuckValue::Int(v) => Some(i64::from(*v)),
                            DuckValue::BigInt(v) => Some(*v),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::Int64, Arc::new(arr))
            }
            ArrowColKind::UInt64 => {
                let arr: UInt64Array = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::UTinyInt(v)) => Some(u64::from(*v)),
                        Some(DuckValue::USmallInt(v)) => Some(u64::from(*v)),
                        Some(DuckValue::UInt(v)) => Some(u64::from(*v)),
                        Some(DuckValue::UBigInt(v)) => Some(*v),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::UTinyInt(v) => Some(u64::from(*v)),
                            DuckValue::USmallInt(v) => Some(u64::from(*v)),
                            DuckValue::UInt(v) => Some(u64::from(*v)),
                            DuckValue::UBigInt(v) => Some(*v),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::UInt64, Arc::new(arr))
            }
            ArrowColKind::Float64 => {
                let arr: Float64Array = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::Float(v)) => Some(f64::from(*v)),
                        Some(DuckValue::Double(v)) => Some(*v),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::Float(v) => Some(f64::from(*v)),
                            DuckValue::Double(v) => Some(*v),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::Float64, Arc::new(arr))
            }
            ArrowColKind::Binary => {
                let arr: BinaryArray = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::Blob(b)) => Some(b.as_slice()),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::Blob(b) => Some(b.as_slice()),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::Binary, Arc::new(arr))
            }
            ArrowColKind::Utf8 => {
                let arr: StringArray = rows
                    .iter()
                    .map(|row| row.get(col_idx).and_then(duck_value_to_string))
                    .collect();
                (DataType::Utf8, Arc::new(arr))
            }
        };
        fields.push(Field::new(col_name, data_type, true));
        arrays.push(array);
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)
        .map_err(|e| DuckDBClientError::ShmArrow(e.to_string()))?;

    let mut ipc_buf = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut ipc_buf, &schema)
            .map_err(|e| DuckDBClientError::ShmArrow(e.to_string()))?;
        let chunk_size = 1024usize;
        let mut offset = 0usize;
        while offset < row_count {
            let len = (row_count - offset).min(chunk_size);
            writer
                .write(&batch.slice(offset, len))
                .map_err(|e| DuckDBClientError::ShmArrow(e.to_string()))?;
            offset += len;
        }
        writer
            .finish()
            .map_err(|e| DuckDBClientError::ShmArrow(e.to_string()))?;
    }

    let seg_name = next_shm_name("/vtb-dd", '-');
    let mut shm_writer = ShmArrowStreamWriter::create(&seg_name, ipc_buf.len() + 64, &[])
        .map_err(DuckDBClientError::ShmArrow)?;
    shm_writer
        .append_raw_stream_chunk(&ipc_buf, row_count)
        .map_err(DuckDBClientError::ShmArrow)?;
    let (shm_name, _byte_len, region) = shm_writer
        .finish_unregistered()
        .map_err(DuckDBClientError::ShmArrow)?;
    Ok((shm_name, region))
}

impl BrokerEngineBackend for DuckDBBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_DUCKDB
    }

    fn dialect_name(&self) -> &'static str {
        "duckdb"
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        normalize_placeholders(sql, PlaceholderStyle::QuestionMark)
    }
}

struct DuckDBDbrpcDispatch<'a> {
    backend: &'a DuckDBBrokerBackend,
    pool_id: u64,
}

impl DuckDBDbrpcDispatch<'_> {
    fn require_pool(&self) -> Result<Arc<DuckDBPoolEntry>, String> {
        self.backend
            .pools
            .get(self.pool_id)
            .ok_or_else(|| format!("unknown pool id {}", self.pool_id))
    }

    fn run_savepoint_op(
        &self,
        req: &DbRpcDecodedRequest,
        op_name: &'static str,
        tx_op: PinnedTxOp,
    ) -> Result<Vec<u8>, String> {
        let _entry = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let pinned_cancel =
            self.backend
                .arm_pinned_cancel(self.pool_id, req.lease_slot, req.lease_generation);
        match self.backend.run_pinned_action(
            target,
            PinnedActionSpec {
                op_name,
                allow_missing_or_unleased: false,
                control: PinnedOpControl::Keep,
                tx_op,
            },
            &pinned_cancel.flag,
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_duckdb_err(req.request_id, &err)),
        }
    }
}

impl BrokerDbrpcHandler for DuckDBDbrpcDispatch<'_> {
    fn handle_execute(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let entry = self.require_pool()?;
        let req_id = req.request_id;
        let raw_sql = req
            .sql
            .as_deref()
            .ok_or_else(|| "DBRPC Execute frame missing SQL".to_string())?;
        let (norm_sql, _) = self.backend.normalize_statement(raw_sql);
        let bound = if req.params.is_empty() {
            BoundParams::Empty
        } else {
            BoundParams::Positional(req.params.iter().map(scalar_to_duck_value).collect())
        };
        if req.lease_generation > 0 {
            let pinned = match self.backend.inspect_pinned_for_execute(
                self.pool_id,
                req.lease_slot,
                req.lease_generation,
            ) {
                Ok(found) => found,
                Err(()) => {
                    return Ok(self.backend.encode_stale_generation(self.pool_id, req));
                }
            };
            if let Some((_, pinned_entry)) = pinned {
                let mut stale_to_evict: Option<PinnedDuckTx> = None;
                {
                    let mut guard = pinned_entry
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some((pinned_gen, tx)) = guard.as_mut() {
                        if *pinned_gen == req.lease_generation {
                            let pinned_cancel = self.backend.arm_pinned_cancel(
                                self.pool_id,
                                req.lease_slot,
                                req.lease_generation,
                            );
                            return Ok(DuckDBBrokerBackend::execute_on_target(
                                DuckExecTarget::Pinned(tx),
                                &entry,
                                req_id,
                                norm_sql,
                                bound,
                                req.chunk_rows,
                                &pinned_cancel.flag,
                            ));
                        }
                        if req.lease_generation > *pinned_gen && *pinned_gen > 0 {
                            if let Some((_, tx)) = guard.take() {
                                stale_to_evict = Some(tx);
                            }
                        } else {
                            return Ok(self.backend.encode_stale_generation(self.pool_id, req));
                        }
                    } else {
                        drop(guard);
                        let err = self.backend.error_on_drained_execute(
                            self.pool_id,
                            req.lease_slot,
                            req.lease_generation,
                        );
                        return Ok(encode_duckdb_err(req_id, &err));
                    }
                }
                if let Some(stale) = stale_to_evict {
                    self.backend.clear_stale_pinned_after_eviction(
                        self.pool_id,
                        req.lease_slot,
                        req.lease_generation,
                        &pinned_entry,
                    );
                    let _ = stale.rollback();
                }
            }
        }
        let unpinned_cancel_flag = entry.inner.register_cancel_flag();
        Ok(DuckDBBrokerBackend::execute_on_target(
            DuckExecTarget::Inner(&entry.inner),
            &entry,
            req_id,
            norm_sql,
            bound,
            req.chunk_rows,
            &unpinned_cancel_flag,
        ))
    }

    fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _entry = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "NotSupportedError",
            "EXECUTE_MANY is not supported in DuckDB broker pool",
        )))
    }

    fn handle_begin(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let entry = self.require_pool()?;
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
        let _ = DuckDBBrokerBackend::release_pinned_entry(previous);
        let pinned_cancel =
            self.backend
                .arm_pinned_cancel(self.pool_id, req.lease_slot, req.lease_generation);
        match entry.inner.begin_pinned_tx(&pinned_cancel.flag) {
            Ok(tx) => {
                let interrupt_handle = tx.interrupt_handle();
                let pinned_entry = Arc::new(Mutex::new(Some((req.lease_generation, tx))));
                let pool_alive = self.backend.has_pool(self.pool_id);
                let stale = if pool_alive {
                    self.backend
                        .install_pinned_entry(
                            self.pool_id,
                            req.lease_slot,
                            req.lease_generation,
                            begin_seq,
                            Arc::clone(&pinned_entry),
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
                        .take_pinned_if_same(self.pool_id, req.lease_slot, &pinned_entry)
                } else {
                    None
                };
                let reject_entry = if !installed { Some(pinned_entry) } else { None };
                let _ = DuckDBBrokerBackend::release_pinned_entry(reject_entry);
                let _ = DuckDBBrokerBackend::release_pinned_entry(raced);
                let _ = DuckDBBrokerBackend::release_pinned_entry(stale_entry);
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
            Err(err) => Ok(encode_duckdb_err(req_id, &err)),
        }
    }

    fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _entry = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let pinned_cancel =
            self.backend
                .arm_pinned_cancel(self.pool_id, req.lease_slot, req.lease_generation);
        match self.backend.run_pinned_action(
            target,
            PinnedActionSpec {
                op_name: "COMMIT",
                allow_missing_or_unleased: false,
                control: PinnedOpControl::Take,
                tx_op: PinnedTxOp::Commit,
            },
            &pinned_cancel.flag,
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_duckdb_err(req.request_id, &err)),
        }
    }

    fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _entry = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let pinned_cancel =
            self.backend
                .arm_pinned_cancel(self.pool_id, req.lease_slot, req.lease_generation);
        match self.backend.run_pinned_action(
            target,
            PinnedActionSpec {
                op_name: "ROLLBACK",
                allow_missing_or_unleased: true,
                control: PinnedOpControl::Take,
                tx_op: PinnedTxOp::Rollback,
            },
            &pinned_cancel.flag,
        ) {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_duckdb_err(req.request_id, &err)),
        }
    }

    fn handle_savepoint(&self, req: &DbRpcDecodedRequest, name: &str) -> Result<Vec<u8>, String> {
        self.run_savepoint_op(req, "SAVEPOINT", PinnedTxOp::Savepoint(name.to_owned()))
    }

    fn handle_release_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_savepoint_op(
            req,
            "RELEASE SAVEPOINT",
            PinnedTxOp::ReleaseSavepoint(name.to_owned()),
        )
    }

    fn handle_rollback_to_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_savepoint_op(
            req,
            "ROLLBACK TO SAVEPOINT",
            PinnedTxOp::RollbackToSavepoint(name.to_owned()),
        )
    }

    fn handle_fetch_chunk(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _entry = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "DataError",
            "unknown or exhausted cursor for FETCH_CHUNK",
        )))
    }

    fn handle_cancel(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let entry = self.require_pool()?;
        if req.lease_generation == 0 {
            entry.inner.interrupt_all();
        } else if self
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
        let _entry = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }
}

impl BrokerPoolBackend for DuckDBBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        if max_size == 0 {
            return Err("DuckDB pool max_size must be >= 1".to_string());
        }
        let db_path = parse_duckdb_broker_dsn(dsn)?;
        let inner = DuckDBInner::open(
            &db_path,
            false,
            max_size as usize,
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
        .map_err(|e| e.to_string())?;
        let entry = Arc::new(DuckDBPoolEntry {
            inner,
            active_shm: Mutex::new(VecDeque::new()),
        });
        Ok(self.pools.register(entry))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let dispatch = DuckDBDbrpcDispatch {
            backend: self,
            pool_id,
        };
        dispatch_dbrpc_request(&dispatch, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        let removed = self.pools.remove(pool_id);
        let drained = self.drain_pool_pinned(pool_id);
        for pinned in drained {
            let _ = Self::release_pinned_entry(Some(pinned));
        }
        if let Some(entry) = removed {
            entry.inner.close_all();
            let pending: Vec<String> = entry
                .active_shm
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .drain(..)
                .collect();
            for shm_name in pending {
                let _ = release_shm_arrow_frame(&shm_name);
            }
        }
    }
}

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for DuckDB (`DIALECT_TAG_DUCKDB = 6`).
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(DuckDBBrokerBackend::new()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_pool_leaves_optional_extensions_unloaded() {
        let broker = DuckDBBrokerBackend::new();
        let pool = broker.open_pool(":memory:", 1).unwrap();
        let entry = broker.pools.get(pool).unwrap();
        let result = entry.inner.query_sql(
            "SELECT extension_name FROM duckdb_extensions() WHERE loaded AND extension_name IN ('parquet', 'httpfs')".into(),
            BoundParams::Empty,
            &entry.inner.register_cancel_flag(),
        ).unwrap();
        broker.close_pool(pool);
        assert!(result.rows.is_empty());
    }
}
