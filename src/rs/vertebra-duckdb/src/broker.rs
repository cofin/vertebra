use std::collections::{HashMap, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use duckdb::InterruptHandle;
use duckdb::types::Value as DuckValue;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use vertebra_core::broker::DIALECT_TAG_DUCKDB;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{ACTIVE_ARROW_SHM_REGIONS, release_shm_arrow_frame};
use vertebra_db::py_broker::BrokerPoolRegistry;
use vertebra_db::{
    BrokerEngineBackend, BrokerPoolBackend, DbRpcEncodedResponse, DbRpcScalar, PlaceholderStyle,
    decode_dbrpc_request_frame, encode_dbrpc_response_frame, new_broker_engine_pycapsule,
    normalize_placeholders,
};

use crate::errors::DuckDBClientError;
use crate::inner::{ArrowResultPayload, BoundParams, DuckDBInner, PinnedDuckTx};
use crate::sql::{is_mutating_sql, sql_returns_rows, validate_sql_identifier};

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
        }
    }

    fn stale_generation_err() -> DuckDBClientError {
        DuckDBClientError::Transaction(
            "stale lease generation for active pinned transaction".to_string(),
        )
    }

    fn encode_stale_generation_err(req_id: u64) -> Vec<u8> {
        encode_duckdb_err(req_id, &Self::stale_generation_err())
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

    fn cancel_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<(), ()> {
        let handle = {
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
            state
                .interrupt_handle
                .as_ref()
                .filter(|(pinned_gen, _)| *pinned_gen == lease_generation)
                .map(|(_, h)| Arc::clone(h))
        };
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
                                PinnedTxOp::Savepoint(_) | PinnedTxOp::RollbackToSavepoint(_) => {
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
            let can_spill_arrow = match &target {
                DuckExecTarget::Inner(_) => true,
                DuckExecTarget::Pinned(_) => !is_mutating_sql(&norm_sql),
            };
            match target.query_sql(norm_sql.clone(), bound.clone(), cancel_flag) {
                Ok(res) if can_spill_arrow && res.rows.len() > DUCKDB_BROKER_ARROW_SPILL_ROWS => {
                    let columns = res.columns;
                    match target.query_arrow_payload(norm_sql, bound, 1024, 0, cancel_flag) {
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
                                columns,
                                shm_name,
                            ))
                        }
                        Ok(ArrowResultPayload::Inline { .. }) => {
                            unreachable!("threshold_rows=0 enforces SHM")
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

fn encode_duckdb_err(request_id: u64, err: &DuckDBClientError) -> Vec<u8> {
    encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
        request_id,
        "DuckDBError",
        err.to_string(),
    ))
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
        let entry = self
            .pools
            .get(pool_id)
            .ok_or_else(|| format!("unknown pool id {pool_id}"))?;

        let req = decode_dbrpc_request_frame(frame)?;
        let req_id = req.request_id;
        let cancel_flag = entry.inner.register_cancel_flag();
        match req.op {
            DbRpcOp::Execute => {
                let raw_sql = req
                    .sql
                    .as_deref()
                    .ok_or_else(|| "DBRPC Execute frame missing SQL".to_string())?;
                let (norm_sql, _) = self.normalize_statement(raw_sql);
                let bound = if req.params.is_empty() {
                    BoundParams::Empty
                } else {
                    BoundParams::Positional(req.params.iter().map(scalar_to_duck_value).collect())
                };
                if req.lease_generation > 0 {
                    let pinned = match self.inspect_pinned_for_execute(
                        pool_id,
                        req.lease_slot,
                        req.lease_generation,
                    ) {
                        Ok(found) => found,
                        Err(()) => return Ok(Self::encode_stale_generation_err(req_id)),
                    };
                    if let Some((_, pinned_entry)) = pinned {
                        let mut stale_to_evict: Option<PinnedDuckTx> = None;
                        {
                            let mut guard = pinned_entry
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if let Some((pinned_gen, tx)) = guard.as_mut() {
                                if *pinned_gen == req.lease_generation {
                                    return Ok(Self::execute_on_target(
                                        DuckExecTarget::Pinned(tx),
                                        &entry,
                                        req_id,
                                        norm_sql,
                                        bound,
                                        req.chunk_rows,
                                        &cancel_flag,
                                    ));
                                }
                                if req.lease_generation > *pinned_gen && *pinned_gen > 0 {
                                    if let Some((_, tx)) = guard.take() {
                                        stale_to_evict = Some(tx);
                                    }
                                } else {
                                    return Ok(Self::encode_stale_generation_err(req_id));
                                }
                            } else {
                                drop(guard);
                                let err = self.error_on_drained_execute(
                                    pool_id,
                                    req.lease_slot,
                                    req.lease_generation,
                                );
                                return Ok(encode_duckdb_err(req_id, &err));
                            }
                        }
                        if let Some(stale) = stale_to_evict {
                            self.clear_stale_pinned_after_eviction(
                                pool_id,
                                req.lease_slot,
                                req.lease_generation,
                                &pinned_entry,
                            );
                            let _ = stale.rollback();
                        }
                    }
                }
                Ok(Self::execute_on_target(
                    DuckExecTarget::Inner(&entry.inner),
                    &entry,
                    req_id,
                    norm_sql,
                    bound,
                    req.chunk_rows,
                    &cancel_flag,
                ))
            }
            DbRpcOp::Begin => {
                if req.lease_generation == 0 {
                    return Err("DBRPC Begin frame requires non-zero lease_generation".to_string());
                }
                let (begin_seq, previous) =
                    match self.begin_pinned_slot(pool_id, req.lease_slot, req.lease_generation) {
                        Ok(res) => res,
                        Err(()) => return Ok(Self::encode_stale_generation_err(req_id)),
                    };
                let _ = Self::release_pinned_entry(previous);
                match entry.inner.begin_pinned_tx(&cancel_flag) {
                    Ok(tx) => {
                        let interrupt_handle = tx.interrupt_handle();
                        let pinned_entry = Arc::new(Mutex::new(Some((req.lease_generation, tx))));
                        let pool_alive = self.has_pool(pool_id);
                        let stale = if pool_alive {
                            self.install_pinned_entry(
                                pool_id,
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
                        let pool_still_alive = installed && self.has_pool(pool_id);
                        let raced = if installed && !pool_still_alive {
                            self.take_pinned_if_same(pool_id, req.lease_slot, &pinned_entry)
                        } else {
                            None
                        };
                        let reject_entry = if !installed { Some(pinned_entry) } else { None };
                        let _ = Self::release_pinned_entry(reject_entry);
                        let _ = Self::release_pinned_entry(raced);
                        let _ = Self::release_pinned_entry(stale_entry);
                        if !pool_alive || (installed && !pool_still_alive) {
                            return Err(format!("unknown pool id {pool_id}"));
                        }
                        if !installed {
                            return Ok(Self::encode_stale_generation_err(req_id));
                        }
                        Ok(encode_dbrpc_response_frame(
                            &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                        ))
                    }
                    Err(err) => Ok(encode_duckdb_err(req_id, &err)),
                }
            }
            DbRpcOp::Commit => {
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                match self.run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name: "COMMIT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Take,
                        tx_op: PinnedTxOp::Commit,
                    },
                    &cancel_flag,
                ) {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_duckdb_err(req_id, &err)),
                }
            }
            DbRpcOp::Rollback => {
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                let outcome = if let Some(sp) = req.savepoint {
                    validate_sql_identifier(&sp, "savepoint").map_err(|e| e.to_string())?;
                    self.run_pinned_action(
                        target,
                        PinnedActionSpec {
                            op_name: "ROLLBACK TO SAVEPOINT",
                            allow_missing_or_unleased: false,
                            control: PinnedOpControl::Keep,
                            tx_op: PinnedTxOp::RollbackToSavepoint(sp),
                        },
                        &cancel_flag,
                    )
                } else {
                    self.run_pinned_action(
                        target,
                        PinnedActionSpec {
                            op_name: "ROLLBACK",
                            allow_missing_or_unleased: true,
                            control: PinnedOpControl::Take,
                            tx_op: PinnedTxOp::Rollback,
                        },
                        &cancel_flag,
                    )
                };
                match outcome {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_duckdb_err(req_id, &err)),
                }
            }
            DbRpcOp::Savepoint => {
                let sp = req
                    .savepoint
                    .ok_or_else(|| "DBRPC Savepoint frame missing savepoint name".to_string())?;
                validate_sql_identifier(&sp, "savepoint").map_err(|e| e.to_string())?;
                let target = LeaseTarget {
                    pool_id,
                    slot: req.lease_slot,
                    generation: req.lease_generation,
                };
                match self.run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name: "SAVEPOINT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Keep,
                        tx_op: PinnedTxOp::Savepoint(sp),
                    },
                    &cancel_flag,
                ) {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                    )),
                    Err(err) => Ok(encode_duckdb_err(req_id, &err)),
                }
            }
            DbRpcOp::Cancel => {
                if req.lease_generation == 0 {
                    entry.inner.interrupt_all();
                } else if self
                    .cancel_pinned_slot(pool_id, req.lease_slot, req.lease_generation)
                    .is_err()
                {
                    return Ok(Self::encode_stale_generation_err(req_id));
                }
                Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                ))
            }
            DbRpcOp::Close => {
                self.close_pool(pool_id);
                Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req_id, 0, None),
                ))
            }
            other => Err(format!(
                "unsupported DBRPC op {other:?} in DuckDB broker pool"
            )),
        }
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
