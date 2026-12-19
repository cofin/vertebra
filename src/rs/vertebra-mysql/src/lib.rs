//! `vertebra-mysql` — Standalone PyO3 extension (`vertebra.db.adapters.mysql._native`) for MySQL 8.4/9 and MariaDB.

pub mod arrow_ipc;
pub mod client;
pub mod codecs;
pub mod config;
mod cursor;
pub mod errors;
#[cfg(any(test, feature = "test-server"))]
pub mod loopback;
pub mod protocol;

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Params, Value};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use vertebra_core::broker::DIALECT_TAG_MYSQL;
use vertebra_db::py_async::block_on_db;
use vertebra_db::py_broker::BrokerPoolRegistry;
pub use vertebra_db::py_broker::FREE_THREADED;
use vertebra_db::{
    BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest,
    DbRpcEncodedResponse, DbRpcScalar, dispatch_dbrpc_request, encode_dbrpc_response_frame,
    encode_stale_generation_err, new_broker_engine_pycapsule,
};

use crate::client::{DecodedCell, DecodedResultSet, MySQLClientCore, execute_result_set_on_conn};

pub use arrow_ipc::{
    DEFAULT_MYSQL_ARROW_SHM_CAPACITY, MYSQL_ARROW_DECIMAL_SCALE, ShmArrowBatchHandle,
    decode_arrow_ipc_to_mysql_rows, encode_result_set_to_arrow_ipc, encode_result_set_to_shm,
    encode_result_set_to_shm_batches, next_mysql_shm_name, open_mysql_shm_writer,
    write_mysql_shm_frame,
};
pub use client::{AsyncMySQLClient, MYSQL_COMPLETION_DRAINER_ATTR, SyncMySQLClient};
pub use config::{MySQLConnectConfig, MySQLSslMode};
pub use errors::{MySQLError, MySQLErrorKind, classify_mysql_error, map_mysql_error};
#[cfg(feature = "test-server")]
pub use loopback::MySQLWireTestServer;
pub use protocol::{
    HandshakeV10, PlaceholderPlan, compute_caching_sha2_scramble,
    compute_caching_sha2_scramble_bytes, compute_mysql_native_scramble,
    compute_mysql_native_scramble_bytes, decode_mysql_packet, encode_mysql_packet,
    encrypt_caching_sha2_rsa, encrypt_caching_sha2_rsa_password, normalize_mysql_placeholders,
    split_sql_statements,
};

fn scalar_to_mysql_value(scalar: &DbRpcScalar) -> Value {
    match scalar {
        DbRpcScalar::Null => Value::NULL,
        DbRpcScalar::Bool(b) => Value::Int(i64::from(*b)),
        DbRpcScalar::Int(v) => Value::Int(*v),
        DbRpcScalar::UInt(v) => Value::UInt(*v),
        DbRpcScalar::Float(v) => Value::Double(*v),
        DbRpcScalar::Str(s) => Value::Bytes(s.as_bytes().to_vec()),
        DbRpcScalar::Bytes(b) => Value::Bytes(b.clone()),
    }
}

fn mysql_cell_to_scalar(cell: &DecodedCell) -> DbRpcScalar {
    match cell {
        DecodedCell::Null => DbRpcScalar::Null,
        DecodedCell::Bool(b) => DbRpcScalar::Bool(*b),
        DecodedCell::Int(v) => DbRpcScalar::Int(*v),
        DecodedCell::UInt(v) => DbRpcScalar::UInt(*v),
        DecodedCell::Float(v) => DbRpcScalar::Float(*v),
        DecodedCell::Text(s) | DecodedCell::Decimal(s) | DecodedCell::Json(s) => {
            DbRpcScalar::Str(s.clone())
        }
        DecodedCell::Bytes(b) => DbRpcScalar::Bytes(b.clone()),
        DecodedCell::Date(y, m, d) => DbRpcScalar::Str(format!("{y:04}-{m:02}-{d:02}")),
        DecodedCell::DateTime(y, m, d, hh, mm, ss, us) => DbRpcScalar::Str(format!(
            "{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{us:06}Z"
        )),
        DecodedCell::Time(is_neg, days, hh, mm, ss, us) => {
            let sign = if *is_neg { "-" } else { "" };
            let total_hours = u64::from(*days) * 24 + u64::from(*hh);
            DbRpcScalar::Str(format!("{sign}{total_hours:02}:{mm:02}:{ss:02}.{us:06}"))
        }
    }
}

fn mysql_error_class(kind: MySQLErrorKind) -> &'static str {
    match kind {
        MySQLErrorKind::ImproperConfiguration => "DatabaseError",
        other => other.python_exception_name(),
    }
}

fn encode_mysql_err(request_id: u64, err: &MySQLError) -> Vec<u8> {
    encode_dbrpc_response_frame(
        &DbRpcEncodedResponse::error(request_id, mysql_error_class(err.kind), err.to_string())
            .with_sqlstate(err.sqlstate.clone()),
    )
}

fn encode_mysql_result_set(req_id: u64, rs: DecodedResultSet) -> Vec<u8> {
    let resp = if rs.columns.is_empty() {
        DbRpcEncodedResponse::ok_count(
            req_id,
            i64::try_from(rs.affected_rows).unwrap_or(i64::MAX),
            rs.last_insert_id,
        )
    } else {
        let columns = rs.columns.into_iter().map(|(n, _)| n).collect();
        let rows = rs
            .rows
            .iter()
            .map(|row| row.iter().map(mysql_cell_to_scalar).collect())
            .collect();
        DbRpcEncodedResponse::ok_rows(
            req_id,
            i64::try_from(rs.affected_rows).unwrap_or(i64::MAX),
            columns,
            rows,
        )
    };
    encode_dbrpc_response_frame(&resp)
}

type PinnedMySqlConn = Arc<tokio::sync::Mutex<Option<(u64, Conn)>>>;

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

enum PinnedSqlOp {
    Commit,
    Rollback,
    QueryDrop(String),
}

struct PinnedActionSpec {
    op_name: &'static str,
    allow_missing_or_unleased: bool,
    control: PinnedOpControl,
    sql_op: PinnedSqlOp,
}

#[derive(Default)]
struct PinnedSlotState {
    high_water_gen: u64,
    begin_seq: u64,
    entry: Option<PinnedMySqlConn>,
    active_conn_id: Option<(u64, u32)>,
}

enum PinnedActionLookup {
    Missing {
        allow: bool,
    },
    Active {
        pinned_conn: Option<PinnedMySqlConn>,
        evicted: Option<PinnedMySqlConn>,
        newer_evicted: bool,
    },
    Stale,
}

/// Shared-memory broker backend managing broker-hosted MySQL pools (`DIALECT_TAG_MYSQL = 2`).
pub struct MySQLBrokerBackend {
    pools: BrokerPoolRegistry<MySQLClientCore>,
    pinned: StdMutex<HashMap<(u64, u32), PinnedSlotState>>,
}

impl Default for MySQLBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MySQLBrokerBackend {
    /// Construct a new [`MySQLBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            pools: BrokerPoolRegistry::new(),
            pinned: StdMutex::new(HashMap::new()),
        }
    }

    fn stale_generation_err() -> MySQLError {
        MySQLError::operational("stale lease generation for active pinned transaction")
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
    ) -> Result<(u64, Option<PinnedMySqlConn>), ()> {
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
        state.active_conn_id = None;
        Ok((state.begin_seq, state.entry.take()))
    }

    fn inspect_pinned_for_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<(u64, PinnedMySqlConn)>, ()> {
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
        target: &PinnedMySqlConn,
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
                state.active_conn_id = None;
            }
        }
    }

    fn error_on_drained_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> MySQLError {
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
            MySQLError::operational("pinned transaction was closed or superseded")
        }
    }

    fn take_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedMySqlConn,
    ) -> Option<PinnedMySqlConn> {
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
            state.active_conn_id = None;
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
        conn_id: u32,
        entry: PinnedMySqlConn,
    ) -> Result<Option<PinnedMySqlConn>, ()> {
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
        state.active_conn_id = Some((lease_generation, conn_id));
        Ok(state.entry.replace(entry))
    }

    fn lookup_pinned_cancel_conn_id(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<u32>, ()> {
        let guard = self
            .pinned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = guard.get(&(pool_id, lease_slot)) else {
            return Ok(None);
        };
        if lease_generation < state.high_water_gen {
            return Err(());
        }
        Ok(state
            .active_conn_id
            .and_then(|(g, cid)| (g == lease_generation).then_some(cid)))
    }

    fn drain_pool_pinned(&self, pool_id: u64) -> Vec<PinnedMySqlConn> {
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

    async fn rollback_and_release(mut conn: Conn) -> Result<(), MySQLError> {
        if let Err(err) = conn.query_drop("ROLLBACK").await.map_err(MySQLError::from) {
            let _ = conn.disconnect().await;
            return Err(err);
        }
        drop(conn);
        Ok(())
    }

    async fn release_pinned_entry(entry: Option<PinnedMySqlConn>) -> Result<(), MySQLError> {
        if let Some(pinned_conn) = entry {
            let mut guard = pinned_conn.lock().await;
            if let Some((_, conn)) = guard.take() {
                drop(guard);
                return Self::rollback_and_release(conn).await;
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
                        active_conn_id: None,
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
            state.active_conn_id = None;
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
                state.active_conn_id = None;
                state.entry.take()
            }
        };
        PinnedActionLookup::Active {
            pinned_conn,
            evicted: None,
            newer_evicted: false,
        }
    }

    async fn run_pinned_action(
        &self,
        target: LeaseTarget,
        spec: PinnedActionSpec,
    ) -> Result<(), MySQLError> {
        let PinnedActionSpec {
            op_name,
            allow_missing_or_unleased,
            control,
            sql_op,
        } = spec;
        let lookup = self.lookup_pinned_action(&target, allow_missing_or_unleased, &control);
        match lookup {
            PinnedActionLookup::Missing { allow: true } => Ok(()),
            PinnedActionLookup::Missing { allow: false } => Err(MySQLError::operational(format!(
                "cannot {op_name}: no transaction is in progress"
            ))),
            PinnedActionLookup::Stale => Err(Self::stale_generation_err()),
            PinnedActionLookup::Active {
                evicted: Some(evicted),
                newer_evicted: true,
                ..
            } => {
                Self::release_pinned_entry(Some(evicted)).await?;
                if allow_missing_or_unleased {
                    Ok(())
                } else {
                    Err(MySQLError::operational(format!(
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
                    Err(MySQLError::operational(format!(
                        "cannot {op_name}: no transaction is in progress"
                    )))
                }
            }
            PinnedActionLookup::Active {
                pinned_conn: Some(pinned_conn),
                ..
            } => {
                let mut guard = pinned_conn.lock().await;
                let Some(pinned_gen) = guard.as_ref().map(|(g, _)| *g) else {
                    return if allow_missing_or_unleased {
                        Ok(())
                    } else {
                        Err(MySQLError::operational(format!(
                            "cannot {op_name}: no transaction is in progress"
                        )))
                    };
                };
                if target.generation < pinned_gen {
                    return Err(Self::stale_generation_err());
                }
                match control {
                    PinnedOpControl::Keep => {
                        if let Some((_, conn)) = guard.as_mut() {
                            Self::apply_pinned_sql_op(conn, &sql_op).await?;
                        }
                        Ok(())
                    }
                    PinnedOpControl::Take => {
                        if let Some((_, mut conn)) = guard.take() {
                            drop(guard);
                            let out = Self::apply_pinned_sql_op(&mut conn, &sql_op).await;
                            if out.is_err() {
                                let _ = conn.disconnect().await;
                            } else {
                                drop(conn);
                            }
                            out
                        } else {
                            Ok(())
                        }
                    }
                }
            }
        }
    }

    async fn apply_pinned_sql_op(conn: &mut Conn, sql_op: &PinnedSqlOp) -> Result<(), MySQLError> {
        match sql_op {
            PinnedSqlOp::Commit => conn.query_drop("COMMIT").await.map_err(MySQLError::from),
            PinnedSqlOp::Rollback => conn.query_drop("ROLLBACK").await.map_err(MySQLError::from),
            PinnedSqlOp::QueryDrop(stmt) => conn.query_drop(stmt).await.map_err(MySQLError::from),
        }
    }
}

impl BrokerEngineBackend for MySQLBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_MYSQL
    }

    fn dialect_name(&self) -> &'static str {
        "mysql"
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        let (norm, plan) = normalize_mysql_placeholders(sql);
        let param_count = match plan {
            PlaceholderPlan::Named(names) => names.len(),
            PlaceholderPlan::Positional => norm.bytes().filter(|&b| b == b'?').count(),
        };
        (norm, param_count)
    }
}

struct MySQLDbrpcDispatch<'a> {
    backend: &'a MySQLBrokerBackend,
    pool_id: u64,
}

impl MySQLDbrpcDispatch<'_> {
    fn require_pool(&self) -> Result<Arc<MySQLClientCore>, String> {
        self.backend
            .pools
            .get(self.pool_id)
            .ok_or_else(|| format!("unknown pool id {}", self.pool_id))
    }

    fn run_savepoint_stmt(
        &self,
        req: &DbRpcDecodedRequest,
        op_name: &'static str,
        stmt: String,
    ) -> Result<Vec<u8>, String> {
        let _core = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name,
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Keep,
                        sql_op: PinnedSqlOp::QueryDrop(stmt),
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_mysql_err(req.request_id, &err)),
        }
    }
}

impl BrokerDbrpcHandler for MySQLDbrpcDispatch<'_> {
    fn handle_execute(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let core = self.require_pool()?;
        let req_id = req.request_id;
        let raw_sql = req
            .sql
            .as_deref()
            .ok_or_else(|| "DBRPC Execute frame missing SQL".to_string())?;
        let (norm_sql, _) = self.backend.normalize_statement(raw_sql);
        let params = if req.params.is_empty() {
            Params::Empty
        } else {
            Params::Positional(req.params.iter().map(scalar_to_mysql_value).collect())
        };
        let pinned = if req.lease_generation > 0 {
            match self.backend.inspect_pinned_for_execute(
                self.pool_id,
                req.lease_slot,
                req.lease_generation,
            ) {
                Ok(found) => found,
                Err(()) => {
                    return Ok(self.backend.encode_stale_generation(self.pool_id, req));
                }
            }
        } else {
            None
        };
        let pool_id = self.pool_id;
        let outcome: Result<DecodedResultSet, MySQLError> = block_on_db(async move {
            if let Some((_, pinned_conn)) = pinned {
                let mut stale_to_evict: Option<Conn> = None;
                {
                    let mut guard = pinned_conn.lock().await;
                    if let Some((pinned_gen, conn)) = guard.as_mut() {
                        if *pinned_gen == req.lease_generation {
                            return execute_result_set_on_conn(conn, norm_sql, params).await;
                        }
                        if req.lease_generation > *pinned_gen && *pinned_gen > 0 {
                            if let Some((_, c)) = guard.take() {
                                stale_to_evict = Some(c);
                            }
                        } else {
                            return Err(MySQLBrokerBackend::stale_generation_err());
                        }
                    } else {
                        drop(guard);
                        return Err(self.backend.error_on_drained_execute(
                            pool_id,
                            req.lease_slot,
                            req.lease_generation,
                        ));
                    }
                }
                if let Some(stale) = stale_to_evict {
                    self.backend.clear_stale_pinned_after_eviction(
                        pool_id,
                        req.lease_slot,
                        req.lease_generation,
                        &pinned_conn,
                    );
                    let _ = MySQLBrokerBackend::rollback_and_release(stale).await;
                }
            }
            core.execute_result_set(norm_sql, params).await
        });
        match outcome {
            Ok(rs) => Ok(encode_mysql_result_set(req_id, rs)),
            Err(err) => Ok(encode_mysql_err(req_id, &err)),
        }
    }

    fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _core = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "NotSupportedError",
            "EXECUTE_MANY is not supported in MySQL broker pool",
        )))
    }

    fn handle_begin(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let core = self.require_pool()?;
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
        let outcome: Result<Conn, MySQLError> = block_on_db(async move {
            let _ = MySQLBrokerBackend::release_pinned_entry(previous).await;
            let mut conn = core.acquire_pool_conn().await?;
            if let Err(err) = conn
                .query_drop("START TRANSACTION")
                .await
                .map_err(MySQLError::from)
            {
                let _ = conn.disconnect().await;
                return Err(err);
            }
            Ok(conn)
        });
        match outcome {
            Ok(conn) => {
                let conn_id = conn.id();
                let entry = Arc::new(tokio::sync::Mutex::new(Some((req.lease_generation, conn))));
                let pool_alive = self.backend.has_pool(self.pool_id);
                let stale = if pool_alive {
                    self.backend
                        .install_pinned_entry(
                            self.pool_id,
                            req.lease_slot,
                            req.lease_generation,
                            begin_seq,
                            conn_id,
                            Arc::clone(&entry),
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
                if reject_entry.is_some() || raced.is_some() || stale_entry.is_some() {
                    block_on_db(async move {
                        let _ = MySQLBrokerBackend::release_pinned_entry(reject_entry).await;
                        let _ = MySQLBrokerBackend::release_pinned_entry(raced).await;
                        let _ = MySQLBrokerBackend::release_pinned_entry(stale_entry).await;
                    });
                }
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
            Err(err) => Ok(encode_mysql_err(req_id, &err)),
        }
    }

    fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _core = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name: "COMMIT",
                        allow_missing_or_unleased: false,
                        control: PinnedOpControl::Take,
                        sql_op: PinnedSqlOp::Commit,
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_mysql_err(req.request_id, &err)),
        }
    }

    fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _core = self.require_pool()?;
        let target = LeaseTarget {
            pool_id: self.pool_id,
            slot: req.lease_slot,
            generation: req.lease_generation,
        };
        let outcome = block_on_db(async move {
            self.backend
                .run_pinned_action(
                    target,
                    PinnedActionSpec {
                        op_name: "ROLLBACK",
                        allow_missing_or_unleased: true,
                        control: PinnedOpControl::Take,
                        sql_op: PinnedSqlOp::Rollback,
                    },
                )
                .await
        });
        match outcome {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(encode_mysql_err(req.request_id, &err)),
        }
    }

    fn handle_savepoint(&self, req: &DbRpcDecodedRequest, name: &str) -> Result<Vec<u8>, String> {
        self.run_savepoint_stmt(req, "SAVEPOINT", format!("SAVEPOINT `{name}`"))
    }

    fn handle_release_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_savepoint_stmt(
            req,
            "RELEASE SAVEPOINT",
            format!("RELEASE SAVEPOINT `{name}`"),
        )
    }

    fn handle_rollback_to_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_savepoint_stmt(
            req,
            "ROLLBACK TO SAVEPOINT",
            format!("ROLLBACK TO SAVEPOINT `{name}`"),
        )
    }

    fn handle_fetch_chunk(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _core = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
            req.request_id,
            "DataError",
            "unknown or exhausted cursor for FETCH_CHUNK",
        )))
    }

    fn handle_cancel(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let core = self.require_pool()?;
        if req.lease_generation > 0 {
            match self.backend.lookup_pinned_cancel_conn_id(
                self.pool_id,
                req.lease_slot,
                req.lease_generation,
            ) {
                Err(()) => Ok(self.backend.encode_stale_generation(self.pool_id, req)),
                Ok(Some(conn_id)) => {
                    match block_on_db(async move { core.cancel_query_by_id(conn_id).await }) {
                        Ok(_) => Ok(encode_dbrpc_response_frame(
                            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                        )),
                        Err(err) => Ok(encode_mysql_err(req.request_id, &err)),
                    }
                }
                Ok(None) => Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                )),
            }
        } else {
            match block_on_db(async move { core.cancel_active_query().await }) {
                Ok(_) => Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                )),
                Err(err) => Ok(encode_mysql_err(req.request_id, &err)),
            }
        }
    }

    fn handle_close(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let _core = self.require_pool()?;
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }
}

impl BrokerPoolBackend for MySQLBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        if max_size == 0 {
            return Err("MySQL pool max_size must be >= 1".to_string());
        }
        let pool_max = max_size as usize;
        let pool_min = 1usize.min(pool_max);
        let config = MySQLConnectConfig::from_dsn_and_kwargs(
            dsn,
            None,
            None,
            None,
            None,
            None,
            None,
            Some("prefer"),
            None,
            None,
            None,
            10_000,
            30_000,
            30_000,
            pool_min,
            pool_max,
            128,
            "utf8mb4",
            true,
            None,
            None,
            "PUBLIC",
            false,
            None,
            None,
            None,
        )
        .map_err(|e| e.to_string())?;
        let core = MySQLClientCore::new(config);
        Ok(self.pools.register(core))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let dispatch = MySQLDbrpcDispatch {
            backend: self,
            pool_id,
        };
        dispatch_dbrpc_request(&dispatch, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        let removed = self.pools.remove(pool_id);
        let drained = self.drain_pool_pinned(pool_id);
        if !drained.is_empty() {
            block_on_db(async move {
                for pinned in drained {
                    let _ = Self::release_pinned_entry(Some(pinned)).await;
                }
            });
        }
        if let Some(core) = removed {
            let _ = block_on_db(async move { core.close().await });
        }
    }
}

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for MySQL (`DIALECT_TAG_MYSQL = 2`).
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(MySQLBrokerBackend::new()))
}

#[pymodule(name = "_native", gil_used = false)]
fn _mysql(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::install_rustls_provider();
    m.add_function(wrap_pyfunction!(broker_engine_capsule, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_class::<SyncMySQLClient>()?;
    m.add_class::<AsyncMySQLClient>()?;
    #[cfg(feature = "test-server")]
    m.add_class::<MySQLWireTestServer>()?;
    m.add_function(wrap_pyfunction!(compute_caching_sha2_scramble, m)?)?;
    m.add_function(wrap_pyfunction!(compute_mysql_native_scramble, m)?)?;
    m.add_function(wrap_pyfunction!(encrypt_caching_sha2_rsa_password, m)?)?;
    m.add_function(wrap_pyfunction!(map_mysql_error, m)?)?;
    m.add_function(wrap_pyfunction!(next_mysql_shm_name, m)?)?;
    cursor::register(m)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_rejects_suspended_begin_cancelled_by_rollback_and_drained_execute() {
        let backend = MySQLBrokerBackend::new();
        let pool_id = 42u64;
        let slot = 0u32;

        let (seq_1, prev_1) = backend.begin_pinned_slot(pool_id, slot, 1).unwrap();
        assert!(prev_1.is_none());

        block_on_db(backend.run_pinned_action(
            LeaseTarget {
                pool_id,
                slot,
                generation: 2,
            },
            PinnedActionSpec {
                op_name: "ROLLBACK",
                allow_missing_or_unleased: true,
                control: PinnedOpControl::Take,
                sql_op: PinnedSqlOp::Rollback,
            },
        ))
        .unwrap();

        let dummy_conn: PinnedMySqlConn = Arc::new(tokio::sync::Mutex::new(None));
        assert!(
            backend
                .install_pinned_entry(pool_id, slot, 1, seq_1, 101, Arc::clone(&dummy_conn))
                .is_err()
        );

        let (seq_2, prev_2) = backend.begin_pinned_slot(pool_id, slot, 2).unwrap();
        assert!(prev_2.is_none());
        let active_conn: PinnedMySqlConn = Arc::new(tokio::sync::Mutex::new(None));
        assert!(
            backend
                .install_pinned_entry(pool_id, slot, 2, seq_2, 102, Arc::clone(&active_conn))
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
    }
}
