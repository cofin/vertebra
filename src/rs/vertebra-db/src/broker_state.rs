//! Generic shared-memory broker engine state machine (`GenericBrokerEngine<D: BrokerDialect>`).
//!
//! Consolidates pinned transaction slot management, monotonic lease-generation fencing,
//! savepoint lifecycle dispatch, Arrow SHM paging queues, and drop/close cleanup across
//! `vertebra-*` SQL broker implementations without holding slot-table locks across I/O.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use vertebra_core::shm::ShmRegion;

use crate::arrow_shm::{release_owned_shm_arrow_region, write_shm_arrow_region};
use crate::broker_capsule::{
    BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest,
    DbRpcEncodedResponse, DbRpcScalar, PlaceholderStyle, dispatch_dbrpc_request,
    encode_dbrpc_response_frame, encode_stale_generation_err, normalize_placeholders,
};

static BROKER_SHM_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_broker_shm_name(prefix: &str) -> String {
    let seq = BROKER_SHM_SEQ.fetch_add(1, Ordering::Relaxed);
    let short_prefix: String = prefix
        .bytes()
        .filter(u8::is_ascii_alphanumeric)
        .take(8)
        .map(char::from)
        .collect();
    let tag = if short_prefix.is_empty() {
        "db"
    } else {
        short_prefix.as_str()
    };
    format!("vtb-{tag}-{:x}-{seq:x}", std::process::id())
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Operation dispatched onto a pinned native connection inside a broker transaction.
pub enum BrokerPinnedOp<'a> {
    Begin,
    Execute {
        sql: &'a str,
        params: &'a [DbRpcScalar],
        named_params: Option<&'a BTreeMap<String, DbRpcScalar>>,
    },
    ExecuteMany {
        sql: &'a str,
        params: &'a [DbRpcScalar],
        named_params: Option<&'a BTreeMap<String, DbRpcScalar>>,
    },
    Commit,
    Rollback,
    Savepoint(&'a str),
    ReleaseSavepoint(&'a str),
    RollbackToSavepoint(&'a str),
}

/// Operation dispatched onto an unpinned pool connection outside an explicit transaction.
pub enum BrokerUnpinnedOp<'a> {
    Execute {
        sql: &'a str,
        params: &'a [DbRpcScalar],
        named_params: Option<&'a BTreeMap<String, DbRpcScalar>>,
    },
    ExecuteMany {
        sql: &'a str,
        params: &'a [DbRpcScalar],
        named_params: Option<&'a BTreeMap<String, DbRpcScalar>>,
    },
}

/// One serialized Arrow IPC page emitted by a dialect's Arrow query path.
#[derive(Clone, Debug)]
pub struct BrokerArrowPage {
    pub ipc_bytes: Vec<u8>,
    pub row_count: usize,
}

/// Complete or paged Arrow IPC query result queued by [`GenericBrokerEngine`].
#[derive(Clone, Debug)]
pub struct BrokerArrowResult {
    pub columns: Vec<String>,
    pub pages: VecDeque<BrokerArrowPage>,
}

/// Outcome returned by [`BrokerDialect::execute_pinned`] or [`BrokerDialect::execute_unpinned`].
#[derive(Clone, Debug)]
pub enum BrokerExecOutcome {
    Count {
        rowcount: i64,
        lastrowid: Option<u64>,
    },
    Rows {
        rowcount: i64,
        columns: Vec<String>,
        rows: Vec<Vec<DbRpcScalar>>,
    },
    Arrow(BrokerArrowResult),
}

/// Split a raw Arrow IPC stream into pages of at most `chunk_rows` rows each.
#[cfg(feature = "arrow-ffi")]
pub fn split_ipc_into_pages(
    ipc_bytes: &[u8],
    chunk_rows: usize,
) -> Result<VecDeque<BrokerArrowPage>, String> {
    use std::io::Cursor;

    use arrow_ipc::reader::StreamReader;
    use arrow_ipc::writer::StreamWriter;

    let chunk_rows = chunk_rows.max(1);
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
            let slice = batch.slice(offset, take);
            let mut buf = Vec::new();
            let mut writer = StreamWriter::try_new(&mut buf, schema.as_ref())
                .map_err(|e| format!("failed to initialize Arrow IPC page writer: {e}"))?;
            writer
                .write(&slice)
                .map_err(|e| format!("failed to write Arrow IPC page batch: {e}"))?;
            writer
                .finish()
                .map_err(|e| format!("failed to finish Arrow IPC page writer: {e}"))?;
            pages.push_back(BrokerArrowPage {
                ipc_bytes: buf,
                row_count: take,
            });
            offset += take;
        }
    }
    if pages.is_empty() {
        let mut buf = Vec::new();
        let mut writer = StreamWriter::try_new(&mut buf, schema.as_ref())
            .map_err(|e| format!("failed to initialize empty Arrow IPC page writer: {e}"))?;
        writer
            .finish()
            .map_err(|e| format!("failed to finish empty Arrow IPC page writer: {e}"))?;
        pages.push_back(BrokerArrowPage {
            ipc_bytes: buf,
            row_count: 0,
        });
    }
    Ok(pages)
}

/// Dialect-specific hooks plugged into [`GenericBrokerEngine`].
pub trait BrokerDialect: Send + Sync + 'static {
    type Pool: Send + Sync + 'static;
    type Conn: Send + 'static;
    type CancelToken: Send + Sync + 'static;
    type Error: fmt::Display + Send + 'static;

    /// Canonical dialect tag (`vertebra_core::broker::DIALECT_TAG_*`).
    fn dialect_tag(&self) -> u16;

    /// Canonical lowercase dialect name (e.g. `"sqlite"`, `"postgres"`).
    fn dialect_name(&self) -> &'static str;

    /// Default placeholder style used by [`Self::normalize_statement`].
    fn placeholder_style(&self) -> PlaceholderStyle;

    /// Normalize SQL placeholders for `ShmStatementCache` plan storage.
    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        normalize_placeholders(sql, self.placeholder_style())
    }

    /// Whether this dialect supports DBRPC `named_params` maps.
    fn supports_named_params(&self) -> bool {
        false
    }

    /// Open a bounded native pool for `dsn` and `max_size`.
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String>;

    /// Drain or close a pool when removed from the broker registry.
    fn close_pool(&self, _pool: Arc<Self::Pool>) {}

    /// Acquire a native connection from `pool` to pin to a transaction lease slot.
    fn acquire_native(&self, pool: &Arc<Self::Pool>) -> Result<Self::Conn, Self::Error>;

    /// Execute a statement or transaction control operation on a pinned connection.
    fn execute_pinned(
        &self,
        conn: &mut Self::Conn,
        op: BrokerPinnedOp<'_>,
    ) -> Result<BrokerExecOutcome, Self::Error>;

    /// Execute a statement outside an explicit transaction on `pool`.
    fn execute_unpinned(
        &self,
        pool: &Arc<Self::Pool>,
        op: BrokerUnpinnedOp<'_>,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        let mut conn = self.acquire_native(pool)?;
        let pinned_op = match op {
            BrokerUnpinnedOp::Execute {
                sql,
                params,
                named_params,
            } => BrokerPinnedOp::Execute {
                sql,
                params,
                named_params,
            },
            BrokerUnpinnedOp::ExecuteMany {
                sql,
                params,
                named_params,
            } => BrokerPinnedOp::ExecuteMany {
                sql,
                params,
                named_params,
            },
        };
        let result = self.execute_pinned(&mut conn, pinned_op);
        self.reset_connection(pool, conn);
        result
    }

    /// Clean up and return (or close) a native connection after commit, rollback, eviction, or drop.
    fn reset_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn);

    /// Extract an optional out-of-band cancellation token from a pinned connection.
    fn cancel_handle(&self, _conn: &Self::Conn) -> Option<Self::CancelToken> {
        None
    }

    /// Trigger cancellation on a previously captured cancel token.
    fn trigger_cancel(&self, _token: &Self::CancelToken) {}

    /// Map a dialect error into `(python_exception_class_name, optional_5char_sqlstate)`.
    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>);

    /// Optional dialect hook for Arrow IPC query execution when `req.chunk_rows > 0`.
    fn select_arrow_ipc(
        &self,
        _pool: &Arc<Self::Pool>,
        _conn: Option<&mut Self::Conn>,
        _req: &DbRpcDecodedRequest,
    ) -> Result<Option<BrokerArrowResult>, Self::Error> {
        Ok(None)
    }
}

type PinnedConnSlot<C> = Arc<Mutex<Option<(u64, C)>>>;
type PinnedSlotMap<C, K> = HashMap<(u64, u32), PinnedSlotState<C, K>>;
type ArrowCursorKey = (u64, u32, u64, u64);

struct PinnedSlotState<C, K> {
    high_water_gen: u64,
    entry: Option<PinnedConnSlot<C>>,
    cancel_token: Option<(u64, K)>,
}

impl<C, K> Default for PinnedSlotState<C, K> {
    fn default() -> Self {
        Self {
            high_water_gen: 0,
            entry: None,
            cancel_token: None,
        }
    }
}

struct ArrowPageCursor {
    current_shm: String,
    columns: Vec<String>,
    remaining: VecDeque<BrokerArrowPage>,
}

/// Shared broker state machine parameterized by [`BrokerDialect`].
pub struct GenericBrokerEngine<D: BrokerDialect> {
    dialect: D,
    next_pool_id: AtomicU64,
    pools: RwLock<HashMap<u64, Arc<D::Pool>>>,
    pinned: Mutex<PinnedSlotMap<D::Conn, D::CancelToken>>,
    arrow_cursors: Mutex<HashMap<ArrowCursorKey, ArrowPageCursor>>,
    active_shm: Mutex<HashMap<String, (u64, Arc<ShmRegion>)>>,
}

impl<D: BrokerDialect> GenericBrokerEngine<D> {
    /// Construct a new [`GenericBrokerEngine`] wrapping `dialect`.
    #[must_use]
    pub fn new(dialect: D) -> Self {
        Self {
            dialect,
            next_pool_id: AtomicU64::new(1),
            pools: RwLock::new(HashMap::new()),
            pinned: Mutex::new(HashMap::new()),
            arrow_cursors: Mutex::new(HashMap::new()),
            active_shm: Mutex::new(HashMap::new()),
        }
    }

    /// Borrow the underlying dialect implementation.
    #[must_use]
    pub fn dialect(&self) -> &D {
        &self.dialect
    }

    fn get_pool(&self, pool_id: u64) -> Option<Arc<D::Pool>> {
        self.pools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&pool_id)
            .cloned()
    }

    fn encode_dialect_err(&self, request_id: u64, err: &D::Error) -> Vec<u8> {
        let (class_name, sqlstate) = self.dialect.classify_error(err);
        encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::error(request_id, class_name, err.to_string())
                .with_sqlstate(sqlstate),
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
        let guard = lock_mutex(&self.pinned);
        if let Some(state) = guard.get(&(pool_id, lease_slot))
            && lease_generation < state.high_water_gen
        {
            return Err(state.high_water_gen);
        }
        Ok(())
    }

    fn release_shm_name(&self, shm_name: &str) {
        let removed = lock_mutex(&self.active_shm).remove(shm_name);
        if let Some((_, region)) = removed {
            let _ = release_owned_shm_arrow_region(shm_name, &region);
        }
    }

    fn retire_cursors_for_slot(&self, pool_id: u64, lease_slot: u32, min_generation: Option<u64>) {
        let shms_to_release: Vec<String> = {
            let mut cursors = lock_mutex(&self.arrow_cursors);
            let keys: Vec<ArrowCursorKey> = cursors
                .keys()
                .copied()
                .filter(|&(pid, slot, generation, _)| {
                    pid == pool_id
                        && slot == lease_slot
                        && min_generation
                            .is_none_or(|min_gen| generation > 0 && generation < min_gen)
                })
                .collect();
            keys.into_iter()
                .filter_map(|key| cursors.remove(&key).map(|c| c.current_shm))
                .collect()
        };
        for shm in shms_to_release {
            self.release_shm_name(&shm);
        }
    }

    fn retire_pool_resources(&self, pool_id: u64) {
        let shms_from_cursors: Vec<String> = {
            let mut cursors = lock_mutex(&self.arrow_cursors);
            let keys: Vec<ArrowCursorKey> = cursors
                .keys()
                .copied()
                .filter(|&(pid, _, _, _)| pid == pool_id)
                .collect();
            keys.into_iter()
                .filter_map(|key| cursors.remove(&key).map(|c| c.current_shm))
                .collect()
        };
        for shm in shms_from_cursors {
            self.release_shm_name(&shm);
        }

        let remaining_shms: Vec<(String, Arc<ShmRegion>)> = {
            let mut active = lock_mutex(&self.active_shm);
            let names: Vec<String> = active
                .iter()
                .filter_map(|(name, (pid, _))| (*pid == pool_id).then_some(name.clone()))
                .collect();
            names
                .into_iter()
                .filter_map(|name| active.remove(&name).map(|(_, region)| (name, region)))
                .collect()
        };
        for (name, region) in remaining_shms {
            let _ = release_owned_shm_arrow_region(&name, &region);
        }
    }

    fn cleanup_evicted_slot(&self, pool: &Arc<D::Pool>, slot: PinnedConnSlot<D::Conn>) {
        let conn = {
            let mut guard = lock_mutex(&slot);
            guard.take().map(|(_, conn)| conn)
        };
        if let Some(mut conn) = conn {
            let _ = self
                .dialect
                .execute_pinned(&mut conn, BrokerPinnedOp::Rollback);
            self.dialect.reset_connection(pool, conn);
        }
    }

    fn publish_arrow_result(
        &self,
        pool_id: u64,
        req: &DbRpcDecodedRequest,
        mut arrow: BrokerArrowResult,
    ) -> Result<Vec<u8>, String> {
        let first_page = arrow.pages.pop_front().unwrap_or(BrokerArrowPage {
            ipc_bytes: Vec::new(),
            row_count: 0,
        });
        let shm_name = next_broker_shm_name(self.dialect.dialect_name());
        let (norm_name, _byte_len, region) =
            write_shm_arrow_region(&shm_name, &first_page.ipc_bytes)?;
        lock_mutex(&self.active_shm).insert(norm_name.clone(), (pool_id, region));

        let has_more = !arrow.pages.is_empty();
        if has_more {
            let key = (
                pool_id,
                req.lease_slot,
                req.lease_generation,
                req.request_id,
            );
            let prev = lock_mutex(&self.arrow_cursors).insert(
                key,
                ArrowPageCursor {
                    current_shm: norm_name.clone(),
                    columns: arrow.columns.clone(),
                    remaining: arrow.pages,
                },
            );
            if let Some(old) = prev {
                self.release_shm_name(&old.current_shm);
            }
        }

        let resp = DbRpcEncodedResponse::ok_arrow_shm(
            req.request_id,
            first_page.row_count as i64,
            arrow.columns,
            norm_name,
        )
        .with_has_more(has_more);
        Ok(encode_dbrpc_response_frame(&resp))
    }

    fn encode_outcome(
        &self,
        pool_id: u64,
        req: &DbRpcDecodedRequest,
        outcome: BrokerExecOutcome,
    ) -> Result<Vec<u8>, String> {
        match outcome {
            BrokerExecOutcome::Count {
                rowcount,
                lastrowid,
            } => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, rowcount, lastrowid),
            )),
            BrokerExecOutcome::Rows {
                rowcount,
                columns,
                rows,
            } => Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_rows(
                req.request_id,
                rowcount,
                columns,
                rows,
            ))),
            BrokerExecOutcome::Arrow(arrow) => self.publish_arrow_result(pool_id, req, arrow),
        }
    }

    fn lookup_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<PinnedConnSlot<D::Conn>>, u64> {
        let guard = lock_mutex(&self.pinned);
        let Some(state) = guard.get(&(pool_id, lease_slot)) else {
            return Ok(None);
        };
        if lease_generation > 0 && lease_generation < state.high_water_gen {
            return Err(state.high_water_gen);
        }
        Ok(state.entry.clone())
    }

    fn take_pinned_slot(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<PinnedConnSlot<D::Conn>>, u64> {
        let mut guard = lock_mutex(&self.pinned);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            return Ok(None);
        };
        if lease_generation > 0 && lease_generation < state.high_water_gen {
            return Err(state.high_water_gen);
        }
        if lease_generation > state.high_water_gen {
            state.high_water_gen = lease_generation;
        }
        state.cancel_token = None;
        Ok(state.entry.take())
    }
}

impl<D: BrokerDialect> Drop for GenericBrokerEngine<D> {
    fn drop(&mut self) {
        let pools: HashMap<u64, Arc<D::Pool>> = {
            let mut guard = self.pools.write().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        let pinned_entries: Vec<(u64, PinnedConnSlot<D::Conn>)> = {
            let mut guard = lock_mutex(&self.pinned);
            guard
                .drain()
                .filter_map(|((pool_id, _), state)| state.entry.map(|entry| (pool_id, entry)))
                .collect()
        };
        for (pool_id, slot) in pinned_entries {
            if let Some(pool) = pools.get(&pool_id) {
                self.cleanup_evicted_slot(pool, slot);
            }
        }
        let shms: Vec<(String, Arc<ShmRegion>)> = {
            lock_mutex(&self.arrow_cursors).clear();
            let mut active = lock_mutex(&self.active_shm);
            active
                .drain()
                .map(|(name, (_, region))| (name, region))
                .collect()
        };
        for (name, region) in shms {
            let _ = release_owned_shm_arrow_region(&name, &region);
        }
        for (_, pool) in pools {
            self.dialect.close_pool(pool);
        }
    }
}

impl<D: BrokerDialect> BrokerEngineBackend for GenericBrokerEngine<D> {
    fn dialect_tag(&self) -> u16 {
        self.dialect.dialect_tag()
    }

    fn dialect_name(&self) -> &'static str {
        self.dialect.dialect_name()
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.dialect.normalize_statement(sql)
    }
}

impl<D: BrokerDialect> BrokerPoolBackend for GenericBrokerEngine<D> {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        let pool = self.dialect.open_pool(dsn, max_size)?;
        let pool_id = self.next_pool_id.fetch_add(1, Ordering::Relaxed);
        self.pools
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(pool_id, pool);
        Ok(pool_id)
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let Some(pool) = self.get_pool(pool_id) else {
            return Err(format!(
                "unknown {} broker pool id {pool_id}",
                self.dialect.dialect_name()
            ));
        };
        let handler = PoolRequestHandler {
            engine: self,
            pool_id,
            pool,
        };
        dispatch_dbrpc_request(&handler, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        let removed_pool = self
            .pools
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&pool_id);
        let evicted_slots: Vec<PinnedConnSlot<D::Conn>> = {
            let mut guard = lock_mutex(&self.pinned);
            let keys: Vec<(u64, u32)> = guard
                .keys()
                .copied()
                .filter(|&(pid, _)| pid == pool_id)
                .collect();
            keys.into_iter()
                .filter_map(|key| guard.remove(&key).and_then(|state| state.entry))
                .collect()
        };
        if let Some(pool) = removed_pool {
            for slot in evicted_slots {
                self.cleanup_evicted_slot(&pool, slot);
            }
            self.retire_pool_resources(pool_id);
            self.dialect.close_pool(pool);
        } else {
            self.retire_pool_resources(pool_id);
        }
    }
}

struct PoolRequestHandler<'a, D: BrokerDialect> {
    engine: &'a GenericBrokerEngine<D>,
    pool_id: u64,
    pool: Arc<D::Pool>,
}

impl<D: BrokerDialect> PoolRequestHandler<'_, D> {
    fn run_pinned_tx_control(
        &self,
        req: &DbRpcDecodedRequest,
        op: BrokerPinnedOp<'_>,
        take_slot: bool,
        allow_missing: bool,
    ) -> Result<Vec<u8>, String> {
        let slot_lookup = if take_slot {
            self.engine
                .take_pinned_slot(self.pool_id, req.lease_slot, req.lease_generation)
        } else {
            self.engine
                .lookup_pinned_slot(self.pool_id, req.lease_slot, req.lease_generation)
        };
        let slot = match slot_lookup {
            Ok(Some(slot)) => slot,
            Ok(None) if allow_missing => {
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            Ok(None) => {
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "OperationalError",
                    format!(
                        "no active pinned transaction for slot {} (generation {})",
                        req.lease_slot, req.lease_generation
                    ),
                )));
            }
            Err(expected) => {
                return Ok(encode_stale_generation_err(
                    req.request_id,
                    req.lease_slot,
                    expected,
                    req.lease_generation,
                ));
            }
        };

        let mut conn_guard = lock_mutex(&slot);
        let Some((pinned_gen, ref mut conn)) = *conn_guard else {
            if allow_missing {
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "OperationalError",
                "pinned transaction connection already released",
            )));
        };
        if req.lease_generation > 0 && pinned_gen != req.lease_generation {
            let expected = pinned_gen.max(req.lease_generation);
            return Ok(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                expected,
                req.lease_generation,
            ));
        }

        let res = self.engine.dialect.execute_pinned(conn, op);
        if take_slot {
            let owned_conn = conn_guard.take().map(|(_, c)| c);
            drop(conn_guard);
            if let Some(c) = owned_conn {
                self.engine.dialect.reset_connection(&self.pool, c);
            }
        } else {
            drop(conn_guard);
        }
        match res {
            Ok(outcome) => self.engine.encode_outcome(self.pool_id, req, outcome),
            Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
        }
    }
}

impl<D: BrokerDialect> BrokerDbrpcHandler for PoolRequestHandler<'_, D> {
    fn supports_named_params(&self) -> bool {
        self.engine.dialect.supports_named_params()
    }

    fn handle_execute(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let Some(sql) = req.sql.as_deref() else {
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "ProgrammingError",
                "EXECUTE requires a SQL statement",
            )));
        };
        let pinned_slot =
            match self
                .engine
                .lookup_pinned_slot(self.pool_id, req.lease_slot, req.lease_generation)
            {
                Ok(slot) => slot,
                Err(expected) => {
                    return Ok(encode_stale_generation_err(
                        req.request_id,
                        req.lease_slot,
                        expected,
                        req.lease_generation,
                    ));
                }
            };

        if let Some(slot) = pinned_slot {
            let mut conn_guard = lock_mutex(&slot);
            if let Some((pinned_gen, ref mut conn)) = *conn_guard {
                if req.lease_generation > 0 && pinned_gen != req.lease_generation {
                    return Ok(encode_stale_generation_err(
                        req.request_id,
                        req.lease_slot,
                        pinned_gen,
                        req.lease_generation,
                    ));
                }
                if req.chunk_rows > 0 {
                    match self
                        .engine
                        .dialect
                        .select_arrow_ipc(&self.pool, Some(conn), req)
                    {
                        Ok(Some(arrow)) => {
                            drop(conn_guard);
                            return self.engine.publish_arrow_result(self.pool_id, req, arrow);
                        }
                        Ok(None) => {}
                        Err(err) => {
                            return Ok(self.engine.encode_dialect_err(req.request_id, &err));
                        }
                    }
                }
                let res = self.engine.dialect.execute_pinned(
                    conn,
                    BrokerPinnedOp::Execute {
                        sql,
                        params: &req.params,
                        named_params: req.named_params.as_ref(),
                    },
                );
                drop(conn_guard);
                return match res {
                    Ok(outcome) => self.engine.encode_outcome(self.pool_id, req, outcome),
                    Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
                };
            }
        }

        if req.chunk_rows > 0 {
            match self.engine.dialect.select_arrow_ipc(&self.pool, None, req) {
                Ok(Some(arrow)) => {
                    return self.engine.publish_arrow_result(self.pool_id, req, arrow);
                }
                Ok(None) => {}
                Err(err) => return Ok(self.engine.encode_dialect_err(req.request_id, &err)),
            }
        }

        match self.engine.dialect.execute_unpinned(
            &self.pool,
            BrokerUnpinnedOp::Execute {
                sql,
                params: &req.params,
                named_params: req.named_params.as_ref(),
            },
        ) {
            Ok(outcome) => self.engine.encode_outcome(self.pool_id, req, outcome),
            Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
        }
    }

    fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let Some(sql) = req.sql.as_deref() else {
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "ProgrammingError",
                "EXECUTE_MANY requires a SQL statement",
            )));
        };
        let pinned_slot =
            match self
                .engine
                .lookup_pinned_slot(self.pool_id, req.lease_slot, req.lease_generation)
            {
                Ok(slot) => slot,
                Err(expected) => {
                    return Ok(encode_stale_generation_err(
                        req.request_id,
                        req.lease_slot,
                        expected,
                        req.lease_generation,
                    ));
                }
            };

        if let Some(slot) = pinned_slot {
            let mut conn_guard = lock_mutex(&slot);
            if let Some((pinned_gen, ref mut conn)) = *conn_guard {
                if req.lease_generation > 0 && pinned_gen != req.lease_generation {
                    return Ok(encode_stale_generation_err(
                        req.request_id,
                        req.lease_slot,
                        pinned_gen,
                        req.lease_generation,
                    ));
                }
                let res = self.engine.dialect.execute_pinned(
                    conn,
                    BrokerPinnedOp::ExecuteMany {
                        sql,
                        params: &req.params,
                        named_params: req.named_params.as_ref(),
                    },
                );
                drop(conn_guard);
                return match res {
                    Ok(outcome) => self.engine.encode_outcome(self.pool_id, req, outcome),
                    Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
                };
            }
        }

        match self.engine.dialect.execute_unpinned(
            &self.pool,
            BrokerUnpinnedOp::ExecuteMany {
                sql,
                params: &req.params,
                named_params: req.named_params.as_ref(),
            },
        ) {
            Ok(outcome) => self.engine.encode_outcome(self.pool_id, req, outcome),
            Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
        }
    }

    fn handle_begin(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        if let Err(expected) = self.engine.check_not_stale_generation(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
        ) {
            return Ok(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                expected,
                req.lease_generation,
            ));
        }

        let mut conn = match self.engine.dialect.acquire_native(&self.pool) {
            Ok(conn) => conn,
            Err(err) => return Ok(self.engine.encode_dialect_err(req.request_id, &err)),
        };
        let outcome = match self
            .engine
            .dialect
            .execute_pinned(&mut conn, BrokerPinnedOp::Begin)
        {
            Ok(outcome) => outcome,
            Err(err) => {
                self.engine.dialect.reset_connection(&self.pool, conn);
                return Ok(self.engine.encode_dialect_err(req.request_id, &err));
            }
        };
        let cancel_token = self.engine.dialect.cancel_handle(&conn);
        let new_slot = Arc::new(Mutex::new(Some((req.lease_generation, conn))));

        let (evicted, stale_expected) = {
            let mut guard = lock_mutex(&self.engine.pinned);
            let state = guard.entry((self.pool_id, req.lease_slot)).or_default();
            if req.lease_generation > 0 && req.lease_generation < state.high_water_gen {
                (Some(new_slot), Some(state.high_water_gen))
            } else {
                if req.lease_generation > state.high_water_gen {
                    state.high_water_gen = req.lease_generation;
                }
                let prev = state.entry.replace(new_slot);
                state.cancel_token = cancel_token.map(|tok| (req.lease_generation, tok));
                (prev, None)
            }
        };

        if let Some(evicted_slot) = evicted {
            self.engine.cleanup_evicted_slot(&self.pool, evicted_slot);
        }
        if let Some(expected) = stale_expected {
            return Ok(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                expected,
                req.lease_generation,
            ));
        }
        if req.lease_generation > 0 {
            self.engine.retire_cursors_for_slot(
                self.pool_id,
                req.lease_slot,
                Some(req.lease_generation),
            );
        }
        self.engine.encode_outcome(self.pool_id, req, outcome)
    }

    fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(req, BrokerPinnedOp::Commit, true, false)
    }

    fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(req, BrokerPinnedOp::Rollback, true, true)
    }

    fn handle_savepoint(&self, req: &DbRpcDecodedRequest, name: &str) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(req, BrokerPinnedOp::Savepoint(name), false, false)
    }

    fn handle_release_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(req, BrokerPinnedOp::ReleaseSavepoint(name), false, false)
    }

    fn handle_rollback_to_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(req, BrokerPinnedOp::RollbackToSavepoint(name), false, false)
    }

    fn handle_fetch_chunk(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        if let Err(expected) = self.engine.check_not_stale_generation(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
        ) {
            return Ok(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                expected,
                req.lease_generation,
            ));
        }

        let key = (
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        let next_step = {
            let mut cursors = lock_mutex(&self.engine.arrow_cursors);
            if let Some(cursor) = cursors.get_mut(&key) {
                let prev_shm = cursor.current_shm.clone();
                let next_page = cursor.remaining.pop_front();
                let columns = cursor.columns.clone();
                let has_more = !cursor.remaining.is_empty();
                if next_page.is_none() || !has_more {
                    cursors.remove(&key);
                }
                Some((prev_shm, next_page, columns, has_more))
            } else {
                None
            }
        };

        let Some((prev_shm, next_page, columns, has_more)) = next_step else {
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "OperationalError",
                "no active Arrow chunk cursor for request",
            )));
        };

        self.engine.release_shm_name(&prev_shm);
        let Some(page) = next_page else {
            return Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            ));
        };

        let shm_name = next_broker_shm_name(self.engine.dialect.dialect_name());
        let (norm_name, _byte_len, region) = write_shm_arrow_region(&shm_name, &page.ipc_bytes)?;
        lock_mutex(&self.engine.active_shm).insert(norm_name.clone(), (self.pool_id, region));
        if has_more {
            let mut cursors = lock_mutex(&self.engine.arrow_cursors);
            if let Some(cursor) = cursors.get_mut(&key) {
                cursor.current_shm = norm_name.clone();
            }
        }

        let resp = DbRpcEncodedResponse::ok_arrow_shm(
            req.request_id,
            page.row_count as i64,
            columns,
            norm_name,
        )
        .with_has_more(has_more);
        Ok(encode_dbrpc_response_frame(&resp))
    }

    fn handle_cancel(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        if let Err(expected) = self.engine.check_not_stale_generation(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
        ) {
            return Ok(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                expected,
                req.lease_generation,
            ));
        }

        let token = {
            let guard = lock_mutex(&self.engine.pinned);
            guard
                .get(&(self.pool_id, req.lease_slot))
                .and_then(|state| state.cancel_token.as_ref())
                .filter(|(slot_gen, _)| {
                    req.lease_generation == 0 || *slot_gen == req.lease_generation
                })
                .map(|(_, _)| ())
        };
        if token.is_some() {
            let taken = {
                let mut guard = lock_mutex(&self.engine.pinned);
                guard
                    .get_mut(&(self.pool_id, req.lease_slot))
                    .and_then(|state| state.cancel_token.take())
            };
            if let Some((slot_gen, tok)) = taken {
                self.engine.dialect.trigger_cancel(&tok);
                let mut guard = lock_mutex(&self.engine.pinned);
                if let Some(state) = guard.get_mut(&(self.pool_id, req.lease_slot))
                    && state.cancel_token.is_none()
                    && state.entry.is_some()
                    && state.high_water_gen == slot_gen
                {
                    state.cancel_token = Some((slot_gen, tok));
                }
            }
        }
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }

    fn handle_close(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let evicted =
            match self
                .engine
                .take_pinned_slot(self.pool_id, req.lease_slot, req.lease_generation)
            {
                Ok(slot) => slot,
                Err(expected) => {
                    return Ok(encode_stale_generation_err(
                        req.request_id,
                        req.lease_slot,
                        expected,
                        req.lease_generation,
                    ));
                }
            };
        if let Some(slot) = evicted {
            self.engine.cleanup_evicted_slot(&self.pool, slot);
        }
        self.engine
            .retire_cursors_for_slot(self.pool_id, req.lease_slot, None);
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }
}
