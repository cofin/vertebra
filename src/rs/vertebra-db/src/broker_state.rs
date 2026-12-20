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

use crate::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, normalize_shm_name, release_owned_shm_arrow_region,
    release_shm_arrow_frame, write_shm_arrow_region,
};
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

/// Request metadata forwarded to [`BrokerDialect`] execution and cancellation hooks.
#[derive(Clone, Copy, Debug)]
pub struct BrokerRequestContext {
    pub pool_id: u64,
    pub lease_slot: u32,
    pub lease_generation: u64,
    pub request_id: u64,
    pub chunk_rows: u64,
}

impl BrokerRequestContext {
    #[must_use]
    fn from_request(pool_id: u64, req: &DbRpcDecodedRequest) -> Self {
        Self {
            pool_id,
            lease_slot: req.lease_slot,
            lease_generation: req.lease_generation,
            request_id: req.request_id,
            chunk_rows: req.chunk_rows,
        }
    }
}

/// Operation dispatched onto a pinned native connection inside a broker transaction.
pub enum BrokerPinnedOp<'a> {
    Begin(Option<&'a str>),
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
    /// Pre-populated Arrow SHM segment already written by the dialect.
    ArrowShm {
        rowcount: i64,
        columns: Vec<String>,
        shm_name: String,
        region: Arc<ShmRegion>,
    },
}

/// Split a raw Arrow IPC stream into pages of at most `chunk_rows` rows each, returning
/// `(column_names, pages)`.
#[cfg(feature = "arrow-ffi")]
pub fn split_ipc_into_pages(
    ipc_bytes: &[u8],
    chunk_rows: usize,
) -> Result<(Vec<String>, VecDeque<BrokerArrowPage>), String> {
    use std::io::Cursor;

    use arrow_ipc::reader::StreamReader;
    use arrow_ipc::writer::StreamWriter;

    let chunk_rows = chunk_rows.max(1);
    let reader = StreamReader::try_new(Cursor::new(ipc_bytes), None)
        .map_err(|e| format!("failed to read Arrow IPC stream for paging: {e}"))?;
    let schema = reader.schema();
    let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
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
    Ok((columns, pages))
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

    /// Optional pre-acquisition validation for `Op::Begin` SQL (e.g. SQLite `BEGIN IMMEDIATE`).
    fn validate_begin_sql(
        &self,
        _pool: &Arc<Self::Pool>,
        _sql: Option<&str>,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Acquire a native connection from `pool` to pin to a transaction lease slot.
    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error>;

    /// Execute a statement or transaction control operation on a pinned connection.
    fn execute_pinned(
        &self,
        pool: &Arc<Self::Pool>,
        conn: &mut Self::Conn,
        op: BrokerPinnedOp<'_>,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error>;

    /// Execute a statement outside an explicit transaction on `pool`.
    fn execute_unpinned(
        &self,
        pool: &Arc<Self::Pool>,
        op: BrokerUnpinnedOp<'_>,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        let mut conn = self.acquire_native(pool, ctx)?;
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
        let result = self.execute_pinned(pool, &mut conn, pinned_op, ctx);
        match &result {
            Err(err) if self.is_connection_broken(&conn, err) => {
                self.discard_connection(pool, conn);
            }
            _ => self.reset_connection(pool, conn),
        }
        result
    }

    /// Return `true` when `err` left `conn` broken/dirty so it must be evicted and discarded
    /// rather than kept in the pinned slot or returned to the pool.
    fn is_connection_broken(&self, _conn: &Self::Conn, _err: &Self::Error) -> bool {
        false
    }

    /// Clean up and return (or close) a healthy native connection after commit, rollback, eviction, or drop.
    fn reset_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn);

    /// Discard a broken/dirty native connection without returning it to the pool.
    fn discard_connection(&self, _pool: &Arc<Self::Pool>, conn: Self::Conn) {
        drop(conn);
    }

    /// Extract an optional out-of-band cancellation token from a pinned connection.
    fn cancel_handle(&self, _conn: &Self::Conn) -> Option<Self::CancelToken> {
        None
    }

    /// Trigger cancellation on a previously captured pinned cancel token.
    fn trigger_cancel(&self, _token: &Self::CancelToken) {}

    /// Trigger unpinned or request-scoped cancellation (e.g. `lease_generation == 0` pool cancel
    /// or per-request cancel registry).
    fn cancel_request(
        &self,
        _pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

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
    begin_seq: u64,
    entry: Option<PinnedConnSlot<C>>,
    cancel_token: Option<(u64, K)>,
}

impl<C, K> Default for PinnedSlotState<C, K> {
    fn default() -> Self {
        Self {
            high_water_gen: 0,
            begin_seq: 0,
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

struct PagedRowCursor {
    columns: Vec<String>,
    remaining: VecDeque<Vec<DbRpcScalar>>,
    chunk_rows: usize,
}

enum TxControlLookup<C> {
    Missing {
        allow: bool,
    },
    Stale(u64),
    NewerEvicted {
        evicted: Option<PinnedConnSlot<C>>,
        allow: bool,
    },
    Active(Option<PinnedConnSlot<C>>),
}

/// Shared broker state machine parameterized by [`BrokerDialect`].
pub struct GenericBrokerEngine<D: BrokerDialect> {
    dialect: D,
    next_pool_id: AtomicU64,
    pools: RwLock<HashMap<u64, Arc<D::Pool>>>,
    pinned: Mutex<PinnedSlotMap<D::Conn, D::CancelToken>>,
    arrow_cursors: Mutex<HashMap<ArrowCursorKey, ArrowPageCursor>>,
    row_cursors: Mutex<HashMap<ArrowCursorKey, PagedRowCursor>>,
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
            row_cursors: Mutex::new(HashMap::new()),
            active_shm: Mutex::new(HashMap::new()),
        }
    }

    /// Borrow the underlying dialect implementation.
    #[must_use]
    pub fn dialect(&self) -> &D {
        &self.dialect
    }

    /// Return whether any broker pools are currently registered.
    #[must_use]
    pub fn has_pools(&self) -> bool {
        !self
            .pools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    /// Retain `region` in the active SHM map until explicit release or backend/pool close.
    pub fn retain_shm(&self, pool_id: u64, shm_name: &str, region: Arc<ShmRegion>) -> String {
        let norm = normalize_shm_name(shm_name);
        ACTIVE_ARROW_SHM_REGIONS.insert(norm.clone(), Arc::clone(&region));
        lock_mutex(&self.active_shm).insert(norm.clone(), (pool_id, region));
        norm
    }

    /// Release and unlink a retained `VTBARROW` shared-memory segment by name.
    pub fn release_shm(&self, shm_name: &str) -> bool {
        let norm = normalize_shm_name(shm_name);
        let removed_local = lock_mutex(&self.active_shm).remove(&norm);
        if let Some((_, region)) = removed_local {
            let _ = release_owned_shm_arrow_region(&norm, &region);
            true
        } else {
            release_shm_arrow_frame(&norm)
        }
    }

    /// Return the number of retained `VTBARROW` SHM segments currently held open.
    #[must_use]
    pub fn active_shm_count(&self) -> usize {
        lock_mutex(&self.active_shm).len()
    }

    /// Return the number of active paged cursors currently retained by the broker.
    #[must_use]
    pub fn active_cursor_count(&self) -> usize {
        lock_mutex(&self.row_cursors).len() + lock_mutex(&self.arrow_cursors).len()
    }

    /// Close all pools, roll back and reset pinned transactions, and release all retained SHM.
    pub fn close(&self) {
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
                self.cleanup_evicted_slot(pool_id, pool, slot);
            }
        }
        let shms: Vec<(String, Arc<ShmRegion>)> = {
            lock_mutex(&self.arrow_cursors).clear();
            lock_mutex(&self.row_cursors).clear();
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
        let _ = self.release_shm(shm_name);
    }

    fn retire_cursors_for_slot(&self, pool_id: u64, lease_slot: u32, min_generation: Option<u64>) {
        if min_generation == Some(0) {
            return;
        }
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
        lock_mutex(&self.row_cursors).retain(|&(pid, slot, generation, _), _| {
            !(pid == pool_id
                && slot == lease_slot
                && min_generation.is_none_or(|min_gen| generation > 0 && generation < min_gen))
        });
    }

    fn cancel_cursors(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        request_id: u64,
    ) {
        let shms_to_release: Vec<String> = {
            let mut cursors = lock_mutex(&self.arrow_cursors);
            if let Some(cursor) =
                cursors.remove(&(pool_id, lease_slot, lease_generation, request_id))
            {
                vec![cursor.current_shm]
            } else {
                let keys: Vec<ArrowCursorKey> = cursors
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
                    .filter_map(|key| cursors.remove(&key).map(|c| c.current_shm))
                    .collect()
            }
        };
        for shm in shms_to_release {
            self.release_shm_name(&shm);
        }
        let mut row_cursors = lock_mutex(&self.row_cursors);
        if row_cursors
            .remove(&(pool_id, lease_slot, lease_generation, request_id))
            .is_none()
        {
            row_cursors.retain(|&(pid, slot, generation, _), _| {
                !(pid == pool_id
                    && slot == lease_slot
                    && if lease_generation > 0 {
                        generation > 0 && generation <= lease_generation
                    } else {
                        generation == 0
                    })
            });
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
        lock_mutex(&self.row_cursors).retain(|&(pid, _, _, _), _| pid != pool_id);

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

    fn cleanup_evicted_slot(
        &self,
        pool_id: u64,
        pool: &Arc<D::Pool>,
        slot: PinnedConnSlot<D::Conn>,
    ) {
        let conn = {
            let mut guard = lock_mutex(&slot);
            guard.take().map(|(_, conn)| conn)
        };
        if let Some(mut conn) = conn {
            let ctx = BrokerRequestContext {
                pool_id,
                lease_slot: 0,
                lease_generation: 0,
                request_id: 0,
                chunk_rows: 0,
            };
            let res = self
                .dialect
                .execute_pinned(pool, &mut conn, BrokerPinnedOp::Rollback, ctx);
            match &res {
                Err(err) if self.dialect.is_connection_broken(&conn, err) => {
                    self.dialect.discard_connection(pool, conn);
                }
                _ => self.dialect.reset_connection(pool, conn),
            }
        }
    }

    fn clear_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedConnSlot<D::Conn>,
    ) {
        let mut guard = lock_mutex(&self.pinned);
        if let Some(state) = guard.get_mut(&(pool_id, lease_slot))
            && state
                .entry
                .as_ref()
                .is_some_and(|existing| Arc::ptr_eq(existing, target))
        {
            state.entry = None;
            state.cancel_token = None;
        }
    }

    fn clear_stale_after_eviction(
        &self,
        pool_id: u64,
        lease_slot: u32,
        new_gen: u64,
        target: &PinnedConnSlot<D::Conn>,
    ) {
        {
            let mut guard = lock_mutex(&self.pinned);
            if let Some(state) = guard.get_mut(&(pool_id, lease_slot)) {
                state.high_water_gen = state.high_water_gen.max(new_gen);
                state.begin_seq = state.begin_seq.wrapping_add(1);
                if state
                    .entry
                    .as_ref()
                    .is_some_and(|existing| Arc::ptr_eq(existing, target))
                {
                    state.entry = None;
                    state.cancel_token = None;
                }
            }
        }
        self.retire_cursors_for_slot(pool_id, lease_slot, Some(new_gen));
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

        let resp = DbRpcEncodedResponse::ok_arrow_shm(
            req.request_id,
            first_page.row_count as i64,
            arrow.columns,
            norm_name,
        )
        .with_has_more(has_more);
        Ok(encode_dbrpc_response_frame(&resp))
    }

    fn publish_prewritten_arrow_shm(
        &self,
        pool_id: u64,
        req: &DbRpcDecodedRequest,
        rowcount: i64,
        columns: Vec<String>,
        shm_name: String,
        region: Arc<ShmRegion>,
    ) -> Vec<u8> {
        let norm_name = self.retain_shm(pool_id, &shm_name, region);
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
                columns: columns.clone(),
                remaining: VecDeque::new(),
            },
        );
        if let Some(old) = prev {
            self.release_shm_name(&old.current_shm);
        }
        let resp = DbRpcEncodedResponse::ok_arrow_shm(req.request_id, rowcount, columns, norm_name)
            .with_has_more(false);
        encode_dbrpc_response_frame(&resp)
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
                mut rows,
            } => {
                if req.chunk_rows > 0 {
                    let chunk_size = usize::try_from(req.chunk_rows).unwrap_or(usize::MAX).max(1);
                    if rows.len() <= chunk_size {
                        let page_len = i64::try_from(rows.len()).unwrap_or(i64::MAX);
                        return Ok(encode_dbrpc_response_frame(
                            &DbRpcEncodedResponse::ok_rows(req.request_id, page_len, columns, rows)
                                .with_has_more(false),
                        ));
                    }
                    let rest = rows.split_off(chunk_size);
                    let page_len = i64::try_from(rows.len()).unwrap_or(i64::MAX);
                    let key = (
                        pool_id,
                        req.lease_slot,
                        req.lease_generation,
                        req.request_id,
                    );
                    lock_mutex(&self.row_cursors).insert(
                        key,
                        PagedRowCursor {
                            columns: columns.clone(),
                            remaining: VecDeque::from(rest),
                            chunk_rows: chunk_size,
                        },
                    );
                    return Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_rows(req.request_id, page_len, columns, rows)
                            .with_has_more(true),
                    ));
                }
                Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::ok_rows(
                    req.request_id,
                    rowcount,
                    columns,
                    rows,
                )))
            }
            BrokerExecOutcome::Arrow(arrow) => self.publish_arrow_result(pool_id, req, arrow),
            BrokerExecOutcome::ArrowShm {
                rowcount,
                columns,
                shm_name,
                region,
            } => {
                crate::arrow_shm::require_named_arrow_region(&region)?;
                Ok(self.publish_prewritten_arrow_shm(
                    pool_id, req, rowcount, columns, shm_name, region,
                ))
            }
        }
    }

    fn inspect_pinned_for_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<PinnedConnSlot<D::Conn>>, u64> {
        if lease_generation == 0 {
            return Ok(None);
        }
        let mut guard = lock_mutex(&self.pinned);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            drop(guard);
            self.retire_cursors_for_slot(pool_id, lease_slot, Some(lease_generation));
            return Ok(None);
        };
        if lease_generation < state.high_water_gen {
            return Err(state.high_water_gen);
        }
        if let Some(slot) = state.entry.as_ref() {
            return Ok(Some(Arc::clone(slot)));
        }
        if lease_generation > state.high_water_gen {
            state.high_water_gen = lease_generation;
            state.begin_seq = state.begin_seq.wrapping_add(1);
            drop(guard);
            self.retire_cursors_for_slot(pool_id, lease_slot, Some(lease_generation));
        }
        Ok(None)
    }

    fn lookup_tx_control(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        take_slot: bool,
        allow_missing: bool,
    ) -> TxControlLookup<D::Conn> {
        let mut guard = lock_mutex(&self.pinned);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            if allow_missing && lease_generation > 0 {
                guard.insert(
                    (pool_id, lease_slot),
                    PinnedSlotState {
                        high_water_gen: lease_generation,
                        begin_seq: 1,
                        entry: None,
                        cancel_token: None,
                    },
                );
                drop(guard);
                self.retire_cursors_for_slot(pool_id, lease_slot, Some(lease_generation));
            }
            return TxControlLookup::Missing {
                allow: allow_missing,
            };
        };
        if state.high_water_gen > 0 && lease_generation == 0 && allow_missing {
            return TxControlLookup::Missing { allow: true };
        }
        if lease_generation < state.high_water_gen {
            return TxControlLookup::Stale(state.high_water_gen);
        }
        if state.entry.is_none() {
            if allow_missing {
                if lease_generation >= state.high_water_gen && lease_generation > 0 {
                    state.high_water_gen = lease_generation;
                    state.begin_seq = state.begin_seq.wrapping_add(1);
                    drop(guard);
                    self.retire_cursors_for_slot(pool_id, lease_slot, Some(lease_generation));
                }
                return TxControlLookup::Missing { allow: true };
            }
            return TxControlLookup::Missing { allow: false };
        }
        if lease_generation > state.high_water_gen && state.high_water_gen > 0 {
            state.high_water_gen = lease_generation;
            state.begin_seq = state.begin_seq.wrapping_add(1);
            state.cancel_token = None;
            let evicted = state.entry.take();
            drop(guard);
            self.retire_cursors_for_slot(pool_id, lease_slot, Some(lease_generation));
            return TxControlLookup::NewerEvicted {
                evicted,
                allow: allow_missing,
            };
        }
        let slot = if take_slot {
            state.cancel_token = None;
            state.entry.take()
        } else {
            state.entry.clone()
        };
        TxControlLookup::Active(slot)
    }
}

impl<D: BrokerDialect> Drop for GenericBrokerEngine<D> {
    fn drop(&mut self) {
        self.close();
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
                self.cleanup_evicted_slot(pool_id, &pool, slot);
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
        op_name: &'static str,
        op: BrokerPinnedOp<'_>,
        take_slot: bool,
        allow_missing: bool,
    ) -> Result<Vec<u8>, String> {
        let ctx = BrokerRequestContext::from_request(self.pool_id, req);
        let lookup = self.engine.lookup_tx_control(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
            take_slot,
            allow_missing,
        );
        let slot = match lookup {
            TxControlLookup::Missing { allow: true } => {
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            TxControlLookup::Missing { allow: false } => {
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "ProgrammingError",
                    format!("cannot {op_name}: no transaction is in progress"),
                )));
            }
            TxControlLookup::Stale(expected) => {
                return Ok(encode_stale_generation_err(
                    req.request_id,
                    req.lease_slot,
                    expected,
                    req.lease_generation,
                ));
            }
            TxControlLookup::NewerEvicted { evicted, allow } => {
                if let Some(ev) = evicted {
                    self.engine
                        .cleanup_evicted_slot(self.pool_id, &self.pool, ev);
                }
                if allow {
                    return Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    ));
                }
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "ProgrammingError",
                    format!("cannot {op_name}: no transaction is in progress for lease generation"),
                )));
            }
            TxControlLookup::Active(Some(slot)) => slot,
            TxControlLookup::Active(None) => {
                if allow_missing {
                    return Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    ));
                }
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "ProgrammingError",
                    format!("cannot {op_name}: no transaction is in progress"),
                )));
            }
        };

        let mut conn_guard = lock_mutex(&slot);
        let Some((pinned_gen, _)) = *conn_guard else {
            if allow_missing {
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "ProgrammingError",
                format!("cannot {op_name}: no transaction is in progress"),
            )));
        };
        if req.lease_generation > 0 && req.lease_generation < pinned_gen {
            return Ok(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                pinned_gen,
                req.lease_generation,
            ));
        }

        if take_slot {
            let Some((_, mut conn)) = conn_guard.take() else {
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            };
            drop(conn_guard);
            let res = self
                .engine
                .dialect
                .execute_pinned(&self.pool, &mut conn, op, ctx);
            match &res {
                Err(err) if self.engine.dialect.is_connection_broken(&conn, err) => {
                    self.engine.dialect.discard_connection(&self.pool, conn);
                }
                _ => self.engine.dialect.reset_connection(&self.pool, conn),
            }
            match res {
                Ok(outcome) => self.engine.encode_outcome(self.pool_id, req, outcome),
                Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
            }
        } else {
            let Some((_, ref mut conn)) = *conn_guard else {
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "ProgrammingError",
                    format!("cannot {op_name}: no transaction is in progress"),
                )));
            };
            let res = self
                .engine
                .dialect
                .execute_pinned(&self.pool, conn, op, ctx);
            let broken =
                matches!(&res, Err(err) if self.engine.dialect.is_connection_broken(conn, err));
            if broken {
                let owned = conn_guard.take().map(|(_, c)| c);
                drop(conn_guard);
                self.engine
                    .clear_pinned_if_same(self.pool_id, req.lease_slot, &slot);
                if let Some(c) = owned {
                    self.engine.dialect.discard_connection(&self.pool, c);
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

    fn dispatch_sql_request(
        &self,
        req: &DbRpcDecodedRequest,
        is_execute_many: bool,
    ) -> Result<Vec<u8>, String> {
        let Some(sql) = req.sql.as_deref() else {
            let op_label = if is_execute_many {
                "EXECUTE_MANY"
            } else {
                "EXECUTE"
            };
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "ProgrammingError",
                format!("{op_label} requires a SQL statement"),
            )));
        };
        let ctx = BrokerRequestContext::from_request(self.pool_id, req);
        let pinned_slot = match self.engine.inspect_pinned_for_execute(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
        ) {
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
            let stale_to_evict: Option<D::Conn> = {
                let mut conn_guard = lock_mutex(&slot);
                if let Some((pinned_gen, ref mut conn)) = *conn_guard {
                    if req.lease_generation == pinned_gen {
                        if !is_execute_many && req.chunk_rows > 0 {
                            match self
                                .engine
                                .dialect
                                .select_arrow_ipc(&self.pool, Some(conn), req)
                            {
                                Ok(Some(arrow)) => {
                                    drop(conn_guard);
                                    return self.engine.publish_arrow_result(
                                        self.pool_id,
                                        req,
                                        arrow,
                                    );
                                }
                                Ok(None) => {}
                                Err(err) => {
                                    if self.engine.dialect.is_connection_broken(conn, &err) {
                                        let owned = conn_guard.take().map(|(_, c)| c);
                                        drop(conn_guard);
                                        self.engine.clear_pinned_if_same(
                                            self.pool_id,
                                            req.lease_slot,
                                            &slot,
                                        );
                                        if let Some(c) = owned {
                                            self.engine.dialect.discard_connection(&self.pool, c);
                                        }
                                    }
                                    return Ok(self
                                        .engine
                                        .encode_dialect_err(req.request_id, &err));
                                }
                            }
                        }
                        let op = if is_execute_many {
                            BrokerPinnedOp::ExecuteMany {
                                sql,
                                params: &req.params,
                                named_params: req.named_params.as_ref(),
                            }
                        } else {
                            BrokerPinnedOp::Execute {
                                sql,
                                params: &req.params,
                                named_params: req.named_params.as_ref(),
                            }
                        };
                        let res = self
                            .engine
                            .dialect
                            .execute_pinned(&self.pool, conn, op, ctx);
                        let broken = matches!(
                            &res,
                            Err(err) if self.engine.dialect.is_connection_broken(conn, err)
                        );
                        if broken {
                            let owned = conn_guard.take().map(|(_, c)| c);
                            drop(conn_guard);
                            self.engine
                                .clear_pinned_if_same(self.pool_id, req.lease_slot, &slot);
                            if let Some(c) = owned {
                                self.engine.dialect.discard_connection(&self.pool, c);
                            }
                        } else {
                            drop(conn_guard);
                        }
                        return match res {
                            Ok(outcome) => self.engine.encode_outcome(self.pool_id, req, outcome),
                            Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
                        };
                    }
                    if req.lease_generation > pinned_gen && pinned_gen > 0 {
                        conn_guard.take().map(|(_, c)| c)
                    } else {
                        return Ok(encode_stale_generation_err(
                            req.request_id,
                            req.lease_slot,
                            pinned_gen,
                            req.lease_generation,
                        ));
                    }
                } else {
                    drop(conn_guard);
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
                    return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                        req.request_id,
                        "InterfaceError",
                        "pinned transaction was closed or superseded",
                    )));
                }
            };
            if let Some(mut stale) = stale_to_evict {
                self.engine.clear_stale_after_eviction(
                    self.pool_id,
                    req.lease_slot,
                    req.lease_generation,
                    &slot,
                );
                let rb_res = self.engine.dialect.execute_pinned(
                    &self.pool,
                    &mut stale,
                    BrokerPinnedOp::Rollback,
                    ctx,
                );
                match &rb_res {
                    Err(err) if self.engine.dialect.is_connection_broken(&stale, err) => {
                        self.engine.dialect.discard_connection(&self.pool, stale);
                    }
                    _ => self.engine.dialect.reset_connection(&self.pool, stale),
                }
            }
        }

        if !is_execute_many && req.chunk_rows > 0 {
            match self.engine.dialect.select_arrow_ipc(&self.pool, None, req) {
                Ok(Some(arrow)) => {
                    return self.engine.publish_arrow_result(self.pool_id, req, arrow);
                }
                Ok(None) => {}
                Err(err) => return Ok(self.engine.encode_dialect_err(req.request_id, &err)),
            }
        }

        let op = if is_execute_many {
            BrokerUnpinnedOp::ExecuteMany {
                sql,
                params: &req.params,
                named_params: req.named_params.as_ref(),
            }
        } else {
            BrokerUnpinnedOp::Execute {
                sql,
                params: &req.params,
                named_params: req.named_params.as_ref(),
            }
        };
        match self.engine.dialect.execute_unpinned(&self.pool, op, ctx) {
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
        self.dispatch_sql_request(req, false)
    }

    fn handle_execute_many(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        if req.named_params.is_some() {
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "NotSupportedError",
                "EXECUTE_MANY does not support named parameters",
            )));
        }
        self.dispatch_sql_request(req, true)
    }

    fn handle_begin(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        if req.lease_generation == 0 {
            return Err("DBRPC Begin frame requires non-zero lease_generation".to_string());
        }
        if let Err(err) = self
            .engine
            .dialect
            .validate_begin_sql(&self.pool, req.sql.as_deref())
        {
            return Ok(self.engine.encode_dialect_err(req.request_id, &err));
        }

        let (begin_seq, previous) = {
            let mut guard = lock_mutex(&self.engine.pinned);
            let state = guard.entry((self.pool_id, req.lease_slot)).or_default();
            if req.lease_generation < state.high_water_gen {
                return Ok(encode_stale_generation_err(
                    req.request_id,
                    req.lease_slot,
                    state.high_water_gen,
                    req.lease_generation,
                ));
            }
            state.high_water_gen = req.lease_generation;
            state.begin_seq = state.begin_seq.wrapping_add(1);
            state.cancel_token = None;
            (state.begin_seq, state.entry.take())
        };
        self.engine.retire_cursors_for_slot(
            self.pool_id,
            req.lease_slot,
            Some(req.lease_generation),
        );
        if let Some(prev_slot) = previous {
            self.engine
                .cleanup_evicted_slot(self.pool_id, &self.pool, prev_slot);
        }

        let ctx = BrokerRequestContext::from_request(self.pool_id, req);
        let mut conn = match self.engine.dialect.acquire_native(&self.pool, ctx) {
            Ok(conn) => conn,
            Err(err) => return Ok(self.engine.encode_dialect_err(req.request_id, &err)),
        };
        let outcome = match self.engine.dialect.execute_pinned(
            &self.pool,
            &mut conn,
            BrokerPinnedOp::Begin(req.sql.as_deref()),
            ctx,
        ) {
            Ok(outcome) => outcome,
            Err(err) => {
                if self.engine.dialect.is_connection_broken(&conn, &err) {
                    self.engine.dialect.discard_connection(&self.pool, conn);
                } else {
                    self.engine.dialect.reset_connection(&self.pool, conn);
                }
                return Ok(self.engine.encode_dialect_err(req.request_id, &err));
            }
        };
        let cancel_token = self.engine.dialect.cancel_handle(&conn);
        let new_slot = Arc::new(Mutex::new(Some((req.lease_generation, conn))));

        let pool_alive = self.engine.get_pool(self.pool_id).is_some();
        let (installed, stale_expected, displaced) = if pool_alive {
            let mut guard = lock_mutex(&self.engine.pinned);
            if let Some(state) = guard.get_mut(&(self.pool_id, req.lease_slot)) {
                if state.high_water_gen > req.lease_generation || state.begin_seq != begin_seq {
                    (false, Some(state.high_water_gen), None)
                } else {
                    state.cancel_token = cancel_token.map(|tok| (req.lease_generation, tok));
                    let prev = state.entry.replace(Arc::clone(&new_slot));
                    (true, None, prev)
                }
            } else {
                (false, Some(req.lease_generation), None)
            }
        } else {
            (false, None, None)
        };

        let pool_still_alive = installed && self.engine.get_pool(self.pool_id).is_some();
        let raced = if installed && !pool_still_alive {
            let mut guard = lock_mutex(&self.engine.pinned);
            guard
                .get_mut(&(self.pool_id, req.lease_slot))
                .and_then(|s| {
                    if s.entry
                        .as_ref()
                        .is_some_and(|existing| Arc::ptr_eq(existing, &new_slot))
                    {
                        s.cancel_token = None;
                        s.entry.take()
                    } else {
                        None
                    }
                })
        } else {
            None
        };

        if !installed {
            self.engine
                .cleanup_evicted_slot(self.pool_id, &self.pool, new_slot);
        }
        if let Some(raced_slot) = raced {
            self.engine
                .cleanup_evicted_slot(self.pool_id, &self.pool, raced_slot);
        }
        if let Some(prev_slot) = displaced {
            self.engine
                .cleanup_evicted_slot(self.pool_id, &self.pool, prev_slot);
        }
        if !pool_alive || (installed && !pool_still_alive) {
            return Err(format!(
                "unknown {} broker pool id {}",
                self.engine.dialect.dialect_name(),
                self.pool_id
            ));
        }
        if !installed {
            let expected = stale_expected.unwrap_or(req.lease_generation);
            return Ok(encode_stale_generation_err(
                req.request_id,
                req.lease_slot,
                expected,
                req.lease_generation,
            ));
        }
        self.engine.encode_outcome(self.pool_id, req, outcome)
    }

    fn handle_commit(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(req, "COMMIT", BrokerPinnedOp::Commit, true, false)
    }

    fn handle_rollback(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(req, "ROLLBACK", BrokerPinnedOp::Rollback, true, true)
    }

    fn handle_savepoint(&self, req: &DbRpcDecodedRequest, name: &str) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(
            req,
            "SAVEPOINT",
            BrokerPinnedOp::Savepoint(name),
            false,
            false,
        )
    }

    fn handle_release_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(
            req,
            "RELEASE SAVEPOINT",
            BrokerPinnedOp::ReleaseSavepoint(name),
            false,
            false,
        )
    }

    fn handle_rollback_to_savepoint(
        &self,
        req: &DbRpcDecodedRequest,
        name: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_pinned_tx_control(
            req,
            "ROLLBACK TO SAVEPOINT",
            BrokerPinnedOp::RollbackToSavepoint(name),
            false,
            false,
        )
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
        {
            let mut row_cursors = lock_mutex(&self.engine.row_cursors);
            if let Some(cursor) = row_cursors.get_mut(&key) {
                let take_n = if req.chunk_rows > 0 {
                    usize::try_from(req.chunk_rows).unwrap_or(usize::MAX).max(1)
                } else {
                    cursor.chunk_rows
                }
                .min(cursor.remaining.len());
                let page: Vec<Vec<DbRpcScalar>> = cursor.remaining.drain(..take_n).collect();
                let has_more = !cursor.remaining.is_empty();
                let cols = if has_more {
                    cursor.columns.clone()
                } else {
                    row_cursors
                        .remove(&key)
                        .map(|c| c.columns)
                        .unwrap_or_default()
                };
                let page_len = i64::try_from(page.len()).unwrap_or(i64::MAX);
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_rows(req.request_id, page_len, cols, page)
                        .with_has_more(has_more),
                ));
            }
        }
        let next_step = {
            let mut cursors = lock_mutex(&self.engine.arrow_cursors);
            if let Some(cursor) = cursors.get_mut(&key) {
                let next_page = cursor.remaining.pop_front();
                let columns = cursor.columns.clone();
                let has_more = !cursor.remaining.is_empty();
                Some((next_page, columns, has_more))
            } else {
                None
            }
        };

        let Some((Some(page), columns, has_more)) = next_step else {
            return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                req.request_id,
                "DataError",
                "unknown or exhausted Arrow cursor for FETCH_CHUNK",
            )));
        };

        let shm_name = next_broker_shm_name(self.engine.dialect.dialect_name());
        let (norm_name, _byte_len, region) =
            match write_shm_arrow_region(&shm_name, &page.ipc_bytes) {
                Ok(written) => written,
                Err(err) => {
                    let mut cursors = lock_mutex(&self.engine.arrow_cursors);
                    if let Some(cursor) = cursors.get_mut(&key) {
                        cursor.remaining.push_front(page);
                    }
                    return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                        req.request_id,
                        "OperationalError",
                        err,
                    )));
                }
            };
        lock_mutex(&self.engine.active_shm).insert(norm_name.clone(), (self.pool_id, region));

        let prev_shm = {
            let mut cursors = lock_mutex(&self.engine.arrow_cursors);
            let Some(cursor) = cursors.get_mut(&key) else {
                drop(cursors);
                self.engine.release_shm_name(&norm_name);
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "DataError",
                    "Arrow cursor was closed or retired during FETCH_CHUNK",
                )));
            };
            std::mem::replace(&mut cursor.current_shm, norm_name.clone())
        };
        self.engine.release_shm_name(&prev_shm);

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
        let ctx = BrokerRequestContext::from_request(self.pool_id, req);
        let cancel_res = if req.lease_generation == 0 {
            self.engine.dialect.cancel_request(&self.pool, ctx)
        } else {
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
            let taken = {
                let mut guard = lock_mutex(&self.engine.pinned);
                guard
                    .get_mut(&(self.pool_id, req.lease_slot))
                    .and_then(|state| {
                        let matches = state
                            .cancel_token
                            .as_ref()
                            .is_some_and(|(slot_gen, _)| *slot_gen == req.lease_generation);
                        if matches {
                            state.cancel_token.take()
                        } else {
                            None
                        }
                    })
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
            self.engine.dialect.cancel_request(&self.pool, ctx)
        };
        self.engine.cancel_cursors(
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        match cancel_res {
            Ok(()) => Ok(encode_dbrpc_response_frame(
                &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
            )),
            Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
        }
    }

    fn handle_close(&self, req: &DbRpcDecodedRequest) -> Result<Vec<u8>, String> {
        let key = (
            self.pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        lock_mutex(&self.engine.row_cursors).remove(&key);
        let removed = lock_mutex(&self.engine.arrow_cursors).remove(&key);
        if let Some(cursor) = removed {
            self.engine.release_shm_name(&cursor.current_shm);
        }
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }
}
