//! Generic shared-memory broker engine state machine (`GenericBrokerEngine<D: BrokerDialect>`).
//!
//! Consolidates pinned transaction slot management, monotonic lease-generation fencing,
//! savepoint lifecycle dispatch, Arrow SHM paging queues, and drop/close cleanup across
//! `vertebra-*` SQL broker implementations without holding slot-table locks across I/O.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use rustc_hash::FxHashMap;
use vertebra_core::shm::ShmRegion;

use crate::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, next_shm_name, normalize_shm_name, release_owned_shm_arrow_region,
    release_shm_arrow_frame, write_shm_arrow_region,
};
use crate::broker_capsule::{
    BrokerDbrpcHandler, BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest,
    DbRpcEncodedResponse, DbRpcScalar, PlaceholderStyle, dispatch_dbrpc_request,
    encode_dbrpc_response_frame, encode_stale_generation_err, normalize_placeholders,
};

fn next_broker_shm_name(prefix: &str) -> String {
    let mut tag_buf = [0u8; 8];
    let mut len = 0usize;
    for b in prefix.bytes() {
        if b.is_ascii_alphanumeric() {
            tag_buf[len] = b;
            len += 1;
            if len == tag_buf.len() {
                break;
            }
        }
    }
    let tag = if len == 0 {
        "db"
    } else {
        // SAFETY: Every byte pushed into `tag_buf[..len]` passed `u8::is_ascii_alphanumeric`.
        unsafe { std::str::from_utf8_unchecked(&tag_buf[..len]) }
    };
    let mut pfx = String::with_capacity(4 + tag.len());
    pfx.push_str("vtb-");
    pfx.push_str(tag);
    next_shm_name(&pfx, '-')
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn release_owned_shm_batch(regions: Vec<(String, Arc<ShmRegion>)>) {
    for (name, region) in regions {
        let _ = release_owned_shm_arrow_region(&name, &region);
    }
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
    use arrow_ipc::writer::StreamWriter;

    let chunk_rows = chunk_rows.max(1);
    let (schema, batches, _) =
        crate::arrow_ffi::decode_arrow_ipc_stream_guarded(ipc_bytes, None)
            .map_err(|e| format!("failed to read Arrow IPC stream for paging: {e}"))?;
    let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut pages = VecDeque::new();
    let mut est_page_cap = 0usize;
    for batch in batches {
        let total = batch.num_rows();
        if total == 0 {
            continue;
        }
        let mut offset = 0usize;
        while offset < total {
            let take = (total - offset).min(chunk_rows);
            let slice = batch.slice(offset, take);
            let mut buf = Vec::with_capacity(est_page_cap);
            let mut writer = StreamWriter::try_new(&mut buf, schema.as_ref())
                .map_err(|e| format!("failed to initialize Arrow IPC page writer: {e}"))?;
            writer
                .write(&slice)
                .map_err(|e| format!("failed to write Arrow IPC page batch: {e}"))?;
            writer
                .finish()
                .map_err(|e| format!("failed to finish Arrow IPC page writer: {e}"))?;
            est_page_cap = est_page_cap.max(buf.len());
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

    /// Optional per-pool cap on retained `VTBARROW` shared-memory segments.
    ///
    /// When exceeded, the oldest segment for that pool and any matching Arrow cursor are evicted
    /// and released.
    fn max_active_shm_per_pool(&self) -> Option<usize> {
        None
    }

    /// Open a bounded native pool for `dsn` and `max_size`.
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String>;

    /// Begin closing `pool` before pinned cancel tokens are triggered and pinned slot locks are
    /// acquired (for example, closing acquisition permits and cancelling unpinned queries).
    fn begin_close_pool(&self, _pool: &Arc<Self::Pool>) {}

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
    fn trigger_cancel(&self, _token: &Self::CancelToken) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Clear any armed cancellation state on an evicted pinned connection before issuing a cleanup
    /// `Rollback`.
    fn clear_cancel(&self, _conn: &mut Self::Conn) {}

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

const PINNED_SHARDS: usize = 16;

type PinnedConnSlot<C> = Arc<Mutex<Option<(u64, C)>>>;
type ObservedPinnedSlot<C> = (u64, PinnedConnSlot<C>);
type PinnedSlotMap<C, K> = FxHashMap<(u64, u32), PinnedSlotState<C, K>>;
type ArrowCursorKey = (u64, u32, u64, u64);

#[inline]
fn pinned_shard_index(pool_id: u64, lease_slot: u32) -> usize {
    ((pool_id as usize).wrapping_mul(31) ^ (lease_slot as usize)) & (PINNED_SHARDS - 1)
}

struct PinnedSlotState<C, K> {
    high_water_gen: u64,
    begin_seq: u64,
    entry: Option<PinnedConnSlot<C>>,
    cancel_token: Option<(u64, u64, Arc<K>)>,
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

#[derive(Default)]
struct ActiveShmTable {
    entries: HashMap<String, (u64, Arc<ShmRegion>)>,
    order: FxHashMap<u64, VecDeque<String>>,
}

impl ActiveShmTable {
    fn insert(
        &mut self,
        pool_id: u64,
        name: String,
        region: Arc<ShmRegion>,
        limit: Option<usize>,
    ) -> Vec<(String, Arc<ShmRegion>)> {
        let mut evicted = Vec::new();
        if let Some((prev_pool, prev_region)) = self
            .entries
            .insert(name.clone(), (pool_id, Arc::clone(&region)))
        {
            if let Some(queue) = self.order.get_mut(&prev_pool) {
                queue.retain(|existing| existing != &name);
                if queue.is_empty() {
                    self.order.remove(&prev_pool);
                }
            }
            if !Arc::ptr_eq(&prev_region, &region) {
                evicted.push((name.clone(), prev_region));
            }
        }
        if let Some(max_entries) = limit {
            let queue = self.order.entry(pool_id).or_default();
            queue.push_back(name);
            while queue.len() > max_entries {
                let Some(oldest) = queue.pop_front() else {
                    break;
                };
                if let Some((_, old_region)) = self.entries.remove(&oldest) {
                    evicted.push((oldest, old_region));
                }
            }
            if queue.is_empty() {
                self.order.remove(&pool_id);
            }
        }
        evicted
    }

    fn remove(&mut self, name: &str) -> Option<(u64, Arc<ShmRegion>)> {
        let removed = self.entries.remove(name)?;
        if let Some(queue) = self.order.get_mut(&removed.0) {
            queue.retain(|existing| existing != name);
            if queue.is_empty() {
                self.order.remove(&removed.0);
            }
        }
        Some(removed)
    }

    fn remove_if_same(
        &mut self,
        name: &str,
        region: &Arc<ShmRegion>,
    ) -> Option<(u64, Arc<ShmRegion>)> {
        if !self
            .entries
            .get(name)
            .is_some_and(|(_, existing)| Arc::ptr_eq(existing, region))
        {
            return None;
        }
        self.remove(name)
    }

    fn drain_pool(&mut self, pool_id: u64) -> Vec<(String, Arc<ShmRegion>)> {
        self.order.remove(&pool_id);
        let names: Vec<String> = self
            .entries
            .iter()
            .filter_map(|(name, (pid, _))| (*pid == pool_id).then_some(name.clone()))
            .collect();
        names
            .into_iter()
            .filter_map(|name| self.entries.remove(&name).map(|(_, region)| (name, region)))
            .collect()
    }

    fn drain_all(&mut self) -> Vec<(String, Arc<ShmRegion>)> {
        self.order.clear();
        self.entries
            .drain()
            .map(|(name, (_, region))| (name, region))
            .collect()
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Shared broker state machine parameterized by [`BrokerDialect`].
pub struct GenericBrokerEngine<D: BrokerDialect> {
    dialect: D,
    next_pool_id: AtomicU64,
    pools: RwLock<FxHashMap<u64, Arc<D::Pool>>>,
    pinned: [Mutex<PinnedSlotMap<D::Conn, D::CancelToken>>; PINNED_SHARDS],
    // Lock order when nested: `arrow_cursors` -> `row_cursors` -> `active_shm`.
    arrow_cursors: Mutex<FxHashMap<ArrowCursorKey, ArrowPageCursor>>,
    row_cursors: Mutex<FxHashMap<ArrowCursorKey, PagedRowCursor>>,
    row_cursor_count: AtomicUsize,
    active_shm: Mutex<ActiveShmTable>,
}

impl<D: BrokerDialect> GenericBrokerEngine<D> {
    /// Construct a new [`GenericBrokerEngine`] wrapping `dialect`.
    #[must_use]
    pub fn new(dialect: D) -> Self {
        Self {
            dialect,
            next_pool_id: AtomicU64::new(1),
            pools: RwLock::new(FxHashMap::default()),
            pinned: std::array::from_fn(|_| Mutex::new(FxHashMap::default())),
            arrow_cursors: Mutex::new(FxHashMap::default()),
            row_cursors: Mutex::new(FxHashMap::default()),
            row_cursor_count: AtomicUsize::new(0),
            active_shm: Mutex::new(ActiveShmTable::default()),
        }
    }

    #[inline]
    fn lock_pinned_shard(
        &self,
        pool_id: u64,
        lease_slot: u32,
    ) -> std::sync::MutexGuard<'_, PinnedSlotMap<D::Conn, D::CancelToken>> {
        lock_mutex(&self.pinned[pinned_shard_index(pool_id, lease_slot)])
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

    fn remove_row_cursor(&self, key: &ArrowCursorKey) {
        if self.row_cursor_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut row_cursors = lock_mutex(&self.row_cursors);
        if row_cursors.remove(key).is_some() {
            self.row_cursor_count
                .store(row_cursors.len(), Ordering::Release);
        }
    }

    fn record_active_shm_locked(
        &self,
        cursors: &mut FxHashMap<ArrowCursorKey, ArrowPageCursor>,
        pool_id: u64,
        prev_shm: Option<String>,
        norm_name: &str,
        region: &Arc<ShmRegion>,
        limit: Option<usize>,
    ) -> Vec<(String, Arc<ShmRegion>)> {
        let mut active_shm = lock_mutex(&self.active_shm);
        let mut to_release = Vec::new();
        if let Some(old_name) = prev_shm
            && old_name != norm_name
            && let Some((_, old_region)) = active_shm.remove(&old_name)
        {
            to_release.push((old_name, old_region));
        }
        let evicted = active_shm.insert(pool_id, norm_name.to_string(), Arc::clone(region), limit);
        if evicted.len() == 1 {
            let evicted_name = evicted[0].0.as_str();
            if !active_shm.entries.contains_key(evicted_name) {
                cursors.retain(|_, cursor| cursor.current_shm != evicted_name);
            }
            to_release.extend(evicted);
        } else if !evicted.is_empty() {
            // Check `entries` so same-name replacement keeps the new cursor while `Some(0)` prunes it.
            let dead_names: HashSet<&str> = evicted
                .iter()
                .map(|(name, _)| name.as_str())
                .filter(|name| !active_shm.entries.contains_key(*name))
                .collect();
            if !dead_names.is_empty() {
                cursors.retain(|_, cursor| !dead_names.contains(cursor.current_shm.as_str()));
            }
            to_release.extend(evicted);
        }
        to_release
    }

    fn install_arrow_cursor(
        &self,
        pool_id: u64,
        key: ArrowCursorKey,
        cursor: ArrowPageCursor,
        norm_name: &str,
        region: &Arc<ShmRegion>,
    ) {
        let limit = self.dialect.max_active_shm_per_pool();
        let to_release = {
            let mut cursors = lock_mutex(&self.arrow_cursors);
            let prev_shm = cursors.insert(key, cursor).map(|old| old.current_shm);
            self.record_active_shm_locked(&mut cursors, pool_id, prev_shm, norm_name, region, limit)
        };
        release_owned_shm_batch(to_release);
    }

    fn rollback_published_arrow_if_closed(
        &self,
        pool_id: u64,
        key: ArrowCursorKey,
        norm_name: &str,
        region: &Arc<ShmRegion>,
    ) -> Result<(), String> {
        if self.get_pool(pool_id).is_some() {
            return Ok(());
        }
        {
            let mut cursors = lock_mutex(&self.arrow_cursors);
            let mut active_shm = lock_mutex(&self.active_shm);
            if cursors
                .get(&key)
                .is_some_and(|cursor| cursor.current_shm == norm_name)
            {
                cursors.remove(&key);
            }
            let _ = active_shm.remove_if_same(norm_name, region);
        }
        let _ = release_owned_shm_arrow_region(norm_name, region);
        Err(format!(
            "unknown {} broker pool id {pool_id}",
            self.dialect.dialect_name()
        ))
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
        let arrow_len = lock_mutex(&self.arrow_cursors).len();
        let row_len = if self.row_cursor_count.load(Ordering::Acquire) == 0 {
            0
        } else {
            lock_mutex(&self.row_cursors).len()
        };
        arrow_len + row_len
    }

    /// Close all pools, roll back and reset pinned transactions, and release all retained SHM.
    pub fn close(&self) {
        let pools: FxHashMap<u64, Arc<D::Pool>> = {
            let mut guard = self.pools.write().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        let (pinned_entries, cancel_tokens) = {
            let mut entries = Vec::new();
            let mut tokens = Vec::new();
            for shard in &self.pinned {
                let mut guard = lock_mutex(shard);
                for ((pool_id, _), state) in guard.drain() {
                    if let Some((_, _, tok)) = state.cancel_token {
                        tokens.push(tok);
                    }
                    if let Some(entry) = state.entry {
                        entries.push((pool_id, entry));
                    }
                }
            }
            (entries, tokens)
        };
        for pool in pools.values() {
            self.dialect.begin_close_pool(pool);
        }
        for tok in cancel_tokens {
            let _ = self.dialect.trigger_cancel(&tok);
        }
        for (pool_id, slot) in pinned_entries {
            if let Some(pool) = pools.get(&pool_id) {
                self.cleanup_evicted_slot(pool_id, pool, slot);
            }
        }
        let shms: Vec<(String, Arc<ShmRegion>)> = {
            let mut arrow_cursors = lock_mutex(&self.arrow_cursors);
            let mut row_cursors = lock_mutex(&self.row_cursors);
            let mut active_shm = lock_mutex(&self.active_shm);
            arrow_cursors.clear();
            row_cursors.clear();
            self.row_cursor_count.store(0, Ordering::Release);
            active_shm.drain_all()
        };
        release_owned_shm_batch(shms);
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
        let guard = self.lock_pinned_shard(pool_id, lease_slot);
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
        if self.row_cursor_count.load(Ordering::Acquire) > 0 {
            let mut row_cursors = lock_mutex(&self.row_cursors);
            let before = row_cursors.len();
            row_cursors.retain(|&(pid, slot, generation, _), _| {
                !(pid == pool_id
                    && slot == lease_slot
                    && min_generation.is_none_or(|min_gen| generation > 0 && generation < min_gen))
            });
            if row_cursors.len() != before {
                self.row_cursor_count
                    .store(row_cursors.len(), Ordering::Release);
            }
        }
    }

    fn cancel_cursors(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        request_id: u64,
    ) {
        let key = (pool_id, lease_slot, lease_generation, request_id);
        let matches_scope = |pid: u64, slot: u32, generation: u64| {
            pid == pool_id
                && slot == lease_slot
                && if lease_generation > 0 {
                    generation > 0 && generation <= lease_generation
                } else {
                    generation == 0
                }
        };
        let shms_to_release: Vec<String> = {
            let mut arrow_cursors = lock_mutex(&self.arrow_cursors);
            let exact_arrow = arrow_cursors.remove(&key);
            let mut row_cursors = (self.row_cursor_count.load(Ordering::Acquire) > 0)
                .then(|| lock_mutex(&self.row_cursors));
            let exact_row = row_cursors.as_mut().and_then(|map| {
                let removed = map.remove(&key);
                if removed.is_some() {
                    self.row_cursor_count.store(map.len(), Ordering::Release);
                }
                removed
            });
            if exact_arrow.is_some() || exact_row.is_some() {
                exact_arrow.into_iter().map(|c| c.current_shm).collect()
            } else if request_id == 0 {
                let keys: Vec<ArrowCursorKey> = arrow_cursors
                    .keys()
                    .copied()
                    .filter(|&(pid, slot, generation, _)| matches_scope(pid, slot, generation))
                    .collect();
                if let Some(map) = row_cursors.as_mut() {
                    let before = map.len();
                    map.retain(|&(pid, slot, generation, _), _| {
                        !matches_scope(pid, slot, generation)
                    });
                    if map.len() != before {
                        self.row_cursor_count.store(map.len(), Ordering::Release);
                    }
                }
                keys.into_iter()
                    .filter_map(|k| arrow_cursors.remove(&k).map(|c| c.current_shm))
                    .collect()
            } else {
                Vec::new()
            }
        };
        for shm in shms_to_release {
            self.release_shm_name(&shm);
        }
    }

    fn retire_pool_resources(&self, pool_id: u64) {
        let shms_to_release: Vec<(String, Arc<ShmRegion>)> = {
            let mut cursors = lock_mutex(&self.arrow_cursors);
            let mut active_shm = lock_mutex(&self.active_shm);
            let keys: Vec<ArrowCursorKey> = cursors
                .keys()
                .copied()
                .filter(|&(pid, _, _, _)| pid == pool_id)
                .collect();
            let mut removed = Vec::new();
            for key in keys {
                if let Some(cursor) = cursors.remove(&key)
                    && let Some((_, region)) = active_shm.remove(&cursor.current_shm)
                {
                    removed.push((cursor.current_shm, region));
                }
            }
            removed.extend(active_shm.drain_pool(pool_id));
            removed
        };
        release_owned_shm_batch(shms_to_release);
        {
            let mut row_cursors = lock_mutex(&self.row_cursors);
            row_cursors.retain(|&(pid, _, _, _), _| pid != pool_id);
            self.row_cursor_count
                .store(row_cursors.len(), Ordering::Release);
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
            self.dialect.clear_cancel(&mut conn);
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
            if res.is_err() {
                self.dialect.discard_connection(pool, conn);
            } else {
                self.dialect.reset_connection(pool, conn);
            }
        }
    }

    fn clear_pinned_if_same(
        &self,
        pool_id: u64,
        lease_slot: u32,
        target: &PinnedConnSlot<D::Conn>,
    ) {
        let mut guard = self.lock_pinned_shard(pool_id, lease_slot);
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
    ) -> bool {
        let mut reloop = false;
        {
            let mut guard = self.lock_pinned_shard(pool_id, lease_slot);
            if let Some(state) = guard.get_mut(&(pool_id, lease_slot)) {
                let prev_hw = state.high_water_gen;
                let is_same = state
                    .entry
                    .as_ref()
                    .is_some_and(|existing| Arc::ptr_eq(existing, target));
                if is_same {
                    state.high_water_gen = prev_hw.max(new_gen);
                    state.begin_seq = state.begin_seq.wrapping_add(1);
                    state.entry = None;
                    state.cancel_token = None;
                } else if state.entry.is_none() {
                    if new_gen > prev_hw {
                        state.high_water_gen = new_gen;
                        state.begin_seq = state.begin_seq.wrapping_add(1);
                    }
                } else if new_gen > prev_hw {
                    reloop = true;
                }
            }
        }
        if !reloop {
            self.retire_cursors_for_slot(pool_id, lease_slot, Some(new_gen));
        }
        reloop
    }

    fn publish_arrow_result(
        &self,
        pool_id: u64,
        req: &DbRpcDecodedRequest,
        mut arrow: BrokerArrowResult,
    ) -> Result<Vec<u8>, String> {
        let key = (
            pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        self.remove_row_cursor(&key);
        let first_page = arrow.pages.pop_front().unwrap_or(BrokerArrowPage {
            ipc_bytes: Vec::new(),
            row_count: 0,
        });
        let shm_name = next_broker_shm_name(self.dialect.dialect_name());
        let (norm_name, _byte_len, region) =
            write_shm_arrow_region(&shm_name, &first_page.ipc_bytes)?;

        let has_more = !arrow.pages.is_empty();
        self.install_arrow_cursor(
            pool_id,
            key,
            ArrowPageCursor {
                current_shm: norm_name.clone(),
                columns: arrow.columns.clone(),
                remaining: arrow.pages,
            },
            &norm_name,
            &region,
        );
        self.rollback_published_arrow_if_closed(pool_id, key, &norm_name, &region)?;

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
    ) -> Result<Vec<u8>, String> {
        let norm_name = normalize_shm_name(&shm_name);
        let key = (
            pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        self.remove_row_cursor(&key);
        ACTIVE_ARROW_SHM_REGIONS.insert(norm_name.clone(), Arc::clone(&region));
        self.install_arrow_cursor(
            pool_id,
            key,
            ArrowPageCursor {
                current_shm: norm_name.clone(),
                columns: columns.clone(),
                remaining: VecDeque::new(),
            },
            &norm_name,
            &region,
        );
        self.rollback_published_arrow_if_closed(pool_id, key, &norm_name, &region)?;
        let resp = DbRpcEncodedResponse::ok_arrow_shm(req.request_id, rowcount, columns, norm_name)
            .with_has_more(false);
        Ok(encode_dbrpc_response_frame(&resp))
    }

    fn encode_outcome(
        &self,
        pool_id: u64,
        req: &DbRpcDecodedRequest,
        outcome: BrokerExecOutcome,
    ) -> Result<Vec<u8>, String> {
        let key = (
            pool_id,
            req.lease_slot,
            req.lease_generation,
            req.request_id,
        );
        match outcome {
            BrokerExecOutcome::Count {
                rowcount,
                lastrowid,
            } => {
                self.remove_row_cursor(&key);
                Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, rowcount, lastrowid),
                ))
            }
            BrokerExecOutcome::Rows {
                rowcount,
                columns,
                mut rows,
            } => {
                if req.chunk_rows > 0 {
                    let chunk_size = usize::try_from(req.chunk_rows).unwrap_or(usize::MAX).max(1);
                    if rows.len() <= chunk_size {
                        self.remove_row_cursor(&key);
                        let page_len = i64::try_from(rows.len()).unwrap_or(i64::MAX);
                        return Ok(encode_dbrpc_response_frame(
                            &DbRpcEncodedResponse::ok_rows(req.request_id, page_len, columns, rows)
                                .with_has_more(false),
                        ));
                    }
                    let rest = rows.split_off(chunk_size);
                    let page_len = i64::try_from(rows.len()).unwrap_or(i64::MAX);
                    {
                        let mut row_cursors = lock_mutex(&self.row_cursors);
                        row_cursors.insert(
                            key,
                            PagedRowCursor {
                                columns: columns.clone(),
                                remaining: VecDeque::from(rest),
                                chunk_rows: chunk_size,
                            },
                        );
                        self.row_cursor_count
                            .store(row_cursors.len(), Ordering::Release);
                    }
                    if self.get_pool(pool_id).is_none() {
                        self.remove_row_cursor(&key);
                        return Err(format!(
                            "unknown {} broker pool id {pool_id}",
                            self.dialect.dialect_name()
                        ));
                    }
                    return Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_rows(req.request_id, page_len, columns, rows)
                            .with_has_more(true),
                    ));
                }
                self.remove_row_cursor(&key);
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
                self.remove_row_cursor(&key);
                crate::arrow_shm::require_named_arrow_region(&region)?;
                self.publish_prewritten_arrow_shm(pool_id, req, rowcount, columns, shm_name, region)
            }
        }
    }

    fn inspect_pinned_for_execute(
        &self,
        pool_id: u64,
        lease_slot: u32,
        lease_generation: u64,
    ) -> Result<Option<ObservedPinnedSlot<D::Conn>>, u64> {
        if lease_generation == 0 {
            return Ok(None);
        }
        let mut guard = self.lock_pinned_shard(pool_id, lease_slot);
        let Some(state) = guard.get_mut(&(pool_id, lease_slot)) else {
            drop(guard);
            self.retire_cursors_for_slot(pool_id, lease_slot, Some(lease_generation));
            return Ok(None);
        };
        if lease_generation < state.high_water_gen {
            return Err(state.high_water_gen);
        }
        if let Some(slot) = state.entry.as_ref() {
            return Ok(Some((state.high_water_gen, Arc::clone(slot))));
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
        let mut guard = self.lock_pinned_shard(pool_id, lease_slot);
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
        let (evicted_slots, cancel_tokens) = {
            let mut slots = Vec::new();
            let mut tokens = Vec::new();
            for shard in &self.pinned {
                let mut guard = lock_mutex(shard);
                let keys: Vec<(u64, u32)> = guard
                    .keys()
                    .copied()
                    .filter(|&(pid, _)| pid == pool_id)
                    .collect();
                for key in keys {
                    if let Some(state) = guard.remove(&key) {
                        if let Some((_, _, tok)) = state.cancel_token {
                            tokens.push(tok);
                        }
                        if let Some(entry) = state.entry {
                            slots.push(entry);
                        }
                    }
                }
            }
            (slots, tokens)
        };
        if let Some(pool) = removed_pool {
            self.dialect.begin_close_pool(&pool);
            for tok in cancel_tokens {
                let _ = self.dialect.trigger_cancel(&tok);
            }
            for slot in evicted_slots {
                self.cleanup_evicted_slot(pool_id, &pool, slot);
            }
            self.retire_pool_resources(pool_id);
            self.dialect.close_pool(pool);
        } else {
            for tok in cancel_tokens {
                let _ = self.dialect.trigger_cancel(&tok);
            }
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
                    "InterfaceError",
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
                    "InterfaceError",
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
                    "InterfaceError",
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
                "InterfaceError",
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
            if res.is_err() {
                self.engine.dialect.discard_connection(&self.pool, conn);
            } else {
                self.engine.dialect.reset_connection(&self.pool, conn);
            }
            match res {
                Ok(outcome) => self.engine.encode_outcome(self.pool_id, req, outcome),
                Err(err) => Ok(self.engine.encode_dialect_err(req.request_id, &err)),
            }
        } else {
            let Some((_, ref mut conn)) = *conn_guard else {
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "InterfaceError",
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
        loop {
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
            let Some((observed_gen, slot)) = pinned_slot else {
                break;
            };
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
                    if req.lease_generation > observed_gen {
                        self.engine
                            .clear_pinned_if_same(self.pool_id, req.lease_slot, &slot);
                        continue;
                    }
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
            let mut reloop = false;
            if let Some(mut stale) = stale_to_evict {
                reloop = self.engine.clear_stale_after_eviction(
                    self.pool_id,
                    req.lease_slot,
                    req.lease_generation,
                    &slot,
                );
                self.engine.dialect.clear_cancel(&mut stale);
                let rb_res = self.engine.dialect.execute_pinned(
                    &self.pool,
                    &mut stale,
                    BrokerPinnedOp::Rollback,
                    ctx,
                );
                if rb_res.is_err() {
                    self.engine.dialect.discard_connection(&self.pool, stale);
                } else {
                    self.engine.dialect.reset_connection(&self.pool, stale);
                }
            }
            if reloop {
                continue;
            }
            break;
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
            let mut guard = self.engine.lock_pinned_shard(self.pool_id, req.lease_slot);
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
                self.engine.dialect.discard_connection(&self.pool, conn);
                return Ok(self.engine.encode_dialect_err(req.request_id, &err));
            }
        };
        let cancel_token = self.engine.dialect.cancel_handle(&conn);
        let new_slot = Arc::new(Mutex::new(Some((req.lease_generation, conn))));

        let pool_alive = self.engine.get_pool(self.pool_id).is_some();
        let (installed, stale_expected, displaced) = if pool_alive {
            let mut guard = self.engine.lock_pinned_shard(self.pool_id, req.lease_slot);
            if let Some(state) = guard.get_mut(&(self.pool_id, req.lease_slot)) {
                if state.high_water_gen > req.lease_generation || state.begin_seq != begin_seq {
                    (false, Some(state.high_water_gen), None)
                } else {
                    state.cancel_token =
                        cancel_token.map(|tok| (req.lease_generation, begin_seq, Arc::new(tok)));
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
            let mut guard = self.engine.lock_pinned_shard(self.pool_id, req.lease_slot);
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
        if self.engine.row_cursor_count.load(Ordering::Acquire) > 0 {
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
                    let cols = row_cursors
                        .remove(&key)
                        .map(|c| c.columns)
                        .unwrap_or_default();
                    self.engine
                        .row_cursor_count
                        .store(row_cursors.len(), Ordering::Release);
                    cols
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
        let limit = self.engine.dialect.max_active_shm_per_pool();
        let to_release = {
            let mut cursors = lock_mutex(&self.engine.arrow_cursors);
            let Some(cursor) = cursors.get_mut(&key) else {
                drop(cursors);
                let _ = release_owned_shm_arrow_region(&norm_name, &region);
                return Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    "DataError",
                    "Arrow cursor was closed or retired during FETCH_CHUNK",
                )));
            };
            let prev_shm = std::mem::replace(&mut cursor.current_shm, norm_name.clone());
            self.engine.record_active_shm_locked(
                &mut cursors,
                self.pool_id,
                Some(prev_shm),
                &norm_name,
                &region,
                limit,
            )
        };
        release_owned_shm_batch(to_release);
        self.engine
            .rollback_published_arrow_if_closed(self.pool_id, key, &norm_name, &region)?;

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
            // Run request-scoped cancellation first so dialects like DuckDB record their
            // cancellation flag before the pinned interrupt signal fires.
            let req_res = self.engine.dialect.cancel_request(&self.pool, ctx);
            let token = {
                let guard = self.engine.lock_pinned_shard(self.pool_id, req.lease_slot);
                guard
                    .get(&(self.pool_id, req.lease_slot))
                    .and_then(|state| {
                        if state.entry.is_none() || state.high_water_gen != req.lease_generation {
                            return None;
                        }
                        state
                            .cancel_token
                            .as_ref()
                            .and_then(|(slot_gen, token_seq, tok)| {
                                (*slot_gen == req.lease_generation && *token_seq == state.begin_seq)
                                    .then(|| Arc::clone(tok))
                            })
                    })
            };
            let tok_res = match token {
                Some(tok) => self.engine.dialect.trigger_cancel(&tok),
                None => Ok(()),
            };
            tok_res.and(req_res)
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
        self.engine.remove_row_cursor(&key);
        let removed = lock_mutex(&self.engine.arrow_cursors).remove(&key);
        if let Some(cursor) = removed {
            self.engine.release_shm_name(&cursor.current_shm);
        }
        Ok(encode_dbrpc_response_frame(
            &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader, DbRpcOp};

    use super::*;

    fn encode_req(
        op: DbRpcOp,
        request_id: u8,
        slot: u8,
        generation: u8,
        sql: Option<&str>,
    ) -> Vec<u8> {
        let mut frame = DbRpcHeader::new(
            op,
            u64::from(request_id),
            u32::from(slot),
            u64::from(generation),
        )
        .encode()
        .to_vec();
        frame.push(0x9a);
        frame.push(DBRPC_VERSION as u8);
        frame.push(op as u8);
        frame.push(request_id);
        frame.push(slot);
        frame.push(generation);
        match sql {
            Some(s) => {
                assert!(s.len() <= 31);
                frame.push(0xa0 | (s.len() as u8));
                frame.extend_from_slice(s.as_bytes());
            }
            None => frame.push(0xc0),
        }
        frame.push(0xc0);
        frame.push(0xc0);
        frame.push(0);
        frame.push(0xc0);
        frame
    }

    struct UnitDialect {
        shm_limit: Option<usize>,
        next_conn: AtomicU64,
        rolled_back: Mutex<Vec<u64>>,
        cancelled: Mutex<Vec<u64>>,
    }

    impl UnitDialect {
        fn new(shm_limit: Option<usize>) -> Self {
            Self {
                shm_limit,
                next_conn: AtomicU64::new(1),
                rolled_back: Mutex::new(Vec::new()),
                cancelled: Mutex::new(Vec::new()),
            }
        }
    }

    impl BrokerDialect for UnitDialect {
        type Pool = ();
        type Conn = u64;
        type CancelToken = u64;
        type Error = String;

        fn dialect_tag(&self) -> u16 {
            202
        }

        fn dialect_name(&self) -> &'static str {
            "unitbrk"
        }

        fn placeholder_style(&self) -> PlaceholderStyle {
            PlaceholderStyle::QuestionMark
        }

        fn max_active_shm_per_pool(&self) -> Option<usize> {
            self.shm_limit
        }

        fn open_pool(&self, _dsn: &str, _max_size: u32) -> Result<Arc<Self::Pool>, String> {
            Ok(Arc::new(()))
        }

        fn acquire_native(
            &self,
            _pool: &Arc<Self::Pool>,
            _ctx: BrokerRequestContext,
        ) -> Result<Self::Conn, Self::Error> {
            Ok(self.next_conn.fetch_add(1, Ordering::Relaxed))
        }

        fn execute_pinned(
            &self,
            _pool: &Arc<Self::Pool>,
            conn: &mut Self::Conn,
            op: BrokerPinnedOp<'_>,
            _ctx: BrokerRequestContext,
        ) -> Result<BrokerExecOutcome, Self::Error> {
            match op {
                BrokerPinnedOp::Rollback => {
                    lock_mutex(&self.rolled_back).push(*conn);
                    Ok(BrokerExecOutcome::Count {
                        rowcount: 0,
                        lastrowid: None,
                    })
                }
                BrokerPinnedOp::Execute { sql: "ARROW", .. } => {
                    let mut pages = VecDeque::new();
                    pages.push_back(BrokerArrowPage {
                        ipc_bytes: b"p1".to_vec(),
                        row_count: 1,
                    });
                    Ok(BrokerExecOutcome::Arrow(BrokerArrowResult {
                        columns: vec!["x".to_string()],
                        pages,
                    }))
                }
                _ => Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                }),
            }
        }

        fn reset_connection(&self, _pool: &Arc<Self::Pool>, _conn: Self::Conn) {}

        fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
            Some(*conn)
        }

        fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
            lock_mutex(&self.cancelled).push(*token);
            Ok(())
        }

        fn classify_error(&self, _err: &Self::Error) -> (&'static str, Option<String>) {
            ("OperationalError", None)
        }

        fn select_arrow_ipc(
            &self,
            _pool: &Arc<Self::Pool>,
            _conn: Option<&mut Self::Conn>,
            req: &DbRpcDecodedRequest,
        ) -> Result<Option<BrokerArrowResult>, Self::Error> {
            if req.sql.as_deref() == Some("DIRECT_ARROW") {
                let mut pages = VecDeque::new();
                pages.push_back(BrokerArrowPage {
                    ipc_bytes: b"direct".to_vec(),
                    row_count: 1,
                });
                return Ok(Some(BrokerArrowResult {
                    columns: vec!["x".to_string()],
                    pages,
                }));
            }
            Ok(None)
        }
    }

    #[test]
    fn clear_stale_after_eviction_preserves_concurrent_begin_and_reloops_on_newer_gen() {
        let engine = GenericBrokerEngine::new(UnitDialect::new(None));
        let pool_id = engine.open_pool("unit://", 2).unwrap();

        let old_slot: PinnedConnSlot<u64> = Arc::new(Mutex::new(None));
        let live_slot: PinnedConnSlot<u64> = Arc::new(Mutex::new(Some((2, 20))));
        engine.lock_pinned_shard(pool_id, 0).insert(
            (pool_id, 0),
            PinnedSlotState {
                high_water_gen: 2,
                begin_seq: 7,
                entry: Some(Arc::clone(&live_slot)),
                cancel_token: Some((2, 7, Arc::new(20))),
            },
        );

        // Concurrent eviction at <= prev_hw must not bump begin_seq or disable Cancel.
        assert!(!engine.clear_stale_after_eviction(pool_id, 0, 2, &old_slot));
        assert!(!engine.clear_stale_after_eviction(pool_id, 0, 1, &old_slot));
        {
            let guard = engine.lock_pinned_shard(pool_id, 0);
            let state = guard.get(&(pool_id, 0)).unwrap();
            assert_eq!((state.high_water_gen, state.begin_seq), (2, 7));
            assert!(Arc::ptr_eq(state.entry.as_ref().unwrap(), &live_slot));
        }

        // Concurrent eviction at > prev_hw with a different live entry requests re-loop
        // without advancing high_water_gen past the live entry's pinned_gen.
        assert!(engine.clear_stale_after_eviction(pool_id, 0, 3, &old_slot));
        {
            let guard = engine.lock_pinned_shard(pool_id, 0);
            let state = guard.get(&(pool_id, 0)).unwrap();
            assert_eq!((state.high_water_gen, state.begin_seq), (2, 7));
        }
        let cancel_resp = engine
            .execute(pool_id, &encode_req(DbRpcOp::Cancel, 1, 0, 2, None))
            .unwrap();
        assert_eq!(cancel_resp[2], 0);
        assert_eq!(*lock_mutex(&engine.dialect().cancelled), vec![20]);

        // Matching target clears entry, advances high_water_gen, and bumps begin_seq.
        assert!(!engine.clear_stale_after_eviction(pool_id, 0, 3, &live_slot));
        {
            let guard = engine.lock_pinned_shard(pool_id, 0);
            let state = guard.get(&(pool_id, 0)).unwrap();
            assert_eq!((state.high_water_gen, state.begin_seq), (3, 8));
            assert!(state.entry.is_none());
            assert!(state.cancel_token.is_none());
        }

        // Empty entry only bumps begin_seq when new_gen > prev_hw.
        assert!(!engine.clear_stale_after_eviction(pool_id, 0, 3, &old_slot));
        assert_eq!(
            engine
                .lock_pinned_shard(pool_id, 0)
                .get(&(pool_id, 0))
                .map(|s| (s.high_water_gen, s.begin_seq)),
            Some((3, 8))
        );
        assert!(!engine.clear_stale_after_eviction(pool_id, 0, 4, &old_slot));
        assert_eq!(
            engine
                .lock_pinned_shard(pool_id, 0)
                .get(&(pool_id, 0))
                .map(|s| (s.high_water_gen, s.begin_seq)),
            Some((4, 9))
        );

        // End-to-end re-loop: slot_g1 is evicted while slot_g2 (gen 2) replaces it before
        // clear_stale_after_eviction runs for gen 3; both connections must be rolled back.
        let slot_g1: PinnedConnSlot<u64> = Arc::new(Mutex::new(Some((1, 101))));
        let slot_g2: PinnedConnSlot<u64> = Arc::new(Mutex::new(Some((2, 102))));
        engine.lock_pinned_shard(pool_id, 1).insert(
            (pool_id, 1),
            PinnedSlotState {
                high_water_gen: 1,
                begin_seq: 1,
                entry: Some(Arc::clone(&slot_g1)),
                cancel_token: Some((1, 1, Arc::new(101))),
            },
        );
        let held = lock_mutex(&slot_g1);
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                engine
                    .execute(
                        pool_id,
                        &encode_req(DbRpcOp::Execute, 9, 1, 3, Some("NOOP")),
                    )
                    .unwrap()
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while Arc::strong_count(&slot_g1) < 3 {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for execute to observe slot_g1"
                );
                std::thread::yield_now();
            }
            engine.lock_pinned_shard(pool_id, 1).insert(
                (pool_id, 1),
                PinnedSlotState {
                    high_water_gen: 2,
                    begin_seq: 2,
                    entry: Some(Arc::clone(&slot_g2)),
                    cancel_token: Some((2, 2, Arc::new(102))),
                },
            );
            drop(held);
            let resp = worker.join().unwrap();
            assert_eq!(resp[2], 0);
        });
        assert_eq!(*lock_mutex(&engine.dialect().rolled_back), vec![101, 102]);
        let guard = engine.lock_pinned_shard(pool_id, 1);
        let state = guard.get(&(pool_id, 1)).unwrap();
        assert_eq!(state.high_water_gen, 3);
        assert!(state.entry.is_none());
    }

    #[test]
    fn zero_shm_limit_prunes_cursor_and_releases_region_and_tracks_row_cursor_count() {
        let engine = GenericBrokerEngine::new(UnitDialect::new(Some(0)));
        let pool_id = engine.open_pool("unit://zero", 1).unwrap();

        let req = DbRpcDecodedRequest {
            version: DBRPC_VERSION,
            op: DbRpcOp::Execute,
            request_id: 7,
            lease_slot: 0,
            lease_generation: 0,
            sql: Some("DIRECT_ARROW".to_string()),
            params: Vec::new(),
            named_params: None,
            savepoint: None,
            chunk_rows: 1,
        };
        {
            let mut row_cursors = lock_mutex(&engine.row_cursors);
            row_cursors.insert(
                (pool_id, 0, 0, 7),
                PagedRowCursor {
                    columns: vec!["x".to_string()],
                    remaining: VecDeque::from(vec![vec![DbRpcScalar::Int(1)]]),
                    chunk_rows: 1,
                },
            );
            engine
                .row_cursor_count
                .store(row_cursors.len(), Ordering::Release);
        }
        assert_eq!(engine.row_cursor_count.load(Ordering::Acquire), 1);

        let handler = PoolRequestHandler {
            engine: &engine,
            pool_id,
            pool: engine.get_pool(pool_id).unwrap(),
        };
        let resp = handler.handle_execute(&req).unwrap();
        assert_eq!(resp[2], 0);
        assert_eq!(engine.row_cursor_count.load(Ordering::Acquire), 0);
        assert_eq!(engine.active_shm_count(), 0);
        assert_eq!(engine.active_cursor_count(), 0);

        let raw_name = next_broker_shm_name("unitzero");
        let (norm_name, _, region) = write_shm_arrow_region(&raw_name, b"pre").unwrap();
        let _ = ACTIVE_ARROW_SHM_REGIONS.remove(&norm_name);
        engine
            .publish_prewritten_arrow_shm(pool_id, &req, 1, vec!["x".to_string()], raw_name, region)
            .unwrap();
        assert_eq!(engine.active_shm_count(), 0);
        assert_eq!(engine.active_cursor_count(), 0);
        assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_name));
    }

    #[test]
    fn concurrent_arrow_publish_and_cancel_leaves_no_orphaned_shm() {
        let engine = GenericBrokerEngine::new(UnitDialect::new(None));
        let pool_id = engine.open_pool("unit://race", 4).unwrap();
        let stop = AtomicBool::new(false);
        let mut published_names = Vec::with_capacity(64);
        std::thread::scope(|scope| {
            let canceller = scope.spawn(|| {
                while !stop.load(Ordering::Acquire) {
                    let _ = engine.execute(pool_id, &encode_req(DbRpcOp::Cancel, 1, 0, 0, None));
                }
            });
            for _ in 0..64 {
                let raw_name = next_broker_shm_name("unitrace");
                let (norm_name, _, region) = write_shm_arrow_region(&raw_name, b"race").unwrap();
                let _ = ACTIVE_ARROW_SHM_REGIONS.remove(&norm_name);
                let req = DbRpcDecodedRequest {
                    version: DBRPC_VERSION,
                    op: DbRpcOp::Execute,
                    request_id: 1,
                    lease_slot: 0,
                    lease_generation: 0,
                    sql: None,
                    params: Vec::new(),
                    named_params: None,
                    savepoint: None,
                    chunk_rows: 0,
                };
                engine
                    .publish_prewritten_arrow_shm(
                        pool_id,
                        &req,
                        1,
                        vec!["x".to_string()],
                        raw_name,
                        region,
                    )
                    .unwrap();
                let _ = engine.execute(pool_id, &encode_req(DbRpcOp::Close, 1, 0, 0, None));
                published_names.push(norm_name);
            }
            stop.store(true, Ordering::Release);
            canceller.join().unwrap();
        });
        for norm_name in published_names {
            assert!(
                !ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_name),
                "region {norm_name} leaked after close/cancel"
            );
        }
        assert_eq!(engine.active_cursor_count(), 0);
        assert_eq!(engine.active_shm_count(), 0);
    }

    #[cfg(feature = "arrow-ffi")]
    #[test]
    fn split_ipc_into_pages_rejects_out_of_range_metadata() {
        let mut bad = Vec::new();
        bad.extend_from_slice(&0xFFFF_FFFF_u32.to_le_bytes());
        bad.extend_from_slice(&0x7FFF_FF00_u32.to_le_bytes());
        bad.extend_from_slice(&[0u8; 8]);
        assert!(split_ipc_into_pages(&bad, 4).is_err());
    }
}
