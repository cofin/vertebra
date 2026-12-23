//! Core RESP client engine, cluster/sentinel routing, L1 tracking, Lua fallback,
//! streams, sorted sets, pipelines, and optional PyO3 argument/value helpers.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, RwLock, Semaphore, oneshot};
use tokio::task::JoinHandle;

use crate::cluster::{
    ClusterNodeEndpoint, ClusterTopology, command_may_invalidate_cache, is_read_only_command,
    validate_cluster_keys_same_slot,
};
use crate::codec::{RespValue, encode_owned_command, sha1_hex, try_decode_frame};
use crate::config::{RespConfig, RespTarget};
use crate::error::{RespError, RespErrorKind};
use crate::pubsub::{
    MAX_PUBSUB_MESSAGES, ParsedPubSubFrame, RespPubSubMessage, classify_pubsub_frame,
};
use crate::sentinel::{
    build_get_master_addr_cmd, parse_get_master_addr_reply, parse_sentinel_addr,
    verify_role_is_primary,
};
use crate::streams::{
    build_xack, build_xadd, build_xautoclaim, build_xdel, build_xgroup_create, build_xrange,
    build_xreadgroup, build_zadd, build_zrangebyscore, build_zrem,
};
use crate::tracking::TrackingCache;
use crate::transport::{RespConnection, RespStream, is_capa_unsupported};
use crate::{hash_slot, parse_cluster_redirect};

#[derive(Debug, Clone)]
enum PoolRoute {
    Standalone,
    Endpoint {
        host: String,
        port: u16,
        is_replica: bool,
    },
}

impl PoolRoute {
    fn pool_key(&self) -> String {
        match self {
            Self::Standalone => "standalone".to_string(),
            Self::Endpoint {
                host,
                port,
                is_replica,
            } => {
                let kind = if *is_replica { "ro" } else { "rw" };
                format!("{kind}:{host}:{port}")
            }
        }
    }
}

/// Reply decoder tag for queued pipeline commands.
#[derive(Debug, Clone)]
pub enum PipelineDecoder {
    BoolOk,
    Int,
    BytesOrNone,
    HGetAllDict,
    IntList,
    StringOrBytes,
    GenericPy,
}

/// Queued command entry executed in a batch pipeline.
#[derive(Debug, Clone)]
pub struct QueuedCommand {
    pub args: Vec<Vec<u8>>,
    pub keys: Vec<Vec<u8>>,
    pub read_only: bool,
    pub decoder: PipelineDecoder,
}

struct CheckedOutConnection {
    conn: RespConnection,
    permit: OwnedSemaphorePermit,
}

struct WatcherSlot {
    generation: u64,
    conn: Option<RespConnection>,
}

struct WatcherState {
    alive: bool,
    next_gen: u64,
    slots: Vec<WatcherSlot>,
    free: Vec<usize>,
    waker: Option<Waker>,
}

enum ParkOutcome {
    Parked(usize, u64),
    ConnDead(RespConnection),
    WatcherDead(RespConnection),
}

impl WatcherState {
    fn new() -> Self {
        Self {
            alive: true,
            next_gen: 1,
            slots: Vec::new(),
            free: Vec::new(),
            waker: None,
        }
    }

    fn insert(&mut self, conn: RespConnection) -> (usize, u64) {
        let generation = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1).max(1);
        let entry = WatcherSlot {
            generation,
            conn: Some(conn),
        };
        if let Some(idx) = self.free.pop() {
            self.slots[idx] = entry;
            (idx, generation)
        } else {
            let idx = self.slots.len();
            self.slots.push(entry);
            (idx, generation)
        }
    }

    fn take(&mut self, idx: usize, generation: u64) -> Option<RespConnection> {
        let slot = self.slots.get_mut(idx)?;
        if slot.generation != generation {
            return None;
        }
        let conn = slot.conn.take()?;
        self.free.push(idx);
        Some(conn)
    }

    fn contains(&self, idx: usize, generation: u64) -> bool {
        self.slots
            .get(idx)
            .is_some_and(|slot| slot.generation == generation && slot.conn.is_some())
    }

    #[cfg(test)]
    fn get(&self, idx: usize, generation: u64) -> Option<&RespConnection> {
        let slot = self.slots.get(idx)?;
        if slot.generation != generation {
            return None;
        }
        slot.conn.as_ref()
    }

    fn drain_all(&mut self) -> Vec<RespConnection> {
        let mut drained = Vec::new();
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            if let Some(conn) = slot.conn.take() {
                self.free.push(idx);
                drained.push(conn);
            }
        }
        drained
    }

    fn park_conn(&mut self, mut conn: RespConnection, cache: &TrackingCache) -> ParkOutcome {
        if !self.alive {
            return ParkOutcome::WatcherDead(conn);
        }
        // Register the persistent watcher's waker directly on the socket so quiet
        // checkins avoid waking a Tokio worker thread.
        if let Some(ref waker) = self.waker {
            let mut cx = Context::from_waker(waker);
            if conn.poll_tracking_pushes(&mut cx, cache).is_ready() {
                return ParkOutcome::ConnDead(conn);
            }
        }
        let (slot_idx, generation) = self.insert(conn);
        ParkOutcome::Parked(slot_idx, generation)
    }
}

/// Drops all parked connections and their tracking sessions if the watcher task is aborted
/// or its owning Tokio runtime shuts down while the pool is still alive.
struct WatcherTaskGuard(Arc<SyncMutex<WatcherState>>);

impl Drop for WatcherTaskGuard {
    fn drop(&mut self) {
        let drained = {
            let mut st = self.0.lock();
            st.alive = false;
            st.waker = None;
            st.drain_all()
        };
        drop(drained);
    }
}

fn spawn_idle_watcher_task(
    handle: &tokio::runtime::Handle,
    state: Arc<SyncMutex<WatcherState>>,
    cache: Arc<TrackingCache>,
) -> JoinHandle<()> {
    let guard = WatcherTaskGuard(state);
    handle.spawn(async move {
        std::future::poll_fn(|cx| {
            let mut dead = Vec::new();
            {
                let mut st = guard.0.lock();
                if !st.alive {
                    return Poll::Ready(());
                }
                match &mut st.waker {
                    Some(existing) => existing.clone_from(cx.waker()),
                    None => st.waker = Some(cx.waker().clone()),
                }
                for idx in 0..st.slots.len() {
                    let failed = match st.slots[idx].conn.as_mut() {
                        Some(conn) => conn.poll_tracking_pushes(cx, &cache).is_ready(),
                        None => false,
                    };
                    if failed && let Some(conn) = st.slots[idx].conn.take() {
                        st.free.push(idx);
                        dead.push(conn);
                    }
                }
            }
            drop(dead);
            Poll::Pending
        })
        .await;
    })
}

struct ActiveWatcher {
    state: Weak<SyncMutex<WatcherState>>,
    task: JoinHandle<()>,
    runtime_id: tokio::runtime::Id,
}

impl ActiveWatcher {
    fn drain_and_detach(self) -> (JoinHandle<()>, Vec<RespConnection>) {
        let drained = if let Some(state) = self.state.upgrade() {
            let mut st = state.lock();
            st.alive = false;
            st.waker = None;
            st.drain_all()
        } else {
            Vec::new()
        };
        (self.task, drained)
    }

    fn stop(self) {
        let (task, drained) = self.drain_and_detach();
        task.abort();
        drop(drained);
    }
}

struct IdleWatcherInner {
    active: Option<ActiveWatcher>,
    closed: bool,
    #[cfg(test)]
    spawn_count: usize,
}

/// Persistent per-engine background watcher for idle RESP3 `CLIENT TRACKING` connections.
struct IdleTrackingWatcher {
    inner: SyncMutex<IdleWatcherInner>,
}

impl IdleTrackingWatcher {
    fn new() -> Self {
        Self {
            inner: SyncMutex::new(IdleWatcherInner {
                active: None,
                closed: false,
                #[cfg(test)]
                spawn_count: 0,
            }),
        }
    }

    fn park(
        &self,
        mut conn: RespConnection,
        cache: &Arc<TrackingCache>,
        handle: &tokio::runtime::Handle,
    ) -> Option<IdleWatcher> {
        let runtime_id = handle.id();
        loop {
            let (state, weak) = {
                let mut guard = self.inner.lock();
                if guard.closed {
                    return None;
                }
                if let Some(ref active) = guard.active
                    && active.runtime_id == runtime_id
                    && !active.task.is_finished()
                    && let Some(state) = active.state.upgrade()
                {
                    (state, Weak::clone(&active.state))
                } else {
                    let old = guard.active.take();
                    let mut initial = WatcherState::new();
                    let (slot_idx, generation) = initial.insert(conn);
                    let state = Arc::new(SyncMutex::new(initial));
                    let weak = Arc::downgrade(&state);
                    let task = spawn_idle_watcher_task(handle, state, Arc::clone(cache));
                    guard.active = Some(ActiveWatcher {
                        state: Weak::clone(&weak),
                        task,
                        runtime_id,
                    });
                    #[cfg(test)]
                    {
                        guard.spawn_count += 1;
                    }
                    drop(guard);
                    if let Some(prev) = old {
                        prev.stop();
                    }
                    return Some(IdleWatcher {
                        state: weak,
                        slot_idx,
                        generation,
                    });
                }
            };

            let outcome = {
                let mut st = state.lock();
                st.park_conn(conn, cache)
            };
            match outcome {
                ParkOutcome::Parked(slot_idx, generation) => {
                    return Some(IdleWatcher {
                        state: weak,
                        slot_idx,
                        generation,
                    });
                }
                ParkOutcome::ConnDead(dead) => {
                    drop(dead);
                    return None;
                }
                ParkOutcome::WatcherDead(returned) => {
                    conn = returned;
                    let old = {
                        let mut guard = self.inner.lock();
                        if guard
                            .active
                            .as_ref()
                            .is_some_and(|a| Weak::ptr_eq(&a.state, &weak))
                        {
                            guard.active.take()
                        } else {
                            None
                        }
                    };
                    if let Some(prev) = old {
                        prev.stop();
                    }
                }
            }
        }
    }

    fn shutdown(&self) {
        let (task, drained) = {
            let mut guard = self.inner.lock();
            guard.closed = true;
            let Some(active) = guard.active.take() else {
                return;
            };
            active.drain_and_detach()
        };
        task.abort();
        drop(drained);
    }

    #[cfg(test)]
    fn abort_handle(&self) -> Option<tokio::task::AbortHandle> {
        self.inner
            .lock()
            .active
            .as_ref()
            .map(|active| active.task.abort_handle())
    }

    #[cfg(test)]
    fn spawn_count(&self) -> usize {
        self.inner.lock().spawn_count
    }

    #[cfg(test)]
    fn has_registered_waker(&self) -> bool {
        let Some(state) = self
            .inner
            .lock()
            .active
            .as_ref()
            .and_then(|active| active.state.upgrade())
        else {
            return false;
        };
        state.lock().waker.is_some()
    }
}

enum PooledConn {
    Idle(RespConnection),
    TrackingWatched(IdleWatcher),
}

struct IdleWatcher {
    state: Weak<SyncMutex<WatcherState>>,
    slot_idx: usize,
    generation: u64,
}

impl IdleWatcher {
    fn take(&mut self) -> Option<RespConnection> {
        let weak = std::mem::take(&mut self.state);
        let state = weak.upgrade()?;
        let mut st = state.lock();
        st.take(self.slot_idx, self.generation)
    }

    fn is_alive(&self) -> bool {
        let Some(state) = self.state.upgrade() else {
            return false;
        };
        let st = state.lock();
        st.alive && st.contains(self.slot_idx, self.generation)
    }

    #[cfg(test)]
    fn buffered_bytes(&self) -> Option<usize> {
        let state = self.state.upgrade()?;
        let st = state.lock();
        st.get(self.slot_idx, self.generation)
            .map(RespConnection::buffered_bytes)
    }
}

impl Drop for IdleWatcher {
    fn drop(&mut self) {
        // Release the parked connection and its TrackingSession synchronously on
        // close, reconnect, or failover instead of waiting for the watcher task.
        drop(self.take());
    }
}

impl PooledConn {
    fn is_alive(&self) -> bool {
        match self {
            Self::Idle(_) => true,
            Self::TrackingWatched(watcher) => watcher.is_alive(),
        }
    }

    fn reclaim(self) -> Option<RespConnection> {
        match self {
            Self::Idle(conn) => Some(conn),
            Self::TrackingWatched(mut watcher) => watcher.take(),
        }
    }
}

impl std::ops::Deref for CheckedOutConnection {
    type Target = RespConnection;

    fn deref(&self) -> &Self::Target {
        &self.conn
    }
}

impl std::ops::DerefMut for CheckedOutConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.conn
    }
}

struct Resp2RedirectHandle {
    client_id: u64,
    generation: u64,
    alive: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum PubSubSubKind {
    Channel,
    Pattern,
    ShardChannel,
}

impl PubSubSubKind {
    const fn sub_cmd_verb(self) -> &'static str {
        match self {
            Self::Channel => "SUBSCRIBE",
            Self::Pattern => "PSUBSCRIBE",
            Self::ShardChannel => "SSUBSCRIBE",
        }
    }

    const fn unsub_cmd_verb(self) -> &'static str {
        match self {
            Self::Channel => "UNSUBSCRIBE",
            Self::Pattern => "PUNSUBSCRIBE",
            Self::ShardChannel => "SUNSUBSCRIBE",
        }
    }

    const fn sub_ack_verb(self) -> &'static str {
        match self {
            Self::Channel => "subscribe",
            Self::Pattern => "psubscribe",
            Self::ShardChannel => "ssubscribe",
        }
    }

    const fn unsub_ack_verb(self) -> &'static str {
        match self {
            Self::Channel => "unsubscribe",
            Self::Pattern => "punsubscribe",
            Self::ShardChannel => "sunsubscribe",
        }
    }
}

pub(crate) struct SharedListenerSink {
    pub(crate) messages: Arc<SyncMutex<VecDeque<RespPubSubMessage>>>,
    pub(crate) msg_notify: Arc<Notify>,
    pub(crate) close_notify: Arc<Notify>,
    pub(crate) closed: Arc<AtomicBool>,
}

impl SharedListenerSink {
    fn mark_closed(&self) {
        self.closed.store(true, Ordering::Release);
        self.close_notify.notify_waiters();
        self.msg_notify.notify_waiters();
    }
}

enum PendingMuxOp {
    Single(oneshot::Sender<Result<RespValue, RespError>>),
    Batch {
        remaining: usize,
        replies: Vec<RespValue>,
        tx: oneshot::Sender<Result<Vec<RespValue>, RespError>>,
    },
    SubControl {
        id: u64,
        acks: VecDeque<PendingSubAck>,
    },
}

struct PendingSubAck {
    verb: &'static str,
    item: String,
    tx: oneshot::Sender<Result<(), RespError>>,
}

struct MuxWriteSession {
    writer: WriteHalf<RespStream>,
    generation: u64,
    tracking_negotiated: bool,
}

struct MuxWriteGuard<'a> {
    mux: &'a SharedResp3PubSubMux,
    wguard: tokio::sync::MutexGuard<'a, Option<MuxWriteSession>>,
    armed: bool,
    reason: &'static str,
    rollback: Option<(u64, Vec<(PubSubSubKind, String)>)>,
}

impl<'a> MuxWriteGuard<'a> {
    fn new(
        mux: &'a SharedResp3PubSubMux,
        wguard: tokio::sync::MutexGuard<'a, Option<MuxWriteSession>>,
        reason: &'static str,
        rollback: Option<(u64, Vec<(PubSubSubKind, String)>)>,
    ) -> Self {
        Self {
            mux,
            wguard,
            armed: true,
            reason,
            rollback,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn disarm_and_take_rollback(&mut self) -> Option<(u64, Vec<(PubSubSubKind, String)>)> {
        self.armed = false;
        self.rollback.take()
    }

    fn rollback_and_disarm(&mut self) {
        self.armed = false;
        if let Some((listener_id, added)) = self.rollback.take() {
            self.mux.rollback_listener_subs(listener_id, &added);
        }
    }
}

impl Drop for MuxWriteGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            if let Some((listener_id, added)) = self.rollback.take() {
                self.mux.rollback_listener_subs(listener_id, &added);
            }
            self.mux
                .reset_connection_locked(&mut self.wguard, self.reason);
        }
    }
}

/// Evicts the local L1 tracking cache if a dispatched write future is dropped before
/// its caller executes post-reply invalidation (needed because `NOLOOP` suppresses
/// server-sent invalidations for this client's own writes).
struct CacheEvictOnDrop<'a> {
    cache: Option<&'a TrackingCache>,
}

impl<'a> CacheEvictOnDrop<'a> {
    fn new(cache: Option<&'a TrackingCache>) -> Self {
        Self { cache }
    }

    fn disarm(&mut self) {
        self.cache = None;
    }
}

impl Drop for CacheEvictOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(cache) = self.cache.take() {
            cache.evict_local_all();
        }
    }
}

struct SubAckWaitGuard<'a> {
    mux: &'a SharedResp3PubSubMux,
    op_id: u64,
    conn_gen: u64,
    rollback: Option<(u64, Vec<(PubSubSubKind, String)>)>,
    armed: bool,
    reason: &'static str,
}

impl<'a> SubAckWaitGuard<'a> {
    fn new(
        mux: &'a SharedResp3PubSubMux,
        op_id: u64,
        conn_gen: u64,
        rollback: Option<(u64, Vec<(PubSubSubKind, String)>)>,
        reason: &'static str,
    ) -> Self {
        Self {
            mux,
            op_id,
            conn_gen,
            rollback,
            armed: true,
            reason,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn rollback_now(&mut self) {
        if let Some((listener_id, added)) = self.rollback.take() {
            self.mux.rollback_listener_subs(listener_id, &added);
        }
    }

    fn rollback_and_disarm(&mut self) {
        self.armed = false;
        self.rollback_now();
    }
}

impl Drop for SubAckWaitGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.rollback_now();
            self.mux.remove_pending_sub_op(self.op_id, self.conn_gen);
            self.mux
                .reset_connection_if_generation(self.conn_gen, self.reason);
        }
    }
}

struct MuxSharedState {
    generation: u64,
    next_op_id: u64,
    pending_ops: VecDeque<PendingMuxOp>,
    sinks: HashMap<u64, Arc<SharedListenerSink>>,
    subscriptions: HashMap<(PubSubSubKind, String), Vec<u64>>,
    active_server_subs: HashSet<(PubSubSubKind, String)>,
    next_listener_id: u64,
    reader_abort: Option<tokio::task::AbortHandle>,
    runtime_handle: Option<tokio::runtime::Handle>,
    closed: bool,
}

impl MuxSharedState {
    fn new() -> Self {
        Self {
            generation: 0,
            next_op_id: 1,
            pending_ops: VecDeque::new(),
            sinks: HashMap::new(),
            subscriptions: HashMap::new(),
            active_server_subs: HashSet::new(),
            next_listener_id: 1,
            reader_abort: None,
            runtime_handle: None,
            closed: false,
        }
    }
}

/// Multiplexer sharing one RESP3 socket between `RespEngine` commands and `RespListenerCore` pub/sub listeners.
pub struct SharedResp3PubSubMux {
    write_lock: Arc<Mutex<Option<MuxWriteSession>>>,
    sub_control_lock: Mutex<()>,
    has_active: Arc<AtomicBool>,
    state: Arc<SyncMutex<MuxSharedState>>,
    tracking_cache: Option<Arc<TrackingCache>>,
}

impl SharedResp3PubSubMux {
    fn new(tracking_cache: Option<Arc<TrackingCache>>) -> Arc<Self> {
        Arc::new(Self {
            write_lock: Arc::new(Mutex::new(None)),
            sub_control_lock: Mutex::new(()),
            has_active: Arc::new(AtomicBool::new(false)),
            state: Arc::new(SyncMutex::new(MuxSharedState::new())),
            tracking_cache,
        })
    }

    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.has_active.load(Ordering::Acquire)
    }

    pub(crate) fn register_listener(&self, sink: Arc<SharedListenerSink>) -> u64 {
        let mut st = self.state.lock();
        let id = st.next_listener_id;
        st.next_listener_id = st.next_listener_id.saturating_add(1);
        if st.closed {
            sink.mark_closed();
        } else {
            st.sinks.insert(id, sink);
        }
        id
    }

    pub(crate) fn unregister_listener_sync(self: &Arc<Self>, listener_id: u64) {
        let _ = self.unregister_listener_detached(listener_id, Duration::from_secs(2));
    }

    pub(crate) async fn unregister_listener(
        self: &Arc<Self>,
        engine: &RespEngine,
        listener_id: u64,
    ) {
        let timeout = engine.config.command_timeout;
        if let Some(jh) = self.unregister_listener_detached(listener_id, timeout) {
            let _ = jh.await;
        }
    }

    fn unregister_listener_detached(
        self: &Arc<Self>,
        listener_id: u64,
        timeout: Duration,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let handle_opt = {
            let mut st = self.state.lock();
            st.sinks.remove(&listener_id);
            st.subscriptions.retain(|_, ids| {
                ids.retain(|&id| id != listener_id);
                !ids.is_empty()
            });
            let orphaned = st
                .active_server_subs
                .iter()
                .any(|key| st.subscriptions.get(key).is_none_or(Vec::is_empty));
            if orphaned && !st.closed && self.has_active.load(Ordering::Acquire) {
                tokio::runtime::Handle::try_current()
                    .ok()
                    .or_else(|| st.runtime_handle.clone())
            } else {
                None
            }
        };
        handle_opt.map(|handle| {
            let mux = Arc::clone(self);
            handle.spawn(async move {
                mux.cleanup_orphaned_subs(timeout).await;
            })
        })
    }

    async fn cleanup_orphaned_subs(&self, timeout: Duration) {
        let _sub_guard = self.sub_control_lock.lock().await;
        let to_unsub = {
            let st = self.state.lock();
            if st.closed {
                return;
            }
            collect_orphaned_subs(&st)
        };
        if !to_unsub.is_empty() {
            let _ = self.send_orphaned_unsubscribes(to_unsub, timeout).await;
        }
    }

    async fn send_orphaned_unsubscribes(
        &self,
        grouped: Vec<(PubSubSubKind, Vec<String>)>,
        timeout: Duration,
    ) -> Result<(), RespError> {
        for (kind, items) in grouped {
            if items.is_empty() {
                continue;
            }
            self.send_unsub_batch(kind, &items, timeout).await?;
        }
        Ok(())
    }

    pub(crate) async fn ensure_connected(&self, engine: &RespEngine) -> Result<(), RespError> {
        engine.ensure_open()?;
        let mut wguard = self.write_lock.lock().await;
        self.ensure_connected_locked(engine, &mut wguard).await
    }

    async fn ensure_connected_locked(
        &self,
        engine: &RespEngine,
        wguard: &mut Option<MuxWriteSession>,
    ) -> Result<(), RespError> {
        engine.ensure_open()?;
        if let Some(ref sess) = *wguard {
            let st = self.state.lock();
            if !st.closed
                && st.generation == sess.generation
                && self.has_active.load(Ordering::Acquire)
            {
                return Ok(());
            }
        }
        *wguard = None;
        self.has_active.store(false, Ordering::Release);

        let effective_cfg = engine.effective_config();
        let popped = engine.pop_pooled_connection("standalone").await;
        let mut conn = if let Some(c) = popped {
            c
        } else {
            let target = engine.resolve_standalone_target().await?;
            let after_resolve = engine.pop_pooled_connection("standalone").await;
            if let Some(c) = after_resolve {
                c
            } else {
                RespConnection::establish(
                    &target,
                    &effective_cfg,
                    false,
                    true,
                    engine.tracking_cache.clone(),
                )
                .await?
            }
        };

        if !conn.resp3_negotiated {
            return Err(RespError::operational(
                "Server rejected HELLO 3; shared_pubsub_socket requires RESP3",
                false,
            ));
        }
        let tracking_negotiated = conn.tracking_negotiated;
        if tracking_negotiated {
            engine.tracking_active.store(true, Ordering::Release);
        }

        let session = conn.tracking_session.take();
        let (reader, writer, initial_buf) = conn.into_split();
        let generation = {
            let mut st = self.state.lock();
            if st.closed || engine.is_closed() {
                return Err(RespError::interface("RESP client is closed"));
            }
            if let Some(prev) = st.reader_abort.take() {
                prev.abort();
            }
            st.generation = st.generation.saturating_add(1);
            let generation = st.generation;
            st.active_server_subs.clear();
            st.runtime_handle = tokio::runtime::Handle::try_current().ok();
            let state_clone = Arc::clone(&self.state);
            let active_clone = Arc::clone(&self.has_active);
            let tracking = engine.tracking_cache.clone();
            let jh = tokio::spawn(async move {
                let _session = session;
                run_mux_reader(
                    reader,
                    initial_buf,
                    generation,
                    state_clone,
                    active_clone,
                    tracking,
                )
                .await;
            });
            st.reader_abort = Some(jh.abort_handle());
            generation
        };
        self.has_active.store(true, Ordering::Release);
        *wguard = Some(MuxWriteSession {
            writer,
            generation,
            tracking_negotiated,
        });
        Ok(())
    }

    fn reset_connection_locked(&self, wguard: &mut Option<MuxWriteSession>, reason: &str) {
        *wguard = None;
        self.has_active.store(false, Ordering::Release);
        let (ops, sinks_to_close) = {
            let mut st = self.state.lock();
            if let Some(abort) = st.reader_abort.take() {
                abort.abort();
            }
            st.generation = st.generation.saturating_add(1);
            st.active_server_subs.clear();
            let ops: Vec<_> = st.pending_ops.drain(..).collect();
            let sinks_to_close = drain_active_subscription_sinks(&mut st);
            (ops, sinks_to_close)
        };
        fail_pending_ops(ops, reason);
        for sink in sinks_to_close {
            sink.mark_closed();
        }
        if let Some(ref cache) = self.tracking_cache {
            cache.invalidate_key(None);
        }
    }

    fn remove_pending_sub_op(&self, op_id: u64, target_gen: u64) {
        let mut st = self.state.lock();
        if st.generation != target_gen {
            return;
        }
        if let Some(pos) = st
            .pending_ops
            .iter()
            .position(|op| matches!(op, PendingMuxOp::SubControl { id, .. } if *id == op_id))
        {
            st.pending_ops.remove(pos);
        }
    }

    fn reset_connection_if_generation(&self, target_gen: u64, reason: &str) {
        let (ops, sinks_to_close, runtime_handle) = {
            let mut st = self.state.lock();
            if st.generation != target_gen {
                return;
            }
            self.has_active.store(false, Ordering::Release);
            if let Some(abort) = st.reader_abort.take() {
                abort.abort();
            }
            st.generation = st.generation.saturating_add(1);
            st.active_server_subs.clear();
            let ops: Vec<_> = st.pending_ops.drain(..).collect();
            let sinks_to_close = drain_active_subscription_sinks(&mut st);
            let handle = tokio::runtime::Handle::try_current()
                .ok()
                .or_else(|| st.runtime_handle.clone());
            (ops, sinks_to_close, handle)
        };
        fail_pending_ops(ops, reason);
        for sink in sinks_to_close {
            sink.mark_closed();
        }
        if let Ok(mut wguard) = self.write_lock.try_lock() {
            if wguard.as_ref().is_some_and(|s| s.generation == target_gen) {
                *wguard = None;
            }
        } else if let Some(handle) = runtime_handle {
            let write_lock = Arc::clone(&self.write_lock);
            handle.spawn(async move {
                let mut wguard = write_lock.lock().await;
                if wguard.as_ref().is_some_and(|s| s.generation == target_gen) {
                    *wguard = None;
                }
            });
        }
    }

    async fn reset_connection_for_generation(&self, target_gen: u64, reason: &str) {
        let mut wguard = self.write_lock.lock().await;
        let same_gen = {
            let st = self.state.lock();
            st.generation == target_gen
        };
        if !same_gen {
            return;
        }
        let sess_opt = wguard.take();
        self.reset_connection_locked(&mut wguard, reason);
        drop(wguard);
        if let Some(mut sess) = sess_opt {
            let _ = sess.writer.shutdown().await;
        }
    }

    pub(crate) async fn reset_connection(&self) {
        let mut wguard = self.write_lock.lock().await;
        let sess_opt = wguard.take();
        self.reset_connection_locked(&mut wguard, "RESP shared mux connection reset");
        drop(wguard);
        if let Some(mut sess) = sess_opt {
            let _ = sess.writer.shutdown().await;
        }
    }

    pub(crate) async fn close(&self) {
        let mut wguard = self.write_lock.lock().await;
        let sess_opt = wguard.take();
        self.has_active.store(false, Ordering::Release);
        let (ops, sinks) = {
            let mut st = self.state.lock();
            st.closed = true;
            if let Some(abort) = st.reader_abort.take() {
                abort.abort();
            }
            st.generation = st.generation.saturating_add(1);
            st.active_server_subs.clear();
            st.subscriptions.clear();
            let ops: Vec<_> = st.pending_ops.drain(..).collect();
            let sinks: Vec<_> = st.sinks.drain().map(|(_, s)| s).collect();
            (ops, sinks)
        };
        drop(wguard);
        fail_pending_ops(ops, "RESP client is closed");
        for sink in sinks {
            sink.mark_closed();
        }
        if let Some(mut sess) = sess_opt {
            let _ = sess.writer.shutdown().await;
        }
    }

    pub(crate) fn close_sync(self: &Arc<Self>) {
        self.has_active.store(false, Ordering::Release);
        let (ops, sinks, runtime_handle) = {
            let mut st = self.state.lock();
            st.closed = true;
            if let Some(abort) = st.reader_abort.take() {
                abort.abort();
            }
            st.generation = st.generation.saturating_add(1);
            st.active_server_subs.clear();
            st.subscriptions.clear();
            let ops: Vec<_> = st.pending_ops.drain(..).collect();
            let sinks: Vec<_> = st.sinks.drain().map(|(_, s)| s).collect();
            let handle = tokio::runtime::Handle::try_current()
                .ok()
                .or_else(|| st.runtime_handle.clone());
            (ops, sinks, handle)
        };
        fail_pending_ops(ops, "RESP client is closed");
        for sink in sinks {
            sink.mark_closed();
        }
        if let Ok(mut wguard) = self.write_lock.try_lock() {
            *wguard = None;
        } else if let Some(handle) = runtime_handle {
            let write_lock = Arc::clone(&self.write_lock);
            handle.spawn(async move {
                let mut wguard = write_lock.lock().await;
                *wguard = None;
            });
        }
    }

    pub(crate) async fn execute_single(
        &self,
        engine: &RespEngine,
        args: &[Vec<u8>],
    ) -> Result<(RespValue, bool), RespError> {
        let mut buf = BytesMut::new();
        encode_owned_command(&mut buf, args);
        let bytes = buf.freeze();
        let write_timeout = engine.config.command_timeout;
        let (tx, rx) = oneshot::channel();
        let session_tracked;
        let mut evict_guard = CacheEvictOnDrop::new(None);

        {
            let mut wguard = self.write_lock.lock().await;
            self.ensure_connected_locked(engine, &mut wguard).await?;
            let (session_gen, tracked) = wguard
                .as_ref()
                .map_or((0, false), |s| (s.generation, s.tracking_negotiated));
            session_tracked = tracked;
            {
                let mut st = self.state.lock();
                if st.closed {
                    return Err(RespError::interface("RESP client is closed"));
                }
                if st.generation != session_gen || !self.has_active.load(Ordering::Acquire) {
                    drop(st);
                    *wguard = None;
                    self.has_active.store(false, Ordering::Release);
                    return Err(RespError::connection("RESP shared mux connection reset"));
                }
                st.pending_ops.push_back(PendingMuxOp::Single(tx));
            }
            let mut write_guard =
                MuxWriteGuard::new(self, wguard, "RESP shared mux write cancelled", None);
            let session = write_guard
                .wguard
                .as_mut()
                .ok_or_else(|| RespError::connection("Shared RESP3 mux connection unavailable"))?;
            let write_res = tokio::time::timeout(write_timeout, async {
                session.writer.write_all(&bytes).await?;
                session.writer.flush().await
            })
            .await;
            match write_res {
                Ok(Ok(())) => {
                    write_guard.disarm();
                    if session_tracked && command_may_invalidate_cache(args) {
                        evict_guard = CacheEvictOnDrop::new(engine.tracking_cache.as_deref());
                    }
                }
                Ok(Err(e)) => {
                    let err = RespError::from(e);
                    write_guard.disarm();
                    self.reset_connection_locked(&mut write_guard.wguard, &err.message);
                    return Err(err);
                }
                Err(_) => {
                    let msg = format!(
                        "RESP write timed out after {} ms",
                        write_timeout.as_millis()
                    );
                    write_guard.disarm();
                    self.reset_connection_locked(&mut write_guard.wguard, &msg);
                    return Err(RespError::connection(msg));
                }
            }
        }

        let read_timeout = command_read_timeout(engine.config.command_timeout, args);
        let reply = match read_timeout {
            Some(dur) => tokio::time::timeout(dur, rx)
                .await
                .map_err(|_| {
                    RespError::connection(format!(
                        "Timed out waiting for RESP response after {} ms",
                        dur.as_millis()
                    ))
                })?
                .map_err(|_| RespError::connection("RESP shared mux connection closed"))??,
            None => rx
                .await
                .map_err(|_| RespError::connection("RESP shared mux connection closed"))??,
        };
        evict_guard.disarm();
        reply.into_result().map(|val| (val, session_tracked))
    }

    pub(crate) async fn execute_batch(
        &self,
        engine: &RespEngine,
        cmds: &[Vec<Vec<u8>>],
    ) -> Result<Vec<RespValue>, RespError> {
        if cmds.is_empty() {
            return Ok(Vec::new());
        }
        let mut buf = BytesMut::new();
        for cmd in cmds {
            encode_owned_command(&mut buf, cmd);
        }
        let payload = buf.freeze();
        let write_timeout = engine.config.command_timeout;
        let (tx, rx) = oneshot::channel();
        let mut evict_guard = CacheEvictOnDrop::new(None);

        {
            let mut wguard = self.write_lock.lock().await;
            self.ensure_connected_locked(engine, &mut wguard).await?;
            let (session_gen, session_tracked) = wguard
                .as_ref()
                .map_or((0, false), |s| (s.generation, s.tracking_negotiated));
            {
                let mut st = self.state.lock();
                if st.closed {
                    return Err(RespError::interface("RESP client is closed"));
                }
                if st.generation != session_gen || !self.has_active.load(Ordering::Acquire) {
                    drop(st);
                    *wguard = None;
                    self.has_active.store(false, Ordering::Release);
                    return Err(RespError::connection("RESP shared mux connection reset"));
                }
                st.pending_ops.push_back(PendingMuxOp::Batch {
                    remaining: cmds.len(),
                    replies: Vec::with_capacity(cmds.len()),
                    tx,
                });
            }
            let mut write_guard =
                MuxWriteGuard::new(self, wguard, "RESP shared mux batch write cancelled", None);
            let session = write_guard
                .wguard
                .as_mut()
                .ok_or_else(|| RespError::connection("Shared RESP3 mux connection unavailable"))?;
            let write_res = tokio::time::timeout(write_timeout, async {
                session.writer.write_all(&payload).await?;
                session.writer.flush().await
            })
            .await;
            match write_res {
                Ok(Ok(())) => {
                    write_guard.disarm();
                    if session_tracked && cmds.iter().any(|cmd| command_may_invalidate_cache(cmd)) {
                        evict_guard = CacheEvictOnDrop::new(engine.tracking_cache.as_deref());
                    }
                }
                Ok(Err(e)) => {
                    let err = RespError::from(e);
                    write_guard.disarm();
                    self.reset_connection_locked(&mut write_guard.wguard, &err.message);
                    return Err(err);
                }
                Err(_) => {
                    let msg = format!(
                        "RESP batch write timed out after {} ms",
                        write_timeout.as_millis()
                    );
                    write_guard.disarm();
                    self.reset_connection_locked(&mut write_guard.wguard, &msg);
                    return Err(RespError::connection(msg));
                }
            }
        }

        let read_timeout = batch_read_timeout(engine.config.command_timeout, cmds);
        let replies = match read_timeout {
            Some(dur) => tokio::time::timeout(dur, rx)
                .await
                .map_err(|_| {
                    RespError::connection(format!(
                        "Timed out waiting for RESP response after {} ms",
                        dur.as_millis()
                    ))
                })?
                .map_err(|_| RespError::connection("RESP shared mux connection closed"))??,
            None => rx
                .await
                .map_err(|_| RespError::connection("RESP shared mux connection closed"))??,
        };
        evict_guard.disarm();
        Ok(replies)
    }

    pub(crate) async fn subscribe_listener(
        &self,
        engine: &RespEngine,
        listener_id: u64,
        kind: PubSubSubKind,
        items: &[String],
    ) -> Result<(), RespError> {
        if items.is_empty() {
            return Ok(());
        }
        let _sub_guard = self.sub_control_lock.lock().await;
        let timeout = engine.config.command_timeout;

        let (to_send, rxs, conn_gen, op_id, mut ack_guard) = {
            let mut wguard = self.write_lock.lock().await;
            self.ensure_connected_locked(engine, &mut wguard).await?;
            let conn_gen = wguard.as_ref().map_or(0, |s| s.generation);

            let mut to_send = Vec::new();
            let mut rxs = Vec::new();
            let mut newly_added = Vec::new();

            let op_id = {
                let mut st = self.state.lock();
                if st.closed {
                    return Err(RespError::interface("RESP client is closed"));
                }
                if st.generation != conn_gen || !self.has_active.load(Ordering::Acquire) {
                    drop(st);
                    *wguard = None;
                    self.has_active.store(false, Ordering::Release);
                    return Err(RespError::connection("RESP shared mux connection reset"));
                }
                if st
                    .sinks
                    .get(&listener_id)
                    .is_none_or(|s| s.closed.load(Ordering::Acquire))
                {
                    return Err(RespError::interface("RESP listener is closed"));
                }

                let mut seen_send = HashSet::new();
                let mut acks = VecDeque::new();
                for item in items {
                    let key = (kind, item.clone());
                    let entry = st.subscriptions.entry(key.clone()).or_default();
                    if !entry.contains(&listener_id) {
                        entry.push(listener_id);
                        newly_added.push(key.clone());
                    }
                    if !st.active_server_subs.contains(&key) && seen_send.insert(item.clone()) {
                        let (tx, rx) = oneshot::channel();
                        acks.push_back(PendingSubAck {
                            verb: kind.sub_ack_verb(),
                            item: item.clone(),
                            tx,
                        });
                        to_send.push(item.clone());
                        rxs.push(rx);
                    }
                }
                if acks.is_empty() {
                    0
                } else {
                    let id = st.next_op_id;
                    st.next_op_id = st.next_op_id.saturating_add(1);
                    st.pending_ops
                        .push_back(PendingMuxOp::SubControl { id, acks });
                    id
                }
            };

            if to_send.is_empty() {
                return Ok(());
            }

            let mut write_guard = MuxWriteGuard::new(
                self,
                wguard,
                "RESP shared mux subscribe write cancelled",
                Some((listener_id, newly_added)),
            );

            let mut cmd = Vec::with_capacity(1 + to_send.len());
            cmd.push(kind.sub_cmd_verb().as_bytes().to_vec());
            for item in &to_send {
                cmd.push(item.as_bytes().to_vec());
            }
            let mut buf = BytesMut::new();
            encode_owned_command(&mut buf, &cmd);
            let payload = buf.freeze();

            let session = write_guard
                .wguard
                .as_mut()
                .ok_or_else(|| RespError::connection("Shared RESP3 mux connection unavailable"))?;
            let write_res = tokio::time::timeout(timeout, async {
                session.writer.write_all(&payload).await?;
                session.writer.flush().await
            })
            .await;
            match write_res {
                Ok(Ok(())) => {
                    let rollback = write_guard.disarm_and_take_rollback();
                    let ack_guard = SubAckWaitGuard::new(
                        self,
                        op_id,
                        conn_gen,
                        rollback,
                        "RESP shared mux subscribe ack cancelled",
                    );
                    drop(write_guard);
                    (to_send, rxs, conn_gen, op_id, ack_guard)
                }
                Ok(Err(e)) => {
                    let err = RespError::from(e);
                    write_guard.rollback_and_disarm();
                    self.reset_connection_locked(&mut write_guard.wguard, &err.message);
                    return Err(err);
                }
                Err(_) => {
                    write_guard.rollback_and_disarm();
                    self.reset_connection_locked(
                        &mut write_guard.wguard,
                        "Timed out sending subscription command",
                    );
                    return Err(RespError::connection(
                        "Timed out sending subscription command",
                    ));
                }
            }
        };

        let deadline = tokio::time::Instant::now() + timeout;
        for rx in rxs {
            match tokio::time::timeout_at(deadline, rx).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => {
                    ack_guard.rollback_and_disarm();
                    return Err(e);
                }
                Ok(Err(_)) => {
                    ack_guard.rollback_and_disarm();
                    return Err(RespError::connection("RESP shared mux connection closed"));
                }
                Err(_) => {
                    ack_guard.rollback_now();
                    self.remove_pending_sub_op(op_id, conn_gen);
                    self.reset_connection_for_generation(
                        conn_gen,
                        "Timed out waiting for subscription acknowledgement",
                    )
                    .await;
                    ack_guard.disarm();
                    return Err(RespError::connection(
                        "Timed out waiting for subscription acknowledgement",
                    ));
                }
            }
        }

        ack_guard.disarm();
        let mut st = self.state.lock();
        if st.generation == conn_gen {
            for item in to_send {
                st.active_server_subs.insert((kind, item));
            }
        }
        Ok(())
    }

    fn rollback_listener_subs(&self, listener_id: u64, added: &[(PubSubSubKind, String)]) {
        if added.is_empty() {
            return;
        }
        let mut st = self.state.lock();
        for key in added {
            if let Some(ids) = st.subscriptions.get_mut(key) {
                ids.retain(|&id| id != listener_id);
                if ids.is_empty() {
                    st.subscriptions.remove(key);
                }
            }
        }
    }

    pub(crate) async fn unsubscribe_listener(
        &self,
        engine: &RespEngine,
        listener_id: u64,
        kind: PubSubSubKind,
        items: &[String],
    ) -> Result<(), RespError> {
        let _sub_guard = self.sub_control_lock.lock().await;
        let to_unsub = {
            let mut st = self.state.lock();
            let targets: Vec<String> = if items.is_empty() {
                st.subscriptions
                    .iter()
                    .filter(|((k, _), ids)| *k == kind && ids.contains(&listener_id))
                    .map(|((_, name), _)| name.clone())
                    .collect()
            } else {
                items.to_vec()
            };
            let mut orphan_items = Vec::new();
            let mut seen = HashSet::new();
            for name in targets {
                let key = (kind, name.clone());
                if let Some(ids) = st.subscriptions.get_mut(&key) {
                    ids.retain(|&id| id != listener_id);
                    if ids.is_empty() {
                        st.subscriptions.remove(&key);
                        if st.active_server_subs.contains(&key) && seen.insert(name.clone()) {
                            orphan_items.push(name);
                        }
                    }
                }
            }
            orphan_items
        };

        if to_unsub.is_empty() {
            return Ok(());
        }

        self.send_unsub_batch(kind, &to_unsub, engine.config.command_timeout)
            .await
    }

    async fn send_unsub_batch(
        &self,
        kind: PubSubSubKind,
        items: &[String],
        timeout: Duration,
    ) -> Result<(), RespError> {
        let (rxs, conn_gen, op_id, mut ack_guard) = {
            let mut wguard = self.write_lock.lock().await;
            let Some(conn_gen) = wguard.as_ref().map(|s| s.generation) else {
                let mut st = self.state.lock();
                for item in items {
                    st.active_server_subs.remove(&(kind, item.clone()));
                }
                return Ok(());
            };
            let mut rxs = Vec::with_capacity(items.len());
            let op_id = {
                let mut st = self.state.lock();
                if st.closed
                    || st.generation != conn_gen
                    || !self.has_active.load(Ordering::Acquire)
                {
                    for item in items {
                        st.active_server_subs.remove(&(kind, item.clone()));
                    }
                    drop(st);
                    *wguard = None;
                    self.has_active.store(false, Ordering::Release);
                    return Ok(());
                }
                let mut acks = VecDeque::with_capacity(items.len());
                for item in items {
                    let (tx, rx) = oneshot::channel();
                    acks.push_back(PendingSubAck {
                        verb: kind.unsub_ack_verb(),
                        item: item.clone(),
                        tx,
                    });
                    rxs.push(rx);
                }
                let id = st.next_op_id;
                st.next_op_id = st.next_op_id.saturating_add(1);
                st.pending_ops
                    .push_back(PendingMuxOp::SubControl { id, acks });
                id
            };

            let mut write_guard = MuxWriteGuard::new(
                self,
                wguard,
                "RESP shared mux unsubscribe write cancelled",
                None,
            );

            let mut cmd = Vec::with_capacity(1 + items.len());
            cmd.push(kind.unsub_cmd_verb().as_bytes().to_vec());
            for item in items {
                cmd.push(item.as_bytes().to_vec());
            }
            let mut buf = BytesMut::new();
            encode_owned_command(&mut buf, &cmd);
            let payload = buf.freeze();

            let session = write_guard
                .wguard
                .as_mut()
                .ok_or_else(|| RespError::connection("Shared RESP3 mux connection unavailable"))?;
            let write_res = tokio::time::timeout(timeout, async {
                session.writer.write_all(&payload).await?;
                session.writer.flush().await
            })
            .await;
            match write_res {
                Ok(Ok(())) => {
                    write_guard.disarm();
                }
                Ok(Err(e)) => {
                    let err = RespError::from(e);
                    write_guard.disarm();
                    self.reset_connection_locked(&mut write_guard.wguard, &err.message);
                    return Err(err);
                }
                Err(_) => {
                    write_guard.disarm();
                    self.reset_connection_locked(
                        &mut write_guard.wguard,
                        "Timed out sending unsubscribe command",
                    );
                    return Err(RespError::connection(
                        "Timed out sending unsubscribe command",
                    ));
                }
            }
            let ack_guard = SubAckWaitGuard::new(
                self,
                op_id,
                conn_gen,
                None,
                "RESP shared mux unsubscribe ack cancelled",
            );
            drop(write_guard);
            (rxs, conn_gen, op_id, ack_guard)
        };

        let deadline = tokio::time::Instant::now() + timeout;
        for rx in rxs {
            match tokio::time::timeout_at(deadline, rx).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => {
                    ack_guard.disarm();
                    let mut st = self.state.lock();
                    if st.generation == conn_gen {
                        for item in items {
                            st.active_server_subs.remove(&(kind, item.clone()));
                        }
                    }
                    return Err(e);
                }
                Ok(Err(_)) => {
                    ack_guard.disarm();
                    let mut st = self.state.lock();
                    if st.generation == conn_gen {
                        for item in items {
                            st.active_server_subs.remove(&(kind, item.clone()));
                        }
                    }
                    return Ok(());
                }
                Err(_) => {
                    self.remove_pending_sub_op(op_id, conn_gen);
                    self.reset_connection_for_generation(
                        conn_gen,
                        "Timed out waiting for unsubscribe acknowledgement",
                    )
                    .await;
                    ack_guard.disarm();
                    return Err(RespError::connection(
                        "Timed out waiting for unsubscribe acknowledgement",
                    ));
                }
            }
        }
        ack_guard.disarm();
        let mut st = self.state.lock();
        if st.generation == conn_gen {
            for item in items {
                st.active_server_subs.remove(&(kind, item.clone()));
            }
        }
        Ok(())
    }
}

fn collect_orphaned_subs(st: &MuxSharedState) -> Vec<(PubSubSubKind, Vec<String>)> {
    let mut chan = Vec::new();
    let mut pat = Vec::new();
    let mut shard = Vec::new();
    for (kind, name) in &st.active_server_subs {
        if st
            .subscriptions
            .get(&(*kind, name.clone()))
            .is_none_or(Vec::is_empty)
        {
            match kind {
                PubSubSubKind::Channel => chan.push(name.clone()),
                PubSubSubKind::Pattern => pat.push(name.clone()),
                PubSubSubKind::ShardChannel => shard.push(name.clone()),
            }
        }
    }
    let mut out = Vec::new();
    if !chan.is_empty() {
        out.push((PubSubSubKind::Channel, chan));
    }
    if !pat.is_empty() {
        out.push((PubSubSubKind::Pattern, pat));
    }
    if !shard.is_empty() {
        out.push((PubSubSubKind::ShardChannel, shard));
    }
    out
}

fn drain_active_subscription_sinks(st: &mut MuxSharedState) -> Vec<Arc<SharedListenerSink>> {
    let active_listener_ids: HashSet<u64> = st
        .subscriptions
        .values()
        .flat_map(|ids| ids.iter().copied())
        .collect();
    st.subscriptions.clear();
    let mut sinks_to_close = Vec::with_capacity(active_listener_ids.len());
    for id in active_listener_ids {
        if let Some(sink) = st.sinks.remove(&id) {
            sinks_to_close.push(sink);
        }
    }
    sinks_to_close
}

fn fail_pending_ops(ops: Vec<PendingMuxOp>, reason: &str) {
    for op in ops {
        match op {
            PendingMuxOp::Single(tx) => {
                let _ = tx.send(Err(RespError::connection(reason)));
            }
            PendingMuxOp::Batch { tx, .. } => {
                let _ = tx.send(Err(RespError::connection(reason)));
            }
            PendingMuxOp::SubControl { acks, .. } => {
                for ack in acks {
                    let _ = ack.tx.send(Err(RespError::connection(reason)));
                }
            }
        }
    }
}

async fn run_mux_reader(
    mut reader: ReadHalf<RespStream>,
    mut read_buf: BytesMut,
    generation: u64,
    state: Arc<SyncMutex<MuxSharedState>>,
    has_active: Arc<AtomicBool>,
    tracking_cache: Option<Arc<TrackingCache>>,
) {
    let mut scratch = [0u8; 8192];
    let mut deferred: Vec<RespValue> = Vec::new();
    loop {
        let mut decode_failed = false;
        loop {
            match try_decode_frame(&mut read_buf) {
                Ok(Some(frame)) => {
                    if let Some(ref cache) = tracking_cache {
                        // Apply coalesced invalidation pushes before delivering replies
                        // from the same read buffer so callers cannot cache stale values.
                        if matches!(frame.unattributed(), RespValue::Push(_))
                            && cache.handle_push_frame(&frame)
                        {
                            continue;
                        }
                        if read_buf.is_empty() && deferred.is_empty() {
                            handle_mux_frame(frame, &state, &tracking_cache);
                        } else {
                            deferred.push(frame);
                        }
                    } else {
                        handle_mux_frame(frame, &state, &tracking_cache);
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    decode_failed = true;
                    break;
                }
            }
        }
        if decode_failed {
            if let Some(ref cache) = tracking_cache {
                cache.invalidate_key(None);
            }
            for frame in deferred.drain(..) {
                handle_mux_frame(frame, &state, &tracking_cache);
            }
            fail_mux_session(
                generation,
                &state,
                &has_active,
                "RESP shared mux protocol decode error",
            );
            return;
        }
        for frame in deferred.drain(..) {
            handle_mux_frame(frame, &state, &tracking_cache);
        }
        match reader.read(&mut scratch).await {
            Ok(0) | Err(_) => {
                if let Some(ref cache) = tracking_cache {
                    cache.invalidate_key(None);
                }
                fail_mux_session(
                    generation,
                    &state,
                    &has_active,
                    "RESP shared mux connection closed",
                );
                return;
            }
            Ok(n) => read_buf.put_slice(&scratch[..n]),
        }
    }
}

fn fail_mux_session(
    generation: u64,
    state: &SyncMutex<MuxSharedState>,
    has_active: &AtomicBool,
    reason: &str,
) {
    let (ops, sinks_to_close) = {
        let mut st = state.lock();
        if st.generation != generation {
            return;
        }
        has_active.store(false, Ordering::Release);
        st.reader_abort = None;
        st.active_server_subs.clear();
        let ops: Vec<_> = st.pending_ops.drain(..).collect();
        let sinks_to_close = drain_active_subscription_sinks(&mut st);
        (ops, sinks_to_close)
    };
    fail_pending_ops(ops, reason);
    for sink in sinks_to_close {
        sink.mark_closed();
    }
}

fn handle_mux_frame(
    frame: RespValue,
    state: &SyncMutex<MuxSharedState>,
    tracking_cache: &Option<Arc<TrackingCache>>,
) {
    if matches!(frame.unattributed(), RespValue::Push(_)) {
        if let Some(cache) = tracking_cache
            && cache.handle_push_frame(&frame)
        {
            return;
        }
        dispatch_pubsub_push(frame, state);
        return;
    }

    let is_error = matches!(
        frame.unattributed(),
        RespValue::SimpleError(_) | RespValue::BulkError(_)
    );
    let is_array = matches!(frame.unattributed(), RespValue::Array(_));

    enum FrameAction {
        ReplySingle(oneshot::Sender<Result<RespValue, RespError>>, RespValue),
        ReplyBatch(
            oneshot::Sender<Result<Vec<RespValue>, RespError>>,
            Vec<RespValue>,
        ),
        SubError(Vec<oneshot::Sender<Result<(), RespError>>>, RespError),
        PubSubArray(RespValue),
        None,
    }

    let action = {
        let mut st = state.lock();
        match st.pending_ops.front_mut() {
            Some(PendingMuxOp::Single(_)) => {
                let Some(PendingMuxOp::Single(tx)) = st.pending_ops.pop_front() else {
                    unreachable!();
                };
                FrameAction::ReplySingle(tx, frame)
            }
            Some(PendingMuxOp::Batch {
                remaining, replies, ..
            }) => {
                replies.push(frame);
                *remaining = remaining.saturating_sub(1);
                if *remaining == 0 {
                    let Some(PendingMuxOp::Batch { replies, tx, .. }) = st.pending_ops.pop_front()
                    else {
                        unreachable!();
                    };
                    FrameAction::ReplyBatch(tx, replies)
                } else {
                    FrameAction::None
                }
            }
            Some(PendingMuxOp::SubControl { .. }) if is_error => {
                let Some(PendingMuxOp::SubControl { acks, .. }) = st.pending_ops.pop_front() else {
                    unreachable!();
                };
                let err_msg = match frame.into_unattributed() {
                    RespValue::SimpleError(m) | RespValue::BulkError(m) => m,
                    _ => unreachable!(),
                };
                let err = RespError::from_server_error(err_msg);
                let txs: Vec<_> = acks.into_iter().map(|e| e.tx).collect();
                FrameAction::SubError(txs, err)
            }
            Some(PendingMuxOp::SubControl { .. }) | None => {
                if is_array {
                    FrameAction::PubSubArray(frame)
                } else {
                    FrameAction::None
                }
            }
        }
    };

    match action {
        FrameAction::ReplySingle(tx, f) => {
            let _ = tx.send(Ok(f));
        }
        FrameAction::ReplyBatch(tx, rs) => {
            let _ = tx.send(Ok(rs));
        }
        FrameAction::SubError(txs, err) => {
            for tx in txs {
                let _ = tx.send(Err(err.clone()));
            }
        }
        FrameAction::PubSubArray(f) => {
            dispatch_pubsub_push(f, state);
        }
        FrameAction::None => {}
    }
}

fn take_matching_sub_ack(
    pending_ops: &mut VecDeque<PendingMuxOp>,
    kind: &str,
    channel: Option<&str>,
) -> Option<oneshot::Sender<Result<(), RespError>>> {
    let mut matched: Option<(usize, usize)> = None;
    for (op_idx, op) in pending_ops.iter().enumerate() {
        if let PendingMuxOp::SubControl { acks, .. } = op
            && let Some(ack_idx) = acks.iter().position(|entry| {
                entry.verb == kind && channel.is_none_or(|ch| ch == entry.item.as_str())
            })
        {
            matched = Some((op_idx, ack_idx));
            break;
        }
    }
    if matched.is_none() {
        for (op_idx, op) in pending_ops.iter().enumerate() {
            if let PendingMuxOp::SubControl { acks, .. } = op
                && let Some(ack_idx) = acks.iter().position(|entry| entry.verb == kind)
            {
                matched = Some((op_idx, ack_idx));
                break;
            }
        }
    }
    let (op_idx, ack_idx) = matched?;
    let (tx, should_remove_op) = match pending_ops.get_mut(op_idx) {
        Some(PendingMuxOp::SubControl { acks, .. }) => {
            let ack = acks.remove(ack_idx)?;
            (ack.tx, acks.is_empty())
        }
        _ => return None,
    };
    if should_remove_op {
        pending_ops.remove(op_idx);
    }
    Some(tx)
}

fn dispatch_pubsub_push(frame: RespValue, state: &SyncMutex<MuxSharedState>) {
    match classify_pubsub_frame(frame) {
        ParsedPubSubFrame::Ack { kind, channel } => {
            let tx_opt = {
                let mut st = state.lock();
                take_matching_sub_ack(&mut st.pending_ops, &kind, channel.as_deref())
            };
            if let Some(tx) = tx_opt {
                let _ = tx.send(Ok(()));
            }
        }
        ParsedPubSubFrame::Message(msg) => {
            let key = match msg.msg_type.as_str() {
                "message" => (PubSubSubKind::Channel, msg.channel.clone()),
                "smessage" => (PubSubSubKind::ShardChannel, msg.channel.clone()),
                "pmessage" => (
                    PubSubSubKind::Pattern,
                    msg.pattern.clone().unwrap_or_default(),
                ),
                _ => return,
            };
            let targets: Vec<Arc<SharedListenerSink>> = {
                let st = state.lock();
                let Some(ids) = st.subscriptions.get(&key) else {
                    return;
                };
                ids.iter()
                    .filter_map(|id| st.sinks.get(id).cloned())
                    .filter(|s| !s.closed.load(Ordering::Acquire))
                    .collect()
            };
            for sink in targets {
                {
                    let mut q = sink.messages.lock();
                    if q.len() >= MAX_PUBSUB_MESSAGES {
                        let _ = q.pop_front();
                    }
                    q.push_back(msg.clone());
                }
                sink.msg_notify.notify_one();
            }
        }
        ParsedPubSubFrame::Error(_) | ParsedPubSubFrame::Other => {}
    }
}

fn command_read_timeout(command_timeout: Duration, args: &[Vec<u8>]) -> Option<Duration> {
    let Some(first) = args.first() else {
        return Some(command_timeout);
    };
    if first.eq_ignore_ascii_case(b"XREADGROUP") || first.eq_ignore_ascii_case(b"XREAD") {
        let mut idx = if first.eq_ignore_ascii_case(b"XREADGROUP")
            && args
                .get(1)
                .is_some_and(|v| v.eq_ignore_ascii_case(b"GROUP"))
        {
            4
        } else {
            1
        };
        while idx < args.len() {
            let tok = &args[idx];
            if tok.eq_ignore_ascii_case(b"STREAMS") {
                break;
            }
            if tok.eq_ignore_ascii_case(b"COUNT") {
                idx += 2;
                continue;
            }
            if tok.eq_ignore_ascii_case(b"BLOCK") {
                if let Some(raw_ms) = args.get(idx + 1)
                    && let Ok(s) = std::str::from_utf8(raw_ms)
                    && let Ok(ms) = s.parse::<u64>()
                {
                    return if ms == 0 {
                        None
                    } else {
                        Some(command_timeout.saturating_add(Duration::from_millis(ms)))
                    };
                }
                break;
            }
            idx += 1;
        }
    } else if (first.eq_ignore_ascii_case(b"BLPOP")
        || first.eq_ignore_ascii_case(b"BRPOP")
        || first.eq_ignore_ascii_case(b"BRPOPLPUSH")
        || first.eq_ignore_ascii_case(b"BLMOVE")
        || first.eq_ignore_ascii_case(b"BZPOPMIN")
        || first.eq_ignore_ascii_case(b"BZPOPMAX"))
        && args.len() >= 3
        && let Some(raw_secs) = args.last()
        && let Ok(s) = std::str::from_utf8(raw_secs)
        && let Ok(secs) = s.parse::<f64>()
        && secs.is_finite()
        && secs >= 0.0
    {
        return if secs == 0.0 {
            None
        } else {
            Some(command_timeout.saturating_add(Duration::from_secs_f64(secs)))
        };
    }
    Some(command_timeout)
}

fn batch_read_timeout(command_timeout: Duration, cmds: &[Vec<Vec<u8>>]) -> Option<Duration> {
    let mut total = Duration::ZERO;
    for cmd in cmds {
        let single = command_read_timeout(command_timeout, cmd)?;
        total = total.saturating_add(single);
    }
    Some(total)
}

/// Core thread-safe async RESP engine shared across Valkey and Redis Sync/Async clients and pipelines.
pub struct RespEngine {
    pub config: Arc<RespConfig>,
    password_override: SyncRwLock<Option<String>>,
    tracking_cache: Option<Arc<TrackingCache>>,
    tracking_active: AtomicBool,
    resp2_redirects: Arc<SyncMutex<HashMap<String, Resp2RedirectHandle>>>,
    resp2_redirect_lock: Mutex<()>,
    resp2_redirect_gen: AtomicU64,
    idle_watcher: IdleTrackingWatcher,
    pools: Arc<Mutex<HashMap<String, Vec<PooledConn>>>>,
    pool_permits: Arc<Semaphore>,
    pubsub_mux: Arc<SharedResp3PubSubMux>,
    topology: SyncRwLock<Arc<ClusterTopology>>,
    sentinel_primary: RwLock<Option<(String, u16)>>,
    closed: AtomicBool,
}

impl Drop for RespEngine {
    fn drop(&mut self) {
        self.abort_resp2_redirects();
        self.idle_watcher.shutdown();
        self.pubsub_mux.close_sync();
    }
}

impl RespEngine {
    /// Construct a new [`RespEngine`] from immutable validated configuration.
    #[must_use]
    pub fn new(config: Arc<RespConfig>) -> Arc<Self> {
        let tracking_cache = if config.client_tracking_enabled {
            Some(Arc::new(TrackingCache::new(
                config.client_tracking_capacity,
                config.client_tracking_ttl,
            )))
        } else {
            None
        };
        let pool_permits = Arc::new(Semaphore::new(config.pool_max_size.max(1)));
        let pubsub_mux = SharedResp3PubSubMux::new(tracking_cache.clone());
        Arc::new(Self {
            config,
            password_override: SyncRwLock::new(None),
            tracking_cache,
            tracking_active: AtomicBool::new(false),
            resp2_redirects: Arc::new(SyncMutex::new(HashMap::new())),
            resp2_redirect_lock: Mutex::new(()),
            resp2_redirect_gen: AtomicU64::new(0),
            idle_watcher: IdleTrackingWatcher::new(),
            pools: Arc::new(Mutex::new(HashMap::new())),
            pool_permits,
            pubsub_mux,
            topology: SyncRwLock::new(Arc::new(ClusterTopology::empty())),
            sentinel_primary: RwLock::new(None),
            closed: AtomicBool::new(false),
        })
    }

    /// Return the shared RESP3 Pub/Sub multiplexer owned by this engine.
    #[must_use]
    pub fn pubsub_mux(&self) -> &Arc<SharedResp3PubSubMux> {
        &self.pubsub_mux
    }

    /// Return the active configuration incorporating any runtime `reconnect(password=...)` override.
    #[must_use]
    pub fn effective_config(&self) -> Arc<RespConfig> {
        let guard = self.password_override.read();
        if let Some(ref pw) = *guard {
            let mut cfg = (*self.config).clone();
            cfg.password = Some(pw.clone());
            Arc::new(cfg)
        } else {
            Arc::clone(&self.config)
        }
    }

    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return whether at least one idle pooled connection or shared mux socket is currently held open.
    #[must_use]
    pub fn has_active_connection(&self) -> bool {
        self.pubsub_mux.is_connected()
            || self
                .pools
                .try_lock()
                .is_ok_and(|g| g.values().any(|v| v.iter().any(PooledConn::is_alive)))
    }

    /// Return whether RESP3 `CLIENT TRACKING` was enabled and negotiated on an active connection.
    #[must_use]
    pub fn is_caching_active(&self) -> bool {
        self.tracking_active.load(Ordering::Acquire)
            && self
                .tracking_cache
                .as_ref()
                .is_some_and(|cache| cache.active())
    }

    /// Close all pooled connections and the shared Pub/Sub mux asynchronously.
    pub async fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.pool_permits.close();
        self.tracking_active.store(false, Ordering::Release);
        self.abort_resp2_redirects();
        self.idle_watcher.shutdown();
        self.pubsub_mux.close().await;
        if let Some(ref cache) = self.tracking_cache {
            cache.invalidate_key(None);
        }
        let mut guard = self.pools.lock().await;
        guard.clear();
    }

    /// Close all pooled connections synchronously without blocking on Tokio locks.
    pub fn close_sync(&self) {
        self.closed.store(true, Ordering::Release);
        self.pool_permits.close();
        self.tracking_active.store(false, Ordering::Release);
        self.abort_resp2_redirects();
        self.idle_watcher.shutdown();
        self.pubsub_mux.close_sync();
        if let Some(ref cache) = self.tracking_cache {
            cache.invalidate_key(None);
        }
        if let Ok(mut guard) = self.pools.try_lock() {
            guard.clear();
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let pools = Arc::clone(&self.pools);
            handle.spawn(async move {
                pools.lock().await.clear();
            });
        } else {
            #[cfg(feature = "pyo3")]
            {
                let pools = Arc::clone(&self.pools);
                vertebra_db::py_async::db_runtime_handle().spawn(async move {
                    pools.lock().await.clear();
                });
            }
        }
    }

    /// Eagerly establish at least one connection (or cluster topology) and return it to the pool.
    pub async fn connect(&self) -> Result<(), RespError> {
        self.ensure_open()?;
        if self.config.cluster_enabled {
            let _ = self.refresh_cluster_topology().await?;
            return Ok(());
        }
        if self.config.shared_pubsub_socket {
            return self.pubsub_mux.ensure_connected(self).await;
        }
        let conn = self.checkout_connection(&PoolRoute::Standalone).await?;
        self.return_connection(PoolRoute::Standalone, conn).await;
        Ok(())
    }

    /// Update dynamic credentials (e.g. rotated bearer/IAM token), drop pooled connections, and reconnect.
    pub async fn reconnect(&self, new_password: Option<String>) -> Result<(), RespError> {
        self.ensure_open()?;
        if let Some(pw) = new_password {
            *self.password_override.write() = Some(pw);
        }
        self.tracking_active.store(false, Ordering::Release);
        self.abort_resp2_redirects();
        self.pubsub_mux.reset_connection().await;
        if let Some(ref cache) = self.tracking_cache {
            cache.invalidate_key(None);
        }
        {
            let mut guard = self.pools.lock().await;
            guard.clear();
        }
        {
            let mut primary = self.sentinel_primary.write().await;
            *primary = None;
        }
        self.connect().await
    }

    #[must_use]
    pub fn tracking_stats(&self) -> (u64, u64, u64, usize) {
        match &self.tracking_cache {
            Some(cache) => (
                cache.hits(),
                cache.misses(),
                cache.invalidations(),
                cache.len(),
            ),
            None => (0, 0, 0, 0),
        }
    }

    #[must_use]
    pub fn cached_keys(&self) -> Vec<String> {
        match &self.tracking_cache {
            Some(cache) => cache.cached_keys(),
            None => Vec::new(),
        }
    }

    #[must_use]
    pub fn drain_invalidations(&self) -> Vec<String> {
        match &self.tracking_cache {
            Some(cache) => cache.drain_invalidations(),
            None => Vec::new(),
        }
    }

    pub fn invalidate_keys(&self, keys: Option<&[Vec<u8>]>) -> usize {
        match &self.tracking_cache {
            Some(cache) => cache.invalidate_keys(keys),
            None => 0,
        }
    }

    #[must_use]
    pub fn slot_map(&self) -> HashMap<u16, (String, u16)> {
        self.topology.read().slot_map()
    }

    fn ensure_open(&self) -> Result<(), RespError> {
        if self.is_closed() {
            Err(RespError::interface("RESP client is closed"))
        } else {
            Ok(())
        }
    }

    async fn resolve_standalone_target(&self) -> Result<RespTarget, RespError> {
        if self.config.sentinel_service_name.is_some() {
            if let Some((host, port)) = self.sentinel_primary.read().await.clone() {
                return Ok(RespTarget::Tcp { host, port });
            }
            let (host, port) = self.discover_sentinel_primary().await?;
            return Ok(RespTarget::Tcp { host, port });
        }
        Ok(self.config.target.clone())
    }

    async fn discover_sentinel_primary(&self) -> Result<(String, u16), RespError> {
        let Some(ref master_name) = self.config.sentinel_service_name else {
            return Err(RespError::config("Sentinel service name is not configured"));
        };
        let mut last_err = RespError::operational(
            format!("No healthy Sentinel node returned primary for '{master_name}'"),
            true,
        );
        let sentinel_cfg = Arc::new(self.sentinel_handshake_config());
        let effective_cfg = self.effective_config();
        let sentinel_specs: Vec<String> = if !self.config.sentinel_nodes.is_empty() {
            self.config.sentinel_nodes.clone()
        } else {
            vec![format!("{}:{}", self.config.host, self.config.port)]
        };

        for spec in &sentinel_specs {
            let (shost, sport) = match parse_sentinel_addr(spec, 26379) {
                Ok(addr) => addr,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            let starget = RespTarget::Tcp {
                host: shost,
                port: sport,
            };
            let use_auth = sentinel_cfg.username.is_some() || sentinel_cfg.password.is_some();
            let mut sconn =
                match RespConnection::establish(&starget, &sentinel_cfg, false, use_auth, None)
                    .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        last_err = e;
                        continue;
                    }
                };
            let query = build_get_master_addr_cmd(master_name);
            let reply = match sconn.execute_single(&query).await {
                Ok(r) => r,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            let (mhost, mport) = match parse_get_master_addr_reply(&reply) {
                Ok(pair) => pair,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };

            let candidate = RespTarget::Tcp {
                host: mhost.clone(),
                port: mport,
            };
            let mut pconn = match RespConnection::establish(
                &candidate,
                &effective_cfg,
                false,
                true,
                self.tracking_cache.clone(),
            )
            .await
            {
                Ok(c) => c,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            if self.config.verify_sentinel_role {
                let role_cmd = vec![b"ROLE".to_vec()];
                match pconn.execute_single(&role_cmd).await {
                    Ok(role_resp) => {
                        if let Err(e) = verify_role_is_primary(&role_resp) {
                            last_err = e;
                            continue;
                        }
                    }
                    Err(e) => {
                        last_err = e;
                        continue;
                    }
                }
            }

            if let Err(e) = self
                .maybe_enable_resp2_tracking(&candidate, &mut pconn, false, &effective_cfg)
                .await
            {
                last_err = e;
                continue;
            }
            if self.config.shared_pubsub_socket && !pconn.resp3_negotiated {
                last_err = RespError::operational(
                    "Server rejected HELLO 3; shared_pubsub_socket requires RESP3",
                    false,
                );
                continue;
            }
            if pconn.tracking_negotiated {
                self.tracking_active.store(true, Ordering::Release);
            }
            {
                let mut guard = self.sentinel_primary.write().await;
                *guard = Some((mhost.clone(), mport));
            }
            self.push_pooled_connection(PoolRoute::Standalone, pconn)
                .await;
            return Ok((mhost, mport));
        }

        Err(last_err)
    }

    fn sentinel_handshake_config(&self) -> RespConfig {
        let mut cfg = (*self.config).clone();
        cfg.db = 0;
        cfg.username = self.config.sentinel_username.clone();
        cfg.password = self.config.sentinel_password.clone();
        cfg.cluster_enabled = false;
        cfg.client_tracking_enabled = false;
        cfg.enable_gcp_memorystore_iam = false;
        cfg.gcp_auth = None;
        cfg.enable_capa_redirect = false;
        cfg.shared_pubsub_socket = false;
        cfg
    }

    async fn pop_pooled_connection(&self, key: &str) -> Option<RespConnection> {
        loop {
            let entry = {
                let mut pools = self.pools.lock().await;
                pools.get_mut(key).and_then(Vec::pop)
            }?;
            if let Some(conn) = entry.reclaim() {
                return Some(conn);
            }
        }
    }

    async fn checkout_connection(
        &self,
        route: &PoolRoute,
    ) -> Result<CheckedOutConnection, RespError> {
        self.ensure_open()?;
        let permit = match tokio::time::timeout(
            self.config.connect_timeout,
            Arc::clone(&self.pool_permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => return Err(RespError::interface("RESP client is closed")),
            Err(_) => {
                return Err(RespError::operational(
                    format!(
                        "Timed out waiting for RESP connection pool permit after {}ms (pool_max_size={})",
                        self.config.connect_timeout.as_millis(),
                        self.config.pool_max_size.max(1)
                    ),
                    true,
                ));
            }
        };
        self.ensure_open()?;
        let key = route.pool_key();
        if let Some(mut conn) = self.pop_pooled_connection(&key).await
            && conn
                .resp2_redirect_alive
                .as_ref()
                .is_none_or(|a| a.load(Ordering::Acquire))
            && conn.try_drain_pushes_nonblocking().await.is_ok()
        {
            return Ok(CheckedOutConnection { conn, permit });
        }

        let effective_cfg = self.effective_config();
        let conn = match route {
            PoolRoute::Standalone => {
                let target = self.resolve_standalone_target().await?;
                if let Some(mut prewarmed) = self.pop_pooled_connection(&key).await
                    && prewarmed
                        .resp2_redirect_alive
                        .as_ref()
                        .is_none_or(|a| a.load(Ordering::Acquire))
                    && prewarmed.try_drain_pushes_nonblocking().await.is_ok()
                {
                    return Ok(CheckedOutConnection {
                        conn: prewarmed,
                        permit,
                    });
                }
                let mut conn = RespConnection::establish(
                    &target,
                    &effective_cfg,
                    false,
                    true,
                    self.tracking_cache.clone(),
                )
                .await?;
                self.maybe_enable_resp2_tracking(&target, &mut conn, false, &effective_cfg)
                    .await?;
                conn
            }
            PoolRoute::Endpoint {
                host,
                port,
                is_replica,
            } => {
                let target = RespTarget::Tcp {
                    host: host.clone(),
                    port: *port,
                };
                let mut conn = RespConnection::establish(
                    &target,
                    &effective_cfg,
                    *is_replica,
                    true,
                    self.tracking_cache.clone(),
                )
                .await?;
                self.maybe_enable_resp2_tracking(&target, &mut conn, *is_replica, &effective_cfg)
                    .await?;
                conn
            }
        };
        if conn.tracking_negotiated {
            self.tracking_active.store(true, Ordering::Release);
        }
        Ok(CheckedOutConnection { conn, permit })
    }

    async fn return_connection(&self, route: PoolRoute, checked_out: CheckedOutConnection) {
        let CheckedOutConnection { conn, permit } = checked_out;
        self.push_pooled_connection(route, conn).await;
        drop(permit);
    }

    async fn push_pooled_connection(&self, route: PoolRoute, mut conn: RespConnection) {
        let is_resp3_tracked = conn.tracking_negotiated && conn.resp3_negotiated;
        if is_resp3_tracked
            && let Some(cache) = &self.tracking_cache
            && conn.drain_buffered_pushes(cache).is_err()
        {
            return;
        }
        if self.is_closed() {
            return;
        }
        let pooled = if is_resp3_tracked
            && let Some(cache) = &self.tracking_cache
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let Some(watcher) = self.idle_watcher.park(conn, cache, &handle) else {
                return;
            };
            PooledConn::TrackingWatched(watcher)
        } else {
            PooledConn::Idle(conn)
        };
        let max_size = self.config.pool_max_size.max(1);
        let key = route.pool_key();
        let overflow = {
            let mut pools = self.pools.lock().await;
            if self.is_closed() {
                Some(pooled)
            } else {
                let bucket = pools.entry(key).or_default();
                bucket.retain(PooledConn::is_alive);
                if bucket.len() < max_size {
                    bucket.push(pooled);
                    None
                } else {
                    Some(pooled)
                }
            }
        };
        drop(overflow);
    }

    fn abort_resp2_redirects(&self) {
        let handles: Vec<Resp2RedirectHandle> = {
            let mut guard = self.resp2_redirects.lock();
            guard.drain().map(|(_, v)| v).collect()
        };
        for entry in handles {
            entry.alive.store(false, Ordering::Release);
            entry.task.abort();
        }
    }

    async fn maybe_enable_resp2_tracking(
        &self,
        target: &RespTarget,
        conn: &mut RespConnection,
        is_replica: bool,
        effective_cfg: &RespConfig,
    ) -> Result<(), RespError> {
        if !effective_cfg.client_tracking_enabled
            || is_replica
            || conn.resp3_negotiated
            || self.tracking_cache.is_none()
        {
            return Ok(());
        }
        let Some((redirect_client_id, alive)) = self
            .ensure_resp2_redirect_client_id(target, effective_cfg)
            .await?
        else {
            return Ok(());
        };
        if conn
            .enable_resp2_tracking_redirect(redirect_client_id, effective_cfg)
            .await?
        {
            conn.resp2_redirect_alive = Some(alive);
        }
        Ok(())
    }

    async fn ensure_resp2_redirect_client_id(
        &self,
        target: &RespTarget,
        effective_cfg: &RespConfig,
    ) -> Result<Option<(u64, Arc<AtomicBool>)>, RespError> {
        let Some(ref tracking_cache) = self.tracking_cache else {
            return Ok(None);
        };
        let target_key = resp_target_key(target);
        {
            let guard = self.resp2_redirects.lock();
            if let Some(existing) = guard.get(&target_key)
                && existing.alive.load(Ordering::Acquire)
            {
                return Ok(Some((existing.client_id, Arc::clone(&existing.alive))));
            }
        }

        let _init_guard = self.resp2_redirect_lock.lock().await;
        self.ensure_open()?;
        {
            let guard = self.resp2_redirects.lock();
            if let Some(existing) = guard.get(&target_key)
                && existing.alive.load(Ordering::Acquire)
            {
                return Ok(Some((existing.client_id, Arc::clone(&existing.alive))));
            }
        }

        let mut redirect_cfg = effective_cfg.clone();
        redirect_cfg.client_tracking_enabled = false;
        redirect_cfg.protocol_resp3 = false;
        redirect_cfg.enable_capa_redirect = false;
        redirect_cfg.shared_pubsub_socket = false;
        let mut redirect_conn =
            RespConnection::establish(target, &redirect_cfg, false, true, None).await?;

        let id_cmd = vec![b"CLIENT".to_vec(), b"ID".to_vec()];
        let id_reply = match redirect_conn.execute_single(&id_cmd).await {
            Ok(v) => v,
            Err(err) if is_capa_unsupported(&err) => return Ok(None),
            Err(err) => return Err(err),
        };
        let client_id = parse_client_id(&id_reply)?;

        let sub_cmd = vec![b"SUBSCRIBE".to_vec(), b"__redis__:invalidate".to_vec()];
        redirect_conn.execute_single(&sub_cmd).await?;

        let (mut reader, writer, mut read_buf) = redirect_conn.into_split();
        let cache = Arc::clone(tracking_cache);
        let redirects_map = Arc::clone(&self.resp2_redirects);
        let key_clone = target_key.clone();
        let alive = Arc::new(AtomicBool::new(true));
        let alive_task = Arc::clone(&alive);
        let generation = self.resp2_redirect_gen.fetch_add(1, Ordering::Relaxed) + 1;

        let task = tokio::spawn(async move {
            let _keep_writer = writer;
            let mut scratch = [0u8; 8192];
            'reader: loop {
                loop {
                    match try_decode_frame(&mut read_buf) {
                        Ok(Some(frame)) => {
                            if !cache.handle_resp2_invalidation_frame(&frame) {
                                let _ = cache.handle_push_frame(&frame);
                            }
                        }
                        Ok(None) => break,
                        Err(_) => break 'reader,
                    }
                }
                match reader.read(&mut scratch).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => read_buf.put_slice(&scratch[..n]),
                }
            }
            alive_task.store(false, Ordering::Release);
            cache.invalidate_key(None);
            let mut guard = redirects_map.lock();
            if guard
                .get(&key_clone)
                .is_some_and(|e| e.generation == generation)
            {
                guard.remove(&key_clone);
            }
        });

        let previous = {
            let mut guard = self.resp2_redirects.lock();
            if self.is_closed() {
                drop(guard);
                alive.store(false, Ordering::Release);
                task.abort();
                return Err(RespError::interface("RESP client is closed"));
            }
            guard.insert(
                target_key,
                Resp2RedirectHandle {
                    client_id,
                    generation,
                    alive: Arc::clone(&alive),
                    task,
                },
            )
        };
        if let Some(old) = previous {
            old.alive.store(false, Ordering::Release);
            old.task.abort();
        }
        Ok(Some((client_id, alive)))
    }

    /// Refresh and store cluster topology (`CLUSTER SHARDS` with `CLUSTER SLOTS` fallback).
    pub async fn refresh_cluster_topology(&self) -> Result<Arc<ClusterTopology>, RespError> {
        let mut candidates: Vec<ClusterNodeEndpoint> = Vec::new();
        {
            let existing = self.topology.read();
            candidates.extend(existing.primary_nodes());
        }
        for seed in &self.config.cluster_nodes {
            if let Ok((host, port)) = parse_sentinel_addr(seed, 6379) {
                candidates.push(ClusterNodeEndpoint { host, port });
            }
        }
        if candidates.is_empty() {
            candidates.push(ClusterNodeEndpoint {
                host: self.config.host.clone(),
                port: self.config.port,
            });
        }

        let mut seen = HashSet::new();
        let mut last_err = RespError::connection("Failed to discover Cluster topology");
        for ep in candidates {
            if !seen.insert(ep.addr_key()) {
                continue;
            }
            let route = PoolRoute::Endpoint {
                host: ep.host.clone(),
                port: ep.port,
                is_replica: false,
            };
            let mut conn = match self.checkout_connection(&route).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };

            let shards_cmd = vec![b"CLUSTER".to_vec(), b"SHARDS".to_vec()];
            if let Ok(resp) = conn.execute_single(&shards_cmd).await
                && let Ok(topo) = ClusterTopology::from_cluster_shards(&resp, self.config.tls)
            {
                self.return_connection(route, conn).await;
                let shared = Arc::new(topo);
                let mut guard = self.topology.write();
                *guard = Arc::clone(&shared);
                return Ok(shared);
            }

            let slots_cmd = vec![b"CLUSTER".to_vec(), b"SLOTS".to_vec()];
            match conn.execute_single(&slots_cmd).await {
                Ok(resp) => match ClusterTopology::from_cluster_slots_with_fallback(
                    &resp,
                    Some(ep.host.as_str()),
                ) {
                    Ok(topo) => {
                        self.return_connection(route, conn).await;
                        let shared = Arc::new(topo);
                        let mut guard = self.topology.write();
                        *guard = Arc::clone(&shared);
                        return Ok(shared);
                    }
                    Err(e) => {
                        last_err = e;
                    }
                },
                Err(e) => {
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    async fn ensure_cluster_topology(&self) -> Result<Arc<ClusterTopology>, RespError> {
        {
            let topo = Arc::clone(&self.topology.read());
            if topo.shard_count() > 0 {
                return Ok(topo);
            }
        }
        match self.refresh_cluster_topology().await {
            Ok(t) => Ok(t),
            Err(e) => {
                let seed_opt = self.config.cluster_nodes.first().cloned().or_else(|| {
                    if !self.config.host.is_empty() {
                        Some(format!("{}:{}", self.config.host, self.config.port))
                    } else {
                        None
                    }
                });
                if let Some(seed) = seed_opt
                    && let Ok((host, port)) = parse_sentinel_addr(&seed, 6379)
                {
                    let fallback = Arc::new(ClusterTopology::initial_seed_fallback(host, port));
                    let mut guard = self.topology.write();
                    *guard = Arc::clone(&fallback);
                    return Ok(fallback);
                }
                Err(e)
            }
        }
    }

    /// Execute a single command handling standalone, Sentinel failover, and Cluster routing/retries.
    pub async fn execute_command_routed(
        &self,
        args: Vec<Vec<u8>>,
        keys: &[&[u8]],
        read_only: bool,
    ) -> Result<RespValue, RespError> {
        self.ensure_open()?;
        if !self.config.cluster_enabled {
            return self
                .execute_standalone_or_sentinel(args)
                .await
                .map(|(reply, _)| reply);
        }
        self.execute_cluster_single(args, keys, read_only)
            .await
            .map(|(reply, _)| reply)
    }

    async fn execute_cache_command(
        &self,
        args: Vec<Vec<u8>>,
        key: &[u8],
        read_only: bool,
    ) -> Result<(RespValue, bool), RespError> {
        self.ensure_open()?;
        if self.config.cluster_enabled {
            return self.execute_cluster_single(args, &[key], read_only).await;
        }
        self.execute_standalone_or_sentinel(args).await
    }

    async fn execute_standalone_or_sentinel(
        &self,
        args: Vec<Vec<u8>>,
    ) -> Result<(RespValue, bool), RespError> {
        if self.config.shared_pubsub_socket {
            return match self.pubsub_mux.execute_single(self, &args).await {
                Ok(pair) => Ok(pair),
                Err(err)
                    if self.config.sentinel_service_name.is_some() && should_failover(&err) =>
                {
                    self.pubsub_mux.reset_connection().await;
                    self.abort_resp2_redirects();
                    {
                        let mut guard = self.sentinel_primary.write().await;
                        *guard = None;
                    }
                    {
                        let mut pools = self.pools.lock().await;
                        pools.remove("standalone");
                    }
                    self.discover_sentinel_primary().await?;
                    self.pubsub_mux.execute_single(self, &args).await
                }
                Err(err) => Err(err),
            };
        }
        let mut conn = self.checkout_connection(&PoolRoute::Standalone).await?;
        match conn.execute_single(&args).await {
            Ok(val) => {
                let tracked = conn.tracking_negotiated;
                self.return_connection(PoolRoute::Standalone, conn).await;
                Ok((val, tracked))
            }
            Err(err) if self.config.sentinel_service_name.is_some() && should_failover(&err) => {
                drop(conn);
                self.abort_resp2_redirects();
                {
                    let mut guard = self.sentinel_primary.write().await;
                    *guard = None;
                }
                {
                    let mut pools = self.pools.lock().await;
                    pools.remove("standalone");
                }
                self.discover_sentinel_primary().await?;
                let mut retry_conn = self.checkout_connection(&PoolRoute::Standalone).await?;
                match retry_conn.execute_single(&args).await {
                    Ok(val) => {
                        let tracked = retry_conn.tracking_negotiated;
                        self.return_connection(PoolRoute::Standalone, retry_conn)
                            .await;
                        Ok((val, tracked))
                    }
                    Err(retry_err) => {
                        if !is_connection_broken(&retry_err) {
                            self.return_connection(PoolRoute::Standalone, retry_conn)
                                .await;
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(err) => {
                if !is_connection_broken(&err) {
                    self.return_connection(PoolRoute::Standalone, conn).await;
                } else if conn.tracking_negotiated
                    && conn.tracking_session.is_none()
                    && let Some(ref cache) = self.tracking_cache
                {
                    cache.invalidate_key(None);
                }
                Err(err)
            }
        }
    }

    async fn execute_cluster_single(
        &self,
        args: Vec<Vec<u8>>,
        keys: &[&[u8]],
        read_only: bool,
    ) -> Result<(RespValue, bool), RespError> {
        let slot = validate_cluster_keys_same_slot(keys)?;
        let _ = self.ensure_cluster_topology().await?;

        let mut override_route: Option<(ClusterNodeEndpoint, bool, bool)> = None;
        let max_redirs = self.config.max_redirections;

        for attempt in 0..=max_redirs {
            let (ep, is_ask, is_replica) = if let Some((ov_ep, ask, ro)) = override_route.take() {
                (ov_ep, ask, ro)
            } else {
                let picked = {
                    let topo = self.topology.read();
                    match slot {
                        Some(s) => topo
                            .route_for_slot(s, read_only, self.config.read_from_replicas)
                            .or_else(|| topo.any_primary().map(|p| (p, false))),
                        None => topo.any_primary().map(|p| (p, false)),
                    }
                };
                match picked {
                    Some((node, ro)) => (node, false, ro),
                    None => {
                        let refreshed = self.refresh_cluster_topology().await?;
                        match slot
                            .and_then(|s| {
                                refreshed.route_for_slot(
                                    s,
                                    read_only,
                                    self.config.read_from_replicas,
                                )
                            })
                            .or_else(|| refreshed.any_primary().map(|p| (p, false)))
                        {
                            Some((node, ro)) => (node, false, ro),
                            None => {
                                return Err(RespError::operational(
                                    "Cluster topology has no available shard nodes",
                                    true,
                                ));
                            }
                        }
                    }
                }
            };

            let route = PoolRoute::Endpoint {
                host: ep.host.clone(),
                port: ep.port,
                is_replica,
            };
            let mut conn = match self.checkout_connection(&route).await {
                Ok(c) => c,
                Err(_) if attempt < max_redirs => {
                    let _ = self.refresh_cluster_topology().await;
                    continue;
                }
                Err(e) => return Err(e),
            };

            let exec_res = if is_ask {
                let asking = vec![b"ASKING".to_vec()];
                let batch = vec![asking, args.clone()];
                match conn.execute_batch(&batch).await {
                    Ok(mut replies) => {
                        if replies.len() == 2 {
                            replies[0].clone().into_result()?;
                            replies.pop().expect("second reply exists").into_result()
                        } else {
                            Err(RespError::data("Unexpected ASK batch reply count"))
                        }
                    }
                    Err(e) => Err(e),
                }
            } else {
                conn.execute_single(&args).await
            };

            match exec_res {
                Ok(val) => {
                    let tracked = conn.tracking_negotiated && !is_replica;
                    self.return_connection(route, conn).await;
                    return Ok((val, tracked));
                }
                Err(err) => {
                    if !is_connection_broken(&err) {
                        self.return_connection(route, conn).await;
                    } else {
                        if conn.tracking_negotiated
                            && conn.tracking_session.is_none()
                            && let Some(ref cache) = self.tracking_cache
                        {
                            cache.invalidate_key(None);
                        }
                        drop(conn);
                    }
                    if let Some((kind, redir_slot, redir_host, redir_port)) =
                        parse_cluster_redirect(&err.message)
                    {
                        if attempt >= max_redirs {
                            return Err(RespError::operational(
                                format!(
                                    "Cluster redirection limit ({max_redirs}) exceeded: {}",
                                    err.message
                                ),
                                true,
                            ));
                        }
                        if kind == "MOVED" {
                            {
                                let mut guard = self.topology.write();
                                Arc::make_mut(&mut *guard).update_moved_slot(
                                    redir_slot,
                                    &redir_host,
                                    redir_port,
                                );
                            }
                            override_route = Some((
                                ClusterNodeEndpoint {
                                    host: redir_host,
                                    port: redir_port,
                                },
                                false,
                                false,
                            ));
                            continue;
                        }
                        override_route = Some((
                            ClusterNodeEndpoint {
                                host: redir_host,
                                port: redir_port,
                            },
                            true,
                            false,
                        ));
                        continue;
                    }

                    if (matches!(
                        err.code.as_deref(),
                        Some("TRYAGAIN" | "CLUSTERDOWN" | "LOADING")
                    ) || is_connection_broken(&err))
                        && attempt < max_redirs
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        let _ = self.refresh_cluster_topology().await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(RespError::operational(
            "Cluster command exceeded maximum redirections",
            true,
        ))
    }

    async fn execute_on_specific_endpoint(
        &self,
        ep: &ClusterNodeEndpoint,
        args: Vec<Vec<u8>>,
    ) -> Result<RespValue, RespError> {
        let route = PoolRoute::Endpoint {
            host: ep.host.clone(),
            port: ep.port,
            is_replica: false,
        };
        let mut conn = self.checkout_connection(&route).await?;
        let res = conn.execute_single(&args).await;
        if res.is_ok() || !res.as_ref().is_err_and(is_connection_broken) {
            self.return_connection(route, conn).await;
        }
        res
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn evict_local_cache_key(&self, key: &[u8]) {
        if let Some(ref cache) = self.tracking_cache {
            cache.evict_local(key);
        }
    }

    fn invalidate_local_cache_keys(&self, keys: &[Vec<u8>]) {
        if let Some(ref cache) = self.tracking_cache {
            for k in keys {
                cache.evict_local(k.as_slice());
            }
        }
    }

    fn invalidate_pipeline_writes(&self, commands: &[QueuedCommand]) {
        let Some(cache) = &self.tracking_cache else {
            return;
        };
        for command in commands {
            if command.read_only || !command_may_invalidate_cache(&command.args) {
                continue;
            }
            if command.keys.is_empty()
                || (matches!(command.decoder, PipelineDecoder::GenericPy)
                    && !command
                        .args
                        .first()
                        .is_some_and(|op| op.eq_ignore_ascii_case(b"SET")))
            {
                cache.evict_local_all();
                return;
            }
            self.invalidate_local_cache_keys(&command.keys);
        }
    }

    fn cache_for_key(&self, key: &[u8]) -> Option<&TrackingCache> {
        let cache = self.tracking_cache.as_deref()?;
        if self.config.cluster_enabled && self.config.read_from_replicas {
            return None;
        }
        let prefixes = &self.config.client_tracking_prefixes;
        if prefixes.iter().any(|prefix| !prefix.is_empty())
            && !prefixes
                .iter()
                .any(|prefix| !prefix.is_empty() && key.starts_with(prefix.as_bytes()))
        {
            return None;
        }
        Some(cache)
    }

    /// Fetch key honoring L1 client tracking cache if enabled.
    pub async fn get_bytes(&self, key: Vec<u8>) -> Result<Option<Bytes>, RespError> {
        self.ensure_open()?;
        let tracking = self
            .cache_for_key(&key)
            .map(|cache| (cache, cache.revision_for(&key)));
        if let Some((cache, _)) = tracking
            && let Some(hit) = cache.get(&key)
        {
            return Ok(Some(hit));
        }

        let cmd = vec![b"GET".to_vec(), key.clone()];
        let (resp, tracked) = self.execute_cache_command(cmd, &key, true).await?;
        let out = match resp.into_result()? {
            RespValue::Null => None,
            val => val.as_bytes().map(Bytes::copy_from_slice),
        };
        if tracked && let (Some((cache, revision)), Some(val_bytes)) = (tracking, &out) {
            cache.insert_if_current(revision, Bytes::from(key), val_bytes.clone(), None);
        }
        Ok(out)
    }

    pub async fn mget_bytes(&self, keys: Vec<Vec<u8>>) -> Result<Vec<Option<Bytes>>, RespError> {
        self.ensure_open()?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut cmd = Vec::with_capacity(1 + keys.len());
        cmd.push(b"MGET".to_vec());
        cmd.extend(keys.iter().cloned());
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let resp = self.execute_command_routed(cmd, &key_refs, true).await?;
        let items = match resp.into_result()? {
            RespValue::Array(arr) => arr,
            RespValue::Null => return Ok(vec![None; keys.len()]),
            other => {
                return Err(RespError::data(format!(
                    "Unexpected MGET response type: {other:?}"
                )));
            }
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let checked = item.into_result()?;
            if matches!(checked, RespValue::Null) {
                out.push(None);
            } else {
                out.push(checked.as_bytes().map(Bytes::copy_from_slice));
            }
        }
        Ok(out)
    }

    pub async fn set_bytes(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        px: Option<i64>,
        ex: Option<i64>,
        nx: bool,
        xx: bool,
    ) -> Result<bool, RespError> {
        let cmd = build_set_cmd(&key, &value, px, ex, nx, xx)?;
        let tracking = self
            .cache_for_key(&key)
            .map(|cache| (cache, cache.revision_for(&key)));
        let (resp, tracked) = match self.execute_cache_command(cmd, &key, false).await {
            Ok(pair) => pair,
            Err(err) => {
                if let Some((cache, _)) = tracking {
                    cache.evict_local(&key);
                }
                return Err(err);
            }
        };
        let success = resp.as_bool_ok().unwrap_or(false);
        if let Some((cache, revision)) = tracking {
            if success && tracked {
                let ttl_override = px
                    .and_then(|ms| u64::try_from(ms).ok())
                    .map(Duration::from_millis)
                    .or_else(|| {
                        ex.and_then(|s| u64::try_from(s).ok())
                            .map(Duration::from_secs)
                    });
                cache.write_through(revision, Bytes::from(key), Bytes::from(value), ttl_override);
            } else {
                cache.evict_local(&key);
            }
        }
        Ok(success)
    }

    pub async fn multi_key_int_cmd(
        &self,
        op: &str,
        keys: Vec<Vec<u8>>,
        invalidate_cache: bool,
    ) -> Result<i64, RespError> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut cmd = Vec::with_capacity(1 + keys.len());
        cmd.push(op.as_bytes().to_vec());
        cmd.extend(keys.iter().cloned());
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let read_only = op.eq_ignore_ascii_case("EXISTS");
        let res = self.execute_command_routed(cmd, &key_refs, read_only).await;
        if invalidate_cache {
            self.invalidate_local_cache_keys(&keys);
        }
        res?.as_i64()
            .ok_or_else(|| RespError::data(format!("Expected integer reply from {op}")))
    }

    pub async fn single_key_int_arg_cmd(
        &self,
        op: &str,
        key: Vec<u8>,
        arg: Option<i64>,
        read_only: bool,
    ) -> Result<i64, RespError> {
        let mut cmd = vec![op.as_bytes().to_vec(), key.clone()];
        if let Some(n) = arg {
            cmd.push(n.to_string().into_bytes());
        }
        let key_refs = [key.as_slice()];
        let res = self.execute_command_routed(cmd, &key_refs, read_only).await;
        if !read_only && let Some(cache) = &self.tracking_cache {
            cache.evict_local(&key);
        }
        res?.as_i64()
            .ok_or_else(|| RespError::data(format!("Expected integer reply from {op}")))
    }

    pub async fn ping(&self) -> Result<bool, RespError> {
        let cmd = vec![b"PING".to_vec()];
        let resp = self.execute_command_routed(cmd, &[], true).await?;
        match resp.unattributed() {
            RespValue::SimpleString(b) | RespValue::BulkString(b) => {
                Ok(b.eq_ignore_ascii_case(b"PONG") || b.eq_ignore_ascii_case(b"OK"))
            }
            _ => Ok(true),
        }
    }

    pub async fn flushdb(&self, asynchronous: bool) -> Result<bool, RespError> {
        self.ensure_open()?;
        let mut cmd = vec![b"FLUSHDB".to_vec()];
        if asynchronous {
            cmd.push(b"ASYNC".to_vec());
        }
        let res = if self.config.cluster_enabled {
            let topo = self.ensure_cluster_topology().await?;
            let mut evict_guard = CacheEvictOnDrop::new(self.tracking_cache.as_deref());
            let mut out = Ok(());
            for ep in topo.primary_nodes() {
                if let Err(err) = self.execute_on_specific_endpoint(&ep, cmd.clone()).await {
                    out = Err(err);
                    break;
                }
            }
            evict_guard.disarm();
            out
        } else {
            self.execute_command_routed(cmd, &[], false)
                .await
                .map(|_| ())
        };
        if let Some(ref cache) = self.tracking_cache {
            cache.evict_local_all();
        }
        res.map(|()| true)
    }

    pub async fn publish(&self, channel: &str, message: Vec<u8>) -> Result<i64, RespError> {
        let cmd = vec![b"PUBLISH".to_vec(), channel.as_bytes().to_vec(), message];
        let resp = self.execute_command_routed(cmd, &[], false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from PUBLISH"))
    }

    pub async fn spublish(&self, shard_channel: &str, message: Vec<u8>) -> Result<i64, RespError> {
        let ch_bytes = shard_channel.as_bytes().to_vec();
        let cmd = vec![b"SPUBLISH".to_vec(), ch_bytes.clone(), message];
        let key_refs = [ch_bytes.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from SPUBLISH"))
    }

    pub async fn scan(
        &self,
        cursor: u64,
        match_pattern: Option<String>,
        count: Option<u64>,
    ) -> Result<(u64, Vec<Bytes>), RespError> {
        let cmd = build_scan_cmd(cursor, match_pattern.as_deref(), count);
        let resp = self.execute_command_routed(cmd, &[], false).await?;
        parse_scan_reply(resp)
    }

    pub async fn scan_unlink_prefix(&self, prefix: Vec<u8>, count: u64) -> Result<i64, RespError> {
        self.ensure_open()?;
        let mut pattern = prefix;
        pattern.push(b'*');
        let pattern_str = String::from_utf8_lossy(&pattern).into_owned();
        let mut collected: Vec<Vec<u8>> = Vec::new();

        if self.config.cluster_enabled {
            let topo = self.ensure_cluster_topology().await?;
            for ep in topo.primary_nodes() {
                let mut cursor = 0u64;
                loop {
                    let cmd = build_scan_cmd(cursor, Some(&pattern_str), Some(count));
                    let resp = self.execute_on_specific_endpoint(&ep, cmd).await?;
                    let (next_cursor, batch) = parse_scan_reply(resp)?;
                    collected.extend(batch.into_iter().map(|b| b.to_vec()));
                    cursor = next_cursor;
                    if cursor == 0 {
                        break;
                    }
                }
            }
        } else {
            let mut cursor = 0u64;
            loop {
                let (next_cursor, batch) = self
                    .scan(cursor, Some(pattern_str.clone()), Some(count))
                    .await?;
                collected.extend(batch.into_iter().map(|b| b.to_vec()));
                cursor = next_cursor;
                if cursor == 0 {
                    break;
                }
            }
        }

        if collected.is_empty() {
            return Ok(0);
        }

        let mut deleted = 0i64;
        if self.config.cluster_enabled {
            let mut by_slot: HashMap<u16, Vec<Vec<u8>>> = HashMap::new();
            for key in collected {
                let slot = hash_slot(&key);
                by_slot.entry(slot).or_default().push(key);
            }
            for (_slot, slot_keys) in by_slot {
                for chunk in slot_keys.chunks(128) {
                    deleted += self
                        .multi_key_int_cmd("UNLINK", chunk.to_vec(), true)
                        .await?;
                }
            }
        } else {
            for chunk in collected.chunks(128) {
                deleted += self
                    .multi_key_int_cmd("UNLINK", chunk.to_vec(), true)
                    .await?;
            }
        }
        Ok(deleted)
    }

    pub async fn script_load(&self, script: Vec<u8>) -> Result<String, RespError> {
        let cmd = vec![b"SCRIPT".to_vec(), b"LOAD".to_vec(), script];
        if self.config.cluster_enabled {
            let topo = self.ensure_cluster_topology().await?;
            let mut last_sha = String::new();
            for ep in topo.primary_nodes() {
                let resp = self.execute_on_specific_endpoint(&ep, cmd.clone()).await?;
                last_sha = resp
                    .as_str()
                    .map(std::borrow::Cow::into_owned)
                    .ok_or_else(|| RespError::data("SCRIPT LOAD returned non-string SHA1"))?;
            }
            if last_sha.is_empty() {
                let resp = self.execute_command_routed(cmd, &[], false).await?;
                last_sha = resp
                    .as_str()
                    .map(std::borrow::Cow::into_owned)
                    .ok_or_else(|| RespError::data("SCRIPT LOAD returned non-string SHA1"))?;
            }
            Ok(last_sha)
        } else {
            let resp = self.execute_command_routed(cmd, &[], false).await?;
            resp.as_str()
                .map(std::borrow::Cow::into_owned)
                .ok_or_else(|| RespError::data("SCRIPT LOAD returned non-string SHA1"))
        }
    }

    pub async fn eval_with_fallback(
        &self,
        script: Vec<u8>,
        keys: Vec<Vec<u8>>,
        args: Vec<Vec<u8>>,
    ) -> Result<RespValue, RespError> {
        let sha1 = sha1_hex(&script);
        self.evalsha_with_optional_fallback(sha1, keys, args, Some(script))
            .await
    }

    pub async fn evalsha_with_optional_fallback(
        &self,
        sha1: String,
        keys: Vec<Vec<u8>>,
        args: Vec<Vec<u8>>,
        fallback_script: Option<Vec<u8>>,
    ) -> Result<RespValue, RespError> {
        self.ensure_open()?;
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        if self.config.cluster_enabled {
            validate_cluster_keys_same_slot(&key_refs)?;
        }
        let sha_cmd = build_script_exec_cmd("EVALSHA", sha1.as_bytes(), &keys, &args);
        let reply = match self.execute_command_routed(sha_cmd, &key_refs, false).await {
            Ok(val) => Ok(val),
            Err(err) if err.is_noscript() => {
                if let Some(script_bytes) = fallback_script {
                    let eval_cmd = build_script_exec_cmd("EVAL", &script_bytes, &keys, &args);
                    self.execute_command_routed(eval_cmd, &key_refs, false)
                        .await
                } else {
                    return Err(err);
                }
            }
            Err(err) => Err(err),
        };
        // Lua scripts do not roll back writes on runtime error and can mutate undeclared keys.
        if let Some(cache) = &self.tracking_cache {
            cache.evict_local_all();
        }
        reply
    }

    /// Execute an arbitrary raw RESP command, classifying cluster key routing automatically.
    pub async fn execute_raw_command(&self, cmd: Vec<Vec<u8>>) -> Result<RespValue, RespError> {
        if cmd.is_empty() {
            return Err(RespError::programming(
                "execute_command requires a command name",
            ));
        }
        self.ensure_open()?;
        let (keys, read_only) = classify_generic_command(&cmd[0], &cmd);
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let may_invalidate = !read_only && command_may_invalidate_cache(&cmd);
        let single_set = cmd[0].eq_ignore_ascii_case(b"SET");
        let reply = self.execute_command_routed(cmd, &key_refs, read_only).await;
        if may_invalidate && let Some(cache) = &self.tracking_cache {
            // Generic routing only identifies the first key. Unknown commands
            // can change additional keys, including through scripts.
            if single_set {
                self.invalidate_local_cache_keys(&keys);
            } else {
                cache.evict_local_all();
            }
        }
        reply
    }

    /// Execute a list of raw commands as a pipeline (`atomic = true` wraps in `MULTI`/`EXEC`).
    pub async fn execute_raw_pipeline(
        &self,
        commands: Vec<Vec<Vec<u8>>>,
        atomic: bool,
    ) -> Result<Vec<RespValue>, RespError> {
        let queued: Vec<QueuedCommand> = commands
            .into_iter()
            .filter(|c| !c.is_empty())
            .map(|args| {
                let (keys, read_only) = classify_generic_command(&args[0], &args);
                QueuedCommand {
                    args,
                    keys,
                    read_only,
                    decoder: PipelineDecoder::GenericPy,
                }
            })
            .collect();
        let paired = self.execute_pipeline_commands(queued, atomic).await?;
        Ok(paired.into_iter().map(|(_, v)| v).collect())
    }

    // --- Stream & Sorted Set High-Level Helpers ---

    pub async fn xgroup_create(
        &self,
        key: Vec<u8>,
        group: &str,
        id: &str,
        mkstream: bool,
        ignore_busy: bool,
    ) -> Result<bool, RespError> {
        let cmd = build_xgroup_create(&key, group, id, mkstream);
        let key_refs = [key.as_slice()];
        match self.execute_command_routed(cmd, &key_refs, false).await {
            Ok(resp) => Ok(resp.as_bool_ok().unwrap_or(true)),
            Err(err) if ignore_busy && err.message.contains("BUSYGROUP") => Ok(false),
            Err(err) => Err(err),
        }
    }

    pub async fn xadd(
        &self,
        key: Vec<u8>,
        fields: &[(Vec<u8>, Vec<u8>)],
        id: &str,
        maxlen: Option<u64>,
        approximate: bool,
        nomkstream: bool,
    ) -> Result<Bytes, RespError> {
        let cmd = build_xadd(&key, fields, id, maxlen, approximate, nomkstream)?;
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_bytes()
            .map(Bytes::copy_from_slice)
            .ok_or_else(|| RespError::data("XADD returned non-string entry id"))
    }

    pub async fn xreadgroup(
        &self,
        group: &str,
        consumer: &str,
        streams: &[(Vec<u8>, String)],
        count: Option<u64>,
        block_ms: Option<u64>,
        noack: bool,
    ) -> Result<RespValue, RespError> {
        let cmd = build_xreadgroup(group, consumer, streams, count, block_ms, noack)?;
        let key_refs: Vec<&[u8]> = streams.iter().map(|(k, _)| k.as_slice()).collect();
        self.execute_command_routed(cmd, &key_refs, false).await
    }

    pub async fn xack(&self, key: Vec<u8>, group: &str, ids: &[String]) -> Result<i64, RespError> {
        let cmd = build_xack(&key, group, ids)?;
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from XACK"))
    }

    pub async fn xautoclaim(
        &self,
        key: Vec<u8>,
        group: &str,
        consumer: &str,
        min_idle_ms: u64,
        start_id: &str,
        count: Option<u64>,
        justid: bool,
    ) -> Result<RespValue, RespError> {
        let cmd = build_xautoclaim(&key, group, consumer, min_idle_ms, start_id, count, justid);
        let key_refs = [key.as_slice()];
        self.execute_command_routed(cmd, &key_refs, false).await
    }

    pub async fn xrange(
        &self,
        key: Vec<u8>,
        min: &str,
        max: &str,
        count: Option<u64>,
    ) -> Result<RespValue, RespError> {
        let cmd = build_xrange(&key, min, max, count);
        let key_refs = [key.as_slice()];
        self.execute_command_routed(cmd, &key_refs, true).await
    }

    pub async fn xdel(&self, key: Vec<u8>, ids: &[String]) -> Result<i64, RespError> {
        let cmd = build_xdel(&key, ids)?;
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from XDEL"))
    }

    pub async fn zadd(
        &self,
        key: Vec<u8>,
        members: &[(Vec<u8>, f64)],
        nx: bool,
        xx: bool,
        gt: bool,
        lt: bool,
        ch: bool,
    ) -> Result<i64, RespError> {
        let cmd = build_zadd(&key, members, nx, xx, gt, lt, ch)?;
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from ZADD"))
    }

    pub async fn zrangebyscore(
        &self,
        key: Vec<u8>,
        min: &str,
        max: &str,
        withscores: bool,
        offset: Option<u64>,
        count: Option<u64>,
    ) -> Result<RespValue, RespError> {
        let cmd = build_zrangebyscore(&key, min, max, withscores, offset, count);
        let key_refs = [key.as_slice()];
        self.execute_command_routed(cmd, &key_refs, true).await
    }

    pub async fn zrem(&self, key: Vec<u8>, members: &[Vec<u8>]) -> Result<i64, RespError> {
        if members.is_empty() {
            return Ok(0);
        }
        let cmd = build_zrem(&key, members);
        let key_refs = [key.as_slice()];
        let resp = self.execute_command_routed(cmd, &key_refs, false).await?;
        resp.as_i64()
            .ok_or_else(|| RespError::data("Expected integer from ZREM"))
    }

    /// Execute a pipeline batch honoring transactions (`MULTI`/`EXEC`) or Cluster per-node batching.
    pub async fn execute_pipeline_commands(
        &self,
        commands: Vec<QueuedCommand>,
        transaction: bool,
    ) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
        self.ensure_open()?;
        if commands.is_empty() {
            return Ok(Vec::new());
        }

        if self.config.cluster_enabled {
            let all_keys: Vec<&[u8]> = commands
                .iter()
                .flat_map(|c| c.keys.iter().map(Vec::as_slice))
                .collect();
            if transaction {
                validate_cluster_keys_same_slot(&all_keys)?;
                return self.execute_cluster_transactional_pipeline(commands).await;
            }
            return self.execute_cluster_pipeline(commands).await;
        }

        self.execute_standalone_pipeline(commands, transaction)
            .await
    }

    async fn execute_standalone_pipeline(
        &self,
        commands: Vec<QueuedCommand>,
        transaction: bool,
    ) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
        let mut wire_cmds = Vec::with_capacity(commands.len() + if transaction { 2 } else { 0 });
        if transaction {
            wire_cmds.push(vec![b"MULTI".to_vec()]);
        }
        for c in &commands {
            wire_cmds.push(c.args.clone());
        }
        if transaction {
            wire_cmds.push(vec![b"EXEC".to_vec()]);
        }

        let batch_res = match self.send_standalone_batch(&wire_cmds).await {
            Ok(r) => Ok(r),
            Err(err) if self.config.sentinel_service_name.is_some() && should_failover(&err) => {
                if self.config.shared_pubsub_socket {
                    self.pubsub_mux.reset_connection().await;
                }
                self.abort_resp2_redirects();
                {
                    let mut guard = self.sentinel_primary.write().await;
                    *guard = None;
                }
                {
                    let mut pools = self.pools.lock().await;
                    pools.remove("standalone");
                }
                match self.discover_sentinel_primary().await {
                    Ok(_) => self.send_standalone_batch(&wire_cmds).await,
                    Err(discover_err) => Err(discover_err),
                }
            }
            Err(err) => Err(err),
        };

        self.invalidate_pipeline_writes(&commands);

        extract_pipeline_results(commands, batch_res?, transaction)
    }

    async fn send_standalone_batch(
        &self,
        wire_cmds: &[Vec<Vec<u8>>],
    ) -> Result<Vec<RespValue>, RespError> {
        if self.config.shared_pubsub_socket {
            return self.pubsub_mux.execute_batch(self, wire_cmds).await;
        }
        let mut conn = self.checkout_connection(&PoolRoute::Standalone).await?;
        let res = conn.execute_batch(wire_cmds).await;
        if res.is_ok() || !res.as_ref().is_err_and(is_connection_broken) {
            self.return_connection(PoolRoute::Standalone, conn).await;
        }
        res
    }

    async fn execute_cluster_transactional_pipeline(
        &self,
        commands: Vec<QueuedCommand>,
    ) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
        let topo = self.ensure_cluster_topology().await?;
        let first_slot = commands
            .iter()
            .find_map(|c| c.keys.first().map(|k| hash_slot(k)));
        let ep = first_slot
            .and_then(|s| topo.route_for_slot(s, false, false).map(|(e, _)| e))
            .or_else(|| topo.any_primary())
            .ok_or_else(|| RespError::operational("No cluster node available", true))?;

        let mut wire_cmds = Vec::with_capacity(commands.len() + 2);
        wire_cmds.push(vec![b"MULTI".to_vec()]);
        for c in &commands {
            wire_cmds.push(c.args.clone());
        }
        wire_cmds.push(vec![b"EXEC".to_vec()]);

        let route = PoolRoute::Endpoint {
            host: ep.host,
            port: ep.port,
            is_replica: false,
        };
        let mut conn = self.checkout_connection(&route).await?;
        let replies = conn.execute_batch(&wire_cmds).await;
        if replies.is_ok() || !replies.as_ref().is_err_and(is_connection_broken) {
            self.return_connection(route, conn).await;
        }
        self.invalidate_pipeline_writes(&commands);
        let raw_replies = replies?;
        extract_pipeline_results(commands, raw_replies, true)
    }

    async fn execute_cluster_pipeline(
        &self,
        commands: Vec<QueuedCommand>,
    ) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
        let topo = self.ensure_cluster_topology().await?;
        let mut slot_checks = Vec::with_capacity(commands.len());
        for c in &commands {
            let key_refs: Vec<&[u8]> = c.keys.iter().map(Vec::as_slice).collect();
            let slot = validate_cluster_keys_same_slot(&key_refs)?;
            slot_checks.push(slot);
        }

        let mut groups: HashMap<String, (ClusterNodeEndpoint, bool, Vec<usize>)> = HashMap::new();
        for (idx, (cmd, slot)) in commands.iter().zip(slot_checks.iter()).enumerate() {
            let (ep, is_replica) = slot
                .and_then(|s| topo.route_for_slot(s, cmd.read_only, self.config.read_from_replicas))
                .or_else(|| topo.any_primary().map(|p| (p, false)))
                .ok_or_else(|| RespError::operational("No cluster shard found", true))?;
            let key = format!("{}:{}:{}", ep.host, ep.port, is_replica);
            groups
                .entry(key)
                .or_insert_with(|| (ep, is_replica, Vec::new()))
                .2
                .push(idx);
        }

        let may_invalidate = commands
            .iter()
            .any(|cmd| !cmd.read_only && command_may_invalidate_cache(&cmd.args));
        let mut evict_guard = CacheEvictOnDrop::new(if may_invalidate {
            self.tracking_cache.as_deref()
        } else {
            None
        });
        let mut results: Vec<Option<(PipelineDecoder, RespValue)>> = vec![None; commands.len()];
        let run_res: Result<(), RespError> = async {
            for (_gkey, (ep, is_replica, indices)) in groups {
                let wire_cmds: Vec<Vec<Vec<u8>>> =
                    indices.iter().map(|&i| commands[i].args.clone()).collect();
                let route = PoolRoute::Endpoint {
                    host: ep.host,
                    port: ep.port,
                    is_replica,
                };
                let batch_res = {
                    let mut conn = self.checkout_connection(&route).await?;
                    let r = conn.execute_batch(&wire_cmds).await;
                    if r.is_ok() || !r.as_ref().is_err_and(is_connection_broken) {
                        self.return_connection(route, conn).await;
                    }
                    r
                };

                match batch_res {
                    Ok(replies) if replies.len() == indices.len() => {
                        for (&cmd_idx, reply) in indices.iter().zip(replies) {
                            if matches!(
                                reply.unattributed(),
                                RespValue::SimpleError(m) | RespValue::BulkError(m)
                                    if parse_cluster_redirect(m).is_some()
                            ) {
                                let cmd = &commands[cmd_idx];
                                let key_refs: Vec<&[u8]> =
                                    cmd.keys.iter().map(Vec::as_slice).collect();
                                let (redirected, _) = self
                                    .execute_cluster_single(
                                        cmd.args.clone(),
                                        &key_refs,
                                        cmd.read_only,
                                    )
                                    .await?;
                                results[cmd_idx] = Some((cmd.decoder.clone(), redirected));
                            } else {
                                results[cmd_idx] = Some((commands[cmd_idx].decoder.clone(), reply));
                            }
                        }
                    }
                    Ok(_) => {
                        return Err(RespError::data("Cluster pipeline reply count mismatch"));
                    }
                    Err(_) => {
                        for &cmd_idx in &indices {
                            let cmd = &commands[cmd_idx];
                            let key_refs: Vec<&[u8]> = cmd.keys.iter().map(Vec::as_slice).collect();
                            let (reply, _) = self
                                .execute_cluster_single(cmd.args.clone(), &key_refs, cmd.read_only)
                                .await?;
                            results[cmd_idx] = Some((cmd.decoder.clone(), reply));
                        }
                    }
                }
            }
            Ok(())
        }
        .await;

        evict_guard.disarm();
        self.invalidate_pipeline_writes(&commands);
        run_res?;

        let mut out = Vec::with_capacity(commands.len());
        for slot_res in results {
            out.push(slot_res.ok_or_else(|| RespError::data("Missing cluster pipeline reply"))?);
        }
        Ok(out)
    }
}

fn should_failover(err: &RespError) -> bool {
    is_connection_broken(err)
        || matches!(
            err.code.as_deref(),
            Some("READONLY" | "MASTERDOWN" | "CLUSTERDOWN" | "LOADING")
        )
}

fn is_connection_broken(err: &RespError) -> bool {
    err.kind == RespErrorKind::ConnectionFailure
}

fn resp_target_key(target: &RespTarget) -> String {
    match target {
        RespTarget::Tcp { host, port } => format!("tcp:{host}:{port}"),
        RespTarget::Unix { path } => format!("unix:{}", path.display()),
    }
}

fn parse_client_id(val: &RespValue) -> Result<u64, RespError> {
    match val.unattributed() {
        RespValue::Integer(id) if *id >= 0 => Ok(*id as u64),
        other => {
            if let Some(bytes) = other.as_bytes()
                && let Ok(s) = std::str::from_utf8(bytes)
                && let Ok(id) = s.trim().parse::<u64>()
            {
                return Ok(id);
            }
            Err(RespError::data(format!(
                "Unexpected CLIENT ID reply: {other:?}"
            )))
        }
    }
}

/// Build `SCAN <cursor> [MATCH <pattern>] [COUNT <n>]`.
#[must_use]
pub fn build_scan_cmd(
    cursor: u64,
    match_pattern: Option<&str>,
    count: Option<u64>,
) -> Vec<Vec<u8>> {
    let mut cmd = vec![b"SCAN".to_vec(), cursor.to_string().into_bytes()];
    if let Some(pat) = match_pattern {
        cmd.push(b"MATCH".to_vec());
        cmd.push(pat.as_bytes().to_vec());
    }
    if let Some(c) = count {
        cmd.push(b"COUNT".to_vec());
        cmd.push(c.to_string().into_bytes());
    }
    cmd
}

fn parse_scan_reply(resp: RespValue) -> Result<(u64, Vec<Bytes>), RespError> {
    let val = resp.into_result()?;
    let Some(parts) = val.as_slice() else {
        return Err(RespError::data("Unexpected non-array SCAN response"));
    };
    if parts.len() < 2 {
        return Err(RespError::data("SCAN response truncated"));
    }
    let next_cursor = parts[0]
        .as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| parts[0].as_i64().and_then(|n| u64::try_from(n).ok()))
        .ok_or_else(|| RespError::data("Invalid cursor in SCAN reply"))?;
    let mut keys = Vec::new();
    if let Some(items) = parts[1].as_slice() {
        keys.reserve(items.len());
        for item in items {
            if let Some(raw) = item.as_bytes() {
                keys.push(Bytes::copy_from_slice(raw));
            }
        }
    }
    Ok((next_cursor, keys))
}

/// Build `EVAL` or `EVALSHA` command arguments.
#[must_use]
pub fn build_script_exec_cmd(
    op: &str,
    script_or_sha: &[u8],
    keys: &[Vec<u8>],
    args: &[Vec<u8>],
) -> Vec<Vec<u8>> {
    let mut cmd = Vec::with_capacity(3 + keys.len() + args.len());
    cmd.push(op.as_bytes().to_vec());
    cmd.push(script_or_sha.to_vec());
    cmd.push(keys.len().to_string().into_bytes());
    cmd.extend(keys.iter().cloned());
    cmd.extend(args.iter().cloned());
    cmd
}

/// Build `HSET <key> <field> <value> ...`.
#[must_use]
pub fn build_hset_cmd(key: &[u8], pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<Vec<u8>> {
    let mut cmd = Vec::with_capacity(2 + pairs.len() * 2);
    cmd.push(b"HSET".to_vec());
    cmd.push(key.to_vec());
    for (f, v) in pairs {
        cmd.push(f.clone());
        cmd.push(v.clone());
    }
    cmd
}

/// Build `SET <key> <value> [PX ms | EX s] [NX | XX]`.
pub fn build_set_cmd(
    key: &[u8],
    value: &[u8],
    px: Option<i64>,
    ex: Option<i64>,
    nx: bool,
    xx: bool,
) -> Result<Vec<Vec<u8>>, RespError> {
    if nx && xx {
        return Err(RespError::programming(
            "SET NX and XX flags are mutually exclusive",
        ));
    }
    if px.is_some() && ex.is_some() {
        return Err(RespError::programming(
            "SET px and ex options are mutually exclusive",
        ));
    }
    let mut cmd = vec![b"SET".to_vec(), key.to_vec(), value.to_vec()];
    if let Some(ms) = px {
        cmd.push(b"PX".to_vec());
        cmd.push(ms.to_string().into_bytes());
    } else if let Some(secs) = ex {
        cmd.push(b"EX".to_vec());
        cmd.push(secs.to_string().into_bytes());
    }
    if nx {
        cmd.push(b"NX".to_vec());
    } else if xx {
        cmd.push(b"XX".to_vec());
    }
    Ok(cmd)
}

/// Classify a generic RESP command into `(cluster_routing_keys, read_only)`.
#[must_use]
pub fn classify_generic_command(cmd_name: &[u8], all_args: &[Vec<u8>]) -> (Vec<Vec<u8>>, bool) {
    let upper = String::from_utf8_lossy(cmd_name).to_ascii_uppercase();
    let keyless = matches!(
        upper.as_str(),
        "PING"
            | "INFO"
            | "CLIENT"
            | "CLUSTER"
            | "DBSIZE"
            | "FLUSHDB"
            | "FLUSHALL"
            | "SELECT"
            | "HELLO"
            | "ROLE"
            | "SCRIPT"
            | "SCAN"
            | "TIME"
            | "QUIT"
            | "ECHO"
            | "AUTH"
            | "SENTINEL"
            | "PUBLISH"
    );
    let keys = if keyless || all_args.len() < 2 {
        Vec::new()
    } else {
        vec![all_args[1].clone()]
    };
    (keys, is_read_only_command(cmd_name))
}

fn extract_pipeline_results(
    commands: Vec<QueuedCommand>,
    raw_replies: Vec<RespValue>,
    transaction: bool,
) -> Result<Vec<(PipelineDecoder, RespValue)>, RespError> {
    if !transaction {
        if raw_replies.len() != commands.len() {
            return Err(RespError::data(format!(
                "Pipeline reply count {} did not match sent commands {}",
                raw_replies.len(),
                commands.len()
            )));
        }
        return Ok(commands
            .into_iter()
            .zip(raw_replies)
            .map(|(c, r)| (c.decoder, r))
            .collect());
    }

    if raw_replies.len() != commands.len() + 2 {
        return Err(RespError::data("Transactional MULTI/EXEC reply truncated"));
    }
    for queued_ack in &raw_replies[..commands.len() + 1] {
        queued_ack.clone().into_result()?;
    }
    let exec_reply = raw_replies
        .into_iter()
        .last()
        .expect("MULTI/EXEC length checked")
        .into_result()?;
    if matches!(exec_reply, RespValue::Null) {
        return Err(RespError::operational(
            "Transactional EXEC aborted (WATCH conflict or EXECABORT)",
            true,
        ));
    }
    let RespValue::Array(exec_items) = exec_reply else {
        return Err(RespError::data("EXEC returned non-array reply"));
    };
    if exec_items.len() != commands.len() {
        return Err(RespError::data(format!(
            "EXEC result count {} did not match queued commands {}",
            exec_items.len(),
            commands.len()
        )));
    }
    Ok(commands
        .into_iter()
        .zip(exec_items)
        .map(|(c, r)| (c.decoder, r))
        .collect())
}

/// Shared PyO3 argument extraction, reply conversion, and pipeline queuing helpers.
#[cfg(feature = "pyo3")]
pub mod py_helpers {
    use std::collections::HashMap;
    use std::sync::Arc;

    use pyo3::exceptions::PyTypeError;
    use pyo3::prelude::*;
    use pyo3::types::{
        PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMemoryView, PySequence,
        PyString, PyTuple,
    };

    use super::{
        PipelineDecoder, QueuedCommand, RespEngine, SyncMutex, build_hset_cmd,
        build_script_exec_cmd, build_set_cmd, classify_generic_command,
    };
    use crate::codec::{
        RespValue, build_hash_expire_cmd, build_hash_field_query_cmd, decode_int_list, resp_to_py,
    };
    use crate::error::RespError;
    use crate::pubsub::extract_string_args;
    use crate::streams::{build_xack, build_xadd, build_xdel, build_zadd};

    pub fn slot_map_to_py_dict(
        py: Python<'_>,
        map: HashMap<u16, (String, u16)>,
    ) -> PyResult<Py<PyAny>> {
        let dict = PyDict::new(py);
        for (slot, (host, port)) in map {
            let tuple = (host, port).into_pyobject(py)?;
            dict.set_item(slot, tuple)?;
        }
        Ok(dict.into_any().unbind())
    }

    pub fn decode_hgetall_py(py: Python<'_>, resp: RespValue) -> PyResult<Py<PyAny>> {
        let val = resp.into_result().map_err(|e| e.to_py_err(py))?;
        let dict = PyDict::new(py);
        match val {
            RespValue::Map(pairs) => {
                for (k, v) in pairs {
                    if let (Some(kb), Some(vb)) = (k.as_bytes(), v.as_bytes()) {
                        dict.set_item(PyBytes::new(py, kb), PyBytes::new(py, vb))?;
                    }
                }
            }
            RespValue::Array(items) => {
                for [k, v] in items.as_chunks::<2>().0 {
                    if let (Some(kb), Some(vb)) = (k.as_bytes(), v.as_bytes()) {
                        dict.set_item(PyBytes::new(py, kb), PyBytes::new(py, vb))?;
                    }
                }
            }
            RespValue::Null => {}
            other => {
                return Err(
                    RespError::data(format!("Unexpected HGETALL response: {other:?}"))
                        .to_py_err(py),
                );
            }
        }
        Ok(dict.into_any().unbind())
    }

    pub fn decode_pipeline_py(
        py: Python<'_>,
        items: Vec<(PipelineDecoder, RespValue)>,
    ) -> PyResult<Py<PyAny>> {
        let list = PyList::empty(py);
        for (decoder, resp) in items {
            let obj = match decoder {
                PipelineDecoder::BoolOk => {
                    let v = resp.into_result().map_err(|e| e.to_py_err(py))?;
                    PyBool::new(py, v.as_bool_ok().unwrap_or(false))
                        .to_owned()
                        .into_any()
                        .unbind()
                }
                PipelineDecoder::Int => {
                    let v = resp.into_result().map_err(|e| e.to_py_err(py))?;
                    let n = v.as_i64().ok_or_else(|| {
                        RespError::data("Expected integer reply inside pipeline").to_py_err(py)
                    })?;
                    n.into_pyobject(py)?.into_any().unbind()
                }
                PipelineDecoder::BytesOrNone => {
                    let v = resp.into_result().map_err(|e| e.to_py_err(py))?;
                    if matches!(v, RespValue::Null) {
                        py.None()
                    } else if let Some(b) = v.as_bytes() {
                        PyBytes::new(py, b).into_any().unbind()
                    } else {
                        py.None()
                    }
                }
                PipelineDecoder::HGetAllDict => decode_hgetall_py(py, resp)?,
                PipelineDecoder::IntList => {
                    let ints = decode_int_list(resp).map_err(|e| e.to_py_err(py))?;
                    ints.into_pyobject(py)?.into_any().unbind()
                }
                PipelineDecoder::StringOrBytes => {
                    let v = resp.into_result().map_err(|e| e.to_py_err(py))?;
                    if matches!(v, RespValue::Null) {
                        py.None()
                    } else if let Some(s) = v.as_str() {
                        s.as_ref().into_pyobject(py)?.into_any().unbind()
                    } else {
                        py.None()
                    }
                }
                PipelineDecoder::GenericPy => resp_to_py(py, resp)?,
            };
            list.append(obj)?;
        }
        Ok(list.into_any().unbind())
    }

    pub fn extract_bytes_arg(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
        if obj.is_instance_of::<PyString>() {
            return Ok(obj.cast::<PyString>()?.to_str()?.as_bytes().to_vec());
        }
        if obj.is_instance_of::<PyBytes>() {
            return Ok(obj.cast::<PyBytes>()?.as_bytes().to_vec());
        }
        obj.extract::<Vec<u8>>()
    }

    pub fn extract_command_arg(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
        if obj.is_instance_of::<PyString>() {
            return Ok(obj.cast::<PyString>()?.to_str()?.as_bytes().to_vec());
        }
        if obj.is_instance_of::<PyBytes>() {
            return Ok(obj.cast::<PyBytes>()?.as_bytes().to_vec());
        }
        if obj.is_instance_of::<PyInt>() && !obj.is_instance_of::<PyBool>() {
            return Ok(obj.extract::<i64>()?.to_string().into_bytes());
        }
        if obj.is_instance_of::<PyFloat>() {
            return Ok(obj.extract::<f64>()?.to_string().into_bytes());
        }
        obj.extract::<Vec<u8>>()
    }

    /// Permissive Python-to-RESP byte serializer preserving `_redis` coercion semantics.
    pub fn py_to_redis_arg(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
        if let Ok(bytes) = obj.cast::<PyBytes>() {
            Ok(bytes.as_bytes().to_vec())
        } else if let Ok(s) = obj.cast::<PyString>() {
            Ok(s.to_str()?.as_bytes().to_vec())
        } else if let Ok(b) = obj.cast::<PyBool>() {
            Ok(if b.is_true() {
                b"1".to_vec()
            } else {
                b"0".to_vec()
            })
        } else if let Ok(i) = obj.cast::<PyInt>() {
            let val: i64 = i.extract()?;
            Ok(val.to_string().into_bytes())
        } else if let Ok(f) = obj.cast::<PyFloat>() {
            let val: f64 = f.extract()?;
            Ok(val.to_string().into_bytes())
        } else if obj.is_none() {
            Ok(Vec::new())
        } else {
            let s = obj.str()?;
            Ok(s.to_str()?.as_bytes().to_vec())
        }
    }

    /// Convert a Python iterable of Redis arguments into byte vectors.
    pub fn py_seq_to_redis_args(seq: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
        let mut args = Vec::new();
        for item in seq.try_iter()? {
            let item = item?;
            args.push(py_to_redis_arg(&item)?);
        }
        Ok(args)
    }

    pub fn parse_redis_fields(fields: &Bound<'_, PyAny>) -> PyResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        if let Ok(dict) = fields.cast::<PyDict>() {
            for (k, v) in dict.iter() {
                out.push((py_to_redis_arg(&k)?, py_to_redis_arg(&v)?));
            }
        } else if let Ok(seq) = fields.cast::<PySequence>() {
            for item in seq.try_iter()? {
                let item = item?;
                if let Ok(tuple) = item.cast::<PyTuple>()
                    && tuple.len() >= 2
                {
                    let k = py_to_redis_arg(&tuple.get_item(0)?)?;
                    let v = py_to_redis_arg(&tuple.get_item(1)?)?;
                    out.push((k, v));
                }
            }
        }
        Ok(out)
    }

    pub fn parse_redis_zadd_mapping(mapping: &Bound<'_, PyAny>) -> PyResult<Vec<(Vec<u8>, f64)>> {
        let mut out = Vec::new();
        if let Ok(dict) = mapping.cast::<PyDict>() {
            for (k, v) in dict.iter() {
                let member_bytes = py_to_redis_arg(&k)?;
                let score: f64 = v.extract()?;
                out.push((member_bytes, score));
            }
        }
        Ok(out)
    }

    pub fn parse_redis_streams_arg(
        streams_obj: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<(Vec<u8>, String)>> {
        let mut out = Vec::new();
        if let Ok(dict) = streams_obj.cast::<PyDict>() {
            for (k, v) in dict.iter() {
                let stream_name = k.str()?.to_str()?.as_bytes().to_vec();
                let id = v.str()?.to_str()?.to_string();
                out.push((stream_name, id));
            }
        } else if let Ok(seq) = streams_obj.cast::<PySequence>() {
            for item in seq.try_iter()? {
                let item = item?;
                if let Ok(tuple) = item.cast::<PyTuple>()
                    && tuple.len() >= 2
                {
                    let s = tuple.get_item(0)?.str()?.to_str()?.as_bytes().to_vec();
                    let id = tuple.get_item(1)?.str()?.to_str()?.to_string();
                    out.push((s, id));
                }
            }
        }
        Ok(out)
    }

    pub fn extract_bytes_list(seq: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
        if seq.is_instance_of::<PyString>() || seq.is_instance_of::<PyBytes>() {
            return Err(PyTypeError::new_err(
                "Expected sequence of bytes or str keys",
            ));
        }
        let items = seq.extract::<Vec<Bound<'_, PyAny>>>()?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(extract_bytes_arg(&item)?);
        }
        Ok(out)
    }

    pub fn extract_command_arg_list(seq: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
        if seq.is_instance_of::<PyString>()
            || seq.is_instance_of::<PyBytes>()
            || seq.is_instance_of::<PyByteArray>()
            || seq.is_instance_of::<PyMemoryView>()
        {
            return Err(PyTypeError::new_err(
                "Expected sequence of bytes, str, int, or float arguments",
            ));
        }
        let items = seq.extract::<Vec<Bound<'_, PyAny>>>()?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(extract_command_arg(&item)?);
        }
        Ok(out)
    }

    pub fn extract_varargs_bytes(args: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
        let items = args.extract::<Vec<Bound<'_, PyAny>>>()?;
        if items.len() == 1
            && !items[0].is_instance_of::<PyString>()
            && !items[0].is_instance_of::<PyBytes>()
            && items[0].cast::<PySequence>().is_ok()
        {
            return extract_bytes_list(&items[0]);
        }
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(extract_bytes_arg(&item)?);
        }
        Ok(out)
    }

    pub fn extract_pairs_bytes(
        py: Python<'_>,
        mapping: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        if let Ok(dict) = mapping.cast::<PyDict>() {
            for (k, v) in dict.iter() {
                out.push((extract_bytes_arg(&k)?, extract_bytes_arg(&v)?));
            }
        } else if let Ok(items_iter) = mapping.call_method0("items") {
            for entry in items_iter.try_iter()? {
                let pair = entry?;
                let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair.extract()?;
                out.push((extract_bytes_arg(&k)?, extract_bytes_arg(&v)?));
            }
        } else {
            for entry in mapping.try_iter()? {
                let pair = entry?;
                let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair.extract()?;
                out.push((extract_bytes_arg(&k)?, extract_bytes_arg(&v)?));
            }
        }
        if out.is_empty() {
            return Err(RespError::programming("Field mapping cannot be empty").to_py_err(py));
        }
        Ok(out)
    }

    pub fn extract_hset_pairs(
        py: Python<'_>,
        mapping_or_field: &Bound<'_, PyAny>,
        value: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if let Some(val_obj) = value {
            return Ok(vec![(
                extract_bytes_arg(mapping_or_field)?,
                extract_bytes_arg(val_obj)?,
            )]);
        }
        extract_pairs_bytes(py, mapping_or_field)
    }

    pub fn extract_streams_arg(streams: &Bound<'_, PyAny>) -> PyResult<Vec<(Vec<u8>, String)>> {
        let mut out = Vec::new();
        if let Ok(dict) = streams.cast::<PyDict>() {
            for (k, v) in dict.iter() {
                out.push((extract_bytes_arg(&k)?, v.extract::<String>()?));
            }
        } else if let Ok(items_iter) = streams.call_method0("items") {
            for entry in items_iter.try_iter()? {
                let pair = entry?;
                let (k, v): (Bound<'_, PyAny>, String) = pair.extract()?;
                out.push((extract_bytes_arg(&k)?, v));
            }
        } else {
            for entry in streams.try_iter()? {
                let pair = entry?;
                let (k, v): (Bound<'_, PyAny>, String) = pair.extract()?;
                out.push((extract_bytes_arg(&k)?, v));
            }
        }
        Ok(out)
    }

    pub fn extract_zadd_members(
        py: Python<'_>,
        members: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<(Vec<u8>, f64)>> {
        let mut out = Vec::new();
        if let Ok(dict) = members.cast::<PyDict>() {
            for (k, v) in dict.iter() {
                out.push((extract_bytes_arg(&k)?, v.extract::<f64>()?));
            }
        } else if let Ok(items_iter) = members.call_method0("items") {
            for entry in items_iter.try_iter()? {
                let pair = entry?;
                let (k, v): (Bound<'_, PyAny>, f64) = pair.extract()?;
                out.push((extract_bytes_arg(&k)?, v));
            }
        } else {
            for entry in members.try_iter()? {
                let pair = entry?;
                let (k, v): (Bound<'_, PyAny>, f64) = pair.extract()?;
                out.push((extract_bytes_arg(&k)?, v));
            }
        }
        if out.is_empty() {
            return Err(
                RespError::programming("ZADD requires at least one score/member pair")
                    .to_py_err(py),
            );
        }
        Ok(out)
    }

    pub fn parse_optional_keys(keys: Option<Bound<'_, PyAny>>) -> PyResult<Option<Vec<Vec<u8>>>> {
        match keys {
            None => Ok(None),
            Some(k) if k.is_none() => Ok(None),
            Some(k) => {
                let mut out = Vec::new();
                for item in k.try_iter()? {
                    let item = item?;
                    if let Ok(bytes) = item.extract::<&[u8]>() {
                        out.push(bytes.to_vec());
                    } else if let Ok(s) = item.extract::<&str>() {
                        out.push(s.as_bytes().to_vec());
                    } else {
                        return Err(PyTypeError::new_err("keys must contain str or bytes"));
                    }
                }
                Ok(Some(out))
            }
        }
    }

    /// Mutable interior command queue shared by sync and async pipeline classes.
    pub struct PipelineBuilder {
        pub engine: Arc<RespEngine>,
        pub transaction: bool,
        queue: SyncMutex<Vec<QueuedCommand>>,
    }

    impl PipelineBuilder {
        #[must_use]
        pub fn new(engine: Arc<RespEngine>, transaction: bool) -> Self {
            Self {
                engine,
                transaction,
                queue: SyncMutex::new(Vec::new()),
            }
        }

        pub fn push(&self, cmd: QueuedCommand) {
            self.queue.lock().push(cmd);
        }

        #[must_use]
        pub fn len(&self) -> usize {
            self.queue.lock().len()
        }

        #[must_use]
        pub fn is_empty(&self) -> bool {
            self.queue.lock().is_empty()
        }

        pub fn clear(&self) {
            self.queue.lock().clear();
        }

        pub fn drain_all(&self) -> Vec<QueuedCommand> {
            let mut guard = self.queue.lock();
            std::mem::take(&mut *guard)
        }

        pub fn queue_get(&self, key: &Bound<'_, PyAny>) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            self.push(QueuedCommand {
                args: vec![b"GET".to_vec(), kb.clone()],
                keys: vec![kb],
                read_only: true,
                decoder: PipelineDecoder::BytesOrNone,
            });
            Ok(())
        }

        pub fn queue_set(
            &self,
            py: Python<'_>,
            key: &Bound<'_, PyAny>,
            value: &Bound<'_, PyAny>,
            px: Option<i64>,
            ex: Option<i64>,
            nx: bool,
            xx: bool,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let vb = extract_bytes_arg(value)?;
            let cmd = build_set_cmd(&kb, &vb, px, ex, nx, xx).map_err(|e| e.to_py_err(py))?;
            self.push(QueuedCommand {
                args: cmd,
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::BoolOk,
            });
            Ok(())
        }

        pub fn queue_multi_key_int(
            &self,
            op: &str,
            keys: &Bound<'_, PyAny>,
            read_only: bool,
        ) -> PyResult<()> {
            let key_list = extract_varargs_bytes(keys)?;
            let mut args = Vec::with_capacity(1 + key_list.len());
            args.push(op.as_bytes().to_vec());
            args.extend(key_list.iter().cloned());
            self.push(QueuedCommand {
                args,
                keys: key_list,
                read_only,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_expire_like(
            &self,
            op: &str,
            key: &Bound<'_, PyAny>,
            val: i64,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            self.push(QueuedCommand {
                args: vec![
                    op.as_bytes().to_vec(),
                    kb.clone(),
                    val.to_string().into_bytes(),
                ],
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::BoolOk,
            });
            Ok(())
        }

        pub fn queue_ttl_like(&self, op: &str, key: &Bound<'_, PyAny>) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            self.push(QueuedCommand {
                args: vec![op.as_bytes().to_vec(), kb.clone()],
                keys: vec![kb],
                read_only: true,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_incr_like(
            &self,
            op: &str,
            key: &Bound<'_, PyAny>,
            amount: i64,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            self.push(QueuedCommand {
                args: vec![
                    op.as_bytes().to_vec(),
                    kb.clone(),
                    amount.to_string().into_bytes(),
                ],
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_hset(
            &self,
            py: Python<'_>,
            key: &Bound<'_, PyAny>,
            mapping: &Bound<'_, PyAny>,
            value: Option<&Bound<'_, PyAny>>,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let pairs = extract_hset_pairs(py, mapping, value)?;
            let cmd = build_hset_cmd(&kb, &pairs);
            self.push(QueuedCommand {
                args: cmd,
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_hget(&self, key: &Bound<'_, PyAny>, field: &Bound<'_, PyAny>) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let fb = extract_bytes_arg(field)?;
            self.push(QueuedCommand {
                args: vec![b"HGET".to_vec(), kb.clone(), fb],
                keys: vec![kb],
                read_only: true,
                decoder: PipelineDecoder::BytesOrNone,
            });
            Ok(())
        }

        pub fn queue_hgetall(&self, key: &Bound<'_, PyAny>) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            self.push(QueuedCommand {
                args: vec![b"HGETALL".to_vec(), kb.clone()],
                keys: vec![kb],
                read_only: true,
                decoder: PipelineDecoder::HGetAllDict,
            });
            Ok(())
        }

        pub fn queue_hdel(
            &self,
            py: Python<'_>,
            key: &Bound<'_, PyAny>,
            fields: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let fl = extract_varargs_bytes(fields)?;
            if fl.is_empty() {
                return Err(
                    RespError::programming("HDEL requires at least one field").to_py_err(py)
                );
            }
            let mut args = Vec::with_capacity(2 + fl.len());
            args.push(b"HDEL".to_vec());
            args.push(kb.clone());
            args.extend(fl);
            self.push(QueuedCommand {
                args,
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_hash_expire(
            &self,
            py: Python<'_>,
            cmd_name: &str,
            key: &Bound<'_, PyAny>,
            ttl_val: i64,
            fields: &Bound<'_, PyAny>,
            condition: Option<String>,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let fl = extract_varargs_bytes(fields)?;
            let cmd = build_hash_expire_cmd(cmd_name, &kb, ttl_val, condition.as_deref(), &fl)
                .map_err(|e| e.to_py_err(py))?;
            self.push(QueuedCommand {
                args: cmd,
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::IntList,
            });
            Ok(())
        }

        pub fn queue_hash_query(
            &self,
            py: Python<'_>,
            cmd_name: &str,
            key: &Bound<'_, PyAny>,
            fields: &Bound<'_, PyAny>,
            read_only: bool,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let fl = extract_varargs_bytes(fields)?;
            let cmd =
                build_hash_field_query_cmd(cmd_name, &kb, &fl).map_err(|e| e.to_py_err(py))?;
            self.push(QueuedCommand {
                args: cmd,
                keys: vec![kb],
                read_only,
                decoder: PipelineDecoder::IntList,
            });
            Ok(())
        }

        pub fn queue_publish(&self, channel: String, message: &Bound<'_, PyAny>) -> PyResult<()> {
            let msg = extract_bytes_arg(message)?;
            self.push(QueuedCommand {
                args: vec![b"PUBLISH".to_vec(), channel.into_bytes(), msg],
                keys: Vec::new(),
                read_only: false,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_xadd(
            &self,
            py: Python<'_>,
            key: &Bound<'_, PyAny>,
            fields: &Bound<'_, PyAny>,
            id: &str,
            maxlen: Option<u64>,
            approximate: bool,
            nomkstream: bool,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let pairs = extract_pairs_bytes(py, fields)?;
            let cmd = build_xadd(&kb, &pairs, id, maxlen, approximate, nomkstream)
                .map_err(|e| e.to_py_err(py))?;
            self.push(QueuedCommand {
                args: cmd,
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::StringOrBytes,
            });
            Ok(())
        }

        pub fn queue_xack(
            &self,
            py: Python<'_>,
            key: &Bound<'_, PyAny>,
            group: String,
            ids: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let id_list = extract_string_args(ids)?;
            let cmd = build_xack(&kb, &group, &id_list).map_err(|e| e.to_py_err(py))?;
            self.push(QueuedCommand {
                args: cmd,
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_xdel(
            &self,
            py: Python<'_>,
            key: &Bound<'_, PyAny>,
            ids: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let id_list = extract_string_args(ids)?;
            let cmd = build_xdel(&kb, &id_list).map_err(|e| e.to_py_err(py))?;
            self.push(QueuedCommand {
                args: cmd,
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_zadd(
            &self,
            py: Python<'_>,
            key: &Bound<'_, PyAny>,
            members: &Bound<'_, PyAny>,
            nx: bool,
            xx: bool,
            gt: bool,
            lt: bool,
            ch: bool,
        ) -> PyResult<()> {
            let kb = extract_bytes_arg(key)?;
            let ms = extract_zadd_members(py, members)?;
            let cmd = build_zadd(&kb, &ms, nx, xx, gt, lt, ch).map_err(|e| e.to_py_err(py))?;
            self.push(QueuedCommand {
                args: cmd,
                keys: vec![kb],
                read_only: false,
                decoder: PipelineDecoder::Int,
            });
            Ok(())
        }

        pub fn queue_eval(
            &self,
            script: &Bound<'_, PyAny>,
            keys: Option<&Bound<'_, PyAny>>,
            args: Option<&Bound<'_, PyAny>>,
        ) -> PyResult<()> {
            let script_bytes = extract_bytes_arg(script)?;
            let key_list = match keys {
                Some(k) if !k.is_none() => extract_bytes_list(k)?,
                _ => Vec::new(),
            };
            let arg_list = match args {
                Some(a) if !a.is_none() => extract_command_arg_list(a)?,
                _ => Vec::new(),
            };
            let cmd = build_script_exec_cmd("EVAL", &script_bytes, &key_list, &arg_list);
            self.push(QueuedCommand {
                args: cmd,
                keys: key_list,
                read_only: false,
                decoder: PipelineDecoder::GenericPy,
            });
            Ok(())
        }

        pub fn queue_evalsha(
            &self,
            sha1: String,
            keys: Option<&Bound<'_, PyAny>>,
            args: Option<&Bound<'_, PyAny>>,
        ) -> PyResult<()> {
            let key_list = match keys {
                Some(k) if !k.is_none() => extract_bytes_list(k)?,
                _ => Vec::new(),
            };
            let arg_list = match args {
                Some(a) if !a.is_none() => extract_command_arg_list(a)?,
                _ => Vec::new(),
            };
            let cmd = build_script_exec_cmd("EVALSHA", sha1.as_bytes(), &key_list, &arg_list);
            self.push(QueuedCommand {
                args: cmd,
                keys: key_list,
                read_only: false,
                decoder: PipelineDecoder::GenericPy,
            });
            Ok(())
        }

        pub fn queue_execute_command(
            &self,
            py: Python<'_>,
            args: &Bound<'_, PyAny>,
        ) -> PyResult<()> {
            let items = args.extract::<Vec<Bound<'_, PyAny>>>()?;
            if items.is_empty() {
                return Err(
                    RespError::programming("execute_command requires a command name").to_py_err(py),
                );
            }
            let mut cmd = Vec::with_capacity(items.len());
            for item in items {
                cmd.push(extract_command_arg(&item)?);
            }
            let (keys, read_only) = classify_generic_command(&cmd[0], &cmd);
            self.push(QueuedCommand {
                args: cmd,
                keys,
                read_only,
                decoder: PipelineDecoder::GenericPy,
            });
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::TlsProfile;
    use crate::config::{RedisBuildOptions, RedisTopologyMode};
    use crate::pubsub::RespListenerCore;

    fn test_mux_config(port: u16, command_timeout_ms: u64) -> RespConfig {
        RespConfig::build_redis_with_options(
            &format!("redis://127.0.0.1:{port}/0"),
            None,
            None,
            "vertebra-test".to_string(),
            3,
            RedisTopologyMode::Standalone,
            None,
            Vec::new(),
            Vec::new(),
            5,
            false,
            Vec::new(),
            128,
            None,
            false,
            None,
            4,
            TlsProfile::Compatible,
            RedisBuildOptions {
                command_timeout_ms: Some(command_timeout_ms),
                shared_pubsub_socket: true,
                ..RedisBuildOptions::default()
            },
        )
        .unwrap()
    }

    async fn read_next_cmd(sock: &mut TcpStream, buf: &mut BytesMut) -> Option<Vec<String>> {
        loop {
            if let Ok(Some(frame)) = try_decode_frame(buf)
                && let Some(items) = frame.as_slice()
            {
                return Some(
                    items
                        .iter()
                        .map(|v| {
                            v.as_str()
                                .map(std::borrow::Cow::into_owned)
                                .unwrap_or_default()
                        })
                        .collect(),
                );
            }
            let mut tmp = [0u8; 4096];
            let n = sock.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
    }

    #[test]
    fn tracking_cache_only_accepts_keys_covered_by_broadcast_prefixes() {
        let mut config = test_mux_config(6379, 1000);
        config.client_tracking_enabled = true;
        config.client_tracking_prefixes = vec![String::new(), "app:".to_owned()];
        let engine = RespEngine::new(Arc::new(config));
        assert!(engine.cache_for_key(b"app:key").is_some());
        assert!(engine.cache_for_key(b"other:key").is_none());
    }

    #[tokio::test]
    async fn local_writes_evict_without_waiting_for_tracking_pushes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "INCR" | "EVAL" | "UNLINK" => b":1\r\n",
                    "EVALSHA" => b"-NOSCRIPT No matching script.\r\n",
                    _ => b"+OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });
        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        let cache = engine.tracking_cache.as_ref().unwrap();
        let seed = || cache.insert(Bytes::from_static(b"k"), Bytes::from_static(b"0"));
        seed();
        engine
            .single_key_int_arg_cmd("INCR", b"k".to_vec(), None, false)
            .await
            .unwrap();
        assert!(cache.is_empty());
        seed();
        engine
            .execute_raw_command(vec![b"SET".to_vec(), b"k".to_vec(), b"1".to_vec()])
            .await
            .unwrap();
        assert!(cache.is_empty());
        seed();
        engine
            .eval_with_fallback(b"return 1".to_vec(), vec![b"k".to_vec()], vec![])
            .await
            .unwrap();
        assert!(cache.is_empty());
        seed();
        engine
            .multi_key_int_cmd("UNLINK", vec![b"k".to_vec()], true)
            .await
            .unwrap();
        assert!(cache.is_empty());
        for args in [
            vec!["FLUSHDB"],
            vec!["MSET", "other", "1", "k", "2"],
            vec!["RENAME", "other", "k"],
        ] {
            seed();
            let command = args
                .into_iter()
                .map(|arg| arg.as_bytes().to_vec())
                .collect();
            engine
                .execute_raw_pipeline(vec![command], false)
                .await
                .unwrap();
            assert!(cache.is_empty());
        }
        assert!(engine.drain_invalidations().is_empty());
        engine.close().await;
        server.abort();
    }

    #[tokio::test]
    async fn cluster_reply_requires_tracking_on_the_serving_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "CLIENT" if parts[1] == "TRACKING" => b"-ERR unknown command 'CLIENT'\r\n",
                    "GET" => b"$1\r\nx\r\n",
                    _ => b"+OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });
        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        config.cluster_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        *engine.topology.write() = Arc::new(ClusterTopology::initial_seed_fallback(
            "127.0.0.1".into(),
            port,
        ));
        let _other_primary = engine.tracking_cache.as_ref().unwrap().session();
        engine.tracking_active.store(true, Ordering::Release);
        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"x".as_slice())
        );
        assert!(engine.cached_keys().is_empty());
        engine.close().await;
        server.abort();
    }

    #[tokio::test]
    async fn aborted_idle_reader_releases_its_session_before_pool_checkout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "GET" => b"$1\r\nx\r\n",
                    _ => b"+OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });
        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        engine.get_bytes(b"k".to_vec()).await.unwrap();
        assert_eq!(engine.cached_keys(), vec!["k"]);
        let entry = engine
            .pools
            .lock()
            .await
            .get_mut("standalone")
            .unwrap()
            .pop()
            .unwrap();
        assert!(matches!(entry, PooledConn::TrackingWatched(_)));
        let task = engine.idle_watcher.abort_handle().expect("watcher task");
        task.abort();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !task.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(engine.cached_keys().is_empty());
        assert!(!engine.is_caching_active());
        assert!(entry.reclaim().is_none());
        engine.close().await;
        server.abort();
    }

    #[tokio::test]
    async fn reclaim_preserves_partial_tracking_frame_during_checkout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (start, send_partial) = oneshot::channel();
        const PARTIAL: &[u8] = b">2\r\n$10\r\ninval";
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "GET" => break,
                    _ => b"+OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
            socket.write_all(b"$1\r\nx\r\n").await.unwrap();
            send_partial.await.unwrap();
            socket.write_all(PARTIAL).await.unwrap();
            let request = read_next_cmd(&mut socket, &mut buf).await.unwrap();
            assert_eq!(request, ["GET", "other"]);
            socket
                .write_all(b"idate\r\n*1\r\n$1\r\nk\r\n$1\r\ny\r\n")
                .await
                .unwrap();
            let _ = read_next_cmd(&mut socket, &mut buf).await;
        });
        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        engine.get_bytes(b"k".to_vec()).await.unwrap();
        start.send(()).unwrap();
        {
            let pools = engine.pools.lock().await;
            let PooledConn::TrackingWatched(watcher) = &pools["standalone"][0] else {
                panic!("expected watcher")
            };
            tokio::time::timeout(Duration::from_secs(2), async {
                while watcher.buffered_bytes() != Some(PARTIAL.len()) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(engine.cached_keys(), vec!["k"]);
        assert_eq!(
            engine
                .get_bytes(b"other".to_vec())
                .await
                .unwrap()
                .as_deref(),
            Some(b"y".as_slice())
        );
        assert!(!engine.cached_keys().iter().any(|k| k == "k"));
        assert_eq!(engine.drain_invalidations(), vec!["k"]);
        engine.close().await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn coalesced_push_prevents_immediate_stale_cache_hit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            let mut reads = 0;
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "GET" => {
                        reads += 1;
                        if reads == 1 {
                            b"$3\r\nold\r\n>2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n"
                        } else {
                            b"$3\r\nnew\r\n"
                        }
                    }
                    _ => b"+OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });
        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"old".as_slice())
        );
        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"new".as_slice())
        );
        assert_eq!(engine.cached_keys(), vec!["k"]);
        engine.close().await;
        server.abort();
    }

    #[tokio::test]
    async fn mux_write_cancellation_resets_connection_and_wakes_waiters() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_count = Arc::new(AtomicUsize::new(0));
        let slow_seen = Arc::new(Notify::new());
        let accept_srv = Arc::clone(&accept_count);
        let slow_srv = Arc::clone(&slow_seen);

        let srv = tokio::spawn(async move {
            let mut held_sockets: Vec<TcpStream> = Vec::new();
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let conn_idx = accept_srv.fetch_add(1, Ordering::SeqCst);
                if conn_idx == 0 {
                    let mut buf = BytesMut::new();
                    while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                        let op = parts[0].to_ascii_uppercase();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                            let _ = sock.flush().await;
                        } else if op == "GET" {
                            slow_srv.notify_one();
                            break;
                        }
                    }
                    held_sockets.push(sock);
                } else {
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                            let op = parts[0].to_ascii_uppercase();
                            match op.as_str() {
                                "HELLO" => {
                                    let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                                }
                                "PING" => {
                                    let _ = sock.write_all(b"+PONG\r\n").await;
                                }
                                "GET" => {
                                    let _ = sock.write_all(b"$2\r\nok\r\n").await;
                                }
                                _ => {
                                    let _ = sock.write_all(b"+OK\r\n").await;
                                }
                            }
                            let _ = sock.flush().await;
                        }
                    });
                }
            }
        });

        let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 5000)));
        let slow_notified = slow_seen.notified();
        tokio::pin!(slow_notified);
        slow_notified.as_mut().enable();

        let eng_waiter = Arc::clone(&engine);
        let waiter_task = tokio::spawn(async move { eng_waiter.get_bytes(b"slow".to_vec()).await });
        slow_notified.await;

        let big_payload = vec![b'x'; 16 * 1024 * 1024];
        let write_fut = engine.execute_command_routed(
            vec![b"SET".to_vec(), b"big".to_vec(), big_payload],
            &[],
            false,
        );
        let cancelled = tokio::time::timeout(Duration::from_millis(50), write_fut).await;
        assert!(
            cancelled.is_err(),
            "expected large write to suspend mid-write before timeout cancellation"
        );

        let waiter_res = tokio::time::timeout(Duration::from_millis(500), waiter_task)
            .await
            .expect("in-flight waiter must not be orphaned")
            .unwrap();
        assert!(
            matches!(
                waiter_res,
                Err(RespError {
                    kind: RespErrorKind::ConnectionFailure,
                    ..
                })
            ),
            "expected ConnectionFailure for aborted waiter, got {waiter_res:?}"
        );

        assert!(!engine.pubsub_mux().is_connected());
        assert!(engine.pubsub_mux().state.lock().pending_ops.is_empty());

        assert!(engine.ping().await.unwrap());
        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"ok".as_slice())
        );
        assert_eq!(accept_count.load(Ordering::SeqCst), 2);

        engine.close().await;
        srv.abort();
    }

    #[tokio::test]
    async fn mux_subscribe_error_with_inflight_command_routes_to_subscriber() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_count = Arc::new(AtomicUsize::new(0));
        let phase_one_ready = Arc::new(Notify::new());
        let phase_two_ready = Arc::new(Notify::new());
        let accept_srv = Arc::clone(&accept_count);
        let p1_srv = Arc::clone(&phase_one_ready);
        let p2_srv = Arc::clone(&phase_two_ready);

        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let _ = sock.set_nodelay(true);
                accept_srv.fetch_add(1, Ordering::SeqCst);
                let p1 = Arc::clone(&p1_srv);
                let p2 = Arc::clone(&p2_srv);
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    let mut held_order: Vec<String> = Vec::new();
                    while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                        let op = parts[0].to_ascii_uppercase();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                            let _ = sock.flush().await;
                            continue;
                        }
                        if op == "PING" {
                            let _ = sock.write_all(b"+PONG\r\n").await;
                            let _ = sock.flush().await;
                            continue;
                        }
                        held_order.push(op);
                        if held_order.len() == 1 {
                            if held_order[0] == "SUBSCRIBE" {
                                p1.notify_one();
                            } else {
                                p2.notify_one();
                            }
                            continue;
                        }
                        for cmd_op in held_order.drain(..) {
                            if cmd_op == "SUBSCRIBE" {
                                let _ = sock
                                    .write_all(b"-NOPERM no permission to subscribe\r\n")
                                    .await;
                            } else if cmd_op == "GET" {
                                let _ = sock.write_all(b"$2\r\nok\r\n").await;
                            }
                        }
                        let _ = sock.flush().await;
                    }
                });
            }
        });

        let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 2000)));
        assert!(engine.ping().await.unwrap());
        let l1 = RespListenerCore::from_engine(Arc::clone(&engine));

        let p1_wait = phase_one_ready.notified();
        tokio::pin!(p1_wait);
        p1_wait.as_mut().enable();
        let l1_sub = Arc::clone(&l1);
        let sub_task =
            tokio::spawn(async move { l1_sub.subscribe(&["restricted".to_string()]).await });
        p1_wait.await;
        let get_res = engine.get_bytes(b"k1".to_vec()).await.unwrap();
        let sub_res = sub_task.await.unwrap().unwrap_err();
        assert_eq!(get_res.as_deref(), Some(b"ok".as_slice()));
        assert!(sub_res.message.contains("NOPERM"), "{}", sub_res.message);

        let p2_wait = phase_two_ready.notified();
        tokio::pin!(p2_wait);
        p2_wait.as_mut().enable();
        let eng_get = Arc::clone(&engine);
        let get_task = tokio::spawn(async move { eng_get.get_bytes(b"k2".to_vec()).await });
        p2_wait.await;
        let sub_res2 = l1.subscribe(&["restricted".to_string()]).await.unwrap_err();
        let get_res2 = get_task.await.unwrap().unwrap();
        assert_eq!(get_res2.as_deref(), Some(b"ok".as_slice()));
        assert!(sub_res2.message.contains("NOPERM"), "{}", sub_res2.message);

        assert_eq!(accept_count.load(Ordering::SeqCst), 1);
        assert!(engine.pubsub_mux().state.lock().pending_ops.is_empty());

        l1.close().await;
        engine.close().await;
        srv.abort();
    }

    #[tokio::test]
    async fn mux_subscribe_ack_timeout_and_cancel_clean_pending_op_and_reset() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_count = Arc::new(AtomicUsize::new(0));
        let sub_seen = Arc::new(Notify::new());
        let accept_srv = Arc::clone(&accept_count);
        let sub_srv = Arc::clone(&sub_seen);

        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let conn_idx = accept_srv.fetch_add(1, Ordering::SeqCst);
                if conn_idx < 2 {
                    let sub_notify = Arc::clone(&sub_srv);
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                            let op = parts[0].to_ascii_uppercase();
                            if op == "HELLO" {
                                let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                                let _ = sock.flush().await;
                            } else if op == "SUBSCRIBE" {
                                if conn_idx == 1 {
                                    sub_notify.notify_one();
                                }
                                std::future::pending::<()>().await;
                                break;
                            }
                        }
                    });
                } else {
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                            let op = parts[0].to_ascii_uppercase();
                            if op == "HELLO" {
                                let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                            } else if op == "PING" {
                                let _ = sock.write_all(b"+PONG\r\n").await;
                            }
                            let _ = sock.flush().await;
                        }
                    });
                }
            }
        });

        let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 60)));
        let l1 = RespListenerCore::from_engine(Arc::clone(&engine));
        let err = l1.subscribe(&["hang1".to_string()]).await.unwrap_err();
        assert!(
            err.message.contains("Timed out waiting for subscription"),
            "{}",
            err.message
        );
        assert!(engine.pubsub_mux().state.lock().pending_ops.is_empty());
        assert!(engine.pubsub_mux().state.lock().subscriptions.is_empty());
        assert!(!engine.pubsub_mux().is_connected());

        let l2 = RespListenerCore::from_engine(Arc::clone(&engine));
        let sub_wait = sub_seen.notified();
        tokio::pin!(sub_wait);
        sub_wait.as_mut().enable();
        let l2_sub = Arc::clone(&l2);
        let cancel_handle =
            tokio::spawn(async move { l2_sub.subscribe(&["hang2".to_string()]).await });
        sub_wait.await;
        cancel_handle.abort();
        let _ = cancel_handle.await;

        assert!(engine.pubsub_mux().state.lock().pending_ops.is_empty());
        assert!(engine.pubsub_mux().state.lock().subscriptions.is_empty());
        assert!(!engine.pubsub_mux().is_connected());

        assert!(engine.ping().await.unwrap());
        assert_eq!(accept_count.load(Ordering::SeqCst), 3);

        l1.close().await;
        l2.close().await;
        engine.close().await;
        srv.abort();
    }

    #[tokio::test]
    async fn mux_reset_connection_wakes_active_listener_next_message() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let _ = sock.set_nodelay(true);
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                        let op = parts[0].to_ascii_uppercase();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        } else if op == "PING" {
                            let _ = sock.write_all(b"+PONG\r\n").await;
                        } else if op == "SUBSCRIBE" {
                            for ch in parts.iter().skip(1) {
                                let ack = format!(
                                    ">3\r\n$9\r\nsubscribe\r\n${}\r\n{}\r\n:1\r\n",
                                    ch.len(),
                                    ch
                                );
                                let _ = sock.write_all(ack.as_bytes()).await;
                            }
                        }
                        let _ = sock.flush().await;
                    }
                });
            }
        });

        let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 2000)));
        let l1 = RespListenerCore::from_engine(Arc::clone(&engine));
        l1.subscribe(&["events".to_string()]).await.unwrap();

        let l1_wait = Arc::clone(&l1);
        let next_task = tokio::spawn(async move { l1_wait.next_message(None).await });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        engine.pubsub_mux().reset_connection().await;

        let msg = tokio::time::timeout(Duration::from_millis(500), next_task)
            .await
            .expect("next_message(None) must wake up on reset_connection")
            .unwrap()
            .unwrap();
        assert!(msg.is_none());
        assert!(l1.is_closed());
        assert!(engine.pubsub_mux().state.lock().subscriptions.is_empty());

        assert!(engine.ping().await.unwrap());

        l1.close().await;
        engine.close().await;
        srv.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mux_listener_close_and_cancel_do_not_reset_shared_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_count = Arc::new(AtomicUsize::new(0));
        let unsub_seen = Arc::new(Notify::new());
        let release_unsub = Arc::new(Notify::new());
        let accept_srv = Arc::clone(&accept_count);
        let unsub_srv = Arc::clone(&unsub_seen);
        let release_srv = Arc::clone(&release_unsub);

        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let _ = sock.set_nodelay(true);
                accept_srv.fetch_add(1, Ordering::SeqCst);
                let unsub_notify = Arc::clone(&unsub_srv);
                let release_wait = Arc::clone(&release_srv);
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                        let op = parts[0].to_ascii_uppercase();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        } else if op == "PING" {
                            let _ = sock.write_all(b"+PONG\r\n").await;
                        } else if op == "SUBSCRIBE" {
                            for ch in parts.iter().skip(1) {
                                let ack = format!(
                                    ">3\r\n$9\r\nsubscribe\r\n${}\r\n{}\r\n:1\r\n",
                                    ch.len(),
                                    ch
                                );
                                let _ = sock.write_all(ack.as_bytes()).await;
                            }
                        } else if op == "UNSUBSCRIBE" {
                            unsub_notify.notify_one();
                            release_wait.notified().await;
                            for ch in parts.iter().skip(1) {
                                let ack = format!(
                                    ">3\r\n$11\r\nunsubscribe\r\n${}\r\n{}\r\n:0\r\n",
                                    ch.len(),
                                    ch
                                );
                                let _ = sock.write_all(ack.as_bytes()).await;
                            }
                        }
                        let _ = sock.flush().await;
                    }
                });
            }
        });

        let engine = RespEngine::new(Arc::new(test_mux_config(addr.port(), 2000)));
        assert!(engine.ping().await.unwrap());

        let handle = tokio::runtime::Handle::current();
        let cmd_listener =
            crate::pubsub::CommandDrivenListener::from_engine(Arc::clone(&engine), false, &handle);
        let op_id = cmd_listener.submit_subscribe(vec!["updates".to_string()]);
        tokio::task::spawn_blocking(move || {
            cmd_listener
                .wait_completion(op_id, Duration::from_secs(2))
                .unwrap();
            cmd_listener.close();
        })
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(1), unsub_seen.notified())
            .await
            .expect("command listener close must send UNSUBSCRIBE");
        assert!(engine.pubsub_mux().is_connected());
        release_unsub.notify_one();
        assert!(engine.ping().await.unwrap());
        assert_eq!(accept_count.load(Ordering::SeqCst), 1);

        let core_listener = RespListenerCore::from_engine(Arc::clone(&engine));
        core_listener
            .subscribe(&["updates2".to_string()])
            .await
            .unwrap();
        let core_close = Arc::clone(&core_listener);
        let close_task = tokio::spawn(async move {
            core_close.close().await;
        });
        tokio::time::timeout(Duration::from_secs(1), unsub_seen.notified())
            .await
            .expect("core listener close must send UNSUBSCRIBE");
        close_task.abort();
        let _ = close_task.await;

        assert!(engine.pubsub_mux().is_connected());
        release_unsub.notify_one();
        assert!(engine.ping().await.unwrap());
        assert_eq!(accept_count.load(Ordering::SeqCst), 1);

        engine.close().await;
        srv.abort();
    }

    #[tokio::test]
    async fn cluster_topology_arc_pointer_stability_and_moved_swap() {
        let mut cfg = test_mux_config(6379, 2000);
        cfg.shared_pubsub_socket = false;
        cfg.cluster_enabled = true;
        let engine = RespEngine::new(Arc::new(cfg));

        let mut initial = ClusterTopology::initial_seed_fallback("127.0.0.1".to_string(), 7000);
        initial.update_moved_slot(10, "127.0.0.1", 7000);
        *engine.topology.write() = Arc::new(initial);

        let t1 = engine.ensure_cluster_topology().await.unwrap();
        let t2 = engine.ensure_cluster_topology().await.unwrap();
        assert!(
            Arc::ptr_eq(&t1, &t2),
            "repeated ensure_cluster_topology must share the same Arc handle"
        );
        assert_eq!(
            t1.route_for_slot(10, false, false).map(|(ep, _)| ep.port),
            Some(7000)
        );

        {
            let mut guard = engine.topology.write();
            Arc::make_mut(&mut *guard).update_moved_slot(10, "127.0.0.1", 7001);
        }

        let t3 = engine.ensure_cluster_topology().await.unwrap();
        assert!(
            !Arc::ptr_eq(&t1, &t3),
            "MOVED update while readers hold old Arc must swap to a new Arc"
        );
        assert_eq!(
            t1.route_for_slot(10, false, false).map(|(ep, _)| ep.port),
            Some(7000)
        );
        assert_eq!(
            t3.route_for_slot(10, false, false).map(|(ep, _)| ep.port),
            Some(7001)
        );
    }

    #[tokio::test]
    async fn l1_cache_hit_skips_pool_lock_and_push_or_disconnect_invalidates() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let send_null_inv = Arc::new(Notify::new());
        let drop_conn = Arc::new(Notify::new());
        let send_null_srv = Arc::clone(&send_null_inv);
        let drop_srv = Arc::clone(&drop_conn);

        let srv = tokio::spawn(async move {
            let mut conn_num = 0usize;
            while let Ok((mut sock, _)) = listener.accept().await {
                let _ = sock.set_nodelay(true);
                let idx = conn_num;
                conn_num += 1;
                let send_null = Arc::clone(&send_null_srv);
                let drop_notify = Arc::clone(&drop_srv);
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    let mut k1_served = 0usize;
                    while let Some(parts) = read_next_cmd(&mut sock, &mut buf).await {
                        let op = parts[0].to_ascii_uppercase();
                        if op == "HELLO" {
                            let _ = sock.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                        } else if op == "CLIENT" {
                            let _ = sock.write_all(b"+OK\r\n").await;
                        } else if op == "GET" {
                            let key = parts.get(1).map(String::as_str).unwrap_or("");
                            let reply = if idx == 0 {
                                format!("${}\r\nv1_{key}\r\n", key.len() + 3)
                            } else {
                                format!("${}\r\nv2_{key}\r\n", key.len() + 3)
                            };
                            let _ = sock.write_all(reply.as_bytes()).await;
                            let _ = sock.flush().await;
                            if idx == 0 && key == "k2" {
                                send_null.notified().await;
                                let _ = sock.write_all(b">2\r\n$10\r\ninvalidate\r\n_\r\n").await;
                                let _ = sock.flush().await;
                            } else if idx == 0 && key == "k1" {
                                k1_served += 1;
                                if k1_served == 2 {
                                    drop_notify.notified().await;
                                    return;
                                }
                            }
                            continue;
                        }
                        let _ = sock.flush().await;
                    }
                });
            }
        });

        let mut cfg = test_mux_config(addr.port(), 2000);
        cfg.shared_pubsub_socket = false;
        cfg.client_tracking_enabled = true;
        cfg.pool_max_size = 1;
        let engine = RespEngine::new(Arc::new(cfg));

        assert_eq!(
            engine.get_bytes(b"k1".to_vec()).await.unwrap().as_deref(),
            Some(b"v1_k1".as_slice())
        );

        {
            let _hold_pools = engine.pools.lock().await;
            let hit =
                tokio::time::timeout(Duration::from_millis(200), engine.get_bytes(b"k1".to_vec()))
                    .await
                    .expect("L1 cache hit must not acquire pools lock")
                    .unwrap();
            assert_eq!(hit.as_deref(), Some(b"v1_k1".as_slice()));
        }

        assert_eq!(
            engine.get_bytes(b"k2".to_vec()).await.unwrap().as_deref(),
            Some(b"v1_k2".as_slice())
        );
        send_null_inv.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !engine.cached_keys().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("null invalidate push must flush all L1 entries");

        assert_eq!(
            engine.get_bytes(b"k1".to_vec()).await.unwrap().as_deref(),
            Some(b"v1_k1".as_slice())
        );
        drop_conn.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !engine.cached_keys().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("tracked connection disconnect must clear stale L1 entries");
        assert_eq!(
            engine.get_bytes(b"k1".to_vec()).await.unwrap().as_deref(),
            Some(b"v2_k1".as_slice())
        );

        engine.close().await;
        srv.abort();
    }

    #[tokio::test]
    async fn handshake_push_is_suppressed_without_wiping_sibling_invalidations() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "CLIENT" => b">2\r\n$10\r\ninvalidate\r\n*1\r\n$4\r\nwire\r\n+OK\r\n",
                    _ => b"+PONG\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });

        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        config.enable_capa_redirect = true;
        let engine = RespEngine::new(Arc::new(config));
        let cache = engine.tracking_cache.as_ref().unwrap();
        cache.invalidate_key(Some(b"sibling"));
        cache.insert(Bytes::from_static(b"wire"), Bytes::from_static(b"old"));
        cache.insert(Bytes::from_static(b"keep"), Bytes::from_static(b"v"));

        assert!(engine.ping().await.unwrap());
        assert_eq!(engine.cached_keys(), vec!["keep"]);
        assert_eq!(engine.drain_invalidations(), vec!["sibling"]);

        engine
            .execute_raw_command(vec![
                b"CLIENT".to_vec(),
                b"TRACKING".to_vec(),
                b"ON".to_vec(),
            ])
            .await
            .unwrap();
        assert_eq!(engine.drain_invalidations(), vec!["wire"]);
        assert!(engine.cached_keys().is_empty());

        engine.close().await;
        server.abort();
    }

    #[tokio::test]
    async fn non_mutating_raw_and_pipeline_commands_preserve_l1() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            let mut pings = 0usize;
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "PING" => {
                        pings += 1;
                        if pings == 1 {
                            b">2\r\n$10\r\ninvalidate\r\n*1\r\n$6\r\nuser:1\r\n+PONG\r\n"
                        } else {
                            b"+PONG\r\n"
                        }
                    }
                    "PUBLISH" | "SPUBLISH" | "DBSIZE" => b":1\r\n",
                    "SCAN" => b"*2\r\n$1\r\n0\r\n*0\r\n",
                    _ => b"+OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });

        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        engine
            .set_bytes(b"user:1".to_vec(), b"v1".to_vec(), None, None, false, false)
            .await
            .unwrap();
        engine
            .set_bytes(b"user:3".to_vec(), b"v3".to_vec(), None, None, false, false)
            .await
            .unwrap();

        engine
            .execute_raw_command(vec![b"PING".to_vec()])
            .await
            .unwrap();
        assert_eq!(engine.cached_keys(), vec!["user:3"]);
        assert_eq!(engine.drain_invalidations(), vec!["user:1"]);

        let to_cmd = |parts: &[&str]| -> Vec<Vec<u8>> {
            parts.iter().map(|p| p.as_bytes().to_vec()).collect()
        };
        for parts in [
            &["ECHO", "hi"][..],
            &["INFO"],
            &["DBSIZE"],
            &["SCAN", "0"],
            &["TIME"],
            &["PUBLISH", "ch", "msg"],
            &["SPUBLISH", "sch", "msg"],
            &["CLIENT", "ID"],
        ] {
            engine.execute_raw_command(to_cmd(parts)).await.unwrap();
            assert_eq!(engine.cached_keys(), vec!["user:3"], "after {parts:?}");
        }

        engine
            .execute_raw_pipeline(
                vec![
                    to_cmd(&["PING"]),
                    to_cmd(&["PUBLISH", "ch", "msg"]),
                    to_cmd(&["SPUBLISH", "sch", "msg"]),
                    to_cmd(&["CLIENT", "GETNAME"]),
                ],
                false,
            )
            .await
            .unwrap();
        assert_eq!(engine.cached_keys(), vec!["user:3"]);
        assert!(engine.drain_invalidations().is_empty());

        for parts in [
            &["SELECT", "1"][..],
            &["SWAPDB", "0", "1"],
            &["FLUSHALL"],
            &["FLUSHDB"],
        ] {
            engine
                .tracking_cache
                .as_ref()
                .unwrap()
                .insert(Bytes::from_static(b"user:3"), Bytes::from_static(b"v3"));
            engine.execute_raw_command(to_cmd(parts)).await.unwrap();
            assert!(engine.cached_keys().is_empty(), "after {parts:?}");
            assert!(engine.drain_invalidations().is_empty());
        }

        assert!(!is_read_only_command(b"PUBLISH"));
        assert!(!is_read_only_command(b"SPUBLISH"));

        engine.close().await;
        server.abort();
    }

    #[tokio::test]
    async fn writes_evict_l1_silently_on_error_and_partial_cluster_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "CLIENT" | "PING" => b"+OK\r\n",
                    "EVALSHA" => b"-NOSCRIPT No matching script.\r\n",
                    _ => b"-ERR simulated failure\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });

        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        assert!(engine.ping().await.unwrap());
        let cache = engine.tracking_cache.as_ref().unwrap();
        let seed = || {
            cache.insert(Bytes::from_static(b"k"), Bytes::from_static(b"1"));
            cache.insert(Bytes::from_static(b"other"), Bytes::from_static(b"2"));
        };

        seed();
        assert!(
            engine
                .evalsha_with_optional_fallback(
                    "deadbeef".into(),
                    vec![b"k".to_vec()],
                    vec![],
                    None
                )
                .await
                .is_err()
        );
        assert_eq!(cache.len(), 2, "NOSCRIPT without fallback must not evict");

        assert!(
            engine
                .eval_with_fallback(b"return 1".to_vec(), vec![b"k".to_vec()], vec![])
                .await
                .is_err()
        );
        assert!(cache.is_empty());

        seed();
        assert!(
            engine
                .execute_raw_command(vec![b"SET".to_vec(), b"k".to_vec(), b"9".to_vec()])
                .await
                .is_err()
        );
        assert_eq!(engine.cached_keys(), vec!["other"]);

        seed();
        assert!(
            engine
                .execute_raw_command(vec![b"MSET".to_vec(), b"k".to_vec(), b"9".to_vec()])
                .await
                .is_err()
        );
        assert!(cache.is_empty());

        seed();
        assert!(engine.flushdb(false).await.is_err());
        assert!(cache.is_empty());
        assert!(engine.drain_invalidations().is_empty());
        engine.close().await;
        server.abort();

        let shard1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let shard2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port1 = shard1.local_addr().unwrap().port();
        let port2 = shard2.local_addr().unwrap().port();
        let s1_task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = shard1.accept().await {
                let mut buf = BytesMut::new();
                while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                    let reply: &[u8] = match parts[0].as_str() {
                        "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                        _ => b"+OK\r\n",
                    };
                    let _ = socket.write_all(reply).await;
                }
            }
        });
        let s2_task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = shard2.accept().await {
                let mut buf = BytesMut::new();
                while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                    let reply: &[u8] = match parts[0].as_str() {
                        "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                        "CLIENT" => b"+OK\r\n",
                        "FLUSHDB" => b"-ERR flush failed\r\n",
                        "SET" => b"-MOVED 100 127.0.0.1:1\r\n",
                        _ => b"+OK\r\n",
                    };
                    let _ = socket.write_all(reply).await;
                }
            }
        });

        let k1 = b"k1".to_vec();
        let k2 = (0..64)
            .map(|i| format!("s{i}").into_bytes())
            .find(|candidate| hash_slot(candidate) != hash_slot(&k1))
            .unwrap();
        let mut c_cfg = test_mux_config(port1, 1000);
        c_cfg.shared_pubsub_socket = false;
        c_cfg.client_tracking_enabled = true;
        c_cfg.cluster_enabled = true;
        c_cfg.max_redirections = 0;
        let cluster = RespEngine::new(Arc::new(c_cfg));
        let mut topo = ClusterTopology::initial_seed_fallback("127.0.0.1".into(), port1);
        topo.update_moved_slot(hash_slot(&k1), "127.0.0.1", port1);
        topo.update_moved_slot(hash_slot(&k2), "127.0.0.1", port2);
        *cluster.topology.write() = Arc::new(topo);
        let c_cache = cluster.tracking_cache.as_ref().unwrap();

        c_cache.insert(Bytes::copy_from_slice(&k1), Bytes::from_static(b"old"));
        assert!(cluster.flushdb(false).await.is_err());
        assert!(c_cache.is_empty());

        c_cache.insert(Bytes::copy_from_slice(&k1), Bytes::from_static(b"old"));
        c_cache.insert(Bytes::copy_from_slice(&k2), Bytes::from_static(b"old"));
        assert!(
            cluster
                .execute_raw_pipeline(
                    vec![
                        vec![b"SET".to_vec(), k1, b"new".to_vec()],
                        vec![b"SET".to_vec(), k2, b"new".to_vec()],
                    ],
                    false,
                )
                .await
                .is_err()
        );
        assert!(c_cache.is_empty());
        assert!(cluster.drain_invalidations().is_empty());

        cluster.close().await;
        s1_task.abort();
        s2_task.abort();
    }

    #[tokio::test]
    async fn standalone_reply_requires_tracking_on_the_serving_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "CLIENT" if parts.get(1).map(String::as_str) == Some("TRACKING") => {
                        b"-ERR unknown command 'CLIENT'\r\n"
                    }
                    "GET" => b"$1\r\nx\r\n",
                    _ => b"+OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });

        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        let _other_session = engine.tracking_cache.as_ref().unwrap().session();
        engine.tracking_active.store(true, Ordering::Release);

        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"x".as_slice())
        );
        assert!(
            engine
                .set_bytes(b"k".to_vec(), b"y".to_vec(), None, None, false, false)
                .await
                .unwrap()
        );
        assert!(engine.cached_keys().is_empty());

        engine.close().await;
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mux_coalesced_push_prevents_immediate_stale_cache_hit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            let mut reads = 0usize;
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "GET" => {
                        reads += 1;
                        if reads == 1 {
                            b"$3\r\nold\r\n>2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n"
                        } else {
                            b"$3\r\nnew\r\n"
                        }
                    }
                    _ => b"+OK\r\n",
                };
                socket.write_all(reply).await.unwrap();
            }
        });

        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = true;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"old".as_slice())
        );
        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"new".as_slice())
        );
        assert_eq!(engine.cached_keys(), vec!["k"]);

        engine.close().await;
        server.abort();
    }

    #[tokio::test]
    async fn persistent_idle_watcher_reuses_task_and_drops_session_synchronously() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let send_push = Arc::new(Notify::new());
        let send_push_srv = Arc::clone(&send_push);
        let server = tokio::spawn(async move {
            let mut conn_idx = 0usize;
            while let Ok((mut socket, _)) = listener.accept().await {
                let _ = socket.set_nodelay(true);
                let idx = conn_idx;
                conn_idx += 1;
                let push_notify = Arc::clone(&send_push_srv);
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    let mut pings = 0usize;
                    while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                        match parts[0].as_str() {
                            "HELLO" => {
                                let _ = socket.write_all(b"%1\r\n$5\r\nproto\r\n:3\r\n").await;
                            }
                            "GET" => {
                                let _ = socket.write_all(b"$1\r\nv\r\n").await;
                            }
                            "PING" => {
                                pings += 1;
                                let _ = socket.write_all(b"+PONG\r\n").await;
                                if idx == 0 && pings == 3 {
                                    push_notify.notified().await;
                                    let _ = socket
                                        .write_all(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n")
                                        .await;
                                }
                            }
                            _ => {
                                let _ = socket.write_all(b"+OK\r\n").await;
                            }
                        }
                    }
                });
            }
        });

        let mut config = test_mux_config(port, 1000);
        config.shared_pubsub_socket = false;
        config.client_tracking_enabled = true;
        config.pool_max_size = 1;
        let engine = RespEngine::new(Arc::new(config));

        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"v".as_slice())
        );
        let first_handle = engine.idle_watcher.abort_handle().expect("watcher spawned");
        tokio::time::timeout(Duration::from_secs(1), async {
            while !engine.idle_watcher.has_registered_waker() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        for _ in 0..3 {
            assert!(engine.ping().await.unwrap());
        }
        assert_eq!(engine.idle_watcher.spawn_count(), 1);
        assert_eq!(
            engine.idle_watcher.abort_handle().unwrap().id(),
            first_handle.id()
        );

        // Verify direct waker registration during park delivers pushes after reuse.
        send_push.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !engine.cached_keys().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("persistent watcher must apply push after repeated checkins");

        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"v".as_slice())
        );
        assert!(engine.is_caching_active());
        {
            let mut pools = engine.pools.lock().await;
            pools.remove("standalone");
        }
        // No yield: IdleWatcher::drop must release TrackingSession synchronously.
        assert!(!engine.is_caching_active());
        assert!(engine.cached_keys().is_empty());
        assert!(!first_handle.is_finished());

        assert_eq!(
            engine.get_bytes(b"k".to_vec()).await.unwrap().as_deref(),
            Some(b"v".as_slice())
        );
        assert_eq!(engine.idle_watcher.spawn_count(), 1);

        engine.close().await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while !first_handle.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!engine.is_caching_active());
        server.abort();
    }

    #[tokio::test]
    async fn mux_cancelled_write_evicts_l1_without_closing_session() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (saw_tx, mut saw_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let (release_tx, mut release_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let server = tokio::spawn(async move {
            // Accept a single connection so any unexpected mux reset fails subsequent commands.
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                let reply: &[u8] = match parts[0].as_str() {
                    "HELLO" => b"%1\r\n$5\r\nproto\r\n:3\r\n",
                    "CLIENT" => b"+OK\r\n",
                    "EVALSHA" => b"-NOSCRIPT No matching script.\r\n",
                    "PING" => {
                        if parts.get(1).map(String::as_str) == Some("HOLD") {
                            let _ = saw_tx.send("PING".to_string());
                            if release_rx.recv().await.is_none() {
                                return;
                            }
                        }
                        b"+PONG\r\n"
                    }
                    "SET" => {
                        if parts.get(2).map(String::as_str) == Some("HOLD") {
                            let _ = saw_tx.send("SET".to_string());
                            if release_rx.recv().await.is_none() {
                                return;
                            }
                        }
                        b"+OK\r\n"
                    }
                    _ => b"+OK\r\n",
                };
                if socket.write_all(reply).await.is_err() {
                    return;
                }
            }
        });

        let mut config = test_mux_config(port, 5000);
        config.shared_pubsub_socket = true;
        config.client_tracking_enabled = true;
        let engine = RespEngine::new(Arc::new(config));
        assert!(engine.ping().await.unwrap());
        assert!(engine.is_caching_active());
        let cache = engine.tracking_cache.as_ref().unwrap();
        let seed = || {
            cache.insert(Bytes::from_static(b"k"), Bytes::from_static(b"old"));
            cache.insert(Bytes::from_static(b"other"), Bytes::from_static(b"keep"));
        };

        // Cancelled single write evicts L1 silently while leaving the mux session open.
        seed();
        {
            let mut fut = Box::pin(engine.execute_raw_command(vec![
                b"SET".to_vec(),
                b"k".to_vec(),
                b"HOLD".to_vec(),
            ]));
            tokio::select! {
                res = &mut fut => panic!("expected held SET, got {res:?}"),
                cmd = saw_rx.recv() => assert_eq!(cmd.as_deref(), Some("SET")),
            }
            drop(fut);
        }
        assert!(cache.is_empty());
        assert!(engine.drain_invalidations().is_empty());
        assert!(engine.is_caching_active());
        release_tx.send(()).unwrap();
        assert!(engine.ping().await.unwrap());

        // Cancelled batch containing a write evicts L1 silently.
        seed();
        {
            let mut fut = Box::pin(engine.execute_raw_pipeline(
                vec![vec![b"SET".to_vec(), b"k".to_vec(), b"HOLD".to_vec()]],
                false,
            ));
            tokio::select! {
                res = &mut fut => panic!("expected held batch, got {res:?}"),
                cmd = saw_rx.recv() => assert_eq!(cmd.as_deref(), Some("SET")),
            }
            drop(fut);
        }
        assert!(cache.is_empty());
        assert!(engine.drain_invalidations().is_empty());
        assert!(engine.is_caching_active());
        release_tx.send(()).unwrap();
        assert!(engine.ping().await.unwrap());

        // Cancelled non-mutating single command and batch preserve L1.
        seed();
        {
            let mut fut =
                Box::pin(engine.execute_raw_command(vec![b"PING".to_vec(), b"HOLD".to_vec()]));
            tokio::select! {
                res = &mut fut => panic!("expected held PING, got {res:?}"),
                cmd = saw_rx.recv() => assert_eq!(cmd.as_deref(), Some("PING")),
            }
            drop(fut);
        }
        assert_eq!(cache.len(), 2);
        release_tx.send(()).unwrap();
        assert!(engine.ping().await.unwrap());

        {
            let mut fut = Box::pin(
                engine.execute_raw_pipeline(vec![vec![b"PING".to_vec(), b"HOLD".to_vec()]], false),
            );
            tokio::select! {
                res = &mut fut => panic!("expected held PING batch, got {res:?}"),
                cmd = saw_rx.recv() => assert_eq!(cmd.as_deref(), Some("PING")),
            }
            drop(fut);
        }
        assert_eq!(cache.len(), 2);
        release_tx.send(()).unwrap();
        assert!(engine.ping().await.unwrap());

        // Normal replies (including NOSCRIPT) disarm the guard so callers keep narrow eviction.
        engine
            .execute_raw_command(vec![b"SET".to_vec(), b"k".to_vec(), b"ok".to_vec()])
            .await
            .unwrap();
        assert_eq!(engine.cached_keys(), vec!["other"]);

        seed();
        assert!(
            engine
                .evalsha_with_optional_fallback(
                    "deadbeef".into(),
                    vec![b"k".to_vec()],
                    vec![],
                    None,
                )
                .await
                .is_err()
        );
        assert_eq!(cache.len(), 2);

        engine.close().await;
        server.abort();
    }

    #[tokio::test]
    async fn cluster_cancelled_flushdb_and_pipeline_evict_l1_after_first_shard() {
        #[derive(Clone, Copy)]
        enum Case {
            FlushDb,
            WritePipeline,
            ReadPipeline,
        }

        for case in [Case::FlushDb, Case::WritePipeline, Case::ReadPipeline] {
            let shard1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let shard2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port1 = shard1.local_addr().unwrap().port();
            let port2 = shard2.local_addr().unwrap().port();

            let hello_count = Arc::new(AtomicUsize::new(0));
            let first_op_done = Arc::new(AtomicBool::new(false));
            let second_blocked = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());

            let spawn_shard = |listener: TcpListener| {
                let hello_count = Arc::clone(&hello_count);
                let first_op_done = Arc::clone(&first_op_done);
                let second_blocked = Arc::clone(&second_blocked);
                let release = Arc::clone(&release);
                tokio::spawn(async move {
                    while let Ok((mut socket, _)) = listener.accept().await {
                        let mut buf = BytesMut::new();
                        while let Some(parts) = read_next_cmd(&mut socket, &mut buf).await {
                            let reply: &[u8] = match parts[0].as_str() {
                                "HELLO" => {
                                    // Hold the second shard before CLIENT TRACKING so cancelling
                                    // it does not drop a second TrackingSession and mask leaks.
                                    if hello_count.fetch_add(1, Ordering::AcqRel) == 1 {
                                        second_blocked.notify_one();
                                        release.notified().await;
                                        return;
                                    }
                                    b"%1\r\n$5\r\nproto\r\n:3\r\n"
                                }
                                "FLUSHDB" | "SET" => {
                                    first_op_done.store(true, Ordering::Release);
                                    b"+OK\r\n"
                                }
                                "GET" => {
                                    first_op_done.store(true, Ordering::Release);
                                    b"$1\r\nv\r\n"
                                }
                                _ => b"+OK\r\n",
                            };
                            if socket.write_all(reply).await.is_err() {
                                break;
                            }
                        }
                    }
                })
            };

            let s1 = spawn_shard(shard1);
            let s2 = spawn_shard(shard2);

            let k1 = b"k1".to_vec();
            let k2 = (0..64)
                .map(|i| format!("s{i}").into_bytes())
                .find(|candidate| hash_slot(candidate) != hash_slot(&k1))
                .unwrap();
            let mut cfg = test_mux_config(port1, 5000);
            cfg.shared_pubsub_socket = false;
            cfg.client_tracking_enabled = true;
            cfg.cluster_enabled = true;
            let cluster = RespEngine::new(Arc::new(cfg));
            let mut topo = ClusterTopology::initial_seed_fallback("127.0.0.1".into(), port1);
            topo.update_moved_slot(hash_slot(&k1), "127.0.0.1", port1);
            topo.update_moved_slot(hash_slot(&k2), "127.0.0.1", port2);
            *cluster.topology.write() = Arc::new(topo);

            let cache = cluster.tracking_cache.as_ref().unwrap();
            cache.insert(Bytes::copy_from_slice(&k1), Bytes::from_static(b"old"));
            cache.insert(Bytes::from_static(b"other"), Bytes::from_static(b"keep"));

            match case {
                Case::FlushDb => {
                    let mut fut = Box::pin(cluster.flushdb(false));
                    tokio::select! {
                        res = &mut fut => panic!("expected held flushdb, got {res:?}"),
                        () = second_blocked.notified() => {}
                    }
                    drop(fut);
                }
                Case::WritePipeline => {
                    let mut fut = Box::pin(cluster.execute_raw_pipeline(
                        vec![
                            vec![b"SET".to_vec(), k1.clone(), b"new".to_vec()],
                            vec![b"SET".to_vec(), k2.clone(), b"new".to_vec()],
                        ],
                        false,
                    ));
                    tokio::select! {
                        res = &mut fut => panic!("expected held write pipeline, got {res:?}"),
                        () = second_blocked.notified() => {}
                    }
                    drop(fut);
                }
                Case::ReadPipeline => {
                    let mut fut = Box::pin(cluster.execute_raw_pipeline(
                        vec![
                            vec![b"GET".to_vec(), k1.clone()],
                            vec![b"GET".to_vec(), k2.clone()],
                        ],
                        false,
                    ));
                    tokio::select! {
                        res = &mut fut => panic!("expected held read pipeline, got {res:?}"),
                        () = second_blocked.notified() => {}
                    }
                    drop(fut);
                }
            }

            assert!(first_op_done.load(Ordering::Acquire));
            assert!(cluster.is_caching_active());
            assert!(cluster.drain_invalidations().is_empty());
            match case {
                Case::FlushDb | Case::WritePipeline => assert!(cache.is_empty()),
                Case::ReadPipeline => assert_eq!(cache.len(), 2),
            }

            release.notify_waiters();
            cluster.close().await;
            s1.abort();
            s2.abort();
        }
    }

    #[test]
    fn test_build_set_and_scan_cmd() {
        assert_eq!(
            build_set_cmd(b"k1", b"v1", None, Some(60), true, false).unwrap(),
            vec![
                b"SET".to_vec(),
                b"k1".to_vec(),
                b"v1".to_vec(),
                b"EX".to_vec(),
                b"60".to_vec(),
                b"NX".to_vec(),
            ]
        );
        assert_eq!(
            build_scan_cmd(0, Some("user:*"), Some(50)),
            vec![
                b"SCAN".to_vec(),
                b"0".to_vec(),
                b"MATCH".to_vec(),
                b"user:*".to_vec(),
                b"COUNT".to_vec(),
                b"50".to_vec(),
            ]
        );
    }
}
