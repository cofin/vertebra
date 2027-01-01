use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use parking_lot::Mutex as SyncMutex;
use smallvec::SmallVec;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::{Mutex, Notify, oneshot};

use super::RespEngine;
use super::engine::{batch_read_timeout, command_read_timeout};
use crate::cluster::command_may_invalidate_cache;
use crate::codec::{RespValue, encode_owned_command, try_decode_frame};
use crate::error::RespError;
use crate::pubsub::{
    MAX_PUBSUB_MESSAGES, ParsedPubSubFrame, RespPubSubMessage, classify_pubsub_frame,
};
use crate::tracking::TrackingCache;
use crate::transport::{RespConnection, RespStream};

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

pub(super) enum PendingMuxOp {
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

pub(super) struct PendingSubAck {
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
pub(super) struct CacheEvictOnDrop<'a> {
    cache: Option<&'a TrackingCache>,
}

impl<'a> CacheEvictOnDrop<'a> {
    pub(super) fn new(cache: Option<&'a TrackingCache>) -> Self {
        Self { cache }
    }

    pub(super) fn disarm(&mut self) {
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

pub(super) struct MuxSharedState {
    generation: u64,
    next_op_id: u64,
    pub(super) pending_ops: VecDeque<PendingMuxOp>,
    sinks: HashMap<u64, Arc<SharedListenerSink>>,
    pub(super) subscriptions: HashMap<(PubSubSubKind, String), Vec<u64>>,
    active_server_subs: HashSet<(PubSubSubKind, String)>,
    next_listener_id: u64,
    reader_abort: Option<tokio::task::AbortHandle>,
    runtime_handle: Option<tokio::runtime::Handle>,
    closed: bool,
}

impl MuxSharedState {
    pub(super) fn new() -> Self {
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
    pub(super) state: Arc<SyncMutex<MuxSharedState>>,
    tracking_cache: Option<Arc<TrackingCache>>,
}

impl SharedResp3PubSubMux {
    pub(super) fn new(tracking_cache: Option<Arc<TrackingCache>>) -> Arc<Self> {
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
        let popped = engine
            .pop_pooled_connection(&super::PoolRoute::Standalone)
            .await;
        let mut conn = if let Some(c) = popped {
            c
        } else {
            let target = engine.resolve_standalone_target().await?;
            let after_resolve = engine
                .pop_pooled_connection(&super::PoolRoute::Standalone)
                .await;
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

    pub(crate) async fn execute_batch<S: AsRef<[Vec<u8>]> + Sync>(
        &self,
        engine: &RespEngine,
        cmds: &[S],
    ) -> Result<Vec<RespValue>, RespError> {
        if cmds.is_empty() {
            return Ok(Vec::new());
        }
        let mut buf = BytesMut::new();
        for cmd in cmds {
            encode_owned_command(&mut buf, cmd.as_ref());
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
                    if session_tracked
                        && cmds
                            .iter()
                            .any(|cmd| command_may_invalidate_cache(cmd.as_ref()))
                    {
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

enum FrameAction {
    ReplySingle(oneshot::Sender<Result<RespValue, RespError>>, RespValue),
    ReplyBatch(
        oneshot::Sender<Result<Vec<RespValue>, RespError>>,
        Vec<RespValue>,
    ),
    SubError(Vec<oneshot::Sender<Result<(), RespError>>>, RespError),
    SubAck(oneshot::Sender<Result<(), RespError>>),
    PubSubMessage(SmallVec<[Arc<SharedListenerSink>; 4]>, RespPubSubMessage),
    None,
}

fn classify_pubsub_frame_locked(frame: RespValue, st: &mut MuxSharedState) -> FrameAction {
    match classify_pubsub_frame(frame) {
        ParsedPubSubFrame::Ack { kind, channel } => {
            match take_matching_sub_ack(&mut st.pending_ops, &kind, channel.as_deref()) {
                Some(tx) => FrameAction::SubAck(tx),
                None => FrameAction::None,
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
                _ => return FrameAction::None,
            };
            let Some(ids) = st.subscriptions.get(&key) else {
                return FrameAction::None;
            };
            let targets: SmallVec<[Arc<SharedListenerSink>; 4]> = ids
                .iter()
                .filter_map(|id| st.sinks.get(id).cloned())
                .filter(|s| !s.closed.load(Ordering::Acquire))
                .collect();
            if targets.is_empty() {
                FrameAction::None
            } else {
                FrameAction::PubSubMessage(targets, msg)
            }
        }
        ParsedPubSubFrame::Error(_) | ParsedPubSubFrame::Other => FrameAction::None,
    }
}

fn apply_mux_frame_locked(
    frame: RespValue,
    st: &mut MuxSharedState,
    tracking_cache: &Option<Arc<TrackingCache>>,
) -> FrameAction {
    if matches!(frame.unattributed(), RespValue::Push(_)) {
        if let Some(cache) = tracking_cache
            && cache.handle_push_frame(&frame)
        {
            return FrameAction::None;
        }
        return classify_pubsub_frame_locked(frame, st);
    }

    let is_error = matches!(
        frame.unattributed(),
        RespValue::SimpleError(_) | RespValue::BulkError(_)
    );
    let is_array = matches!(frame.unattributed(), RespValue::Array(_));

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
                classify_pubsub_frame_locked(frame, st)
            } else {
                FrameAction::None
            }
        }
    }
}

fn deliver_frame_action(action: FrameAction) {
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
        FrameAction::SubAck(tx) => {
            let _ = tx.send(Ok(()));
        }
        FrameAction::PubSubMessage(targets, msg) => {
            let mut iter = targets.into_iter().peekable();
            while let Some(sink) = iter.next() {
                let payload = if iter.peek().is_some() {
                    msg.clone()
                } else {
                    let mut q = sink.messages.lock();
                    if q.len() >= MAX_PUBSUB_MESSAGES {
                        let _ = q.pop_front();
                    }
                    q.push_back(msg);
                    drop(q);
                    sink.msg_notify.notify_one();
                    return;
                };
                {
                    let mut q = sink.messages.lock();
                    if q.len() >= MAX_PUBSUB_MESSAGES {
                        let _ = q.pop_front();
                    }
                    q.push_back(payload);
                }
                sink.msg_notify.notify_one();
            }
        }
        FrameAction::None => {}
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
    let mut pending_frames: Vec<RespValue> = Vec::new();
    let mut actions: SmallVec<[FrameAction; 8]> = SmallVec::new();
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
                    }
                    pending_frames.push(frame);
                }
                Ok(None) => break,
                Err(_) => {
                    decode_failed = true;
                    break;
                }
            }
        }
        if decode_failed && let Some(ref cache) = tracking_cache {
            cache.invalidate_key(None);
        }
        if !pending_frames.is_empty() {
            {
                let mut st = state.lock();
                for frame in pending_frames.drain(..) {
                    let action = apply_mux_frame_locked(frame, &mut st, &tracking_cache);
                    if !matches!(action, FrameAction::None) {
                        actions.push(action);
                    }
                }
            }
            for action in actions.drain(..) {
                deliver_frame_action(action);
            }
        }
        if decode_failed {
            fail_mux_session(
                generation,
                &state,
                &has_active,
                "RESP shared mux protocol decode error",
            );
            return;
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
