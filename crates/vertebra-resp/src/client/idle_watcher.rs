use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};

use parking_lot::Mutex as SyncMutex;
use tokio::task::JoinHandle;

use super::CheckedOutConnection;
use crate::tracking::TrackingCache;
use crate::transport::RespConnection;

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
    pub(super) fn new() -> Self {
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
pub(super) struct IdleTrackingWatcher {
    inner: SyncMutex<IdleWatcherInner>,
}

impl IdleTrackingWatcher {
    pub(super) fn new() -> Self {
        Self {
            inner: SyncMutex::new(IdleWatcherInner {
                active: None,
                closed: false,
                #[cfg(test)]
                spawn_count: 0,
            }),
        }
    }

    pub(super) fn park(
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

    pub(super) fn shutdown(&self) {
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
    pub(super) fn abort_handle(&self) -> Option<tokio::task::AbortHandle> {
        self.inner
            .lock()
            .active
            .as_ref()
            .map(|active| active.task.abort_handle())
    }

    #[cfg(test)]
    pub(super) fn spawn_count(&self) -> usize {
        self.inner.lock().spawn_count
    }

    #[cfg(test)]
    pub(super) fn has_registered_waker(&self) -> bool {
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

pub(super) enum PooledConn {
    Idle(RespConnection),
    TrackingWatched(IdleWatcher),
}

pub(super) struct IdleWatcher {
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

    pub(super) fn is_alive(&self) -> bool {
        let Some(state) = self.state.upgrade() else {
            return false;
        };
        let st = state.lock();
        st.alive && st.contains(self.slot_idx, self.generation)
    }

    #[cfg(test)]
    pub(super) fn buffered_bytes(&self) -> Option<usize> {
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
    pub(super) fn is_alive(&self) -> bool {
        match self {
            Self::Idle(_) => true,
            Self::TrackingWatched(watcher) => watcher.is_alive(),
        }
    }

    pub(super) fn reclaim(self) -> Option<RespConnection> {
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
