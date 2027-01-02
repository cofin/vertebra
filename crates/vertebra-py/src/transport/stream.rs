use super::submit::{
    ResponseSubmitter, flush_shm_response_notification, map_shm_submit_err, with_buffer_slice,
};
use super::{INLINE_SUBMIT_THRESHOLD, SHM_RESPONSE_LOCK, SHM_TRANSPORT, shm_transport_initialized};
use crate::asgi::encode_py_headers_into;
use pyo3::exceptions::{PyConnectionResetError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyList};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Condvar, LazyLock, Mutex, OnceLock};
use vertebra_core::bridge::{BatchBridge, ResponseStreamFrame, StreamDelivery};
use vertebra_core::buffer::{ChannelMode, RingLayout};
use vertebra_core::ipc::{
    FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_SSE_ATTACH, FLAG_SSE_PUBLISH, FLAG_STREAMING,
    FLAG_TRAILERS, PUBSUB_STREAM_ID,
};
use vertebra_core::tiered_ring::TieredRingConfig;
use vertebra_core::transport::ring_pair::{RESPONSE_HEADER_SIZE, RingPair};
use vertebra_core::transport::{Backend, Transport, TransportError};

pub(super) fn validate_stream_headers(
    frames: &[StreamFramePart<'_>],
    max_payload: usize,
) -> PyResult<()> {
    if max_payload == 0
        || frames
            .iter()
            .any(|frame| frame.headers_raw.len() > max_payload)
    {
        return Err(PyValueError::new_err(
            "stream frame headers exceed max_stream_frame_payload",
        ));
    }

    Ok(())
}

/// One frame of an ordered response stream: flags, compact headers, and body bytes.
#[derive(Clone, Copy)]
pub(crate) struct StreamFramePart<'a> {
    pub flags: u16,
    pub headers_raw: &'a [u8],
    pub body: &'a [u8],
}

/// Worker-side control state for SHM response streams (backpressure credits and prompt disconnects).
///
/// A background watcher thread (`vertebra-shm-ctrl`) blocks on `RingPair::control_notifier`
/// and updates active streams immediately without holding the GIL while asleep.
pub(crate) mod closed_streams {
    use super::*;

    const EARLY_CLOSED_LIMIT: usize = 4096;

    struct AsyncWaiter {
        loop_obj: Py<PyAny>,
        future: Py<PyAny>,
    }

    struct DisconnectCallback {
        loop_obj: Py<PyAny>,
        target: Py<PyAny>,
        cancel_task: bool,
    }

    struct FlowEntry {
        credits: u64,
        closed: bool,
        waiters: Vec<AsyncWaiter>,
        disconnect_cbs: Vec<DisconnectCallback>,
        sync_disconnects: Vec<Arc<(Mutex<bool>, Condvar)>>,
    }

    struct ControlWakeups {
        wake_ok: Vec<AsyncWaiter>,
        wake_closed: Vec<AsyncWaiter>,
        cancel_cbs: Vec<DisconnectCallback>,
        sync_disconnects: Vec<Arc<(Mutex<bool>, Condvar)>>,
        notify_cv: bool,
    }

    struct ControlState {
        entries: HashMap<u64, FlowEntry>,
        early_closed: HashSet<u64>,
        early_closed_order: VecDeque<u64>,
    }

    impl ControlState {
        fn record_early_closed(&mut self, request_id: u64) {
            if !self.early_closed.insert(request_id) {
                return;
            }
            if self.early_closed_order.len() >= EARLY_CLOSED_LIMIT
                && let Some(evicted) = self.early_closed_order.pop_front()
            {
                self.early_closed.remove(&evicted);
            }
            self.early_closed_order.push_back(request_id);
        }
    }

    enum WakeEntry {
        Credit {
            future: Py<PyAny>,
            closed: bool,
        },
        Disconnect {
            target: Py<PyAny>,
            cancel_task: bool,
        },
    }

    #[pyclass(frozen, immutable_type)]
    struct StreamBatchWakeCallback {
        entries: Mutex<Vec<WakeEntry>>,
    }

    #[pymethods]
    impl StreamBatchWakeCallback {
        fn __call__(&self, py: Python<'_>) -> PyResult<()> {
            let entries = std::mem::take(
                &mut *self
                    .entries
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            for entry in entries {
                match entry {
                    WakeEntry::Credit { future, closed } => {
                        let fut = future.bind(py);
                        let done = match fut
                            .call_method0(pyo3::intern!(py, "done"))
                            .and_then(|res| res.is_truthy())
                        {
                            Ok(is_done) => is_done,
                            Err(err) => {
                                err.write_unraisable(py, Some(fut));
                                continue;
                            }
                        };
                        if done {
                            continue;
                        }
                        if closed {
                            let exc = PyConnectionResetError::new_err("stream closed by peer");
                            let _ = fut.call_method1(pyo3::intern!(py, "set_exception"), (exc,));
                        } else {
                            let _ = fut.call_method1(pyo3::intern!(py, "set_result"), (py.None(),));
                        }
                    }
                    WakeEntry::Disconnect {
                        target,
                        cancel_task,
                    } => {
                        let target = target.bind(py);
                        if cancel_task {
                            let done = match target
                                .call_method0(pyo3::intern!(py, "done"))
                                .and_then(|res| res.is_truthy())
                            {
                                Ok(is_done) => is_done,
                                Err(err) => {
                                    err.write_unraisable(py, Some(target));
                                    continue;
                                }
                            };
                            if !done {
                                let _ = target.call_method0(pyo3::intern!(py, "cancel"));
                            }
                        } else {
                            let _ = target.call0();
                        }
                    }
                }
            }
            Ok(())
        }

        fn __traverse__(
            &self,
            visit: pyo3::pyclass::PyVisit<'_>,
        ) -> Result<(), pyo3::pyclass::PyTraverseError> {
            if let Ok(entries) = self.entries.try_lock() {
                for entry in entries.iter() {
                    match entry {
                        WakeEntry::Credit { future, .. } => visit.call(future)?,
                        WakeEntry::Disconnect { target, .. } => visit.call(target)?,
                    }
                }
            }
            Ok(())
        }

        fn __clear__(&self) {
            let entries = std::mem::take(
                &mut *self
                    .entries
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            drop(entries);
        }
    }

    static CONTROL_DRAIN_LOCK: Mutex<()> = Mutex::new(());
    static CONTROL: LazyLock<Mutex<ControlState>> = LazyLock::new(|| {
        Mutex::new(ControlState {
            entries: HashMap::new(),
            early_closed: HashSet::new(),
            early_closed_order: VecDeque::new(),
        })
    });
    static CREDIT_CV: LazyLock<Condvar> = LazyLock::new(Condvar::new);

    fn state_lock() -> std::sync::MutexGuard<'static, ControlState> {
        CONTROL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[inline]
    fn initial_stream_credit() -> u64 {
        if let Some(transport) = SHM_TRANSPORT.get()
            && let Backend::SharedMemory(rp) = transport.backend()
        {
            return (rp.stream_queue_depth() as u64).max(1);
        }
        64
    }

    fn schedule_batched_wakeups(
        py: Python<'_>,
        wake_ok: Vec<AsyncWaiter>,
        wake_closed: Vec<AsyncWaiter>,
        cancel_cbs: Vec<DisconnectCallback>,
    ) {
        let mut by_loop: Vec<(Py<PyAny>, Vec<WakeEntry>)> = Vec::new();
        let mut push_for_loop = |loop_obj: Py<PyAny>, entry: WakeEntry| {
            let loop_ptr = loop_obj.as_ptr();
            if let Some((_, entries)) = by_loop.iter_mut().find(|(lp, _)| lp.as_ptr() == loop_ptr) {
                entries.push(entry);
            } else {
                by_loop.push((loop_obj, vec![entry]));
            }
        };
        for waiter in wake_ok {
            push_for_loop(
                waiter.loop_obj,
                WakeEntry::Credit {
                    future: waiter.future,
                    closed: false,
                },
            );
        }
        for waiter in wake_closed {
            push_for_loop(
                waiter.loop_obj,
                WakeEntry::Credit {
                    future: waiter.future,
                    closed: true,
                },
            );
        }
        for item in cancel_cbs {
            push_for_loop(
                item.loop_obj,
                WakeEntry::Disconnect {
                    target: item.target,
                    cancel_task: item.cancel_task,
                },
            );
        }
        for (loop_obj, entries) in by_loop {
            if let Ok(cb) = Py::new(
                py,
                StreamBatchWakeCallback {
                    entries: Mutex::new(entries),
                },
            ) {
                let _ = loop_obj
                    .bind(py)
                    .call_method1(pyo3::intern!(py, "call_soon_threadsafe"), (cb,));
            }
        }
    }

    /// Spawn the single worker-side control watcher thread monitoring closed streams & credits.
    pub(crate) fn start_shm_control_watcher(ring_pair: Arc<RingPair>) {
        static WATCHER_STARTED: OnceLock<()> = OnceLock::new();
        WATCHER_STARTED.get_or_init(|| {
            let _ = std::thread::Builder::new()
                .name("vertebra-shm-ctrl".to_string())
                .spawn(move || {
                    let mut closed_ids = Vec::with_capacity(64);
                    let mut credit_grants = Vec::with_capacity(128);
                    loop {
                        closed_ids.clear();
                        credit_grants.clear();
                        let wakeups = {
                            let _drain_guard = CONTROL_DRAIN_LOCK
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            ring_pair.drain_closed_streams(&mut closed_ids);
                            ring_pair.drain_stream_credits(&mut credit_grants);
                            if !closed_ids.is_empty() || !credit_grants.is_empty() {
                                Some(apply_control_events_state(&closed_ids, &credit_grants))
                            } else {
                                None
                            }
                        };
                        if let Some(wakeups) = wakeups {
                            dispatch_control_wakeups(None, wakeups);
                        }
                        if ring_pair.prepare_control_sleep() {
                            let _ = ring_pair.control_notifier.wait(-1);
                            let _ = ring_pair.control_notifier.clear();
                            ring_pair.cancel_control_sleep();
                        }
                    }
                });
        });
    }

    fn apply_control_events_state(
        closed_ids: &[u64],
        credit_grants: &[(u64, u64)],
    ) -> ControlWakeups {
        let mut wake_ok: Vec<AsyncWaiter> = Vec::new();
        let mut wake_closed: Vec<AsyncWaiter> = Vec::new();
        let mut cancel_cbs: Vec<DisconnectCallback> = Vec::new();
        let mut sync_disconnects: Vec<Arc<(Mutex<bool>, Condvar)>> = Vec::new();
        let mut notify_cv = false;
        {
            let mut st = state_lock();
            for &(request_id, grant) in credit_grants {
                if grant == 0 {
                    continue;
                }
                if let Some(entry) = st.entries.get_mut(&request_id)
                    && !entry.closed
                {
                    entry.credits = entry.credits.saturating_add(grant);
                    notify_cv = true;
                    if !entry.waiters.is_empty() {
                        wake_ok.append(&mut entry.waiters);
                    }
                }
            }
            for &request_id in closed_ids {
                notify_cv = true;
                if let Some(entry) = st.entries.get_mut(&request_id) {
                    entry.closed = true;
                    wake_closed.append(&mut entry.waiters);
                    cancel_cbs.append(&mut entry.disconnect_cbs);
                    sync_disconnects.append(&mut entry.sync_disconnects);
                } else {
                    st.record_early_closed(request_id);
                }
            }
        }
        ControlWakeups {
            wake_ok,
            wake_closed,
            cancel_cbs,
            sync_disconnects,
            notify_cv,
        }
    }

    fn dispatch_control_wakeups(py: Option<Python<'_>>, wakeups: ControlWakeups) {
        if wakeups.notify_cv {
            CREDIT_CV.notify_all();
        }
        for signal in wakeups.sync_disconnects {
            {
                let mut flag = signal
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *flag = true;
            }
            signal.1.notify_all();
        }
        if !wakeups.wake_ok.is_empty()
            || !wakeups.wake_closed.is_empty()
            || !wakeups.cancel_cbs.is_empty()
        {
            if let Some(py) = py {
                schedule_batched_wakeups(
                    py,
                    wakeups.wake_ok,
                    wakeups.wake_closed,
                    wakeups.cancel_cbs,
                );
            } else {
                Python::attach(|py| {
                    schedule_batched_wakeups(
                        py,
                        wakeups.wake_ok,
                        wakeups.wake_closed,
                        wakeups.cancel_cbs,
                    );
                });
            }
        }
    }

    fn drain_ring_control_now(py: Option<Python<'_>>) {
        let Some(transport) = SHM_TRANSPORT.get() else {
            return;
        };
        let Backend::SharedMemory(rp) = transport.backend() else {
            return;
        };
        if rp.closed_streams.is_empty() && rp.stream_credits.is_empty() {
            return;
        }
        let wakeups = {
            let _drain_guard = CONTROL_DRAIN_LOCK
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut closed_ids = Vec::new();
            let mut credits = Vec::new();
            rp.drain_closed_streams(&mut closed_ids);
            rp.drain_stream_credits(&mut credits);
            if !closed_ids.is_empty() || !credits.is_empty() {
                Some(apply_control_events_state(&closed_ids, &credits))
            } else {
                None
            }
        };
        if let Some(wakeups) = wakeups {
            dispatch_control_wakeups(py, wakeups);
        }
    }

    /// Ensure an active flow-control entry exists for `request_id` (returns `false` if already closed).
    pub(crate) fn ensure_stream_entry(request_id: u64) -> bool {
        if SHM_TRANSPORT.get().is_none() {
            return true;
        }
        let initial = initial_stream_credit();
        let mut st = state_lock();
        if st.early_closed.contains(&request_id) {
            return false;
        }
        if let Some(entry) = st.entries.get(&request_id) {
            return !entry.closed;
        }
        st.entries.insert(
            request_id,
            FlowEntry {
                credits: initial,
                closed: false,
                waiters: Vec::new(),
                disconnect_cbs: Vec::new(),
                sync_disconnects: Vec::new(),
            },
        );
        true
    }

    /// Start tracking client close for `request_id` (SHM mode only).
    pub(crate) fn register_stream(request_id: u64) {
        let _ = ensure_stream_entry(request_id);
    }

    /// Register an async task for credit backpressure and immediate disconnect cancellation.
    pub(crate) fn register_async_stream(
        py: Python<'_>,
        request_id: u64,
        loop_obj: &Bound<'_, PyAny>,
        task_obj: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        if SHM_TRANSPORT.get().is_none() {
            return Ok(());
        }
        drain_ring_control_now(Some(py));
        let initial = initial_stream_credit();
        let mut st = state_lock();
        if st.early_closed.contains(&request_id)
            || st.entries.get(&request_id).is_some_and(|e| e.closed)
        {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        let entry = st.entries.entry(request_id).or_insert_with(|| FlowEntry {
            credits: initial,
            closed: false,
            waiters: Vec::new(),
            disconnect_cbs: Vec::new(),
            sync_disconnects: Vec::new(),
        });
        if let Some(task) = task_obj
            && !entry.disconnect_cbs.iter().any(|cb| cb.cancel_task)
        {
            entry.disconnect_cbs.push(DisconnectCallback {
                loop_obj: loop_obj.clone().unbind(),
                target: task.clone().unbind(),
                cancel_task: true,
            });
        }
        Ok(())
    }

    /// Register a synchronous disconnect condition variable for `request_id` (SHM mode).
    pub(crate) fn register_sync_disconnect(
        py: Option<Python<'_>>,
        request_id: u64,
        signal: Arc<(Mutex<bool>, Condvar)>,
    ) {
        if SHM_TRANSPORT.get().is_none() {
            return;
        }
        drain_ring_control_now(py);
        let initial = initial_stream_credit();
        let mut st = state_lock();
        if st.early_closed.contains(&request_id)
            || st.entries.get(&request_id).is_some_and(|e| e.closed)
        {
            drop(st);
            {
                let mut flag = signal
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *flag = true;
            }
            signal.1.notify_all();
            return;
        }
        let entry = st.entries.entry(request_id).or_insert_with(|| FlowEntry {
            credits: initial,
            closed: false,
            waiters: Vec::new(),
            disconnect_cbs: Vec::new(),
            sync_disconnects: Vec::new(),
        });
        if !entry
            .sync_disconnects
            .iter()
            .any(|existing| Arc::ptr_eq(existing, &signal))
        {
            entry.sync_disconnects.push(signal);
        }
    }

    /// Register an async protocol disconnect callback (`target()` called on client disconnect).
    pub(crate) fn register_disconnect_callback(
        py: Python<'_>,
        request_id: u64,
        loop_obj: &Bound<'_, PyAny>,
        callback: Py<PyAny>,
    ) -> PyResult<()> {
        if SHM_TRANSPORT.get().is_none() {
            return Ok(());
        }
        drain_ring_control_now(Some(py));
        let initial = initial_stream_credit();
        let mut st = state_lock();
        if st.early_closed.contains(&request_id)
            || st.entries.get(&request_id).is_some_and(|e| e.closed)
        {
            drop(st);
            let _ = callback.bind(py).call0();
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        let entry = st.entries.entry(request_id).or_insert_with(|| FlowEntry {
            credits: initial,
            closed: false,
            waiters: Vec::new(),
            disconnect_cbs: Vec::new(),
            sync_disconnects: Vec::new(),
        });
        if entry.disconnect_cbs.is_empty() {
            entry.disconnect_cbs.push(DisconnectCallback {
                loop_obj: loop_obj.clone().unbind(),
                target: callback,
                cancel_task: false,
            });
        } else {
            drop(callback);
        }
        Ok(())
    }

    /// Return `None` immediately when stream credit is available, or an `asyncio.Future` when paused.
    pub(crate) fn wait_credit_future(
        py: Python<'_>,
        request_id: u64,
        loop_obj: &Bound<'_, PyAny>,
    ) -> PyResult<Option<Py<PyAny>>> {
        if SHM_TRANSPORT.get().is_none() {
            return Ok(None);
        }
        drain_ring_control_now(Some(py));
        let initial = initial_stream_credit();
        let mut st = state_lock();
        if st.early_closed.contains(&request_id) {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        let entry = st.entries.entry(request_id).or_insert_with(|| FlowEntry {
            credits: initial,
            closed: false,
            waiters: Vec::new(),
            disconnect_cbs: Vec::new(),
            sync_disconnects: Vec::new(),
        });
        if entry.closed {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        if entry.credits > 0 {
            return Ok(None);
        }
        let fut = loop_obj
            .call_method0(pyo3::intern!(py, "create_future"))?
            .unbind();
        entry.waiters.push(AsyncWaiter {
            loop_obj: loop_obj.clone().unbind(),
            future: fut.clone_ref(py),
        });
        Ok(Some(fut))
    }

    /// Block a detached thread until one stream frame credit is available (or closed).
    pub(crate) fn consume_credit_blocking(request_id: u64) -> bool {
        if SHM_TRANSPORT.get().is_none() {
            return true;
        }
        let mut st = state_lock();
        loop {
            if st.early_closed.contains(&request_id) {
                return false;
            }
            let Some(entry) = st.entries.get_mut(&request_id) else {
                return true;
            };
            if entry.closed {
                return false;
            }
            if entry.credits > 0 {
                entry.credits -= 1;
                return true;
            }
            st = CREDIT_CV
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum InlineCreditOutcome {
        Accepted,
        Closed,
        WouldBlock,
    }

    /// Try to ensure the stream entry exists and consume one credit without blocking.
    pub(crate) fn try_consume_credit_inline(
        request_id: u64,
        needs_credit: bool,
    ) -> InlineCreditOutcome {
        let mut st = state_lock();
        if st.early_closed.contains(&request_id) {
            return InlineCreditOutcome::Closed;
        }
        let initial = initial_stream_credit();
        let entry = st.entries.entry(request_id).or_insert_with(|| FlowEntry {
            credits: initial,
            closed: false,
            waiters: Vec::new(),
            disconnect_cbs: Vec::new(),
            sync_disconnects: Vec::new(),
        });
        if entry.closed {
            return InlineCreditOutcome::Closed;
        }
        if !needs_credit {
            return InlineCreditOutcome::Accepted;
        }
        if entry.credits > 0 {
            entry.credits -= 1;
            InlineCreditOutcome::Accepted
        } else {
            InlineCreditOutcome::WouldBlock
        }
    }

    fn drop_entry_detached(removed: Option<FlowEntry>) {
        if let Some(entry) = removed
            && (!entry.waiters.is_empty() || !entry.disconnect_cbs.is_empty())
        {
            let _ = Python::try_attach(|_| {
                drop(entry);
            });
        }
    }

    /// Stop tracking `request_id` and drop any stored waiters/callbacks safely under the GIL if needed.
    pub(crate) fn forget_stream(request_id: u64) {
        let removed = {
            let mut st = state_lock();
            st.early_closed.remove(&request_id);
            st.entries.remove(&request_id)
        };
        drop_entry_detached(removed);
    }

    /// Drop any live flow-control entry for `request_id` while keeping its closed tombstone.
    pub(crate) fn forget_entry_keeping_closed(request_id: u64) {
        let removed = {
            let mut st = state_lock();
            let entry = st.entries.remove(&request_id);
            st.record_early_closed(request_id);
            entry
        };
        drop_entry_detached(removed);
    }

    /// Stop tracking `request_id` while already holding `py`.
    pub(crate) fn forget_stream_with_py(_py: Python<'_>, request_id: u64) {
        let removed = {
            let mut st = state_lock();
            st.early_closed.remove(&request_id);
            st.entries.remove(&request_id)
        };
        drop(removed);
    }

    /// Drop any live flow-control entry for `request_id` while keeping its closed tombstone.
    pub(crate) fn forget_entry_keeping_closed_with_py(_py: Python<'_>, request_id: u64) {
        let removed = {
            let mut st = state_lock();
            let entry = st.entries.remove(&request_id);
            st.record_early_closed(request_id);
            entry
        };
        drop(removed);
    }

    /// Whether a close notice for `request_id` has been received (SHM mode).
    pub(crate) fn reported_closed(request_id: u64) -> bool {
        if SHM_TRANSPORT.get().is_none() {
            return false;
        }
        let st = state_lock();
        st.early_closed.contains(&request_id)
            || st.entries.get(&request_id).is_some_and(|e| e.closed)
    }

    /// Whether the client of response stream `request_id` went away.
    pub(crate) fn stream_closed(py: Option<Python<'_>>, request_id: u64) -> bool {
        if SHM_TRANSPORT.get().is_some() {
            drain_ring_control_now(py);
            return reported_closed(request_id);
        }
        let Some(bridge) = BatchBridge::get() else {
            return false;
        };
        let probe = ResponseStreamFrame {
            request_id,
            status: 200,
            flags: FLAG_STREAMING,
            headers_raw: bytes::Bytes::new(),
            body: bytes::Bytes::new(),
        };
        let check = || {
            matches!(
                bridge.submit_stream_frame(probe),
                Ok(StreamDelivery::Closed) | Err(_)
            )
        };
        match py {
            Some(py) => py.detach(check),
            None => check(),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn forget_entry_keeping_closed_preserves_tombstone_and_drops_entry() {
            Python::initialize();
            let request_id = u64::MAX - 42;
            {
                let mut st = state_lock();
                st.early_closed.remove(&request_id);
                st.entries.insert(
                    request_id,
                    FlowEntry {
                        credits: 4,
                        closed: true,
                        waiters: Vec::new(),
                        disconnect_cbs: Vec::new(),
                        sync_disconnects: Vec::new(),
                    },
                );
            }
            Python::attach(|py| {
                forget_entry_keeping_closed_with_py(py, request_id);
                {
                    let st = state_lock();
                    assert!(!st.entries.contains_key(&request_id));
                    assert!(st.early_closed.contains(&request_id));
                }
                assert_eq!(
                    try_consume_credit_inline(request_id, true),
                    InlineCreditOutcome::Closed
                );
                assert!(!state_lock().entries.contains_key(&request_id));
                forget_stream_with_py(py, request_id);
            });

            {
                let mut st = state_lock();
                st.entries.insert(
                    request_id,
                    FlowEntry {
                        credits: 0,
                        closed: true,
                        waiters: Vec::new(),
                        disconnect_cbs: Vec::new(),
                        sync_disconnects: Vec::new(),
                    },
                );
            }
            forget_entry_keeping_closed(request_id);
            {
                let st = state_lock();
                assert!(!st.entries.contains_key(&request_id));
                assert!(st.early_closed.contains(&request_id));
            }
            assert_eq!(
                try_consume_credit_inline(request_id, true),
                InlineCreditOutcome::Closed
            );
            assert!(!state_lock().entries.contains_key(&request_id));
            forget_stream(request_id);
        }

        #[test]
        fn apply_control_events_wakes_sync_disconnect_waiters() {
            let request_id = u64::MAX - 43;
            let signal = Arc::new((Mutex::new(false), Condvar::new()));
            {
                let mut st = state_lock();
                st.early_closed.remove(&request_id);
                st.entries.insert(
                    request_id,
                    FlowEntry {
                        credits: 4,
                        closed: false,
                        waiters: Vec::new(),
                        disconnect_cbs: Vec::new(),
                        sync_disconnects: vec![Arc::clone(&signal)],
                    },
                );
            }
            let wakeups = apply_control_events_state(&[request_id], &[]);
            dispatch_control_wakeups(None, wakeups);
            assert!(*signal.0.lock().unwrap());
            forget_stream(request_id);
        }
    }
}

/// Return `True` when this worker initialized the SHM transport backend.
#[pyfunction]
#[pyo3(name = "is_shm_transport")]
pub fn is_shm_transport() -> bool {
    shm_transport_initialized()
}

/// Register an async streaming task for SHM flow-control credits and disconnect cancellation.
#[pyfunction]
#[pyo3(name = "stream_register_async", signature = (request_id, loop_obj, task_obj=None))]
pub fn stream_register_async(
    py: Python<'_>,
    request_id: u64,
    loop_obj: &Bound<'_, PyAny>,
    task_obj: Option<&Bound<'_, PyAny>>,
) -> PyResult<()> {
    closed_streams::register_async_stream(py, request_id, loop_obj, task_obj)
}

/// Return `None` if stream credit is ready, or an `asyncio.Future` that resolves on credit grant.
#[pyfunction]
#[pyo3(name = "stream_wait_credit")]
pub fn stream_wait_credit(
    py: Python<'_>,
    request_id: u64,
    loop_obj: &Bound<'_, PyAny>,
) -> PyResult<Option<Py<PyAny>>> {
    closed_streams::wait_credit_future(py, request_id, loop_obj)
}

/// Unregister a completed or cancelled stream entry from SHM flow-control state.
#[pyfunction]
#[pyo3(name = "stream_unregister")]
pub fn stream_unregister(py: Python<'_>, request_id: u64) {
    closed_streams::forget_stream_with_py(py, request_id);
}

/// Return `True` if the supervisor has reported client disconnect for `request_id`.
#[pyfunction]
#[pyo3(name = "stream_is_closed")]
pub fn stream_is_closed(py: Python<'_>, request_id: u64) -> bool {
    closed_streams::stream_closed(Some(py), request_id)
}

#[inline]
pub(super) fn default_max_stream_frame_payload() -> usize {
    let tier = TieredRingConfig::default().xlarge;
    let layout = RingLayout::new(tier.slot_size, tier.slot_count, ChannelMode::Spsc);
    layout
        .slot_size
        .saturating_sub(8)
        .saturating_sub(RESPONSE_HEADER_SIZE)
}

#[inline]
pub(super) fn transport_max_stream_frame_payload(transport: &Transport) -> usize {
    if let Backend::SharedMemory(rp) = transport.backend() {
        return rp.max_stream_frame_payload();
    }
    default_max_stream_frame_payload()
}

#[inline]
pub(super) fn for_each_stream_chunk<E>(
    flags: u16,
    headers_raw: &[u8],
    body: &[u8],
    max_payload: usize,
    mut emit: impl FnMut(u16, &[u8], &[u8]) -> Result<(), E>,
) -> Result<(), E> {
    if headers_raw.len().saturating_add(body.len()) <= max_payload {
        return emit(flags, headers_raw, body);
    }

    let terminal_mask = FLAG_FINAL | FLAG_ERROR | FLAG_TRAILERS;
    let first_base_flags = (flags & !terminal_mask) | FLAG_STREAMING;
    let first_body_len = max_payload
        .saturating_sub(headers_raw.len())
        .min(body.len());
    let first_is_last = first_body_len == body.len();
    let first_flags = if first_is_last {
        first_base_flags | (flags & terminal_mask)
    } else {
        first_base_flags
    };
    emit(first_flags, headers_raw, &body[..first_body_len])?;

    let mut offset = first_body_len;
    let cont_base_flags = first_base_flags & !FLAG_HEADERS_SENT;
    while offset < body.len() {
        let end = (offset + max_payload).min(body.len());
        let is_last = end == body.len();
        let chunk_flags = if is_last {
            cont_base_flags | (flags & terminal_mask)
        } else {
            cont_base_flags
        };
        emit(chunk_flags, b"", &body[offset..end])?;
        offset = end;
    }
    Ok(())
}

/// Return the maximum combined compact-header and body byte payload of a single `VRE2` stream frame.
#[pyfunction]
#[pyo3(name = "max_stream_frame_payload")]
pub fn max_stream_frame_payload() -> usize {
    if let Some(transport) = SHM_TRANSPORT.get() {
        return transport_max_stream_frame_payload(transport);
    }
    default_max_stream_frame_payload()
}

/// Submit an ordered streaming response frame across the active embedded or SHM transport.
#[pyfunction]
#[pyo3(
    name = "submit_stream_frame",
    signature = (request_id, status, flags, headers, body)
)]
pub fn submit_stream_frame(
    py: Python<'_>,
    request_id: u64,
    status: u16,
    flags: u16,
    headers: Option<&Bound<'_, PyAny>>,
    body: &Bound<'_, PyAny>,
) -> PyResult<()> {
    let mut headers_raw = Vec::new();
    if let Some(hdrs) = headers
        && !hdrs.is_none()
    {
        let mut has_cl = false;
        encode_py_headers_into(py, hdrs, &mut headers_raw, &mut has_cl)?;
    }
    with_buffer_slice(py, body, |body_slice| {
        ResponseSubmitter::submit_stream_frame_inner(
            py,
            request_id,
            status,
            flags,
            &headers_raw,
            body_slice,
        )
    })
}

/// Register or clear an in-process Python stream sink callback for unit testing.
#[pyfunction]
#[pyo3(name = "set_stream_sink", signature = (sink=None))]
pub fn set_stream_sink_py(_py: Python<'_>, sink: Option<Py<PyAny>>) -> PyResult<()> {
    let bridge = BatchBridge::get().ok_or_else(|| {
        PyRuntimeError::new_err("transport not initialized; call init_transport() first")
    })?;
    let Some(cb) = sink else {
        bridge.clear_stream_sink();
        return Ok(());
    };
    bridge.set_stream_sink(Arc::new(move |frame: ResponseStreamFrame| {
        Python::attach(|py| {
            let pairs: Vec<(Bound<'_, PyBytes>, Bound<'_, PyBytes>)> = frame
                .iter_headers()
                .map(|(k, v)| (PyBytes::new(py, k), PyBytes::new(py, v)))
                .collect();
            let Ok(py_headers) = PyList::new(py, pairs) else {
                return StreamDelivery::Closed;
            };
            let py_body = PyBytes::new(py, &frame.body);
            match cb.call1(
                py,
                (
                    frame.request_id,
                    frame.status,
                    frame.flags,
                    py_headers,
                    py_body,
                ),
            ) {
                Ok(ret) => {
                    if ret.bind(py).is(PyBool::new(py, false)) {
                        StreamDelivery::Closed
                    } else {
                        StreamDelivery::Accepted
                    }
                }
                Err(_) => StreamDelivery::Closed,
            }
        })
    }));
    Ok(())
}

fn send_shm_stream_frame_detached(
    transport: &Transport,
    pending_notification: &mut bool,
    request_id: u64,
    status: u16,
    flags: u16,
    headers_raw: &[u8],
    body: &[u8],
) -> Result<(), TransportError> {
    let Backend::SharedMemory(rp) = transport.backend() else {
        return Err(TransportError::Disconnected);
    };
    match rp.send_stream_frame(request_id, status, flags, headers_raw, body) {
        Ok(()) => {
            *pending_notification = true;
            Ok(())
        }
        Err(vertebra_core::transport::ring_pair::RingPairError::Channel(
            vertebra_core::channel::ChannelError::Full,
        )) => {
            transport.notify_response()?;
            *pending_notification = false;
            rp.send_stream_frame_blocking(request_id, status, flags, headers_raw, body)
                .map_err(|_| TransportError::Disconnected)?;
            *pending_notification = true;
            Ok(())
        }
        Err(_) => {
            flush_shm_response_notification(transport, pending_notification)?;
            Err(TransportError::Disconnected)
        }
    }
}

pub(super) fn submit_shm_stream_frames_on_transport(
    transport: &Transport,
    request_id: u64,
    status: u16,
    frames: &[StreamFramePart<'_>],
) -> Result<StreamDelivery, (bool, TransportError)> {
    let max_payload = transport_max_stream_frame_payload(transport);
    if max_payload == 0
        || frames
            .iter()
            .any(|frame| frame.headers_raw.len() > max_payload)
    {
        return Err((false, TransportError::Disconnected));
    }
    let is_control_channel = request_id == PUBSUB_STREAM_ID
        || frames
            .iter()
            .all(|frame| (frame.flags & (FLAG_SSE_PUBLISH | FLAG_SSE_ATTACH)) != 0);
    if !is_control_channel && !closed_streams::ensure_stream_entry(request_id) {
        return Ok(StreamDelivery::Closed);
    }
    let mut aborted_closed = false;
    let mut terminal_sent = false;
    let mut pending_notification = false;
    for frame in frames {
        if aborted_closed {
            break;
        }
        let frame_is_control = request_id == PUBSUB_STREAM_ID
            || (frame.flags & (FLAG_SSE_PUBLISH | FLAG_SSE_ATTACH)) != 0;
        let frame_res = for_each_stream_chunk(
            frame.flags,
            frame.headers_raw,
            frame.body,
            max_payload,
            |chunk_flags, chunk_headers, chunk_body| -> Result<(), (bool, TransportError)> {
                if aborted_closed {
                    return Ok(());
                }
                if !frame_is_control && !chunk_body.is_empty() {
                    if pending_notification {
                        let _shm_guard = SHM_RESPONSE_LOCK.acquire_detached();
                        flush_shm_response_notification(transport, &mut pending_notification)
                            .map_err(|e| (true, e))?;
                    }
                    if !closed_streams::consume_credit_blocking(request_id) {
                        closed_streams::forget_entry_keeping_closed(request_id);
                        aborted_closed = true;
                        return Ok(());
                    }
                }
                let _shm_guard = SHM_RESPONSE_LOCK.acquire_detached();
                send_shm_stream_frame_detached(
                    transport,
                    &mut pending_notification,
                    request_id,
                    status,
                    chunk_flags,
                    chunk_headers,
                    chunk_body,
                )
                .map_err(|e| (false, e))?;
                if !frame_is_control && (chunk_flags & (FLAG_FINAL | FLAG_ERROR)) != 0 {
                    terminal_sent = true;
                }
                Ok(())
            },
        );
        if let Err(err) = frame_res {
            if pending_notification {
                let _shm_guard = SHM_RESPONSE_LOCK.acquire_detached();
                let _ = flush_shm_response_notification(transport, &mut pending_notification);
            }
            return Err(err);
        }
    }
    if pending_notification {
        let _shm_guard = SHM_RESPONSE_LOCK.acquire_detached();
        flush_shm_response_notification(transport, &mut pending_notification)
            .map_err(|e| (true, e))?;
    }
    if aborted_closed {
        return Ok(StreamDelivery::Closed);
    }
    if !is_control_channel && terminal_sent {
        closed_streams::forget_stream(request_id);
    }
    Ok(StreamDelivery::Accepted)
}

pub(crate) fn submit_shm_stream_frames_detached(
    request_id: u64,
    status: u16,
    frames: &[StreamFramePart<'_>],
) -> Result<StreamDelivery, (bool, TransportError)> {
    let Some(transport) = SHM_TRANSPORT.get() else {
        return Err((false, TransportError::Disconnected));
    };
    submit_shm_stream_frames_on_transport(transport, request_id, status, frames)
}

pub(super) fn submit_shm_stream_frames(
    py: Python<'_>,
    transport: &Transport,
    request_id: u64,
    status: u16,
    frames: &[StreamFramePart<'_>],
) -> PyResult<StreamDelivery> {
    let max_payload = transport_max_stream_frame_payload(transport);
    if max_payload == 0
        || frames
            .iter()
            .any(|frame| frame.headers_raw.len() > max_payload)
    {
        return Err(PyValueError::new_err(
            "stream frame headers exceed max_stream_frame_payload",
        ));
    }
    let is_control_channel = request_id == PUBSUB_STREAM_ID
        || frames
            .iter()
            .all(|frame| (frame.flags & (FLAG_SSE_PUBLISH | FLAG_SSE_ATTACH)) != 0);
    if !is_control_channel && closed_streams::reported_closed(request_id) {
        return Ok(StreamDelivery::Closed);
    }

    if let [frame] = frames
        && frame.headers_raw.len().saturating_add(frame.body.len())
            <= INLINE_SUBMIT_THRESHOLD.min(max_payload)
        && let Backend::SharedMemory(rp) = transport.backend()
    {
        let credit = if is_control_channel {
            closed_streams::InlineCreditOutcome::Accepted
        } else {
            closed_streams::try_consume_credit_inline(request_id, !frame.body.is_empty())
        };
        match credit {
            closed_streams::InlineCreditOutcome::Closed => {
                closed_streams::forget_entry_keeping_closed_with_py(py, request_id);
                return Ok(StreamDelivery::Closed);
            }
            closed_streams::InlineCreditOutcome::Accepted => {
                let _shm_guard = SHM_RESPONSE_LOCK.acquire(py);
                match rp.send_stream_frame(
                    request_id,
                    status,
                    frame.flags,
                    frame.headers_raw,
                    frame.body,
                ) {
                    Ok(()) => {
                        let mut pending = true;
                        flush_shm_response_notification(transport, &mut pending)
                            .map_err(|e| map_shm_submit_err((true, e)))?;
                    }
                    Err(vertebra_core::transport::ring_pair::RingPairError::Channel(
                        vertebra_core::channel::ChannelError::Full,
                    )) => {
                        py.detach(|| -> Result<(), (bool, TransportError)> {
                            transport.notify_response().map_err(|e| (true, e))?;
                            rp.send_stream_frame_blocking(
                                request_id,
                                status,
                                frame.flags,
                                frame.headers_raw,
                                frame.body,
                            )
                            .map_err(|_| (false, TransportError::Disconnected))?;
                            let mut p = true;
                            flush_shm_response_notification(transport, &mut p)
                                .map_err(|e| (true, e))
                        })
                        .map_err(map_shm_submit_err)?;
                    }
                    Err(_) => {
                        return Err(map_shm_submit_err((false, TransportError::Disconnected)));
                    }
                }
                drop(_shm_guard);
                if !is_control_channel && (frame.flags & (FLAG_FINAL | FLAG_ERROR)) != 0 {
                    closed_streams::forget_stream_with_py(py, request_id);
                }
                return Ok(StreamDelivery::Accepted);
            }
            closed_streams::InlineCreditOutcome::WouldBlock => {}
        }
    }

    py.detach(|| submit_shm_stream_frames_on_transport(transport, request_id, status, frames))
        .map_err(map_shm_submit_err)
}
