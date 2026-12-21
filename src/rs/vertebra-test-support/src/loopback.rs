//! Ephemeral `127.0.0.1:0` loopback TCP server lifecycle, event logging, and fault injection.

use std::any::Any;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinSet;

type PanicPayload = Box<dyn Any + Send + 'static>;

/// Thread-safe `(conn_id, event_label)` log shared between a [`LoopbackServer`] and test assertions.
#[derive(Debug, Default, Clone)]
pub struct EventLog {
    entries: Arc<Mutex<Vec<(usize, String)>>>,
}

impl EventLog {
    /// Create an empty event log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a connection-scoped event.
    pub fn push(&self, conn_id: usize, event: impl Into<String>) {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((conn_id, event.into()));
    }

    /// Return a cloned snapshot of all recorded events.
    #[must_use]
    pub fn snapshot(&self) -> Vec<(usize, String)> {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Return the current number of recorded events.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Return `true` when no events have been recorded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Count events matching a predicate.
    #[must_use]
    pub fn count_matching(&self, predicate: impl Fn(&(usize, String)) -> bool) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|entry| predicate(entry))
            .count()
    }

    /// Clear all recorded events.
    pub fn clear(&self) {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

/// Shared fault-injection switches and query-blocking barrier for loopback protocol servers.
#[derive(Debug, Default, Clone)]
pub struct FaultController {
    fail_commit: Arc<AtomicBool>,
    fail_rollback: Arc<AtomicBool>,
    block_query: Arc<AtomicBool>,
    blocked_entered: Arc<AtomicUsize>,
    release_blocked: Arc<Notify>,
}

impl FaultController {
    /// Create a controller with all fault switches disabled.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Enable or disable failing the next commit.
    pub fn set_fail_commit(&self, fail: bool) {
        self.fail_commit.store(fail, Ordering::Release);
    }

    /// Check whether commit failure is currently armed without clearing it.
    #[must_use]
    pub fn should_fail_commit(&self) -> bool {
        self.fail_commit.load(Ordering::Acquire)
    }

    /// Atomically consume and return the `fail_commit` flag.
    #[must_use]
    pub fn take_fail_commit(&self) -> bool {
        self.fail_commit.swap(false, Ordering::AcqRel)
    }

    /// Enable or disable failing the next rollback.
    pub fn set_fail_rollback(&self, fail: bool) {
        self.fail_rollback.store(fail, Ordering::Release);
    }

    /// Check whether rollback failure is currently armed without clearing it.
    #[must_use]
    pub fn should_fail_rollback(&self) -> bool {
        self.fail_rollback.load(Ordering::Acquire)
    }

    /// Atomically consume and return the `fail_rollback` flag.
    #[must_use]
    pub fn take_fail_rollback(&self) -> bool {
        self.fail_rollback.swap(false, Ordering::AcqRel)
    }

    /// Enable or disable blocking incoming slow queries at the barrier.
    pub fn set_block_query(&self, block: bool) {
        self.block_query.store(block, Ordering::Release);
    }

    /// Check whether incoming queries should block at the barrier.
    #[must_use]
    pub fn should_block_query(&self) -> bool {
        self.block_query.load(Ordering::Acquire)
    }

    /// Increment and return the count of handlers that have entered the blocked query state.
    pub fn mark_blocked_entered(&self) -> usize {
        self.blocked_entered.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Return how many handlers have entered the blocked query state.
    #[must_use]
    pub fn blocked_count(&self) -> usize {
        self.blocked_entered.load(Ordering::Acquire)
    }

    /// Reset the blocked-query counter to zero.
    pub fn reset_blocked_count(&self) {
        self.blocked_entered.store(0, Ordering::Release);
    }

    /// Block the calling test thread until at least `expected` handlers have entered the blocked state.
    pub fn wait_blocked(&self, expected: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while self.blocked_count() < expected {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {expected} blocked queries (observed {})",
                self.blocked_count()
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// Wake all handlers waiting on the blocked-query [`Notify`].
    pub fn release_blocked(&self) {
        self.release_blocked.notify_waiters();
    }

    /// Return the [`Notify`] handle awaited by blocked server handlers.
    #[must_use]
    pub fn blocked_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.release_blocked)
    }
}

/// Per-connection context passed to a [`LoopbackServer`] connection handler.
#[derive(Debug, Clone)]
pub struct LoopbackContext {
    pub conn_id: usize,
    pub events: EventLog,
    pub faults: FaultController,
    pub stop: Arc<AtomicBool>,
}

/// Ephemeral `127.0.0.1:0` TCP server running on a dedicated Tokio runtime thread with RAII shutdown.
pub struct LoopbackServer {
    addr: SocketAddr,
    events: EventLog,
    faults: FaultController,
    accepts: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    notify: Arc<Notify>,
    thread_handle: Option<thread::JoinHandle<Option<PanicPayload>>>,
}

impl LoopbackServer {
    /// Bind an ephemeral `127.0.0.1:0` listener on a dedicated thread and dispatch each accepted
    /// connection to `handler`.
    #[must_use]
    pub fn start<F, Fut>(handler: F) -> Self
    where
        F: Fn(TcpStream, LoopbackContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let events = EventLog::new();
        let faults = FaultController::new();
        let accepts = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let handler = Arc::new(handler);
        let (tx, rx) = std::sync::mpsc::channel();

        let events_srv = events.clone();
        let faults_srv = faults.clone();
        let accepts_srv = Arc::clone(&accepts);
        let stop_srv = Arc::clone(&stop);
        let notify_srv = Arc::clone(&notify);

        let thread_handle = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build loopback tokio runtime");
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind loopback listener");
                let addr = listener.local_addr().expect("loopback local_addr");
                tx.send(addr).expect("send loopback addr");

                let next_conn_id = Arc::new(AtomicUsize::new(1));
                let mut tasks: JoinSet<()> = JoinSet::new();
                let mut first_panic: Option<PanicPayload> = None;
                let record_panic =
                    |first: &mut Option<PanicPayload>, res: Result<(), tokio::task::JoinError>| {
                        if let Err(err) = res
                            && let Ok(payload) = err.try_into_panic()
                        {
                            first.get_or_insert(payload);
                        }
                    };
                while !stop_srv.load(Ordering::Acquire) {
                    tokio::select! {
                        accept_res = listener.accept() => {
                            let Ok((stream, _)) = accept_res else {
                                break;
                            };
                            let _ = stream.set_nodelay(true);
                            accepts_srv.fetch_add(1, Ordering::AcqRel);
                            let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                            let ctx = LoopbackContext {
                                conn_id,
                                events: events_srv.clone(),
                                faults: faults_srv.clone(),
                                stop: Arc::clone(&stop_srv),
                            };
                            let handler_conn = Arc::clone(&handler);
                            tasks.spawn(async move {
                                handler_conn(stream, ctx).await;
                            });
                        }
                        Some(res) = tasks.join_next(), if !tasks.is_empty() => {
                            record_panic(&mut first_panic, res);
                        }
                        () = notify_srv.notified() => break,
                    }
                }
                // Let already-ready handler tasks settle before aborting idle connections so a
                // pending panic is observed rather than cancelled.
                tokio::task::yield_now().await;
                while let Some(res) = tasks.try_join_next() {
                    record_panic(&mut first_panic, res);
                }
                tasks.abort_all();
                while let Some(res) = tasks.join_next().await {
                    record_panic(&mut first_panic, res);
                }
                first_panic
            })
        });

        let addr = rx.recv().expect("receive loopback addr");
        Self {
            addr,
            events,
            faults,
            accepts,
            stop,
            notify,
            thread_handle: Some(thread_handle),
        }
    }

    /// Return the bound loopback socket address.
    #[must_use]
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Return the bound ephemeral port.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Return the shared [`EventLog`].
    #[must_use]
    pub fn events(&self) -> &EventLog {
        &self.events
    }

    /// Return the shared [`FaultController`].
    #[must_use]
    pub fn faults(&self) -> &FaultController {
        &self.faults
    }

    /// Return the total number of accepted TCP connections.
    #[must_use]
    pub fn accepts(&self) -> usize {
        self.accepts.load(Ordering::Acquire)
    }
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.faults.release_blocked();
        self.notify.notify_one();
        let Some(handle) = self.thread_handle.take() else {
            return;
        };
        let panic_payload = match handle.join() {
            Ok(payload) => payload,
            Err(payload) => Some(payload),
        };
        if let Some(payload) = panic_payload
            && !thread::panicking()
        {
            std::panic::resume_unwind(payload);
        }
    }
}
