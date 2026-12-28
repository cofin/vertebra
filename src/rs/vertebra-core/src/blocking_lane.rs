//! Dedicated blocking worker lane for embedded database and synchronous driver calls.
//!
//! Avoids Tokio's `spawn_blocking` wakeup overhead on short calls by letting at most one idle
//! worker spin-poll briefly before parking on a condition variable, while bounding total threads
//! with the configured `max_blocking_threads` limit.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Boxed blocking work item executed on a lane worker thread.
pub type BlockingJob = Box<dyn FnOnce() + Send + 'static>;

const DEFAULT_MAX_THREADS: usize = 512;
const DEFAULT_SPIN_DURATION: Duration = Duration::from_micros(50);
const IDLE_THREAD_TIMEOUT: Duration = Duration::from_secs(30);
const SPIN_PAUSES_PER_POLL: usize = 16;
const SPIN_POLLS_PER_CLOCK_CHECK: usize = 8;

#[derive(Clone, Copy, Debug)]
struct LaneConfig {
    label: &'static str,
    max_threads: usize,
}

static CONFIGURED_LANE: OnceLock<LaneConfig> = OnceLock::new();
static DEFAULT_LANE: OnceLock<Arc<BlockingLane>> = OnceLock::new();

/// Configure thread naming and the maximum worker count for the process-global blocking lane
/// before the first [`submit`] call initializes it.
pub fn configure_lane(label: &'static str, max_blocking_threads: Option<usize>) {
    let max_threads = max_blocking_threads
        .map(|n| n.max(1))
        .unwrap_or(DEFAULT_MAX_THREADS);
    let _ = CONFIGURED_LANE.set(LaneConfig { label, max_threads });
}

struct LaneState {
    queue: VecDeque<BlockingJob>,
    threads: usize,
    parked: usize,
    notified: usize,
    spinning: usize,
    shutdown: bool,
}

/// Bounded dynamic worker pool with single-spinner short handoff before condvar parking.
pub struct BlockingLane {
    label: &'static str,
    max_threads: usize,
    spin_duration: Duration,
    idle_timeout: Duration,
    queued: AtomicUsize,
    shutdown: AtomicBool,
    state: Mutex<LaneState>,
    cvar: Condvar,
}

impl BlockingLane {
    /// Construct an isolated blocking lane with explicit thread limit, spin window, and idle TTL.
    pub fn new(
        label: &'static str,
        max_threads: usize,
        spin_duration: Duration,
        idle_timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            label,
            max_threads: max_threads.max(1),
            spin_duration,
            idle_timeout,
            queued: AtomicUsize::new(0),
            shutdown: AtomicBool::new(false),
            state: Mutex::new(LaneState {
                queue: VecDeque::new(),
                threads: 0,
                parked: 0,
                notified: 0,
                spinning: 0,
                shutdown: false,
            }),
            cvar: Condvar::new(),
        })
    }

    /// Queue `job` on this lane, waking a parked worker or spawning a new one up to `max_threads`
    /// only when no worker is already spinning for work.
    pub fn submit(self: &Arc<Self>, job: BlockingJob) {
        let mut should_spawn = false;
        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.queue.push_back(job);
            let qlen = st.queue.len();
            self.queued.store(qlen, Ordering::Release);
            if qlen <= st.spinning {
                return;
            }
            if st.parked > st.notified {
                st.notified += 1;
                self.cvar.notify_one();
                return;
            }
            if st.threads < self.max_threads {
                st.threads += 1;
                should_spawn = true;
            }
        }
        if should_spawn {
            let lane = Arc::clone(self);
            let name = if self.label.is_empty() {
                "vtb-core-blk".to_owned()
            } else {
                format!("vtb-{}", self.label)
            };
            if std::thread::Builder::new()
                .name(name)
                .spawn(move || lane.worker_loop())
                .is_err()
            {
                {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.threads = st.threads.saturating_sub(1);
                }
                loop {
                    let fallback = {
                        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        if st.threads == 0 {
                            let job = st.queue.pop_front();
                            self.queued.store(st.queue.len(), Ordering::Release);
                            job
                        } else {
                            None
                        }
                    };
                    let Some(job) = fallback else {
                        break;
                    };
                    let _ = catch_unwind(AssertUnwindSafe(job));
                }
            }
        }
    }

    /// Signal idle workers to exit once queued work drains (used by tests for clean teardown).
    #[cfg(test)]
    fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.shutdown = true;
        self.cvar.notify_all();
    }

    fn spin_for_work(&self) {
        let deadline = Instant::now() + self.spin_duration;
        let mut polls = 0usize;
        loop {
            if self.queued.load(Ordering::Acquire) > 0 || self.shutdown.load(Ordering::Acquire) {
                return;
            }
            for _ in 0..SPIN_PAUSES_PER_POLL {
                std::hint::spin_loop();
            }
            polls += 1;
            if polls >= SPIN_POLLS_PER_CLOCK_CHECK {
                polls = 0;
                if Instant::now() >= deadline {
                    return;
                }
            }
        }
    }

    fn worker_loop(self: Arc<Self>) {
        let mut spun_since_job = false;
        loop {
            let maybe_job = {
                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    if let Some(job) = st.queue.pop_front() {
                        self.queued.store(st.queue.len(), Ordering::Release);
                        spun_since_job = false;
                        break Some(job);
                    }
                    if st.shutdown {
                        st.threads = st.threads.saturating_sub(1);
                        break None;
                    }
                    if !spun_since_job && st.spinning == 0 && !self.spin_duration.is_zero() {
                        st.spinning = 1;
                        drop(st);
                        self.spin_for_work();
                        st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.spinning = 0;
                        spun_since_job = true;
                        continue;
                    }
                    st.parked += 1;
                    let (next_st, timeout) = self
                        .cvar
                        .wait_timeout(st, self.idle_timeout)
                        .unwrap_or_else(|e| e.into_inner());
                    st = next_st;
                    st.parked = st.parked.saturating_sub(1);
                    st.notified = st.notified.saturating_sub(1).min(st.parked);
                    if timeout.timed_out() && st.queue.is_empty() {
                        st.threads = st.threads.saturating_sub(1);
                        break None;
                    }
                }
            };
            let Some(job) = maybe_job else {
                return;
            };
            let _ = catch_unwind(AssertUnwindSafe(job));
        }
    }
}

pub(crate) fn default_lane() -> &'static Arc<BlockingLane> {
    DEFAULT_LANE.get_or_init(|| {
        let cfg = CONFIGURED_LANE.get().copied().unwrap_or(LaneConfig {
            label: "core",
            max_threads: DEFAULT_MAX_THREADS,
        });
        BlockingLane::new(
            cfg.label,
            cfg.max_threads,
            DEFAULT_SPIN_DURATION,
            IDLE_THREAD_TIMEOUT,
        )
    })
}

/// Queue one blocking call. Wakes a thread only when none is already looking for work.
pub fn submit(job: BlockingJob) {
    default_lane().submit(job);
}

/// Queue a blocking closure and await its completion from an async task without using Tokio's
/// blocking thread pool.
pub async fn run_async<F, R>(job: F) -> Result<R, String>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let (tx, rx) = tokio::sync::oneshot::channel::<std::thread::Result<R>>();
    submit(Box::new(move || {
        let _ = tx.send(catch_unwind(AssertUnwindSafe(job)));
    }));
    match rx.await {
        Ok(Ok(val)) => Ok(val),
        Ok(Err(payload)) => {
            if let Some(text) = payload.downcast_ref::<&str>() {
                Err(format!("blocking task panicked: {text}"))
            } else if let Some(text) = payload.downcast_ref::<String>() {
                Err(format!("blocking task panicked: {text}"))
            } else {
                Err("blocking task panicked".to_string())
            }
        }
        Err(_) => Err("blocking task dropped before completing".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, mpsc};
    use std::time::{Duration, Instant};

    use super::BlockingLane;

    #[test]
    fn executes_concurrent_jobs_and_respects_max_threads() {
        let lane = BlockingLane::new(
            "cap",
            2,
            Duration::from_micros(50),
            Duration::from_millis(50),
        );
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(2));
        let (done_tx, done_rx) = mpsc::channel();

        for idx in 0..8 {
            let in_flight = Arc::clone(&in_flight);
            let max_seen = Arc::clone(&max_seen);
            let completed = Arc::clone(&completed);
            let barrier = Arc::clone(&barrier);
            let done_tx = done_tx.clone();
            lane.submit(Box::new(move || {
                let now = in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                max_seen.fetch_max(now, Ordering::AcqRel);
                if idx < 2 {
                    barrier.wait();
                } else {
                    std::thread::yield_now();
                }
                in_flight.fetch_sub(1, Ordering::AcqRel);
                if completed.fetch_add(1, Ordering::AcqRel) + 1 == 8 {
                    let _ = done_tx.send(());
                }
            }));
        }

        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("all jobs complete");
        assert_eq!(max_seen.load(Ordering::Acquire), 2);
        lane.shutdown();
    }

    #[test]
    fn parked_worker_burst_spawns_second_worker_without_deadlock() {
        let lane = BlockingLane::new("burst", 2, Duration::ZERO, Duration::from_secs(5));
        let (warm_tx, warm_rx) = mpsc::channel();
        lane.submit(Box::new(move || {
            let _ = warm_tx.send(());
        }));
        warm_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("initial job completes");

        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if lane.state.lock().unwrap().parked == 1 {
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(lane.state.lock().unwrap().parked, 1);

        let barrier = Arc::new(Barrier::new(2));
        let (done_tx, done_rx) = mpsc::channel();
        for _ in 0..2 {
            let barrier = Arc::clone(&barrier);
            let done_tx = done_tx.clone();
            lane.submit(Box::new(move || {
                barrier.wait();
                let _ = done_tx.send(());
            }));
        }
        for _ in 0..2 {
            done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("both burst jobs must run concurrently without deadlock");
        }
        lane.shutdown();
    }

    #[test]
    fn spin_handoff_reuses_single_worker_for_sequential_burst() {
        let lane = BlockingLane::new("spin", 4, Duration::from_millis(50), Duration::from_secs(2));
        let threads = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        for idx in 0..32 {
            if idx > 0 {
                let deadline = Instant::now() + Duration::from_secs(2);
                while Instant::now() < deadline {
                    let st = lane.state.lock().unwrap();
                    if st.spinning > 0 || st.parked > 0 {
                        break;
                    }
                    drop(st);
                    std::thread::yield_now();
                }
            }
            let (tx, rx) = mpsc::channel();
            let threads = Arc::clone(&threads);
            lane.submit(Box::new(move || {
                threads.lock().unwrap().insert(std::thread::current().id());
                let _ = tx.send(());
            }));
            rx.recv_timeout(Duration::from_secs(2))
                .expect("sequential job completes");
        }
        assert_eq!(threads.lock().unwrap().len(), 1);
        lane.shutdown();
    }

    #[test]
    fn panicking_job_does_not_kill_worker_lane() {
        let lane = BlockingLane::new(
            "panic",
            1,
            Duration::from_micros(50),
            Duration::from_millis(50),
        );
        lane.submit(Box::new(|| panic!("intentional test panic")));
        let (tx, rx) = mpsc::channel();
        lane.submit(Box::new(move || {
            let _ = tx.send(42usize);
        }));
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 42);
        lane.shutdown();
    }

    #[test]
    fn idle_worker_exits_after_timeout_and_respawns_on_next_submit() {
        let lane = BlockingLane::new(
            "idle",
            2,
            Duration::from_micros(10),
            Duration::from_millis(20),
        );
        let (tx1, rx1) = mpsc::channel();
        lane.submit(Box::new(move || {
            let _ = tx1.send(std::thread::current().id());
        }));
        let _first_tid = rx1.recv_timeout(Duration::from_secs(2)).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if lane.state.lock().unwrap().threads == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(lane.state.lock().unwrap().threads, 0);

        let (tx2, rx2) = mpsc::channel();
        lane.submit(Box::new(move || {
            let _ = tx2.send(99usize);
        }));
        assert_eq!(rx2.recv_timeout(Duration::from_secs(2)).unwrap(), 99);
        lane.shutdown();
    }
}
