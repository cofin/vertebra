//! Admission control and stream-aware backpressure for the dispatcher ingress path.
//!
//! Isolates long-lived SSE and WebSocket stream leases (`active_streams` / `max_active_streams`)
//! from short-lived unary request permits (`in_flight` / `max_in_flight`), allows configured
//! `priority_routes` (`/healthz`, `/readyz`, `/__vertebra/health`) to bypass concurrency
//! shedding, and enforces strict lock-free probe countdown in `HalfOpen`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use vertebra_core::buffer::CacheLine;

/// Tunable thresholds for the admission and stream flow controller.
#[derive(Debug, Clone)]
pub struct BackpressureConfig {
    /// Maximum concurrent unary in-flight permits. Must be > 0.
    pub max_in_flight: usize,
    /// Maximum number of unary waiters blocked on `try_acquire` before shedding with 503.
    pub max_queue_depth: usize,
    /// Maximum time a unary waiter may block before shedding with 503.
    pub max_queue_time: Duration,
    /// Maximum concurrent long-lived SSE/WebSocket streams.
    pub max_active_streams: usize,
    /// Priority route paths or prefixes (e.g. `/healthz`, `/readyz`) that bypass unary shedding.
    pub priority_routes: Vec<String>,
    /// Circuit-breaker thresholds.
    pub circuit_breaker: CircuitBreakerConfig,
}

impl Default for BackpressureConfig {
    fn default() -> Self {
        Self {
            max_in_flight: 4096,
            max_queue_depth: 4096,
            max_queue_time: Duration::from_millis(5000),
            max_active_streams: 65_536,
            priority_routes: vec![
                "/healthz".to_string(),
                "/readyz".to_string(),
                "/__vertebra/health".to_string(),
            ],
            circuit_breaker: CircuitBreakerConfig::default(),
        }
    }
}

/// Sliding-window failure-rate circuit breaker thresholds.
#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    pub failure_rate_threshold: f64,
    pub min_samples: u64,
    pub window: Duration,
    pub half_open_probe_count: u64,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_rate_threshold: 0.5,
            min_samples: 20,
            window: Duration::from_secs(10),
            half_open_probe_count: 5,
        }
    }
}

/// Reason a request or stream was rejected by the controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectionReason {
    /// Unary in-flight permits exhausted and queue depth was exceeded.
    Saturated,
    /// Waiter sat in the queue longer than `max_queue_time`.
    QueueTimeout,
    /// Circuit breaker was open (or half-open probe quota exhausted).
    CircuitOpen,
    /// Long-lived stream count reached `max_active_streams`.
    StreamLimitExceeded,
}

impl RejectionReason {
    /// HTTP status code to return for this rejection reason.
    pub fn status(&self) -> u16 {
        match self {
            Self::Saturated | Self::QueueTimeout | Self::StreamLimitExceeded => 503,
            Self::CircuitOpen => 429,
        }
    }
}

/// Atomic counters exposed via the metrics snapshot.
#[derive(Debug, Default)]
struct BackpressureMetrics {
    accepted: AtomicU64,
    saturated_rejected: AtomicU64,
    queue_rejected: AtomicU64,
    circuit_rejected: AtomicU64,
    timeout_rejected: AtomicU64,
}

/// Plain snapshot of the controller's counters for the health endpoint.
#[derive(Debug, Clone, Copy)]
pub struct BackpressureMetricsSnapshot {
    pub accepted: u64,
    pub saturated_rejected: u64,
    pub queue_rejected: u64,
    pub circuit_rejected: u64,
    pub timeout_rejected: u64,
    pub in_flight: usize,
    pub active_streams: usize,
    pub queue_depth: usize,
    pub circuit_state: CircuitState,
}

/// Circuit breaker state exposed to the metrics snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

const PHASE_CLOSED: u64 = 0;
const PHASE_OPEN: u64 = 1;
const PHASE_HALF_OPEN: u64 = 2;
const PHASE_SHIFT: u32 = 62;
const OPEN_UNTIL_MASK: u64 = 0x3FFF_FFFF_FFFF_FFFF;
const HALF_OPEN_COUNT_MASK: u64 = 0x7FFF_FFFF;
const HALF_OPEN_REM_SHIFT: u32 = 31;

const BUCKET_SHARDS: usize = 4;
const NUM_BUCKETS: usize = 16;
const BUCKET_EPOCH_SHIFT: u32 = 36;
const BUCKET_TOTAL_SHIFT: u32 = 18;
const BUCKET_SAMPLE_MASK: u64 = 0x0003_FFFF;

static NEXT_THREAD_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_BUCKET_SHARD: usize =
        NEXT_THREAD_SHARD.fetch_add(1, Ordering::Relaxed) & (BUCKET_SHARDS - 1);
    #[cfg(not(target_os = "linux"))]
    static CLOCK_SAMPLE_COUNTER: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(target_os = "linux")]
#[inline]
fn monotonic_coarse_ms() -> Option<u64> {
    let mut ts = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: `ts.as_mut_ptr()` points to valid aligned storage for `libc::timespec` and
    // `CLOCK_MONOTONIC_COARSE` is a read-only kernel clock query; `assume_init()` runs only on `0`.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_COARSE, ts.as_mut_ptr()) };
    if rc == 0 {
        let ts = unsafe { ts.assume_init() };
        let secs = u64::try_from(ts.tv_sec).ok()?;
        let nanos = u64::try_from(ts.tv_nsec).ok()?;
        Some(secs.saturating_mul(1000).saturating_add(nanos / 1_000_000))
    } else {
        None
    }
}

#[inline]
fn current_bucket_shard() -> usize {
    THREAD_BUCKET_SHARD.with(|&s| s)
}

#[inline]
fn encode_open_word(until_ms: u64) -> u64 {
    (PHASE_OPEN << PHASE_SHIFT) | (until_ms & OPEN_UNTIL_MASK)
}

#[inline]
fn encode_half_open_word(remaining_probes: u32, successes: u32) -> u64 {
    (PHASE_HALF_OPEN << PHASE_SHIFT)
        | (((remaining_probes as u64) & HALF_OPEN_COUNT_MASK) << HALF_OPEN_REM_SHIFT)
        | ((successes as u64) & HALF_OPEN_COUNT_MASK)
}

#[derive(Debug)]
struct QueueWakeState {
    queue_depth: CacheLine<AtomicUsize>,
    slot_notify: Notify,
}

struct QueueDepthGuard<'a>(&'a AtomicUsize);

impl Drop for QueueDepthGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Lock-free RAII guard for an admitted unary or priority HTTP request.
pub struct AdmissionPermit<'a> {
    controller: &'a BackpressureController,
    is_priority: bool,
}

impl std::fmt::Debug for AdmissionPermit<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmissionPermit")
            .field("is_priority", &self.is_priority)
            .finish()
    }
}

impl Drop for AdmissionPermit<'_> {
    fn drop(&mut self) {
        if self.is_priority {
            self.controller
                .priority_in_flight
                .0
                .fetch_sub(1, Ordering::AcqRel);
        } else {
            self.controller.in_flight.0.fetch_sub(1, Ordering::SeqCst);
            if self
                .controller
                .wake_state
                .queue_depth
                .0
                .load(Ordering::SeqCst)
                > 0
            {
                self.controller.wake_state.slot_notify.notify_one();
            }
        }
    }
}

/// RAII guard for an active long-lived SSE or WebSocket stream.
#[derive(Debug)]
pub struct StreamGuard {
    active_streams: Arc<AtomicUsize>,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.active_streams.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Lock-free admission and stream flow-control coordinator.
pub struct BackpressureController {
    config: BackpressureConfig,
    max_in_flight: usize,
    max_priority_in_flight: usize,
    in_flight: CacheLine<AtomicUsize>,
    priority_in_flight: CacheLine<AtomicUsize>,
    wake_state: QueueWakeState,
    active_streams: Arc<AtomicUsize>,
    metrics: BackpressureMetrics,
    clock_origin: Instant,
    #[cfg(target_os = "linux")]
    coarse_origin_ms: Option<u64>,
    clock_offset_ms: AtomicU64,
    #[cfg(not(target_os = "linux"))]
    cached_elapsed_ms: AtomicU64,
    window_ms: u64,
    bucket_ms: u64,
    half_open_probes: u32,
    circuit_word: CacheLine<AtomicU64>,
    buckets: Box<[[CacheLine<AtomicU64>; NUM_BUCKETS]; BUCKET_SHARDS]>,
}

impl BackpressureController {
    /// Create a new controller from `config`.
    pub fn new(config: BackpressureConfig) -> Self {
        let max_in_flight = config.max_in_flight.max(1);
        let max_priority_in_flight = max_in_flight.max(16);
        let window_ms = (config.circuit_breaker.window.as_millis() as u64).max(1);
        let bucket_ms = window_ms.div_ceil(NUM_BUCKETS as u64).max(1);
        let half_open_probes = (config
            .circuit_breaker
            .half_open_probe_count
            .min(HALF_OPEN_COUNT_MASK) as u32)
            .max(1);
        let buckets = Box::new(std::array::from_fn(|_| {
            std::array::from_fn(|_| CacheLine(AtomicU64::new(0)))
        }));

        Self {
            config,
            max_in_flight,
            max_priority_in_flight,
            in_flight: CacheLine(AtomicUsize::new(0)),
            priority_in_flight: CacheLine(AtomicUsize::new(0)),
            wake_state: QueueWakeState {
                queue_depth: CacheLine(AtomicUsize::new(0)),
                slot_notify: Notify::new(),
            },
            active_streams: Arc::new(AtomicUsize::new(0)),
            metrics: BackpressureMetrics::default(),
            clock_origin: Instant::now(),
            #[cfg(target_os = "linux")]
            coarse_origin_ms: monotonic_coarse_ms(),
            clock_offset_ms: AtomicU64::new(0),
            #[cfg(not(target_os = "linux"))]
            cached_elapsed_ms: AtomicU64::new(u64::MAX),
            window_ms,
            bucket_ms,
            half_open_probes,
            circuit_word: CacheLine(AtomicU64::new(0)),
            buckets,
        }
    }

    #[inline]
    fn elapsed_ms(&self) -> u64 {
        let real_ms = self.clock_origin.elapsed().as_millis() as u64;
        #[cfg(not(target_os = "linux"))]
        self.cached_elapsed_ms.store(real_ms, Ordering::Relaxed);
        real_ms.saturating_add(self.clock_offset_ms.load(Ordering::Acquire))
    }

    #[inline]
    fn coarse_elapsed_ms(&self) -> u64 {
        #[cfg(target_os = "linux")]
        {
            if let (Some(origin), Some(now)) = (self.coarse_origin_ms, monotonic_coarse_ms()) {
                return now
                    .saturating_sub(origin)
                    .saturating_add(self.clock_offset_ms.load(Ordering::Acquire));
            }
            self.elapsed_ms()
        }
        #[cfg(not(target_os = "linux"))]
        {
            let count = CLOCK_SAMPLE_COUNTER.with(|c| {
                let n = c.get().wrapping_add(1);
                c.set(n);
                n
            });
            let cached = self.cached_elapsed_ms.load(Ordering::Relaxed);
            let real_ms = if (count & 63) == 1 || cached == u64::MAX {
                let now = self.clock_origin.elapsed().as_millis() as u64;
                self.cached_elapsed_ms.store(now, Ordering::Relaxed);
                now
            } else {
                cached
            };
            real_ms.saturating_add(self.clock_offset_ms.load(Ordering::Acquire))
        }
    }

    #[inline]
    fn bucket_now_ms(&self, exact_now_ms: u64) -> u64 {
        #[cfg(target_os = "linux")]
        {
            let _ = exact_now_ms;
            self.coarse_elapsed_ms()
        }
        #[cfg(not(target_os = "linux"))]
        {
            exact_now_ms
        }
    }

    /// Advance the circuit-breaker clock by `delta` for deterministic testing.
    #[doc(hidden)]
    pub fn advance_circuit_clock_for_test(&self, delta: Duration) {
        self.clock_offset_ms
            .fetch_add(delta.as_millis() as u64, Ordering::Release);
    }

    fn clear_buckets(&self) {
        for shard in self.buckets.iter() {
            for slot in shard.iter() {
                slot.0.store(0, Ordering::Release);
            }
        }
    }

    #[inline]
    fn record_bucket_sample(&self, now_ms: u64, is_failure: bool) {
        let epoch = (now_ms / self.bucket_ms).wrapping_add(1);
        let bucket_idx = (epoch as usize) & (NUM_BUCKETS - 1);
        let shard_idx = current_bucket_shard();
        let slot = &self.buckets[shard_idx][bucket_idx];
        let fail_inc = u64::from(is_failure);

        let mut old = slot.0.load(Ordering::Relaxed);
        loop {
            let next = if (old >> BUCKET_EPOCH_SHIFT) == epoch {
                let total = ((old >> BUCKET_TOTAL_SHIFT) & BUCKET_SAMPLE_MASK)
                    .saturating_add(1)
                    .min(BUCKET_SAMPLE_MASK);
                let fails = (old & BUCKET_SAMPLE_MASK)
                    .saturating_add(fail_inc)
                    .min(BUCKET_SAMPLE_MASK);
                (epoch << BUCKET_EPOCH_SHIFT) | (total << BUCKET_TOTAL_SHIFT) | fails
            } else {
                (epoch << BUCKET_EPOCH_SHIFT) | (1u64 << BUCKET_TOTAL_SHIFT) | fail_inc
            };

            match slot
                .0
                .compare_exchange_weak(old, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => old = actual,
            }
        }
    }

    fn sum_window_buckets(&self, now_ms: u64) -> (u64, u64) {
        let current_epoch = (now_ms / self.bucket_ms).wrapping_add(1);
        let min_epoch = current_epoch
            .saturating_sub((NUM_BUCKETS as u64) - 1)
            .max(1);
        let mut total = 0u64;
        let mut failures = 0u64;

        for shard in self.buckets.iter() {
            for slot in shard.iter() {
                let val = slot.0.load(Ordering::Acquire);
                let epoch = val >> BUCKET_EPOCH_SHIFT;
                if epoch >= min_epoch && epoch <= current_epoch {
                    total += (val >> BUCKET_TOTAL_SHIFT) & BUCKET_SAMPLE_MASK;
                    failures += val & BUCKET_SAMPLE_MASK;
                }
            }
        }

        (total, failures)
    }

    /// Acquire an isolated stream lease (`StreamGuard`) without consuming unary `in_flight` capacity.
    pub fn acquire_stream(&self) -> Result<StreamGuard, RejectionReason> {
        let max_streams = self.config.max_active_streams.max(1);
        let prev = self.active_streams.fetch_add(1, Ordering::AcqRel);
        if prev >= max_streams {
            self.active_streams.fetch_sub(1, Ordering::AcqRel);
            return Err(RejectionReason::StreamLimitExceeded);
        }
        Ok(StreamGuard {
            active_streams: Arc::clone(&self.active_streams),
        })
    }

    /// Return `true` if `path` matches a configured priority route.
    #[inline]
    fn is_priority_route(&self, path: &str) -> bool {
        self.config.priority_routes.iter().any(|pattern| {
            if let Some(prefix) = pattern.strip_suffix('*') {
                path.starts_with(prefix)
            } else {
                path == pattern
            }
        })
    }

    fn check_circuit_state(&self) -> CircuitState {
        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        loop {
            match word >> PHASE_SHIFT {
                PHASE_CLOSED => return CircuitState::Closed,
                PHASE_HALF_OPEN => return CircuitState::HalfOpen,
                PHASE_OPEN => {
                    let until_ms = word & OPEN_UNTIL_MASK;
                    if self.elapsed_ms() < until_ms {
                        return CircuitState::Open;
                    }
                    let next = encode_half_open_word(self.half_open_probes, 0);
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return CircuitState::HalfOpen,
                        Err(actual) => word = actual,
                    }
                }
                _ => return CircuitState::Closed,
            }
        }
    }

    #[inline]
    fn try_admit_circuit(&self) -> bool {
        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        if word == 0 {
            return true;
        }
        loop {
            match word >> PHASE_SHIFT {
                PHASE_CLOSED => return true,
                PHASE_OPEN => {
                    let until_ms = word & OPEN_UNTIL_MASK;
                    if self.elapsed_ms() < until_ms {
                        return false;
                    }
                    let next = encode_half_open_word(self.half_open_probes.saturating_sub(1), 0);
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return true,
                        Err(actual) => word = actual,
                    }
                }
                PHASE_HALF_OPEN => {
                    let rem = ((word >> HALF_OPEN_REM_SHIFT) & HALF_OPEN_COUNT_MASK) as u32;
                    if rem == 0 {
                        return false;
                    }
                    let succ = (word & HALF_OPEN_COUNT_MASK) as u32;
                    let next = encode_half_open_word(rem - 1, succ);
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return true,
                        Err(actual) => word = actual,
                    }
                }
                _ => return true,
            }
        }
    }

    #[inline]
    fn try_claim_slot(&self, is_priority: bool) -> Option<AdmissionPermit<'_>> {
        let (counter, max) = if is_priority {
            (&self.priority_in_flight, self.max_priority_in_flight)
        } else {
            (&self.in_flight, self.max_in_flight)
        };
        let mut cur = counter.0.load(Ordering::Acquire);
        loop {
            if cur >= max {
                return None;
            }
            match counter
                .0
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    return Some(AdmissionPermit {
                        controller: self,
                        is_priority,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Attempt to admit a request for `path`, bypassing unary saturation if `path` is a priority route.
    #[inline]
    pub async fn try_acquire_for_path(
        &self,
        path: &str,
    ) -> Result<AdmissionPermit<'_>, RejectionReason> {
        if self.is_priority_route(path)
            && let Some(permit) = self.try_claim_slot(true)
        {
            self.metrics.accepted.fetch_add(1, Ordering::Relaxed);
            return Ok(permit);
        }
        self.try_acquire().await
    }

    /// Attempt to admit a unary request without locks on the fastpath.
    #[inline]
    pub async fn try_acquire(&self) -> Result<AdmissionPermit<'_>, RejectionReason> {
        if !self.try_admit_circuit() {
            self.metrics
                .circuit_rejected
                .fetch_add(1, Ordering::Relaxed);
            return Err(RejectionReason::CircuitOpen);
        }

        if let Some(permit) = self.try_claim_slot(false) {
            self.metrics.accepted.fetch_add(1, Ordering::Relaxed);
            return Ok(permit);
        }

        if self.config.max_queue_depth == 0 {
            self.metrics
                .saturated_rejected
                .fetch_add(1, Ordering::Relaxed);
            return Err(RejectionReason::Saturated);
        }

        let depth = self.wake_state.queue_depth.0.fetch_add(1, Ordering::SeqCst);
        let depth_guard = QueueDepthGuard(&self.wake_state.queue_depth.0);
        if depth >= self.config.max_queue_depth {
            self.metrics
                .saturated_rejected
                .fetch_add(1, Ordering::Relaxed);
            return Err(RejectionReason::Saturated);
        }

        let wait_fut = async {
            loop {
                let notified = self.wake_state.slot_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                std::sync::atomic::fence(Ordering::SeqCst);

                if let Some(permit) = self.try_claim_slot(false) {
                    return permit;
                }
                notified.await;
            }
        };

        let result = tokio::time::timeout(self.config.max_queue_time, wait_fut).await;
        drop(depth_guard);

        match result {
            Ok(permit) => {
                self.metrics.accepted.fetch_add(1, Ordering::Relaxed);
                Ok(permit)
            }
            Err(_elapsed) => {
                self.metrics
                    .timeout_rejected
                    .fetch_add(1, Ordering::Relaxed);
                Err(RejectionReason::QueueTimeout)
            }
        }
    }

    /// Record a successful request (2xx/3xx/4xx) without locks.
    #[inline]
    pub fn record_success(&self) {
        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        if word == 0 {
            let now_ms = self.coarse_elapsed_ms();
            self.record_bucket_sample(now_ms, false);
            return;
        }
        let now_ms = self.elapsed_ms();
        self.record_bucket_sample(self.bucket_now_ms(now_ms), false);
        loop {
            match word >> PHASE_SHIFT {
                PHASE_OPEN => {
                    let until_ms = word & OPEN_UNTIL_MASK;
                    if now_ms < until_ms {
                        return;
                    }
                    let ho = encode_half_open_word(self.half_open_probes, 0);
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        ho,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => word = ho,
                        Err(actual) => word = actual,
                    }
                }
                PHASE_HALF_OPEN => {
                    let rem = ((word >> HALF_OPEN_REM_SHIFT) & HALF_OPEN_COUNT_MASK) as u32;
                    let succ = ((word & HALF_OPEN_COUNT_MASK) as u32).saturating_add(1);
                    if (succ as u64) >= self.config.circuit_breaker.half_open_probe_count.max(1) {
                        self.clear_buckets();
                        match self.circuit_word.0.compare_exchange_weak(
                            word,
                            0,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => return,
                            Err(actual) => word = actual,
                        }
                    } else {
                        let next = encode_half_open_word(rem, succ);
                        match self.circuit_word.0.compare_exchange_weak(
                            word,
                            next,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => return,
                            Err(actual) => word = actual,
                        }
                    }
                }
                _ => return,
            }
        }
    }

    /// Record a failed request (5xx or internal error) without locks.
    pub fn record_failure(&self) {
        let now_ms = self.elapsed_ms();
        let bucket_now_ms = self.bucket_now_ms(now_ms);
        self.record_bucket_sample(bucket_now_ms, true);

        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        loop {
            match word >> PHASE_SHIFT {
                PHASE_HALF_OPEN => {
                    let open_word = encode_open_word(now_ms.saturating_add(self.window_ms));
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        open_word,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return,
                        Err(actual) => word = actual,
                    }
                }
                PHASE_OPEN => {
                    let until_ms = word & OPEN_UNTIL_MASK;
                    if now_ms < until_ms {
                        return;
                    }
                    let open_word = encode_open_word(now_ms.saturating_add(self.window_ms));
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        open_word,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return,
                        Err(actual) => word = actual,
                    }
                }
                _ => {
                    let (total, failures) = self.sum_window_buckets(bucket_now_ms);
                    if total < self.config.circuit_breaker.min_samples {
                        return;
                    }
                    let rate = (failures as f64) / (total as f64);
                    if rate < self.config.circuit_breaker.failure_rate_threshold {
                        return;
                    }
                    let open_word = encode_open_word(now_ms.saturating_add(self.window_ms));
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        open_word,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return,
                        Err(actual) => word = actual,
                    }
                }
            }
        }
    }

    /// Return a point-in-time snapshot of the controller's counters.
    pub fn snapshot(&self) -> BackpressureMetricsSnapshot {
        BackpressureMetricsSnapshot {
            accepted: self.metrics.accepted.load(Ordering::Relaxed),
            saturated_rejected: self.metrics.saturated_rejected.load(Ordering::Relaxed),
            queue_rejected: self.metrics.queue_rejected.load(Ordering::Relaxed),
            circuit_rejected: self.metrics.circuit_rejected.load(Ordering::Relaxed),
            timeout_rejected: self.metrics.timeout_rejected.load(Ordering::Relaxed),
            in_flight: self.in_flight.0.load(Ordering::Acquire),
            active_streams: self.active_streams.load(Ordering::Acquire),
            queue_depth: self.wake_state.queue_depth.0.load(Ordering::Acquire),
            circuit_state: self.check_circuit_state(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(max_in_flight: usize, max_queue_depth: usize) -> BackpressureConfig {
        BackpressureConfig {
            max_in_flight,
            max_queue_depth,
            max_queue_time: Duration::from_millis(50),
            circuit_breaker: CircuitBreakerConfig {
                failure_rate_threshold: 0.5,
                min_samples: 4,
                window: Duration::from_millis(200),
                half_open_probe_count: 2,
            },
            ..BackpressureConfig::default()
        }
    }

    #[tokio::test]
    async fn accepts_up_to_limit() {
        let c = BackpressureController::new(cfg(2, 0));
        let _p1 = c.try_acquire().await.expect("first permit");
        let _p2 = c.try_acquire().await.expect("second permit");
        let snap = c.snapshot();
        assert_eq!(snap.accepted, 2);
        assert_eq!(snap.in_flight, 2);
    }

    #[tokio::test]
    async fn rejects_when_saturated_and_queue_full() {
        let c = BackpressureController::new(cfg(1, 0));
        let _p = c.try_acquire().await.expect("first permit");
        let err = c.try_acquire().await.expect_err("should reject");
        assert_eq!(err, RejectionReason::Saturated);
        assert_eq!(c.snapshot().saturated_rejected, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn times_out_in_queue() {
        let c = BackpressureController::new(cfg(1, 4));
        let _p = c.try_acquire().await.expect("first permit");
        let err = c.try_acquire().await.expect_err("should time out");
        assert_eq!(err, RejectionReason::QueueTimeout);
        assert_eq!(c.snapshot().timeout_rejected, 1);
    }

    #[tokio::test]
    async fn circuit_opens_after_failure_rate() {
        let c = BackpressureController::new(cfg(16, 16));
        for _ in 0..4 {
            c.record_failure();
        }
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);
        let err = c.try_acquire().await.expect_err("circuit open");
        assert_eq!(err, RejectionReason::CircuitOpen);
        assert_eq!(c.snapshot().circuit_rejected, 1);
    }

    #[tokio::test]
    async fn circuit_half_opens_then_closes_on_probes() {
        let c = BackpressureController::new(cfg(16, 16));
        for _ in 0..4 {
            c.record_failure();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);
        c.record_success();
        c.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);
    }

    #[tokio::test]
    async fn half_open_reopens_on_failure() {
        let c = BackpressureController::new(cfg(16, 16));
        for _ in 0..4 {
            c.record_failure();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);
        c.record_failure();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);
    }

    #[test]
    fn rejection_status_codes() {
        assert_eq!(RejectionReason::Saturated.status(), 503);
        assert_eq!(RejectionReason::QueueTimeout.status(), 503);
        assert_eq!(RejectionReason::StreamLimitExceeded.status(), 503);
        assert_eq!(RejectionReason::CircuitOpen.status(), 429);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dekker_permit_drop_wakes_queued_waiters_without_stall() {
        let c = Arc::new(BackpressureController::new(BackpressureConfig {
            max_in_flight: 2,
            max_queue_depth: 64,
            max_queue_time: Duration::from_secs(2),
            ..BackpressureConfig::default()
        }));

        let mut tasks = Vec::new();
        for _ in 0..48 {
            let ctrl = Arc::clone(&c);
            tasks.push(tokio::spawn(async move {
                let permit = ctrl.try_acquire().await.expect("waiter must be admitted");
                tokio::task::yield_now().await;
                drop(permit);
            }));
        }
        for t in tasks {
            t.await.expect("task should not panic");
        }
        let snap = c.snapshot();
        assert_eq!(snap.accepted, 48);
        assert_eq!(snap.in_flight, 0);
        assert_eq!(snap.queue_depth, 0);
        assert_eq!(snap.timeout_rejected, 0);
    }

    #[test]
    fn coarse_clock_respects_test_offset_and_opens_on_failures() {
        let c = BackpressureController::new(cfg(16, 16));
        for _ in 0..70 {
            c.record_success();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(500));
        assert!(c.coarse_elapsed_ms() >= 500);
        for _ in 0..4 {
            c.record_failure();
        }
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);
        c.advance_circuit_clock_for_test(Duration::from_millis(250));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);
        c.record_success();
        c.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);
    }

    #[tokio::test]
    async fn priority_route_bypasses_unary_saturation_without_mutating_in_flight() {
        let c = BackpressureController::new(cfg(1, 0));
        let _unary = c.try_acquire_for_path("/api/work").await.expect("unary");
        assert_eq!(c.snapshot().in_flight, 1);
        assert_eq!(
            c.try_acquire_for_path("/api/work").await.unwrap_err(),
            RejectionReason::Saturated
        );

        let priority = c
            .try_acquire_for_path("/healthz")
            .await
            .expect("priority route bypasses unary saturation");
        assert_eq!(c.snapshot().in_flight, 1);
        drop(priority);
        assert_eq!(c.snapshot().in_flight, 1);
    }

    #[tokio::test]
    async fn cancelling_queued_try_acquire_releases_queue_depth() {
        let max_queue_depth = 4;
        let c = Arc::new(BackpressureController::new(BackpressureConfig {
            max_in_flight: 1,
            max_queue_depth,
            max_queue_time: Duration::from_secs(5),
            ..BackpressureConfig::default()
        }));

        let permit = c.try_acquire().await.expect("initial permit");
        assert_eq!(c.snapshot().in_flight, 1);

        for _ in 0..(max_queue_depth * 2) {
            let ctrl = Arc::clone(&c);
            let waiter = tokio::spawn(async move { ctrl.try_acquire().await.map(|_| ()) });
            while c.snapshot().queue_depth == 0 {
                tokio::task::yield_now().await;
            }
            assert_eq!(c.snapshot().queue_depth, 1);
            waiter.abort();
            let _ = waiter.await;
            assert_eq!(c.snapshot().queue_depth, 0);
        }

        let mut handles = Vec::with_capacity(max_queue_depth);
        for _ in 0..max_queue_depth {
            let ctrl = Arc::clone(&c);
            handles.push(tokio::spawn(
                async move { ctrl.try_acquire().await.map(|_| ()) },
            ));
        }
        while c.snapshot().queue_depth < max_queue_depth {
            tokio::task::yield_now().await;
        }
        assert_eq!(c.snapshot().queue_depth, max_queue_depth);
        for h in handles {
            h.abort();
            let _ = h.await;
        }
        assert_eq!(c.snapshot().queue_depth, 0);

        drop(permit);
        let next = c
            .try_acquire()
            .await
            .expect("subsequent try_acquire must succeed after cancellations");
        assert_eq!(c.snapshot().in_flight, 1);
        assert_eq!(c.snapshot().queue_depth, 0);
        drop(next);
        assert_eq!(c.snapshot().in_flight, 0);
        assert_eq!(c.snapshot().queue_depth, 0);
    }
}
