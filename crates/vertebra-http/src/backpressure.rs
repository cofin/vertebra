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
    /// Optional HTTP status override for overload/shedding rejections.
    ///
    /// When `None`, `Saturated` / `QueueTimeout` / `StreamLimitExceeded` return `503` and
    /// `CircuitOpen` returns `429`.
    pub overload_status: Option<u16>,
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
            overload_status: None,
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

    /// HTTP status code honoring an optional configured overload status override.
    pub fn status_with_override(&self, overload_status: Option<u16>) -> u16 {
        overload_status.unwrap_or_else(|| self.status())
    }
}

/// Atomic counters exposed via the metrics snapshot, padded to isolate cache lines across cores.
#[derive(Debug, Default)]
struct BackpressureMetrics {
    accepted: CacheLine<AtomicU64>,
    saturated_rejected: CacheLine<AtomicU64>,
    queue_rejected: CacheLine<AtomicU64>,
    circuit_rejected: CacheLine<AtomicU64>,
    timeout_rejected: CacheLine<AtomicU64>,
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
const HALF_OPEN_COUNT_BITS: u32 = 12;
const HALF_OPEN_COUNT_MASK: u64 = (1u64 << HALF_OPEN_COUNT_BITS) - 1;
const HALF_OPEN_REM_SHIFT: u32 = HALF_OPEN_COUNT_BITS;
const HALF_OPEN_DEADLINE_SHIFT: u32 = HALF_OPEN_COUNT_BITS * 2;
const HALF_OPEN_DEADLINE_BITS: u32 = PHASE_SHIFT - HALF_OPEN_DEADLINE_SHIFT;
const HALF_OPEN_DEADLINE_MASK: u64 = (1u64 << HALF_OPEN_DEADLINE_BITS) - 1;
const HALF_OPEN_DEADLINE_HALF: u64 = 1u64 << (HALF_OPEN_DEADLINE_BITS - 1);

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
        // SAFETY: `clock_gettime` returned 0, guaranteeing `ts` is fully initialized.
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
fn encode_half_open_word(deadline_ms: u64, remaining_probes: u32, successes: u32) -> u64 {
    (PHASE_HALF_OPEN << PHASE_SHIFT)
        | ((deadline_ms & HALF_OPEN_DEADLINE_MASK) << HALF_OPEN_DEADLINE_SHIFT)
        | (((remaining_probes as u64) & HALF_OPEN_COUNT_MASK) << HALF_OPEN_REM_SHIFT)
        | ((successes as u64) & HALF_OPEN_COUNT_MASK)
}

#[inline]
fn decode_half_open_word(word: u64) -> (u64, u32, u32) {
    let deadline = (word >> HALF_OPEN_DEADLINE_SHIFT) & HALF_OPEN_DEADLINE_MASK;
    let rem = ((word >> HALF_OPEN_REM_SHIFT) & HALF_OPEN_COUNT_MASK) as u32;
    let succ = (word & HALF_OPEN_COUNT_MASK) as u32;
    (deadline, rem, succ)
}

#[inline]
fn is_half_open_expired(now_ms: u64, deadline: u64) -> bool {
    let delta = now_ms.wrapping_sub(deadline) & HALF_OPEN_DEADLINE_MASK;
    delta < HALF_OPEN_DEADLINE_HALF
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
    probe_deadline: Option<u64>,
}

impl AdmissionPermit<'_> {
    /// Record a successful routed outcome and disarm half-open probe refund before releasing the slot.
    #[inline]
    pub fn record_success(mut self) {
        let probe_deadline = self.probe_deadline.take();
        self.controller
            .record_permit_success(self.is_priority, probe_deadline);
    }

    /// Record a failed routed outcome and disarm half-open probe refund before releasing the slot.
    #[inline]
    pub fn record_failure(mut self) {
        let probe_deadline = self.probe_deadline.take();
        self.controller
            .record_permit_failure(self.is_priority, probe_deadline);
    }

    #[inline]
    fn into_owned(self, controller: Arc<BackpressureController>) -> OwnedAdmissionPermit {
        let permit = std::mem::ManuallyDrop::new(self);
        OwnedAdmissionPermit {
            controller,
            is_priority: permit.is_priority,
            probe_deadline: permit.probe_deadline,
        }
    }
}

impl std::fmt::Debug for AdmissionPermit<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmissionPermit")
            .field("is_priority", &self.is_priority)
            .field("has_probe", &self.probe_deadline.is_some())
            .finish()
    }
}

impl Drop for AdmissionPermit<'_> {
    fn drop(&mut self) {
        self.controller
            .release_slot(self.is_priority, self.probe_deadline.take());
    }
}

/// Owned lock-free RAII guard for an admitted streaming HTTP or gRPC request.
pub struct OwnedAdmissionPermit {
    controller: Arc<BackpressureController>,
    is_priority: bool,
    probe_deadline: Option<u64>,
}

impl OwnedAdmissionPermit {
    /// Record a successful streaming outcome and disarm half-open probe refund before releasing the slot.
    #[inline]
    pub fn record_success(mut self) {
        let probe_deadline = self.probe_deadline.take();
        self.controller
            .record_permit_success(self.is_priority, probe_deadline);
    }

    /// Record a failed streaming outcome and disarm half-open probe refund before releasing the slot.
    #[inline]
    pub fn record_failure(mut self) {
        let probe_deadline = self.probe_deadline.take();
        self.controller
            .record_permit_failure(self.is_priority, probe_deadline);
    }
}

impl std::fmt::Debug for OwnedAdmissionPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedAdmissionPermit")
            .field("is_priority", &self.is_priority)
            .field("has_probe", &self.probe_deadline.is_some())
            .finish()
    }
}

impl Drop for OwnedAdmissionPermit {
    fn drop(&mut self) {
        self.controller
            .release_slot(self.is_priority, self.probe_deadline.take());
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
    half_open_timeout_ms: u64,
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
        let half_open_timeout_ms = window_ms.min(HALF_OPEN_DEADLINE_HALF - 1);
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
            half_open_timeout_ms,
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

    #[inline]
    fn half_open_deadline(&self, now_ms: u64) -> u64 {
        now_ms.saturating_add(self.half_open_timeout_ms) & HALF_OPEN_DEADLINE_MASK
    }

    fn check_circuit_state(&self) -> CircuitState {
        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        loop {
            match word >> PHASE_SHIFT {
                PHASE_CLOSED => return CircuitState::Closed,
                PHASE_HALF_OPEN => {
                    let (deadline, rem, succ) = decode_half_open_word(word);
                    let now_ms = self.elapsed_ms();
                    if rem.saturating_add(succ) < self.half_open_probes
                        && is_half_open_expired(now_ms, deadline)
                    {
                        let open_word = encode_open_word(now_ms.saturating_add(self.window_ms));
                        match self.circuit_word.0.compare_exchange_weak(
                            word,
                            open_word,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => return CircuitState::Open,
                            Err(actual) => {
                                word = actual;
                                continue;
                            }
                        }
                    }
                    return CircuitState::HalfOpen;
                }
                PHASE_OPEN => {
                    let until_ms = word & OPEN_UNTIL_MASK;
                    let now_ms = self.elapsed_ms();
                    if now_ms < until_ms {
                        return CircuitState::Open;
                    }
                    let next = encode_half_open_word(
                        self.half_open_deadline(now_ms),
                        self.half_open_probes,
                        0,
                    );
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
    fn circuit_can_admit(&self) -> bool {
        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        if word == 0 {
            return true;
        }
        loop {
            match word >> PHASE_SHIFT {
                PHASE_CLOSED => return true,
                PHASE_OPEN => {
                    let until_ms = word & OPEN_UNTIL_MASK;
                    return self.elapsed_ms() >= until_ms;
                }
                PHASE_HALF_OPEN => {
                    let (deadline, rem, succ) = decode_half_open_word(word);
                    let now_ms = self.elapsed_ms();
                    if rem.saturating_add(succ) < self.half_open_probes
                        && is_half_open_expired(now_ms, deadline)
                    {
                        let open_word = encode_open_word(now_ms.saturating_add(self.window_ms));
                        match self.circuit_word.0.compare_exchange_weak(
                            word,
                            open_word,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => return false,
                            Err(actual) => {
                                word = actual;
                                continue;
                            }
                        }
                    }
                    return rem > 0;
                }
                _ => return true,
            }
        }
    }

    #[inline]
    fn try_claim_circuit_probe(&self) -> Option<Option<u64>> {
        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        if word == 0 {
            return Some(None);
        }
        loop {
            match word >> PHASE_SHIFT {
                PHASE_CLOSED => return Some(None),
                PHASE_OPEN => {
                    let until_ms = word & OPEN_UNTIL_MASK;
                    let now_ms = self.elapsed_ms();
                    if now_ms < until_ms {
                        return None;
                    }
                    let deadline = self.half_open_deadline(now_ms);
                    let next =
                        encode_half_open_word(deadline, self.half_open_probes.saturating_sub(1), 0);
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Some(Some(deadline)),
                        Err(actual) => word = actual,
                    }
                }
                PHASE_HALF_OPEN => {
                    let (deadline, rem, succ) = decode_half_open_word(word);
                    let now_ms = self.elapsed_ms();
                    if rem.saturating_add(succ) < self.half_open_probes
                        && is_half_open_expired(now_ms, deadline)
                    {
                        let open_word = encode_open_word(now_ms.saturating_add(self.window_ms));
                        match self.circuit_word.0.compare_exchange_weak(
                            word,
                            open_word,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => return None,
                            Err(actual) => {
                                word = actual;
                                continue;
                            }
                        }
                    }
                    if rem == 0 {
                        return None;
                    }
                    let next_deadline = if rem.saturating_add(succ) >= self.half_open_probes {
                        self.half_open_deadline(now_ms)
                    } else {
                        deadline
                    };
                    let next = encode_half_open_word(next_deadline, rem - 1, succ);
                    match self.circuit_word.0.compare_exchange_weak(
                        word,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Some(Some(next_deadline)),
                        Err(actual) => word = actual,
                    }
                }
                _ => return Some(None),
            }
        }
    }

    fn refund_half_open_probe(&self, expected_deadline: u64) {
        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        loop {
            if (word >> PHASE_SHIFT) != PHASE_HALF_OPEN {
                return;
            }
            let (deadline, rem, succ) = decode_half_open_word(word);
            if deadline != expected_deadline {
                return;
            }
            if rem.saturating_add(succ) >= self.half_open_probes {
                return;
            }
            let next = encode_half_open_word(deadline, rem + 1, succ);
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
                        probe_deadline: None,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline]
    fn release_slot(&self, is_priority: bool, probe_deadline: Option<u64>) {
        if let Some(deadline) = probe_deadline {
            self.refund_half_open_probe(deadline);
        }
        if is_priority {
            self.priority_in_flight.0.fetch_sub(1, Ordering::AcqRel);
        } else {
            self.in_flight.0.fetch_sub(1, Ordering::SeqCst);
            if self.wake_state.queue_depth.0.load(Ordering::SeqCst) > 0 {
                self.wake_state.slot_notify.notify_one();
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

    /// Attempt to admit a long-lived streaming request for `path`, returning an owned RAII permit.
    #[inline]
    pub async fn try_acquire_owned_for_path(
        self: &Arc<Self>,
        path: &str,
    ) -> Result<OwnedAdmissionPermit, RejectionReason> {
        let permit = self.try_acquire_for_path(path).await?;
        Ok(permit.into_owned(Arc::clone(self)))
    }

    /// Attempt to admit a unary request without locks on the fastpath.
    #[inline]
    pub async fn try_acquire(&self) -> Result<AdmissionPermit<'_>, RejectionReason> {
        if !self.circuit_can_admit() {
            self.metrics
                .circuit_rejected
                .fetch_add(1, Ordering::Relaxed);
            return Err(RejectionReason::CircuitOpen);
        }

        let mut permit = if let Some(permit) = self.try_claim_slot(false) {
            permit
        } else {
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
                Ok(permit) => permit,
                Err(_elapsed) => {
                    self.metrics
                        .timeout_rejected
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(RejectionReason::QueueTimeout);
                }
            }
        };

        match self.try_claim_circuit_probe() {
            Some(probe_deadline) => {
                permit.probe_deadline = probe_deadline;
                self.metrics.accepted.fetch_add(1, Ordering::Relaxed);
                Ok(permit)
            }
            None => {
                drop(permit);
                self.metrics
                    .circuit_rejected
                    .fetch_add(1, Ordering::Relaxed);
                Err(RejectionReason::CircuitOpen)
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
                    let ho = encode_half_open_word(
                        self.half_open_deadline(now_ms),
                        self.half_open_probes,
                        0,
                    );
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
                    let (deadline, rem, prev_succ) = decode_half_open_word(word);
                    if rem.saturating_add(prev_succ) < self.half_open_probes
                        && is_half_open_expired(now_ms, deadline)
                    {
                        let open_word = encode_open_word(now_ms.saturating_add(self.window_ms));
                        match self.circuit_word.0.compare_exchange_weak(
                            word,
                            open_word,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => return,
                            Err(actual) => {
                                word = actual;
                                continue;
                            }
                        }
                    }
                    let succ = prev_succ.saturating_add(1);
                    if succ >= self.half_open_probes {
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
                        let next = encode_half_open_word(deadline, rem, succ);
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

    #[inline]
    fn record_permit_success(&self, is_priority: bool, probe_deadline: Option<u64>) {
        if is_priority {
            return;
        }
        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        if word == 0 {
            let now_ms = self.coarse_elapsed_ms();
            self.record_bucket_sample(now_ms, false);
            return;
        }
        let now_ms = self.elapsed_ms();
        self.record_bucket_sample(self.bucket_now_ms(now_ms), false);
        let Some(expected_deadline) = probe_deadline else {
            return;
        };
        loop {
            if (word >> PHASE_SHIFT) != PHASE_HALF_OPEN {
                return;
            }
            let (deadline, rem, prev_succ) = decode_half_open_word(word);
            if deadline != expected_deadline {
                return;
            }
            if rem.saturating_add(prev_succ) < self.half_open_probes
                && is_half_open_expired(now_ms, deadline)
            {
                let open_word = encode_open_word(now_ms.saturating_add(self.window_ms));
                match self.circuit_word.0.compare_exchange_weak(
                    word,
                    open_word,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return,
                    Err(actual) => {
                        word = actual;
                        continue;
                    }
                }
            }
            let succ = prev_succ.saturating_add(1);
            if succ >= self.half_open_probes {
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
                let next = encode_half_open_word(deadline, rem, succ);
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
    }

    fn record_permit_failure(&self, is_priority: bool, probe_deadline: Option<u64>) {
        if is_priority {
            return;
        }
        let now_ms = self.elapsed_ms();
        let bucket_now_ms = self.bucket_now_ms(now_ms);
        self.record_bucket_sample(bucket_now_ms, true);

        let mut word = self.circuit_word.0.load(Ordering::Acquire);
        loop {
            match word >> PHASE_SHIFT {
                PHASE_HALF_OPEN => {
                    let (deadline, _, _) = decode_half_open_word(word);
                    if probe_deadline != Some(deadline) {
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
                PHASE_OPEN => return,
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

    /// Configured optional HTTP status override for backpressure rejections.
    #[inline]
    pub fn overload_status(&self) -> Option<u16> {
        self.config.overload_status
    }

    /// Resolve the HTTP status code for a rejection reason, honoring `overload_status` if set.
    #[inline]
    pub fn rejection_status(&self, reason: RejectionReason) -> u16 {
        reason.status_with_override(self.config.overload_status)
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

    #[tokio::test]
    async fn half_open_saturated_queue_timeout_and_cancelled_do_not_leak_probes() {
        let c = Arc::new(BackpressureController::new(BackpressureConfig {
            max_in_flight: 1,
            max_queue_depth: 1,
            max_queue_time: Duration::from_millis(25),
            circuit_breaker: CircuitBreakerConfig {
                failure_rate_threshold: 0.5,
                min_samples: 2,
                window: Duration::from_millis(200),
                half_open_probe_count: 2,
            },
            ..BackpressureConfig::default()
        }));

        let holder = c.try_acquire().await.expect("initial slot holder");
        c.record_failure();
        c.record_failure();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // Occupy the single queue slot, trigger Saturated on an overflow waiter, then cancel the waiter.
        let ctrl = Arc::clone(&c);
        let queued = tokio::spawn(async move { ctrl.try_acquire().await.map(|_| ()) });
        while c.snapshot().queue_depth == 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            c.try_acquire().await.unwrap_err(),
            RejectionReason::Saturated
        );
        queued.abort();
        let _ = queued.await;
        assert_eq!(c.snapshot().queue_depth, 0);

        // Trigger QueueTimeout while HalfOpen.
        assert_eq!(
            c.try_acquire().await.unwrap_err(),
            RejectionReason::QueueTimeout
        );

        // Also verify max_queue_depth == 0 Saturated does not leak probes.
        drop(holder);
        let p1 = c
            .try_acquire()
            .await
            .expect("probe 1 after queue rejections");
        p1.record_success();
        let p2 = c.try_acquire().await.expect("probe 2 closes circuit");
        p2.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);

        let no_queue = BackpressureController::new(BackpressureConfig {
            max_in_flight: 1,
            max_queue_depth: 0,
            circuit_breaker: CircuitBreakerConfig {
                failure_rate_threshold: 0.5,
                min_samples: 2,
                window: Duration::from_millis(200),
                half_open_probe_count: 1,
            },
            ..BackpressureConfig::default()
        });
        let held = no_queue.try_acquire().await.expect("slot");
        no_queue.record_failure();
        no_queue.record_failure();
        no_queue.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(
            no_queue.try_acquire().await.unwrap_err(),
            RejectionReason::Saturated
        );
        drop(held);
        let probe = no_queue
            .try_acquire()
            .await
            .expect("probe still available after Saturated");
        probe.record_success();
        assert_eq!(no_queue.snapshot().circuit_state, CircuitState::Closed);
    }

    #[tokio::test]
    async fn half_open_dropped_permit_refunds_probe_and_ignores_stale_cycle() {
        let c = BackpressureController::new(cfg(4, 0));
        for _ in 0..4 {
            c.record_failure();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // Dropping permits without recording an outcome must refund their probes.
        for _ in 0..5 {
            let p1 = c.try_acquire().await.expect("probe 1");
            let p2 = c.try_acquire().await.expect("probe 2");
            assert_eq!(
                c.try_acquire().await.unwrap_err(),
                RejectionReason::CircuitOpen
            );
            drop(p1);
            drop(p2);
        }

        // Start cycle 1: hold stale_p1 across a failure + reopen + new HalfOpen cycle.
        let stale_p1 = c.try_acquire().await.expect("cycle 1 probe 1");
        let fail_p2 = c.try_acquire().await.expect("cycle 1 probe 2");
        fail_p2.record_failure();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);

        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        let c2_p1 = c.try_acquire().await.expect("cycle 2 probe 1");
        let c2_p2 = c.try_acquire().await.expect("cycle 2 probe 2");
        assert_eq!(
            c.try_acquire().await.unwrap_err(),
            RejectionReason::CircuitOpen
        );

        // Dropping stale_p1 from cycle 1 must not add an extra probe slot to cycle 2.
        drop(stale_p1);
        assert_eq!(
            c.try_acquire().await.unwrap_err(),
            RejectionReason::CircuitOpen
        );

        c2_p1.record_success();
        c2_p2.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);
    }

    #[tokio::test]
    async fn half_open_expiry_reopens_stalled_probes_without_flapping_idle_state() {
        let c = BackpressureController::new(cfg(8, 0));
        for _ in 0..4 {
            c.record_failure();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // Idle HalfOpen (no probes consumed yet) stays HalfOpen across long quiet periods.
        c.advance_circuit_clock_for_test(Duration::from_millis(1000));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // Consume both probes and hold them without recording outcomes until the HalfOpen window expires.
        let stalled_1 = c.try_acquire().await.expect("stalled probe 1");
        let stalled_2 = c.try_acquire().await.expect("stalled probe 2");
        assert_eq!(
            c.try_acquire().await.unwrap_err(),
            RejectionReason::CircuitOpen
        );

        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);
        assert_eq!(
            c.try_acquire().await.unwrap_err(),
            RejectionReason::CircuitOpen
        );

        // After the new Open cooldown elapses, fresh probes can close the circuit.
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        let fresh_1 = c.try_acquire().await.expect("fresh probe 1");
        let fresh_2 = c.try_acquire().await.expect("fresh probe 2");
        fresh_1.record_success();
        fresh_2.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);

        drop(stalled_1);
        drop(stalled_2);
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);
        assert_eq!(c.snapshot().in_flight, 0);
    }

    #[tokio::test]
    async fn half_open_low_rps_sequential_probes_close_and_partial_stall_reopens() {
        let c = BackpressureController::new(cfg(4, 0));
        for _ in 0..4 {
            c.record_failure();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // First probe completes cleanly; a long quiet gap (> window) before the second probe must
        // not reopen the circuit because zero probes are in flight.
        let p1 = c.try_acquire().await.expect("probe 1");
        p1.record_success();
        c.advance_circuit_clock_for_test(Duration::from_millis(500));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        let p2 = c.try_acquire().await.expect("probe 2 after quiet gap");
        p2.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);

        // Now verify partial progress with one stalled probe still expires and reopens.
        for _ in 0..4 {
            c.record_failure();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        let ok_probe = c.try_acquire().await.expect("ok probe");
        let stalled_probe = c.try_acquire().await.expect("stalled probe");
        ok_probe.record_success();
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);
        drop(stalled_probe);
    }

    #[tokio::test]
    async fn priority_and_stale_permits_do_not_mutate_newer_half_open_cycle() {
        let c = BackpressureController::new(cfg(8, 0));
        let pre_outage = c.try_acquire().await.expect("pre-outage closed permit");
        for _ in 0..4 {
            c.record_failure();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // Priority routes bypass circuit admission and must not advance or reopen HalfOpen.
        let prio1 = c.try_acquire_for_path("/healthz").await.expect("priority");
        prio1.record_success();
        let prio2 = c.try_acquire_for_path("/healthz").await.expect("priority");
        prio2.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // A pre-outage Closed permit finishing during HalfOpen must not reopen or close it.
        pre_outage.record_failure();
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // Hold stale_p1 across cycle 1 failure -> Open -> cycle 2 HalfOpen.
        let stale_p1 = c.try_acquire().await.expect("cycle 1 probe 1");
        let fail_p2 = c.try_acquire().await.expect("cycle 1 probe 2");
        fail_p2.record_failure();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);

        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        let c2_p1 = c.try_acquire().await.expect("cycle 2 probe 1");
        stale_p1.record_failure();
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        let c2_p2 = c.try_acquire().await.expect("cycle 2 probe 2");
        c2_p1.record_success();
        c2_p2.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);
    }

    #[tokio::test]
    async fn half_open_deadline_handles_38_bit_wrap_around() {
        let c = BackpressureController::new(cfg(4, 0));
        for _ in 0..4 {
            c.record_failure();
        }
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);
        // Advance clock to just below the 38-bit boundary so HalfOpen's deadline wraps past 2^38.
        c.advance_circuit_clock_for_test(Duration::from_millis(HALF_OPEN_DEADLINE_MASK - 50));
        let stalled = c.try_acquire().await.expect("probe across wrap");
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);
        c.advance_circuit_clock_for_test(Duration::from_millis(220));
        assert_eq!(c.snapshot().circuit_state, CircuitState::Open);
        drop(stalled);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn half_open_multithreaded_contention_and_queued_wakeup_cascade() {
        use tokio::sync::Barrier;

        let c = Arc::new(BackpressureController::new(BackpressureConfig {
            max_in_flight: 2,
            max_queue_depth: 16,
            max_queue_time: Duration::from_millis(500),
            circuit_breaker: CircuitBreakerConfig {
                failure_rate_threshold: 0.5,
                min_samples: 4,
                window: Duration::from_millis(200),
                half_open_probe_count: 2,
            },
            ..BackpressureConfig::default()
        }));

        for _ in 0..4 {
            c.record_failure();
        }
        c.advance_circuit_clock_for_test(Duration::from_millis(220));

        // Contend with 16 tasks dropping HalfOpen permits without recording outcomes.
        let barrier = Arc::new(Barrier::new(16));
        let mut handles = Vec::with_capacity(16);
        for _ in 0..16 {
            let ctrl = Arc::clone(&c);
            let bar = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                bar.wait().await;
                if let Ok(permit) = ctrl.try_acquire().await {
                    tokio::task::yield_now().await;
                    drop(permit);
                }
            }));
        }
        for h in handles {
            h.await.expect("task should not panic");
        }
        assert_eq!(c.snapshot().in_flight, 0);
        assert_eq!(c.snapshot().queue_depth, 0);
        assert_eq!(c.snapshot().circuit_state, CircuitState::HalfOpen);

        // Queued waiter waking when probes are exhausted drops its slot and cascades wakeups.
        let p1 = c.try_acquire().await.expect("probe 1");
        let p2 = c.try_acquire().await.expect("probe 2");
        let ctrl = Arc::clone(&c);
        let waiter = tokio::spawn(async move { ctrl.try_acquire().await.map(|_| ()) });
        // CircuitOpen fast-rejects without queuing when rem == 0.
        assert_eq!(waiter.await.unwrap(), Err(RejectionReason::CircuitOpen));
        p1.record_success();
        p2.record_success();
        assert_eq!(c.snapshot().circuit_state, CircuitState::Closed);
    }
}
