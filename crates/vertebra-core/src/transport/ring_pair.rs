//! SPSC ring pair for multi-process transport.
//!
//! A `RingPair` encapsulates the bidirectional communication channel between
//! the supervisor and a single worker process:
//!
//! - **Request ring** (supervisor → worker): carries serialized `BatchSnapshot` data (MPMC)
//! - **Response rings** (worker → supervisor): tiered by response size for slot efficiency (SPSC)
//! - **Notifiers**: eventfd/pipe/Win32 Event pairs for instant cross-process wakeup
//!
//! # Lifecycle
//!
//! ```text
//! Supervisor:  RingPair::create(config) → fork worker → dispatch batches
//! Worker:      RingPair::from_inherited(fds) → poll_batch → send_response
//! ```

mod control;
#[cfg(test)]
mod tests;
mod tiered;

use std::sync::Arc;
use std::sync::atomic::Ordering;

#[cfg(unix)]
use std::os::fd::RawFd;

pub use control::{
    CLOSED_STREAM_RING_CAPACITY, ClosedStreamRing, STREAM_CREDIT_RING_CAPACITY, StreamCreditRing,
};
pub use tiered::{
    MAX_OVERFLOW_RESPONSE_SIZE, ParsedResponseSlice, RESPONSE_FRAME_MAGIC, RESPONSE_HEADER_SIZE,
    RESPONSE_OVERFLOW_MAGIC, ResponseData, ResponseFrameView, TIER_BIT_LARGE, TIER_BIT_MEDIUM,
    TIER_BIT_XLARGE, TieredRingSet, write_response_frame,
};

use control::request_region_size;
use tiered::next_ring_epoch;

use crate::buffer::{ChannelMode, RingLayout};
use crate::channel::{ChannelError, MpmcRing, SpscRing};
use crate::notify::Notifier;
use crate::shm::ShmRegion;
use crate::tiered_ring::TieredRingConfig;

/// OS handle type for inherited shared-memory rings and notifiers (`RawFd` on Unix, `RawHandle` on Windows).
#[cfg(any(unix, windows))]
pub type RingHandle = crate::shm::ShmHandle;

#[cfg(unix)]
const INVALID_RING_HANDLE: RingHandle = -1;
#[cfg(windows)]
const INVALID_RING_HANDLE: RingHandle = std::ptr::null_mut();

#[cfg(any(unix, windows))]
fn notifier_read_handle(notifier: &Notifier) -> RingHandle {
    #[cfg(unix)]
    {
        notifier.as_raw_fd()
    }
    #[cfg(windows)]
    {
        notifier.as_raw_handle()
    }
}

#[cfg(unix)]
fn format_ring_handle(handle: RingHandle) -> String {
    handle.to_string()
}

#[cfg(windows)]
fn format_ring_handle(handle: RingHandle) -> String {
    (handle as usize).to_string()
}

/// Extract the SHM handle from a SpscRing's underlying region.
#[cfg(any(unix, windows))]
fn shm_handle_from_ring(ring: &Arc<SpscRing>) -> Option<RingHandle> {
    ring.region_handle()
}

/// Configuration for a `RingPair`.
#[derive(Debug, Clone)]
pub struct RingPairConfig {
    /// Slot size for the request ring (must accommodate a full serialized `BatchSnapshot`).
    pub request_slot_size: usize,
    /// Number of slots in the request ring (must be a power of 2).
    pub request_slots: usize,
    /// Tiered configuration for response rings.
    pub response_tiers: TieredRingConfig,
}

impl Default for RingPairConfig {
    fn default() -> Self {
        Self {
            // 64 KiB slots accommodate ~64 requests × 64-byte TransportNode + slab data;
            // 256 slots = 16 MiB per worker (~16,384 queued requests, 4x the server admission bound).
            request_slot_size: 64 * 1024,
            request_slots: 256,
            response_tiers: TieredRingConfig::default(),
        }
    }
}

impl RingPairConfig {
    /// Compact 12 MiB per-worker profile (`4 MiB` request ring + `8 MiB` response tiers)
    /// for memory-constrained containers (`<= 1 GiB` cgroup limit or `64 MiB` `/dev/shm`).
    pub fn compact() -> Self {
        Self {
            request_slot_size: 64 * 1024,
            request_slots: 64,
            response_tiers: TieredRingConfig::compact(),
        }
    }

    /// Select the appropriate `RingPairConfig` for `worker_count` based on `VERTEBRA_SHM_PROFILE`,
    /// cgroup v2 `memory.max`, and `/dev/shm` available space.
    pub fn for_environment(worker_count: usize) -> Self {
        if let Ok(profile) = std::env::var("VERTEBRA_SHM_PROFILE") {
            if profile.trim().eq_ignore_ascii_case("compact") {
                return Self::compact();
            }
            if profile.trim().eq_ignore_ascii_case("default")
                || profile.trim().eq_ignore_ascii_case("standard")
            {
                return Self::default();
            }
        }
        #[cfg(target_os = "linux")]
        {
            if let Ok(raw) = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
                && let Ok(limit_bytes) = raw.trim().parse::<u64>()
                && limit_bytes <= 1024 * 1024 * 1024
            {
                return Self::compact();
            }
            let min_shm_bytes = (worker_count.max(1) as u64)
                .saturating_mul(48 * 1024 * 1024)
                .max(128 * 1024 * 1024);
            if !crate::shm::dev_shm_has_headroom(min_shm_bytes as usize) {
                return Self::compact();
            }
        }
        let _ = worker_count;
        Self::default()
    }
}

/// Bidirectional ring pair for one supervisor ↔ worker channel.
///
/// Uses MPMC for the request path (multiple collectors → single worker)
/// and SPSC for response path (single worker → single supervisor reader).
pub struct RingPair {
    /// Request ring: supervisor writes (MPMC), worker reads.
    pub request_ring: Arc<MpmcRing>,
    /// Response rings: worker writes, supervisor reads (tiered by size, SPSC).
    pub response_rings: TieredRingSet,
    /// Notifier for request ring (supervisor signals worker).
    pub request_notifier: Notifier,
    /// Notifier for response rings (worker signals supervisor).
    pub response_notifier: Notifier,
    /// Notifier for control events (closed streams and stream credits; supervisor signals worker).
    pub control_notifier: Notifier,
    /// Closed response-stream ids (supervisor writes, worker reads).
    pub closed_streams: ClosedStreamRing,
    /// Per-stream credit grants and shared flow-control metadata (supervisor writes, worker reads).
    pub stream_credits: StreamCreditRing,
    /// Configuration used to create this pair.
    pub config: RingPairConfig,
}

impl RingPair {
    /// Create a new ring pair with freshly allocated shared memory.
    pub fn create(config: RingPairConfig) -> Result<Self, RingPairError> {
        let req_layout = RingLayout::new(
            config.request_slot_size,
            config.request_slots,
            ChannelMode::Mpmc,
        );
        let req_region = Arc::new(ShmRegion::create(request_region_size(
            req_layout.total_size,
        ))?);
        let closed_streams = ClosedStreamRing::new(Arc::clone(&req_region), req_layout.total_size)?;
        let stream_credits = StreamCreditRing::new(Arc::clone(&req_region), req_layout.total_size)?;
        stream_credits.set_stream_queue_depth(64);
        let pid = std::process::id();
        let epoch = next_ring_epoch();
        // SAFETY: `req_region` was freshly created exclusively with `req_layout.total_size` bytes.
        let request_ring =
            Arc::new(unsafe { MpmcRing::initialize(req_region, req_layout, pid, epoch)? });

        let response_rings = TieredRingSet::create(&config.response_tiers)?;
        let request_notifier = Notifier::new().map_err(RingPairError::Io)?;
        let response_notifier = Notifier::new().map_err(RingPairError::Io)?;
        let control_notifier = Notifier::new().map_err(RingPairError::Io)?;

        Ok(Self {
            request_ring,
            response_rings,
            request_notifier,
            response_notifier,
            control_notifier,
            closed_streams,
            stream_credits,
            config,
        })
    }

    /// Attach to an inherited set of shared-memory ring and notifier handles.
    ///
    /// # Safety
    ///
    /// All passed handles must be valid, open shared-memory or notifier
    /// handles initialized with layouts matching `config`.
    #[cfg(any(unix, windows))]
    #[allow(
        clippy::too_many_arguments,
        reason = "each OS handle for the worker SHM ring pair is passed explicitly"
    )]
    pub unsafe fn from_inherited(
        config: RingPairConfig,
        req_ring_fd: RingHandle,
        resp_small_fd: RingHandle,
        resp_medium_fd: RingHandle,
        resp_large_fd: RingHandle,
        resp_xlarge_fd: RingHandle,
        req_notify_fd: RingHandle,
        resp_notify_fd: RingHandle,
        ctrl_notify_fd: RingHandle,
        #[cfg(all(unix, not(target_os = "linux")))] req_notify_write_fd: RingHandle,
        #[cfg(all(unix, not(target_os = "linux")))] resp_notify_write_fd: RingHandle,
        #[cfg(all(unix, not(target_os = "linux")))] ctrl_notify_write_fd: RingHandle,
    ) -> Result<Self, RingPairError> {
        let req_layout = RingLayout::new(
            config.request_slot_size,
            config.request_slots,
            ChannelMode::Mpmc,
        );
        // SAFETY: caller guarantees `req_ring_fd` is a valid, open SHM handle of `req_layout.total_size`.
        let req_region = Arc::new(unsafe {
            ShmRegion::map(req_ring_fd, request_region_size(req_layout.total_size))?
        });
        let closed_streams = ClosedStreamRing::new(Arc::clone(&req_region), req_layout.total_size)?;
        let stream_credits = StreamCreditRing::new(Arc::clone(&req_region), req_layout.total_size)?;
        // SAFETY: `req_region` was mapped with `req_layout.total_size` and initialized with `req_layout`.
        let request_ring = Arc::new(unsafe { MpmcRing::attach(req_region, req_layout)? });

        // SAFETY: caller guarantees all four response tier handles are valid and match `config.response_tiers`.
        let response_rings = unsafe {
            TieredRingSet::from_inherited(
                &config.response_tiers,
                resp_small_fd,
                resp_medium_fd,
                resp_large_fd,
                resp_xlarge_fd,
            )?
        };

        // SAFETY: caller guarantees `req_notify_fd` is a valid inherited eventfd descriptor.
        #[cfg(target_os = "linux")]
        let request_notifier = unsafe { Notifier::from_raw_fd(req_notify_fd) };
        // SAFETY: caller guarantees `resp_notify_fd` is a valid inherited eventfd descriptor.
        #[cfg(target_os = "linux")]
        let response_notifier = unsafe { Notifier::from_raw_fd(resp_notify_fd) };
        // SAFETY: caller guarantees `ctrl_notify_fd` is a valid inherited eventfd descriptor.
        #[cfg(target_os = "linux")]
        let control_notifier = unsafe { Notifier::from_raw_fd(ctrl_notify_fd) };

        // SAFETY: caller guarantees `req_notify_fd` and `req_notify_write_fd` are valid inherited pipe FDs.
        #[cfg(all(unix, not(target_os = "linux")))]
        let request_notifier =
            unsafe { Notifier::from_raw_fds(req_notify_fd, req_notify_write_fd) };
        // SAFETY: caller guarantees `resp_notify_fd` and `resp_notify_write_fd` are valid inherited pipe FDs.
        #[cfg(all(unix, not(target_os = "linux")))]
        let response_notifier =
            unsafe { Notifier::from_raw_fds(resp_notify_fd, resp_notify_write_fd) };
        // SAFETY: caller guarantees `ctrl_notify_fd` and `ctrl_notify_write_fd` are valid inherited pipe FDs.
        #[cfg(all(unix, not(target_os = "linux")))]
        let control_notifier =
            unsafe { Notifier::from_raw_fds(ctrl_notify_fd, ctrl_notify_write_fd) };

        // SAFETY: caller guarantees `req_notify_fd` is a valid inherited Win32 Event handle.
        #[cfg(windows)]
        let request_notifier = unsafe { Notifier::from_raw_handle(req_notify_fd) };
        // SAFETY: caller guarantees `resp_notify_fd` is a valid inherited Win32 Event handle.
        #[cfg(windows)]
        let response_notifier = unsafe { Notifier::from_raw_handle(resp_notify_fd) };
        // SAFETY: caller guarantees `ctrl_notify_fd` is a valid inherited Win32 Event handle.
        #[cfg(windows)]
        let control_notifier = unsafe { Notifier::from_raw_handle(ctrl_notify_fd) };

        Ok(Self {
            request_ring,
            response_rings,
            request_notifier,
            response_notifier,
            control_notifier,
            closed_streams,
            stream_credits,
            config,
        })
    }

    /// Reset all request/response rings and drain notifiers after a worker exits.
    ///
    /// # Safety
    ///
    /// The caller must ensure no concurrent worker process is reading from or
    /// writing to the underlying rings while they are being reset.
    pub unsafe fn reclaim(&self) {
        // SAFETY: Reset is safe here because we assume the worker is stopped.
        unsafe {
            self.request_ring.reset();
            self.response_rings.small.reset();
            self.response_rings.medium.reset();
            self.response_rings.large.reset();
            self.response_rings.xlarge.reset();
        }
        self.closed_streams.reset();
        self.stream_credits.reset();
        let _ = self.request_notifier.clear();
        let _ = self.response_notifier.clear();
        let _ = self.control_notifier.clear();
    }

    #[cfg(any(unix, windows))]
    pub fn request_ring_handle(&self) -> Option<RingHandle> {
        self.request_ring.region_handle()
    }

    #[cfg(any(unix, windows))]
    pub fn fd_set(&self) -> RingPairFds {
        let resp_handles = self.response_rings.handles();
        let req_layout = RingLayout::new(
            self.config.request_slot_size,
            self.config.request_slots,
            ChannelMode::Mpmc,
        );
        RingPairFds {
            req_ring_fd: self
                .request_ring
                .region_handle()
                .unwrap_or(INVALID_RING_HANDLE),
            req_ring_size: req_layout.total_size,
            resp_small_fd: resp_handles[0].unwrap_or(INVALID_RING_HANDLE),
            resp_small_size: RingLayout::new(
                self.config.response_tiers.small.slot_size,
                self.config.response_tiers.small.slot_count,
                ChannelMode::Spsc,
            )
            .total_size,
            resp_medium_fd: resp_handles[1].unwrap_or(INVALID_RING_HANDLE),
            resp_medium_size: RingLayout::new(
                self.config.response_tiers.medium.slot_size,
                self.config.response_tiers.medium.slot_count,
                ChannelMode::Spsc,
            )
            .total_size,
            resp_large_fd: resp_handles[2].unwrap_or(INVALID_RING_HANDLE),
            resp_large_size: RingLayout::new(
                self.config.response_tiers.large.slot_size,
                self.config.response_tiers.large.slot_count,
                ChannelMode::Spsc,
            )
            .total_size,
            resp_xlarge_fd: resp_handles[3].unwrap_or(INVALID_RING_HANDLE),
            resp_xlarge_size: RingLayout::new(
                self.config.response_tiers.xlarge.slot_size,
                self.config.response_tiers.xlarge.slot_count,
                ChannelMode::Spsc,
            )
            .total_size,
            req_notify_fd: notifier_read_handle(&self.request_notifier),
            resp_notify_fd: notifier_read_handle(&self.response_notifier),
            ctrl_notify_fd: notifier_read_handle(&self.control_notifier),
            #[cfg(all(unix, not(target_os = "linux")))]
            req_notify_write_fd: self.request_notifier.write_fd(),
            #[cfg(all(unix, not(target_os = "linux")))]
            resp_notify_write_fd: self.response_notifier.write_fd(),
            #[cfg(all(unix, not(target_os = "linux")))]
            ctrl_notify_write_fd: self.control_notifier.write_fd(),
        }
    }

    #[cfg(any(unix, windows))]
    pub fn from_env(mut config: RingPairConfig) -> Result<Self, RingPairError> {
        fn env_parse<T: std::str::FromStr>(key: &str) -> Result<T, RingPairError> {
            std::env::var(key)
                .map_err(|_| RingPairError::EnvVar(key.to_owned()))
                .and_then(|v| {
                    v.parse::<T>()
                        .map_err(|_| RingPairError::EnvVar(key.to_owned()))
                })
        }

        fn env_parse_handle(key: &str) -> Result<RingHandle, RingPairError> {
            #[cfg(unix)]
            {
                env_parse::<RawFd>(key)
            }
            #[cfg(windows)]
            {
                let val: usize = env_parse(key)?;
                let handle = val as RingHandle;
                if val == 0 || handle == windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE {
                    return Err(RingPairError::EnvVar(key.to_owned()));
                }
                Ok(handle)
            }
        }

        let req_ring_fd: RingHandle = env_parse_handle("VERTEBRA_REQ_RING_FD")?;
        let req_ring_size: usize = env_parse("VERTEBRA_REQ_RING_SIZE")?;
        if let Some(slots) = RingLayout::slots_from_total_size(
            config.request_slot_size,
            req_ring_size,
            ChannelMode::Mpmc,
        ) {
            config.request_slots = slots;
        }
        if let Ok(small_size) = env_parse::<usize>("VERTEBRA_RESP_RING_SMALL_SIZE")
            && let Some(slots) = RingLayout::slots_from_total_size(
                config.response_tiers.small.slot_size,
                small_size,
                ChannelMode::Spsc,
            )
        {
            config.response_tiers.small.slot_count = slots;
        }
        if let Ok(medium_size) = env_parse::<usize>("VERTEBRA_RESP_RING_MEDIUM_SIZE")
            && let Some(slots) = RingLayout::slots_from_total_size(
                config.response_tiers.medium.slot_size,
                medium_size,
                ChannelMode::Spsc,
            )
        {
            config.response_tiers.medium.slot_count = slots;
        }
        if let Ok(large_size) = env_parse::<usize>("VERTEBRA_RESP_RING_LARGE_SIZE")
            && let Some(slots) = RingLayout::slots_from_total_size(
                config.response_tiers.large.slot_size,
                large_size,
                ChannelMode::Spsc,
            )
        {
            config.response_tiers.large.slot_count = slots;
        }
        if let Ok(xlarge_size) = env_parse::<usize>("VERTEBRA_RESP_RING_XLARGE_SIZE")
            && let Some(slots) = RingLayout::slots_from_total_size(
                config.response_tiers.xlarge.slot_size,
                xlarge_size,
                ChannelMode::Spsc,
            )
        {
            config.response_tiers.xlarge.slot_count = slots;
        }
        let resp_small_fd: RingHandle = env_parse_handle("VERTEBRA_RESP_RING_SMALL_FD")?;
        let resp_medium_fd: RingHandle = env_parse_handle("VERTEBRA_RESP_RING_MEDIUM_FD")?;
        let resp_large_fd: RingHandle = env_parse_handle("VERTEBRA_RESP_RING_LARGE_FD")?;
        let resp_xlarge_fd: RingHandle = env_parse_handle("VERTEBRA_RESP_RING_XLARGE_FD")?;
        let req_notify_fd: RingHandle = env_parse_handle("VERTEBRA_REQ_NOTIFY_FD")?;
        let resp_notify_fd: RingHandle = env_parse_handle("VERTEBRA_RESP_NOTIFY_FD")?;
        let ctrl_notify_fd: RingHandle = env_parse_handle("VERTEBRA_CTRL_NOTIFY_FD")?;
        #[cfg(all(unix, not(target_os = "linux")))]
        let req_notify_write_fd: RingHandle = env_parse_handle("VERTEBRA_REQ_NOTIFY_WRITE_FD")?;
        #[cfg(all(unix, not(target_os = "linux")))]
        let resp_notify_write_fd: RingHandle = env_parse_handle("VERTEBRA_RESP_NOTIFY_WRITE_FD")?;
        #[cfg(all(unix, not(target_os = "linux")))]
        let ctrl_notify_write_fd: RingHandle = env_parse_handle("VERTEBRA_CTRL_NOTIFY_WRITE_FD")?;

        // SAFETY: child process inherited open ring and notifier handles configured by the parent supervisor.
        unsafe {
            Self::from_inherited(
                config,
                req_ring_fd,
                resp_small_fd,
                resp_medium_fd,
                resp_large_fd,
                resp_xlarge_fd,
                req_notify_fd,
                resp_notify_fd,
                ctrl_notify_fd,
                #[cfg(all(unix, not(target_os = "linux")))]
                req_notify_write_fd,
                #[cfg(all(unix, not(target_os = "linux")))]
                resp_notify_write_fd,
                #[cfg(all(unix, not(target_os = "linux")))]
                ctrl_notify_write_fd,
            )
        }
    }

    #[cfg(any(unix, windows))]
    pub fn all_fds(&self) -> Vec<RingHandle> {
        self.fd_set().all_fds()
    }

    /// Send one ordered response stream frame.
    pub fn send_stream_frame(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.response_rings
            .send_stream_frame(correlation_id, status, flags, headers_raw, body)
    }

    /// Wait for room to send one ordered response stream frame.
    pub fn send_stream_frame_blocking(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.response_rings.send_stream_frame_blocking(
            correlation_id,
            status,
            flags,
            headers_raw,
            body,
        )
    }

    pub fn max_stream_frame_payload(&self) -> usize {
        self.response_rings.max_stream_frame_payload()
    }

    /// Tell the worker that the client of response stream `request_id` went away.
    ///
    /// Returns `false` when the closed-stream ring is full; the caller keeps the id and
    /// retries. Callers serialize pushes, since the ring has a single producer.
    pub fn push_closed_stream(&self, request_id: u64) -> bool {
        let pushed = self.closed_streams.push(request_id);
        if pushed {
            let _ = self.notify_control_if_sleeping();
        }
        pushed
    }

    /// Move every closed response-stream id the supervisor reported into `into`.
    pub fn drain_closed_streams(&self, into: &mut Vec<u64>) {
        self.closed_streams.drain(into);
    }

    /// Grant `credits` additional response stream frames for `request_id`.
    ///
    /// Returns `false` when the stream-credit ring is full; the caller keeps the grant
    /// and retries. Callers serialize pushes, since the ring has a single producer.
    pub fn push_stream_credit(&self, request_id: u64, credits: u64) -> bool {
        let pushed = self.stream_credits.push(request_id, credits);
        if pushed {
            let _ = self.notify_control_if_sleeping();
        }
        pushed
    }

    /// Move every queued `(request_id, credits)` grant into `into`.
    pub fn drain_stream_credits(&self, into: &mut Vec<(u64, u64)>) {
        self.stream_credits.drain(into);
    }

    /// Configure the per-stream staging queue depth shared with the worker.
    pub fn set_stream_queue_depth(&self, depth: usize) {
        self.stream_credits.set_stream_queue_depth(depth);
    }

    /// Return the configured per-stream staging queue depth (defaults to 64).
    pub fn stream_queue_depth(&self) -> usize {
        self.stream_credits.stream_queue_depth()
    }

    /// Arm Dekker sleep on the control rings (`true` when both closed-stream and credit rings are empty).
    #[inline]
    pub fn prepare_control_sleep(&self) -> bool {
        self.stream_credits.set_sleeping(true);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.closed_streams.is_empty() && self.stream_credits.is_empty() {
            true
        } else {
            self.stream_credits.set_sleeping(false);
            false
        }
    }

    /// Cancel Dekker sleep on the control rings.
    #[inline]
    pub fn cancel_control_sleep(&self) {
        self.stream_credits.set_sleeping(false);
    }

    /// Notify `control_notifier` only if the worker control watcher is sleeping.
    #[inline]
    pub fn notify_control_if_sleeping(&self) -> std::io::Result<bool> {
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.stream_credits.is_sleeping() {
            self.control_notifier.notify()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn drain_frames_with<F: FnMut(ResponseFrameView<'_>)>(
        &self,
        max_items: usize,
        f: F,
    ) -> Result<usize, RingPairError> {
        self.response_rings.drain_frames_with(max_items, f)
    }

    /// Send one response frame with explicit flags through the tiered response rings.
    pub fn send_response_with_flags(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.response_rings.send_response_with_flags(
            correlation_id,
            status,
            flags,
            headers_raw,
            body,
        )
    }

    /// Wait for room to send one response frame with explicit flags through the tiered response rings.
    pub fn send_response_with_flags_blocking(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.response_rings.send_response_with_flags_blocking(
            correlation_id,
            status,
            flags,
            headers_raw,
            body,
        )
    }

    /// Send a pre-encoded raw response frame through the tiered response rings.
    pub fn send_response_bytes(&self, raw_frame: &[u8]) -> Result<(), RingPairError> {
        self.response_rings.send_response_bytes(raw_frame)
    }

    /// Arm Dekker sleep on the request MPMC ring (`true` when empty and safe to wait).
    #[inline]
    pub fn prepare_request_sleep(&self) -> bool {
        self.request_ring.prepare_sleep()
    }

    /// Cancel Dekker sleep on the request MPMC ring.
    #[inline]
    pub fn cancel_request_sleep(&self) {
        self.request_ring.cancel_sleep();
    }

    /// Notify `request_notifier` only if the worker consumer is sleeping.
    #[inline]
    pub fn notify_request_if_sleeping(&self) -> std::io::Result<bool> {
        self.request_ring.notify_if_sleeping(&self.request_notifier)
    }

    /// Arm Dekker sleep on the tiered response rings (`true` when all tiers are empty).
    #[inline]
    pub fn prepare_response_sleep(&self) -> bool {
        self.response_rings.prepare_sleep()
    }

    /// Cancel Dekker sleep on the tiered response rings.
    #[inline]
    pub fn cancel_response_sleep(&self) {
        self.response_rings.cancel_sleep();
    }

    /// Notify `response_notifier` only if the supervisor response reader is sleeping.
    #[inline]
    pub fn notify_response_if_sleeping(&self) -> std::io::Result<bool> {
        self.response_rings
            .notify_if_sleeping_after_publish(&self.response_notifier)
    }
}

#[cfg(any(unix, windows))]
#[derive(Debug, Clone)]
pub struct RingPairFds {
    pub req_ring_fd: RingHandle,
    pub req_ring_size: usize,
    pub resp_small_fd: RingHandle,
    pub resp_small_size: usize,
    pub resp_medium_fd: RingHandle,
    pub resp_medium_size: usize,
    pub resp_large_fd: RingHandle,
    pub resp_large_size: usize,
    pub resp_xlarge_fd: RingHandle,
    pub resp_xlarge_size: usize,
    pub req_notify_fd: RingHandle,
    pub resp_notify_fd: RingHandle,
    pub ctrl_notify_fd: RingHandle,
    #[cfg(all(unix, not(target_os = "linux")))]
    pub req_notify_write_fd: RingHandle,
    #[cfg(all(unix, not(target_os = "linux")))]
    pub resp_notify_write_fd: RingHandle,
    #[cfg(all(unix, not(target_os = "linux")))]
    pub ctrl_notify_write_fd: RingHandle,
}

#[cfg(any(unix, windows))]
impl RingPairFds {
    pub fn to_env_vars(&self, worker_id: usize) -> Vec<(String, String)> {
        #[allow(
            unused_mut,
            reason = "mutated only on non-Linux Unix targets to append pipe notify write FDs"
        )]
        let mut vars = vec![
            ("VERTEBRA_TRANSPORT_MODE".into(), "shm".into()),
            ("VERTEBRA_WORKER_ID".into(), worker_id.to_string()),
            (
                "VERTEBRA_REQ_RING_FD".into(),
                format_ring_handle(self.req_ring_fd),
            ),
            (
                "VERTEBRA_REQ_RING_SIZE".into(),
                self.req_ring_size.to_string(),
            ),
            (
                "VERTEBRA_RESP_RING_SMALL_FD".into(),
                format_ring_handle(self.resp_small_fd),
            ),
            (
                "VERTEBRA_RESP_RING_SMALL_SIZE".into(),
                self.resp_small_size.to_string(),
            ),
            (
                "VERTEBRA_RESP_RING_MEDIUM_FD".into(),
                format_ring_handle(self.resp_medium_fd),
            ),
            (
                "VERTEBRA_RESP_RING_MEDIUM_SIZE".into(),
                self.resp_medium_size.to_string(),
            ),
            (
                "VERTEBRA_RESP_RING_LARGE_FD".into(),
                format_ring_handle(self.resp_large_fd),
            ),
            (
                "VERTEBRA_RESP_RING_LARGE_SIZE".into(),
                self.resp_large_size.to_string(),
            ),
            (
                "VERTEBRA_RESP_RING_XLARGE_FD".into(),
                format_ring_handle(self.resp_xlarge_fd),
            ),
            (
                "VERTEBRA_RESP_RING_XLARGE_SIZE".into(),
                self.resp_xlarge_size.to_string(),
            ),
            (
                "VERTEBRA_REQ_NOTIFY_FD".into(),
                format_ring_handle(self.req_notify_fd),
            ),
            (
                "VERTEBRA_RESP_NOTIFY_FD".into(),
                format_ring_handle(self.resp_notify_fd),
            ),
            (
                "VERTEBRA_CTRL_NOTIFY_FD".into(),
                format_ring_handle(self.ctrl_notify_fd),
            ),
        ];
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            vars.push((
                "VERTEBRA_REQ_NOTIFY_WRITE_FD".into(),
                format_ring_handle(self.req_notify_write_fd),
            ));
            vars.push((
                "VERTEBRA_RESP_NOTIFY_WRITE_FD".into(),
                format_ring_handle(self.resp_notify_write_fd),
            ));
            vars.push((
                "VERTEBRA_CTRL_NOTIFY_WRITE_FD".into(),
                format_ring_handle(self.ctrl_notify_write_fd),
            ));
        }
        vars
    }

    pub fn all_fds(&self) -> Vec<RingHandle> {
        #[allow(
            unused_mut,
            reason = "mutated only on non-Linux Unix targets to append pipe notify write FDs"
        )]
        let mut fds = vec![
            self.req_ring_fd,
            self.resp_small_fd,
            self.resp_medium_fd,
            self.resp_large_fd,
            self.resp_xlarge_fd,
            self.req_notify_fd,
            self.resp_notify_fd,
            self.ctrl_notify_fd,
        ];
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            fds.push(self.req_notify_write_fd);
            fds.push(self.resp_notify_write_fd);
            fds.push(self.ctrl_notify_write_fd);
        }
        fds
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RingPairError {
    #[error("shared memory error: {0}")]
    Shm(#[from] crate::shm::ShmError),
    #[error("channel error: {0}")]
    Channel(#[from] ChannelError),
    #[error("I/O error: {0}")]
    Io(std::io::Error),
    #[error("response too large for any tier: {0} bytes")]
    ResponseTooLarge(usize),
    #[error("invalid response data: {0}")]
    InvalidResponse(&'static str),
    #[error("missing or invalid environment variable: {0}")]
    EnvVar(String),
}
