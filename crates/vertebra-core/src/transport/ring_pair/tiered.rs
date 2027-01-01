use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;

#[cfg(any(unix, windows))]
use super::RingHandle;
use super::{RingPairError, shm_handle_from_ring};
use crate::buffer::{ChannelMode, RingLayout};
use crate::channel::{ChannelError, SlotView, SpscRing};
use crate::notify::Notifier;
use crate::shm::ShmRegion;
use crate::tiered_ring::{RingTier, TieredRingConfig};

/// Magic marker for unified 24-byte `VRE2` response wire format validation.
pub const RESPONSE_FRAME_MAGIC: u32 = 0x5652_4532; // "VRE2"

/// Magic marker for out-of-line named SHM overflow responses (`> xlarge` tier).
pub const RESPONSE_OVERFLOW_MAGIC: u32 = 0x56_52_4F_56; // "VROV"
/// Maximum response frame size (64 MiB) allowed through a one-shot SHM overflow region.
pub const MAX_OVERFLOW_RESPONSE_SIZE: usize = 64 * 1024 * 1024;

/// Fixed header size for serialized `VRE2` responses
/// (`magic + correlation_id + status + flags + headers_len + body_len`).
pub const RESPONSE_HEADER_SIZE: usize = 24;

/// Active tier bitmask constants stored in `TieredRingSet.small`'s `ShmHeader.active_flags`.
/// Small responses are always polled and need no bit.
pub const TIER_BIT_MEDIUM: u32 = 1 << 1;
pub const TIER_BIT_LARGE: u32 = 1 << 2;
pub const TIER_BIT_XLARGE: u32 = 1 << 3;

static RING_EPOCH_SEQ: AtomicU64 = AtomicU64::new(1);

pub(super) fn next_ring_epoch() -> u64 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let seq = RING_EPOCH_SEQ.fetch_add(1, Ordering::Relaxed);
    (secs << 20) ^ seq
}

/// Write a unified 24-byte `VRE2` response frame into `buf`.
pub fn write_response_frame(
    buf: &mut [u8],
    correlation_id: u64,
    status: u16,
    flags: u16,
    headers_raw: &[u8],
    body: &[u8],
) {
    buf[0..4].copy_from_slice(&RESPONSE_FRAME_MAGIC.to_le_bytes());
    buf[4..12].copy_from_slice(&correlation_id.to_le_bytes());
    buf[12..14].copy_from_slice(&status.to_le_bytes());
    buf[14..16].copy_from_slice(&flags.to_le_bytes());
    buf[16..20].copy_from_slice(&(headers_raw.len() as u32).to_le_bytes());
    buf[20..24].copy_from_slice(&(body.len() as u32).to_le_bytes());
    let headers_end = RESPONSE_HEADER_SIZE + headers_raw.len();
    buf[RESPONSE_HEADER_SIZE..headers_end].copy_from_slice(headers_raw);
    buf[headers_end..headers_end + body.len()].copy_from_slice(body);
}

/// Deserialized response data from a ring slot.
#[derive(Debug, Clone)]
pub struct ResponseData {
    pub correlation_id: u64,
    pub status: u16,
    pub flags: u16,
    pub headers_raw: Bytes,
    pub body: Bytes,
}

/// Zero-copy parsed `VRE2` response frame view: `(correlation_id, status, headers_raw, body)`.
pub type ParsedResponseSlice<'a> = (u64, u16, &'a [u8], &'a [u8]);

/// Borrowed unary or stream response parsed directly from its ring slot.
#[derive(Debug, Clone, Copy)]
pub struct ResponseFrameView<'a> {
    pub correlation_id: u64,
    pub status: u16,
    pub flags: u16,
    pub headers_raw: &'a [u8],
    pub body: &'a [u8],
}

#[cfg(windows)]
struct WindowsOverflowUnlinkGuard<'a>(&'a str);

#[cfg(windows)]
impl Drop for WindowsOverflowUnlinkGuard<'_> {
    fn drop(&mut self) {
        let _ = crate::shm::shm_unlink_named(self.0);
    }
}

impl ResponseData {
    /// Parse a unified 24-byte `VRE2` unary or streaming response frame.
    pub fn parse_frame(data: &[u8]) -> Result<ResponseFrameView<'_>, RingPairError> {
        let Some(magic) = crate::util::read_u32_le(data, 0) else {
            return Err(RingPairError::InvalidResponse("too short"));
        };
        if magic != RESPONSE_FRAME_MAGIC {
            return Err(RingPairError::InvalidResponse("bad magic"));
        }
        if data.len() < RESPONSE_HEADER_SIZE {
            return Err(RingPairError::InvalidResponse("too short"));
        }
        let correlation_id =
            crate::util::read_u64_le(data, 4).ok_or(RingPairError::InvalidResponse("too short"))?;
        let status = crate::util::read_u16_le(data, 12)
            .ok_or(RingPairError::InvalidResponse("too short"))?;
        let flags = crate::util::read_u16_le(data, 14)
            .ok_or(RingPairError::InvalidResponse("too short"))?;
        let headers_len_u32 = crate::util::read_u32_le(data, 16)
            .ok_or(RingPairError::InvalidResponse("too short"))?;
        let body_len_u32 = crate::util::read_u32_le(data, 20)
            .ok_or(RingPairError::InvalidResponse("too short"))?;
        headers_len_u32
            .checked_add(body_len_u32)
            .ok_or(RingPairError::InvalidResponse("length overflow"))?;
        let headers_len = headers_len_u32 as usize;
        let body_len = body_len_u32 as usize;
        let headers_end = RESPONSE_HEADER_SIZE
            .checked_add(headers_len)
            .ok_or(RingPairError::InvalidResponse("length overflow"))?;
        let end = headers_end
            .checked_add(body_len)
            .ok_or(RingPairError::InvalidResponse("length overflow"))?;
        if end > data.len() {
            return Err(RingPairError::InvalidResponse("truncated"));
        }
        Ok(ResponseFrameView {
            correlation_id,
            status,
            flags,
            headers_raw: &data[RESPONSE_HEADER_SIZE..headers_end],
            body: &data[headers_end..end],
        })
    }

    /// Parse a serialized `VRE2` response slot in-place without copying header or body slices.
    #[cfg(test)]
    #[inline]
    pub fn parse_slice(data: &[u8]) -> Result<ParsedResponseSlice<'_>, RingPairError> {
        let frame = Self::parse_frame(data)?;
        Ok((
            frame.correlation_id,
            frame.status,
            frame.headers_raw,
            frame.body,
        ))
    }

    #[cfg(any(unix, windows))]
    fn with_overflow_frame<R, F>(data: &[u8], f: F) -> Result<R, RingPairError>
    where
        F: FnOnce(ResponseFrameView<'_>) -> R,
    {
        if data.len() < 16 {
            return Err(RingPairError::InvalidResponse("overflow header too short"));
        }
        let total_size_u64 = crate::util::read_u64_le(data, 4)
            .ok_or(RingPairError::InvalidResponse("overflow header too short"))?;
        let total_size = usize::try_from(total_size_u64)
            .map_err(|_| RingPairError::InvalidResponse("overflow length overflow"))?;
        let name_len = crate::util::read_u32_le(data, 12)
            .ok_or(RingPairError::InvalidResponse("overflow header too short"))?
            as usize;
        if data.len() < 16 + name_len {
            return Err(RingPairError::InvalidResponse("overflow header truncated"));
        }
        let name = std::str::from_utf8(&data[16..16 + name_len])
            .map_err(|_| RingPairError::InvalidResponse("invalid overflow region name"))?;
        // On Windows, `DeleteFileW` fails while any `MapViewOfFile` view or handle is open,
        // so declare the unlink guard before `region` so `region` drops first on every exit path.
        #[cfg(windows)]
        let _unlink_guard = WindowsOverflowUnlinkGuard(name);
        let region_res = ShmRegion::open_named(name, total_size);
        #[cfg(unix)]
        let _ = crate::shm::shm_unlink_named(name);
        let region = region_res?;
        if total_size > region.len() {
            return Err(RingPairError::InvalidResponse("overflow region truncated"));
        }
        // SAFETY: open_named maps the validated overflow region size for this callback.
        let parsed = Self::parse_frame(unsafe { &region.as_slice()[..total_size] })?;
        Ok(f(parsed))
    }

    fn deserialize(data: &[u8]) -> Result<Self, RingPairError> {
        #[cfg(any(unix, windows))]
        if crate::util::read_u32_le(data, 0) == Some(RESPONSE_OVERFLOW_MAGIC) {
            return Self::with_overflow_frame(data, |frame| Self {
                correlation_id: frame.correlation_id,
                status: frame.status,
                flags: frame.flags,
                headers_raw: Bytes::copy_from_slice(frame.headers_raw),
                body: Bytes::copy_from_slice(frame.body),
            });
        }
        let frame = Self::parse_frame(data)?;
        Ok(Self {
            correlation_id: frame.correlation_id,
            status: frame.status,
            flags: frame.flags,
            headers_raw: Bytes::copy_from_slice(frame.headers_raw),
            body: Bytes::copy_from_slice(frame.body),
        })
    }
}

/// A set of SPSC rings, one per response size tier.
pub struct TieredRingSet {
    pub small: Arc<SpscRing>,
    pub medium: Arc<SpscRing>,
    pub large: Arc<SpscRing>,
    pub xlarge: Arc<SpscRing>,
    pub config: TieredRingConfig,
    next_tier: std::sync::atomic::AtomicUsize,
}

impl TieredRingSet {
    /// Create a new tiered ring set with freshly allocated shared memory regions.
    pub fn create(config: &TieredRingConfig) -> Result<Self, RingPairError> {
        let small = Self::create_tier_ring(&config.small)?;
        let medium = Self::create_tier_ring(&config.medium)?;
        let large = Self::create_tier_ring(&config.large)?;
        let xlarge = Self::create_tier_ring(&config.xlarge)?;

        Ok(Self {
            small,
            medium,
            large,
            xlarge,
            config: config.clone(),
            next_tier: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    /// Attach to existing shared memory regions via inherited handles.
    ///
    /// # Safety
    /// All handles must be valid, open OS handles pointing to properly
    /// initialized SPSC ring shared memory regions.
    #[cfg(any(unix, windows))]
    pub(super) unsafe fn from_inherited(
        config: &TieredRingConfig,
        small_fd: RingHandle,
        medium_fd: RingHandle,
        large_fd: RingHandle,
        xlarge_fd: RingHandle,
    ) -> Result<Self, RingPairError> {
        // SAFETY: caller guarantees each FD is a valid, open SPSC ring mapping matching `config`.
        let small = unsafe { Self::attach_tier_ring(&config.small, small_fd)? };
        // SAFETY: caller guarantees each FD is a valid, open SPSC ring mapping matching `config`.
        let medium = unsafe { Self::attach_tier_ring(&config.medium, medium_fd)? };
        // SAFETY: caller guarantees each FD is a valid, open SPSC ring mapping matching `config`.
        let large = unsafe { Self::attach_tier_ring(&config.large, large_fd)? };
        // SAFETY: caller guarantees each FD is a valid, open SPSC ring mapping matching `config`.
        let xlarge = unsafe { Self::attach_tier_ring(&config.xlarge, xlarge_fd)? };

        Ok(Self {
            small,
            medium,
            large,
            xlarge,
            config: config.clone(),
            next_tier: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn create_tier_ring(tier: &RingTier) -> Result<Arc<SpscRing>, RingPairError> {
        let layout = RingLayout::new(tier.slot_size, tier.slot_count, ChannelMode::Spsc);
        let region = Arc::new(ShmRegion::create(layout.total_size)?);
        let pid = std::process::id();
        let epoch = next_ring_epoch();
        // SAFETY: we just created this region exclusively, so initialization is safe.
        let ring = unsafe { SpscRing::initialize(region, layout, pid, epoch)? };
        Ok(Arc::new(ring))
    }

    #[cfg(any(unix, windows))]
    unsafe fn attach_tier_ring(
        tier: &RingTier,
        fd: RingHandle,
    ) -> Result<Arc<SpscRing>, RingPairError> {
        let layout = RingLayout::new(tier.slot_size, tier.slot_count, ChannelMode::Spsc);
        // SAFETY: caller guarantees fd is valid and points to an initialized region.
        let region = Arc::new(unsafe { ShmRegion::map(fd, layout.total_size)? });
        // SAFETY: `region` was mapped with `layout.total_size` and initialized with `layout`.
        let ring = unsafe { SpscRing::attach(region, layout)? };
        Ok(Arc::new(ring))
    }

    /// Maximum combined header + body bytes that fit inside one xlarge stream frame slot.
    pub fn max_stream_frame_payload(&self) -> usize {
        self.xlarge
            .payload_capacity()
            .saturating_sub(RESPONSE_HEADER_SIZE)
    }

    /// Send all stream frames through one tier so changing chunk sizes preserves order.
    pub fn send_stream_frame(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.write_stream_frame(correlation_id, status, flags, headers_raw, body, false)
    }

    /// Send an ordered stream frame, waiting for capacity instead of losing data.
    pub fn send_stream_frame_blocking(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.write_stream_frame(correlation_id, status, flags, headers_raw, body, true)
    }

    fn write_stream_frame(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
        blocking: bool,
    ) -> Result<(), RingPairError> {
        let total = RESPONSE_HEADER_SIZE
            .checked_add(headers_raw.len())
            .and_then(|n| n.checked_add(body.len()))
            .ok_or(RingPairError::ResponseTooLarge(usize::MAX))?;
        if headers_raw.len() > u16::MAX as usize || total > self.xlarge.payload_capacity() {
            return Err(RingPairError::ResponseTooLarge(total));
        }
        let write = |slot: &mut [u8]| {
            write_response_frame(slot, correlation_id, status, flags, headers_raw, body);
        };
        let result = if blocking {
            self.xlarge.send_with(total, 0, write)
        } else {
            self.xlarge.try_send_with(total, 0, write)
        };
        self.finish_tier_send(TIER_BIT_XLARGE, result)
    }

    /// Send a response with explicit frame flags through the appropriate tier ring without
    /// intermediate heap allocation.
    pub fn send_response_with_flags(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.send_response_inner(correlation_id, status, flags, headers_raw, body, false)
    }

    /// Send a response with explicit frame flags through the appropriate tier ring, blocking
    /// until space is available if the ring is currently full.
    pub fn send_response_with_flags_blocking(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.send_response_inner(correlation_id, status, flags, headers_raw, body, true)
    }

    fn send_response_inner(
        &self,
        correlation_id: u64,
        status: u16,
        flags: u16,
        headers_raw: &[u8],
        body: &[u8],
        blocking: bool,
    ) -> Result<(), RingPairError> {
        if headers_raw.len() > u16::MAX as usize {
            return Err(RingPairError::InvalidResponse("headers exceed 65535 bytes"));
        }
        let total_size = RESPONSE_HEADER_SIZE
            .checked_add(headers_raw.len())
            .and_then(|n| n.checked_add(body.len()))
            .ok_or(RingPairError::ResponseTooLarge(usize::MAX))?;
        let Some((ring, bit)) = self.select_ring_with_bit(total_size) else {
            #[cfg(any(unix, windows))]
            {
                return self.send_overflow_response(total_size, blocking, |slot| {
                    write_response_frame(slot, correlation_id, status, flags, headers_raw, body);
                });
            }
            #[cfg(not(any(unix, windows)))]
            {
                return Err(RingPairError::ResponseTooLarge(total_size));
            }
        };

        let result = if blocking {
            ring.send_with(total_size, 0, |slot| {
                write_response_frame(slot, correlation_id, status, flags, headers_raw, body);
            })
        } else {
            ring.try_send_with(total_size, 0, |slot| {
                write_response_frame(slot, correlation_id, status, flags, headers_raw, body);
            })
        };
        self.finish_tier_send(bit, result)
    }

    /// Send a response through the appropriate tier ring without intermediate heap allocation.
    pub fn send_response(
        &self,
        correlation_id: u64,
        status: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.send_response_with_flags(
            correlation_id,
            status,
            crate::ipc::FLAG_FINAL,
            headers_raw,
            body,
        )
    }

    /// Send a response through the appropriate tier ring, blocking until
    /// space is available if the ring is currently full.
    pub fn send_response_blocking(
        &self,
        correlation_id: u64,
        status: u16,
        headers_raw: &[u8],
        body: &[u8],
    ) -> Result<(), RingPairError> {
        self.send_response_with_flags_blocking(
            correlation_id,
            status,
            crate::ipc::FLAG_FINAL,
            headers_raw,
            body,
        )
    }

    /// Send a pre-encoded raw response frame through the appropriate tier ring.
    pub fn send_response_bytes(&self, raw_frame: &[u8]) -> Result<(), RingPairError> {
        let total_size = raw_frame.len();
        let Some((ring, bit)) = self.select_ring_with_bit(total_size) else {
            #[cfg(any(unix, windows))]
            {
                return self.send_overflow_response(total_size, false, |slot| {
                    slot[..total_size].copy_from_slice(raw_frame);
                });
            }
            #[cfg(not(any(unix, windows)))]
            {
                return Err(RingPairError::ResponseTooLarge(total_size));
            }
        };

        let result = ring.try_send_with(total_size, 0, |slot| {
            slot[..total_size].copy_from_slice(raw_frame);
        });
        self.finish_tier_send(bit, result)
    }

    #[cfg(any(unix, windows))]
    fn send_overflow_response<F>(
        &self,
        total_size: usize,
        blocking: bool,
        write_fn: F,
    ) -> Result<(), RingPairError>
    where
        F: FnOnce(&mut [u8]),
    {
        if total_size > MAX_OVERFLOW_RESPONSE_SIZE {
            return Err(RingPairError::ResponseTooLarge(total_size));
        }
        let (name, mut region) = ShmRegion::create_overflow_region("rs", total_size)?;
        // SAFETY: `region` was just created exclusively with at least `total_size` bytes.
        write_fn(unsafe { &mut region.as_mut_slice()[..total_size] });
        // Drop the producer mapping before publishing on Windows so consumer drop-then-unlink succeeds.
        drop(region);
        let name_bytes = name.as_bytes();
        let env_len = 16 + name_bytes.len();
        let send_res = if blocking {
            self.small.send_with(env_len, 0, |slot| {
                slot[0..4].copy_from_slice(&RESPONSE_OVERFLOW_MAGIC.to_le_bytes());
                slot[4..12].copy_from_slice(&(total_size as u64).to_le_bytes());
                slot[12..16].copy_from_slice(&(name_bytes.len() as u32).to_le_bytes());
                slot[16..16 + name_bytes.len()].copy_from_slice(name_bytes);
            })
        } else {
            self.small.try_send_with(env_len, 0, |slot| {
                slot[0..4].copy_from_slice(&RESPONSE_OVERFLOW_MAGIC.to_le_bytes());
                slot[4..12].copy_from_slice(&(total_size as u64).to_le_bytes());
                slot[12..16].copy_from_slice(&(name_bytes.len() as u32).to_le_bytes());
                slot[16..16 + name_bytes.len()].copy_from_slice(name_bytes);
            })
        };
        if let Err(e) = send_res {
            let _ = crate::shm::shm_unlink_named(&name);
            return Err(RingPairError::Channel(e));
        }
        Ok(())
    }

    #[inline]
    pub(super) fn finish_tier_send(
        &self,
        bit: u32,
        result: Result<(), ChannelError>,
    ) -> Result<(), RingPairError> {
        match result {
            Ok(()) => {
                self.mark_tier_active(bit);
                Ok(())
            }
            Err(err @ ChannelError::Sync(_)) => {
                // `publish_write` stores `write_head` before waking waiters, so a wake
                // error can leave a published frame behind; marking an empty tier is
                // harmless because the consumer clears it on the next drain.
                self.mark_tier_active(bit);
                Err(RingPairError::Channel(err))
            }
            Err(err) => Err(RingPairError::Channel(err)),
        }
    }

    #[inline]
    fn mark_tier_active(&self, bit: u32) {
        if bit == 0 {
            return;
        }
        self.small.active_flags().fetch_or(bit, Ordering::SeqCst);
    }

    #[inline]
    fn clear_tier_if_empty(&self, ring: &SpscRing, bit: u32) {
        if bit != 0 && !ring.has_data_acquire() {
            let flags = self.small.active_flags();
            flags.fetch_and(!bit, Ordering::SeqCst);
            std::sync::atomic::fence(Ordering::SeqCst);
            if ring.has_data_acquire() {
                flags.fetch_or(bit, Ordering::SeqCst);
            }
        }
    }

    /// Return the bitmask (`TIER_BIT_*`) of potentially active non-small tiers.
    #[inline]
    pub fn active_tier_mask(&self) -> u32 {
        self.small.active_flags().load(Ordering::Acquire)
    }

    /// Check whether any non-small response tier currently holds unread data (`Acquire` ordering).
    #[inline]
    fn has_non_small_data(&self) -> bool {
        self.medium.has_data_acquire()
            || self.large.has_data_acquire()
            || self.xlarge.has_data_acquire()
    }

    /// Check whether any response tier currently holds unread data (`Acquire` ordering).
    #[inline]
    pub fn has_any_data(&self) -> bool {
        self.small.has_data_acquire() || self.has_non_small_data()
    }

    /// Arm the Dekker `consumer_sleeping` flag (`1`) across all four response tiers.
    #[inline]
    pub fn prepare_sleep(&self) -> bool {
        self.small.consumer_sleeping().store(1, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        let mut has_data = self.small.has_data_acquire();
        for (ring, bit) in [
            (&self.medium, TIER_BIT_MEDIUM),
            (&self.large, TIER_BIT_LARGE),
            (&self.xlarge, TIER_BIT_XLARGE),
        ] {
            if ring.has_data_acquire() {
                // A producer can be preempted or killed between storing `write_head`
                // and setting `active_flags`; restore the bit so the next drain reads it.
                self.mark_tier_active(bit);
                has_data = true;
            }
        }
        if has_data {
            self.small.consumer_sleeping().store(0, Ordering::SeqCst);
            return false;
        }
        true
    }

    /// Disarm the Dekker `consumer_sleeping` flag (`0`).
    #[inline]
    pub fn cancel_sleep(&self) {
        self.small.cancel_sleep();
    }

    /// Check and clear `consumer_sleeping` (`SeqCst` Dekker).
    #[inline]
    pub fn should_notify_and_clear(&self) -> bool {
        self.small.should_notify_and_clear()
    }

    /// Notify `notifier` only when the response consumer has armed `consumer_sleeping == 1`.
    #[inline]
    pub fn notify_if_sleeping(&self, notifier: &Notifier) -> std::io::Result<bool> {
        self.small.notify_if_sleeping(notifier)
    }

    /// Notify `notifier` directly after a response publish, avoiding a duplicate `SeqCst` fence.
    #[inline]
    pub fn notify_if_sleeping_after_publish(&self, notifier: &Notifier) -> std::io::Result<bool> {
        self.small.notify_if_sleeping_after_publish(notifier)
    }

    /// Try to receive a zero-copy [`SlotView`] from any active tier.
    pub fn try_recv_view(&self) -> Result<Option<SlotView>, RingPairError> {
        let mask = self.active_tier_mask();
        if mask == 0 {
            return match self.small.try_recv_view() {
                Ok(view) => Ok(Some(view)),
                Err(ChannelError::Empty) => Ok(None),
                Err(e) => Err(RingPairError::Channel(e)),
            };
        }

        let tiers = [
            (&self.small, 0),
            (&self.medium, TIER_BIT_MEDIUM),
            (&self.large, TIER_BIT_LARGE),
            (&self.xlarge, TIER_BIT_XLARGE),
        ];
        let start = self.next_tier.fetch_add(1, Ordering::Relaxed);
        for offset in 0..tiers.len() {
            let (ring, bit) = tiers[(start.wrapping_add(offset)) % tiers.len()];
            if bit != 0 && (mask & bit) == 0 {
                continue;
            }
            match ring.try_recv_view() {
                Ok(view) => return Ok(Some(view)),
                Err(ChannelError::Empty) => {
                    self.clear_tier_if_empty(ring, bit);
                }
                Err(e) => return Err(RingPairError::Channel(e)),
            }
        }
        Ok(None)
    }

    /// Drain up to `max_items` responses across active tiers in small-first order without
    /// allocating intermediate `Vec<u8>` or `Bytes` buffers.
    pub fn drain_with<F>(&self, max_items: usize, mut f: F) -> Result<usize, RingPairError>
    where
        F: FnMut(u64, u16, &[u8], &[u8]),
    {
        self.drain_frames_with(max_items, |frame| {
            f(
                frame.correlation_id,
                frame.status,
                frame.headers_raw,
                frame.body,
            )
        })
    }

    /// Drain unary and streaming frames without copying their borrowed payloads.
    pub fn drain_frames_with<F>(&self, max_items: usize, mut f: F) -> Result<usize, RingPairError>
    where
        F: FnMut(ResponseFrameView<'_>),
    {
        if max_items == 0 {
            return Ok(0);
        }

        let mask = self.active_tier_mask();
        let tiers = [
            (&self.small, 0),
            (&self.medium, TIER_BIT_MEDIUM),
            (&self.large, TIER_BIT_LARGE),
            (&self.xlarge, TIER_BIT_XLARGE),
        ];

        let mut total_drained = 0usize;
        let mut parse_err: Option<RingPairError> = None;

        for (ring, bit) in tiers {
            if total_drained >= max_items {
                break;
            }
            if bit != 0 && (mask & bit) == 0 {
                continue;
            }
            let remaining = max_items - total_drained;
            let count = ring
                .drain_with(remaining, |slice, _flags| {
                    if parse_err.is_some() {
                        return;
                    }
                    #[cfg(any(unix, windows))]
                    if crate::util::read_u32_le(slice, 0) == Some(RESPONSE_OVERFLOW_MAGIC) {
                        if let Err(err) = ResponseData::with_overflow_frame(slice, &mut f) {
                            parse_err = Some(err);
                        }
                        return;
                    }
                    match ResponseData::parse_frame(slice) {
                        Ok(frame) => f(frame),
                        Err(err) => {
                            parse_err = Some(err);
                        }
                    }
                })
                .map_err(RingPairError::Channel)?;
            total_drained += count;
            self.clear_tier_if_empty(ring, bit);
            if let Some(err) = parse_err {
                return Err(err);
            }
        }

        Ok(total_drained)
    }

    /// Try to receive a response from any tier using round-robin rotation and zero-copy slot views.
    pub fn try_recv_response(&self) -> Result<Option<ResponseData>, RingPairError> {
        let mask = self.active_tier_mask();
        if mask == 0 {
            return match self.small.try_recv_view() {
                Ok(view) => {
                    let parsed = ResponseData::deserialize(view.as_slice());
                    drop(view);
                    parsed.map(Some)
                }
                Err(ChannelError::Empty) => Ok(None),
                Err(e) => Err(RingPairError::Channel(e)),
            };
        }

        let tiers = [
            (&self.small, 0),
            (&self.medium, TIER_BIT_MEDIUM),
            (&self.large, TIER_BIT_LARGE),
            (&self.xlarge, TIER_BIT_XLARGE),
        ];
        let start = self.next_tier.fetch_add(1, Ordering::Relaxed);
        for offset in 0..tiers.len() {
            let (ring, bit) = tiers[(start.wrapping_add(offset)) % tiers.len()];
            if bit != 0 && (mask & bit) == 0 {
                continue;
            }
            match ring.try_recv_view() {
                Ok(view) => {
                    let parsed = ResponseData::deserialize(view.as_slice());
                    drop(view);
                    self.clear_tier_if_empty(ring, bit);
                    return parsed.map(Some);
                }
                Err(ChannelError::Empty) => {
                    self.clear_tier_if_empty(ring, bit);
                }
                Err(e) => return Err(RingPairError::Channel(e)),
            }
        }
        Ok(None)
    }

    #[inline]
    fn select_ring_with_bit(&self, response_size: usize) -> Option<(&Arc<SpscRing>, u32)> {
        if response_size <= self.small.payload_capacity() {
            Some((&self.small, 0))
        } else if response_size <= self.medium.payload_capacity() {
            Some((&self.medium, TIER_BIT_MEDIUM))
        } else if response_size <= self.large.payload_capacity() {
            Some((&self.large, TIER_BIT_LARGE))
        } else if response_size <= self.xlarge.payload_capacity() {
            Some((&self.xlarge, TIER_BIT_XLARGE))
        } else {
            None
        }
    }

    /// Get the SHM handle (FD on Unix, HANDLE on Windows) for each tier ring, for handle inheritance.
    #[cfg(any(unix, windows))]
    pub fn handles(&self) -> [Option<RingHandle>; 4] {
        [
            shm_handle_from_ring(&self.small),
            shm_handle_from_ring(&self.medium),
            shm_handle_from_ring(&self.large),
            shm_handle_from_ring(&self.xlarge),
        ]
    }
}
