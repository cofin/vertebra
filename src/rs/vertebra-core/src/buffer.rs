//! Shared memory layout and ring buffer metadata.

use core::sync::atomic::{AtomicU32, AtomicU64};

/// Cache line size used to isolate hot atomics.
///
/// ABI v3 uses 128 bytes only on Apple ARM64. Shared with broker lease headers.
/// Keep this in sync with `CacheLine<T>` alignment below.
#[cfg(all(target_arch = "aarch64", target_os = "macos"))]
pub const CACHELINE_BYTES: usize = 128;
#[cfg(not(all(target_arch = "aarch64", target_os = "macos")))]
pub const CACHELINE_BYTES: usize = 64;

/// ABI version for shared memory layouts.
pub const ABI_VERSION: u32 = 3;

/// Magic marker for validating mapped regions ("VERTEBRA").
pub const MAGIC: u64 = u64::from_le_bytes(*b"VERTEBRA");

/// Slot alignment for payloads (bytes).
pub const SLOT_ALIGN: usize = 64;

/// Shared memory region state.
#[repr(u32)]
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum RegionState {
    Ready = 1,
}

/// Cache-line aligned wrapper to avoid false sharing.
#[cfg_attr(all(target_arch = "aarch64", target_os = "macos"), repr(align(128)))]
#[cfg_attr(
    not(all(target_arch = "aarch64", target_os = "macos")),
    repr(align(64))
)]
#[repr(C)]
#[derive(Debug, Default)]
pub struct CacheLine<T>(pub T);

impl<T> CacheLine<T> {
    pub const fn new(val: T) -> Self {
        Self(val)
    }
}

impl<T> core::ops::Deref for CacheLine<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> core::ops::DerefMut for CacheLine<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// Fixed header layout for all shared-memory regions.
///
/// The header is placed at the start of the mapping followed by the ring buffer.
#[repr(C)]
pub struct ShmHeader {
    pub magic: u64,
    pub abi_version: u32,
    pub flags: u32,
    pub total_size: u64,
    pub ring_offset: u64,
    pub ring_size: u64,
    pub generation: AtomicU32,
    pub state: AtomicU32,
    pub creator_pid: u32,
    pub reserved0: u32,
    pub creator_epoch: u64,
    pub reserved1: [u8; 32],
    pub read_head: CacheLine<AtomicU64>,
    pub write_head: CacheLine<AtomicU64>,
    pub wait_read: CacheLine<AtomicU32>,
    pub wait_write: CacheLine<AtomicU32>,
    /// Number of threads blocked waiting to send (ring full).
    /// Used for conditional wake optimization - only wake if waiters > 0.
    pub send_waiters: CacheLine<AtomicU32>,
    /// Number of threads blocked waiting to recv (ring empty).
    /// Used for conditional wake optimization - only wake if waiters > 0.
    pub recv_waiters: CacheLine<AtomicU32>,
    /// Dekker consumer sleep flag (`0` = awake/polling, `1` = sleeping on notifier).
    pub consumer_sleeping: CacheLine<AtomicU32>,
    /// Active tier bitmask (`bit 0..3` on `TieredRingSet.small`) and auxiliary ring flags.
    pub active_flags: CacheLine<AtomicU32>,
}

const _: () = {
    assert!(core::mem::offset_of!(ShmHeader, reserved1) + 32 == 96);
    assert!(core::mem::align_of::<ShmHeader>() == core::mem::align_of::<CacheLine<AtomicU64>>());
    #[cfg(all(target_arch = "aarch64", target_os = "macos"))]
    assert!(core::mem::size_of::<ShmHeader>() == 1152);
    #[cfg(not(all(target_arch = "aarch64", target_os = "macos")))]
    assert!(core::mem::size_of::<ShmHeader>() == 640);
};

/// Channel configuration for the shared-memory ring.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum ChannelMode {
    Spsc,
    Mpmc,
}

/// Slot header prefix (fixed-size).
#[repr(C)]
pub struct SlotHeader {
    pub len: u32,
    pub flags: u32,
}

/// Describes a ring layout derived from slot size + slot count.
#[derive(Debug, Copy, Clone)]
pub struct RingLayout {
    pub mode: ChannelMode,
    pub slot_size: usize,
    pub slots: usize,
    pub seq_size: usize,
    pub ring_size: usize,
    pub header_size: usize,
    pub total_size: usize,
}

impl RingLayout {
    pub fn try_new(slot_size: usize, slots: usize, mode: ChannelMode) -> Option<Self> {
        let seq_size = match mode {
            ChannelMode::Spsc => 0,
            ChannelMode::Mpmc => slots.checked_mul(core::mem::size_of::<CacheLine<AtomicU64>>())?,
        };
        let ring_size = slot_size.checked_mul(slots)?;
        let header_size = align_up(
            core::mem::size_of::<ShmHeader>(),
            CACHELINE_BYTES.max(SLOT_ALIGN),
        );
        let total_size = header_size.checked_add(seq_size)?.checked_add(ring_size)?;
        Some(Self {
            mode,
            slot_size,
            slots,
            seq_size,
            ring_size,
            header_size,
            total_size,
        })
    }

    pub fn new(slot_size: usize, slots: usize, mode: ChannelMode) -> Self {
        Self::try_new(slot_size, slots, mode).expect("ring layout overflow")
    }

    pub fn is_power_of_two(&self) -> bool {
        self.slots.is_power_of_two()
    }

    /// Reconstruct the power-of-two slot count from a mapped ring's total byte size.
    pub fn slots_from_total_size(
        slot_size: usize,
        total_size: usize,
        mode: ChannelMode,
    ) -> Option<usize> {
        let header_size = align_up(
            core::mem::size_of::<ShmHeader>(),
            CACHELINE_BYTES.max(SLOT_ALIGN),
        );
        let remaining = total_size.checked_sub(header_size)?;
        let per_slot = match mode {
            ChannelMode::Spsc => slot_size,
            ChannelMode::Mpmc => {
                slot_size.checked_add(core::mem::size_of::<CacheLine<AtomicU64>>())?
            }
        };
        if per_slot == 0 || !remaining.is_multiple_of(per_slot) {
            return None;
        }
        let slots = remaining / per_slot;
        (slots > 0 && slots.is_power_of_two()).then_some(slots)
    }

    pub fn seq_offset(&self) -> usize {
        self.header_size
    }

    pub fn ring_offset(&self) -> usize {
        self.header_size + self.seq_size
    }
}

pub fn align_up(value: usize, align: usize) -> usize {
    value.div_ceil(align) * align
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_alignment_matches_cacheline() {
        assert_eq!(core::mem::align_of::<CacheLine<u8>>(), CACHELINE_BYTES);
    }

    #[test]
    fn ring_layout_mpmc_includes_sequences() {
        let slots = 64;
        let slot_size = 256;
        let layout = RingLayout::new(slot_size, slots, ChannelMode::Mpmc);
        let expected_seq_size = slots * core::mem::size_of::<CacheLine<AtomicU64>>();
        assert_eq!(layout.seq_size, expected_seq_size);
        assert_eq!(
            layout.total_size,
            layout.header_size + expected_seq_size + (slot_size * slots)
        );
    }

    #[test]
    fn ring_layout_try_new_rejects_overflow() {
        assert!(RingLayout::try_new(usize::MAX, 16, ChannelMode::Mpmc).is_none());
        assert!(RingLayout::try_new(usize::MAX, 16, ChannelMode::Spsc).is_none());
        assert!(RingLayout::try_new(usize::MAX / 16, 16, ChannelMode::Spsc).is_none());
    }
}
