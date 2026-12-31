//! Shared-memory channels for single- and multi-producer ring buffers.

mod mpmc;
mod spsc;

use crate::buffer::{CacheLine, ChannelMode, RingLayout, ShmHeader, SlotHeader};
use crate::shm::{ShmError, ShmRegion};
use crate::sync::SyncError;
use core::sync::atomic::AtomicU64;
pub use mpmc::{MpmcRing, MpmcSlotView};
pub use spsc::{SlotView, SpscRing};

pub(crate) const SLOT_FLAG_ABORTED: u32 = 0x8000_0000;

#[derive(Debug, thiserror::Error)]
pub enum ChannelError {
    #[error("ring layout is invalid")]
    InvalidLayout,
    #[error("region is not ready")]
    NotReady,
    #[error("channel is full")]
    Full,
    #[error("channel is empty")]
    Empty,
    #[error("payload too large: {len} > {capacity}")]
    PayloadTooLarge { len: usize, capacity: usize },
    #[error("buffer too small: {len} > {capacity}")]
    BufferTooSmall { len: usize, capacity: usize },
    #[error("corrupted slot in shared memory")]
    CorruptedSlot,
    #[error("corrupted shared-memory segment: {0}")]
    CorruptedSegment(&'static str),
    #[error("slot already borrowed")]
    SlotBorrowed,
    #[error("shared memory error: {0}")]
    Shm(#[from] ShmError),
    #[error("sync failure: {0}")]
    Sync(#[from] SyncError),
}

#[derive(Debug, Copy, Clone)]
pub struct RingStats {
    pub slot_size: usize,
    pub slots: usize,
    pub read_head: u64,
    pub write_head: u64,
}

fn validate_region_for_layout(
    region: &ShmRegion,
    layout: &RingLayout,
    min_align: usize,
) -> Result<(), ChannelError> {
    if layout.slots == 0
        || !layout.is_power_of_two()
        || layout.slot_size < core::mem::size_of::<SlotHeader>()
        || !layout
            .slot_size
            .is_multiple_of(core::mem::align_of::<SlotHeader>())
        || layout.header_size < core::mem::size_of::<ShmHeader>()
    {
        return Err(ChannelError::InvalidLayout);
    }
    let Some(ring_offset) = layout.header_size.checked_add(layout.seq_size) else {
        return Err(ChannelError::CorruptedSegment("ring offset overflow"));
    };
    if !ring_offset.is_multiple_of(core::mem::align_of::<SlotHeader>()) {
        return Err(ChannelError::InvalidLayout);
    }
    if layout.total_size < ring_offset {
        return Err(ChannelError::InvalidLayout);
    }
    let Some(required_ring_size) = layout.slots.checked_mul(layout.slot_size) else {
        return Err(ChannelError::CorruptedSegment("ring size overflow"));
    };
    if layout.ring_size < required_ring_size {
        return Err(ChannelError::InvalidLayout);
    }
    let Some(ring_end) = ring_offset.checked_add(layout.ring_size) else {
        return Err(ChannelError::CorruptedSegment("ring bounds overflow"));
    };
    if ring_end > layout.total_size {
        return Err(ChannelError::CorruptedSegment(
            "ring exceeds layout total_size",
        ));
    }
    if region.len() < layout.total_size {
        return Err(ChannelError::CorruptedSegment(
            "region shorter than layout total_size",
        ));
    }
    let base_addr = region.as_ptr() as usize;
    if min_align > 0 && !base_addr.is_multiple_of(min_align) {
        return Err(ChannelError::CorruptedSegment(
            "region pointer misaligned for header",
        ));
    }
    if layout.mode == ChannelMode::Mpmc {
        let seq_align = core::mem::align_of::<CacheLine<AtomicU64>>();
        let Some(seq_bytes) = layout
            .slots
            .checked_mul(core::mem::size_of::<CacheLine<AtomicU64>>())
        else {
            return Err(ChannelError::CorruptedSegment("sequence array overflow"));
        };
        if layout.seq_size < seq_bytes {
            return Err(ChannelError::InvalidLayout);
        }
        let Some(seq_end) = layout.seq_offset().checked_add(seq_bytes) else {
            return Err(ChannelError::CorruptedSegment("sequence offset overflow"));
        };
        if seq_end > ring_offset || seq_end > region.len() {
            return Err(ChannelError::CorruptedSegment(
                "sequence array exceeds region bounds",
            ));
        }
        let Some(seq_addr) = base_addr.checked_add(layout.seq_offset()) else {
            return Err(ChannelError::CorruptedSegment("sequence address overflow"));
        };
        if !seq_addr.is_multiple_of(seq_align) {
            return Err(ChannelError::CorruptedSegment(
                "sequence array pointer misaligned",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
