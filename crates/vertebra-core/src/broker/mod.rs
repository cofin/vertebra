//! Shared-memory atomic lease broker and prepared statement cache.
//!
//! Provides cross-process database connection admission control, crash lease
//! reclamation, and optimistic seqlock-guarded statement plan caching.

use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, Ordering};

use crate::buffer::CacheLine;
use crate::platform::WaitWord;
#[cfg(any(unix, windows))]
use crate::shm::ShmError;

mod cache;
mod lease;
mod statement_cache;

pub use cache::{
    SHM_CACHE_MAX_KEY_BYTES, SHM_CACHE_MAX_VALUE_BYTES, SharedCache, SharedCacheStats,
    ShmCacheHeader, ShmCacheSlot,
};
pub use lease::ShmLeaseTable;
pub use statement_cache::{
    ShmStatementCache, ShmStatementHeader, StatementCacheStats, StatementPlanEntry, StatementSlot,
};

pub const BROKER_MAGIC: u64 = u64::from_le_bytes(*b"VTBBRKR1");
const BROKER_ABI_VERSION: u32 = 3;
const MAX_BROKER_SLOTS: u32 = 4096;
const MAX_STATEMENT_CAPACITY: u32 = 1 << 20;
pub const MAX_POOL_PARTITIONS: usize = 64;
pub const DEFAULT_POOL_PARTITIONS: u32 = MAX_POOL_PARTITIONS as u32;
pub const MAX_CONFIGURABLE_PARTITIONS: u32 = 4096;
const NO_PARTITION: u32 = u32::MAX;
const PARTITION_EMPTY: u32 = 0;
const PARTITION_INIT: u32 = 1;
const PARTITION_READY: u32 = 2;

const SLOT_STATE_FREE: u32 = 0;
const SLOT_STATE_PRIMARY: u32 = 1;
const SLOT_STATE_OVERFLOW: u32 = 2;
const SLOT_STATE_CLAIMING: u32 = 3;
const SLOT_STATE_QUARANTINED: u32 = 4;
const SLOT_STATE_RECLAIMING: u32 = 5;

/// Public lifecycle state of a broker lease slot.
#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseState {
    Free = 0,
    Leased = 1,
    Quarantined = 2,
}

/// Quarantined lease metadata recovered when reclaiming a dead worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimedLease {
    pub slot_index: u32,
    pub generation: u64,
    pub pool_id: Option<u16>,
}

/// Per-partition lease counters stored atomically inside shared memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PartitionStats {
    pub pool_id: u16,
    pub pool_size: u32,
    pub max_overflow: u32,
    pub active_leases: u32,
    pub quarantined: u32,
    pub total_acquired: u64,
    pub total_released: u64,
    pub total_reclaimed: u64,
    pub total_quarantined: u64,
    pub total_disposed: u64,
}

const CLOCK_REF_BIT: u32 = 1 << 8;

const DEFAULT_CHANNEL_CAPACITY: u32 = 64;
const CHAN_SLOT_FREE: u32 = 0;
const CHAN_SLOT_WRITING: u32 = 1;
const CHAN_SLOT_READY: u32 = 2;
pub const CHAN_MAX_NAME_BYTES: usize = 64;
const CHAN_MAX_LEASE_ID_BYTES: usize = 32;
pub const CHAN_MAX_PAYLOAD_BYTES: usize = 256;

struct WaitGuard<'a>(&'a AtomicU32);

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseKind {
    Release,
    Reclaim,
    DisposeQuarantined,
    Expire,
}

pub const DIALECT_TAG_POSTGRES: u16 = 1;
pub const DIALECT_TAG_MYSQL: u16 = 2;
pub const DIALECT_TAG_SQLITE: u16 = 3;
pub const DIALECT_TAG_ORACLE: u16 = 4;
pub const DIALECT_TAG_MSSQL: u16 = 5;
pub const DIALECT_TAG_DUCKDB: u16 = 6;
pub const DIALECT_TAG_BIGQUERY: u16 = 7;
pub const DIALECT_TAG_SPANNER: u16 = 8;
pub const DIALECT_TAG_SPANGRES: u16 = 9;
pub const DIALECT_TAG_DATABRICKS: u16 = 13;
pub const DIALECT_TAG_MONGODB: u16 = 14;
pub const DIALECT_TAG_DB2: u16 = 15;
pub const DIALECT_TAG_SYBASE: u16 = 16;
pub const DIALECT_TAG_SNOWFLAKE: u16 = 17;

/// Compute a deterministic unseeded XXH3-64 digest across processes.
#[inline]
pub fn stable_hash64(bytes: &[u8]) -> u64 {
    twox_hash::XxHash3_64::oneshot(bytes)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BrokerError {
    #[error("invalid broker capacity specified")]
    InvalidCapacity,
    #[error(
        "invalid shared memory segment name: expected '/<name>' without further '/' or NUL bytes and at most {max_len} bytes on this platform"
    )]
    InvalidName { max_len: usize },
    #[error("shared memory region is too small: expected {expected} bytes, got {actual} bytes")]
    RegionTooSmall { expected: usize, actual: usize },
    #[error(
        "misaligned shared-memory broker section at offset {offset} (requires {align}-byte alignment)"
    )]
    MisalignedRegion { offset: usize, align: usize },
    #[error("invalid broker magic header: {0:#x}")]
    InvalidMagic(u64),
    #[error("unsupported broker ABI version: {0}")]
    UnsupportedAbi(u32),
    #[error("connection pool is exhausted and timeout expired")]
    PoolExhausted,
    #[error("connection lease not found")]
    LeaseNotFound,
    #[error("lease generation mismatch during release or reap")]
    GenerationMismatch,
    #[error("stale lease generation")]
    StaleGeneration,
    #[error("invalid lease state for operation")]
    InvalidState,
    #[error("partition registry capacity exhausted")]
    PartitionsExhausted,
    #[error("invalid pool partition id: {0}")]
    InvalidPartition(u16),
    #[error("{0}")]
    InvalidValue(&'static str),
    #[error("shared memory segment in use by owner pid {owner_pid}")]
    SegmentInUse { owner_pid: u32 },
    #[error("shared memory segment not found")]
    NotFound,
    #[error("shared memory permission denied")]
    PermissionDenied,
    #[error("timed out waiting for shared memory initialization")]
    InitTimeout,
    #[error("shared memory system error: errno {0}")]
    SystemError(i32),
}

/// Partition admission limits registered inside [`ShmLeaseTable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolPartitionSpec {
    pub pool_key_hash: u64,
    pub pool_size: u32,
    pub max_overflow: u32,
}

#[repr(C, align(64))]
pub struct ShmPartitionEntry {
    pub pool_key_hash: AtomicU64,
    pub state: AtomicU32,
    pub pool_size: AtomicU32,
    pub max_overflow: AtomicU32,
    pub active_leases: AtomicU32,
    pub quarantined: AtomicU32,
    pub total_acquired: AtomicU32,
    pub total_released: AtomicU32,
    pub total_reclaimed: AtomicU32,
    pub total_quarantined: AtomicU32,
    pub total_disposed: AtomicU32,
    pub _pad: [u32; 4],
}

const _: () = assert!(std::mem::size_of::<ShmPartitionEntry>() == 64);
const _: () = assert!(std::mem::align_of::<ShmPartitionEntry>() == 64);

#[cfg(any(unix, windows))]
fn map_shm_error(err: ShmError, name: &str) -> BrokerError {
    match err {
        ShmError::InUse { owner_pid } => BrokerError::SegmentInUse { owner_pid },
        ShmError::InitTimeout => BrokerError::InitTimeout,
        ShmError::InvalidName | ShmError::Name(_) => BrokerError::InvalidName {
            max_len: crate::shm::SHM_NAME_MAX_LEN,
        },
        ShmError::InvalidSize | ShmError::MapFailed => {
            if let Some(pid) = crate::shm::probe_owner_pid(name) {
                return BrokerError::SegmentInUse { owner_pid: pid };
            }
            BrokerError::InvalidCapacity
        }
        ShmError::UnsupportedPolicy(_) => BrokerError::PermissionDenied,
        ShmError::Sys(io_err) => match io_err.kind() {
            std::io::ErrorKind::NotFound => BrokerError::NotFound,
            std::io::ErrorKind::PermissionDenied => BrokerError::PermissionDenied,
            std::io::ErrorKind::AlreadyExists => {
                if let Some(pid) = crate::shm::probe_owner_pid(name) {
                    return BrokerError::SegmentInUse { owner_pid: pid };
                }
                BrokerError::SystemError(io_err.raw_os_error().unwrap_or(5))
            }
            _ => BrokerError::SystemError(io_err.raw_os_error().unwrap_or(5)),
        },
    }
}

fn checked_aligned_section<T>(
    base: *const u8,
    offset: usize,
    section_bytes: usize,
    region_len: usize,
) -> Result<*mut T, BrokerError> {
    let min_bytes = section_bytes.max(std::mem::size_of::<T>());
    let end = offset
        .checked_add(min_bytes)
        .ok_or(BrokerError::RegionTooSmall {
            expected: usize::MAX,
            actual: region_len,
        })?;
    let align = std::mem::align_of::<T>();
    let Some(addr) = (base as usize).checked_add(offset) else {
        return Err(BrokerError::MisalignedRegion { offset, align });
    };
    if !offset.is_multiple_of(align) || !addr.is_multiple_of(align) {
        return Err(BrokerError::MisalignedRegion { offset, align });
    }
    if end > region_len {
        return Err(BrokerError::RegionTooSmall {
            expected: end,
            actual: region_len,
        });
    }
    // SAFETY: `offset + section_bytes <= region_len`, `base + offset` does not overflow,
    // and both `offset` and `base + offset` satisfy `align_of::<T>()`.
    Ok(unsafe { base.add(offset) as *mut T })
}

#[inline]
fn pack_state_pid(state: u32, pid: u32) -> u64 {
    ((state as u64) << 32) | (pid as u64)
}

#[inline]
fn unpack_state_pid(raw: u64) -> (u32, u32) {
    ((raw >> 32) as u32, raw as u32)
}

/// Return a non-zero lease region identity from the process id, a process-local sequence, and the clock.
fn next_lease_region_id() -> u64 {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let mut seed = [0u8; 24];
    seed[..8].copy_from_slice(&u64::from(std::process::id()).to_le_bytes());
    seed[8..16].copy_from_slice(&sequence.to_le_bytes());
    seed[16..].copy_from_slice(&monotonic_now_ns().to_le_bytes());
    stable_hash64(&seed).max(1)
}

#[inline]
pub fn monotonic_now_ns() -> u64 {
    #[cfg(unix)]
    {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `ts` is a valid mutable `libc::timespec` passed to `clock_gettime`.
        let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
        if rc == 0 && ts.tv_sec >= 0 && ts.tv_nsec >= 0 {
            return (ts.tv_sec as u64)
                .saturating_mul(1_000_000_000)
                .saturating_add(ts.tv_nsec as u64);
        }
        0
    }
    #[cfg(windows)]
    {
        // SAFETY: `GetTickCount64` takes no arguments and returns monotonic ms since boot.
        unsafe { windows_sys::Win32::System::SystemInformation::GetTickCount64() }
            .saturating_mul(1_000_000)
    }
    #[cfg(not(any(unix, windows)))]
    {
        use std::sync::OnceLock;
        use std::time::Instant;
        static ORIGIN: OnceLock<Instant> = OnceLock::new();
        let origin = ORIGIN.get_or_init(Instant::now);
        origin.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
    }
}

#[repr(C)]
#[cfg_attr(all(target_arch = "aarch64", target_os = "macos"), repr(align(128)))]
#[cfg_attr(
    not(all(target_arch = "aarch64", target_os = "macos")),
    repr(align(64))
)]
pub struct ShmLeaseHeader {
    // Cache lines 0..1 (128B): Immutable configuration
    pub magic: u64,
    pub abi_version: u32,
    pub pool_size: u32,
    pub max_overflow: u32,
    pub stmt_capacity: u32,
    pub stmt_offset: u64,
    pub total_size: u64,
    pub channel_capacity: u32,
    pub max_partitions: u32,
    pub channel_offset: u64,
    pub partition_offset: u64,
    /// Identity assigned when the region is initialized, unique per region across processes.
    pub region_id: u64,
    pub _pad0: [u64; 7],

    // Cache line 2 (64B): Active lease counter
    pub active_leases: CacheLine<AtomicU32>,

    // Cache line 3 (64B): Waiters counter
    pub waiters: CacheLine<AtomicU32>,

    // Cache line 4 (64B): Futex wake sequence
    pub wake_seq: CacheLine<WaitWord>,

    // Cache line 5 (64B): Round-robin acquisition cursor
    pub rr_cursor: CacheLine<AtomicU32>,

    // Cache line 6 (64B): Cumulative telemetry counters
    pub total_acquired: AtomicU64,
    pub total_released: AtomicU64,
    pub total_expired: AtomicU64,
    pub total_timeouts: AtomicU64,
    pub total_reclaimed: AtomicU64,
    pub total_quarantined: AtomicU64,
    pub total_disposed: AtomicU64,
    pub _pad1: [u8; 8],

    // Cache line 7 (64B): Partition directory count
    pub partition_count: CacheLine<AtomicU32>,
}

#[cfg(all(target_arch = "aarch64", target_os = "macos"))]
const _: () = assert!(std::mem::size_of::<ShmLeaseHeader>() == 896);
#[cfg(not(all(target_arch = "aarch64", target_os = "macos")))]
const _: () = assert!(std::mem::size_of::<ShmLeaseHeader>() == 512);
const _: () = assert!(std::mem::align_of::<ShmLeaseHeader>() == crate::buffer::CACHELINE_BYTES);

#[repr(C, align(64))]
pub struct LeaseSlot {
    pub state_and_pid: AtomicU64,
    pub generation: AtomicU64,
    pub acquired_ns: AtomicU64,
    pub expiry_ns: AtomicU64,
    pub bind_key_hash: AtomicU64,
    pub last_heartbeat_ns: AtomicU64,
    pub ttl_ns: AtomicU64,
    pub partition_id: AtomicU32,
    pub _pad: u32,
}

const _: () = assert!(std::mem::size_of::<LeaseSlot>() == 64);
const _: () = assert!(std::mem::align_of::<LeaseSlot>() == 64);

#[repr(C, align(64))]
pub struct ShmChannelHeader {
    pub capacity: u32,
    pub _pad0: u32,
    pub write_seq: AtomicU64,
    pub total_published: AtomicU64,
    pub total_drained: AtomicU64,
    pub total_dropped: AtomicU64,
    pub _pad1: [u8; 24],
}

const _: () = assert!(std::mem::size_of::<ShmChannelHeader>() == 64);
const _: () = assert!(std::mem::align_of::<ShmChannelHeader>() == 64);

#[repr(C, align(64))]
pub struct ShmChannelSlot {
    pub state: AtomicU32,
    pub channel_len: AtomicU16,
    pub payload_len: AtomicU16,
    pub lease_id_len: AtomicU16,
    pub _pad: [u8; 6],
    pub seq: AtomicU64,
    pub timestamp_ns: AtomicU64,
    pub channel_words: [AtomicU64; 8],
    pub lease_id_words: [AtomicU64; 4],
    pub payload_words: [AtomicU64; 32],
}

const _: () = assert!(std::mem::size_of::<ShmChannelSlot>() == 384);
const _: () = assert!(std::mem::align_of::<ShmChannelSlot>() == 64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelFrame {
    pub channel: Vec<u8>,
    pub payload: Vec<u8>,
    pub timestamp_ns: u64,
    pub lease_id: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseGrant {
    pub slot_index: u32,
    pub generation: u64,
    pub worker_pid: u32,
    pub is_overflow: bool,
    pub acquired_ns: u64,
    pub expiry_ns: u64,
    pub bind_key_hash: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LeaseTableStats {
    pub pool_size: u32,
    pub max_overflow: u32,
    pub active_leases: u32,
    pub primary_in_use: u32,
    pub overflow_in_use: u32,
    pub waiting_threads: u32,
    pub total_acquired: u64,
    pub total_released: u64,
    pub total_expired: u64,
    pub total_timeouts: u64,
    pub total_reclaimed: u64,
    pub quarantined: u32,
    pub total_quarantined: u64,
    pub total_disposed: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dialect_tags_include_databricks_and_mongodb() {
        let tags = [
            DIALECT_TAG_POSTGRES,
            DIALECT_TAG_MYSQL,
            DIALECT_TAG_SQLITE,
            DIALECT_TAG_ORACLE,
            DIALECT_TAG_MSSQL,
            DIALECT_TAG_DUCKDB,
            DIALECT_TAG_BIGQUERY,
            DIALECT_TAG_SPANNER,
            DIALECT_TAG_SPANGRES,
            DIALECT_TAG_DATABRICKS,
            DIALECT_TAG_MONGODB,
            DIALECT_TAG_DB2,
            DIALECT_TAG_SYBASE,
            DIALECT_TAG_SNOWFLAKE,
        ];
        assert_eq!(DIALECT_TAG_DATABRICKS, 13);
        assert_eq!(DIALECT_TAG_MONGODB, 14);
        assert_eq!(DIALECT_TAG_DB2, 15);
        assert_eq!(DIALECT_TAG_SYBASE, 16);
        assert_eq!(DIALECT_TAG_SNOWFLAKE, 17);
        let unique: std::collections::HashSet<u16> = tags.into_iter().collect();
        assert_eq!(unique.len(), tags.len());
        assert!(tags.iter().all(|&tag| tag > 0 && tag < 32));
    }

    #[test]
    fn monotonic_now_ns_is_non_decreasing() {
        let t1 = monotonic_now_ns();
        let t2 = monotonic_now_ns();
        assert!(t1 > 0);
        assert!(t2 >= t1);
    }
}
