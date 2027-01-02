//! Zero-copy POSIX shared-memory (`VTBARROW`) framing and multi-batch stream writer.
//!
//! Frame layout in POSIX shared memory (`/dev/shm`):
//! - `[0..8]`: Magic bytes `b"VTBARROW"`
//! - `[8..16]`: `u64` little-endian payload byte length
//! - `[16..16 + byte_len]`: Arrow IPC stream bytes (`Schema` + `RecordBatch*` + `EOS`)

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};

use dashmap::DashMap;
use vertebra_core::shm::{ShmError, ShmRegion, os_page_size};

static SHM_NAME_SEQ: AtomicU64 = AtomicU64::new(1);

const MAX_SHM_NAME_LEN: usize = 30;

fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn format_shm_name(prefix: &str, separator: char, pid: u32, seq: u64, nonce: u32) -> String {
    let sep = if separator == '/' || separator == '\0' || !separator.is_ascii() {
        '-'
    } else {
        separator
    };
    let raw_body = prefix.trim().trim_start_matches('/');
    let body: std::borrow::Cow<'_, str> = if raw_body.contains(['/', '\0']) {
        std::borrow::Cow::Owned(
            raw_body
                .chars()
                .filter(|&c| c != '/' && c != '\0')
                .collect(),
        )
    } else {
        std::borrow::Cow::Borrowed(raw_body)
    };
    let body = body.as_ref();

    let full = if body.is_empty() {
        format!("/{pid:x}{sep}{seq:x}{sep}{nonce:08x}")
    } else {
        format!("/{body}{sep}{pid:x}{sep}{seq:x}{sep}{nonce:08x}")
    };
    if full.len() <= MAX_SHM_NAME_LEN {
        return full;
    }

    let pid_tag = (pid ^ pid.rotate_right(16)) as u16;
    let suffix_with_pid = format!("{pid_tag:04x}{nonce:08x}{seq:x}");
    if suffix_with_pid.len() + 2 < MAX_SHM_NAME_LEN {
        let max_body = MAX_SHM_NAME_LEN - 2 - suffix_with_pid.len();
        let truncated = truncate_utf8(body, max_body);
        if truncated.is_empty() {
            return format!("/{suffix_with_pid}");
        }
        return format!("/{truncated}{sep}{suffix_with_pid}");
    }

    let mixed_nonce = nonce ^ pid.rotate_left(13);
    let compact_suffix = format!("{mixed_nonce:08x}{seq:x}");
    let max_body = MAX_SHM_NAME_LEN.saturating_sub(2 + compact_suffix.len());
    let truncated = truncate_utf8(body, max_body);
    if truncated.is_empty() {
        format!("/{compact_suffix}")
    } else {
        format!("/{truncated}{sep}{compact_suffix}")
    }
}

/// Generate a process-unique POSIX shared-memory name starting with `/`.
///
/// Includes 32 bits of OS randomness and reserves space for the leading `/` so every returned
/// name (and its [`normalize_shm_name`] form) stays within macOS's 30-byte non-NUL `PSHMNAMLEN`
/// budget for all `u64` sequence values and prefix lengths.
pub fn next_shm_name(prefix: &str, separator: char) -> String {
    let seq = SHM_NAME_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut rand_bytes = [0u8; 4];
    let nonce = if getrandom::fill(&mut rand_bytes).is_ok() {
        u32::from_le_bytes(rand_bytes)
    } else {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u32)
            .unwrap_or(0)
            ^ std::process::id()
    };
    format_shm_name(prefix, separator, std::process::id(), seq, nonce)
}

/// 8-byte magic header prefixing every `VTBARROW` shared-memory frame.
pub const SHM_ARROW_MAGIC: &[u8; 8] = b"VTBARROW";

/// 8-byte Arrow IPC stream End-of-Stream (EOS) marker (`0xFFFFFFFF` continuation + `0` length).
pub const ARROW_IPC_EOS_MARKER: [u8; 8] = [0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00];

/// Error message returned by shared-memory `VTBARROW` framing operations.
pub type ArrowShmError = String;

/// 16-byte header written at offset `0` of a shared-memory Arrow IPC `ShmRegion`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShmArrowFrameHeader {
    pub magic: [u8; 8],
    pub byte_len: u64,
}

impl ShmArrowFrameHeader {
    /// Total byte width of the `VTBARROW` frame header (`16` bytes).
    pub const SIZE: usize = 16;

    /// Encode header into 16 bytes.
    #[inline]
    pub fn to_bytes(&self) -> [u8; Self::SIZE] {
        let mut out = [0u8; Self::SIZE];
        out[0..8].copy_from_slice(&self.magic);
        out[8..16].copy_from_slice(&self.byte_len.to_le_bytes());
        out
    }

    /// Decode header from the first 16 bytes of a slice.
    #[inline]
    pub fn from_slice(buf: &[u8]) -> Result<Self, String> {
        if buf.len() < Self::SIZE {
            return Err("buffer too short for 16-byte ShmArrowFrameHeader".to_string());
        }
        let mut magic = [0u8; 8];
        magic.copy_from_slice(&buf[0..8]);
        if &magic != SHM_ARROW_MAGIC {
            return Err("invalid ShmArrowFrameHeader magic (expected VTBARROW)".to_string());
        }
        let byte_len = u64::from_le_bytes([
            buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
        ]);
        Ok(Self { magic, byte_len })
    }
}

/// Process-local registry keeping active `VTBARROW` shared-memory regions alive.
pub static ACTIVE_ARROW_SHM_REGIONS: LazyLock<DashMap<String, Arc<ShmRegion>>> =
    LazyLock::new(DashMap::new);

/// Normalize a POSIX shared-memory segment name so it begins with `/`.
#[inline]
pub fn normalize_shm_name(shm_name: &str) -> String {
    let trimmed = shm_name.trim();
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

#[inline]
fn page_align(size: usize) -> Result<usize, String> {
    let page = os_page_size().map_err(|e| format!("failed to query OS page size: {e}"))?;
    let min_size = size.max(page);
    min_size
        .div_ceil(page)
        .checked_mul(page)
        .ok_or_else(|| "SHM Arrow page alignment overflow".to_string())
}

fn has_permission_os_error_code(lower: &str) -> bool {
    let mut rest = lower;
    while let Some(idx) = rest.find("os error ") {
        let after = &rest[idx + "os error ".len()..];
        if let Some(end) = after.find(')') {
            let digits = &after[..end];
            if !digits.is_empty()
                && digits.bytes().all(|b| b.is_ascii_digit())
                && let Ok(code) = digits.parse::<i32>()
                && ShmError::Sys(std::io::Error::from_raw_os_error(code)).is_permission_error()
            {
                return true;
            }
        }
        rest = after;
    }
    false
}

/// Return `true` when an error message indicates OS shared-memory creation failed due to
/// permission or sandbox restrictions (`EPERM`, `EACCES`, `EROFS`, `ENOSYS`, or `PermissionDenied`).
///
/// Numeric `(os error N)` suffixes are delegated to [`ShmError::is_permission_error`] so errno
/// classification stays scoped to the target OS (for example, Unix `EIO` 5 is never matched).
#[must_use]
pub fn is_shm_permission_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("operation not permitted")
        || lower.contains("permission denied")
        || lower.contains("access is denied")
        || lower.contains("read-only file system")
        || lower.contains("function not implemented")
        || lower.contains("eperm")
        || lower.contains("eacces")
        || lower.contains("erofs")
        || lower.contains("enosys")
        || has_permission_os_error_code(&lower)
}

#[inline]
fn force_shm_eperm_enabled() -> bool {
    static FORCE_EPERM: OnceLock<bool> = OnceLock::new();
    *FORCE_EPERM.get_or_init(|| {
        std::env::var_os("VERTEBRA_SHM_FORCE_EPERM")
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
    })
}

fn allocate_shm_region_with<F>(
    norm_name: &str,
    alloc_size: usize,
    allow_in_process_fallback: bool,
    create_named: F,
) -> Result<ShmRegion, String>
where
    F: FnOnce(&str, usize) -> Result<ShmRegion, ShmError>,
{
    let Some(rest) = norm_name.strip_prefix('/') else {
        return Err(format!("invalid Arrow ShmRegion name `{norm_name}`"));
    };
    if rest.is_empty() || rest.contains('/') || rest.contains('\0') || norm_name.len() > 255 {
        return Err(format!("invalid Arrow ShmRegion name `{norm_name}`"));
    }
    match create_named(norm_name, alloc_size) {
        Ok(region) => Ok(region),
        Err(err) if allow_in_process_fallback && err.is_permission_error() => {
            ShmRegion::create_in_process(alloc_size).map_err(|fallback_err| {
                format!("failed to create in-process Arrow ShmRegion `{norm_name}`: {fallback_err}")
            })
        }
        Err(err) => Err(format!(
            "failed to create Arrow ShmRegion `{norm_name}`: {err}"
        )),
    }
}

#[inline]
fn allocate_shm_region(
    norm_name: &str,
    alloc_size: usize,
    allow_in_process_fallback: bool,
) -> Result<ShmRegion, String> {
    #[cfg(any(unix, windows))]
    {
        allocate_shm_region_with(
            norm_name,
            alloc_size,
            allow_in_process_fallback,
            |name, size| {
                if force_shm_eperm_enabled() {
                    return Err(ShmError::Sys(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "Operation not permitted (simulated EPERM)",
                    )));
                }
                ShmRegion::create_named(name, size)
            },
        )
    }
    #[cfg(not(any(unix, windows)))]
    {
        allocate_shm_region_with(
            norm_name,
            alloc_size,
            allow_in_process_fallback,
            |_, size| ShmRegion::create(size),
        )
    }
}

fn write_shm_arrow_region_inner(
    shm_name: &str,
    ipc_bytes: &[u8],
    allow_in_process_fallback: bool,
) -> Result<(String, usize, Arc<ShmRegion>), String> {
    let name = normalize_shm_name(shm_name);
    let total_size = ShmArrowFrameHeader::SIZE
        .checked_add(ipc_bytes.len())
        .ok_or_else(|| "SHM Arrow frame size overflow".to_string())?;
    let alloc_size = page_align(total_size)?;
    let mut region = allocate_shm_region(&name, alloc_size, allow_in_process_fallback)?;

    let header = ShmArrowFrameHeader {
        magic: *SHM_ARROW_MAGIC,
        byte_len: ipc_bytes.len() as u64,
    };
    let hdr_bytes = header.to_bytes();

    // SAFETY: We exclusively own `region` during initialization before wrapping in `Arc`.
    unsafe {
        let slice = region.as_mut_slice();
        slice[0..ShmArrowFrameHeader::SIZE].copy_from_slice(&hdr_bytes);
        slice[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + ipc_bytes.len()]
            .copy_from_slice(ipc_bytes);
    }

    Ok((name, ipc_bytes.len(), Arc::new(region)))
}

/// Write an Arrow IPC byte stream into a shared-memory `ShmRegion` without inserting it into
/// [`ACTIVE_ARROW_SHM_REGIONS`], returning `(normalized_shm_name, payload_len, Arc<ShmRegion>)`.
///
/// Used when ownership of the `Arc<ShmRegion>` is handed directly across extension boundaries
/// via [`vertebra_core::shm::ShmCapsule`].
pub fn write_shm_arrow_region_unregistered(
    shm_name: &str,
    ipc_bytes: &[u8],
) -> Result<(String, usize, Arc<ShmRegion>), String> {
    write_shm_arrow_region_inner(shm_name, ipc_bytes, true)
}

/// A capsule can carry an anonymous mapping, but a remote consumer needs
/// the owner trailer installed by named shared memory creation.
pub fn require_named_arrow_region(region: &ShmRegion) -> Result<(), String> {
    if region.owner_pid().is_none() {
        return Err("permission denied creating named Arrow shared memory".to_owned());
    }
    Ok(())
}

/// Write an Arrow IPC byte stream into a named shared-memory `ShmRegion`, returning
/// `(normalized_shm_name, payload_len, Arc<ShmRegion>)`.
///
/// Fails before allocating or copying into an anonymous fallback region when named shared memory
/// cannot be created, preserving the original OS error.
pub fn write_shm_arrow_region(
    shm_name: &str,
    ipc_bytes: &[u8],
) -> Result<(String, usize, Arc<ShmRegion>), String> {
    let (name, len, arc_region) = write_shm_arrow_region_inner(shm_name, ipc_bytes, false)?;
    require_named_arrow_region(&arc_region)?;
    ACTIVE_ARROW_SHM_REGIONS.insert(name.clone(), Arc::clone(&arc_region));
    Ok((name, len, arc_region))
}

/// Write an Arrow IPC byte stream into a shared-memory `ShmRegion`, returning `(normalized_shm_name, payload_len)`.
pub fn write_shm_arrow_frame(shm_name: &str, ipc_bytes: &[u8]) -> Result<(String, usize), String> {
    let (name, len, _) = write_shm_arrow_region(shm_name, ipc_bytes)?;
    Ok((name, len))
}

/// Delivery representation of a serialized Arrow IPC result set.
#[derive(Clone, Debug)]
pub enum ArrowIpcDelivery {
    /// Zero-copy `VTBARROW` shared-memory region (named POSIX SHM or in-process `EPERM` fallback).
    Shm {
        shm_name: String,
        byte_len: usize,
        row_count: usize,
        region: Arc<ShmRegion>,
    },
    /// Inline Arrow IPC stream bytes reserved strictly for explicit below-threshold inline paths.
    Inline {
        ipc_bytes: Vec<u8>,
        row_count: usize,
        columns: Vec<String>,
    },
}

/// Serialize `batches` conforming to `schema` straight into an unregistered `VTBARROW`
/// shared-memory region one batch at a time via [`ShmArrowBatchWriter`].
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub fn write_batches_to_shm_unregistered(
    shm_name: &str,
    schema: &arrow_schema::SchemaRef,
    batches: &[arrow_array::RecordBatch],
) -> Result<(String, usize, usize, Arc<ShmRegion>), String> {
    let mut writer = ShmArrowBatchWriter::create(shm_name, 64 * 1024, schema.as_ref())?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish_unregistered()
}

/// Serialize `batches` conforming to `schema` into an Arrow IPC stream and write it into an
/// unregistered `VTBARROW` shared-memory region, or return [`ArrowIpcDelivery::Inline`] strictly
/// when `row_count < inline_threshold`.
///
/// Named POSIX SHM permission errors (`EPERM`/`EACCES`/`EROFS`/`ENOSYS`) fall back transparently
/// to [`ShmRegion::create_in_process`] inside [`allocate_shm_region`], keeping delivery in
/// [`ArrowIpcDelivery::Shm`].
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub fn write_batches_to_shm_ipc(
    shm_name: &str,
    schema: &arrow_schema::SchemaRef,
    batches: &[arrow_array::RecordBatch],
    inline_threshold: usize,
) -> Result<ArrowIpcDelivery, String> {
    let row_count: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
    if row_count >= inline_threshold {
        let (norm_name, byte_len, streamed_rows, region) =
            write_batches_to_shm_unregistered(shm_name, schema, batches)?;
        return Ok(ArrowIpcDelivery::Shm {
            shm_name: norm_name,
            byte_len,
            row_count: streamed_rows,
            region,
        });
    }
    let mut ipc_bytes = Vec::new();
    {
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut ipc_bytes, schema.as_ref())
            .map_err(|e| format!("failed to initialize Arrow IPC stream writer: {e}"))?;
        for batch in batches {
            writer
                .write(batch)
                .map_err(|e| format!("failed to write Arrow IPC record batch: {e}"))?;
        }
        writer
            .finish()
            .map_err(|e| format!("failed to finish Arrow IPC stream writer: {e}"))?;
    }
    let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
    Ok(ArrowIpcDelivery::Inline {
        ipc_bytes,
        row_count,
        columns,
    })
}

#[inline]
fn checked_header_frame_bounds(
    header: &ShmArrowFrameHeader,
) -> Result<(usize, usize), ArrowShmError> {
    let len = usize::try_from(header.byte_len)
        .map_err(|_| "corrupted ShmArrowFrameHeader byte_len overflows usize".to_string())?;
    let total_size = ShmArrowFrameHeader::SIZE
        .checked_add(len)
        .filter(|&total| total <= isize::MAX as usize)
        .ok_or_else(|| "corrupted ShmArrowFrameHeader frame size overflow".to_string())?;
    Ok((len, total_size))
}

/// Resolve or open a named `VTBARROW` SHM region and return `(Arc<ShmRegion>, payload_len)`.
pub fn open_shm_arrow_region(shm_name: &str) -> Result<(Arc<ShmRegion>, usize), ArrowShmError> {
    let name = normalize_shm_name(shm_name);
    if let Some(region_ref) = ACTIVE_ARROW_SHM_REGIONS.get(&name) {
        let region = Arc::clone(region_ref.value());
        // SAFETY: Region was initialized before publication and is immutable thereafter.
        let slice = unsafe { region.as_slice() };
        let header = ShmArrowFrameHeader::from_slice(slice)?;
        let (len, total_size) = checked_header_frame_bounds(&header)?;
        if slice.len() < total_size {
            return Err("corrupted ShmArrowFrameHeader byte_len exceeds region size".to_string());
        }
        return Ok((region, len));
    }

    #[cfg(unix)]
    {
        let region = ShmRegion::open_named_full(&name)
            .map_err(|e| format!("failed to open Arrow ShmRegion `{name}`: {e}"))?;
        // SAFETY: `region` maps the full published `VTBARROW` segment and is immutable thereafter.
        let slice = unsafe { region.as_slice() };
        let header = ShmArrowFrameHeader::from_slice(slice)?;
        let (len, total_size) = checked_header_frame_bounds(&header)?;
        if slice.len() < total_size {
            return Err(
                "corrupted ShmArrowFrameHeader byte_len exceeds backing segment size".to_string(),
            );
        }
        Ok((Arc::new(region), len))
    }
    #[cfg(not(unix))]
    {
        Err(format!("Arrow ShmRegion `{name}` not found"))
    }
}

/// Borrow an Arrow IPC byte stream from a shared-memory `ShmRegion` without intermediate `Vec<u8>` allocation.
pub fn read_shm_arrow_frame_with<R, F>(shm_name: &str, f: F) -> Result<R, ArrowShmError>
where
    F: FnOnce(&[u8]) -> R,
{
    let (region, len) = open_shm_arrow_region(shm_name)?;
    let end = ShmArrowFrameHeader::SIZE
        .checked_add(len)
        .ok_or_else(|| "corrupted ShmArrowFrameHeader frame size overflow".to_string())?;
    // SAFETY: `region` holds an immutable `VTBARROW` mapping anchored by `Arc<ShmRegion>` for
    // the duration of this call.
    let slice = unsafe { region.as_slice() };
    let payload = slice
        .get(ShmArrowFrameHeader::SIZE..end)
        .ok_or_else(|| "corrupted ShmArrowFrameHeader byte_len exceeds region size".to_string())?;
    Ok(f(payload))
}

/// Read an Arrow IPC byte stream from a shared-memory `ShmRegion`.
pub fn read_shm_arrow_frame(shm_name: &str) -> Result<Vec<u8>, String> {
    read_shm_arrow_frame_with(shm_name, |slice| slice.to_vec())
}

/// Release an active shared-memory Arrow IPC `ShmRegion` from the process-local registry.
pub fn release_shm_arrow_frame(shm_name: &str) -> bool {
    let name = normalize_shm_name(shm_name);
    if let Some((_, region)) = ACTIVE_ARROW_SHM_REGIONS.remove(&name) {
        #[cfg(any(unix, windows))]
        let _ = region.unlink_now();
        #[cfg(not(any(unix, windows)))]
        let _ = region;
        true
    } else {
        false
    }
}

/// Release the Arrow segment backed by `region`, leaving any other region that was later
/// published under the same name registered and linked.
pub fn release_owned_shm_arrow_region(shm_name: &str, region: &Arc<ShmRegion>) -> bool {
    let name = normalize_shm_name(shm_name);
    let removed = ACTIVE_ARROW_SHM_REGIONS
        .remove_if(&name, |_, registered| Arc::ptr_eq(registered, region))
        .is_some();
    #[cfg(any(unix, windows))]
    let unlinked = region.unlink_now();
    #[cfg(not(any(unix, windows)))]
    let unlinked = false;
    removed || unlinked
}

/// Single-owner incremental stream writer that concatenates Arrow IPC frames into a
/// page-aligned `VTBARROW` shared-memory segment with 8-byte frame padding and EOS termination.
pub struct ShmArrowStreamWriter {
    shm_name: String,
    region: ShmRegion,
    capacity: usize,
    write_offset: usize,
    row_count: usize,
    batch_count: usize,
    allow_in_process_fallback: bool,
}

impl ShmArrowStreamWriter {
    /// Initialize a new `ShmArrowStreamWriter` at `shm_name` and write the initial `schema_ipc_frame`
    /// immediately after the 16-byte `ShmArrowFrameHeader` reservation.
    pub fn create(
        shm_name: &str,
        initial_capacity: usize,
        schema_ipc_frame: &[u8],
    ) -> Result<Self, String> {
        Self::create_inner(shm_name, initial_capacity, schema_ipc_frame, true)
    }

    /// Initialize a named-only `ShmArrowStreamWriter` for cross-process consumers.
    ///
    /// Rejects permission/sandbox failures before allocating an anonymous in-process region so
    /// callers preserve the original OS error without copying payload bytes.
    pub fn create_named(
        shm_name: &str,
        initial_capacity: usize,
        schema_ipc_frame: &[u8],
    ) -> Result<Self, String> {
        let writer = Self::create_inner(shm_name, initial_capacity, schema_ipc_frame, false)?;
        require_named_arrow_region(&writer.region)?;
        Ok(writer)
    }

    #[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
    fn create_from_stream_prefix(
        shm_name: &str,
        initial_capacity: usize,
        stream_prefix: &[u8],
        row_count: usize,
        batch_count: usize,
    ) -> Result<Self, String> {
        let mut writer = Self::create_inner(shm_name, initial_capacity, stream_prefix, true)?;
        writer.row_count = row_count;
        writer.batch_count = batch_count;
        Ok(writer)
    }

    fn create_inner(
        shm_name: &str,
        initial_capacity: usize,
        schema_ipc_frame: &[u8],
        allow_in_process_fallback: bool,
    ) -> Result<Self, String> {
        let norm_name = normalize_shm_name(shm_name);
        let stripped_schema = Self::strip_trailing_eos(schema_ipc_frame);
        let padded_schema_len = (stripped_schema.len() + 7) & !7;
        let min_required = ShmArrowFrameHeader::SIZE
            .checked_add(padded_schema_len)
            .and_then(|v| v.checked_add(ARROW_IPC_EOS_MARKER.len()))
            .ok_or_else(|| "SHM stream initial capacity overflow".to_string())?;
        let capacity = page_align(initial_capacity.max(min_required))?;
        let region = allocate_shm_region(&norm_name, capacity, allow_in_process_fallback)?;

        let mut writer = Self {
            shm_name: norm_name,
            region,
            capacity,
            write_offset: ShmArrowFrameHeader::SIZE,
            row_count: 0,
            batch_count: 0,
            allow_in_process_fallback,
        };
        if !stripped_schema.is_empty() {
            writer.write_padded_bytes(stripped_schema)?;
        }
        Ok(writer)
    }

    /// Total number of rows appended across all frames.
    #[inline]
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Total number of record-batch frames appended.
    #[inline]
    pub fn batch_count(&self) -> usize {
        self.batch_count
    }

    /// Normalized POSIX SHM segment name (`/<name>`).
    #[inline]
    pub fn shm_name(&self) -> &str {
        &self.shm_name
    }

    #[inline]
    fn strip_trailing_eos(bytes: &[u8]) -> &[u8] {
        if bytes.len() >= ARROW_IPC_EOS_MARKER.len()
            && bytes[bytes.len() - ARROW_IPC_EOS_MARKER.len()..] == ARROW_IPC_EOS_MARKER
        {
            &bytes[..bytes.len() - ARROW_IPC_EOS_MARKER.len()]
        } else {
            bytes
        }
    }

    fn ensure_capacity(&mut self, additional_bytes: usize) -> Result<(), String> {
        let required = self
            .write_offset
            .checked_add(additional_bytes)
            .and_then(|v| v.checked_add(ARROW_IPC_EOS_MARKER.len()))
            .ok_or_else(|| "SHM Arrow stream capacity overflow".to_string())?;
        if required <= self.capacity {
            return Ok(());
        }
        let doubled = required
            .checked_mul(2)
            .ok_or_else(|| "SHM Arrow stream resize overflow".to_string())?;
        let next_capacity = page_align(doubled.max(self.capacity.saturating_mul(2)))?;

        #[cfg(any(unix, windows))]
        let _ = self.region.unlink_now();

        let mut next_region = allocate_shm_region(
            &self.shm_name,
            next_capacity,
            self.allow_in_process_fallback,
        )?;
        // SAFETY: Both `self.region` and `next_region` are exclusively owned by `self` and have
        // at least `self.write_offset` valid initialized bytes.
        unsafe {
            let src = &self.region.as_slice()[..self.write_offset];
            let dst = &mut next_region.as_mut_slice()[..self.write_offset];
            dst.copy_from_slice(src);
        }
        self.region = next_region;
        self.capacity = next_capacity;
        Ok(())
    }

    fn write_padded_bytes(&mut self, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty() {
            return Ok(());
        }
        let padded_len = bytes
            .len()
            .checked_add(7)
            .ok_or_else(|| "SHM Arrow frame size overflow".to_string())?
            & !7;
        let pad_bytes = padded_len - bytes.len();
        self.ensure_capacity(padded_len)?;
        // SAFETY: `ensure_capacity` guarantees `self.write_offset + padded_len <= self.capacity`.
        unsafe {
            let dst = self.region.as_mut_slice();
            dst[self.write_offset..self.write_offset + bytes.len()].copy_from_slice(bytes);
            if pad_bytes > 0 {
                dst[self.write_offset + bytes.len()..self.write_offset + padded_len].fill(0);
            }
        }
        self.write_offset += padded_len;
        Ok(())
    }

    /// Append a serialized Arrow IPC `RecordBatch` frame, padding to an 8-byte boundary with `0u8`.
    pub fn append_ipc_frame(
        &mut self,
        frame_bytes: &[u8],
        rows_in_frame: usize,
    ) -> Result<(), String> {
        if frame_bytes.is_empty() {
            return Ok(());
        }
        self.write_padded_bytes(frame_bytes)?;
        self.row_count = self.row_count.saturating_add(rows_in_frame);
        self.batch_count = self.batch_count.saturating_add(1);
        Ok(())
    }

    /// Append a raw Arrow IPC stream chunk (stripping any trailing 8-byte EOS marker so multiple
    /// chunks concatenate into a single Arrow IPC stream) and pad to an 8-byte boundary.
    pub fn append_raw_stream_chunk(
        &mut self,
        stream_bytes: &[u8],
        rows_in_chunk: usize,
    ) -> Result<(), String> {
        let stripped = Self::strip_trailing_eos(stream_bytes);
        if stripped.is_empty() {
            return Ok(());
        }
        self.write_padded_bytes(stripped)?;
        self.row_count = self.row_count.saturating_add(rows_in_chunk);
        self.batch_count = self.batch_count.saturating_add(1);
        Ok(())
    }

    /// Finalize the stream by appending the 8-byte Arrow IPC EOS marker and stamping the 16-byte
    /// `ShmArrowFrameHeader` at offset `0..16`, returning `Arc<ShmRegion>` without inserting it
    /// into [`ACTIVE_ARROW_SHM_REGIONS`].
    pub fn finish_unregistered(mut self) -> Result<(String, usize, Arc<ShmRegion>), String> {
        self.ensure_capacity(0)?;
        // SAFETY: `ensure_capacity(0)` reserves space for `ARROW_IPC_EOS_MARKER` (`8` bytes).
        unsafe {
            let dst = self.region.as_mut_slice();
            dst[self.write_offset..self.write_offset + ARROW_IPC_EOS_MARKER.len()]
                .copy_from_slice(&ARROW_IPC_EOS_MARKER);
        }
        self.write_offset += ARROW_IPC_EOS_MARKER.len();
        let byte_len = self.write_offset - ShmArrowFrameHeader::SIZE;
        let header = ShmArrowFrameHeader {
            magic: *SHM_ARROW_MAGIC,
            byte_len: byte_len as u64,
        };
        let hdr_bytes = header.to_bytes();
        // SAFETY: `self.region` has at least `ShmArrowFrameHeader::SIZE` bytes and is exclusively owned.
        unsafe {
            let dst = self.region.as_mut_slice();
            dst[0..ShmArrowFrameHeader::SIZE].copy_from_slice(&hdr_bytes);
        }
        Ok((self.shm_name, byte_len, Arc::new(self.region)))
    }

    /// Finalize the stream by appending the 8-byte Arrow IPC EOS marker, stamping the 16-byte
    /// `ShmArrowFrameHeader` at offset `0..16`, and publishing `Arc<ShmRegion>` in
    /// [`ACTIVE_ARROW_SHM_REGIONS`].
    pub fn finish(self) -> Result<(String, usize, Arc<ShmRegion>), String> {
        require_named_arrow_region(&self.region)?;
        let (shm_name, byte_len, arc_region) = self.finish_unregistered()?;
        require_named_arrow_region(&arc_region)?;
        ACTIVE_ARROW_SHM_REGIONS.insert(shm_name.clone(), Arc::clone(&arc_region));
        Ok((shm_name, byte_len, arc_region))
    }
}

/// Incremental `RecordBatch` writer that encodes one Arrow IPC frame at a time into a
/// [`ShmArrowStreamWriter`], reusing a single frame scratch buffer instead of retaining all
/// `RecordBatch`es or the full IPC stream on the heap.
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub struct ShmArrowBatchWriter {
    ipc_writer: arrow_ipc::writer::StreamWriter<Vec<u8>>,
    shm_writer: ShmArrowStreamWriter,
}

#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
impl ShmArrowBatchWriter {
    /// Open a streaming `VTBARROW` writer initialized with `schema`.
    pub fn create(
        shm_name: &str,
        initial_capacity: usize,
        schema: &arrow_schema::Schema,
    ) -> Result<Self, String> {
        Self::create_inner(shm_name, initial_capacity, schema, true)
    }

    /// Open a named-only streaming `VTBARROW` writer initialized with `schema` for cross-process
    /// consumers, failing before allocating an anonymous in-process fallback region.
    pub fn create_named(
        shm_name: &str,
        initial_capacity: usize,
        schema: &arrow_schema::Schema,
    ) -> Result<Self, String> {
        Self::create_inner(shm_name, initial_capacity, schema, false)
    }

    fn from_parts(
        ipc_writer: arrow_ipc::writer::StreamWriter<Vec<u8>>,
        shm_writer: ShmArrowStreamWriter,
    ) -> Self {
        Self {
            ipc_writer,
            shm_writer,
        }
    }

    fn create_inner(
        shm_name: &str,
        initial_capacity: usize,
        schema: &arrow_schema::Schema,
        allow_in_process_fallback: bool,
    ) -> Result<Self, String> {
        let mut ipc_writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), schema)
            .map_err(|e| format!("failed to initialize Arrow IPC stream writer: {e}"))?;
        let shm_writer = {
            let buf = ipc_writer.get_mut();
            let writer = if allow_in_process_fallback {
                ShmArrowStreamWriter::create(shm_name, initial_capacity, buf)?
            } else {
                ShmArrowStreamWriter::create_named(shm_name, initial_capacity, buf)?
            };
            buf.clear();
            writer
        };
        Ok(Self {
            ipc_writer,
            shm_writer,
        })
    }

    /// Encode and append a single `RecordBatch` frame to the shared-memory stream.
    pub fn write(&mut self, batch: &arrow_array::RecordBatch) -> Result<(), String> {
        self.ipc_writer
            .write(batch)
            .map_err(|e| format!("failed to write Arrow IPC record batch: {e}"))?;
        let buf = self.ipc_writer.get_mut();
        let res = self.shm_writer.append_ipc_frame(buf, batch.num_rows());
        buf.clear();
        res
    }

    /// Number of record-batch frames appended so far.
    #[inline]
    pub fn batch_count(&self) -> usize {
        self.shm_writer.batch_count()
    }

    /// Finalize the stream and return `(normalized_shm_name, byte_len, row_count, Arc<ShmRegion>)`
    /// without inserting into [`ACTIVE_ARROW_SHM_REGIONS`].
    pub fn finish_unregistered(mut self) -> Result<(String, usize, usize, Arc<ShmRegion>), String> {
        self.ipc_writer
            .finish()
            .map_err(|e| format!("failed to finish Arrow IPC stream writer: {e}"))?;
        let trailing = self.ipc_writer.get_mut();
        self.shm_writer.append_raw_stream_chunk(trailing, 0)?;
        trailing.clear();
        let row_count = self.shm_writer.row_count();
        let (shm_name, byte_len, region) = self.shm_writer.finish_unregistered()?;
        Ok((shm_name, byte_len, row_count, region))
    }
}

/// Largest Arrow IPC stream delivered inline by [`ThresholdArrowBatchWriter`]. Longer streams use
/// shared memory whatever their row count, because copying them costs more than mapping a segment.
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub const MAX_INLINE_ARROW_IPC_BYTES: usize = 64 * 1024;

#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
enum ThresholdSink {
    Inline {
        ipc_writer: Box<arrow_ipc::writer::StreamWriter<Vec<u8>>>,
        row_count: usize,
        batch_count: usize,
    },
    Shm(Box<ShmArrowBatchWriter>),
    Transitioning,
}

/// Incremental `RecordBatch` writer that keeps a result inline while it holds fewer than
/// `threshold_rows` rows and less than `max_inline_bytes` of Arrow IPC, and moves it into an
/// unregistered `VTBARROW` region as soon as either limit is reached.
///
/// A `threshold_rows` of `0` opens the shared-memory region up front, so every result, including
/// an empty one, is delivered as [`ArrowIpcDelivery::Shm`].
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub struct ThresholdArrowBatchWriter {
    shm_name: String,
    initial_capacity: usize,
    threshold_rows: usize,
    max_inline_bytes: usize,
    schema: arrow_schema::SchemaRef,
    sink: ThresholdSink,
}

#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
impl ThresholdArrowBatchWriter {
    /// Open a writer for `schema` using the default [`MAX_INLINE_ARROW_IPC_BYTES`] inline cap.
    /// `shm_name` and `initial_capacity` apply only if the result moves into shared memory.
    pub fn create(
        shm_name: &str,
        initial_capacity: usize,
        schema: &arrow_schema::SchemaRef,
        threshold_rows: usize,
    ) -> Result<Self, String> {
        Self::create_with_max_inline_bytes(
            shm_name,
            initial_capacity,
            schema,
            threshold_rows,
            MAX_INLINE_ARROW_IPC_BYTES,
        )
    }

    /// Open a writer for `schema` with an explicit inline Arrow IPC byte ceiling.
    /// Pass `usize::MAX` for both `threshold_rows` and `max_inline_bytes` to keep all results inline.
    pub fn create_with_max_inline_bytes(
        shm_name: &str,
        initial_capacity: usize,
        schema: &arrow_schema::SchemaRef,
        threshold_rows: usize,
        max_inline_bytes: usize,
    ) -> Result<Self, String> {
        let sink = if threshold_rows == 0 {
            ThresholdSink::Shm(Box::new(ShmArrowBatchWriter::create(
                shm_name,
                initial_capacity,
                schema.as_ref(),
            )?))
        } else {
            let ipc_writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), schema.as_ref())
                .map_err(|e| format!("failed to initialize Arrow IPC stream writer: {e}"))?;
            ThresholdSink::Inline {
                ipc_writer: Box::new(ipc_writer),
                row_count: 0,
                batch_count: 0,
            }
        };
        Ok(Self {
            shm_name: shm_name.to_string(),
            initial_capacity,
            threshold_rows,
            max_inline_bytes,
            schema: Arc::clone(schema),
            sink,
        })
    }

    fn spill_inline_to_shm(&mut self) -> Result<&mut ShmArrowBatchWriter, String> {
        let shm_writer = match &self.sink {
            ThresholdSink::Inline {
                ipc_writer,
                row_count,
                batch_count,
            } => ShmArrowStreamWriter::create_from_stream_prefix(
                &self.shm_name,
                self.initial_capacity,
                ipc_writer.get_ref(),
                *row_count,
                *batch_count,
            )?,
            ThresholdSink::Shm(_) => unreachable!("spill_inline_to_shm requires Inline state"),
            ThresholdSink::Transitioning => {
                return Err("ThresholdArrowBatchWriter is in an invalid state".to_string());
            }
        };
        let ThresholdSink::Inline { mut ipc_writer, .. } =
            std::mem::replace(&mut self.sink, ThresholdSink::Transitioning)
        else {
            unreachable!("checked Inline state above");
        };
        ipc_writer.get_mut().clear();
        self.sink = ThresholdSink::Shm(Box::new(ShmArrowBatchWriter::from_parts(
            *ipc_writer,
            shm_writer,
        )));
        let ThresholdSink::Shm(writer) = &mut self.sink else {
            unreachable!("assigned Shm state above");
        };
        Ok(writer)
    }

    /// Append `batch`, moving already-encoded bytes into shared memory when reaching either limit.
    pub fn write(&mut self, batch: &arrow_array::RecordBatch) -> Result<(), String> {
        let write_after_spill = match &mut self.sink {
            ThresholdSink::Shm(writer) => return writer.write(batch),
            ThresholdSink::Transitioning => {
                return Err("ThresholdArrowBatchWriter is in an invalid state".to_string());
            }
            ThresholdSink::Inline {
                ipc_writer,
                row_count,
                batch_count,
            } => {
                if row_count.saturating_add(batch.num_rows()) >= self.threshold_rows {
                    true
                } else {
                    ipc_writer
                        .write(batch)
                        .map_err(|e| format!("failed to write Arrow IPC record batch: {e}"))?;
                    *row_count = row_count.saturating_add(batch.num_rows());
                    *batch_count = batch_count.saturating_add(1);
                    if ipc_writer.get_ref().len() < self.max_inline_bytes {
                        return Ok(());
                    }
                    false
                }
            }
        };
        let writer = self.spill_inline_to_shm()?;
        if write_after_spill {
            writer.write(batch)?;
        }
        Ok(())
    }

    /// Finalize the stream and return the inline bytes or the unregistered shared-memory region.
    pub fn finish(self) -> Result<ArrowIpcDelivery, String> {
        let Self {
            shm_name,
            schema,
            sink,
            ..
        } = self;
        match sink {
            ThresholdSink::Shm(writer) => {
                let (shm_name, byte_len, row_count, region) = writer.finish_unregistered()?;
                Ok(ArrowIpcDelivery::Shm {
                    shm_name,
                    byte_len,
                    row_count,
                    region,
                })
            }
            ThresholdSink::Inline {
                mut ipc_writer,
                row_count,
                ..
            } => {
                ipc_writer
                    .finish()
                    .map_err(|e| format!("failed to finish Arrow IPC stream writer: {e}"))?;
                let ipc_bytes = std::mem::take(ipc_writer.get_mut());
                if ipc_bytes.len() < self.max_inline_bytes {
                    let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
                    return Ok(ArrowIpcDelivery::Inline {
                        ipc_bytes,
                        row_count,
                        columns,
                    });
                }
                let (norm_name, byte_len, region) =
                    write_shm_arrow_region_unregistered(&shm_name, &ipc_bytes)?;
                Ok(ArrowIpcDelivery::Shm {
                    shm_name: norm_name,
                    byte_len,
                    row_count,
                    region,
                })
            }
            ThresholdSink::Transitioning => {
                Err("ThresholdArrowBatchWriter is in an invalid state".to_string())
            }
        }
    }
}

/// Kind of non-schema message encountered in an Arrow IPC stream.
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IpcDataFrameKind {
    RecordBatch { rows: usize },
    DictionaryBatch,
}

/// One validated Arrow IPC message frame located by byte offset range in the source buffer.
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedIpcDataFrame {
    pub range: std::ops::Range<usize>,
    pub kind: IpcDataFrameKind,
}

/// Validated byte ranges for an Arrow IPC stream's Schema message and subsequent data frames.
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedIpcStream {
    pub schema_range: std::ops::Range<usize>,
    pub schema_fb_range: std::ops::Range<usize>,
    pub data_frames: Vec<ParsedIpcDataFrame>,
    pub saw_record_batch: bool,
}

/// Parse and bounds-check an Arrow IPC stream into its Schema frame and data frames using
/// `arrow_ipc::root_as_message`, returning byte ranges so callers can slice `&[u8]` or `Bytes`
/// without copying.
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub fn parse_ipc_stream_frames(raw: &[u8]) -> Result<ParsedIpcStream, String> {
    use arrow_ipc::{MessageHeader, root_as_message};

    let mut pos = 0usize;
    let mut schema_range: Option<std::ops::Range<usize>> = None;
    let mut schema_fb_range: Option<std::ops::Range<usize>> = None;
    let mut data_frames = Vec::new();
    let mut saw_record_batch = false;

    while pos < raw.len() {
        if raw[pos..].starts_with(&ARROW_IPC_EOS_MARKER) {
            break;
        }
        if raw.len() - pos < 8 {
            return Err(format!("truncated Arrow IPC message header at byte {pos}"));
        }
        if raw[pos..pos + 4] != [0xFF, 0xFF, 0xFF, 0xFF] {
            return Err(format!(
                "Arrow IPC message at byte {pos} missing 0xFFFFFFFF continuation marker"
            ));
        }
        let meta_size =
            u32::from_le_bytes([raw[pos + 4], raw[pos + 5], raw[pos + 6], raw[pos + 7]]) as usize;
        if meta_size == 0 {
            break;
        }
        let padded_meta = meta_size
            .checked_add(7)
            .map(|n| n & !7)
            .ok_or_else(|| "Arrow IPC metadata length overflow".to_string())?;
        let meta_start = pos + 8;
        let meta_end = meta_start
            .checked_add(padded_meta)
            .filter(|&end| end <= raw.len())
            .ok_or_else(|| format!("truncated Arrow IPC metadata at byte {pos}"))?;

        let fb_end = meta_start + meta_size;
        let msg = root_as_message(&raw[meta_start..fb_end])
            .map_err(|err| format!("malformed Arrow IPC flatbuffer at byte {pos}: {err}"))?;
        let body_len_i64 = msg.bodyLength();
        if body_len_i64 < 0 {
            return Err(format!(
                "negative Arrow IPC bodyLength {body_len_i64} at byte {pos}"
            ));
        }
        let body_len = usize::try_from(body_len_i64)
            .map_err(|_| "Arrow IPC bodyLength overflows usize".to_string())?;
        let padded_body = body_len
            .checked_add(7)
            .map(|n| n & !7)
            .ok_or_else(|| "Arrow IPC body length overflow".to_string())?;
        let frame_end = meta_end
            .checked_add(padded_body)
            .filter(|&end| end <= raw.len())
            .ok_or_else(|| format!("truncated Arrow IPC body at byte {pos}"))?;

        let frame_range = pos..frame_end;
        match msg.header_type() {
            MessageHeader::Schema => {
                if schema_range.is_some() {
                    return Err("Arrow IPC stream contains multiple Schema messages".to_string());
                }
                schema_range = Some(frame_range);
                schema_fb_range = Some(meta_start..fb_end);
            }
            MessageHeader::RecordBatch => {
                if schema_range.is_none() {
                    return Err("Arrow IPC stream has RecordBatch before Schema".to_string());
                }
                let rb = msg
                    .header_as_record_batch()
                    .ok_or_else(|| "malformed RecordBatch header in Arrow IPC".to_string())?;
                if rb.compression().is_some() {
                    return Err(
                        "compressed Arrow IPC RecordBatch frames are not supported".to_string()
                    );
                }
                let rows_i64 = rb.length();
                if rows_i64 < 0 {
                    return Err(format!("negative RecordBatch row count {rows_i64}"));
                }
                let rows = usize::try_from(rows_i64)
                    .map_err(|_| "RecordBatch row count overflows usize".to_string())?;
                saw_record_batch = true;
                data_frames.push(ParsedIpcDataFrame {
                    range: frame_range,
                    kind: IpcDataFrameKind::RecordBatch { rows },
                });
            }
            MessageHeader::DictionaryBatch => {
                if schema_range.is_none() {
                    return Err("Arrow IPC stream has DictionaryBatch before Schema".to_string());
                }
                if msg
                    .header_as_dictionary_batch()
                    .and_then(|dict| dict.data())
                    .is_some_and(|batch| batch.compression().is_some())
                {
                    return Err(
                        "compressed Arrow IPC DictionaryBatch frames are not supported".to_string(),
                    );
                }
                data_frames.push(ParsedIpcDataFrame {
                    range: frame_range,
                    kind: IpcDataFrameKind::DictionaryBatch,
                });
            }
            other => {
                return Err(format!(
                    "unsupported Arrow IPC message header type: {other:?}"
                ));
            }
        }
        pos = frame_end;
    }

    let (Some(schema_range), Some(schema_fb_range)) = (schema_range, schema_fb_range) else {
        return Err("Arrow IPC stream missing Schema message".to_string());
    };

    Ok(ParsedIpcStream {
        schema_range,
        schema_fb_range,
        data_frames,
        saw_record_batch,
    })
}

/// 8-byte magic header identifying an [`ArrowSlabRing`] shared-memory header.
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub const ARROW_SLAB_MAGIC: [u8; 8] = *b"VTBSLAB1";

/// Active binary layout version for [`ArrowSlabRing`].
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub const ARROW_SLAB_VERSION: u32 = 1;

#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
mod slab_ring {
    use std::collections::VecDeque;
    use std::io;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use arrow_array::{RecordBatch, RecordBatchReader};
    use arrow_buffer::Buffer;
    use arrow_ipc::reader::{StreamDecoder, StreamReader};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{ArrowError, Schema, SchemaRef};
    use vertebra_core::buffer::{CACHELINE_BYTES, CacheLine, align_up};
    use vertebra_core::shm::{ShmBackingKind, ShmHandle, ShmRegion};
    use vertebra_core::sync::WaitWord;

    use super::{ARROW_SLAB_MAGIC, ARROW_SLAB_VERSION, ArrowShmError, truncate_utf8};
    use crate::arrow_stream::ArrowStreamSource;
    use crate::cancel::{BoxFuture, CancelHandle, TransportError};

    const MIN_SLOT_CAPACITY: usize = 4096;
    const SLOT_STRIDE_ALIGN: usize = 64;
    const INLINE_ERROR_BYTES: usize = 256;
    const MAX_REASSEMBLED_SLAB_FRAME_BYTES: usize = 256 * 1024 * 1024;

    const SLAB_STATE_OPEN: u32 = 0;
    const SLAB_STATE_EOS: u32 = 1;
    const SLAB_STATE_ERROR: u32 = 2;
    const SLAB_STATE_CANCELLED: u32 = 3;

    const SLAB_KIND_SCHEMA: u32 = 0;
    const SLAB_KIND_RECORD_BATCH: u32 = 1;
    const SLAB_KIND_DICTIONARY_BATCH: u32 = 2;
    const SLAB_KIND_FRAME_PART: u32 = 3;
    const SLAB_KIND_FRAME_END: u32 = 4;
    const SLAB_KIND_ERROR: u32 = 5;

    #[repr(C)]
    struct ArrowSlabRingHeader {
        magic: [u8; 8],
        version: u32,
        slot_count: u32,
        slot_capacity: u64,
        slot_stride: u64,
        slots_offset: u64,
        total_rows: AtomicU64,
        total_batches: AtomicU64,
        total_bytes: AtomicU64,
        error_len: AtomicU32,
        _pad0: u32,
        error_msg: [AtomicU8; INLINE_ERROR_BYTES],
        _pad1: [u8; 56],
        write_seq: CacheLine<AtomicU64>,
        read_seq: CacheLine<AtomicU64>,
        state: CacheLine<AtomicU32>,
        wait_read: CacheLine<WaitWord>,
        wait_write: CacheLine<WaitWord>,
        send_waiters: CacheLine<AtomicU32>,
        recv_waiters: CacheLine<AtomicU32>,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Debug)]
    struct ArrowSlabSlotHeader {
        payload_len: u32,
        kind: u32,
        row_count: u64,
    }

    const _: () = {
        assert!(
            core::mem::align_of::<ArrowSlabRingHeader>()
                == core::mem::align_of::<CacheLine<AtomicU64>>()
        );
        assert!(core::mem::size_of::<ArrowSlabRingHeader>().is_multiple_of(CACHELINE_BYTES));
        assert!(std::mem::offset_of!(ArrowSlabRingHeader, slot_stride) == 24);
        assert!(std::mem::offset_of!(ArrowSlabRingHeader, slots_offset) == 32);
        assert!(std::mem::offset_of!(ArrowSlabRingHeader, write_seq) == 384);
        assert!(std::mem::offset_of!(ArrowSlabRingHeader, read_seq) == 384 + CACHELINE_BYTES);
        assert!(std::mem::offset_of!(ArrowSlabRingHeader, state) == 384 + 2 * CACHELINE_BYTES);
        assert!(std::mem::offset_of!(ArrowSlabRingHeader, wait_read) == 384 + 3 * CACHELINE_BYTES);
        assert!(std::mem::offset_of!(ArrowSlabRingHeader, wait_write) == 384 + 4 * CACHELINE_BYTES);
        assert!(
            std::mem::offset_of!(ArrowSlabRingHeader, send_waiters) == 384 + 5 * CACHELINE_BYTES
        );
        assert!(
            std::mem::offset_of!(ArrowSlabRingHeader, recv_waiters) == 384 + 6 * CACHELINE_BYTES
        );
        assert!(
            core::mem::size_of::<ArrowSlabRingHeader>()
                == if CACHELINE_BYTES == 128 { 1280 } else { 832 }
        );
        assert!(core::mem::size_of::<ArrowSlabSlotHeader>() == 16);
        assert!(core::mem::align_of::<ArrowSlabSlotHeader>() == 8);
    };

    /// Fixed-memory configuration for [`ArrowSlabRing`].
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct ArrowSlabRingConfig {
        /// Number of slots in the ring (must be a power of two `>= 2`).
        pub slot_count: u32,
        /// Maximum payload byte capacity per slot (`>= 4096` and 8-byte aligned).
        pub slot_capacity: usize,
        /// Extra `/dev/shm` headroom margin required before spilling to an unlinked file-backed mmap.
        pub headroom_margin: usize,
    }

    impl Default for ArrowSlabRingConfig {
        fn default() -> Self {
            Self {
                slot_count: 8,
                slot_capacity: 1024 * 1024,
                headroom_margin: 8 * 1024 * 1024,
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    struct SlabLayout {
        slot_count: usize,
        mask: usize,
        slot_capacity: usize,
        slot_stride: usize,
        slots_offset: usize,
        total_size: usize,
    }

    fn compute_slab_layout(config: ArrowSlabRingConfig) -> Result<SlabLayout, ArrowShmError> {
        if config.slot_count < 2 || !config.slot_count.is_power_of_two() {
            return Err(format!(
                "ArrowSlabRingConfig::slot_count must be a power of two >= 2, got {}",
                config.slot_count
            ));
        }
        if config.slot_capacity < MIN_SLOT_CAPACITY
            || !config.slot_capacity.is_multiple_of(8)
            || config.slot_capacity > u32::MAX as usize
        {
            return Err(format!(
                "ArrowSlabRingConfig::slot_capacity must be >= {MIN_SLOT_CAPACITY}, 8-byte aligned, and <= u32::MAX, got {}",
                config.slot_capacity
            ));
        }
        let slot_count = config.slot_count as usize;
        let slots_offset = align_up(
            core::mem::size_of::<ArrowSlabRingHeader>(),
            CACHELINE_BYTES.max(SLOT_STRIDE_ALIGN),
        );
        let raw_slot = core::mem::size_of::<ArrowSlabSlotHeader>()
            .checked_add(config.slot_capacity)
            .ok_or_else(|| "ArrowSlabRing slot size overflow".to_string())?;
        let slot_stride = raw_slot
            .div_ceil(SLOT_STRIDE_ALIGN)
            .checked_mul(SLOT_STRIDE_ALIGN)
            .ok_or_else(|| "ArrowSlabRing slot stride overflow".to_string())?;
        let slots_bytes = slot_stride
            .checked_mul(slot_count)
            .ok_or_else(|| "ArrowSlabRing total slots size overflow".to_string())?;
        let total_size = slots_offset
            .checked_add(slots_bytes)
            .ok_or_else(|| "ArrowSlabRing total region size overflow".to_string())?;
        Ok(SlabLayout {
            slot_count,
            mask: slot_count - 1,
            slot_capacity: config.slot_capacity,
            slot_stride,
            slots_offset,
            total_size,
        })
    }

    #[inline]
    fn slab_header(region: &ShmRegion) -> &ArrowSlabRingHeader {
        // SAFETY: Both `ArrowSlabProducer` and `ArrowSlabConsumer::attach` validate alignment and
        // `region.len() >= size_of::<ArrowSlabRingHeader>()` before constructing the handle.
        unsafe { &*region.as_ptr().cast::<ArrowSlabRingHeader>() }
    }

    #[inline]
    fn publish_cursor(cursor: &AtomicU64, next: u64) {
        #[cfg(target_arch = "x86_64")]
        {
            cursor.store(next, Ordering::Release);
            std::sync::atomic::fence(Ordering::SeqCst);
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            cursor.store(next, Ordering::SeqCst);
        }
    }

    #[inline]
    fn publish_terminal_state(hdr: &ArrowSlabRingHeader, terminal: u32) -> bool {
        #[cfg(target_arch = "x86_64")]
        let transitioned = {
            let ok = hdr
                .state
                .0
                .compare_exchange(
                    SLAB_STATE_OPEN,
                    terminal,
                    Ordering::Release,
                    Ordering::Acquire,
                )
                .is_ok();
            std::sync::atomic::fence(Ordering::SeqCst);
            ok
        };
        #[cfg(not(target_arch = "x86_64"))]
        let transitioned = hdr
            .state
            .0
            .compare_exchange(
                SLAB_STATE_OPEN,
                terminal,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok();

        // Always bump both wait words with SeqCst and wake all waiters on terminal transition.
        hdr.wait_read.0.fetch_add_seqcst(1);
        let _ = hdr.wait_read.0.wake_all();
        hdr.wait_write.0.fetch_add_seqcst(1);
        let _ = hdr.wait_write.0.wake_all();
        transitioned
    }

    fn write_inline_error(region: &ShmRegion, message: &str) {
        let hdr = slab_header(region);
        let truncated = truncate_utf8(message, INLINE_ERROR_BYTES);
        for (dst, &b) in hdr.error_msg.iter().zip(truncated.as_bytes()) {
            dst.store(b, Ordering::Relaxed);
        }
        hdr.error_len
            .store(truncated.len() as u32, Ordering::Release);
    }

    fn read_inline_error(region: &ShmRegion) -> String {
        let hdr = slab_header(region);
        let len = (hdr.error_len.load(Ordering::Acquire) as usize).min(INLINE_ERROR_BYTES);
        if len == 0 {
            return "ArrowSlabRing producer failed".to_string();
        }
        let buf: Vec<u8> = hdr.error_msg[..len]
            .iter()
            .map(|byte| byte.load(Ordering::Relaxed))
            .collect();
        String::from_utf8_lossy(&buf).into_owned()
    }

    fn cancel_slab_region(region: &ShmRegion) {
        let hdr = slab_header(region);
        let _ = publish_terminal_state(hdr, SLAB_STATE_CANCELLED);
    }

    struct WaiterCountGuard<'a>(&'a AtomicU32);

    impl Drop for WaiterCountGuard<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Factory for fixed-memory bounded shared-memory Arrow IPC slab rings.
    pub struct ArrowSlabRing;

    impl ArrowSlabRing {
        /// Create a fixed-memory [`ArrowSlabRing`] paired into `(ArrowSlabProducer, ArrowSlabConsumer)`
        /// using [`ShmRegion::create_anonymous_or_spill`].
        pub fn create(
            config: ArrowSlabRingConfig,
        ) -> Result<(ArrowSlabProducer, ArrowSlabConsumer), ArrowShmError> {
            let producer = Self::create_producer(config)?;
            let consumer = ArrowSlabConsumer::attach(Arc::clone(&producer.region))?;
            Ok((producer, consumer))
        }

        /// Create a paired `(ArrowSlabProducer, ArrowSlabConsumer)` using an explicit `has_headroom`
        /// probe result so tests can deterministically verify both SHM and spill paths.
        pub fn create_with_headroom(
            config: ArrowSlabRingConfig,
            has_headroom: bool,
        ) -> Result<(ArrowSlabProducer, ArrowSlabConsumer), ArrowShmError> {
            let producer = Self::create_producer_with_headroom(config, has_headroom)?;
            let consumer = ArrowSlabConsumer::attach(Arc::clone(&producer.region))?;
            Ok((producer, consumer))
        }

        /// Create only the [`ArrowSlabProducer`] side so its backing FD (`region_handle()`) can be
        /// transferred to another OS process over `SCM_RIGHTS` and attached via
        /// [`ArrowSlabConsumer::attach`].
        pub fn create_producer(
            config: ArrowSlabRingConfig,
        ) -> Result<ArrowSlabProducer, ArrowShmError> {
            let layout = compute_slab_layout(config)?;
            let (region, backing_kind) =
                ShmRegion::create_anonymous_or_spill(layout.total_size, config.headroom_margin)
                    .map_err(|e| format!("failed to allocate ArrowSlabRing region: {e}"))?;
            Self::init_producer(region, backing_kind, layout)
        }

        /// Create only the [`ArrowSlabProducer`] side using an explicit `has_headroom` probe value.
        pub fn create_producer_with_headroom(
            config: ArrowSlabRingConfig,
            has_headroom: bool,
        ) -> Result<ArrowSlabProducer, ArrowShmError> {
            let layout = compute_slab_layout(config)?;
            let (region, backing_kind) =
                ShmRegion::create_anonymous_or_spill_with_headroom(layout.total_size, has_headroom)
                    .map_err(|e| format!("failed to allocate ArrowSlabRing region: {e}"))?;
            Self::init_producer(region, backing_kind, layout)
        }

        fn init_producer(
            region: ShmRegion,
            backing_kind: ShmBackingKind,
            layout: SlabLayout,
        ) -> Result<ArrowSlabProducer, ArrowShmError> {
            let base_addr = region.as_ptr() as usize;
            let req_align = core::mem::align_of::<ArrowSlabRingHeader>();
            if !base_addr.is_multiple_of(req_align) || region.len() < layout.total_size {
                return Err(
                    "allocated ShmRegion is misaligned or shorter than ArrowSlabRing layout"
                        .to_string(),
                );
            }
            // SAFETY: `region` is freshly allocated, exclusively owned here, aligned to
            // `ArrowSlabRingHeader`, and at least `layout.total_size >= size_of::<ArrowSlabRingHeader>()` bytes.
            unsafe {
                core::ptr::write_bytes(
                    region.as_ptr(),
                    0,
                    core::mem::size_of::<ArrowSlabRingHeader>(),
                );
                let hdr = &mut *region.as_ptr().cast::<ArrowSlabRingHeader>();
                hdr.magic = ARROW_SLAB_MAGIC;
                hdr.version = ARROW_SLAB_VERSION;
                hdr.slot_count = layout.slot_count as u32;
                hdr.slot_capacity = layout.slot_capacity as u64;
                hdr.slot_stride = layout.slot_stride as u64;
                hdr.slots_offset = layout.slots_offset as u64;
                hdr.total_rows.store(0, Ordering::Relaxed);
                hdr.total_batches.store(0, Ordering::Relaxed);
                hdr.total_bytes.store(0, Ordering::Relaxed);
                hdr.error_len.store(0, Ordering::Relaxed);
                hdr.write_seq.0.store(0, Ordering::Relaxed);
                hdr.read_seq.0.store(0, Ordering::Relaxed);
                hdr.wait_read.0.store(0);
                hdr.wait_write.0.store(0);
                hdr.send_waiters.0.store(0, Ordering::Relaxed);
                hdr.recv_waiters.0.store(0, Ordering::Relaxed);
                hdr.state.0.store(SLAB_STATE_OPEN, Ordering::Release);
            }
            Ok(ArrowSlabProducer {
                region: Arc::new(region),
                backing_kind,
                layout,
                ipc_writer: None,
                schema_written: false,
                finished: false,
            })
        }
    }

    /// Fixed-memory producer writing Arrow IPC schema and `RecordBatch` frames into an
    /// [`ArrowSlabRing`] without ever resizing or copying the backing [`ShmRegion`].
    pub struct ArrowSlabProducer {
        region: Arc<ShmRegion>,
        backing_kind: ShmBackingKind,
        layout: SlabLayout,
        ipc_writer: Option<StreamWriter<Vec<u8>>>,
        schema_written: bool,
        finished: bool,
    }

    impl ArrowSlabProducer {
        /// Return the underlying OS handle (`RawFd` on Unix, `RawHandle` on Windows) for
        /// `SCM_RIGHTS` or handle-duplication handoff.
        #[must_use]
        pub fn region_handle(&self) -> Option<ShmHandle> {
            self.region.handle()
        }

        /// Return the fixed mapped size of the backing [`ShmRegion`] in bytes.
        #[must_use]
        pub fn region_size(&self) -> usize {
            self.region.len()
        }

        /// Return the storage backing kind selected for this ring (`Memfd`, `PosixShm`, `SpillFile`,
        /// or `WindowsSection`).
        #[must_use]
        pub fn backing_kind(&self) -> ShmBackingKind {
            self.backing_kind
        }

        /// Borrow the underlying [`Arc<ShmRegion>`].
        #[must_use]
        pub fn region(&self) -> &Arc<ShmRegion> {
            &self.region
        }

        /// Return `true` when the consumer has cancelled the stream.
        #[must_use]
        pub fn is_cancelled(&self) -> bool {
            slab_header(&self.region).state.0.load(Ordering::Acquire) == SLAB_STATE_CANCELLED
        }

        /// Total rows published into the ring so far.
        #[must_use]
        pub fn total_rows(&self) -> u64 {
            slab_header(&self.region).total_rows.load(Ordering::Acquire)
        }

        /// Total batches published into the ring so far.
        #[must_use]
        pub fn total_batches(&self) -> u64 {
            slab_header(&self.region)
                .total_batches
                .load(Ordering::Acquire)
        }

        /// Total payload bytes published into the ring so far.
        #[must_use]
        pub fn total_bytes(&self) -> u64 {
            slab_header(&self.region)
                .total_bytes
                .load(Ordering::Acquire)
        }

        /// Encode and publish the Arrow `Schema` message into the slab ring.
        pub fn write_schema(&mut self, schema: &Schema) -> Result<(), ArrowShmError> {
            if self.schema_written {
                return Err("ArrowSlabProducer::write_schema already called".to_string());
            }
            if self.is_cancelled() {
                return Err("ArrowSlabRing cancelled by consumer".to_string());
            }
            let mut ipc_writer = StreamWriter::try_new(Vec::new(), schema)
                .map_err(|e| format!("failed to initialize Arrow IPC StreamWriter: {e}"))?;
            let schema_bytes = std::mem::take(ipc_writer.get_mut());
            self.publish_frame(SLAB_KIND_SCHEMA, 0, &schema_bytes)?;
            let mut reuse = schema_bytes;
            reuse.clear();
            *ipc_writer.get_mut() = reuse;
            self.ipc_writer = Some(ipc_writer);
            self.schema_written = true;
            Ok(())
        }

        /// Encode and stream one `RecordBatch` through the bounded slab ring.
        ///
        /// If the encoded IPC frame exceeds `slot_capacity`, it spans consecutive `FramePart`..
        /// `FrameEnd` slots without reallocating or copying the backing [`ShmRegion`].
        pub fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), ArrowShmError> {
            if self.is_cancelled() {
                return Err("ArrowSlabRing cancelled by consumer".to_string());
            }
            if !self.schema_written {
                self.write_schema(batch.schema().as_ref())?;
            }
            let ipc_writer = self
                .ipc_writer
                .as_mut()
                .ok_or_else(|| "ArrowSlabProducer missing initialized StreamWriter".to_string())?;
            ipc_writer.get_mut().clear();
            ipc_writer
                .write(batch)
                .map_err(|e| format!("failed to encode RecordBatch into Arrow IPC: {e}"))?;
            let encoded = std::mem::take(ipc_writer.get_mut());
            let payload_len = encoded.len() as u64;
            let row_count = batch.num_rows() as u64;
            let res = self.publish_frame(SLAB_KIND_RECORD_BATCH, row_count, &encoded);
            let mut reuse = encoded;
            reuse.clear();
            if let Some(writer) = self.ipc_writer.as_mut() {
                *writer.get_mut() = reuse;
            }
            res?;
            let hdr = slab_header(&self.region);
            hdr.total_rows.fetch_add(row_count, Ordering::Relaxed);
            hdr.total_batches.fetch_add(1, Ordering::Relaxed);
            hdr.total_bytes.fetch_add(payload_len, Ordering::Relaxed);
            Ok(())
        }

        fn publish_frame(
            &mut self,
            single_kind: u32,
            row_count: u64,
            payload: &[u8],
        ) -> Result<(), ArrowShmError> {
            if payload.len() <= self.layout.slot_capacity {
                return self.write_single_slot(single_kind, row_count, payload);
            }
            let mut chunks = payload.chunks(self.layout.slot_capacity).peekable();
            while let Some(chunk) = chunks.next() {
                let is_last = chunks.peek().is_none();
                let kind = if is_last {
                    SLAB_KIND_FRAME_END
                } else {
                    SLAB_KIND_FRAME_PART
                };
                let rows = if is_last { row_count } else { 0 };
                self.write_single_slot(kind, rows, chunk)?;
            }
            Ok(())
        }

        fn wait_for_free_slot(&self, write_seq: u64) -> Result<(), ArrowShmError> {
            let hdr = slab_header(&self.region);
            let cap = self.layout.slot_count as u64;
            loop {
                for _ in 0..32 {
                    let state = hdr.state.0.load(Ordering::Acquire);
                    if state == SLAB_STATE_CANCELLED {
                        return Err("ArrowSlabRing cancelled by consumer".to_string());
                    }
                    if state != SLAB_STATE_OPEN {
                        return Err("ArrowSlabRing is no longer open".to_string());
                    }
                    let read_seq = hdr.read_seq.0.load(Ordering::Acquire);
                    if write_seq.wrapping_sub(read_seq) < cap {
                        return Ok(());
                    }
                    std::hint::spin_loop();
                }

                // Exact RT-03 Dekker wait protocol: sample WaitWord (SeqCst), register waiter (SeqCst),
                // re-check both state and cursor (SeqCst) before parking.
                let expected = hdr.wait_read.0.load_seqcst();
                hdr.send_waiters.0.fetch_add(1, Ordering::SeqCst);
                let _guard = WaiterCountGuard(&hdr.send_waiters.0);

                let state = hdr.state.0.load(Ordering::SeqCst);
                if state == SLAB_STATE_CANCELLED {
                    return Err("ArrowSlabRing cancelled by consumer".to_string());
                }
                if state != SLAB_STATE_OPEN {
                    return Err("ArrowSlabRing is no longer open".to_string());
                }
                let read_seq = hdr.read_seq.0.load(Ordering::SeqCst);
                if write_seq.wrapping_sub(read_seq) < cap {
                    return Ok(());
                }

                #[cfg(windows)]
                let _ = hdr
                    .wait_read
                    .0
                    .wait_timeout(expected, Duration::from_millis(5));
                #[cfg(not(windows))]
                let _ = hdr.wait_read.0.wait(expected);
            }
        }

        fn write_single_slot(
            &self,
            kind: u32,
            row_count: u64,
            payload: &[u8],
        ) -> Result<(), ArrowShmError> {
            debug_assert!(payload.len() <= self.layout.slot_capacity);
            let hdr = slab_header(&self.region);
            let write_seq = hdr.write_seq.0.load(Ordering::Relaxed);
            self.wait_for_free_slot(write_seq)?;

            let slot_idx = (write_seq as usize) & self.layout.mask;
            let slot_off = self.layout.slots_offset + slot_idx * self.layout.slot_stride;
            let slot_hdr = ArrowSlabSlotHeader {
                payload_len: payload.len() as u32,
                kind,
                row_count,
            };
            // SAFETY: `wait_for_free_slot` guaranteed `write_seq - read_seq < slot_count`, so slot
            // `slot_idx` is exclusively owned by the producer until `publish_cursor`. `slot_off` is
            // 64-byte aligned and `slot_off + size_of::<ArrowSlabSlotHeader>() + payload.len() <= region.len()`.
            unsafe {
                let slot_ptr = self.region.as_ptr().add(slot_off);
                core::ptr::write(slot_ptr.cast::<ArrowSlabSlotHeader>(), slot_hdr);
                if !payload.is_empty() {
                    core::ptr::copy_nonoverlapping(
                        payload.as_ptr(),
                        slot_ptr.add(core::mem::size_of::<ArrowSlabSlotHeader>()),
                        payload.len(),
                    );
                }
            }

            let next_seq = write_seq.wrapping_add(1);
            publish_cursor(&hdr.write_seq.0, next_seq);
            if hdr.recv_waiters.0.load(Ordering::SeqCst) > 0 {
                hdr.wait_write.0.fetch_add_seqcst(1);
                let _ = hdr.wait_write.0.wake_all();
            }
            Ok(())
        }

        fn try_write_error_slot_nonblocking(&self, message: &str) {
            let bytes = message.as_bytes();
            if bytes.len() > self.layout.slot_capacity {
                return;
            }
            let hdr = slab_header(&self.region);
            let write_seq = hdr.write_seq.0.load(Ordering::Relaxed);
            let read_seq = hdr.read_seq.0.load(Ordering::Acquire);
            if write_seq.wrapping_sub(read_seq) >= self.layout.slot_count as u64 {
                return;
            }
            let slot_idx = (write_seq as usize) & self.layout.mask;
            let slot_off = self.layout.slots_offset + slot_idx * self.layout.slot_stride;
            let slot_hdr = ArrowSlabSlotHeader {
                payload_len: bytes.len() as u32,
                kind: SLAB_KIND_ERROR,
                row_count: 0,
            };
            // SAFETY: Slot `slot_idx` is free (`write_seq - read_seq < slot_count`), aligned, and
            // within `region.len()` because `bytes.len() <= self.layout.slot_capacity`.
            unsafe {
                let slot_ptr = self.region.as_ptr().add(slot_off);
                core::ptr::write(slot_ptr.cast::<ArrowSlabSlotHeader>(), slot_hdr);
                if !bytes.is_empty() {
                    core::ptr::copy_nonoverlapping(
                        bytes.as_ptr(),
                        slot_ptr.add(core::mem::size_of::<ArrowSlabSlotHeader>()),
                        bytes.len(),
                    );
                }
            }
            publish_cursor(&hdr.write_seq.0, write_seq.wrapping_add(1));
        }

        /// Publish clean end-of-stream (`EOS`) and wake any parked consumer.
        pub fn finish(mut self) -> Result<(), ArrowShmError> {
            self.finished = true;
            if self.is_cancelled() {
                return Err("ArrowSlabRing cancelled by consumer".to_string());
            }
            let hdr = slab_header(&self.region);
            let _ = publish_terminal_state(hdr, SLAB_STATE_EOS);
            Ok(())
        }

        /// Publish a terminal producer error and wake any parked consumer immediately without
        /// blocking even if the ring is currently full.
        pub fn fail(mut self, message: &str) {
            self.finished = true;
            write_inline_error(&self.region, message);
            self.try_write_error_slot_nonblocking(message);
            let hdr = slab_header(&self.region);
            let _ = publish_terminal_state(hdr, SLAB_STATE_ERROR);
        }
    }

    impl Drop for ArrowSlabProducer {
        fn drop(&mut self) {
            if !self.finished {
                write_inline_error(&self.region, "ArrowSlabProducer dropped before finish");
                let hdr = slab_header(&self.region);
                let _ = publish_terminal_state(hdr, SLAB_STATE_ERROR);
            }
        }
    }

    struct ConsumerState {
        schema: Option<SchemaRef>,
        decoder: StreamDecoder,
        reassembly: Vec<u8>,
        pending_batches: VecDeque<RecordBatch>,
        pending_error: Option<ArrowShmError>,
        exhausted: bool,
    }

    struct AsyncWaiterState {
        waker: Mutex<Option<Waker>>,
        active: AtomicBool,
        stop: AtomicBool,
    }

    struct ArrowSlabCancelHandle {
        region: Arc<ShmRegion>,
    }

    impl CancelHandle for ArrowSlabCancelHandle {
        fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
            cancel_slab_region(&self.region);
            Box::pin(async { Ok(()) })
        }
    }

    enum NonBlockingStep {
        SchemaReady,
        Batch(RecordBatch),
        Eos,
        Pending(u64),
    }

    /// Fixed-memory consumer decoding Arrow IPC batches from an attached [`ArrowSlabRing`].
    ///
    /// Implements both synchronous [`RecordBatchReader`] and asynchronous [`ArrowStreamSource`].
    pub struct ArrowSlabConsumer {
        region: Arc<ShmRegion>,
        layout: SlabLayout,
        state: Mutex<ConsumerState>,
        async_waiter: Arc<AsyncWaiterState>,
    }

    const _: fn() = || {
        fn assert_send<T: Send>() {}
        assert_send::<ArrowSlabConsumer>();
    };

    impl ArrowSlabConsumer {
        /// Validate header magic, version, power-of-two slot count, alignment, and checked bounds,
        /// then attach to an existing [`ArrowSlabRing`] mapping.
        pub fn attach(region: Arc<ShmRegion>) -> Result<Self, ArrowShmError> {
            let hdr_size = core::mem::size_of::<ArrowSlabRingHeader>();
            let hdr_align = core::mem::align_of::<ArrowSlabRingHeader>();
            if region.len() < hdr_size {
                return Err("ArrowSlabRing region shorter than header".to_string());
            }
            if !(region.as_ptr() as usize).is_multiple_of(hdr_align) {
                return Err("ArrowSlabRing region pointer misaligned for header".to_string());
            }
            // SAFETY: Alignment and minimum byte length were validated immediately above.
            let hdr = unsafe { &*region.as_ptr().cast::<ArrowSlabRingHeader>() };
            if hdr.magic != ARROW_SLAB_MAGIC {
                return Err("invalid ArrowSlabRing header magic (expected VTBSLAB1)".to_string());
            }
            if hdr.version != ARROW_SLAB_VERSION {
                return Err(format!("unsupported ArrowSlabRing version {}", hdr.version));
            }
            if hdr.slot_count < 2 || !hdr.slot_count.is_power_of_two() {
                return Err(format!(
                    "invalid ArrowSlabRing slot_count {}",
                    hdr.slot_count
                ));
            }
            let slot_count = hdr.slot_count as usize;
            let slot_capacity = usize::try_from(hdr.slot_capacity)
                .map_err(|_| "ArrowSlabRing slot_capacity overflows usize".to_string())?;
            if slot_capacity < MIN_SLOT_CAPACITY
                || !slot_capacity.is_multiple_of(8)
                || slot_capacity > u32::MAX as usize
            {
                return Err(format!(
                    "invalid ArrowSlabRing slot_capacity {slot_capacity}"
                ));
            }
            let slot_stride = usize::try_from(hdr.slot_stride)
                .map_err(|_| "ArrowSlabRing slot_stride overflows usize".to_string())?;
            let min_stride = core::mem::size_of::<ArrowSlabSlotHeader>()
                .checked_add(slot_capacity)
                .ok_or_else(|| "ArrowSlabRing slot_stride check overflow".to_string())?;
            if slot_stride < min_stride
                || !slot_stride.is_multiple_of(core::mem::align_of::<ArrowSlabSlotHeader>())
            {
                return Err(format!("invalid ArrowSlabRing slot_stride {slot_stride}"));
            }
            let slots_offset = usize::try_from(hdr.slots_offset)
                .map_err(|_| "ArrowSlabRing slots_offset overflows usize".to_string())?;
            if slots_offset < hdr_size
                || !slots_offset.is_multiple_of(core::mem::align_of::<ArrowSlabSlotHeader>())
            {
                return Err(format!("invalid ArrowSlabRing slots_offset {slots_offset}"));
            }
            let slots_bytes = slot_stride
                .checked_mul(slot_count)
                .ok_or_else(|| "ArrowSlabRing slots_bytes overflow".to_string())?;
            let total_size = slots_offset
                .checked_add(slots_bytes)
                .ok_or_else(|| "ArrowSlabRing total_size overflow".to_string())?;
            if total_size > region.len() {
                return Err(format!(
                    "ArrowSlabRing layout ({total_size} bytes) exceeds region length ({} bytes)",
                    region.len()
                ));
            }
            Ok(Self {
                region,
                layout: SlabLayout {
                    slot_count,
                    mask: slot_count - 1,
                    slot_capacity,
                    slot_stride,
                    slots_offset,
                    total_size,
                },
                state: Mutex::new(ConsumerState {
                    schema: None,
                    decoder: StreamDecoder::new(),
                    reassembly: Vec::new(),
                    pending_batches: VecDeque::new(),
                    pending_error: None,
                    exhausted: false,
                }),
                async_waiter: Arc::new(AsyncWaiterState {
                    waker: Mutex::new(None),
                    active: AtomicBool::new(false),
                    stop: AtomicBool::new(false),
                }),
            })
        }

        /// Return the fixed mapped size of the backing [`ShmRegion`] in bytes.
        #[must_use]
        pub fn region_size(&self) -> usize {
            self.region.len()
        }

        /// Signal out-of-band cancellation and wake any parked producer immediately.
        pub fn cancel(&self) {
            cancel_slab_region(&self.region);
        }

        /// Return `true` when the ring has transitioned to the cancelled state.
        #[must_use]
        pub fn is_cancelled(&self) -> bool {
            slab_header(&self.region).state.0.load(Ordering::Acquire) == SLAB_STATE_CANCELLED
        }

        /// Total rows recorded in the ring header.
        #[must_use]
        pub fn total_rows(&self) -> u64 {
            slab_header(&self.region).total_rows.load(Ordering::Acquire)
        }

        /// Total batches recorded in the ring header.
        #[must_use]
        pub fn total_batches(&self) -> u64 {
            slab_header(&self.region)
                .total_batches
                .load(Ordering::Acquire)
        }

        /// Total payload bytes recorded in the ring header.
        #[must_use]
        pub fn total_bytes(&self) -> u64 {
            slab_header(&self.region)
                .total_bytes
                .load(Ordering::Acquire)
        }

        /// Wait for and return the stream's Arrow [`SchemaRef`], caching it for subsequent reads.
        pub fn schema(&mut self) -> Result<SchemaRef, ArrowShmError> {
            self.ensure_schema_blocking()
        }

        /// Asynchronously wait for and return the stream's Arrow [`SchemaRef`] without blocking
        /// the calling async runtime worker thread, caching it for subsequent reads.
        pub async fn schema_async(&mut self) -> Result<SchemaRef, ArrowShmError> {
            std::future::poll_fn(|cx| {
                let wait_seq = {
                    let mut st = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(ref schema) = st.schema {
                        return Poll::Ready(Ok(Arc::clone(schema)));
                    }
                    match self.try_advance_locked(&mut st, true) {
                        Ok(NonBlockingStep::SchemaReady) => {
                            if let Some(ref schema) = st.schema {
                                return Poll::Ready(Ok(Arc::clone(schema)));
                            }
                            return Poll::Ready(Err(
                                "ArrowSlabRing schema missing after SchemaReady".to_string(),
                            ));
                        }
                        Ok(NonBlockingStep::Batch(batch)) => {
                            let schema = batch.schema();
                            st.schema.get_or_insert_with(|| Arc::clone(&schema));
                            st.pending_batches.push_front(batch);
                            return Poll::Ready(Ok(schema));
                        }
                        Ok(NonBlockingStep::Eos) => {
                            return Poll::Ready(Err(
                                "ArrowSlabRing ended before schema was published".to_string(),
                            ));
                        }
                        Ok(NonBlockingStep::Pending(seq)) => {
                            if let Some(ref schema) = st.schema {
                                return Poll::Ready(Ok(Arc::clone(schema)));
                            }
                            seq
                        }
                        Err(err) => {
                            st.pending_error = Some(err.clone());
                            return Poll::Ready(Err(err));
                        }
                    }
                };

                {
                    let mut guard = self
                        .async_waiter
                        .waker
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *guard = Some(cx.waker().clone());
                }

                let hdr = slab_header(&self.region);
                if hdr.write_seq.0.load(Ordering::SeqCst) != wait_seq
                    || hdr.state.0.load(Ordering::SeqCst) != SLAB_STATE_OPEN
                {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }

                self.spawn_async_waiter(wait_seq);
                Poll::Pending
            })
            .await
        }

        fn try_schema_nonblocking(&self) -> SchemaRef {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref schema) = st.schema {
                return Arc::clone(schema);
            }
            match self.try_advance_locked(&mut st, true) {
                Ok(NonBlockingStep::SchemaReady) => st
                    .schema
                    .as_ref()
                    .map(Arc::clone)
                    .unwrap_or_else(|| Arc::new(Schema::empty())),
                Ok(NonBlockingStep::Batch(batch)) => {
                    let schema = batch.schema();
                    st.schema.get_or_insert_with(|| Arc::clone(&schema));
                    st.pending_batches.push_front(batch);
                    schema
                }
                Ok(NonBlockingStep::Eos | NonBlockingStep::Pending(_)) => st
                    .schema
                    .as_ref()
                    .map(Arc::clone)
                    .unwrap_or_else(|| Arc::new(Schema::empty())),
                Err(err) => {
                    st.pending_error = Some(err);
                    Arc::new(Schema::empty())
                }
            }
        }

        fn ensure_schema_blocking(&self) -> Result<SchemaRef, ArrowShmError> {
            loop {
                let wait_seq = {
                    let mut st = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(ref schema) = st.schema {
                        return Ok(Arc::clone(schema));
                    }
                    match self.try_advance_locked(&mut st, true) {
                        Ok(NonBlockingStep::SchemaReady) => {
                            if let Some(ref schema) = st.schema {
                                return Ok(Arc::clone(schema));
                            }
                            return Err(
                                "ArrowSlabRing schema missing after SchemaReady".to_string()
                            );
                        }
                        Ok(NonBlockingStep::Batch(batch)) => {
                            let schema = batch.schema();
                            st.schema.get_or_insert_with(|| Arc::clone(&schema));
                            st.pending_batches.push_front(batch);
                            return Ok(schema);
                        }
                        Ok(NonBlockingStep::Eos) => {
                            return Err(
                                "ArrowSlabRing ended before schema was published".to_string()
                            );
                        }
                        Ok(NonBlockingStep::Pending(seq)) => {
                            if let Some(ref schema) = st.schema {
                                return Ok(Arc::clone(schema));
                            }
                            seq
                        }
                        Err(err) => {
                            st.pending_error = Some(err.clone());
                            return Err(err);
                        }
                    }
                };
                self.wait_for_data(wait_seq);
            }
        }

        /// Read and decode the next [`RecordBatch`], blocking via futex/ulock when empty, or
        /// returning `Ok(None)` cleanly on end-of-stream.
        pub fn next_batch(&mut self) -> Result<Option<RecordBatch>, ArrowShmError> {
            self.next_batch_blocking()
        }

        fn next_batch_blocking(&self) -> Result<Option<RecordBatch>, ArrowShmError> {
            loop {
                let wait_seq = {
                    let mut st = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    match self.try_advance_locked(&mut st, false)? {
                        NonBlockingStep::SchemaReady => continue,
                        NonBlockingStep::Batch(batch) => return Ok(Some(batch)),
                        NonBlockingStep::Eos => return Ok(None),
                        NonBlockingStep::Pending(seq) => seq,
                    }
                };
                self.wait_for_data(wait_seq);
            }
        }

        fn wait_for_data(&self, read_seq: u64) {
            let hdr = slab_header(&self.region);
            for _ in 0..32 {
                if hdr.write_seq.0.load(Ordering::Acquire) != read_seq
                    || hdr.state.0.load(Ordering::Acquire) != SLAB_STATE_OPEN
                {
                    return;
                }
                std::hint::spin_loop();
            }

            // Exact RT-03 Dekker wait protocol: sample WaitWord (SeqCst), register waiter (SeqCst),
            // re-check both cursor and state (SeqCst) before parking.
            let expected = hdr.wait_write.0.load_seqcst();
            hdr.recv_waiters.0.fetch_add(1, Ordering::SeqCst);
            let _guard = WaiterCountGuard(&hdr.recv_waiters.0);

            if hdr.write_seq.0.load(Ordering::SeqCst) != read_seq
                || hdr.state.0.load(Ordering::SeqCst) != SLAB_STATE_OPEN
            {
                return;
            }

            #[cfg(windows)]
            let _ = hdr
                .wait_write
                .0
                .wait_timeout(expected, Duration::from_millis(5));
            #[cfg(not(windows))]
            let _ = hdr.wait_write.0.wait(expected);
        }

        fn decode_complete_frame(
            st: &mut ConsumerState,
            frame_bytes: Vec<u8>,
            expect_schema: bool,
        ) -> Result<(), ArrowShmError> {
            if expect_schema || st.schema.is_none() {
                let parsed_schema = StreamReader::try_new(io::Cursor::new(&frame_bytes), None)
                    .map_err(|e| format!("failed to parse Arrow IPC schema from slab ring: {e}"))?
                    .schema();
                let mut buf = Buffer::from_vec(frame_bytes);
                while !buf.is_empty() {
                    let before = buf.len();
                    match st.decoder.decode(&mut buf) {
                        Ok(Some(batch)) => st.pending_batches.push_back(batch),
                        Ok(None) => {
                            if buf.len() == before {
                                break;
                            }
                        }
                        Err(e) => {
                            return Err(format!(
                                "failed to feed Arrow IPC schema into StreamDecoder: {e}"
                            ));
                        }
                    }
                }
                st.schema = Some(parsed_schema);
                return Ok(());
            }

            let mut buf = Buffer::from_vec(frame_bytes);
            while !buf.is_empty() {
                let before = buf.len();
                match st.decoder.decode(&mut buf) {
                    Ok(Some(batch)) => st.pending_batches.push_back(batch),
                    Ok(None) => {
                        if buf.len() == before {
                            break;
                        }
                    }
                    Err(e) => {
                        return Err(format!(
                            "failed to decode Arrow IPC RecordBatch from slab ring: {e}"
                        ));
                    }
                }
            }
            Ok(())
        }

        fn try_advance_locked(
            &self,
            st: &mut ConsumerState,
            stop_after_schema: bool,
        ) -> Result<NonBlockingStep, ArrowShmError> {
            loop {
                if let Some(err) = st.pending_error.take() {
                    return Err(err);
                }
                if let Some(batch) = st.pending_batches.pop_front() {
                    return Ok(NonBlockingStep::Batch(batch));
                }
                if st.exhausted {
                    return Ok(NonBlockingStep::Eos);
                }

                let hdr = slab_header(&self.region);
                let ring_state = hdr.state.0.load(Ordering::Acquire);
                if ring_state == SLAB_STATE_CANCELLED {
                    st.exhausted = true;
                    return Err("ArrowSlabRing cancelled".to_string());
                }

                let read_seq = hdr.read_seq.0.load(Ordering::Relaxed);
                let write_seq = hdr.write_seq.0.load(Ordering::Acquire);
                if read_seq == write_seq {
                    match ring_state {
                        SLAB_STATE_OPEN => return Ok(NonBlockingStep::Pending(read_seq)),
                        SLAB_STATE_EOS => {
                            st.exhausted = true;
                            if !st.reassembly.is_empty() {
                                st.reassembly.clear();
                                return Err("ArrowSlabRing ended with incomplete multi-slot frame"
                                    .to_string());
                            }
                            return Ok(NonBlockingStep::Eos);
                        }
                        SLAB_STATE_ERROR => {
                            st.exhausted = true;
                            return Err(read_inline_error(&self.region));
                        }
                        SLAB_STATE_CANCELLED => {
                            st.exhausted = true;
                            return Err("ArrowSlabRing cancelled".to_string());
                        }
                        other => {
                            st.exhausted = true;
                            return Err(format!("corrupted ArrowSlabRing state {other}"));
                        }
                    }
                }

                let slot_idx = (read_seq as usize) & self.layout.mask;
                let slot_off = self.layout.slots_offset + slot_idx * self.layout.slot_stride;
                // SAFETY: `write_seq` was loaded with `Acquire` (`read_seq != write_seq`), so the
                // producer's writes to `slot_idx` happen-before this read. `slot_off` is aligned
                // and `slot_off + size_of::<ArrowSlabSlotHeader>() <= layout.total_size <= region.len()`.
                let slot_hdr = unsafe {
                    core::ptr::read(
                        self.region
                            .as_ptr()
                            .add(slot_off)
                            .cast::<ArrowSlabSlotHeader>(),
                    )
                };
                let payload_len = slot_hdr.payload_len as usize;
                if payload_len > self.layout.slot_capacity {
                    st.exhausted = true;
                    return Err(format!(
                        "corrupted ArrowSlabRing slot payload_len {payload_len} exceeds slot_capacity {}",
                        self.layout.slot_capacity
                    ));
                }
                if slot_hdr.kind > SLAB_KIND_ERROR {
                    st.exhausted = true;
                    return Err(format!(
                        "corrupted ArrowSlabRing slot kind {}",
                        slot_hdr.kind
                    ));
                }

                // SAFETY: `payload_len <= self.layout.slot_capacity`, so the payload range stays
                // strictly within `[slot_off + 16 .. slot_off + slot_stride] <= region.len()`.
                let payload_bytes = unsafe {
                    let payload_ptr = self
                        .region
                        .as_ptr()
                        .add(slot_off + core::mem::size_of::<ArrowSlabSlotHeader>());
                    core::slice::from_raw_parts(payload_ptr, payload_len)
                };

                let mut owned_frame: Option<(u32, Vec<u8>)> = None;
                match slot_hdr.kind {
                    SLAB_KIND_FRAME_PART => {
                        let new_len = st.reassembly.len().checked_add(payload_len);
                        if new_len.is_none_or(|len| len > MAX_REASSEMBLED_SLAB_FRAME_BYTES) {
                            st.exhausted = true;
                            st.reassembly.clear();
                            return Err(format!(
                                "corrupted ArrowSlabRing multi-slot frame exceeds ceiling ({MAX_REASSEMBLED_SLAB_FRAME_BYTES} bytes)"
                            ));
                        }
                        st.reassembly.extend_from_slice(payload_bytes);
                    }
                    SLAB_KIND_FRAME_END => {
                        if st.reassembly.is_empty() {
                            st.exhausted = true;
                            st.reassembly.clear();
                            return Err(
                                "corrupted ArrowSlabRing received FRAME_END without preceding FRAME_PART"
                                    .to_string(),
                            );
                        }
                        let new_len = st.reassembly.len().checked_add(payload_len);
                        if new_len.is_none_or(|len| len > MAX_REASSEMBLED_SLAB_FRAME_BYTES) {
                            st.exhausted = true;
                            st.reassembly.clear();
                            return Err(format!(
                                "corrupted ArrowSlabRing multi-slot frame exceeds ceiling ({MAX_REASSEMBLED_SLAB_FRAME_BYTES} bytes)"
                            ));
                        }
                        st.reassembly.extend_from_slice(payload_bytes);
                        let frame = std::mem::take(&mut st.reassembly);
                        owned_frame = Some((SLAB_KIND_FRAME_END, frame));
                    }
                    SLAB_KIND_ERROR => {
                        st.reassembly.clear();
                        owned_frame = Some((SLAB_KIND_ERROR, payload_bytes.to_vec()));
                    }
                    kind => {
                        if !st.reassembly.is_empty() {
                            st.exhausted = true;
                            st.reassembly.clear();
                            return Err(format!(
                                "corrupted ArrowSlabRing received non-continuation slot kind {kind} mid-reassembly"
                            ));
                        }
                        owned_frame = Some((kind, payload_bytes.to_vec()));
                    }
                }

                // Release the slot immediately after copying out its payload so multi-slot frames
                // larger than the entire ring stream without deadlock.
                let next_read = read_seq.wrapping_add(1);
                publish_cursor(&hdr.read_seq.0, next_read);
                if hdr.send_waiters.0.load(Ordering::SeqCst) > 0 {
                    hdr.wait_read.0.fetch_add_seqcst(1);
                    let _ = hdr.wait_read.0.wake_all();
                }

                if let Some((kind, frame)) = owned_frame {
                    match kind {
                        SLAB_KIND_SCHEMA => {
                            Self::decode_complete_frame(st, frame, true)?;
                            if stop_after_schema && st.schema.is_some() {
                                return Ok(NonBlockingStep::SchemaReady);
                            }
                        }
                        SLAB_KIND_RECORD_BATCH | SLAB_KIND_DICTIONARY_BATCH => {
                            Self::decode_complete_frame(st, frame, false)?;
                        }
                        SLAB_KIND_FRAME_END => {
                            let expect_schema = st.schema.is_none();
                            Self::decode_complete_frame(st, frame, expect_schema)?;
                            if stop_after_schema && st.schema.is_some() {
                                return Ok(NonBlockingStep::SchemaReady);
                            }
                        }
                        SLAB_KIND_ERROR => {
                            st.exhausted = true;
                            let msg = String::from_utf8_lossy(&frame).into_owned();
                            return Err(if msg.is_empty() {
                                read_inline_error(&self.region)
                            } else {
                                msg
                            });
                        }
                        _ => unreachable!("slot_hdr.kind validated <= SLAB_KIND_ERROR above"),
                    }
                }
            }
        }

        fn spawn_async_waiter(&self, wait_seq: u64) {
            if self
                .async_waiter
                .active
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return;
            }
            let region = Arc::clone(&self.region);
            let waiter = Arc::clone(&self.async_waiter);
            crate::runtime::runtime_handle().spawn_blocking(move || {
                let hdr = slab_header(&region);
                loop {
                    if waiter.stop.load(Ordering::Acquire)
                        || hdr.write_seq.0.load(Ordering::Acquire) != wait_seq
                        || hdr.state.0.load(Ordering::Acquire) != SLAB_STATE_OPEN
                    {
                        break;
                    }
                    let expected = hdr.wait_write.0.load_seqcst();
                    hdr.recv_waiters.0.fetch_add(1, Ordering::SeqCst);
                    let _guard = WaiterCountGuard(&hdr.recv_waiters.0);
                    if waiter.stop.load(Ordering::Acquire)
                        || hdr.write_seq.0.load(Ordering::SeqCst) != wait_seq
                        || hdr.state.0.load(Ordering::SeqCst) != SLAB_STATE_OPEN
                    {
                        break;
                    }
                    let _ = hdr
                        .wait_write
                        .0
                        .wait_timeout(expected, Duration::from_millis(25));
                }
                waiter.active.store(false, Ordering::Release);
                if let Some(waker) = waiter
                    .waker
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                {
                    waker.wake();
                }
            });
        }
    }

    impl Drop for ArrowSlabConsumer {
        fn drop(&mut self) {
            self.async_waiter.stop.store(true, Ordering::Release);
            cancel_slab_region(&self.region);
        }
    }

    impl Iterator for ArrowSlabConsumer {
        type Item = Result<RecordBatch, ArrowError>;

        fn next(&mut self) -> Option<Self::Item> {
            match self.next_batch_blocking() {
                Ok(Some(batch)) => Some(Ok(batch)),
                Ok(None) => None,
                Err(msg) => {
                    if self.is_cancelled() {
                        Some(Err(ArrowError::ExternalError(Box::new(
                            TransportError::Cancelled,
                        ))))
                    } else {
                        Some(Err(ArrowError::ExternalError(Box::new(io::Error::other(
                            msg,
                        )))))
                    }
                }
            }
        }
    }

    impl RecordBatchReader for ArrowSlabConsumer {
        fn schema(&self) -> SchemaRef {
            self.ensure_schema_blocking()
                .unwrap_or_else(|_| Arc::new(Schema::empty()))
        }
    }

    impl ArrowStreamSource for ArrowSlabConsumer {
        fn schema(&self) -> SchemaRef {
            self.try_schema_nonblocking()
        }

        fn poll_next_batch(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
            let this = self.get_mut();
            let wait_seq = {
                let mut st = this
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match this.try_advance_locked(&mut st, false) {
                    Ok(NonBlockingStep::SchemaReady) => {
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    Ok(NonBlockingStep::Batch(batch)) => return Poll::Ready(Some(Ok(batch))),
                    Ok(NonBlockingStep::Eos) => return Poll::Ready(None),
                    Ok(NonBlockingStep::Pending(seq)) => seq,
                    Err(msg) => {
                        let err = if this.is_cancelled() {
                            TransportError::Cancelled
                        } else {
                            TransportError::Io(io::Error::other(msg))
                        };
                        return Poll::Ready(Some(Err(err)));
                    }
                }
            };

            {
                let mut guard = this
                    .async_waiter
                    .waker
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *guard = Some(cx.waker().clone());
            }

            // Re-check after registering waker so concurrent publication never loses a wakeup.
            let hdr = slab_header(&this.region);
            if hdr.write_seq.0.load(Ordering::SeqCst) != wait_seq
                || hdr.state.0.load(Ordering::SeqCst) != SLAB_STATE_OPEN
            {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }

            this.spawn_async_waiter(wait_seq);
            Poll::Pending
        }

        fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
            Some(Arc::new(ArrowSlabCancelHandle {
                region: Arc::clone(&self.region),
            }))
        }
    }
}

#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub use slab_ring::{ArrowSlabConsumer, ArrowSlabProducer, ArrowSlabRing, ArrowSlabRingConfig};

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn invalid_named_allocation_fails_without_registry_entry() {
        for name in ["/bad/nested/seg", "/"] {
            let result = write_shm_arrow_frame(name, b"payload");
            if result.is_ok() {
                release_shm_arrow_frame(name);
            }
            let error = result.expect_err("invalid names must not allocate anonymous SHM");
            assert!(error.contains(name), "missing segment name: {error}");
            assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(name));
        }
    }

    #[test]
    fn u64_max_byte_len_header_returns_error_without_overflow() {
        let page = os_page_size().unwrap();
        let name = format!("/vtb-arrow-overflow-{}", std::process::id());
        let mut region = ShmRegion::create_in_process(page).unwrap();
        let corrupt = ShmArrowFrameHeader {
            magic: *SHM_ARROW_MAGIC,
            byte_len: u64::MAX,
        };
        // SAFETY: `region` is exclusively owned in this unit test before wrapping in `Arc`.
        unsafe {
            region.as_mut_slice()[0..ShmArrowFrameHeader::SIZE]
                .copy_from_slice(&corrupt.to_bytes());
        }
        ACTIVE_ARROW_SHM_REGIONS.insert(name.clone(), Arc::new(region));

        assert!(open_shm_arrow_region(&name).is_err());
        assert!(read_shm_arrow_frame_with(&name, |s| s.len()).is_err());
        assert!(release_shm_arrow_frame(&name));

        #[cfg(unix)]
        if let Ok(mut named) = ShmRegion::create_named(&name, page) {
            // SAFETY: `named` is exclusively owned in this unit test.
            unsafe {
                named.as_mut_slice()[0..ShmArrowFrameHeader::SIZE]
                    .copy_from_slice(&corrupt.to_bytes());
            }
            assert!(open_shm_arrow_region(&name).is_err());
            assert!(read_shm_arrow_frame_with(&name, |s| s.len()).is_err());
            drop(named);
        }
    }

    #[test]
    fn shm_arrow_stream_writer_resize_and_finish_unregistered() {
        let shm_name = format!("vtb-arw-rsz-{:x}", std::process::id());
        let _ = release_shm_arrow_frame(&shm_name);

        let schema = vec![0x33u8; 45];
        let mut writer =
            ShmArrowStreamWriter::create(&shm_name, 4096, &schema).expect("create writer");
        let batch = vec![0x44u8; 5000];
        writer.append_ipc_frame(&batch, 10).expect("batch 1");
        writer.append_ipc_frame(&batch, 10).expect("batch 2 resize");

        let (norm, byte_len, region) = writer.finish_unregistered().expect("finish unregistered");
        assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm));
        // SAFETY: `region` is exclusively owned after `finish_unregistered` and remains immutable while `slice` is borrowed.
        let slice = unsafe { region.as_slice() };
        let hdr = ShmArrowFrameHeader::from_slice(&slice[0..16]).expect("header");
        assert_eq!(hdr.byte_len as usize, byte_len);
        assert_eq!(
            &slice[16 + byte_len - ARROW_IPC_EOS_MARKER.len()..16 + byte_len],
            &ARROW_IPC_EOS_MARKER
        );
        drop(region);

        let mut writer2 =
            ShmArrowStreamWriter::create(&shm_name, 4096, &schema).expect("recreate after drop");
        writer2.append_ipc_frame(&batch, 5).expect("batch");
        let (norm2, _, _region2) = writer2.finish().expect("finish");
        assert!(release_shm_arrow_frame(&norm2));
    }

    #[test]
    fn is_shm_permission_error_classifies_sandbox_and_permission_failures() {
        assert!(is_shm_permission_error(
            "failed to create Arrow ShmRegion `/vtb-a`: system call failed: Operation not permitted (os error 1)"
        ));
        assert!(is_shm_permission_error("Permission denied (os error 13)"));
        assert!(is_shm_permission_error(
            "Read-only file system (os error 30)"
        ));
        assert!(is_shm_permission_error(
            "Function not implemented (os error 38)"
        ));
        assert!(is_shm_permission_error("Access is denied. (os error 5)"));
        assert!(!is_shm_permission_error("invalid Arrow ShmRegion name `/`"));
        assert!(!is_shm_permission_error(
            "No space left on device (os error 28)"
        ));
        #[cfg(unix)]
        {
            assert!(!is_shm_permission_error("Input/output error (os error 5)"));
            assert!(!is_shm_permission_error("failed (os error 5)"));
            assert!(is_shm_permission_error("failed (os error 1)"));
            assert!(is_shm_permission_error("failed (os error 13)"));
        }
        #[cfg(target_os = "macos")]
        {
            assert!(!is_shm_permission_error("failed (os error 38)"));
            assert!(is_shm_permission_error("failed (os error 78)"));
        }
        #[cfg(windows)]
        {
            assert!(is_shm_permission_error("failed (os error 5)"));
            assert!(!is_shm_permission_error("failed (os error 1)"));
            assert!(!is_shm_permission_error("failed (os error 13)"));
            assert!(!is_shm_permission_error("failed (os error 30)"));
            assert!(!is_shm_permission_error("failed (os error 38)"));
        }
    }

    #[test]
    fn allocate_shm_region_with_falls_back_to_in_process_on_eperm_and_rejects_invalid_names() {
        let page = os_page_size().expect("page size");
        let mut region = allocate_shm_region_with("/vtb-eperm-test", page, true, |_, _| {
            Err(ShmError::Sys(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "simulated EPERM",
            )))
        })
        .expect("EPERM must fall back to in-process ShmRegion");
        assert_eq!(region.len(), page);
        #[cfg(unix)]
        assert!(region.handle().is_none());
        // SAFETY: `region` is exclusively owned by this test.
        unsafe {
            region.as_mut_slice()[..8].copy_from_slice(SHM_ARROW_MAGIC);
            assert_eq!(&region.as_slice()[..8], SHM_ARROW_MAGIC);
        }

        let named_err = allocate_shm_region_with("/vtb-eperm-named", page, false, |_, _| {
            Err(ShmError::Sys(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "original-os-eperm",
            )))
        })
        .expect_err("named-only callers must not fall back to in-process ShmRegion");
        assert!(
            named_err.contains("original-os-eperm"),
            "expected original OS error, got: {named_err}"
        );

        #[cfg(unix)]
        {
            let eio_err = allocate_shm_region_with("/vtb-eio-test", page, true, |_, _| {
                Err(ShmError::Sys(std::io::Error::from_raw_os_error(5)))
            })
            .expect_err("Unix EIO (errno 5) must not fall back to in-process ShmRegion");
            assert!(
                eio_err.contains("os error 5"),
                "unexpected error: {eio_err}"
            );
        }

        let invalid = allocate_shm_region_with("/bad/nested", page, true, |_, _| {
            unreachable!("invalid names must fail before allocation")
        })
        .expect_err("invalid name must still fail");
        assert!(invalid.contains("/bad/nested"));
    }

    #[test]
    fn next_shm_name_stays_within_macos_30_byte_budget_including_leading_slash() {
        let long_prefix = format!("/{}", "a".repeat(40));
        let prefixes = [
            "/vtb-sqli",
            "vtb-12345678",
            "/vtb_sqlite",
            long_prefix.as_str(),
            "",
            "/",
        ];
        for prefix in prefixes {
            for pid in [1u32, 0x12345, u32::MAX] {
                for seq in [1u64, 0x10000, u64::MAX] {
                    let name = format_shm_name(prefix, '-', pid, seq, 0xdead_beef);
                    assert!(
                        name.starts_with('/'),
                        "expected leading slash for prefix={prefix:?}, got {name:?}"
                    );
                    assert_eq!(normalize_shm_name(&name), name);
                    assert!(
                        name.len() <= MAX_SHM_NAME_LEN,
                        "SHM name `{name}` ({} bytes) exceeds 30-byte macOS limit for prefix={prefix:?}, pid={pid:#x}, seq={seq:#x}",
                        name.len()
                    );
                    assert!(
                        !name[1..].contains('/') && !name.contains('\0'),
                        "invalid interior separator or NUL in {name:?}"
                    );
                }
            }
        }

        let live_sqli = next_shm_name("/vtb-sqli", '-');
        assert!(live_sqli.starts_with("/vtb-sqli-"));
        assert!(normalize_shm_name(&live_sqli).len() <= MAX_SHM_NAME_LEN);

        let live_no_slash = next_shm_name("vtb-12345678", '-');
        assert!(live_no_slash.starts_with('/'));
        assert!(normalize_shm_name(&live_no_slash).len() <= MAX_SHM_NAME_LEN);
    }

    #[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
    #[test]
    fn threshold_writer_keeps_large_stream_inline_when_limits_are_max() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "payload",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let value = "x".repeat(80 * 1024);
        let array = Arc::new(arrow_array::StringArray::from(vec![value.as_str()]));
        let batch = arrow_array::RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap();
        let mut writer = ThresholdArrowBatchWriter::create_with_max_inline_bytes(
            "/vtb-inline-max",
            64 * 1024,
            &schema,
            usize::MAX,
            usize::MAX,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        match writer.finish().unwrap() {
            ArrowIpcDelivery::Inline {
                ipc_bytes,
                row_count,
                ..
            } => {
                assert_eq!(row_count, 1);
                assert!(ipc_bytes.len() > MAX_INLINE_ARROW_IPC_BYTES);
            }
            ArrowIpcDelivery::Shm { .. } => panic!("expected Inline delivery when limits are MAX"),
        }
    }
}
