use super::{
    InProcessRequest, MAX_CUSTOM_METHOD_LEN, METHOD_TAG_CUSTOM, PEER_ADDR_V4_LEN, PEER_ADDR_V6_LEN,
    TransportError, TransportNode, decode_peer_addr, fast_utf8_str,
};
use crate::channel::{MpmcSlotView, SlotView};
use std::sync::Arc;

#[cfg(windows)]
struct WindowsOverflowUnlinkGuard(String);

#[cfg(windows)]
impl Drop for WindowsOverflowUnlinkGuard {
    fn drop(&mut self) {
        let _ = crate::shm::shm_unlink_named(&self.0);
    }
}

#[cfg(any(unix, windows))]
struct OpenedOverflowRegion {
    region: crate::shm::ShmRegion,
    #[cfg(windows)]
    _unlink_guard: WindowsOverflowUnlinkGuard,
}

enum ShmSlotHolder {
    Mpmc(MpmcSlotView),
    Spsc(SlotView),
    #[cfg(any(unix, windows))]
    Overflow {
        overflow: OpenedOverflowRegion,
        len: usize,
    },
}

impl ShmSlotHolder {
    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Mpmc(view) => view.as_slice(),
            Self::Spsc(view) => view.as_slice(),
            #[cfg(any(unix, windows))]
            Self::Overflow { overflow, len } => {
                // SAFETY: this process owns the one-shot overflow mapping with no concurrent writers.
                let slice = unsafe { overflow.region.as_slice() };
                slice.get(..*len).unwrap_or(slice)
            }
        }
    }
}

enum SnapshotBacking {
    Slab {
        slab: Vec<u8>,
        nodes: Vec<TransportNode>,
        #[cfg(feature = "compression")]
        decompressed_slab: Option<Vec<u8>>,
    },
    InProcess {
        requests: Vec<InProcessRequest>,
    },
    InProcessSingle(Box<InProcessRequest>),
    ShmSlot {
        slot: ShmSlotHolder,
        node_count: usize,
        slab_start: usize,
        slab_len: usize,
    },
}

/// Immutable batch snapshot for zero-object request proxies.
///
/// Created by `poll_batch()` and shared via `Arc` across all
/// `Request` instances in a batch. Fields are read lazily from either a
/// contiguous slab, zero-copy [`InProcessRequest`] `Bytes` slices, or an
/// active shared-memory ring slot view.
///
/// Dropping a shared-memory snapshot releases its ring slot.
pub struct BatchSnapshot {
    backing: SnapshotBacking,
    /// Protocol flags for this batch (carries compression codec info).
    flags: u32,
}

impl std::fmt::Debug for BatchSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.backing {
            SnapshotBacking::Slab { slab, nodes, .. } => f
                .debug_struct("BatchSnapshot")
                .field("kind", &"slab")
                .field("slab_len", &slab.len())
                .field("nodes_len", &nodes.len())
                .field("flags", &self.flags)
                .finish(),
            SnapshotBacking::InProcess { requests } => f
                .debug_struct("BatchSnapshot")
                .field("kind", &"inprocess")
                .field("nodes_len", &requests.len())
                .field("flags", &self.flags)
                .finish(),
            SnapshotBacking::InProcessSingle(_) => f
                .debug_struct("BatchSnapshot")
                .field("kind", &"inprocess_single")
                .field("nodes_len", &1usize)
                .field("flags", &self.flags)
                .finish(),
            SnapshotBacking::ShmSlot {
                node_count,
                slab_len,
                ..
            } => f
                .debug_struct("BatchSnapshot")
                .field("kind", &"shm_slot")
                .field("slab_len", slab_len)
                .field("nodes_len", node_count)
                .field("flags", &self.flags)
                .finish(),
        }
    }
}

impl BatchSnapshot {
    /// Create a new snapshot from slab data and transport nodes.
    pub fn new(slab: Vec<u8>, nodes: Vec<TransportNode>) -> Self {
        Self::new_with_flags(slab, nodes, 0)
    }

    /// Create a new snapshot with protocol flags.
    pub fn new_with_flags(slab: Vec<u8>, nodes: Vec<TransportNode>, flags: u32) -> Self {
        #[cfg(feature = "compression")]
        let decompressed_slab = Self::try_decompress_slab_opt(&slab, flags);
        Self {
            backing: SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
            },
            flags,
        }
    }

    #[cfg(feature = "compression")]
    fn try_decompress_slab_opt(raw_slab: &[u8], flags: u32) -> Option<Vec<u8>> {
        if flags & crate::protocol::flags::COMPRESSED != 0 {
            let codec = crate::protocol::codec::CompressionCodec::from_flags(flags);
            crate::protocol::codec::decompress(raw_slab, codec).ok()
        } else {
            None
        }
    }

    /// Create a zero-copy snapshot directly from in-process `Bytes`-backed requests.
    pub fn from_inprocess(requests: Vec<InProcessRequest>) -> Self {
        Self {
            backing: SnapshotBacking::InProcess { requests },
            flags: 0,
        }
    }

    /// Create a zero-copy single-request snapshot without allocating a `Vec`.
    pub fn from_inprocess_single(request: InProcessRequest) -> Self {
        Self {
            backing: SnapshotBacking::InProcessSingle(Box::new(request)),
            flags: 0,
        }
    }

    /// Create a zero-copy snapshot backed directly by an [`MpmcSlotView`].
    pub fn from_mpmc_slot(view: MpmcSlotView) -> Result<Arc<Self>, TransportError> {
        Self::from_shm_slot_holder_with_depth(ShmSlotHolder::Mpmc(view), 0)
    }

    /// Create a zero-copy snapshot backed directly by an SPSC [`SlotView`].
    pub fn from_spsc_slot(view: SlotView) -> Result<Arc<Self>, TransportError> {
        Self::from_shm_slot_holder_with_depth(ShmSlotHolder::Spsc(view), 0)
    }

    fn parse_overflow_header(
        raw: &[u8],
        depth: u8,
    ) -> Result<Option<(usize, String)>, TransportError> {
        let flags = crate::util::read_u32_le(raw, 0)
            .ok_or(TransportError::CorruptSegment("overflow header too short"))?;
        if flags != REQUEST_OVERFLOW_MAGIC {
            return Ok(None);
        }
        if depth >= 1 {
            return Err(TransportError::CorruptSegment(
                "nested SHM overflow envelope",
            ));
        }
        #[cfg(any(unix, windows))]
        {
            let total_len_u64 = crate::util::read_u64_le(raw, 4)
                .ok_or(TransportError::CorruptSegment("overflow header too short"))?;
            let total_len = usize::try_from(total_len_u64)
                .map_err(|_| TransportError::CorruptSegment("overflow length overflow"))?;
            let name_len = crate::util::read_u32_le(raw, 12)
                .ok_or(TransportError::CorruptSegment("overflow header too short"))?
                as usize;
            let expected_len =
                16usize
                    .checked_add(name_len)
                    .ok_or(TransportError::CorruptSegment(
                        "overflow header offset overflow",
                    ))?;
            let max_name_len = if cfg!(windows) { 512 } else { 128 };
            if !(5..=max_name_len).contains(&name_len) || raw.len() != expected_len {
                return Err(TransportError::CorruptSegment("invalid overflow envelope"));
            }
            let name = std::str::from_utf8(&raw[16..expected_len])
                .map_err(|_| TransportError::CorruptSegment("invalid overflow region name"))?
                .to_owned();
            if !(name.starts_with("/vtb-")
                || name.starts_with("/tmp/vtb-")
                || crate::shm::is_windows_temp_vtb_path(&name))
            {
                return Err(TransportError::CorruptSegment("invalid overflow envelope"));
            }
            Ok(Some((total_len, name)))
        }
        #[cfg(not(any(unix, windows)))]
        {
            Err(TransportError::CorruptSegment(
                "overflow envelope unsupported",
            ))
        }
    }

    #[cfg(any(unix, windows))]
    fn open_overflow_region(
        name: &str,
        total_len: usize,
    ) -> Result<OpenedOverflowRegion, TransportError> {
        #[cfg(windows)]
        let unlink_guard = WindowsOverflowUnlinkGuard(name.to_owned());
        let region_res = crate::shm::ShmRegion::open_named(name, total_len);
        #[cfg(unix)]
        let _ = crate::shm::shm_unlink_named(name);
        let region = region_res.map_err(|err| match err {
            crate::shm::ShmError::InvalidSize => {
                TransportError::CorruptSegment("overflow region truncated")
            }
            _ => TransportError::CorruptSegment("failed to open overflow region"),
        })?;
        if total_len > region.len() {
            return Err(TransportError::CorruptSegment("overflow region truncated"));
        }
        Ok(OpenedOverflowRegion {
            region,
            #[cfg(windows)]
            _unlink_guard: unlink_guard,
        })
    }

    fn decompress_slab(raw_slab: &[u8], flags: u32) -> Result<Vec<u8>, TransportError> {
        #[cfg(feature = "compression")]
        {
            let codec = crate::protocol::codec::CompressionCodec::from_flags(flags);
            crate::protocol::codec::decompress(raw_slab, codec)
                .map_err(|_| TransportError::CorruptSegment("corrupt compressed slab"))
        }
        #[cfg(not(feature = "compression"))]
        {
            let _ = (raw_slab, flags);
            Err(TransportError::CorruptSegment(
                "compressed slab unsupported",
            ))
        }
    }

    fn from_shm_slot_holder_with_depth(
        slot: ShmSlotHolder,
        depth: u8,
    ) -> Result<Arc<Self>, TransportError> {
        let data = slot.as_slice();
        if data.len() < BATCH_HEADER_SIZE {
            return Err(TransportError::DeserializeFailed("too short"));
        }

        if let Some((total_len, name)) = Self::parse_overflow_header(data, depth)? {
            #[cfg(any(unix, windows))]
            {
                drop(slot);
                let overflow = Self::open_overflow_region(&name, total_len)?;
                return Self::from_shm_slot_holder_with_depth(
                    ShmSlotHolder::Overflow {
                        overflow,
                        len: total_len,
                    },
                    depth + 1,
                );
            }
            #[cfg(not(any(unix, windows)))]
            {
                let _ = (total_len, name);
                return Err(TransportError::CorruptSegment(
                    "overflow envelope unsupported",
                ));
            }
        }

        let flags = crate::util::read_u32_le(data, 0)
            .ok_or(TransportError::DeserializeFailed("batch header too short"))?;
        let node_count = crate::util::read_u32_le(data, 4)
            .ok_or(TransportError::DeserializeFailed("batch header too short"))?
            as usize;
        let slab_len = crate::util::read_u32_le(data, 8)
            .ok_or(TransportError::DeserializeFailed("batch header too short"))?
            as usize;

        let node_size = core::mem::size_of::<TransportNode>();
        let node_bytes = node_count
            .checked_mul(node_size)
            .ok_or(TransportError::DeserializeFailed("node_count overflow"))?;
        let slab_start = BATCH_HEADER_SIZE
            .checked_add(node_bytes)
            .ok_or(TransportError::DeserializeFailed("length overflow"))?;
        let expected = slab_start
            .checked_add(slab_len)
            .ok_or(TransportError::DeserializeFailed("length overflow"))?;
        if expected > data.len() {
            return Err(TransportError::DeserializeFailed("truncated"));
        }

        let nodes_ptr = data[BATCH_HEADER_SIZE..].as_ptr();
        if !(nodes_ptr as usize).is_multiple_of(core::mem::align_of::<TransportNode>()) {
            return Self::deserialize_from_with_depth(data, depth);
        }

        // SAFETY: alignment and bounds (`BATCH_HEADER_SIZE + node_bytes <= data.len()`) were
        // verified above, and `TransportNode` is `#[repr(C)]` with primitive integer fields only.
        let nodes =
            unsafe { core::slice::from_raw_parts(nodes_ptr.cast::<TransportNode>(), node_count) };

        if flags & crate::protocol::flags::COMPRESSED != 0 {
            let raw_slab = &data[slab_start..expected];
            let slab = Self::decompress_slab(raw_slab, flags)?;
            Self::validate_nodes(nodes, slab.len())?;
            return Ok(Arc::new(Self {
                backing: SnapshotBacking::Slab {
                    slab,
                    nodes: nodes.to_vec(),
                    #[cfg(feature = "compression")]
                    decompressed_slab: None,
                },
                flags,
            }));
        }

        Self::validate_nodes(nodes, slab_len)?;

        Ok(Arc::new(Self {
            backing: SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            },
            flags,
        }))
    }

    pub(super) fn validate_nodes(
        nodes: &[TransportNode],
        slab_len: usize,
    ) -> Result<(), TransportError> {
        for node in nodes {
            let path_offset = node.path_offset as usize;
            let path_len = node.path_len as usize;
            let path_end = path_offset
                .checked_add(path_len)
                .ok_or(TransportError::CorruptSegment("path offset overflow"))?;
            if path_end > slab_len {
                return Err(TransportError::CorruptSegment("path out of bounds"));
            }

            let query_offset = node.query_offset as usize;
            let query_len = node.query_len as usize;
            let query_end = query_offset
                .checked_add(query_len)
                .ok_or(TransportError::CorruptSegment("query offset overflow"))?;
            if query_end > slab_len {
                return Err(TransportError::CorruptSegment("query out of bounds"));
            }

            let headers_offset = node.headers_offset as usize;
            let headers_len = node.headers_len as usize;
            let headers_end = headers_offset
                .checked_add(headers_len)
                .ok_or(TransportError::CorruptSegment("headers offset overflow"))?;
            if headers_end > slab_len {
                return Err(TransportError::CorruptSegment("headers out of bounds"));
            }

            let body_offset = node.body_offset as usize;
            let body_len = node.body_len as usize;
            let body_end = body_offset
                .checked_add(body_len)
                .ok_or(TransportError::CorruptSegment("body offset overflow"))?;
            if body_end > slab_len {
                return Err(TransportError::CorruptSegment("body out of bounds"));
            }

            let path_params_end = body_end.checked_add(node.path_params_len as usize).ok_or(
                TransportError::CorruptSegment("path params offset overflow"),
            )?;
            if path_params_end > slab_len {
                return Err(TransportError::CorruptSegment("path params out of bounds"));
            }

            if !matches!(
                node.peer_addr_len as usize,
                0 | PEER_ADDR_V4_LEN | PEER_ADDR_V6_LEN
            ) {
                return Err(TransportError::CorruptSegment("invalid peer addr length"));
            }
            let peer_addr_end = path_params_end
                .checked_add(node.peer_addr_len as usize)
                .ok_or(TransportError::CorruptSegment("peer addr offset overflow"))?;
            if peer_addr_end > slab_len {
                return Err(TransportError::CorruptSegment("peer addr out of bounds"));
            }

            let custom_method_len = usize::from(node.custom_method_len);
            if custom_method_len > MAX_CUSTOM_METHOD_LEN {
                return Err(TransportError::CorruptSegment(
                    "custom method exceeds max length",
                ));
            }
            let custom_method_end = peer_addr_end.checked_add(custom_method_len).ok_or(
                TransportError::CorruptSegment("custom method offset overflow"),
            )?;
            if custom_method_end > slab_len {
                return Err(TransportError::CorruptSegment(
                    "custom method out of bounds",
                ));
            }
        }
        Ok(())
    }

    #[inline]
    fn shm_nodes(slot: &ShmSlotHolder, node_count: usize) -> &[TransportNode] {
        let data = slot.as_slice();
        // SAFETY: `from_shm_slot_holder` verified `BATCH_HEADER_SIZE + node_count * size_of::<TransportNode>() <= data.len()`
        // and `align_of::<TransportNode>()` alignment; `slot` keeps the SHM mapping and slot lease alive.
        unsafe {
            core::slice::from_raw_parts(
                data[BATCH_HEADER_SIZE..].as_ptr().cast::<TransportNode>(),
                node_count,
            )
        }
    }

    /// Number of requests in this batch.
    pub fn len(&self) -> usize {
        match &self.backing {
            SnapshotBacking::Slab { nodes, .. } => nodes.len(),
            SnapshotBacking::InProcess { requests } => requests.len(),
            SnapshotBacking::InProcessSingle(_) => 1,
            SnapshotBacking::ShmSlot { node_count, .. } => *node_count,
        }
    }

    /// Returns `true` if the batch is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return `true` if any request in this batch targets a reserved internal handler ID.
    #[inline]
    pub fn has_reserved(&self) -> bool {
        match &self.backing {
            SnapshotBacking::Slab { nodes, .. } => nodes
                .iter()
                .any(|node| crate::router::is_reserved_handler_id(node.handler_id)),
            SnapshotBacking::InProcess { requests } => requests
                .iter()
                .any(|req| crate::router::is_reserved_handler_id(req.node.handler_id)),
            SnapshotBacking::InProcessSingle(req) => {
                crate::router::is_reserved_handler_id(req.node.handler_id)
            }
            SnapshotBacking::ShmSlot {
                slot, node_count, ..
            } => Self::shm_nodes(slot, *node_count)
                .iter()
                .any(|node| crate::router::is_reserved_handler_id(node.handler_id)),
        }
    }

    /// Protocol flags for this batch.
    pub fn flags(&self) -> u32 {
        self.flags
    }

    #[inline]
    fn slice_range(slab: &[u8], offset: u32, len: u32) -> Option<&[u8]> {
        if len == 0 {
            return None;
        }
        let start = offset as usize;
        let end = start.checked_add(len as usize)?;
        slab.get(start..end)
    }

    #[inline]
    fn shm_slab_slice(slot: &ShmSlotHolder, slab_start: usize, slab_len: usize) -> &[u8] {
        let Some(end) = slab_start.checked_add(slab_len) else {
            return b"";
        };
        slot.as_slice().get(slab_start..end).unwrap_or(b"")
    }

    /// Get the transport node at the given index.
    pub fn node(&self, index: usize) -> &TransportNode {
        match &self.backing {
            SnapshotBacking::Slab { nodes, .. } => &nodes[index],
            SnapshotBacking::InProcess { requests } => &requests[index].node,
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                &req.node
            }
            SnapshotBacking::ShmSlot {
                slot, node_count, ..
            } => &Self::shm_nodes(slot, *node_count)[index],
        }
    }

    /// Read path bytes for the request at `index`.
    pub fn path_bytes(&self, index: usize) -> &[u8] {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.path_offset, n.path_len).unwrap_or(b"")
            }
            SnapshotBacking::InProcess { requests } => requests[index].path_bytes(),
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                req.path_bytes()
            }
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.path_offset, n.path_len).unwrap_or(b"")
            }
        }
    }

    /// Read path as a UTF-8 string.
    pub fn path(&self, index: usize) -> &str {
        match &self.backing {
            SnapshotBacking::InProcess { requests } => requests[index].path_str(),
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                req.path_str()
            }
            SnapshotBacking::Slab { .. } | SnapshotBacking::ShmSlot { .. } => {
                fast_utf8_str(self.path_bytes(index))
            }
        }
    }

    /// Read query bytes (None if no query string).
    pub fn query_bytes(&self, index: usize) -> Option<&[u8]> {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.query_offset, n.query_len)
            }
            SnapshotBacking::InProcess { requests } => requests[index].query_bytes(),
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                req.query_bytes()
            }
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.query_offset, n.query_len)
            }
        }
    }

    /// Read query as a UTF-8 string.
    pub fn query(&self, index: usize) -> Option<&str> {
        match &self.backing {
            SnapshotBacking::InProcess { requests } => requests[index].query_str(),
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                req.query_str()
            }
            SnapshotBacking::Slab { .. } | SnapshotBacking::ShmSlot { .. } => {
                self.query_bytes(index).map(fast_utf8_str)
            }
        }
    }

    /// Read raw encoded header bytes.
    pub fn headers_raw(&self, index: usize) -> &[u8] {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.headers_offset, n.headers_len).unwrap_or(b"")
            }
            SnapshotBacking::InProcess { requests } => &requests[index].headers_raw,
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                &req.headers_raw
            }
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.headers_offset, n.headers_len).unwrap_or(b"")
            }
        }
    }

    /// Read body bytes.
    pub fn body(&self, index: usize) -> &[u8] {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.body_offset, n.body_len).unwrap_or(b"")
            }
            SnapshotBacking::InProcess { requests } => &requests[index].body,
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                &req.body
            }
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.body_offset, n.body_len).unwrap_or(b"")
            }
        }
    }

    /// Read body as an owned [`bytes::Bytes`] buffer (`O(1)` clone for in-process snapshots).
    pub fn body_bytes_owned(&self, index: usize) -> bytes::Bytes {
        match &self.backing {
            SnapshotBacking::InProcess { requests } => requests[index].body.clone(),
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                req.body.clone()
            }
            SnapshotBacking::Slab { .. } | SnapshotBacking::ShmSlot { .. } => {
                bytes::Bytes::copy_from_slice(self.body(index))
            }
        }
    }

    /// Read the router-matched path parameter bytes in [`encode_path_params`](super::encode_path_params) format (empty when none matched).
    pub fn path_params_raw(&self, index: usize) -> &[u8] {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.path_params_offset(), n.path_params_len).unwrap_or(b"")
            }
            SnapshotBacking::InProcess { requests } => &requests[index].path_params_raw,
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                &req.path_params_raw
            }
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.path_params_offset(), n.path_params_len).unwrap_or(b"")
            }
        }
    }

    /// Decode the peer socket address for request `index`, if present.
    #[inline]
    pub fn peer_addr(&self, index: usize) -> Option<std::net::SocketAddr> {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                if n.peer_addr_len == 0 {
                    return None;
                }
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                let raw = Self::slice_range(s, n.peer_addr_offset(), n.peer_addr_len as u32)?;
                decode_peer_addr(raw)
            }
            SnapshotBacking::InProcess { requests } => requests[index].peer_addr(),
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                req.peer_addr()
            }
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                if n.peer_addr_len == 0 {
                    return None;
                }
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                let raw = Self::slice_range(s, n.peer_addr_offset(), n.peer_addr_len as u32)?;
                decode_peer_addr(raw)
            }
        }
    }

    /// Return the HTTP method name for request `index` without allocating.
    #[inline]
    pub fn method(&self, index: usize) -> &str {
        match &self.backing {
            SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab,
                ..
            } => {
                let n = &nodes[index];
                if n.method_tag != METHOD_TAG_CUSTOM {
                    return n.method_name();
                }
                if n.custom_method_len == 0 {
                    return "UNKNOWN";
                }
                #[cfg(feature = "compression")]
                let s = decompressed_slab.as_deref().unwrap_or(slab);
                #[cfg(not(feature = "compression"))]
                let s = slab;
                Self::slice_range(s, n.custom_method_offset(), u32::from(n.custom_method_len))
                    .and_then(|raw| std::str::from_utf8(raw).ok())
                    .filter(|m| !m.is_empty())
                    .unwrap_or("UNKNOWN")
            }
            SnapshotBacking::InProcess { requests } => {
                let req = &requests[index];
                if req.node.method_tag != METHOD_TAG_CUSTOM {
                    return req.node.method_name();
                }
                if req.custom_method.is_empty() {
                    return "UNKNOWN";
                }
                std::str::from_utf8(&req.custom_method).unwrap_or("UNKNOWN")
            }
            SnapshotBacking::InProcessSingle(req) => {
                assert_eq!(index, 0, "index out of bounds for single-request snapshot");
                if req.node.method_tag != METHOD_TAG_CUSTOM {
                    return req.node.method_name();
                }
                if req.custom_method.is_empty() {
                    return "UNKNOWN";
                }
                std::str::from_utf8(&req.custom_method).unwrap_or("UNKNOWN")
            }
            SnapshotBacking::ShmSlot {
                slot,
                node_count,
                slab_start,
                slab_len,
            } => {
                let n = &Self::shm_nodes(slot, *node_count)[index];
                if n.method_tag != METHOD_TAG_CUSTOM {
                    return n.method_name();
                }
                if n.custom_method_len == 0 {
                    return "UNKNOWN";
                }
                let s = Self::shm_slab_slice(slot, *slab_start, *slab_len);
                Self::slice_range(s, n.custom_method_offset(), u32::from(n.custom_method_len))
                    .and_then(|raw| std::str::from_utf8(raw).ok())
                    .filter(|m| !m.is_empty())
                    .unwrap_or("UNKNOWN")
            }
        }
    }

    /// Return the HTTP method name as a `'static` `Cow`, borrowing standard HTTP verbs without
    /// heap allocation and owning custom method names.
    #[inline]
    pub fn method_cow(&self, index: usize) -> std::borrow::Cow<'static, str> {
        let node = self.node(index);
        if node.method_tag != METHOD_TAG_CUSTOM {
            std::borrow::Cow::Borrowed(node.method_name())
        } else {
            std::borrow::Cow::Owned(self.method(index).to_owned())
        }
    }

    fn inprocess_serialized_size(requests: &[InProcessRequest]) -> usize {
        let node_bytes = requests.len() * core::mem::size_of::<TransportNode>();
        let slab_len: usize = requests
            .iter()
            .map(|r| {
                r.path_bytes().len()
                    + r.query_bytes().map_or(0, <[u8]>::len)
                    + r.headers_raw.len()
                    + r.body.len()
                    + r.path_params_raw.len()
                    + r.node.peer_addr_len as usize
                    + r.custom_method.len().min(u8::MAX as usize)
            })
            .sum();
        BATCH_HEADER_SIZE + node_bytes + slab_len
    }

    fn serialize_inprocess_into(
        flags: u32,
        requests: &[InProcessRequest],
        slot: &mut [u8],
    ) -> usize {
        let mut writer = ShmBatchWriter::new(flags);
        writer.nodes.reserve(requests.len());
        writer.components.reserve(requests.len() * 4);
        for req in requests {
            let path = req.path_bytes();
            let query = req.query_bytes();
            let mut node = req.node;
            let custom_method_len = req.custom_method.len().min(u8::MAX as usize);
            node.path_len = path.len() as u32;
            node.query_len = query.map_or(0, <[u8]>::len) as u32;
            node.headers_len = req.headers_raw.len() as u32;
            node.body_len = req.body.len() as u32;
            node.path_params_len = req.path_params_raw.len() as u32;
            node.custom_method_len = custom_method_len as u8;
            writer.nodes.push(node);
            writer.components.push(path);
            if let Some(q) = query {
                writer.components.push(q);
            }
            writer.components.push(&req.headers_raw);
            writer.components.push(&req.body);
            if !req.path_params_raw.is_empty() {
                writer.components.push(&req.path_params_raw);
            }
            let peer_bytes = req.peer_addr_bytes();
            if !peer_bytes.is_empty() {
                writer.components.push(peer_bytes);
            }
            if custom_method_len > 0 {
                writer
                    .components
                    .push(&req.custom_method[..custom_method_len]);
            }
        }
        writer.serialize_into(slot)
    }

    /// Compute the serialized size for ring slot allocation.
    ///
    /// Wire format: `[flags:u32][node_count:u32][slab_len:u32][pad:u32][nodes...][slab...]`
    pub fn serialized_size(&self) -> usize {
        match &self.backing {
            SnapshotBacking::Slab { slab, nodes, .. } => {
                let node_bytes = nodes.len() * core::mem::size_of::<TransportNode>();
                BATCH_HEADER_SIZE + node_bytes + slab.len()
            }
            SnapshotBacking::InProcess { requests } => Self::inprocess_serialized_size(requests),
            SnapshotBacking::InProcessSingle(req) => {
                Self::inprocess_serialized_size(std::slice::from_ref(req.as_ref()))
            }
            SnapshotBacking::ShmSlot {
                slab_start,
                slab_len,
                ..
            } => *slab_start + *slab_len,
        }
    }

    /// Serialize this batch snapshot into a ring slot buffer.
    ///
    /// Returns the number of bytes written. The caller must ensure `slot`
    /// is at least `serialized_size()` bytes.
    ///
    /// # Panics
    /// Panics if the slot is too small.
    pub fn serialize_into(&self, slot: &mut [u8]) -> usize {
        let size = self.serialized_size();
        assert!(
            slot.len() >= size,
            "slot too small: {} < {}",
            slot.len(),
            size
        );

        match &self.backing {
            SnapshotBacking::Slab { slab, nodes, .. } => {
                let mut offset = 0;
                slot[offset..offset + 4].copy_from_slice(&self.flags.to_le_bytes());
                offset += 4;
                slot[offset..offset + 4].copy_from_slice(&(nodes.len() as u32).to_le_bytes());
                offset += 4;
                slot[offset..offset + 4].copy_from_slice(&(slab.len() as u32).to_le_bytes());
                offset += 4;
                slot[offset..offset + 4].copy_from_slice(&0u32.to_le_bytes());
                offset += 4;

                let node_bytes = nodes.len() * core::mem::size_of::<TransportNode>();
                if node_bytes > 0 {
                    // SAFETY: TransportNode is #[repr(C)], Copy, and contains only primitive types.
                    let src = nodes.as_ptr() as *const u8;
                    unsafe {
                        core::ptr::copy_nonoverlapping(
                            src,
                            slot[offset..].as_mut_ptr(),
                            node_bytes,
                        );
                    }
                    offset += node_bytes;
                }

                slot[offset..offset + slab.len()].copy_from_slice(slab);
                offset + slab.len()
            }
            SnapshotBacking::InProcess { requests } => {
                Self::serialize_inprocess_into(self.flags, requests, slot)
            }
            SnapshotBacking::InProcessSingle(req) => {
                Self::serialize_inprocess_into(self.flags, std::slice::from_ref(req.as_ref()), slot)
            }
            SnapshotBacking::ShmSlot { slot: shm_slot, .. } => {
                slot[..size].copy_from_slice(&shm_slot.as_slice()[..size]);
                size
            }
        }
    }

    /// Deserialize a batch snapshot from ring slot data.
    ///
    /// Copies nodes and slab from the slot into owned `Vec`s.
    pub fn deserialize_from(raw: &[u8]) -> Result<Arc<Self>, TransportError> {
        Self::deserialize_from_with_depth(raw, 0)
    }

    fn deserialize_from_with_depth(raw: &[u8], depth: u8) -> Result<Arc<Self>, TransportError> {
        if raw.len() < BATCH_HEADER_SIZE {
            return Err(TransportError::DeserializeFailed("too short"));
        }

        if let Some((total_len, name)) = Self::parse_overflow_header(raw, depth)? {
            #[cfg(any(unix, windows))]
            {
                let overflow = Self::open_overflow_region(&name, total_len)?;
                // SAFETY: `open_overflow_region` verified `total_len <= overflow.region.len()` for this one-shot region.
                return Self::deserialize_from_with_depth(
                    unsafe { &overflow.region.as_slice()[..total_len] },
                    depth + 1,
                );
            }
            #[cfg(not(any(unix, windows)))]
            {
                let _ = (total_len, name);
                return Err(TransportError::CorruptSegment(
                    "overflow envelope unsupported",
                ));
            }
        }

        let flags = crate::util::read_u32_le(raw, 0)
            .ok_or(TransportError::DeserializeFailed("batch header too short"))?;
        let node_count = crate::util::read_u32_le(raw, 4)
            .ok_or(TransportError::DeserializeFailed("batch header too short"))?
            as usize;
        let slab_len = crate::util::read_u32_le(raw, 8)
            .ok_or(TransportError::DeserializeFailed("batch header too short"))?
            as usize;
        // raw[12..16] is padding

        let node_size = core::mem::size_of::<TransportNode>();
        let node_bytes = node_count
            .checked_mul(node_size)
            .ok_or(TransportError::DeserializeFailed("node_count overflow"))?;
        let slab_offset = BATCH_HEADER_SIZE
            .checked_add(node_bytes)
            .ok_or(TransportError::DeserializeFailed("length overflow"))?;
        let expected = slab_offset
            .checked_add(slab_len)
            .ok_or(TransportError::DeserializeFailed("length overflow"))?;
        if expected > raw.len() {
            return Err(TransportError::DeserializeFailed("truncated"));
        }

        let mut nodes = vec![TransportNode::default(); node_count];
        if node_count > 0 {
            // SAFETY: TransportNode is #[repr(C)], all-primitive fields.
            // Source data was written by serialize_into with the same layout.
            let dst = nodes.as_mut_ptr() as *mut u8;
            unsafe {
                core::ptr::copy_nonoverlapping(raw[BATCH_HEADER_SIZE..].as_ptr(), dst, node_bytes);
            }
        }

        let raw_slab = &raw[slab_offset..expected];
        let slab = if flags & crate::protocol::flags::COMPRESSED != 0 {
            Self::decompress_slab(raw_slab, flags)?
        } else {
            raw_slab.to_vec()
        };

        Self::validate_nodes(&nodes, slab.len())?;

        Ok(Arc::new(Self {
            backing: SnapshotBacking::Slab {
                slab,
                nodes,
                #[cfg(feature = "compression")]
                decompressed_slab: None,
            },
            flags,
        }))
    }
}

/// Fixed header size for batch snapshot wire format.
pub(super) const BATCH_HEADER_SIZE: usize = 16; // flags(4) + node_count(4) + slab_len(4) + pad(4)
/// Magic marker (`"VQOV"`) for out-of-line SHM request batch overflow envelopes.
pub const REQUEST_OVERFLOW_MAGIC: u32 = 0x56_51_4F_56;

/// Helper for packing multiple request components into a single contiguous slab.
///
/// Per node, `components` holds the path, the query when `query_len > 0`, the headers,
/// the body, the path parameters when `path_params_len > 0`, the encoded peer socket
/// address when `peer_addr_len > 0`, and the custom HTTP method when `custom_method_len > 0`,
/// in that order.
pub struct ShmBatchWriter<'a> {
    pub nodes: Vec<TransportNode>,
    pub components: Vec<&'a [u8]>,
    pub flags: u32,
}

impl<'a> ShmBatchWriter<'a> {
    pub fn new(flags: u32) -> Self {
        Self {
            nodes: Vec::new(),
            components: Vec::new(),
            flags,
        }
    }

    pub fn serialized_size(&self) -> usize {
        let slab_len: usize = self.components.iter().map(|c| c.len()).sum();
        BATCH_HEADER_SIZE + self.nodes.len() * std::mem::size_of::<TransportNode>() + slab_len
    }

    /// Serialize this batch into `out` while retaining `nodes` and `components` heap allocations.
    pub fn serialize_into(&mut self, out: &mut [u8]) -> usize {
        let node_count = self.nodes.len() as u32;
        let slab_len: usize = self.components.iter().map(|c| c.len()).sum();

        let mut offset = 0;
        out[offset..offset + 4].copy_from_slice(&self.flags.to_le_bytes());
        offset += 4;
        out[offset..offset + 4].copy_from_slice(&node_count.to_le_bytes());
        offset += 4;
        out[offset..offset + 4].copy_from_slice(&(slab_len as u32).to_le_bytes());
        offset += 4;
        out[offset..offset + 4].fill(0); // padding
        offset += 4;

        // Pack nodes and resolve offsets
        let mut slab_offset = 0;
        for node in &mut self.nodes {
            node.path_offset = slab_offset as u32;
            slab_offset += node.path_len as usize;
            if node.query_len > 0 {
                node.query_offset = slab_offset as u32;
                slab_offset += node.query_len as usize;
            }
            node.headers_offset = slab_offset as u32;
            slab_offset += node.headers_len as usize;
            node.body_offset = slab_offset as u32;
            slab_offset += node.body_len as usize
                + node.path_params_len as usize
                + node.peer_addr_len as usize
                + node.custom_method_len as usize;
        }

        // SAFETY: `TransportNode` is `#[repr(C)]`, `Copy`, and contains only primitive integers.
        let nodes_bytes = unsafe {
            core::slice::from_raw_parts(
                self.nodes.as_ptr().cast::<u8>(),
                self.nodes.len() * std::mem::size_of::<TransportNode>(),
            )
        };
        out[offset..offset + nodes_bytes.len()].copy_from_slice(nodes_bytes);
        offset += nodes_bytes.len();

        for comp in &self.components {
            out[offset..offset + comp.len()].copy_from_slice(comp);
            offset += comp.len();
        }
        offset
    }

    /// Write an oversized batch into a named overflow SHM region while retaining scratch allocations.
    #[cfg(any(unix, windows))]
    pub fn write_overflow_envelope(&mut self) -> Result<(String, Vec<u8>), crate::shm::ShmError> {
        let total_len = self.serialized_size();
        write_overflow_envelope_with(total_len, |buf| self.serialize_into(buf))
    }
}

#[cfg(any(unix, windows))]
fn write_overflow_envelope_with(
    total_len: usize,
    serialize: impl FnOnce(&mut [u8]) -> usize,
) -> Result<(String, Vec<u8>), crate::shm::ShmError> {
    let (name, mut region) = crate::shm::ShmRegion::create_overflow_region("rq", total_len)?;
    // SAFETY: `region` was freshly created exclusively with at least `total_len` bytes.
    let written = serialize(unsafe { &mut region.as_mut_slice()[..total_len] });
    debug_assert_eq!(written, total_len);
    let name_bytes = name.as_bytes();
    let mut envelope = Vec::with_capacity(16 + name_bytes.len());
    envelope.extend_from_slice(&REQUEST_OVERFLOW_MAGIC.to_le_bytes());
    envelope.extend_from_slice(&(total_len as u64).to_le_bytes());
    envelope.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
    envelope.extend_from_slice(name_bytes);
    Ok((name, envelope))
}

impl BatchSnapshot {
    /// Write an oversized snapshot into a named overflow SHM region and return `(region_name, envelope)`.
    #[cfg(any(unix, windows))]
    pub fn write_overflow_envelope(&self) -> Result<(String, Vec<u8>), crate::shm::ShmError> {
        let total_len = self.serialized_size();
        write_overflow_envelope_with(total_len, |buf| self.serialize_into(buf))
    }
}
