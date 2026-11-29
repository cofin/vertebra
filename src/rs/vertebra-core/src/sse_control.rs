//! Control blocks carried inside `VRSF` stream frames for the ingress SSE hub.
//!
//! A hub publish travels as a stream frame flagged
//! [`FLAG_SSE_PUBLISH`](crate::ipc::FLAG_SSE_PUBLISH): its `headers_raw` holds an
//! encoded [`TopicOp`] and its body holds the event data. A hub attach travels as
//! a first-and-final stream frame flagged
//! [`FLAG_SSE_ATTACH`](crate::ipc::FLAG_SSE_ATTACH): its `headers_raw` holds the
//! compact response headers and its body holds an encoded [`AttachRequest`].
//!
//! Both blocks start with [`SSE_CONTROL_VERSION`] and use little-endian length
//! prefixes. Decoders return `None` for a wrong version, a short buffer, a
//! length overflow, an unknown enum byte, or invalid UTF-8.

/// Version byte that leads every control block.
pub const SSE_CONTROL_VERSION: u8 = 1;

/// Longest scoped topic name, in bytes. It stays below the lease-table payload
/// limit so a detach notice carrying the topic fits one channel slot.
pub const SSE_TOPIC_MAX_BYTES: usize = 200;

/// Lease-table channel prefix for SHM detach notices; the worker pid follows it.
pub const SSE_DETACH_CHANNEL_PREFIX: &str = "__vtb_sse_detach__";

/// Detach channel name used by embedded workers, served by the bridge queue.
pub const SSE_DETACH_EMBEDDED: &str = "__vtb_sse_detach__embedded";

const MAX_DETACH_CHANNEL_BYTES: usize = crate::broker::CHAN_MAX_NAME_BYTES;
const TOPIC_OP_HEADER: usize = 27;
const ATTACH_HEADER: usize = 42;
const OP_FLAG_PAUSE: u8 = 1;
const OP_FLAG_ASSIGN_ID: u8 = 1 << 1;
const ATTACH_FLAG_EVICT_ON_DETACH: u8 = 1;
const ATTACH_FLAG_END_ON_PAUSE: u8 = 1 << 1;

/// Why a control block could not be encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SseControlError {
    TopicTooLong(usize),
    FieldTooLong(&'static str, usize),
    EmptyTopic,
}

impl std::fmt::Display for SseControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TopicTooLong(len) => write!(
                f,
                "SSE topic is {len} bytes; the limit is {SSE_TOPIC_MAX_BYTES}"
            ),
            Self::FieldTooLong(field, len) => write!(f, "SSE {field} is too long ({len} bytes)"),
            Self::EmptyTopic => f.write_str("SSE topic must not be empty"),
        }
    }
}

impl std::error::Error for SseControlError {}

/// Operation a publish frame applies to a hub topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TopicOpKind {
    /// Append the event and broadcast it.
    Event = 0,
    /// Append and broadcast the event, then end every subscriber and keep the ring.
    Terminal = 1,
    /// End every subscriber and keep the ring.
    End = 2,
    /// End every subscriber and drop the topic.
    Close = 3,
    /// Create the topic with its owner, capacity, and idle TTL.
    Configure = 4,
}

impl TopicOpKind {
    fn from_byte(raw: u8) -> Option<Self> {
        Some(match raw {
            0 => Self::Event,
            1 => Self::Terminal,
            2 => Self::End,
            3 => Self::Close,
            4 => Self::Configure,
            _ => return None,
        })
    }
}

/// Hub topic operation decoded from a publish frame's `headers_raw`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopicOp<'a> {
    pub kind: TopicOpKind,
    pub topic: &'a str,
    pub id: &'a str,
    pub event: &'a str,
    pub seq: u64,
    pub pause: bool,
    /// With an empty `id`, the hub uses the entry's decimal sequence as its event id.
    pub assign_id: bool,
    pub replay_capacity: u32,
    pub idle_ttl_ms: u32,
    pub owner: &'a str,
}

impl<'a> TopicOp<'a> {
    /// Build an operation of `kind` on `topic` with every optional field empty.
    pub fn new(kind: TopicOpKind, topic: &'a str) -> Self {
        Self {
            kind,
            topic,
            id: "",
            event: "",
            seq: 0,
            pause: false,
            assign_id: false,
            replay_capacity: 0,
            idle_ttl_ms: 0,
            owner: "",
        }
    }
}

/// Which retained frames a new subscriber receives before live frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ReplayMode {
    /// No replay.
    Live = 0,
    /// Frames after the entry whose id equals the cursor.
    Cursor = 1,
    /// Every retained frame.
    Retained = 2,
}

impl ReplayMode {
    fn from_byte(raw: u8) -> Option<Self> {
        Some(match raw {
            0 => Self::Live,
            1 => Self::Cursor,
            2 => Self::Retained,
            _ => return None,
        })
    }
}

/// Hub subscription request decoded from an attach frame's body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachRequest<'a> {
    pub topic: &'a str,
    pub replay: ReplayMode,
    pub cursor: &'a str,
    pub resume_seq: u64,
    pub owner: &'a str,
    pub max_owner_streams: u16,
    pub reject_status: u16,
    pub reject_body: &'a [u8],
    pub exceeded_frame: &'a [u8],
    pub prelude: &'a [u8],
    pub data_prefix: &'a [u8],
    pub data_suffix: &'a [u8],
    pub detach_channel: &'a str,
    pub evict_on_detach: bool,
    pub end_on_pause: bool,
}

impl<'a> AttachRequest<'a> {
    /// Build a live attach to `topic` with every optional field empty.
    pub fn new(topic: &'a str) -> Self {
        Self {
            topic,
            replay: ReplayMode::Live,
            cursor: "",
            resume_seq: 0,
            owner: "",
            max_owner_streams: 0,
            reject_status: 0,
            reject_body: &[],
            exceeded_frame: &[],
            prelude: &[],
            data_prefix: &[],
            data_suffix: &[],
            detach_channel: "",
            evict_on_detach: false,
            end_on_pause: false,
        }
    }
}

fn check_topic(topic: &str) -> Result<(), SseControlError> {
    if topic.is_empty() {
        return Err(SseControlError::EmptyTopic);
    }
    if topic.len() > SSE_TOPIC_MAX_BYTES {
        return Err(SseControlError::TopicTooLong(topic.len()));
    }
    Ok(())
}

fn len_u16(field: &'static str, value: &[u8]) -> Result<u16, SseControlError> {
    u16::try_from(value.len()).map_err(|_| SseControlError::FieldTooLong(field, value.len()))
}

fn len_u32(field: &'static str, value: &[u8]) -> Result<u32, SseControlError> {
    u32::try_from(value.len()).map_err(|_| SseControlError::FieldTooLong(field, value.len()))
}

/// Append the encoded `op` to `dst`.
///
/// # Errors
///
/// Returns [`SseControlError`] for an empty or oversize topic, or a field over 65,535 bytes.
pub fn encode_topic_op(op: &TopicOp<'_>, dst: &mut Vec<u8>) -> Result<(), SseControlError> {
    check_topic(op.topic)?;
    let id_len = len_u16("id", op.id.as_bytes())?;
    let event_len = len_u16("event", op.event.as_bytes())?;
    let owner_len = len_u16("owner", op.owner.as_bytes())?;
    dst.reserve(TOPIC_OP_HEADER + op.topic.len() + op.id.len() + op.event.len() + op.owner.len());
    dst.push(SSE_CONTROL_VERSION);
    dst.push(op.kind as u8);
    let mut flags = 0u8;
    if op.pause {
        flags |= OP_FLAG_PAUSE;
    }
    if op.assign_id {
        flags |= OP_FLAG_ASSIGN_ID;
    }
    dst.push(flags);
    dst.extend_from_slice(&(op.topic.len() as u16).to_le_bytes());
    dst.extend_from_slice(&id_len.to_le_bytes());
    dst.extend_from_slice(&event_len.to_le_bytes());
    dst.extend_from_slice(&owner_len.to_le_bytes());
    dst.extend_from_slice(&op.seq.to_le_bytes());
    dst.extend_from_slice(&op.replay_capacity.to_le_bytes());
    dst.extend_from_slice(&op.idle_ttl_ms.to_le_bytes());
    dst.extend_from_slice(op.topic.as_bytes());
    dst.extend_from_slice(op.id.as_bytes());
    dst.extend_from_slice(op.event.as_bytes());
    dst.extend_from_slice(op.owner.as_bytes());
    Ok(())
}

/// Append the encoded `req` to `dst`.
///
/// # Errors
///
/// Returns [`SseControlError`] for an empty or oversize topic, a string field over
/// 65,535 bytes, a detach channel over the lease-table name limit, or a buffer over 4 GiB.
pub fn encode_attach_request(
    req: &AttachRequest<'_>,
    dst: &mut Vec<u8>,
) -> Result<(), SseControlError> {
    check_topic(req.topic)?;
    if req.detach_channel.len() > MAX_DETACH_CHANNEL_BYTES {
        return Err(SseControlError::FieldTooLong(
            "detach_channel",
            req.detach_channel.len(),
        ));
    }
    let cursor_len = len_u16("cursor", req.cursor.as_bytes())?;
    let owner_len = len_u16("owner", req.owner.as_bytes())?;
    let reject_len = len_u32("reject_body", req.reject_body)?;
    let exceeded_len = len_u32("exceeded_frame", req.exceeded_frame)?;
    let prefix_len = len_u32("data_prefix", req.data_prefix)?;
    let suffix_len = len_u32("data_suffix", req.data_suffix)?;
    let prelude_len = len_u32("prelude", req.prelude)?;
    let mut flags = 0u8;
    if req.evict_on_detach {
        flags |= ATTACH_FLAG_EVICT_ON_DETACH;
    }
    if req.end_on_pause {
        flags |= ATTACH_FLAG_END_ON_PAUSE;
    }
    dst.reserve(
        ATTACH_HEADER
            + req.detach_channel.len()
            + req.topic.len()
            + req.cursor.len()
            + req.owner.len()
            + req.reject_body.len()
            + req.exceeded_frame.len()
            + req.data_prefix.len()
            + req.data_suffix.len()
            + req.prelude.len(),
    );
    dst.push(SSE_CONTROL_VERSION);
    dst.push(req.replay as u8);
    dst.push(flags);
    dst.push(req.detach_channel.len() as u8);
    dst.extend_from_slice(&(req.topic.len() as u16).to_le_bytes());
    dst.extend_from_slice(&cursor_len.to_le_bytes());
    dst.extend_from_slice(&owner_len.to_le_bytes());
    dst.extend_from_slice(&req.max_owner_streams.to_le_bytes());
    dst.extend_from_slice(&req.reject_status.to_le_bytes());
    dst.extend_from_slice(&req.resume_seq.to_le_bytes());
    for len in [
        reject_len,
        exceeded_len,
        prefix_len,
        suffix_len,
        prelude_len,
    ] {
        dst.extend_from_slice(&len.to_le_bytes());
    }
    for part in [
        req.detach_channel.as_bytes(),
        req.topic.as_bytes(),
        req.cursor.as_bytes(),
        req.owner.as_bytes(),
        req.reject_body,
        req.exceeded_frame,
        req.data_prefix,
        req.data_suffix,
        req.prelude,
    ] {
        dst.extend_from_slice(part);
    }
    Ok(())
}

struct Reader<'a> {
    raw: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(len)?;
        let out = self.raw.get(self.pos..end)?;
        self.pos = end;
        Some(out)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }

    fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|b| u16::from_le_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> Option<u32> {
        self.take(4)
            .map(|b| u32::from_le_bytes(b.try_into().expect("four bytes")))
    }

    fn u64(&mut self) -> Option<u64> {
        self.take(8)
            .map(|b| u64::from_le_bytes(b.try_into().expect("eight bytes")))
    }

    fn str(&mut self, len: usize) -> Option<&'a str> {
        std::str::from_utf8(self.take(len)?).ok()
    }

    fn bytes(&mut self, len: u32) -> Option<&'a [u8]> {
        self.take(usize::try_from(len).ok()?)
    }
}

/// Decode a [`TopicOp`] from a publish frame's `headers_raw`.
pub fn decode_topic_op(raw: &[u8]) -> Option<TopicOp<'_>> {
    let mut r = Reader { raw, pos: 0 };
    if r.u8()? != SSE_CONTROL_VERSION {
        return None;
    }
    let kind = TopicOpKind::from_byte(r.u8()?)?;
    let flags = r.u8()?;
    let topic_len = usize::from(r.u16()?);
    let id_len = usize::from(r.u16()?);
    let event_len = usize::from(r.u16()?);
    let owner_len = usize::from(r.u16()?);
    let seq = r.u64()?;
    let replay_capacity = r.u32()?;
    let idle_ttl_ms = r.u32()?;
    let topic = r.str(topic_len)?;
    if topic.is_empty() || topic.len() > SSE_TOPIC_MAX_BYTES {
        return None;
    }
    Some(TopicOp {
        kind,
        topic,
        id: r.str(id_len)?,
        event: r.str(event_len)?,
        seq,
        pause: flags & OP_FLAG_PAUSE != 0,
        assign_id: flags & OP_FLAG_ASSIGN_ID != 0,
        replay_capacity,
        idle_ttl_ms,
        owner: r.str(owner_len)?,
    })
}

/// Decode an [`AttachRequest`] from an attach frame's body.
pub fn decode_attach_request(raw: &[u8]) -> Option<AttachRequest<'_>> {
    let mut r = Reader { raw, pos: 0 };
    if r.u8()? != SSE_CONTROL_VERSION {
        return None;
    }
    let replay = ReplayMode::from_byte(r.u8()?)?;
    let flags = r.u8()?;
    let detach_len = usize::from(r.u8()?);
    let topic_len = usize::from(r.u16()?);
    let cursor_len = usize::from(r.u16()?);
    let owner_len = usize::from(r.u16()?);
    let max_owner_streams = r.u16()?;
    let reject_status = r.u16()?;
    let resume_seq = r.u64()?;
    let reject_len = r.u32()?;
    let exceeded_len = r.u32()?;
    let prefix_len = r.u32()?;
    let suffix_len = r.u32()?;
    let prelude_len = r.u32()?;
    let detach_channel = r.str(detach_len)?;
    let topic = r.str(topic_len)?;
    if topic.is_empty() || topic.len() > SSE_TOPIC_MAX_BYTES {
        return None;
    }
    Some(AttachRequest {
        topic,
        replay,
        cursor: r.str(cursor_len)?,
        resume_seq,
        owner: r.str(owner_len)?,
        max_owner_streams,
        reject_status,
        reject_body: r.bytes(reject_len)?,
        exceeded_frame: r.bytes(exceeded_len)?,
        data_prefix: r.bytes(prefix_len)?,
        data_suffix: r.bytes(suffix_len)?,
        prelude: r.bytes(prelude_len)?,
        detach_channel,
        evict_on_detach: flags & ATTACH_FLAG_EVICT_ON_DETACH != 0,
        end_on_pause: flags & ATTACH_FLAG_END_ON_PAUSE != 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds() -> [TopicOpKind; 5] {
        [
            TopicOpKind::Event,
            TopicOpKind::Terminal,
            TopicOpKind::End,
            TopicOpKind::Close,
            TopicOpKind::Configure,
        ]
    }

    #[test]
    fn sse_control_topic_op_round_trips_every_kind() {
        for kind in kinds() {
            for full in [false, true] {
                let mut op = TopicOp::new(kind, "mcp:session-1");
                if full {
                    op.id = "evt-1";
                    op.event = "progress";
                    op.seq = 42;
                    op.pause = true;
                    op.assign_id = true;
                    op.replay_capacity = 1024;
                    op.idle_ttl_ms = 60_000;
                    op.owner = "owner-a";
                }
                let mut buf = Vec::new();
                encode_topic_op(&op, &mut buf).unwrap();
                assert_eq!(decode_topic_op(&buf), Some(op));
            }
        }
    }

    #[test]
    fn sse_control_attach_request_round_trips_large_prelude_and_envelope() {
        let prelude = vec![b'p'; 64 * 1024];
        for replay in [ReplayMode::Live, ReplayMode::Cursor, ReplayMode::Retained] {
            let req = AttachRequest {
                topic: "a2a:task-1:1.0",
                replay,
                cursor: "evt-9",
                resume_seq: 77,
                owner: "owner-b",
                max_owner_streams: 8,
                reject_status: 503,
                reject_body: b"{\"error\":\"full\"}",
                exceeded_frame: b"event: resync\ndata: \n\n",
                prelude: &prelude,
                data_prefix: b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":",
                data_suffix: b"}",
                detach_channel: SSE_DETACH_EMBEDDED,
                evict_on_detach: true,
                end_on_pause: replay == ReplayMode::Cursor,
            };
            let mut buf = Vec::new();
            encode_attach_request(&req, &mut buf).unwrap();
            assert_eq!(decode_attach_request(&buf), Some(req));
        }
        let mut buf = Vec::new();
        encode_attach_request(&AttachRequest::new("t"), &mut buf).unwrap();
        assert_eq!(decode_attach_request(&buf), Some(AttachRequest::new("t")));
    }

    #[test]
    fn sse_control_rejects_invalid_fields() {
        let mut buf = Vec::new();
        assert_eq!(
            encode_topic_op(&TopicOp::new(TopicOpKind::Event, ""), &mut buf),
            Err(SseControlError::EmptyTopic)
        );
        let long = "t".repeat(SSE_TOPIC_MAX_BYTES + 1);
        assert_eq!(
            encode_topic_op(&TopicOp::new(TopicOpKind::Event, &long), &mut buf),
            Err(SseControlError::TopicTooLong(SSE_TOPIC_MAX_BYTES + 1))
        );
        let huge = "x".repeat(65_536);
        for field in ["id", "event", "owner"] {
            let mut op = TopicOp::new(TopicOpKind::Event, "t");
            match field {
                "id" => op.id = &huge,
                "event" => op.event = &huge,
                _ => op.owner = &huge,
            }
            assert_eq!(
                encode_topic_op(&op, &mut buf),
                Err(SseControlError::FieldTooLong(field, 65_536))
            );
        }
        let mut req = AttachRequest::new("t");
        req.cursor = &huge;
        assert_eq!(
            encode_attach_request(&req, &mut buf),
            Err(SseControlError::FieldTooLong("cursor", 65_536))
        );
        let channel = "c".repeat(MAX_DETACH_CHANNEL_BYTES + 1);
        let mut req = AttachRequest::new("t");
        req.detach_channel = &channel;
        assert_eq!(
            encode_attach_request(&req, &mut buf),
            Err(SseControlError::FieldTooLong(
                "detach_channel",
                MAX_DETACH_CHANNEL_BYTES + 1
            ))
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn sse_control_decoders_reject_bad_version_enum_and_utf8() {
        let mut buf = Vec::new();
        let mut op = TopicOp::new(TopicOpKind::Event, "topic");
        op.id = "id";
        encode_topic_op(&op, &mut buf).unwrap();
        let mut bad = buf.clone();
        bad[0] = 2;
        assert!(decode_topic_op(&bad).is_none());
        let mut bad = buf.clone();
        bad[1] = 9;
        assert!(decode_topic_op(&bad).is_none());
        let mut bad = buf.clone();
        let topic_start = TOPIC_OP_HEADER;
        bad[topic_start] = 0xff;
        assert!(decode_topic_op(&bad).is_none());

        let mut buf = Vec::new();
        encode_attach_request(&AttachRequest::new("topic"), &mut buf).unwrap();
        let mut bad = buf.clone();
        bad[1] = 7;
        assert!(decode_attach_request(&bad).is_none());
        let mut bad = buf.clone();
        bad[0] = 0;
        assert!(decode_attach_request(&bad).is_none());
    }

    #[test]
    fn sse_control_truncation_at_every_offset_returns_none() {
        let mut op = TopicOp::new(TopicOpKind::Terminal, "topic-x");
        op.id = "evt";
        op.event = "message";
        op.owner = "o";
        let mut buf = Vec::new();
        encode_topic_op(&op, &mut buf).unwrap();
        for end in 0..buf.len() {
            assert!(decode_topic_op(&buf[..end]).is_none(), "offset {end}");
        }
        let mut req = AttachRequest::new("topic-y");
        req.cursor = "c";
        req.prelude = b"prelude";
        req.data_suffix = b"}";
        req.detach_channel = SSE_DETACH_EMBEDDED;
        let mut buf = Vec::new();
        encode_attach_request(&req, &mut buf).unwrap();
        for end in 0..buf.len() {
            assert!(decode_attach_request(&buf[..end]).is_none(), "offset {end}");
        }
    }

    #[test]
    fn sse_control_topic_limit_fits_a_lease_channel_slot() {
        const { assert!(SSE_TOPIC_MAX_BYTES < crate::broker::CHAN_MAX_PAYLOAD_BYTES) };
        assert!(SSE_DETACH_EMBEDDED.len() <= MAX_DETACH_CHANNEL_BYTES);
    }
}
