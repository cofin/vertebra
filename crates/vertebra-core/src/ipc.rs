pub const FLAG_STREAMING: u16 = 1 << 0;
pub const FLAG_FINAL: u16 = 1 << 1;
pub const FLAG_ERROR: u16 = 1 << 2;
// Bit 1 << 3 was retired with FLAG_COMPRESSED; keep higher flag bit positions stable.
pub const FLAG_HEADERS_SENT: u16 = 1 << 4;
pub const FLAG_TRAILERS: u16 = 1 << 5;
/// Stream frame carries an ingress SSE hub topic operation; `request_id` and `status` are zero.
pub const FLAG_SSE_PUBLISH: u16 = 1 << 6;
/// First-and-final stream frame that completes `request_id` with an ingress SSE hub subscription.
pub const FLAG_SSE_ATTACH: u16 = 1 << 7;
/// Frame payload carries an encoded [`ArrowShmRefFrame`] (`VASR`) referencing a named SHM region.
pub const FLAG_ARROW_SHM_REF: u16 = 1 << 8;

/// 4-byte magic prefixing every [`ArrowShmRefFrame`] descriptor (`"VASR"`).
pub const ARROW_SHM_REF_MAGIC: [u8; 4] = *b"VASR";
/// Current wire version of [`ArrowShmRefFrame`].
pub const ARROW_SHM_REF_VERSION: u16 = 1;
/// Descriptor flag requesting ingress to unlink the named SHM segment after opening.
pub const ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN: u16 = 1 << 0;
/// Fixed header width in bytes for [`ArrowShmRefFrame`] (`magic + version + flags + offset + len + name_len`).
pub const ARROW_SHM_REF_HEADER_BYTES: usize = 26;

/// Descriptor referencing an immutable payload slice inside a named shared-memory segment.
///
/// Wire layout (little-endian, 26-byte fixed header + UTF-8 `shm_name`):
/// `[magic: 4][version: u16][flags: u16][payload_offset: u64][payload_len: u64][name_len: u16][shm_name]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArrowShmRefFrame {
    pub payload_offset: u64,
    pub payload_len: u64,
    pub unlink_on_open: bool,
    pub shm_name: String,
}

/// Validation and codec error for [`ArrowShmRefFrame`] (`VASR`) descriptors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ArrowShmRefError {
    #[error("VASR descriptor is truncated")]
    Truncated,
    #[error("VASR descriptor has invalid magic")]
    BadMagic,
    #[error("VASR descriptor has unsupported version {0}")]
    UnsupportedVersion(u16),
    #[error("VASR descriptor has unknown flag bits 0x{0:04x}")]
    InvalidFlags(u16),
    #[error("VASR descriptor has empty shm_name")]
    EmptyName,
    #[error("VASR descriptor has invalid shm_name")]
    InvalidName,
    #[error("VASR descriptor shm_name length {0} exceeds u16::MAX")]
    NameTooLong(usize),
    #[error("VASR descriptor shm_name is not valid UTF-8")]
    InvalidUtf8,
    #[error("VASR descriptor contains trailing bytes")]
    TrailingBytes,
    #[error("VASR descriptor payload_offset + payload_len overflows u64")]
    RangeOverflow,
}

fn is_valid_vasr_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Validate a `VASR` shared-memory segment name across Unix and Windows targets.
pub fn validate_vasr_shm_name(name: &str) -> Result<(), ArrowShmRefError> {
    if name.is_empty() {
        return Err(ArrowShmRefError::EmptyName);
    }
    if name.len() > u16::MAX as usize {
        return Err(ArrowShmRefError::NameTooLong(name.len()));
    }
    if name.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(ArrowShmRefError::InvalidName);
    }
    if let Some(rest) = name.strip_prefix("/tmp/vtb-") {
        return if name.len() <= 255 && is_valid_vasr_segment(rest) {
            Ok(())
        } else {
            Err(ArrowShmRefError::InvalidName)
        };
    }
    if let Some(rest) = name.strip_prefix('/') {
        #[cfg(unix)]
        let max_len = crate::shm::SHM_NAME_MAX_LEN;
        #[cfg(not(unix))]
        let max_len = 255;
        return if name.len() <= max_len && is_valid_vasr_segment(rest) {
            Ok(())
        } else {
            Err(ArrowShmRefError::InvalidName)
        };
    }
    #[cfg(windows)]
    if crate::shm::is_windows_temp_vtb_path(name) {
        if let Some(file_name) = std::path::Path::new(name)
            .file_name()
            .and_then(|f| f.to_str())
            && let Some(rest) = file_name.strip_prefix("vtb-")
            && is_valid_vasr_segment(rest)
        {
            return Ok(());
        }
        return Err(ArrowShmRefError::InvalidName);
    }
    Err(ArrowShmRefError::InvalidName)
}

/// Encode an [`ArrowShmRefFrame`] into its little-endian `VASR` wire representation.
pub fn encode_arrow_shm_ref(frame: &ArrowShmRefFrame) -> Result<Vec<u8>, ArrowShmRefError> {
    validate_vasr_shm_name(&frame.shm_name)?;
    let name_bytes = frame.shm_name.as_bytes();
    if frame
        .payload_offset
        .checked_add(frame.payload_len)
        .is_none()
    {
        return Err(ArrowShmRefError::RangeOverflow);
    }
    let flags = if frame.unlink_on_open {
        ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN
    } else {
        0
    };
    let mut out = Vec::with_capacity(ARROW_SHM_REF_HEADER_BYTES + name_bytes.len());
    out.extend_from_slice(&ARROW_SHM_REF_MAGIC);
    out.extend_from_slice(&ARROW_SHM_REF_VERSION.to_le_bytes());
    out.extend_from_slice(&flags.to_le_bytes());
    out.extend_from_slice(&frame.payload_offset.to_le_bytes());
    out.extend_from_slice(&frame.payload_len.to_le_bytes());
    out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(name_bytes);
    Ok(out)
}

/// Decode and strictly validate a `VASR` wire frame into an [`ArrowShmRefFrame`].
pub fn decode_arrow_shm_ref(raw: &[u8]) -> Result<ArrowShmRefFrame, ArrowShmRefError> {
    if raw.len() < ARROW_SHM_REF_HEADER_BYTES {
        return Err(ArrowShmRefError::Truncated);
    }
    if raw[0..4] != ARROW_SHM_REF_MAGIC {
        return Err(ArrowShmRefError::BadMagic);
    }
    let version = u16::from_le_bytes([raw[4], raw[5]]);
    if version != ARROW_SHM_REF_VERSION {
        return Err(ArrowShmRefError::UnsupportedVersion(version));
    }
    let flags = u16::from_le_bytes([raw[6], raw[7]]);
    if flags & !ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN != 0 {
        return Err(ArrowShmRefError::InvalidFlags(flags));
    }
    let payload_offset = u64::from_le_bytes([
        raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
    ]);
    let payload_len = u64::from_le_bytes([
        raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
    ]);
    if payload_offset.checked_add(payload_len).is_none() {
        return Err(ArrowShmRefError::RangeOverflow);
    }
    let name_len = u16::from_le_bytes([raw[24], raw[25]]) as usize;
    if name_len == 0 {
        return Err(ArrowShmRefError::EmptyName);
    }
    let expected_len = ARROW_SHM_REF_HEADER_BYTES + name_len;
    if raw.len() < expected_len {
        return Err(ArrowShmRefError::Truncated);
    }
    if raw.len() > expected_len {
        return Err(ArrowShmRefError::TrailingBytes);
    }
    let shm_name = std::str::from_utf8(&raw[ARROW_SHM_REF_HEADER_BYTES..])
        .map_err(|_| ArrowShmRefError::InvalidUtf8)?;
    validate_vasr_shm_name(shm_name)?;
    Ok(ArrowShmRefFrame {
        payload_offset,
        payload_len,
        unlink_on_open: (flags & ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN) != 0,
        shm_name: shm_name.to_owned(),
    })
}

/// Reserved stream request id that carries worker pub/sub publications to the ingress.
pub const PUBSUB_STREAM_ID: u64 = u64::MAX - 1;

/// Largest encoded `PUBSUB_STREAM_ID` message; ingress readers drop larger reassembled messages.
pub const MAX_PUBSUB_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Magic header identifying an out-of-line SHM pub/sub channel overflow pointer frame.
///
/// The leading `[0xFF, 0xFF]` matches a `topic_len == u16::MAX` inline frame, which cannot
/// fit inside [`crate::broker::CHAN_MAX_PAYLOAD_BYTES`] (`256` bytes), keeping `topic=""`
/// (`[0x00, 0x00]`) and all valid inline frames unambiguous.
pub const SHM_PUBSUB_OVERFLOW_MAGIC: &[u8] = b"\xff\xffVPSO";
const SHM_PUBSUB_OVERFLOW_HEADER_BYTES: usize = SHM_PUBSUB_OVERFLOW_MAGIC.len() + 4 + 2;

/// Why [`encode_pubsub_message`] or [`encode_shm_pubsub_channel_frame`] refused a publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PubSubMessageError {
    /// The topic or idempotency key is longer than `u16::MAX` bytes.
    #[error("pubsub topic or idempotency key length {0} exceeds {max} bytes", max = u16::MAX)]
    FieldTooLong(usize),
    /// The encoded message is longer than the transport's `max_len`.
    #[error("pubsub message length {len} exceeds the {max} byte limit")]
    TooLarge {
        /// Encoded message length.
        len: usize,
        /// Transport limit the message exceeded.
        max: usize,
    },
    /// Creating the one-shot shared-memory overflow segment failed.
    #[error("pubsub overflow shared-memory allocation failed")]
    OverflowFailed,
}

/// Encode `[topic_len: u16 LE][key_len: u16 LE][topic][key][payload]` for a pub/sub transport.
///
/// The same layout travels on `PUBSUB_STREAM_ID` (pass [`MAX_PUBSUB_MESSAGE_BYTES`]) and on the
/// shared-memory broker channel (pass [`crate::broker::CHAN_MAX_PAYLOAD_BYTES`]). Refuses a topic
/// or idempotency key over `u16::MAX` bytes and a message over `max_len`, which the reader would
/// drop.
#[inline]
fn validated_pubsub_len(
    topic_bytes: &[u8],
    key_bytes: &[u8],
    payload_len: usize,
    max_len: usize,
) -> Result<usize, PubSubMessageError> {
    if topic_bytes.len() > u16::MAX as usize {
        return Err(PubSubMessageError::FieldTooLong(topic_bytes.len()));
    }
    if key_bytes.len() > u16::MAX as usize {
        return Err(PubSubMessageError::FieldTooLong(key_bytes.len()));
    }
    let total = 4usize
        .saturating_add(topic_bytes.len())
        .saturating_add(key_bytes.len())
        .saturating_add(payload_len);
    if total > max_len {
        return Err(PubSubMessageError::TooLarge {
            len: total,
            max: max_len,
        });
    }
    Ok(total)
}

#[inline]
fn write_pubsub_message(dst: &mut [u8], topic_bytes: &[u8], key_bytes: &[u8], payload: &[u8]) {
    dst[0..2].copy_from_slice(&(topic_bytes.len() as u16).to_le_bytes());
    dst[2..4].copy_from_slice(&(key_bytes.len() as u16).to_le_bytes());
    let topic_end = 4 + topic_bytes.len();
    dst[4..topic_end].copy_from_slice(topic_bytes);
    let key_end = topic_end + key_bytes.len();
    dst[topic_end..key_end].copy_from_slice(key_bytes);
    dst[key_end..].copy_from_slice(payload);
}

pub fn encode_pubsub_message(
    topic: &str,
    payload: &[u8],
    idempotency_key: Option<&str>,
    max_len: usize,
) -> Result<Vec<u8>, PubSubMessageError> {
    let topic_bytes = topic.as_bytes();
    let key_bytes = idempotency_key.map(str::as_bytes).unwrap_or(&[]);
    let total = validated_pubsub_len(topic_bytes, key_bytes, payload.len(), max_len)?;
    let mut message = vec![0u8; total];
    write_pubsub_message(&mut message, topic_bytes, key_bytes, payload);
    Ok(message)
}

/// Decode a pub/sub message into `(topic, payload, idempotency_key)`.
pub fn decode_pubsub_message(raw: &[u8]) -> Option<(&str, &[u8], Option<&str>)> {
    let topic_len = u16::from_le_bytes([*raw.first()?, *raw.get(1)?]) as usize;
    let key_len = u16::from_le_bytes([*raw.get(2)?, *raw.get(3)?]) as usize;
    let topic_end = 4 + topic_len;
    let key_end = topic_end + key_len;
    let topic = std::str::from_utf8(raw.get(4..topic_end)?).ok()?;
    let key_bytes = raw.get(topic_end..key_end)?;
    let key = if key_bytes.is_empty() {
        None
    } else {
        Some(std::str::from_utf8(key_bytes).ok()?)
    };
    Some((topic, &raw[key_end..], key))
}

/// Encode a pub/sub message for the shared-memory broker channel (`<= 256` B inline or overflow).
///
/// Messages whose encoded length fits in [`crate::broker::CHAN_MAX_PAYLOAD_BYTES`] are returned
/// inline with zero overflow shared-memory allocation. Larger payloads up to
/// [`MAX_PUBSUB_MESSAGE_BYTES`] are written into a one-shot overflow region via
/// [`crate::shm::ShmRegion::create_overflow_region`] and referenced by a compact pointer frame.
pub fn encode_shm_pubsub_channel_frame(
    topic: &str,
    payload: &[u8],
    idempotency_key: Option<&str>,
) -> Result<Vec<u8>, PubSubMessageError> {
    let topic_bytes = topic.as_bytes();
    let key_bytes = idempotency_key.map(str::as_bytes).unwrap_or(&[]);
    let total = validated_pubsub_len(
        topic_bytes,
        key_bytes,
        payload.len(),
        MAX_PUBSUB_MESSAGE_BYTES,
    )?;
    if total <= crate::broker::CHAN_MAX_PAYLOAD_BYTES {
        let mut message = vec![0u8; total];
        write_pubsub_message(&mut message, topic_bytes, key_bytes, payload);
        return Ok(message);
    }

    #[cfg(any(unix, windows))]
    {
        let (name, mut region) = crate::shm::ShmRegion::create_overflow_region("ps", total)
            .map_err(|_| PubSubMessageError::OverflowFailed)?;
        let name_bytes = name.as_bytes();
        let frame_len = SHM_PUBSUB_OVERFLOW_HEADER_BYTES.saturating_add(name_bytes.len());
        if name_bytes.is_empty()
            || name_bytes.len() > u16::MAX as usize
            || frame_len > crate::broker::CHAN_MAX_PAYLOAD_BYTES
            || total > u32::MAX as usize
        {
            drop(region);
            let _ = crate::shm::shm_unlink_named(&name);
            return Err(PubSubMessageError::TooLarge {
                len: frame_len,
                max: crate::broker::CHAN_MAX_PAYLOAD_BYTES,
            });
        }
        // SAFETY: `region` was just created exclusively with at least `total` bytes.
        unsafe {
            write_pubsub_message(
                &mut region.as_mut_slice()[..total],
                topic_bytes,
                key_bytes,
                payload,
            );
        }
        let mut frame = Vec::with_capacity(frame_len);
        frame.extend_from_slice(SHM_PUBSUB_OVERFLOW_MAGIC);
        frame.extend_from_slice(&(total as u32).to_le_bytes());
        frame.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        frame.extend_from_slice(name_bytes);
        Ok(frame)
    }

    #[cfg(not(any(unix, windows)))]
    {
        Err(PubSubMessageError::TooLarge {
            len: total,
            max: crate::broker::CHAN_MAX_PAYLOAD_BYTES,
        })
    }
}

pub(crate) fn parse_shm_pubsub_overflow_frame(raw: &[u8]) -> Option<(usize, &str)> {
    if !raw.starts_with(SHM_PUBSUB_OVERFLOW_MAGIC) || raw.len() < SHM_PUBSUB_OVERFLOW_HEADER_BYTES {
        return None;
    }
    let magic_len = SHM_PUBSUB_OVERFLOW_MAGIC.len();
    let len = u32::from_le_bytes(raw[magic_len..magic_len + 4].try_into().ok()?) as usize;
    let name_len = u16::from_le_bytes(raw[magic_len + 4..magic_len + 6].try_into().ok()?) as usize;
    if len == 0 || len > MAX_PUBSUB_MESSAGE_BYTES || name_len == 0 {
        return None;
    }
    if raw.len() != SHM_PUBSUB_OVERFLOW_HEADER_BYTES.saturating_add(name_len) {
        return None;
    }
    let name = std::str::from_utf8(&raw[SHM_PUBSUB_OVERFLOW_HEADER_BYTES..]).ok()?;
    Some((len, name))
}

/// Decode either an inline or overflow SHM pub/sub channel frame into `(topic, payload, key)`.
///
/// Overflow segments are unlinked immediately after opening so one-shot backing regions are not
/// leaked even if the payload fails validation.
pub fn decode_shm_pubsub_channel_frame(raw: &[u8]) -> Option<(String, Vec<u8>, Option<String>)> {
    if raw.starts_with(SHM_PUBSUB_OVERFLOW_MAGIC) {
        #[cfg(any(unix, windows))]
        {
            let (len, name) = parse_shm_pubsub_overflow_frame(raw)?;
            let Ok(region) = crate::shm::ShmRegion::open_named(name, len) else {
                let _ = crate::shm::shm_unlink_named(name);
                return None;
            };
            #[cfg(unix)]
            let _ = crate::shm::shm_unlink_named(name);
            // SAFETY: `open_named` mapped at least `len` bytes for the overflow region.
            let decoded = unsafe {
                let bytes = &region.as_slice()[..len];
                decode_pubsub_message(bytes).map(|(topic, payload, key)| {
                    (topic.to_owned(), payload.to_vec(), key.map(str::to_owned))
                })
            };
            drop(region);
            #[cfg(windows)]
            let _ = crate::shm::shm_unlink_named(name);
            return decoded;
        }
        #[cfg(not(any(unix, windows)))]
        {
            return None;
        }
    }

    let (topic, payload, key) = decode_pubsub_message(raw)?;
    Some((topic.to_owned(), payload.to_vec(), key.map(str::to_owned)))
}

/// Unlink a one-shot overflow SHM segment referenced by a channel frame after a failed publish.
///
/// No-op for inline frames or malformed slices.
pub fn unlink_shm_pubsub_overflow_frame(raw: &[u8]) {
    #[cfg(any(unix, windows))]
    if let Some((_, name)) = parse_shm_pubsub_overflow_frame(raw) {
        let _ = crate::shm::shm_unlink_named(name);
    }
    #[cfg(not(any(unix, windows)))]
    let _ = raw;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pubsub_message_codec_round_trips_large_payloads() {
        let cases: [(&str, usize, Option<&str>); 5] = [
            ("orders.created", 0, None),
            ("orders.created", 64, Some("idem-1")),
            ("\u{0}rt:/live:room-1", 5 * 1024, None),
            ("t", 100 * 1024, Some("k")),
            ("", 3 * 1024 * 1024, None),
        ];
        for (topic, size, key) in cases {
            let payload: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            let message =
                encode_pubsub_message(topic, &payload, key, MAX_PUBSUB_MESSAGE_BYTES).unwrap();
            assert_eq!(
                message.len(),
                4 + topic.len() + key.map_or(0, str::len) + size
            );
            assert_eq!(
                decode_pubsub_message(&message),
                Some((topic, payload.as_slice(), key))
            );
        }
    }

    #[test]
    fn pubsub_message_codec_rejects_oversized_fields_and_malformed_bodies() {
        let long = "x".repeat(u16::MAX as usize + 1);
        assert_eq!(
            encode_pubsub_message(&long, b"p", None, MAX_PUBSUB_MESSAGE_BYTES),
            Err(PubSubMessageError::FieldTooLong(long.len()))
        );
        assert_eq!(
            encode_pubsub_message("t", b"p", Some(&long), MAX_PUBSUB_MESSAGE_BYTES),
            Err(PubSubMessageError::FieldTooLong(long.len()))
        );
        let at_limit = &long[1..];
        assert!(
            encode_pubsub_message(at_limit, b"p", Some(at_limit), MAX_PUBSUB_MESSAGE_BYTES).is_ok()
        );
        let fits = vec![0_u8; MAX_PUBSUB_MESSAGE_BYTES - 5];
        assert!(encode_pubsub_message("t", &fits, None, MAX_PUBSUB_MESSAGE_BYTES).is_ok());
        let over = vec![0_u8; MAX_PUBSUB_MESSAGE_BYTES - 4];
        assert_eq!(
            encode_pubsub_message("t", &over, None, MAX_PUBSUB_MESSAGE_BYTES),
            Err(PubSubMessageError::TooLarge {
                len: MAX_PUBSUB_MESSAGE_BYTES + 1,
                max: MAX_PUBSUB_MESSAGE_BYTES,
            })
        );

        let malformed: [&[u8]; 5] = [
            &[],
            &[1, 0, 0],
            &[5, 0, 0, 0, b't'],
            &[1, 0, 4, 0, b't', b'k'],
            &[1, 0, 0, 0, 0xFF],
        ];
        for raw in malformed {
            assert_eq!(decode_pubsub_message(raw), None);
        }
    }

    #[test]
    fn shm_pubsub_channel_frame_preserves_inline_fast_path_up_to_256_bytes() {
        let exact_inline_payload = vec![b'z'; crate::broker::CHAN_MAX_PAYLOAD_BYTES - 5];
        let cases: [(&str, &[u8], Option<&str>); 3] = [
            ("", b"empty-topic", None),
            ("orders.created", b"{\"id\":1}", Some("k-1")),
            ("t", &exact_inline_payload, None),
        ];
        for (topic, payload, key) in cases {
            let expected =
                encode_pubsub_message(topic, payload, key, crate::broker::CHAN_MAX_PAYLOAD_BYTES)
                    .unwrap();
            let frame = encode_shm_pubsub_channel_frame(topic, payload, key).unwrap();
            assert_eq!(frame, expected);
            assert!(!frame.starts_with(SHM_PUBSUB_OVERFLOW_MAGIC));
            assert_eq!(
                decode_shm_pubsub_channel_frame(&frame),
                Some((topic.to_owned(), payload.to_vec(), key.map(str::to_owned),))
            );
            unlink_shm_pubsub_overflow_frame(&frame);
        }
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn shm_pubsub_channel_frame_overflow_round_trips_and_unlinks_segment() {
        let boundary_payload: Vec<u8> = (0..(crate::broker::CHAN_MAX_PAYLOAD_BYTES - 4))
            .map(|i| (i % 251) as u8)
            .collect();
        let one_kib: Vec<u8> = (0..1024).map(|i| (i % 239) as u8).collect();
        let sixty_four_kib: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();

        let cases: [(&str, &[u8], Option<&str>); 3] = [
            ("t", &boundary_payload, None),
            ("orders.bulk", &one_kib, Some("idem-1k")),
            ("", &sixty_four_kib, None),
        ];

        for (topic, payload, key) in cases {
            let frame = encode_shm_pubsub_channel_frame(topic, payload, key).unwrap();
            assert!(frame.len() <= crate::broker::CHAN_MAX_PAYLOAD_BYTES);
            assert!(frame.starts_with(SHM_PUBSUB_OVERFLOW_MAGIC));
            let (encoded_len, region_name) = parse_shm_pubsub_overflow_frame(&frame).unwrap();
            let region_name = region_name.to_owned();
            assert_eq!(
                encoded_len,
                4 + topic.len() + key.map_or(0, str::len) + payload.len()
            );

            let decoded = decode_shm_pubsub_channel_frame(&frame);
            assert_eq!(
                decoded,
                Some((topic.to_owned(), payload.to_vec(), key.map(str::to_owned),))
            );

            assert!(crate::shm::ShmRegion::open_named(&region_name, encoded_len).is_err());
            assert_eq!(decode_shm_pubsub_channel_frame(&frame), None);
        }
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn shm_pubsub_channel_frame_unlink_cleans_up_and_rejects_malformed_frames() {
        let payload = vec![b'p'; 1024];
        let frame = encode_shm_pubsub_channel_frame("orders", &payload, Some("k")).unwrap();
        let (encoded_len, name) = parse_shm_pubsub_overflow_frame(&frame).unwrap();
        let name = name.to_owned();
        assert!(crate::shm::ShmRegion::open_named(&name, encoded_len).is_ok());
        unlink_shm_pubsub_overflow_frame(&frame);
        assert!(crate::shm::ShmRegion::open_named(&name, encoded_len).is_err());
        assert_eq!(decode_shm_pubsub_channel_frame(&frame), None);

        unlink_shm_pubsub_overflow_frame(&[]);
        unlink_shm_pubsub_overflow_frame(SHM_PUBSUB_OVERFLOW_MAGIC);

        let too_big = vec![0_u8; MAX_PUBSUB_MESSAGE_BYTES];
        assert!(matches!(
            encode_shm_pubsub_channel_frame("t", &too_big, None),
            Err(PubSubMessageError::TooLarge { .. })
        ));

        let mut bad_zero_len = Vec::new();
        bad_zero_len.extend_from_slice(SHM_PUBSUB_OVERFLOW_MAGIC);
        bad_zero_len.extend_from_slice(&0_u32.to_le_bytes());
        bad_zero_len.extend_from_slice(&4_u16.to_le_bytes());
        bad_zero_len.extend_from_slice(b"/bad");
        assert_eq!(decode_shm_pubsub_channel_frame(&bad_zero_len), None);

        let mut bad_utf8 = Vec::new();
        bad_utf8.extend_from_slice(SHM_PUBSUB_OVERFLOW_MAGIC);
        bad_utf8.extend_from_slice(&512_u32.to_le_bytes());
        bad_utf8.extend_from_slice(&2_u16.to_le_bytes());
        bad_utf8.extend_from_slice(&[0xFF, 0xFE]);
        assert_eq!(decode_shm_pubsub_channel_frame(&bad_utf8), None);
    }

    #[test]
    fn arrow_shm_ref_codec_round_trips_and_rejects_malformed_frames() {
        let frame = ArrowShmRefFrame {
            payload_offset: 16,
            payload_len: 104 * 1024 * 1024,
            unlink_on_open: true,
            shm_name: "/vtb-arrow-01".to_owned(),
        };
        let encoded = encode_arrow_shm_ref(&frame).unwrap();
        assert_eq!(
            encoded.len(),
            ARROW_SHM_REF_HEADER_BYTES + frame.shm_name.len()
        );
        assert_eq!(decode_arrow_shm_ref(&encoded).unwrap(), frame);

        let no_unlink = ArrowShmRefFrame {
            payload_offset: 0,
            payload_len: 0,
            unlink_on_open: false,
            shm_name: "/tmp/vtb-zero".to_owned(),
        };
        let encoded_zero = encode_arrow_shm_ref(&no_unlink).unwrap();
        assert_eq!(decode_arrow_shm_ref(&encoded_zero).unwrap(), no_unlink);

        // Encode rejections
        assert_eq!(
            encode_arrow_shm_ref(&ArrowShmRefFrame {
                payload_offset: 0,
                payload_len: 10,
                unlink_on_open: true,
                shm_name: String::new(),
            }),
            Err(ArrowShmRefError::EmptyName)
        );
        assert_eq!(
            encode_arrow_shm_ref(&ArrowShmRefFrame {
                payload_offset: u64::MAX,
                payload_len: 1,
                unlink_on_open: true,
                shm_name: "/vtb-ovf".to_owned(),
            }),
            Err(ArrowShmRefError::RangeOverflow)
        );
        assert_eq!(
            encode_arrow_shm_ref(&ArrowShmRefFrame {
                payload_offset: 0,
                payload_len: 1,
                unlink_on_open: true,
                shm_name: "a".repeat(u16::MAX as usize + 1),
            }),
            Err(ArrowShmRefError::NameTooLong(u16::MAX as usize + 1))
        );

        // Decode rejections: truncated, bad magic, bad version, unknown flags, zero name, trailing, invalid UTF-8, overflow
        assert_eq!(
            decode_arrow_shm_ref(&encoded[..ARROW_SHM_REF_HEADER_BYTES - 1]),
            Err(ArrowShmRefError::Truncated)
        );
        assert_eq!(
            decode_arrow_shm_ref(&encoded[..encoded.len() - 1]),
            Err(ArrowShmRefError::Truncated)
        );

        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert_eq!(
            decode_arrow_shm_ref(&bad_magic),
            Err(ArrowShmRefError::BadMagic)
        );

        let mut bad_version = encoded.clone();
        bad_version[4..6].copy_from_slice(&2u16.to_le_bytes());
        assert_eq!(
            decode_arrow_shm_ref(&bad_version),
            Err(ArrowShmRefError::UnsupportedVersion(2))
        );

        let mut bad_flags = encoded.clone();
        bad_flags[6..8].copy_from_slice(&0x0002u16.to_le_bytes());
        assert_eq!(
            decode_arrow_shm_ref(&bad_flags),
            Err(ArrowShmRefError::InvalidFlags(0x0002))
        );

        let mut zero_name = encoded[..ARROW_SHM_REF_HEADER_BYTES].to_vec();
        zero_name[24..26].copy_from_slice(&0u16.to_le_bytes());
        assert_eq!(
            decode_arrow_shm_ref(&zero_name),
            Err(ArrowShmRefError::EmptyName)
        );

        let mut trailing = encoded.clone();
        trailing.push(0);
        assert_eq!(
            decode_arrow_shm_ref(&trailing),
            Err(ArrowShmRefError::TrailingBytes)
        );

        let mut invalid_utf8 = encoded.clone();
        let last = invalid_utf8.len() - 1;
        invalid_utf8[last] = 0xFF;
        assert_eq!(
            decode_arrow_shm_ref(&invalid_utf8),
            Err(ArrowShmRefError::InvalidUtf8)
        );

        let mut range_ovf = encoded;
        range_ovf[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
        range_ovf[16..24].copy_from_slice(&16u64.to_le_bytes());
        assert_eq!(
            decode_arrow_shm_ref(&range_ovf),
            Err(ArrowShmRefError::RangeOverflow)
        );

        // Invalid shm_name rejections on both encode and decode
        let over_posix = format!("/{}", "a".repeat(crate::shm::SHM_NAME_MAX_LEN));
        let over_tmp = format!("/tmp/vtb-{}", "b".repeat(250));
        for bad_name in [
            "/",
            "/.",
            "/..",
            "/a/b",
            "/vtb\0bad",
            "/vtb\nbad",
            "/vtb bad",
            "/tmp/other-1",
            "/tmp/vtb-",
            "/tmp/vtb-.",
            "/tmp/vtb-..",
            "/tmp/vtb-a/b",
            "relative-name",
            over_posix.as_str(),
            over_tmp.as_str(),
        ] {
            assert_eq!(
                encode_arrow_shm_ref(&ArrowShmRefFrame {
                    payload_offset: 16,
                    payload_len: 32,
                    unlink_on_open: true,
                    shm_name: bad_name.to_owned(),
                }),
                Err(ArrowShmRefError::InvalidName),
                "encode should reject {bad_name:?}"
            );
            let mut raw = Vec::with_capacity(ARROW_SHM_REF_HEADER_BYTES + bad_name.len());
            raw.extend_from_slice(&ARROW_SHM_REF_MAGIC);
            raw.extend_from_slice(&ARROW_SHM_REF_VERSION.to_le_bytes());
            raw.extend_from_slice(&ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN.to_le_bytes());
            raw.extend_from_slice(&16u64.to_le_bytes());
            raw.extend_from_slice(&32u64.to_le_bytes());
            raw.extend_from_slice(&(bad_name.len() as u16).to_le_bytes());
            raw.extend_from_slice(bad_name.as_bytes());
            assert_eq!(
                decode_arrow_shm_ref(&raw),
                Err(ArrowShmRefError::InvalidName),
                "decode should reject {bad_name:?}"
            );
        }
    }
}
