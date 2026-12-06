pub const FLAG_STREAMING: u16 = 1 << 0;
pub const FLAG_FINAL: u16 = 1 << 1;
pub const FLAG_ERROR: u16 = 1 << 2;
pub const FLAG_COMPRESSED: u16 = 1 << 3;
pub const FLAG_HEADERS_SENT: u16 = 1 << 4;
pub const FLAG_TRAILERS: u16 = 1 << 5;
/// Stream frame carries an ingress SSE hub topic operation; `request_id` and `status` are zero.
pub const FLAG_SSE_PUBLISH: u16 = 1 << 6;
/// First-and-final stream frame that completes `request_id` with an ingress SSE hub subscription.
pub const FLAG_SSE_ATTACH: u16 = 1 << 7;

/// Reserved stream request id that carries worker pub/sub publications to the ingress.
pub const PUBSUB_STREAM_ID: u64 = u64::MAX - 1;

/// Largest encoded `PUBSUB_STREAM_ID` message; ingress readers drop larger reassembled messages.
pub const MAX_PUBSUB_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Why [`encode_pubsub_message`] refused a publication.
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
}

/// Encode `[topic_len: u16 LE][key_len: u16 LE][topic][key][payload]` for a pub/sub transport.
///
/// The same layout travels on `PUBSUB_STREAM_ID` (pass [`MAX_PUBSUB_MESSAGE_BYTES`]) and on the
/// shared-memory broker channel (pass [`crate::broker::CHAN_MAX_PAYLOAD_BYTES`]). Refuses a topic
/// or idempotency key over `u16::MAX` bytes and a message over `max_len`, which the reader would
/// drop.
pub fn encode_pubsub_message(
    topic: &str,
    payload: &[u8],
    idempotency_key: Option<&str>,
    max_len: usize,
) -> Result<Vec<u8>, PubSubMessageError> {
    let topic_bytes = topic.as_bytes();
    let key_bytes = idempotency_key.map(str::as_bytes).unwrap_or(&[]);
    if topic_bytes.len() > u16::MAX as usize {
        return Err(PubSubMessageError::FieldTooLong(topic_bytes.len()));
    }
    if key_bytes.len() > u16::MAX as usize {
        return Err(PubSubMessageError::FieldTooLong(key_bytes.len()));
    }
    let total = 4usize
        .saturating_add(topic_bytes.len())
        .saturating_add(key_bytes.len())
        .saturating_add(payload.len());
    if total > max_len {
        return Err(PubSubMessageError::TooLarge {
            len: total,
            max: max_len,
        });
    }
    let mut message = Vec::with_capacity(total);
    message.extend_from_slice(&(topic_bytes.len() as u16).to_le_bytes());
    message.extend_from_slice(&(key_bytes.len() as u16).to_le_bytes());
    message.extend_from_slice(topic_bytes);
    message.extend_from_slice(key_bytes);
    message.extend_from_slice(payload);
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
}
