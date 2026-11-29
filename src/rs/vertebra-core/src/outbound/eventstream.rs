//! AWS `application/vnd.amazon.eventstream` message decoding.

use super::lines::FrameError;

const PRELUDE_LEN: usize = 12;
const MIN_MESSAGE_LEN: usize = 16;

/// One decoded event-stream message. Header values borrow from the decoder input.
#[derive(Debug, PartialEq, Eq)]
pub struct EventStreamMessage<'a> {
    pub message_type: &'a str,
    pub event_type: &'a str,
    pub exception_type: &'a str,
    pub payload: &'a [u8],
}

/// Incremental event-stream decoder with a per-message size bound.
pub struct EventStreamDecoder {
    buffer: Vec<u8>,
    max_frame_bytes: usize,
}

fn be_u32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn checked_total(prelude: &[u8], max_frame_bytes: usize) -> Result<usize, FrameError> {
    let total = be_u32(&prelude[0..4]) as usize;
    let headers = be_u32(&prelude[4..8]) as usize;
    if crc32fast::hash(&prelude[..8]) != be_u32(&prelude[8..12]) {
        return Err(FrameError::ChecksumMismatch);
    }
    if !(MIN_MESSAGE_LEN..=max_frame_bytes).contains(&total) || headers > total - MIN_MESSAGE_LEN {
        return Err(FrameError::InvalidPrelude);
    }
    Ok(total)
}

fn parse_message(message: &[u8]) -> Result<EventStreamMessage<'_>, FrameError> {
    let total = message.len();
    let headers_len = be_u32(&message[4..8]) as usize;
    if crc32fast::hash(&message[..total - 4]) != be_u32(&message[total - 4..]) {
        return Err(FrameError::ChecksumMismatch);
    }
    let headers = &message[PRELUDE_LEN..PRELUDE_LEN + headers_len];
    let payload = &message[PRELUDE_LEN + headers_len..total - 4];
    let mut parsed = EventStreamMessage {
        message_type: "",
        event_type: "",
        exception_type: "",
        payload,
    };
    let mut pos = 0;
    while pos < headers.len() {
        let name_len = headers[pos] as usize;
        pos += 1;
        let name = headers
            .get(pos..pos + name_len)
            .ok_or(FrameError::InvalidPrelude)?;
        pos += name_len;
        let value_type = *headers.get(pos).ok_or(FrameError::InvalidPrelude)?;
        pos += 1;
        let fixed = match value_type {
            0 | 1 => Some(0),
            2 => Some(1),
            3 => Some(2),
            4 => Some(4),
            5 | 8 => Some(8),
            9 => Some(16),
            6 | 7 => None,
            _ => return Err(FrameError::InvalidPrelude),
        };
        let value = match fixed {
            Some(len) => headers
                .get(pos..pos + len)
                .ok_or(FrameError::InvalidPrelude)?,
            None => {
                let prefix = headers
                    .get(pos..pos + 2)
                    .ok_or(FrameError::InvalidPrelude)?;
                let len = u16::from_be_bytes([prefix[0], prefix[1]]) as usize;
                pos += 2;
                headers
                    .get(pos..pos + len)
                    .ok_or(FrameError::InvalidPrelude)?
            }
        };
        pos += value.len();
        if value_type == 7 {
            let text = std::str::from_utf8(value).map_err(|_| FrameError::InvalidPrelude)?;
            match name {
                b":message-type" => parsed.message_type = text,
                b":event-type" => parsed.event_type = text,
                b":exception-type" => parsed.exception_type = text,
                _ => {}
            }
        }
    }
    Ok(parsed)
}

impl EventStreamDecoder {
    /// A decoder that rejects messages larger than `max_frame_bytes`.
    pub fn new(max_frame_bytes: usize) -> Self {
        Self {
            buffer: Vec::new(),
            max_frame_bytes,
        }
    }

    /// Feed one chunk and call `sink` once per complete message.
    pub fn feed(
        &mut self,
        chunk: &[u8],
        sink: &mut impl FnMut(EventStreamMessage<'_>) -> Result<(), FrameError>,
    ) -> Result<(), FrameError> {
        let mut input = chunk;
        if !self.buffer.is_empty() {
            {
                if self.buffer.len() < PRELUDE_LEN {
                    let need = PRELUDE_LEN - self.buffer.len();
                    let take = need.min(input.len());
                    self.buffer.extend_from_slice(&input[..take]);
                    input = &input[take..];
                    if self.buffer.len() < PRELUDE_LEN {
                        return Ok(());
                    }
                }
                let total = checked_total(&self.buffer[..PRELUDE_LEN], self.max_frame_bytes)?;
                let need = total - self.buffer.len();
                let take = need.min(input.len());
                self.buffer.extend_from_slice(&input[..take]);
                input = &input[take..];
                if self.buffer.len() < total {
                    return Ok(());
                }
                let message = std::mem::take(&mut self.buffer);
                sink(parse_message(&message)?)?;
            }
        }
        while input.len() >= PRELUDE_LEN {
            let total = checked_total(&input[..PRELUDE_LEN], self.max_frame_bytes)?;
            if input.len() < total {
                break;
            }
            sink(parse_message(&input[..total])?)?;
            input = &input[total..];
        }
        if !input.is_empty() {
            if input.len() >= PRELUDE_LEN {
                let total = checked_total(&input[..PRELUDE_LEN], self.max_frame_bytes)?;
                self.buffer.reserve(total);
            }
            self.buffer.extend_from_slice(input);
        }
        Ok(())
    }

    /// Report a message cut off by the end of input.
    pub fn finish(&mut self) -> Result<(), FrameError> {
        if self.buffer.is_empty() {
            Ok(())
        } else {
            Err(FrameError::Truncated)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbound::testing::{event_message, exception_message};

    type Decoded = (String, String, String, Vec<u8>);

    fn decode(chunks: &[&[u8]], limit: usize) -> Result<Vec<Decoded>, FrameError> {
        let mut decoder = EventStreamDecoder::new(limit);
        let mut out = Vec::new();
        for chunk in chunks {
            decoder.feed(chunk, &mut |m| {
                out.push((
                    m.message_type.to_string(),
                    m.event_type.to_string(),
                    m.exception_type.to_string(),
                    m.payload.to_vec(),
                ));
                Ok(())
            })?;
        }
        decoder.finish()?;
        Ok(out)
    }

    #[test]
    fn eventstream_round_trip() {
        let mut bytes = event_message("contentBlockDelta", br#"{"a":1}"#);
        bytes.extend(exception_message(
            "throttlingException",
            br#"{"message":"slow"}"#,
        ));
        let out = decode(&[&bytes], 1 << 20).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].0, "event");
        assert_eq!(out[0].1, "contentBlockDelta");
        assert_eq!(out[0].3, br#"{"a":1}"#);
        assert_eq!(out[1].0, "exception");
        assert_eq!(out[1].2, "throttlingException");
    }

    #[test]
    fn eventstream_split_at_every_offset() {
        let bytes = event_message("messageStop", br#"{"stopReason":"end_turn"}"#);
        let whole = decode(&[&bytes], 1 << 20).unwrap();
        for split in 0..=bytes.len() {
            let (a, b) = bytes.split_at(split);
            assert_eq!(decode(&[a, b], 1 << 20).unwrap(), whole, "split {split}");
        }
        let bytes_two = [bytes.clone(), bytes.clone()].concat();
        for split in 0..=bytes_two.len() {
            let (a, b) = bytes_two.split_at(split);
            assert_eq!(decode(&[a, b], 1 << 20).unwrap().len(), 2);
        }
    }

    #[test]
    fn eventstream_bad_prelude_crc() {
        let mut bytes = event_message("x", b"{}");
        bytes[9] ^= 0xff;
        assert_eq!(
            decode(&[&bytes], 1 << 20),
            Err(FrameError::ChecksumMismatch)
        );
    }

    #[test]
    fn eventstream_bad_message_crc() {
        let mut bytes = event_message("x", b"{}");
        let last = bytes.len() - 5;
        bytes[last] ^= 0xff;
        assert_eq!(
            decode(&[&bytes], 1 << 20),
            Err(FrameError::ChecksumMismatch)
        );
    }

    #[test]
    fn eventstream_oversize_total() {
        let bytes = event_message("x", &[b'a'; 100]);
        assert_eq!(decode(&[&bytes[..20]], 32), Err(FrameError::InvalidPrelude));
    }

    #[test]
    fn eventstream_truncated() {
        let bytes = event_message("x", b"{}");
        assert_eq!(
            decode(&[&bytes[..bytes.len() - 1]], 1 << 20),
            Err(FrameError::Truncated)
        );
    }
}
