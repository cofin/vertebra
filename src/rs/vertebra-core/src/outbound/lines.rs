//! Incremental WHATWG line splitting and Server-Sent Events decoding.

/// Framing failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    #[error("line exceeds the size limit")]
    LineTooLarge,
    #[error("event exceeds the size limit")]
    EventTooLarge,
    #[error("invalid event-stream prelude")]
    InvalidPrelude,
    #[error("event-stream checksum mismatch")]
    ChecksumMismatch,
    #[error("stream ended inside a frame")]
    Truncated,
}

const BOM: &[u8] = b"\xef\xbb\xbf";

/// Splits bytes on `\r\n`, `\r`, and `\n` across chunk boundaries.
///
/// A line inside one chunk is passed to the sink as a borrowed slice. Only a line that spans
/// chunks is copied into `pending`.
pub struct LineSplitter {
    pending: Vec<u8>,
    saw_cr: bool,
    first: bool,
    max_frame_bytes: usize,
}

impl LineSplitter {
    /// A splitter whose lines may hold at most `max_frame_bytes` bytes.
    pub fn new(max_frame_bytes: usize) -> Self {
        Self {
            pending: Vec::new(),
            saw_cr: false,
            first: true,
            max_frame_bytes,
        }
    }

    fn emit(
        &mut self,
        line: &[u8],
        sink: &mut impl FnMut(&[u8]) -> Result<(), FrameError>,
    ) -> Result<(), FrameError> {
        let line = if self.first {
            self.first = false;
            line.strip_prefix(BOM).unwrap_or(line)
        } else {
            line
        };
        sink(line)
    }

    /// Feed one chunk and call `sink` once per complete line, without its terminator.
    pub fn feed(
        &mut self,
        chunk: &[u8],
        sink: &mut impl FnMut(&[u8]) -> Result<(), FrameError>,
    ) -> Result<(), FrameError> {
        if chunk.is_empty() {
            return Ok(());
        }
        let mut offset = 0;
        if self.saw_cr {
            self.saw_cr = false;
            if chunk.first() == Some(&b'\n') {
                offset = 1;
            }
        }
        while let Some(rel) = chunk[offset..]
            .iter()
            .position(|b| *b == b'\n' || *b == b'\r')
        {
            let end = offset + rel;
            let terminator = chunk[end];
            if self.pending.is_empty() {
                if end - offset > self.max_frame_bytes {
                    return Err(FrameError::LineTooLarge);
                }
                self.emit(&chunk[offset..end], sink)?;
            } else {
                if self.pending.len() + end - offset > self.max_frame_bytes {
                    return Err(FrameError::LineTooLarge);
                }
                let mut line = std::mem::take(&mut self.pending);
                line.extend_from_slice(&chunk[offset..end]);
                self.emit(&line, sink)?;
                line.clear();
                self.pending = line;
            }
            offset = end + 1;
            if terminator == b'\r' {
                if offset == chunk.len() {
                    self.saw_cr = true;
                } else if chunk[offset] == b'\n' {
                    offset += 1;
                }
            }
        }
        let tail = &chunk[offset..];
        if self.pending.len() + tail.len() > self.max_frame_bytes {
            return Err(FrameError::LineTooLarge);
        }
        self.pending.extend_from_slice(tail);
        Ok(())
    }

    /// Emit a non-empty unterminated tail as a final line.
    pub fn finish(
        &mut self,
        sink: &mut impl FnMut(&[u8]) -> Result<(), FrameError>,
    ) -> Result<(), FrameError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let line = std::mem::take(&mut self.pending);
        self.emit(&line, sink)
    }
}

/// Decodes complete SSE events from a byte stream.
pub struct SseDecoder {
    lines: LineSplitter,
    event: Option<String>,
    data: Vec<u8>,
    has_data: bool,
    max_frame_bytes: usize,
}

impl SseDecoder {
    /// A decoder whose lines and event data may hold at most `max_frame_bytes` bytes.
    pub fn new(max_frame_bytes: usize) -> Self {
        Self {
            lines: LineSplitter::new(max_frame_bytes),
            event: None,
            data: Vec::new(),
            has_data: false,
            max_frame_bytes,
        }
    }

    /// Feed one chunk and call `sink` with `(event name, data)` per complete event.
    pub fn feed(
        &mut self,
        chunk: &[u8],
        sink: &mut impl FnMut(Option<&str>, &[u8]) -> Result<(), FrameError>,
    ) -> Result<(), FrameError> {
        let Self {
            lines,
            event,
            data,
            has_data,
            max_frame_bytes,
        } = self;
        let limit = *max_frame_bytes;
        lines.feed(chunk, &mut |line| {
            if line.is_empty() {
                if *has_data {
                    data.pop();
                    sink(event.as_deref(), data)?;
                }
                *event = None;
                data.clear();
                *has_data = false;
                return Ok(());
            }
            if line[0] == b':' {
                return Ok(());
            }
            let (field, value) = match line.iter().position(|b| *b == b':') {
                Some(colon) => {
                    let value = &line[colon + 1..];
                    (&line[..colon], value.strip_prefix(b" ").unwrap_or(value))
                }
                None => (line, &b""[..]),
            };
            match field {
                b"event" => *event = Some(String::from_utf8_lossy(value).into_owned()),
                b"data" => {
                    if data.len() + value.len() + 1 > limit {
                        return Err(FrameError::EventTooLarge);
                    }
                    data.extend_from_slice(value);
                    data.push(b'\n');
                    *has_data = true;
                }
                _ => {}
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn split(chunks: &[&[u8]], limit: usize) -> Result<Vec<Vec<u8>>, FrameError> {
        let mut splitter = LineSplitter::new(limit);
        let mut out = Vec::new();
        for chunk in chunks {
            splitter.feed(chunk, &mut |line| {
                out.push(line.to_vec());
                Ok(())
            })?;
        }
        splitter.finish(&mut |line| {
            out.push(line.to_vec());
            Ok(())
        })?;
        Ok(out)
    }

    fn events(chunks: &[&[u8]], limit: usize) -> Result<Vec<(Option<String>, String)>, FrameError> {
        let mut decoder = SseDecoder::new(limit);
        let mut out = Vec::new();
        for chunk in chunks {
            decoder.feed(chunk, &mut |event, data| {
                out.push((
                    event.map(str::to_owned),
                    String::from_utf8_lossy(data).into_owned(),
                ));
                Ok(())
            })?;
        }
        Ok(out)
    }

    #[test]
    fn splits_all_three_terminators() {
        let lines = split(&[b"a\r\nb\rc\nd"], 64).unwrap();
        assert_eq!(
            lines,
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
        );
    }

    #[test]
    fn crlf_split_across_chunks_is_one_break() {
        let lines = split(&[b"x\r", b"\ny\n"], 64).unwrap();
        assert_eq!(lines, vec![b"x".to_vec(), b"y".to_vec()]);
    }

    #[test]
    fn bom_split_across_chunks_is_stripped() {
        let out = events(
            &[
                b"\xef",
                b"\xbb\xbfdata: \xc3",
                b"\xa9\r",
                b"\ndata: x\r",
                b"\r\n",
            ],
            64,
        )
        .unwrap();
        assert_eq!(out, vec![(None, "é\nx".to_string())]);
    }

    #[test]
    fn oversize_unterminated_line_fails_early() {
        let mut splitter = LineSplitter::new(16);
        let mut sink = |_: &[u8]| Ok(());
        splitter.feed(b"data: 01234", &mut sink).unwrap();
        assert_eq!(
            splitter.feed(b"567890", &mut sink),
            Err(FrameError::LineTooLarge)
        );
    }

    #[test]
    fn sse_joins_data_and_keeps_event_name() {
        let out = events(
            &[b"event: stream\ndata: {\"value\":\ndata: 42}\n\ndata: [DONE]\n\ndata: trailing"],
            1024,
        )
        .unwrap();
        assert_eq!(
            out,
            vec![
                (Some("stream".to_string()), "{\"value\":\n42}".to_string()),
                (None, "[DONE]".to_string()),
            ]
        );
    }

    #[test]
    fn empty_chunk_keeps_a_pending_carriage_return() {
        let mut splitter = LineSplitter::new(64);
        let mut lines: Vec<Vec<u8>> = Vec::new();
        let mut sink = |line: &[u8]| {
            lines.push(line.to_vec());
            Ok(())
        };
        for chunk in [&b"a\r"[..], b"", b"\nb\n"] {
            splitter.feed(chunk, &mut sink).unwrap();
        }
        splitter.finish(&mut sink).unwrap();
        assert_eq!(lines, vec![b"a".to_vec(), b"b".to_vec()]);
    }

    #[test]
    fn sse_comment_and_unknown_fields_ignored() {
        let out = events(&[b": ping\nid: 1\nretry: 5\n\n"], 64).unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn sse_event_over_limit() {
        let err = events(&[b"data: 0123456789\ndata: 0123456789\n\n"], 16).unwrap_err();
        assert_eq!(err, FrameError::EventTooLarge);
    }

    fn reference_lines(data: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let mut current = Vec::new();
        let mut i = 0;
        while i < data.len() {
            match data[i] {
                b'\r' => {
                    out.push(std::mem::take(&mut current));
                    if data.get(i + 1) == Some(&b'\n') {
                        i += 1;
                    }
                }
                b'\n' => out.push(std::mem::take(&mut current)),
                b => current.push(b),
            }
            i += 1;
        }
        if !current.is_empty() {
            out.push(current);
        }
        if let Some(first) = out.first_mut()
            && first.starts_with(BOM)
        {
            first.drain(..3);
        }
        out
    }

    proptest! {
        #[test]
        fn proptest_lines_match_reference(
            data in proptest::collection::vec(prop_oneof![Just(b'\r'), Just(b'\n'), Just(b'a'), any::<u8>()], 0..256),
            cuts in proptest::collection::vec(0usize..256, 0..8),
        ) {
            let mut points: Vec<usize> = cuts.into_iter().map(|c| c.min(data.len())).collect();
            points.push(0);
            points.push(data.len());
            points.sort_unstable();
            let chunks: Vec<&[u8]> = points.windows(2).map(|w| &data[w[0]..w[1]]).collect();
            let got = split(&chunks, 1 << 20).unwrap();
            prop_assert_eq!(got, reference_lines(&data));
        }
    }
}
