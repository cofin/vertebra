---
type: Task
id: native-hot-paths:ch07:t02
chapter_id: ch07-native-outbound-http
title: Line, SSE, and event-stream framing
description: Add incremental WHATWG line splitting, SSE event assembly, and AWS event-stream message decoding with frame bounds in vertebra_core::outbound.
status: draft
state: completed
priority: high
verification_strategy: Rust unit and property tests on byte chunks
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t01"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/rs/vertebra-http/src/sse.rs
  - src/py/vertebra/agent/providers/_http.py
  - src/py/tests/unit/agent/test_provider_transport.py
files:
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/outbound/mod.rs
  - src/rs/vertebra-core/src/outbound/lines.rs
  - src/rs/vertebra-core/src/outbound/eventstream.rs
tests:
  - src/rs/vertebra-core/src/outbound/lines.rs
  - src/rs/vertebra-core/src/outbound/eventstream.rs
estimated_loc: 380
plan_revision: 1
plan_commit: null
commit: 26cd2ccd
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.2, 2.8, 2.11
tags: [rust, sse, framing]
---
# t02 — Line, SSE, and event-stream framing

## Objective & Scope Boundary

Implement `LineSplitter`, `SseDecoder`, `EventStreamDecoder`, `EventStreamMessage`, and `FrameError` from chapter spec section 2.2. [^chapter-spec] The decoders are pure byte state machines with no I/O. `vertebra-http/src/sse.rs` is read for its grammar and is not edited.

## Bounded Read Manifest

- `sse.rs::split_whatwg_lines`: the `\r\n`, `\r`, `\n` grammar to port to incremental input.
- `_http.py::iter_provider_lines` and `iter_sse`: BOM handling, the CR-then-LF split across chunks, the size check on unterminated lines, and the `data` size accounting.
- `test_provider_transport.py`: the four behaviors that must hold in Rust.

## Contracts & Edge Cases

- `LineSplitter::feed` calls the sink once per complete line with the line bytes, without the terminator. A line that lies inside one chunk is passed as a borrowed slice with no copy. Only a line that spans chunks is copied into `pending`.
- A chunk ending in `\r` sets `saw_cr`; a following chunk starting with `\n` consumes it without emitting an empty line.
- The first line drops a leading UTF-8 BOM, including a BOM split across chunks.
- `pending.len()` plus the unterminated tail above `max_frame_bytes` returns `FrameError::LineTooLarge` before more input is read.
- `finish` emits a non-empty unterminated tail as a final line. `SseDecoder` ignores that tail because an event needs a blank line.
- `SseDecoder`: a line starting with `:` is a comment. `field` is the text before the first `:`; one leading space of the value is dropped. `event` sets the name. `data` appends the value and a `\n`; the dispatched data omits the final `\n`. Other fields are ignored. A blank line dispatches when data was seen and always resets the event name. Data above `max_frame_bytes` returns `EventTooLarge`.
- The event name and data are passed as `Option<&str>` and `&[u8]`. Data is not validated as UTF-8 here; the JSON decoder validates it.
- `EventStreamDecoder`: message layout is total length `u32` BE, headers length `u32` BE, prelude CRC32, headers, payload, message CRC32. Check the prelude CRC first. Reject total length above `max_frame_bytes` or below 16 with `InvalidPrelude` before buffering. Verify the message CRC with `crc32fast`.
- Headers: name length `u8`, name, value type `u8`; type 7 is a string with `u16` BE length. Read `:message-type`, `:event-type`, and `:exception-type`; skip other types by their fixed or prefixed lengths (0 and 1 none, 2 one byte, 3 two, 4 four, 5 eight, 6 and 7 `u16` prefix, 8 eight, 9 sixteen). An unknown type returns `InvalidPrelude`.
- A message contained in one chunk is parsed from the borrowed slice. End of input inside a message returns `Truncated` from `finish`.
- Cargo: add `dep:crc32fast` to the `outbound-http` feature.

## Test Matrix

| Test | Input | Expect |
| --- | --- | --- |
| `splits_all_three_terminators` | `a\r\nb\rc\nd` | `a`, `b`, `c`, then `d` on finish |
| `crlf_split_across_chunks_is_one_break` | `x\r` then `\ny\n` | `x`, `y` |
| `bom_split_across_chunks_is_stripped` | `\xef`, `\xbb\xbfdata: \xc3`, `\xa9\r`, `\ndata: x\r`, `\r\n` | one SSE event, data `é\nx` |
| `oversize_unterminated_line_fails_early` | limit 16, `data: 01234` then `567890` | `LineTooLarge` on the second feed |
| `sse_joins_data_and_keeps_event_name` | the fixture from `test_provider_transport.py` | `("stream", '{"value":\n42}')`, `(None, "[DONE]")`; trailing unterminated event ignored |
| `sse_comment_and_unknown_fields_ignored` | `: ping`, `id: 1`, `retry: 5` | no events |
| `sse_event_over_limit` | many `data:` lines | `EventTooLarge` |
| `eventstream_round_trip` | encoder helper in the test module builds two messages | two messages with types and payloads |
| `eventstream_split_at_every_offset` | one message fed at each split point | identical message |
| `eventstream_bad_prelude_crc`, `eventstream_bad_message_crc`, `eventstream_oversize_total` | corrupted bytes | `ChecksumMismatch`, `ChecksumMismatch`, `InvalidPrelude` |
| `proptest_lines_match_reference` | random bytes, random chunking | same lines as a whole-buffer reference splitter |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::lines outbound::eventstream
```

## Acceptance Criteria

- All matrix tests pass, including the property test.
- No regex and no per-line heap allocation for lines contained in one chunk.
- Every bound is checked before the buffer grows past it.

## Notes & Discoveries

- Implemented as specified. The proptest compares against a whole-buffer reference splitter. `FrameError` lives in `lines.rs` and is re-exported from `outbound`.
- Event-stream fixtures (`event_stream_message`, `event_message`, `exception_message`) live in `outbound::testing` from the start, so t10 reuses them.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2, 2.8, and 2.11.
