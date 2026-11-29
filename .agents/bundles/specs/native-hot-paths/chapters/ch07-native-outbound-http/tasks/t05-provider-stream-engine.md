---
type: Task
id: native-hot-paths:ch07:t05
chapter_id: ch07-native-outbound-http
title: Provider stream engine and ollama_ndjson
description: Add the Rust provider stream driver with a bounded delta queue, cancellation, and error mapping, plus the first dialect, ollama_ndjson.
status: draft
state: completed
priority: high
verification_strategy: Rust tests against a loopback chunked server
worksheet_format: full
depends_on: ["native-hot-paths:ch07:t03"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/rs/vertebra-core/src/outbound/client.rs
  - src/rs/vertebra-core/src/outbound/lines.rs
  - src/py/vertebra/agent/providers/ollama.py
  - src/py/vertebra/agent/providers/chat.py
  - src/py/tests/unit/agent/test_provider_chat.py
files:
  - src/rs/vertebra-core/src/outbound/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/stream.rs
  - src/rs/vertebra-core/src/outbound/provider/ollama.rs
tests:
  - src/rs/vertebra-core/src/outbound/provider/stream.rs
  - src/rs/vertebra-core/src/outbound/provider/ollama.rs
estimated_loc: 520
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.2, 2.6, 2.7, 2.8
tags: [rust, providers, streaming]
---
# t05 — Provider stream engine and ollama_ndjson

## Objective & Scope Boundary

Implement `outbound::provider` from chapter spec section 2.2: `Dialect`, `Framing`, `Delta`, `ToolCall`, `Usage`, `Summary`, `DialectState`, `Flow`, `ProviderError`, `ProviderStreamOptions`, `ProviderStreamHandle`, and `Batch`. [^chapter-spec] Implement the `ollama_ndjson` dialect. `Dialect` starts with the single variant `OllamaNdjson`; each later dialect task adds its variant, its `parse` name, its `framing` arm, and its `state` arm.

## Bounded Read Manifest

- `ollama.py::OllamaProvider.stream_chat` and `_tool_call`: the behavior to port.
- `chat.py::_token_count`: non-negative exact integers only.
- `test_provider_chat.py`: Ollama cases and fixtures.
- `client.rs`: `OutboundClient::open`, `StreamingResponse::chunk`, `OutboundError`.

## Symbol & Signature Contracts

`provider/mod.rs`:

- Types from the spec. `impl Dialect { pub fn state(self, variant: Option<&str>) -> Result<Box<dyn DialectState>, ProviderError> }`.
- `pub(crate) fn token_count(value: &serde_json::Value) -> Option<u64>` rejects booleans, floats, and negatives.
- `pub(crate) fn json_object_bytes(raw: &RawValue) -> Result<Vec<u8>, ProviderError>` verifies the first non-space byte is `{`.

`provider/stream.rs`:

- `struct Shared { state: Mutex<Queue>, ready: Notify, drained: Notify, closed: AtomicBool }` and `struct Queue { deltas: Vec<Delta>, buffered: usize, first_pending: bool, started: bool, outcome: Option<Result<Summary, ProviderError>> }`.
- `ProviderStreamHandle::start` spawns one reader task on `runtime` and stores its `AbortHandle`.
- Reader task: `client.open(request)`; a status outside 200–299 sets `outcome = Err(Status(code))` without reading the body. Otherwise it loops on `chunk()`, feeds the framing decoder for `dialect.framing()`, calls `DialectState::on_event` per event into a local `Vec<Delta>`, then locks once per chunk to append and calls `ready.notify_one()`.
- The first non-empty chunk sets `first_pending`; `try_take` moves it into `Batch.first` once.
- NDJSON framing passes each non-blank line as `on_event(None, line, ..)`. Event-stream framing passes `event = Some(event_type)` for events; exception messages are handled by the dialect through `event = Some(":exception:<type>")`.
- When `buffered >= max_buffered_bytes` the reader awaits `drained`.
- On `Flow::Terminal` the reader stops reading, calls `finish`, stores the outcome, and drops the response. On end of body without terminal it calls `finish`, which returns the dialect's "ended without" error.
- `try_take` returns `None` when no delta, no pending first flag, and no outcome is queued. A first chunk that holds only comments still yields one batch with `first` set and no deltas. `wait` loops on `ready.notified()` until `try_take` returns a batch. After the outcome is delivered, further calls return `Err(Stream("Provider stream is finished"))`.
- `close` sets `closed`, aborts the reader, stores `Err(Transport(Closed))` if no outcome exists, and wakes waiters. `Drop` calls `close`.
- `impl From<FrameError> for ProviderError` and `impl From<OutboundError> for ProviderError`.

`provider/ollama.rs`: `pub(super) struct OllamaState` implementing `DialectState`.

- Per line: parse `{ error, model, message: { thinking, content, tool_calls }, done, done_reason, prompt_eval_count, eval_count, prompt_eval_cached_count }` with borrowed strings and `RawValue` tool calls.
- A non-object line or a non-null `error` returns `Stream("Ollama returned a stream error")`.
- Non-empty `content` pushes `Delta { kind: Text }`. `thinking` is collected and not emitted, as today.
- `done: true` returns `Flow::Terminal`.
- `finish`: without a done frame returns `Stream("Ollama stream ended without a done frame")`. `complete` is true when `done_reason` is absent, `stop`, or `tool_calls`. Tool calls are built only when complete: name must be a non-empty string, arguments a JSON object, and a missing id becomes `ollama-<16 hex>` from `getrandom`. Invalid calls return `Stream("Ollama returned an invalid tool call")`; duplicate ids return `Stream("Ollama returned duplicate tool call IDs")`.
- `replay` is `{"thinking": ..., "tool_calls": [...]}` with the native call objects byte-exact, only when complete and non-empty.
- `usage` needs both counts; `cached_input_tokens` is zero when it exceeds `input_tokens`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| HTTP 429 | First batch outcome `Err(Status(429))`; body unread |
| Connect failure | `Err(Transport(Connect))` |
| Stall past `read_timeout` | `Err(Transport(Timeout))` |
| NDJSON line over `max_frame_bytes` | `Err(Frame(LineTooLarge))` |
| Consumer never drains | Reader pauses at `max_buffered_bytes`; memory stays bounded |
| `close` during `wait` | `wait` returns `Err(Transport(Closed))` |
| Server keeps sending after terminal | Unread; connection dropped |
| Deltas and terminal arrive in one chunk | One batch with deltas and outcome |

## Public-Seam Test Blueprint

`#[tokio::test]` functions using `outbound::testing::serve`:

- `stream_delivers_all_ready_deltas_in_one_batch` — server writes 50 lines in one chunk; one `wait` returns 50 deltas.
- `stream_paced_lines_arrive_one_batch_each`.
- `first_flag_is_set_once`.
- `status_error_skips_body`, `connect_error_is_transport`, `read_timeout_is_transport_timeout`.
- `oversize_line_is_frame_error`.
- `backpressure_pauses_reader` — small `max_buffered_bytes`; server write blocks until a take.
- `close_aborts_reader_and_server_sees_disconnect`.
- `drop_handle_releases_permit` — `max_connections = 1`; a second stream opens after drop.
- `ollama_text_thinking_and_tool_calls` — fixture from `test_provider_chat.py`; asserts summary fields and replay JSON.
- `ollama_error_frame`, `ollama_missing_done`, `ollama_unsuccessful_done_reason_has_no_calls`, `ollama_cached_tokens_clamped`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::provider
```

## Acceptance Criteria

- All listed tests pass.
- The reader takes the queue lock once per network chunk, not once per delta.
- No delta text is copied more than once between the network buffer and `Delta.text`.
- A stream that is dropped or closed leaves no Tokio task and no permit behind.

## Notes & Discoveries

- Implemented the driver and `ollama_ndjson`. `DialectState` gains two default methods, `reads_error_body` and `error_status`, so the Bedrock dialect reads a non-2xx body without special cases in the driver.
- `try_take` delivers queued deltas before a terminal error (the error stays queued for the next take) so Python never loses visible text that preceded a stream error.
- `Summary` gains `continuation_token: Option<String>` (used by the Gemini dialects, t11).
- All seven dialect state machines were written in this pass; their files are owned by t07-t11.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2, 2.6, 2.7, and 2.8.
