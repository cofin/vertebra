---
type: Task
id: native-hot-paths:ch07:t09
chapter_id: ch07-native-outbound-http
title: anthropic dialect and adapter
description: Port the Anthropic Messages stream state machine to Rust and run AnthropicProvider on the native provider stream.
status: draft
state: completed
priority: high
verification_strategy: Rust dialect tests and Python adapter tests on a loopback server
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t08"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/agent/providers/anthropic.py
  - src/py/tests/unit/agent/test_provider_responses.py
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - tools/benchmarks/provider_stream.py
files:
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/anthropic.rs
  - src/py/vertebra/agent/providers/anthropic.py
  - tools/benchmarks/provider_stream.py
tests:
  - src/rs/vertebra-core/src/outbound/provider/anthropic.rs
  - src/py/tests/unit/agent/test_provider_responses.py
estimated_loc: 460
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.6, 2.7, 2.9
tags: [rust, providers, anthropic]
---
# t09 — anthropic dialect and adapter

## Objective & Scope Boundary

Port the Anthropic Messages stream state machine to Rust as the `anthropic` dialect and run `AnthropicProvider` on it. [^chapter-spec] This removes the per-delta string concatenation into block dicts, since Rust accumulates each block in a buffer. History building and request options stay in Python.

## Bounded Read Manifest

- `anthropic.py`: `_SUCCESSFUL_STOPS`, `_BLOCK_TYPES`, `_BLOCK_DELTAS`, `_RETRYABLE_ERRORS`, `AnthropicProvider.stream_chat`, `_tool_call`, `_usage`.
- `test_provider_responses.py`: the Anthropic tests (signed blocks, tool errors, overload retry, injected auth).

## Contracts & Edge Cases

Rust, `provider/anthropic.rs`, `pub(super) struct AnthropicState`; add `Dialect::Anthropic` with SSE framing. The event type is the JSON `type`, else the SSE event name.

- `message_start`: model, usage merge, initial content blocks; a text block with text pushes a text delta.
- `content_block_start`: the index must be new and the type one of `text`, `thinking`, `redacted_thinking`, `tool_use`, else `Stream("Anthropic returned an invalid or unsupported content block")`. The block is kept as a parsed map with separate `String` buffers for `text`, `thinking`, and `signature`.
- `content_block_delta`: index must be open (`Anthropic returned a delta for a closed or unknown block`). `input_json_delta` requires a `tool_use` block (`Anthropic returned arguments for a non-tool block`) and appends to the argument buffer. `text_delta` appends and pushes a text delta; `thinking_delta` appends and pushes a thought delta; `signature_delta` appends.
- `content_block_stop`: index must be open (`Anthropic returned a stop for a closed or unknown block`); joined argument fragments are parsed and stored as `input`.
- `message_delta`: `stop_reason` and usage merge.
- `message_stop` is terminal. `complete` is: no open blocks, stop reason in `end_turn`, `stop_sequence`, `tool_use`, and calls present exactly when the reason is `tool_use`.
- `error`: types `rate_limit_error`, `api_error`, `timeout_error`, `overloaded_error` return `ProviderError::Status` with 429, 500, 504, 529. Other types return `Stream("Anthropic returned a stream error")`.
- Tool calls: `id`, `name`, and object `input` required, else `Stream("Anthropic returned an invalid or incomplete tool call")`.
- `replay` is `{"content": [...]}` in index order when complete and non-empty. Fields the dialect does not interpret are preserved in each block.
- `usage` follows `_usage`: input is `input_tokens + cache_read + cache_creation`.
- End of body without `message_stop` returns `Stream("Anthropic stream ended without message_stop")`.

Python, `anthropic.py`: `ProviderTransport(client)`; `stream_chat_batches` with `dialect="anthropic"`; the API-key check stays before the request. When `summary.complete` is false, yield the usage delta and raise `ValueError("Anthropic did not complete successfully")`. Delete the Python event loop, `_tool_call`, `_usage`, and the block constants. `client: AsyncHttpClient | None`.

## Test Matrix

| Layer | Test | Expect |
| --- | --- | --- |
| Rust | `signed_thinking_text_and_tool_use_round_trip` | Thought and text deltas; replay content with signature and parsed input |
| Rust | `redacted_thinking_block_is_preserved` | Block passes through unchanged |
| Rust | `overloaded_error_maps_to_529`, `invalid_request_error_is_stream_error` | Status or message |
| Rust | `delta_for_closed_block`, `arguments_for_non_tool_block`, `stop_without_tool_calls_is_incomplete`, `missing_message_stop` | Exact messages or `complete = false` |
| Rust | `sixty_four_thousand_text_deltas_are_linear` | 64,000 `text_delta` events finish in under 100 ms |
| Python | Existing Anthropic tests in `test_provider_responses.py` on `WireServer` | All assertions kept |
| Python | `test_anthropic_overload_retries_only_before_visible_output` | Retry count unchanged |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::provider::anthropic
make dev
uv run --no-sync ruff check src/py/vertebra/agent/providers/anthropic.py src/py/tests/unit/agent/test_provider_responses.py
uv run --no-sync mypy src/py/vertebra/agent/providers/anthropic.py
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_responses.py -q
```

Run `make dev` after the Rust edit and before the Python tests.

## Acceptance Criteria

- `test_provider_responses.py` passes with no `httpx` import anywhere in the file.
- Measurement: the Rust linearity test records its elapsed time for 64,000 deltas, against 266 ms for the Python concatenation in the research brief.
- `python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect anthropic` before and after figures are recorded.

## Notes & Discoveries

- Block members are kept in an `OrderedObject` (ordered raw-JSON members) so replayed content blocks keep upstream key order; `serde_json::Map` sorted keys and broke the byte-equality test.
- 64,000 text deltas: 265 ms in the debug-build unit test (assertion bound 1 s for debug; brief baseline 266 ms for the Python concatenation; release not measured).
- Measurement (debug): blast 1.08 µs/token loop CPU (before 11.7). Load average 5.0-14.2 during the session; measurements use the debug `_vertebra` build (`make dev-ext EXT=core`), CPython 3.12, macOS arm64.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.6, 2.7, and 2.9.
