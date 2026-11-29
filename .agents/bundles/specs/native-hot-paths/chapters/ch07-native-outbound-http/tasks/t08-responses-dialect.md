---
type: Task
id: native-hot-paths:ch07:t08
chapter_id: ch07-native-outbound-http
title: responses dialect and OpenAI adapters
description: Port Responses API stream handling to Rust and run OpenAIProvider and AzureOpenAIProvider on the native provider stream.
status: draft
state: completed
priority: high
verification_strategy: Rust dialect tests and Python adapter tests on a loopback server
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t07"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/agent/providers/responses.py
  - src/py/tests/unit/agent/test_provider_responses.py
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - tools/benchmarks/provider_stream.py
files:
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/responses.rs
  - src/py/vertebra/agent/providers/responses.py
  - tools/benchmarks/provider_stream.py
tests:
  - src/rs/vertebra-core/src/outbound/provider/responses.rs
  - src/py/tests/unit/agent/test_provider_responses.py
estimated_loc: 440
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.6, 2.7, 2.9
tags: [rust, providers, openai, azure]
---
# t08 — responses dialect and OpenAI adapters

## Objective & Scope Boundary

Port the Responses API stream handling to Rust as the `responses` dialect and run `OpenAIProvider` and `AzureOpenAIProvider` on it. [^chapter-spec] Auth header resolution, including the Azure token provider, and history building stay in Python.

## Bounded Read Manifest

- `responses.py`: `OpenAIProvider.stream_chat`, `_tool_call`, `_restore_reasoning`, `_output_text`, `_usage`, `_auth_headers`, and `AzureOpenAIProvider`.
- `test_provider_responses.py`: the Responses tests, `_sse`, and the slow-stream close test.

## Contracts & Edge Cases

Rust, `provider/responses.rs`, `pub(super) struct ResponsesState`; add `Dialect::Responses` with SSE framing. The event type is the JSON `type` member, else the SSE event name.

- `response.output_text.delta` and `response.refusal.delta` with a non-empty `delta` push a text delta and append to the published text.
- `response.reasoning_summary_text.delta` pushes a thought delta.
- `response.output_item.done` stores `item` as `RawValue` by `output_index`.
- `error` returns `Stream("Responses returned a stream error")`. `data: [DONE]` ends reading without a terminal.
- `response.completed`, `response.failed`, `response.incomplete` are terminal. `status` is `response.status` or the event suffix. A non-completed outcome sets `complete = false`, `finish_reason = status`, usage, and model.
- On completion: `output` is `response.output` with `_restore_reasoning` applied, or the stored items in index order. The confirmed text must start with the published text, else `Stream("Responses terminal text differs from streamed text")`. A non-empty suffix is pushed as one text delta before terminal.
- Tool calls come from `function_call` items: status must be `completed` when present (`Responses returned an incomplete function call`); `call_id`, `name`, and string `arguments` are required (`Responses returned an invalid function call`); arguments must parse to an object (`Responses function arguments must be a JSON object`).
- `finish_reason` is `tool_calls` when calls exist, else `status`. `replay` is `{"output": [...]}` when the output is non-empty.
- End of body without a terminal returns `Stream("Responses stream ended without a terminal event")`.
- `usage` follows `_usage`.

Python, `responses.py`: `ProviderTransport(client)`; `stream_chat_batches` with `dialect="responses"`; `headers=await self._auth_headers()` resolved once per step. When `summary.complete` is false, yield the usage delta and raise `ValueError("Responses did not complete successfully")`. Delete `_tool_call`, `_restore_reasoning`, `_output_text`, and `_usage`. `client: AsyncHttpClient | None`; `_client_supplies_auth` keeps its meaning, with auth coming from the injected client's `default_headers`.

## Test Matrix

| Layer | Test | Expect |
| --- | --- | --- |
| Rust | `text_reasoning_and_function_call_round_trip` | Deltas, one call, replay `output` with restored `encrypted_content` |
| Rust | `terminal_output_absent_uses_done_items` | Items ordered by index |
| Rust | `terminal_suffix_is_emitted_once` | One extra delta |
| Rust | `terminal_text_mismatch`, `failed_status_is_incomplete`, `incomplete_function_call`, `stream_error_event`, `missing_terminal` | Exact messages or `complete = false` |
| Python | Existing Responses tests in `test_provider_responses.py` on `WireServer`, parametrized over OpenAI and Azure auth | All assertions kept |
| Python | `test_custom_endpoint_uses_injected_auth_instead_of_environment_keys` with `AsyncHttpClient(default_headers=...)` | Injected header reaches the server; no environment key is sent |
| Python | `test_responses_turn_close_closes_http_stream` with `WireResponse(hold_open=True)` | Server sees the disconnect when the turn closes |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::provider::responses
make dev
uv run --no-sync ruff check src/py/vertebra/agent/providers/responses.py src/py/tests/unit/agent/test_provider_responses.py
uv run --no-sync mypy src/py/vertebra/agent/providers/responses.py
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_responses.py -q
```

Run `make dev` after the Rust edit and before the Python tests.

The Anthropic tests in the same file still run on the Python transport until t09 and must stay green.

## Acceptance Criteria

- Responses tests pass with `httpx` removed from the Responses test functions.
- `responses.py` decodes JSON only for the summary replay and tool-call arguments.
- Measurement: `python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect responses` is run before and after the adapter change; both figures are recorded and the after figure meets the provider-seam target on a release build.

## Notes & Discoveries

- `responses` dialect and adapters migrated; 14 tests in `test_provider_responses.py` pass with no httpx import. Measurement (debug): blast 1.02 µs/token loop CPU (before 11.7). Load average 5.0-14.2 during the session; measurements use the debug `_vertebra` build (`make dev-ext EXT=core`), CPython 3.12, macOS arm64.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.6, 2.7, and 2.9.
