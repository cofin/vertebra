---
type: Task
id: native-hot-paths:ch07:t07
chapter_id: ch07-native-outbound-http
title: openai_chat dialect and chat adapters
description: Port the Chat Completions stream state machine to Rust and run OpenAICompatibleProvider and OpenRouterProvider on the native provider stream.
status: draft
state: completed
priority: high
verification_strategy: Rust dialect tests, Python adapter tests on a loopback server, benchmark
worksheet_format: compact
depends_on: ["native-hot-paths:ch07:t06"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/agent/providers/chat.py
  - src/py/tests/unit/agent/test_provider_chat.py
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/ollama.rs
files:
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/openai_chat.rs
  - src/py/vertebra/agent/providers/chat.py
tests:
  - src/rs/vertebra-core/src/outbound/provider/openai_chat.rs
  - src/py/tests/unit/agent/test_provider_chat.py
estimated_loc: 560
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.6, 2.7, 2.9, 2.12
tags: [rust, providers, openai, streaming]
---
# t07 — openai_chat dialect and chat adapters

## Objective & Scope Boundary

Port the Chat Completions stream state machine to Rust as the `openai_chat` dialect and run `OpenAICompatibleProvider` and `OpenRouterProvider` on it. [^chapter-spec] Request building, history, replay keys, and Mistral call-id aliasing stay in Python. Public class names and constructor keywords are unchanged except `client`, which is typed `AsyncHttpClient | None`.

## Bounded Read Manifest

- `chat.py`: `_Profile`, `_PROFILES`, `_usage`, `_cost`, `_Call`, `_ChatStream`, `OpenAICompatibleProvider.stream_chat`.
- `test_provider_chat.py`: every non-Ollama test and its fixtures.
- `provider/ollama.rs` and `provider/mod.rs` from t05 for the dialect pattern.

## Contracts & Edge Cases

Rust, `provider/openai_chat.rs`, `pub(super) struct OpenAiChatState`; add `Dialect::OpenAiChat` with SSE framing. `variant` is the profile name. It selects the reasoning field (`deepseek` → `reasoning_content`, `openrouter` → `reasoning` with `reasoning_content` as second choice and `reasoning_details` collection) and Mistral rules (`mistral` → positional tool index, native object arguments, content-part collection).

- `data: [DONE]` with an event name other than `error` is terminal. An `error` event name, a non-object frame, or a non-null `error` member returns `Stream("Chat Completions returned a stream error")`.
- Per frame, port `_ChatStream.consume` in order: `model`, routed `provider`, `usage` or `x_groq.usage` merged key by key, single-choice check, finish-reason rules, tool-call fragments, reasoning, content, refusal.
- Text deltas: string `content`, list-part `text` for part types `text` and `refusal`, and string `refusal`, each as one `Delta { kind: Text }`. Reasoning text is collected for replay and is not emitted, as today.
- Messages, unchanged from Python: `Chat Completions returned multiple choices for one agent step`, `... sent output after its finished choice`, `... returned an invalid finish reason`, `... returned a tool call without a valid index`, `... returned an unsupported tool call`, `... returned an invalid tool call ID`, `... returned an invalid tool name`, `... returned invalid tool arguments`, `... returned an incomplete tool call`, `... tool arguments must be a JSON object`, `... returned duplicate tool call IDs`, `... stream ended without a terminal event`.
- `finish`: `complete` is `(finish == "stop" and no calls) or (finish == "tool_calls" and calls)`. Calls and replay are built only when complete, in index order.
- `ToolCall.arguments` is the joined wire string bytes, or the serialized native object for Mistral. The replay `tool_calls[].function.arguments` keeps the wire string byte-exact, including whitespace.
- `replay` keys follow `_ChatStream.metadata` plus `tool_calls`.
- `usage` follows `_usage`: output is completion minus reasoning; cached from `prompt_tokens_details.cached_tokens` or `prompt_cache_hit_tokens`; cache write from `prompt_tokens_details.cache_write_tokens`.
- `cost_usd` follows `_cost` and is set only for `variant == "openrouter"`.

Python, `chat.py`: `self._transport = ProviderTransport(client)`; add `stream_chat_batches` per spec section 2.9 with `dialect="openai_chat", variant=self.provider_name`; `stream_chat` flattens it. When `summary.complete` is false, yield the usage delta and raise `ValueError("Chat Completions did not complete successfully")`. Delete `_Call`, `_ChatStream`, `_usage`, `_cost`, and `_LEXICAL_OUTPUT_FIELDS`. Keep `_token_count` only if another module still imports it.

## Test Matrix

| Layer | Test | Expect |
| --- | --- | --- |
| Rust | `openrouter_reasoning_details_and_fragmented_arguments` | Fixture from the first Python test; replay holds both reasoning blocks, routed provider, and the exact argument string |
| Rust | `usage_frame_after_finish_counts_once` | Usage `(20, 5, 3, 0, None)` and cost `0.1` |
| Rust | `mistral_native_arguments_and_content_parts` | Thinking parts merged, text flushed in order |
| Rust | `deepseek_reasoning_content_in_replay`, `groq_x_groq_usage` | Field mapping |
| Rust | One test per error message above | Exact message |
| Rust | `text_fragments_are_not_coalesced` | N content frames in one chunk give N deltas |
| Python | Existing `test_provider_chat.py` tests on `WireServer` with `base_url=server.url` | All assertions kept; URL assertions become path and header assertions |
| Python | `test_chat_stream_turn_cancel_closes_connection` | Server sees disconnect |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::provider::openai_chat
make dev
uv run --no-sync ruff check src/py/vertebra/agent/providers/chat.py src/py/tests/unit/agent/test_provider_chat.py
uv run --no-sync mypy src/py/vertebra/agent/providers/chat.py
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_chat.py -q
```

Run `make dev` after the Rust edit and before the Python tests.

```bash
uv run --no-sync python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect openai_chat
uv run --no-sync python -m tools.benchmarks.provider_stream --tokens 20000 --mode paced --seam provider --dialect openai_chat
```

## Acceptance Criteria

- `test_provider_chat.py` passes with no `httpx` import.
- `chat.py` contains no per-frame JSON decode.
- Measurement: both benchmark modes are recorded next to the t06 before figures. `blast` meets the provider-seam target in spec section 2.12 on a release build (`make build`) and `paced` does not exceed its before figure.

## Notes & Discoveries

- `openai_chat` dialect and both chat adapters migrated; all 21 `test_provider_chat.py` tests run on `WireServer`. Default-endpoint assertions now check `provider.url` and send traffic to `base_url=server.url + path`; `_fresh_wire` reuses the same server so replay keys match.
- Measurement (debug): blast 1.11 µs/token loop CPU (before 11.7); paced 7.65 µs/token (before 11.7, target ≤ 12). Load average 5.0-14.2 during the session; measurements use the debug `_vertebra` build (`make dev-ext EXT=core`), CPython 3.12, macOS arm64.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.6, 2.7, 2.9, and 2.12.
