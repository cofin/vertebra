---
type: Task
id: native-hot-paths:ch07:t11
chapter_id: ch07-native-outbound-http
title: Gemini dialects and adapter
description: Stream Gemini GenerateContent and Interactions over REST from Rust, keep thought-signature replay, and remove the google-genai SDK from GoogleGenAIProvider.
status: draft
state: completed
priority: high
verification_strategy: Rust dialect tests, Python adapter tests on a loopback server, benchmark
worksheet_format: full
depends_on: ["native-hot-paths:ch07:t10"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/agent/runtime.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
  - src/rs/vertebra-py/src/gcp_auth.rs
  - src/py/vertebra/_vertebra.pyi
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/anthropic.rs
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
files:
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/gemini.rs
  - src/py/vertebra/agent/runtime.py
  - tools/benchmarks/provider_stream.py
tests:
  - src/rs/vertebra-core/src/outbound/provider/gemini.rs
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
estimated_loc: 640
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.6, 2.7, 2.9, 2.11, 2.12
tags: [rust, providers, gemini, vertex]
---
# t11 — Gemini dialects and adapter

## Objective & Scope Boundary

Stream Gemini over its REST API from Rust in both API modes and remove the `google-genai` SDK from `GoogleGenAIProvider`. [^chapter-spec] The class name, module, `api_mode`, `thinking`, `vertexai`, `project`, `location`, and model defaults are kept. The `client` parameter changes from an SDK client to `AsyncHttpClient | None`. Thought signatures are replayed exactly as received.

## Bounded Read Manifest

- `runtime.py::GoogleGenAIProvider`: all methods. Read the file as ch05 leaves it, including any replay-part coalescing ch05 added.
- `test_runtime_and_workflows.py`: the six `test_google_*` tests. Their HTTP fixtures are the wire reference for both modes.
- `src/rs/vertebra-py/src/gcp_auth.rs` and the `AsyncGcpTokenCache` stub: `get_token()` and `GcpTokenSnapshot.access_token`, `quota_project_id`.
- `provider/responses.rs` and `provider/anthropic.rs` for the dialect pattern.
- The installed `google-genai` package under `.venv/lib/python*/site-packages/google/genai/` (`_api_client.py`, `models.py`, `interactions/`): the exact REST paths, API versions, and API-key environment precedence. Where the URL list below differs from the SDK, the SDK is correct and the difference is recorded in Notes.

## Symbol & Signature Contracts

Rust, `provider/gemini.rs`: `pub(super) struct GeminiGenerateContentState` and `pub(super) struct GeminiInteractionsState`; add `Dialect::GeminiGenerateContent` and `Dialect::GeminiInteractions`, both with SSE framing.

`gemini_generate_content`, per chunk:

- `usageMetadata` replaces the stored usage. `modelVersion` replaces the model. `promptFeedback.blockReason` sets the finish reason.
- Only `candidates[0]` is read. `finishReason` sets the finish reason.
- Each part in `content.parts` is stored as received (`RawValue`, wire camelCase). A part with non-empty `text` pushes a thought delta when `thought` is true, else a text delta.
- A part with `functionCall` needs a non-empty `name` and no `partialArgs` or `willContinue`, else `Stream("Gemini returned an incomplete function call")`. The call id is `functionCall.id` or `google-<16 hex>`; `call_ids` maps the id to the native id or `null`. Arguments default to `{}`.
- Stored parts are coalesced: consecutive parts that hold only `text`, share the same `thought` value, and carry no `thoughtSignature` merge into one part. A part with a signature, a function call, or any other member is never merged.
- `finish` at end of body: `complete` is `finish_reason == "STOP"`. `replay` is `{"parts": [...], "call_ids": {...}}` when complete and parts exist. Usage: input is `promptTokenCount + toolUsePromptTokenCount`, output `candidatesTokenCount`, thought `thoughtsTokenCount`, cached `cachedContentTokenCount`; missing input or output gives no usage.
- A frame with an `error` member returns `ProviderError::Status(error.code)` when the code is an integer from 400 to 599, else `Stream("Gemini returned a stream error")`.

`gemini_interactions`, per event, keyed on `event_type`: port `_stream_interactions` exactly, including `step.start`, `step.delta` types `text`, `thought_signature`, `thought_summary`, `arguments_delta`, `step.stop`, `interaction.created`, `interaction.completed` with per-hop reset and usage snapshot, and `error`. Messages are unchanged: `Gemini Interactions function arguments must be a JSON object`, `... completed with unfinished steps`, `... terminal text differs from streamed text`, `... returned a stream error`, `... stream ended before completion`. `finish`: `complete` is no open steps and status `requires_action` when calls exist, else `completed`. Usage sums the hop snapshots and is absent when any hop lacks usage. `replay` is `{"steps": [...]}`.

Python, `runtime.py::GoogleGenAIProvider`:

```python
def __init__(
    self, model: str | None = None, api_key: str | None = None, client: AsyncHttpClient | None = None, *,
    vertexai: bool | None = None, project: str | None = None, location: str | None = None,
    api_mode: Literal["generate_content", "interactions"] = "generate_content", thinking: bool = False,
    base_url: str | None = None, token_cache: AsyncGcpTokenCache | None = None, replay_scope: str | None = None,
) -> None: ...
```

- Remove SDK-client introspection (`_api_client`, `sdk_vertex`, the mismatch error, `unknown_backend`). `provider_name` is `gcp.vertex_ai` or `gcp.gemini`.
- `vertexai` resolution from arguments and `GOOGLE_GENAI_USE_ENTERPRISE` / `GOOGLE_GENAI_USE_VERTEXAI`, the location rule for `interactions` and default models, and the key-with-project error are unchanged.
- Developer API key: argument, else the environment variables the SDK reads, in the SDK's order; sent as `x-goog-api-key`.
- Vertex auth: `token_cache or AsyncGcpTokenCache()` created on first use; `snapshot = await cache.get_token()`; headers `Authorization: Bearer <token>` and `x-goog-user-project` when a quota project exists. A 401 calls `cache.invalidate(snapshot.generation)` before the error propagates.
- URLs follow the installed SDK. Developer: `{base}/v1beta/models/{model}:streamGenerateContent?alt=sse` and `{base}/v1beta/interactions`, base `https://generativelanguage.googleapis.com`. Vertex: host `https://aiplatform.googleapis.com` for `global`, `https://aiplatform.{location}.rep.googleapis.com` for `us` and `eu`, else `https://{location}-aiplatform.googleapis.com`; paths `/v1beta1/projects/{project}/locations/{location}/publishers/google/models/{model}:streamGenerateContent?alt=sse` and `/v1beta1/projects/{project}/locations/{location}/interactions`. Interactions requests send `Accept: text/event-stream`. `base_url` replaces the scheme and host. A summary `continuation_token` opens the next request with `continuationToken` (GenerateContent) or `continuation_token` (Interactions); usage is summed across hops.
- GenerateContent body in wire camelCase: `contents`, `systemInstruction: {"parts": [{"text": ...}]}`, `tools: [{"functionDeclarations": [{"name", "description", "parametersJsonSchema"}]}]`, `generationConfig: {"thinkingConfig": {"thinkingLevel": ...}}`. History parts use `functionCall` and `functionResponse`; replayed parts are sent unchanged.
- Interactions body: `model`, `input`, `tools`, `system_instruction`, `store: false`, `stream: true`, and `generation_config.thinking_level` as today.
- `replay_key` becomes `f"{self.provider_name}:{api_mode}:rest:{project or ''}:{location or ''}:{scope}"`.
- `stream_chat_batches` selects `dialect="gemini_generate_content"` or `"gemini_interactions"`. Incomplete summaries yield the usage delta and raise `ValueError("Gemini GenerateContent did not complete successfully")` or `ValueError("Gemini Interactions did not complete successfully")`.
- Delete `_get_client`, `_stream_generate_content`, `_stream_interactions`, `_interaction_text`, `_usage`, and the `google.genai` import. `aclose` awaits `ProviderTransport.aclose`.
- `runtime.py` imports `ProviderTransport` inside the methods that use it or at module level only if `providers/_http.py` imports nothing from `runtime.py`; `_http.py` has no such import after t06.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Signed function-call part followed by an unsigned one | Both replayed unchanged and in order |
| Twenty plain text chunks | One stored text part; twenty text deltas |
| Thought text then answer text | Two stored parts; `thought` flag differs |
| `finishReason` `MAX_TOKENS` or a block reason | Usage delta with that reason, then the "did not complete" error |
| Session holds SDK-era replay state | Key mismatch; visible history is sent instead |
| Vertex single-region location with `interactions` | `ValueError` at construction, as today |
| No API key and not Vertex | `ValueError("Gemini requires an API key")` at first request |
| HTTP 429 | `ProviderHTTPError(429)`, retried before output |
| Interactions second hop | Usage summed; text prefix check per hop |

## Public-Seam Test Blueprint

Rust, `provider/gemini.rs`: `generate_content_signed_calls_and_usage`, `generate_content_coalesces_plain_text_only`, `generate_content_blocked_prompt_is_incomplete`, `generate_content_incomplete_function_call`, `generate_content_error_frame_maps_status`, `interactions_fragmented_arguments_and_signature`, `interactions_terminal_steps_supply_missing_text`, `interactions_two_hops_sum_usage`, `interactions_unfinished_steps`, `interactions_missing_completion`.

Python, `test_runtime_and_workflows.py`: rewrite the six `test_google_*` tests on `WireServer` with `GoogleGenAIProvider(..., base_url=server.url, client=AsyncHttpClient())`. Keep every assertion on text, usage, replay, second-request bodies, model selection, thinking level, and continuation. Changes:

- Path assertions use `WireRequest.target`; the Vertex host assertion becomes a path assertion on `/projects/fixture-project/locations/...`.
- Vertex auth uses a `token_cache` double with `get_token()` returning a `GcpTokenSnapshot(access_token="fixture-access-token", ...)` through an async function.
- The "does not match the injected SDK client" assertion is removed with the code it covered.
- Second-request history assertions compare wire camelCase parts.
- Add `test_google_generate_content_coalesces_unsigned_text_parts` and `test_google_ignores_sdk_era_replay_state`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::provider::gemini
make dev
uv run --no-sync ruff check src/py/vertebra/agent/runtime.py src/py/tests/unit/agent/test_runtime_and_workflows.py
uv run --no-sync mypy src/py/vertebra/agent/runtime.py
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py -q -k google
```

Run `make dev` after the Rust edit and before the Python tests.

## Acceptance Criteria

- `runtime.py` has no `google.genai` reference and the six rewritten tests plus the two new ones pass without `google-genai` or `httpx` imports.
- Thought signatures in the second request equal the bytes received in the first response.
- Measurement: `python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect gemini_generate_content` records microseconds per chunk; the figure is at or under the Gemini target in spec section 2.12 on a release build, against about 17 µs of SDK validation per chunk in the research brief.
- Stored replay size for a 200-chunk plain-text response is one part.

## Notes & Discoveries

- REST paths follow the installed google-genai SDK, which differs from the worksheet list: Vertex uses API version `v1beta1` for both modes; `us`/`eu` use `https://aiplatform.{location}.rep.googleapis.com`; Interactions requests send `Accept: text/event-stream`. Developer API keys come from `api_key`, then `GOOGLE_API_KEY`, then `GEMINI_API_KEY`.
- The SDK followed continuation tokens automatically; the dialects now report `continuation_token` (GenerateContent `CONTINUATION` finish with `continuationToken`; Interactions `requires_continuation` with `continuation_token`) and `stream_batches` opens the next hop with the token in the body, sums usage, and merges replay. `test_google_continuation_joins_output_and_counts_each_hop_once` passes for both modes.
- `system_instruction` is omitted from Interactions bodies when empty.
- 21 Google tests pass (renamed merge test to `..._coalesces_unsigned_text_parts`, added `test_google_ignores_sdk_era_replay_state` and `test_google_unauthorized_invalidates_token_generation`).
- Measurement (debug): `gemini_generate_content` blast 1.03 µs/chunk loop CPU (before ~17 µs SDK validation, target ≤ 2). Load average 5.0-14.2 during the session; measurements use the debug `_vertebra` build (`make dev-ext EXT=core`), CPython 3.12, macOS arm64.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.6, 2.7, 2.9, 2.11, and 2.12.
