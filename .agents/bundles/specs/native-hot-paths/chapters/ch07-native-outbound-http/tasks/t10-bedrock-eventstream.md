---
type: Task
id: native-hot-paths:ch07:t10
chapter_id: ch07-native-outbound-http
title: bedrock_eventstream dialect and adapter
description: Stream Bedrock ConverseStream over REST from Rust with SigV4 and AWS event-stream framing, and remove boto3 from BedrockProvider.
status: draft
state: completed
priority: high
verification_strategy: Rust dialect tests, Python adapter tests on a loopback event-stream server, stubtest, benchmark
worksheet_format: full
depends_on: ["native-hot-paths:ch07:t03", "native-hot-paths:ch07:t09"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - src/py/vertebra/agent/providers/bedrock.py
  - src/py/vertebra/agent/providers/__init__.py
  - src/py/tests/unit/agent/test_provider_bedrock.py
  - src/rs/vertebra-core/src/outbound/eventstream.rs
  - src/rs/vertebra-core/src/outbound/sigv4.rs
  - src/rs/vertebra-core/src/outbound/provider/stream.rs
  - src/rs/vertebra-py/src/provider_stream.rs
  - src/rs/vertebra-py/src/http_client.rs
files:
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/stream.rs
  - src/rs/vertebra-core/src/outbound/provider/bedrock.rs
  - src/rs/vertebra-core/src/outbound/testing.rs
  - src/rs/vertebra-py/src/provider_stream.rs
  - src/rs/vertebra-py/src/http_client.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/utils/http_client.py
  - src/py/vertebra/agent/providers/_http.py
  - src/py/vertebra/agent/providers/bedrock.py
  - tools/benchmarks/provider_stream.py
tests:
  - src/rs/vertebra-core/src/outbound/provider/bedrock.rs
  - src/py/tests/unit/agent/test_provider_bedrock.py
estimated_loc: 620
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.6, 2.7, 2.9, 2.10, 2.12
tags: [rust, providers, bedrock, sigv4, pyo3]
---
# t10 — bedrock_eventstream dialect and adapter

## Objective & Scope Boundary

Stream Bedrock ConverseStream over REST from Rust with SigV4, and remove `boto3` from `BedrockProvider`. [^chapter-spec] This ends the thread hop per event, the pinned worker per stream, and the threaded close race. The `client` parameter changes from an SDK client to `AsyncHttpClient | None`. Credential sources are those in spec section 2.10 and no others.

## Bounded Read Manifest

- `bedrock.py`: all of it; `_Block`, `_EVENT_ERROR_CODES`, `_sdk_call`, `_transcript`, `_usage`.
- `test_provider_bedrock.py`: every test; `EventStream` and `BedrockClient` doubles are replaced.
- `outbound/eventstream.rs` (t02), `outbound/sigv4.rs` (t03), `provider/stream.rs` (t05).
- `provider_stream.rs` and `http_client.rs` in `vertebra-py` (t06).

## Symbol & Signature Contracts

Rust core, `provider/bedrock.rs`, `pub(super) struct BedrockState`; add `Dialect::BedrockEventStream` with event-stream framing. Add `dep:base64` to the `outbound-http` feature.

- Events arrive as `on_event(Some(event_type), payload, ..)`. Exceptions arrive as `on_event(Some(":exception:<type>"), payload, ..)`.
- Exception or event type, lowercased, in `internalserverexception` 500, `modelstreamerrorexception` 502, `serviceunavailableexception` 503, `throttlingexception` 429, `validationexception` 400 returns `ProviderError::Status`. Any other exception returns `Stream("Bedrock returned a stream error")`.
- After `messageStop`, any event other than `metadata` returns `Stream("Bedrock sent a generation event after the terminal stop")`.
- `contentBlockStart`: `start.toolUse` is kept as `RawValue`. `contentBlockDelta`: `delta.text` appends and pushes a text delta; `delta.toolUse.input` appends to arguments; `delta.reasoningContent.text` appends to reasoning; `.signature` replaces the signature; `.redactedContent` is base64-decoded and appended. `contentBlockStop` marks the block finished. An event for a finished block returns `Stream("Bedrock sent a content event after closing the block")`.
- `messageStop` stores `stopReason`. `metadata` stores usage and returns `Flow::Terminal`. End of body after `messageStop` without `metadata` is also terminal.
- `finish`: `complete` needs a stop reason in `end_turn`, `stop_sequence`, `tool_use` and every block finished. When complete, build content in index order per `_Block.build`: tool blocks need `toolUseId`, `name`, and object arguments (`Bedrock returned an invalid tool call`); reasoning needs a signature (`Bedrock returned an unsigned reasoning block`); redacted content is re-encoded as one base64 string. Calls must be present exactly when the reason is `tool_use` (`Bedrock tool calls did not match the terminal stop reason`).
- `replay` is `{"content": [...]}`. `usage` follows `_usage`.
- A non-2xx response is read up to 64 KiB by the stream driver for this dialect only: header `x-amzn-errortype` (text before `:`) or body `__type` (text after `#`) is looked up in the table above; a match overrides the HTTP status in `ProviderError::Status`.

Rust binding: `#[pyclass(name = "AwsSigV4", frozen, immutable_type)] pub struct PyAwsSigV4 { inner: SigV4Credentials }` with `#[new] (service, region, access_key_id, secret_access_key, session_token=None)` and a `__repr__` that shows service, region, and key id only. `provider_stream` gains `aws_sigv4: Option<PyRef<PyAwsSigV4>>` after `variant`; it sets `OutboundRequest.sigv4`. Add both to `_vertebra.pyi` and the facade.

Python, `providers/bedrock.py`:

```python
class AwsCredentials(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    access_key_id: str
    secret_access_key: str
    session_token: str | None = None

class BedrockProvider:
    def __init__(
        self, model: str, *, region: str | None = None, endpoint_url: str | None = None,
        max_tokens: int | None = None, access_key_id: str | None = None, secret_access_key: str | None = None,
        session_token: str | None = None, api_key: str | None = None,
        credentials_provider: Callable[[], AwsCredentials | Awaitable[AwsCredentials]] | None = None,
        client: AsyncHttpClient | None = None, replay_scope: str | None = None,
    ) -> None: ...
```

- Region: argument, else `AWS_REGION`, else `AWS_DEFAULT_REGION`, else `ValueError("Bedrock requires a region")` unless `endpoint_url` is set with an explicit region.
- URL: `{endpoint_url or f"https://bedrock-runtime.{region}.amazonaws.com"}/model/{quote(model, safe="")}/converse-stream`.
- Body: the Converse payload without `modelId`. Replayed `redactedContent` stays a base64 string; the `b64decode` step is removed.
- Auth per request, first match: `api_key`, or `AWS_BEARER_TOKEN_BEDROCK` when no other explicit source is configured → `Authorization: Bearer`; `credentials_provider` → awaited when awaitable; constructor keys; environment keys; the botocore credential chain off-loop when `botocore` is installed (`vertebra-core[aws]`). No source → `ValueError("Bedrock requires AWS credentials")`.
- More than one explicit source in the constructor raises `ValueError("Use one Bedrock credential source")`.
- `stream_chat_batches` with `dialect="bedrock_eventstream"` and `aws_sigv4=AwsSigV4("bedrock", region, ...)`. When `summary.complete` is false, yield the usage delta and raise `ValueError("Bedrock did not complete generation successfully")`.
- Delete `_sdk_call`, `_next_event`, `_Block`, `_open_stream`, `_request`, `_close_client`, the `threading` and `anyio.to_thread` use, and the `boto3` import. `aclose` awaits `ProviderTransport.aclose`.
- `__all__` gains `AwsCredentials`, and `providers/__init__.py` adds it to `__all__`, the `TYPE_CHECKING` import, and `_EXPORT_MODULES`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| HTTP 403 with `x-amzn-errortype: AccessDeniedException` | `ProviderHTTPError(403)`, not retried |
| HTTP 429 `ThrottlingException` | `ProviderHTTPError(429)`, retried before output |
| `throttlingException` message mid-stream before output | `ProviderHTTPError(429)`, retried |
| CRC mismatch | `ProviderStreamError("Model provider stream framing is invalid")` |
| Turn deadline during a stalled stream | `close()` drops the connection at once; no thread remains |
| Tool arguments arrive after `contentBlockStop` | Stream error, as in the existing late-input test |
| Model id is an inference-profile ARN | One encoded path segment; signature valid |
| Session token set | `x-amz-security-token` signed and sent |
| Credentials provider raises | Error propagates before any request |

## Public-Seam Test Blueprint

Rust, `provider/bedrock.rs`: `text_reasoning_and_tool_use_round_trip`, `redacted_content_chunks_are_rejoined`, `throttling_exception_maps_to_429`, `event_after_stop_is_error`, `content_after_block_stop_is_error`, `unsigned_reasoning_is_error`, `missing_metadata_still_terminates`, `http_error_type_header_maps_status`. Fixtures are built with the event-stream encoder helper from t02's tests, moved to `outbound::testing`.

Python, `test_provider_bedrock.py`: add a module-level `_event(name, payload)` and `_exception(name)` encoder for event-stream bytes and serve them from `WireServer` with `BedrockProvider("test-model", region="us-east-1", endpoint_url=server.url, access_key_id="AKIDEXAMPLE", secret_access_key="secret")`.

- `test_bedrock_uses_terminal_reason_and_replays_signed_content` (both parameters) — same assertions; the second request body carries the replayed content.
- `test_bedrock_deadline_closes_late_stream` — `WireResponse(hold_open=True)`; the server sees the disconnect and no thread from the default limiter is in use.
- `test_bedrock_retries_sdk_event_error_before_output` — an exception message, then success.
- `test_bedrock_rejects_missing_or_late_tool_arguments` (both parameters).
- `test_bedrock_signs_requests_with_sigv4` — `authorization` starts with `AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/`, `x-amz-date` present, path is `/model/test-model/converse-stream`.
- `test_bedrock_bearer_api_key_skips_signature`.
- `test_bedrock_credentials_provider_is_awaited_per_request`.
- `test_bedrock_requires_one_credential_source`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http --all-targets -- -D warnings
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::provider::bedrock
make dev
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/agent/providers/bedrock.py src/py/tests/unit/agent/test_provider_bedrock.py
uv run --no-sync mypy src/py/vertebra/agent/providers/bedrock.py
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_bedrock.py -q
```

Run `make dev` after the Rust edits and before the Python tests.

## Acceptance Criteria

- `bedrock.py` imports neither `boto3`, `botocore`, `threading`, nor `anyio.to_thread`.
- All listed tests pass.
- Measurement: `python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect bedrock_eventstream` records microseconds per event; the figure is at or under the Bedrock target in spec section 2.12 on a release build, against 72 µs per event in the research brief.
- A cancelled stream leaves the `anyio` default thread limiter with zero borrowed tokens.

## Notes & Discoveries

- `AwsSigV4`, the `aws_sigv4` keyword, `bedrock_eventstream`, and the REST adapter landed; 16 Bedrock tests pass on `WireServer` with a Python event-stream encoder.
- Credential order: `api_key` (or `AWS_BEARER_TOKEN_BEDROCK` when no other explicit source is set), `credentials_provider`, constructor keys, `AWS_*` env vars, then the botocore chain via `import_optional("botocore.session")` resolved off-loop with `asyncio.to_thread` (coordinator default). `check_extras` requires an extra for that optional import, so a new `aws = ["botocore>=1.35"]` extra exists.
- Region is resolved at construction and enforced at the first request (`ValueError("Bedrock requires a region")`) so construction without AWS env still works.
- `test_bedrock_replayed_reasoning_is_decoded_once…` became `test_bedrock_replay_sends_redacted_content_unchanged` because the decode step is gone.
- Measurement (debug): blast 1.07 µs/event loop CPU (before 72 µs, target ≤ 2). Load average 5.0-14.2 during the session; measurements use the debug `_vertebra` build (`make dev-ext EXT=core`), CPython 3.12, macOS arm64.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.6, 2.7, 2.9, 2.10, and 2.12.
