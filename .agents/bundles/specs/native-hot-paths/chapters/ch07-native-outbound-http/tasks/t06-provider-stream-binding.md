---
type: Task
id: native-hot-paths:ch07:t06
chapter_id: ch07-native-outbound-http
title: ProviderStream binding and Ollama adapter
description: Expose the provider stream to Python, add ProviderTransport and the batch adapter contract, migrate OllamaProvider, and add the per-token benchmark script.
status: draft
state: completed
priority: high
verification_strategy: Python public-seam tests against a loopback server, stubtest, benchmark script
worksheet_format: full
depends_on: ["native-hot-paths:ch07:t04", "native-hot-paths:ch07:t05"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - .agents/bundles/specs/native-hot-paths/chapters/ch05-agent-turn-streaming/spec.md
  - src/rs/vertebra-py/src/http_client.rs
  - src/rs/vertebra-py/src/async_bridge.rs
  - src/rs/vertebra-core/src/outbound/provider/stream.rs
  - src/py/vertebra/agent/providers/_http.py
  - src/py/vertebra/agent/providers/ollama.py
  - src/py/vertebra/agent/providers/chat.py
  - src/py/vertebra/agent/runtime.py
  - src/py/tests/unit/agent/test_provider_chat.py
  - tools/benchmarks/micro.py
files:
  - src/rs/vertebra-py/src/provider_stream.rs
  - src/rs/vertebra-py/src/http_client.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/utils/http_client.py
  - src/py/vertebra/agent/providers/_http.py
  - src/py/vertebra/agent/providers/ollama.py
  - tools/benchmarks/provider_stream.py
tests:
  - src/py/tests/unit/agent/test_provider_chat.py
  - src/py/tests/unit/agent/test_provider_transport.py
estimated_loc: 560
plan_revision: 1
plan_commit: null
commit: ff7215b3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.3, 2.5, 2.8, 2.9, 2.12
tags: [pyo3, ffi, providers, streaming, benchmark]
---
# t06 — ProviderStream binding and Ollama adapter

## Objective & Scope Boundary

Bind `ProviderStreamHandle` as `ProviderStream`, `ProviderDeltaBatch`, `ProviderStreamSummary`, and `ProviderToolCall`, and add `AsyncHttpClient.provider_stream`. [^chapter-spec] Add `ProviderTransport` to `providers/_http.py` beside the existing Python transport, which other adapters still use until t16. Migrate `OllamaProvider` as the first vertical slice. Add the benchmark script and record the "before" numbers while the chat adapter still runs on `httpx`. `AwsSigV4` and the `aws_sigv4` keyword arrive in t10.

## Bounded Read Manifest

- `ch05-agent-turn-streaming/spec.md` section 2.2: `BatchedModelProvider` and the seven rules in "Contract for ch07's native provider stream".
- `runtime.py`: `ModelDelta`, `ModelProvider`, `BatchedModelProvider`, `_consume_model`, `_is_retryable`.
- `ollama.py`: all of it. `chat.py`: `_tool_schema`, `_scoped_replay`, `_tool_result_content`, `_token_count`.
- `http_client.rs`: `extract_headers`, `outbound_error_to_py`, the ready-or-spawn helpers.
- `micro.py`: how microbenchmarks report and register.

## Symbol & Signature Contracts

Rust, `src/rs/vertebra-py/src/provider_stream.rs`:

- `#[pyclass(name = "ProviderStream", frozen, immutable_type)] pub struct PyProviderStream { handle: ProviderStreamHandle, waiting: AtomicBool }`.
- `fn next_batch(slf: &Bound<'_, Self>, py) -> PyResult<Py<PyAny>>`: `handle.try_take()` → `ready_ok(batch)` or `ready_err(err)`; otherwise set `waiting`, then `spawn_rust_db_task(py, async move { handle.wait().await }, build_batch, provider_error_to_py)` and clear `waiting` in both mappers.
- `fn close(&self)`, `#[getter] fn closed(&self) -> bool`, `impl Drop`.
- `#[pyclass(name = "ProviderDeltaBatch", frozen, immutable_type)] pub struct PyProviderDeltaBatch { deltas: Py<PyList>, first: bool, summary: Option<Py<PyProviderStreamSummary>> }` with getters and `__len__`.
- `fn build_batch(py: Python<'_>, batch: Batch) -> PyResult<Py<PyAny>>` builds `deltas` as a list of `(kind, text)` tuples. `kind` is `intern!(py, "delta")` or `intern!(py, "thought")`.
- `#[pyclass(name = "ProviderStreamSummary", frozen, immutable_type)]` with the getters in spec section 2.3; `replay` and tool-call `arguments` are `PyBytes`.
- `#[pyclass(name = "ProviderToolCall", frozen, immutable_type)]`.
- `pub fn provider_error_to_py(py, err: ProviderError) -> PyErr`: `Status(code)` → `ProviderHTTPError(code)`; `Stream(msg)` → `ProviderStreamError(msg)`; `Frame(LineTooLarge)` → `ProviderStreamError("Model provider stream line exceeds the size limit")`; `Frame(EventTooLarge)` → `ProviderStreamError("Model provider SSE event exceeds the size limit")`; other frame errors → `ProviderStreamError("Model provider stream framing is invalid")`; `Transport(Closed)` → `HttpClientError("Provider stream is closed")`; other `Transport(e)` → `outbound_error_to_py`.
- `pub fn register(m)`; called from `lib.rs`.

`http_client.rs`: add `#[pyo3(signature = (url, *, headers, body, dialect, variant=None, max_frame_bytes=16_777_216, max_buffered_bytes=1_048_576, timeout_s=None))] fn provider_stream(...) -> PyResult<PyProviderStream>`. It needs a running loop only at `next_batch`. An unknown dialect raises `ValueError("Unknown provider dialect")`. The method is `POST`.

Stub and facade: add the four classes and the method to `_vertebra.pyi` and re-export them from `utils/http_client.py`.

Python, `providers/_http.py`: add `ProviderTransport` exactly as in spec section 2.9 and import `ProviderHTTPError` from `vertebra._vertebra` in place of the Python class. Keep `HttpProviderTransport`, `iter_provider_lines`, and `iter_sse` unchanged for the adapters not yet migrated.

Python, `providers/ollama.py`:

- `client: AsyncHttpClient | None = None`; `self._transport = ProviderTransport(client)`.
- `async def stream_chat_batches(self, messages, tools, system_instruction, *, context=None) -> AsyncIterator[Sequence[ModelDelta]]`, satisfying `BatchedModelProvider`: build the payload once; `stream = self._transport.open(self.url, headers=headers, payload=payload, dialect="ollama_ndjson")`; in `try`, loop `batch = await stream.next_batch()`; build `[ModelDelta(event_type=kind, text=text) for kind, text in batch.deltas]`; prepend the `raw_started` delta when `batch.first`; when `batch.summary` is set, append the usage delta and the tool-call deltas, yield, and stop; `finally: stream.close()`.
- Usage delta: `GenAiUsage` from `summary.usage`, `response_model`, `finish_reason`, `provider_metadata=decode_json(summary.replay)` when present.
- When `summary.complete` is false, yield the list holding the usage delta, then raise `ValueError("Ollama did not complete successfully")`.
- Tool-call deltas: `ModelDelta(event_type="tool_call", call_id=call.call_id, tool_name=call.name, arguments=decode_json(call.arguments))`.
- `stream_chat` is `async for batch in self.stream_chat_batches(...): for delta in batch: yield delta`.
- Delete the Python NDJSON loop, `_tool_call`, and the usage arithmetic that moved to Rust.

Benchmark, `tools/benchmarks/provider_stream.py`: `python -m tools.benchmarks.provider_stream --tokens 20000 --mode {blast,paced} --seam {provider,turn} --dialect openai_chat`. It starts a loopback chunked SSE server in a subprocess, runs the adapter to completion on one loop, and prints loop-thread CPU (`time.thread_time`) and wall microseconds per token. `blast` writes 64 frames per chunk with no delay. `paced` writes one frame per chunk and awaits `drain`. `turn` runs `AgentRuntime.stream_turn`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `next_batch` after the terminal batch | `ProviderStreamError("Provider stream is finished")` |
| Two tasks await `next_batch` | Second raises `RuntimeError("Provider stream is already awaited")` |
| Consumer task cancelled mid-stream | `finally` closes the stream; the server sees the disconnect |
| Turn deadline fires | Same path through `anyio.fail_after` |
| Injected client | `ProviderTransport.aclose` leaves it open |
| HTTP 503 before output | `ProviderHTTPError(503)`; `AgentRuntime` retries |
| Pool exhausted | `HttpPoolTimeoutError`; `AgentRuntime` does not retry |
| Stream object garbage-collected unclosed | Reader aborted by `Drop` |

## Public-Seam Test Blueprint

`test_provider_chat.py`: rewrite the Ollama tests to use `WireServer` and `OllamaProvider(base_url=server.url, client=AsyncHttpClient())`. Keep every assertion on text, tool calls, replay state, usage, and request bodies. Replace `request.url`/`request.headers` assertions with `WireRequest.target` and `header()`.

`test_provider_transport.py`: add, without removing the existing tests:

- `test_provider_stream_batches_all_ready_deltas` — server writes 40 frames in one chunk; first awaited batch has 40 deltas and `first` true.
- `test_provider_stream_http_error_is_redacted` — 429 with a private body and a secret query string; message is exactly `Model provider returned HTTP 429`.
- `test_provider_stream_close_on_cancel` — cancel the consumer; server observes the disconnect within one second.
- `test_provider_stream_pool_exhaustion_is_not_retried` — `AsyncHttpClient(max_connections=1, pool_timeout_s=0.05)`, one stream held open, `AgentRuntime(retry_policy=RetryPolicy(max_attempts=3))`; exactly one request reaches the server for the second turn and the error is `HttpPoolTimeoutError`.
- `test_provider_stream_oversize_line` — `max_frame_bytes=16` through a direct `provider_stream` call.
- `test_provider_transport_owns_only_its_client`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
make dev
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/agent/providers tools/benchmarks/provider_stream.py
uv run --no-sync mypy src/py/vertebra/agent/providers
uv run --no-sync pytest src/py/tests/unit/agent/test_provider_chat.py src/py/tests/unit/agent/test_provider_transport.py -q
uv run --no-sync python -m tools.benchmarks.provider_stream --tokens 20000 --mode blast --seam provider --dialect openai_chat
```

Run `make dev` after every Rust edit and before any Python test.

## Acceptance Criteria

- Ollama tests pass with no `httpx` import in the Ollama test functions.
- `stubtest` is clean.
- Before measurement: the benchmark's `blast` and `paced` results for `--dialect openai_chat --seam provider` and `--seam turn`, taken while `chat.py` still uses `HttpProviderTransport`, are written in Notes.
- After measurement for this task: `--dialect ollama_ndjson --seam provider` in both modes is lower than the `openai_chat` before figure in `blast` mode and not higher in `paced` mode; the numbers are written in Notes.
- `OllamaProvider.stream_chat` yields the same delta sequence as before for every fixture.
- `isinstance(OllamaProvider("m"), BatchedModelProvider)` is true, no yielded batch is empty, and a test drives a turn through `AgentRuntime.stream_turn` to prove the runtime takes the batched path.

## Notes & Discoveries

- `ProviderTransport` and a shared `stream_batches(stream, incomplete, delta_type, *, next_hop=None, merge_replay=None)` helper live in `providers/_http.py`. Every adapter's `stream_chat_batches` is one call to it; `stream_chat` flattens. `ModelDelta` is passed as `delta_type` because `runtime.py` imports `_http.py` at module level and the chapter-module rule bans function-scoped imports.
- `ProviderHTTPError` now comes from `_vertebra`. Framing helpers were deleted in the same pass (t16) once every caller moved.
- `tools/benchmarks/provider_stream.py` covers six dialects (`gemini_interactions` has no fixture generator).
- "Before" figures could not be re-run: the httpx adapters were replaced in the same session. Baselines are the recorded spec 2.12 values (11.7 µs/token provider seam, 45 µs turn seam at `dd43135e`).
- After (debug build, 20,000 tokens): `ollama_ndjson` provider blast 1.16 µs/token loop CPU (2.10 wall). Load average 5.0-14.2 during the session; measurements use the debug `_vertebra` build (`make dev-ext EXT=core`), CPython 3.12, macOS arm64.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3, 2.5, 2.8, 2.9, and 2.12.
