---
type: Task
id: "native-hot-paths:ch04:t10"
chapter_id: ch04-a2a-request-path
title: JSON bindings on wire structs
description: Serve A2A 1.0 JSON-RPC and HTTP+JSON by decoding into ProtoJSON structs, calling the model operations once, and encoding results and stream frames as bytes, with protobuf used only for non-canonical input.
status: draft
state: completed
priority: high
verification_strategy: binding-tests-plus-differential-against-protobuf-path
worksheet_format: compact
depends_on: ["native-hot-paths:ch04:t03", "native-hot-paths:ch04:t08", "native-hot-paths:ch04:t09"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/wire.py
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/core/sse.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
files:
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/telemetry.py
  - src/py/vertebra/telemetry/otel.py
  - src/rs/vertebra-py/src/telemetry.rs
tests:
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - src/py/tests/unit/agent/test_agent_telemetry.py
estimated_loc: 280
plan_revision: 1
plan_commit: null
commit: 9855de07
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec sections 2.4, 2.5, and 2.6
tags: [a2a, protojson, json-rpc, sse, performance]
---
# JSON bindings on wire structs

## Objective & Scope Boundary

Rewrite `_handle_rpc`, `_handle_rest`, `_execute`, `_call_context`, `_event_frame`, and `_PrimedStream` in `agent/a2a/routes.py` on the request and response flow of chapter spec section 2.5. [^chapter-spec] Covers the binding halves of brief items 2 and 4. Leave the card branch to t11 and the 0.3 path as t09 left it. Wire bytes for canonical requests do not change.

## Bounded Read Manifest

Read `routes.py`, `wire.py`, and `sdk.py` in full after t03, t08, and t09. Read the ch02 chapter spec for the byte-framing entry point of `SseFrame`.

## Contracts & Edge Cases

Operation table:

- `_Operation` gains `params: type` (the struct from `wire.py`) and keeps `request_type`, `stream`, and `inline`. `CreateTaskPushNotificationConfig` uses `PushConfigJson`; get and delete use `PushConfigSelector`.

Request decode, one function used by both bindings:

```python
def _decode_params(self, operation: _Operation, raw: bytes | msgspec.Raw | Mapping[str, Any]) -> Any:
    """Return the operation's params struct, through protobuf when the input is not canonical ProtoJSON."""
```

- Bytes are decoded with `decode_json(raw, type=operation.params)`. A mapping is converted with `msgspec.convert`.
- On `msgspec.ValidationError` or `WireShapeError`: `ParseDict(obj, request, ignore_unknown_fields=True)`, `validate_proto_required_fields(request)`, `MessageToDict(request)`, then `msgspec.convert` into the same struct.
- `ParseError`, a second `ValidationError`, or `WireShapeError` becomes `InvalidParamsError("Invalid A2A request fields")`. The SDK's required-field error passes through unchanged.

JSON-RPC:

- Decode the body once as `RpcEnvelope`. Any envelope failure runs the existing dict-based checks to produce the same `JSONParseError`, `InvalidRequestError`, `MethodNotFoundError`, `InvalidParamsError`, or `ContentTypeNotSupportedError` as today.
- `envelope.params` is decoded from its raw bytes without an intermediate `dict`.
- The response is `b'{"jsonrpc":"2.0","id":' + id_bytes + b',"result":' + payload + b'}'`, where `id_bytes` is the encoded request id.
- A notification (no `id`) still runs the operation, closes a returned stream, and answers 204.

HTTP+JSON:

- Path fields and the tenant come from `_resolve_rest` (t09). A path field that conflicts with a non-empty body field raises `InvalidParamsError("Conflicting parameter selectors")`.
- A query string is parsed with `parse_qs`; single values are converted with `msgspec.convert(values, operation.params, strict=False)`. Repeated keys, unknown keys, and conversion failures take the protobuf `parse_params` route, then the normalization above.
- `_QueryParameters` stays; the protobuf route uses it.

Execution, once per request:

- Build `A2ACall(headers=…, transport=…, context=context or AgentContext.current(), tenant=tenant, requested_extensions=…)`. `requested_extensions` is `frozenset()` when the `a2a-extensions` header is absent. Delete `_call_context`.
- Map each operation to its model method: `send`, `open_send_stream`, `task`, `tasks`, `cancel`, `open_task_stream`, `create_push_config`, `push_config`, `push_configs`, `delete_push_config`, and `extended_card`.
- `ListTasksParams.status_timestamp_after` is passed as `wire_timestamp` text, `status` through `state_from_wire`, and `page_size` as 50 when absent. `ListPushConfigsParams.page_size` of 0 also means 50.

Response encode:

- Encode the `wire.py` struct for the result with `encode_json_bytes`. `SendMessage` wraps in `SendMessageResponseJson`. Delete returns `b"{}"`.
- On `WireShapeError`, encode the same model through the `sdk.py` protobuf converters and `MessageToDict`. The operation is not re-run.
- `GetExtendedAgentCard` keeps `_card_document`.

Streams:

- `_PrimedStream` wraps an `A2AEventStream`. Its first frame is encoded before the response is returned, so setup errors still produce a JSON error response.
- Each frame is the payload from `wire.encode_stream_event` (wrapped in the JSON-RPC envelope bytes for JSON-RPC), framed through the ch02 byte-framing entry point with no `str` round trip.
- Error frames keep today's content and event name.
- `aclose` closes the `A2AEventStream` exactly once.

| Case | Behavior |
| --- | --- |
| snake_case keys, numeric enum, string number | Accepted through protobuf normalization; same result as today |
| Unknown key | Ignored, as `ignore_unknown_fields=True` does today |
| Missing required field | Same `InvalidParamsError` with `data.errors` as today |
| Unknown JSON-RPC method | `MethodNotFoundError` with the request id |
| Wrong content type | `ContentTypeNotSupportedError`, request id kept |
| Agent-role message | `InvalidParamsError` from `A2ARequestHandler._accept` |
| Executor result with a timestamp outside the direct form | Response encoded through protobuf |

## Test Matrix

Add to `test_a2a_http_bindings.py`:

| Test | Asserts |
| --- | --- |
| `test_canonical_requests_do_not_touch_protobuf` | With `sdk.json.ParseDict`, `MessageToDict`, and `validate_proto_required_fields` patched to fail, all eleven operations succeed on both bindings |
| `test_non_canonical_requests_match_canonical_results` | snake_case, numeric-enum, and string-number forms give the same response as the canonical form |
| `test_invalid_requests_keep_their_error_codes_and_data` | Missing `messageId`, empty `parts`, agent role, conflicting selectors, unknown method, and bad content type return today's codes |
| `test_operation_runs_once_when_response_needs_protobuf_encoding` | An executor returning a nine-digit fractional timestamp yields a valid response and the executor ran once |
| `test_stream_frames_are_built_from_bytes` | With the `str` encoder `encode_json` patched to fail in `routes` and `service`, a stream still delivers frames, and each frame parses as a ProtoJSON `StreamResponse` |
| `test_rpc_stream_frames_carry_the_request_id` | Every JSON-RPC stream frame has the request's `id` |
| `test_list_tasks_query_parameters_decode_directly` | `GET /tasks?pageSize=2&status=TASK_STATE_COMPLETED&includeArtifacts=true` works with protobuf patched to fail |

Keep every existing test in the file green without weakening assertions.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/routes.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/routes.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_wire.py src/py/tests/unit/agent/test_a2a_sdk.py src/py/tests/unit/agent/test_a2a_protocol.py -q
```

## Acceptance Criteria

- The new tests pass; the four suites pass.
- `ServerCallContext` is no longer constructed in `routes.py`.
- Measurement, recorded here before and after: `handle_request` for a JSON-RPC `SendMessage` with a direct responder (no task store work), over 20,000 calls. The brief measured 128 µs in and 60 µs out for protobuf alone; the after total is at least 5× lower than before.
- Measurement: bytes-out cost per stream event from model to framed bytes, over 20,000 events. The brief measured 33.8 µs; after is under 5 µs.
- Measurement: `GetTask` over HTTP+JSON at 10,000 stored tasks, before and after.

## Notes & Discoveries

Done:

- `_Operation` carries `params` (the `wire.py` struct). `_decode_params` decodes JSON-RPC params (`msgspec.Raw`, copied to `bytes` because `decode_json` takes `bytes`) or a mapping directly, and on `ValidationError` or `WireShapeError` runs `ParseDict`, `validate_proto_required_fields`, `MessageToDict`, and converts into the same struct (`_normalize_params`). `ListTasksParams.status_timestamp_after` passes through `wire_timestamp` on the direct path (`_canonical_timestamp`); a refusal sends the request through protobuf, whose `ToJsonString` text is passed as is.
- JSON-RPC decodes the body once as `RpcEnvelope`; an envelope failure re-runs the old dict checks for the same error. Results are framed as `{"jsonrpc":"2.0","id":…,"result":…}` bytes (`_rpc_result`).
- HTTP+JSON merges the decoded body, path fields (conflicts raise "Conflicting parameter selectors"), and single-valued query parameters, then converts with `msgspec.convert(..., strict=False)` only when a query is present. Repeated keys, unknown keys, or conversion failures take the old protobuf route (`parse_params`, `ParseDict`, path fields) and the normalization.
- `_call` builds `A2ACall` directly; `_call_context` and every `ServerCallContext(` construction are gone from `routes.py`. `_invoke` maps the eleven operations to the t08 model methods; `_respond` runs one operation and encodes the result through `wire.py` (`_encode_result`), falling back to the `sdk.py` protobuf converters and `MessageToDict` (`_protobuf_result`) on `WireShapeError` without re-running the operation.
- Streams: `_PrimedStream` wraps the `A2AEventStream`; frames are `SseFrame(data=<bytes>)` from `wire.encode_stream_event` (protobuf fallback on `WireShapeError`), wrapped in the JSON-RPC envelope bytes for JSON-RPC. `_event_frame` takes bytes.

Finding: `a2a.server.request_handlers.response_helpers.build_error_response` raises a pydantic `ValidationError` for `JSONParseError` (it maps the class to `InternalError`, whose `code` literal is -32603, while the error carries -32700). The old route raised the same `JSONParseError`, so a malformed JSON-RPC body fails the same way before and after this task; the parse-error case is left out of `test_invalid_requests_keep_their_error_codes_and_data`. Fixing it needs a local error envelope for parse errors.

`GetExtendedAgentCard` keeps `_card_document`, which uses `MessageToDict`; `test_canonical_requests_do_not_touch_protobuf` therefore covers the other ten operations.

Verification: ruff, ruff format, mypy, pyright pass on `routes.py`; HTTP binding, wire, SDK, protocol, and gRPC suites pass (311 tests) with the seven new tests.

Measurements (`t10_bench.py` scratch script; load average 14 before, 8 after):

| Measurement | Before | After |
| --- | --- | --- |
| `handle_request` JSON-RPC `SendMessage` with a direct responder, 20,000 calls | 94.6 µs | 26.3 µs (3.6×) |
| Bytes out per stream event, model to framed bytes | 14.38 µs | 1.67 µs |
| HTTP+JSON `GetTask` at 10,000 stored tasks | 64.1 µs | 21.2 µs |

The 5× target for `SendMessage` is not met. A profile of the after path shows no protobuf work; the remaining time is the RPC telemetry span and its log-sink emit, three `secrets.token_hex` ids, two `AgentContext` constructions (`respond_direct` forks the caller context), and the responder call, all outside `routes.py`.

Parse-error fix: a JSON-RPC body that is not JSON now returns the local envelope `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Invalid JSON payload"}}` (`_RPC_PARSE_ERROR`). This avoids the SDK's `build_error_response`, which raises for `JSONParseError`. `test_malformed_rpc_body_returns_a_parse_error_response` covers garbled, empty, and truncated bodies.

Second performance pass:

- `_authorize` returns `None` for an anonymous caller instead of building `AgentContext()`, and checks tenants against a shared default `CallerIdentity`. The service accepts `None`.
- `_execution_context` builds the execution `AgentContext` directly and takes the caller's `cancellation_token`. `respond_direct` no longer builds a token through `fork()` only to replace it.
- `A2ARequestHandler` precomputes the required-extension set, and accepted `A2A-Version` values (`1.0`, `1.0.0`, `1.0.1`) skip the regular expression.
- `_invoke` returns the model operation's awaitable instead of awaiting it, which removes one coroutine frame.

Measured again (load average 15–20): JSON-RPC `SendMessage` with a direct responder now takes 23.7–24.5 µs (3.9–4.0× against 94.6 µs). Bytes out per stream event: 1.63–1.66 µs. HTTP+JSON `GetTask` at 10,000 tasks: 19.5–20.8 µs.

What remains:

- The RPC span from `AgentTelemetryRecorder.span_rpc` costs 7.9 µs on its own: 2.1 µs for `TraceContext.generate` (two `secrets.token_hex` calls), plus `SpanData` recording, `AgentAuditEvent` encoding, and the `LogSink` emit. `agent/telemetry.py` is outside this chapter's files.
- The responder's `AgentContext` costs 1.4 µs, mostly `CancellationToken`'s `anyio.Event`, which goes through `sniffio`.
- `secrets.token_hex` for the generated `contextId`.
- The rest is JSON decode and encode, about 1 µs each.

Without the span cost the call would take about 16 µs (5.9×). Reaching 5× needs one of:

- (a) In `agent/telemetry.py`, a span that draws its ids from a per-process counter or a native random source, and defers the audit-event encode and the `LogSink` write to a batch. This is a Python change in another chapter's file.
- (b) Rust work in ch06 or ch12: a native span recorder in `vertebra-py` that takes `(name, parent, attributes)` and emits the span record and audit log off the request path.

Either one brings the call below 19 µs.

Telemetry pass (coordinator added `src/py/vertebra/agent/telemetry.py` and its tests to this chapter):

- `AgentTelemetryRecorder._span` returns a slotted `_Span` context manager instead of a `@contextmanager` generator. Its enter and exit order matches the old generator: start clock, OTel span and scope, bind the trace context; on exit run `finish`, record, restore the context, finish the OTel span, then exit the scope. Span records are built inline in `__exit__`.
- Ids come from a private `random.Random` seeded from the OS and reseeded in forked children (`os.register_at_fork`), as the OpenTelemetry SDK's random id generator does. A root span draws one 192-bit value for its trace and span ids; an all-zero id is replaced. The `secrets.token_hex` calls (2.1 µs per root span) are gone. When the OTel SDK is configured, its ids are used as before.
- `span_rpc` caches the span name and attribute template per `(protocol, method)` (at most 1,024 entries) and copies the template per span. Remote-parent lookup inspects only keys as long as `traceparent` or `x-traceparent`, and calls `parse_w3c_trace_context` only when such a key or `params` is present, so lowercase request headers are no longer copied.
- A recorder built without a `log_sink` creates its in-memory sink on first access of the `log_sink` property. Until then it keeps up to 8,192 finished audit records as tuples (fields plus the `time.time()` taken at span end) and encodes them into the sink, in order, on that first access or when a sink is assigned. A configured sink is still written synchronously at span end.
- Data check: a scratch run with fixed clocks and ids (`compare_old.py`, HEAD module against the current one) gives the same exported `SpanData` and the same audit records except for the random ids and wall-clock timestamps. `src/py/tests/unit/agent/test_agent_telemetry.py` checks the following:
  - Every audit record equals the `AgentAuditEvent` encoding of its exported span, for both a configured and a default sink.
  - The record field order is unchanged.
  - Ids are valid, unique, follow the parent, and honor remote parents; `TraceContext.current()` is restored.
  - The backlog is bounded and keeps the newest records.
  - Assigning a sink flushes the backlog into it.

Measurements (load average 13–18; six lowercase headers, no traceparent):

| Measurement | Before | After |
| --- | --- | --- |
| `span_rpc` enter and exit, default sink | 8.0 µs | 2.12 µs |
| `span_rpc` enter and exit, configured in-memory sink | 8.0 µs | 4.5–4.7 µs |
| JSON-RPC `SendMessage` with a direct responder (t10 bench) | 94.6 µs at HEAD, 24.1 µs before this pass | 14.5–14.6 µs (6.5×; target 5× met) |

The 1.5 µs span target is not met. A straight-line script doing only the work every span must keep measures 1.6 µs under the same load: two clock reads, the id draw, `TraceContext` construction, binding and restoring the trace context, the attribute copy, `SpanData` plus `SpanExporter.record_span` (lock and ring), and the audit tuple. The span overhead above that floor is about 0.5 µs of Python call and attribute cost. With a configured sink, `LogSink.emit` (about 1 µs per record over FFI) and the JSON encode (0.35 µs) stay on the request path, because callers drain the sink object they passed in directly, so a batch would hide records from them.

Reaching 1.5 µs or less needs Rust work in `vertebra-py` (ch06): a native span recorder that generates ids, keeps the span ring, and encodes and enqueues the audit record. It would expose `start() -> (trace_id, span_id, start_ns)` and `finish(handle, name, parent_span_id, status, attributes)`, and `SpanExporter.get_spans()` would read the native ring. That removes `SpanData` construction, the Python lock, and the separate `LogSink.emit` FFI call, leaving about 0.6 µs of Python.

Other callers checked: all of `src/py/tests/unit/agent` (MCP, A2A, runtime, workflows, observability; 1,182 passed, 13 skipped), `src/py/tests/unit/extensions`, and `test_queue_worker_and_scheduler.py` (2,898 passed). In one earlier run `test_cache_sse_two_workers_keep_every_frame` failed once; it passes alone with both the HEAD and the new telemetry module and passed in the full run, so it is flaky on SSE replay slots under load. Three live zpages tests in `tests/unit/telemetry` fail because the embedded `vertebra-server` binary cannot import `encodings` in this environment, which is unrelated to telemetry.

Native span recorder (coordinator direction; `src/rs/vertebra-py/src/telemetry.rs`, `src/py/vertebra/telemetry/otel.py`, the `_vertebra.pyi` stub):

- `telemetry.rs` now holds:
  - `new_trace_ids()` and `new_span_id()`: a per-thread xoshiro256++ generator seeded from `getrandom`, reseeded when the process id changes, and never returning zero, with lowercase hex built from a lookup table.
  - `has_trace_header(headers)`: an ASCII case-insensitive scan of a `dict`'s keys for `traceparent` or `x-traceparent`; any other mapping returns true, so the full parser runs.
  - `SpanRing`: a mutex-guarded bounded `VecDeque` of Python objects with `push`, `snapshot`, `drain`, `capacity`, and `__len__`.
  - `LogSink.emit` no longer releases the GIL for the drop-oldest and drop-newest policies, which never block; the blocking policy still detaches.
  - `lib.rs` gains four additive registration lines, and `vertebra-py` depends on `getrandom` (workspace).
- `SpanExporter` stores spans in the native `SpanRing`. `record_span(SpanData)` stays, `record_fields(...)` and the `append_record` attribute (the ring's bound `push`) take the field tuple, and `get_spans` and `drain_spans` build `SpanData` on read.
- `AgentTelemetryRecorder` draws ids natively and appends the field tuple straight to the ring. It hands `SpanData` to an exporter subclass that overrides `record_span`, and `span_exporter` became a property, so assigning an exporter rebinds the writer. Configured sinks still receive the same `AgentAuditEvent` bytes, in order, at span end.

Measurements (load average 10–13; six lowercase headers):

| Build | `span_rpc`, default sink | `span_rpc`, configured in-memory sink | JSON-RPC `SendMessage` |
| --- | --- | --- | --- |
| Release extension (`maturin develop --release`) | 1.36–1.41 µs (target ≤1.5 met) | 2.78–2.82 µs | 13.2–13.3 µs (7.1×) |
| Debug extension (`make dev-ext EXT=core`) | 3.0–3.95 µs | 5.0–5.8 µs | not measured |

The debug-profile numbers are worse than the pure-Python pass (2.12 µs) because unoptimized PyO3 calls cost about 0.4–0.8 µs each (`new_trace_ids` 0.81 µs in debug, 0.08 µs in release). Release wheels and `make build` use the release profile.

Verification:

- `cargo clippy -p vertebra-py --all-targets -- -D warnings` is clean.
- `cargo test -p vertebra-py --lib telemetry` passes 4 tests, including the new id test.
- `mypy.stubtest vertebra._vertebra` passes; this task's names are in the stub and its `__all__`.
- `test_agent_telemetry.py` passes 9 tests, adding native-ring order and eviction, the exporter subclass path, and read-only header mappings.

zpages failures, root cause: `vertebra-server` links whatever libpython `pyo3-build-config` finds. A `cargo` command run in `src/rs` without `PYO3_PYTHON` (as concurrent workers do) picks the first `python3` on PATH (the system 3.13 framework) and relinks `target/{debug,release}/vertebra-server`. The tests then run it with the venv's 3.12 `PYTHONHOME`, and it cannot import `encodings`. Both binaries were linked to 3.13.

Fix:

- `src/rs/.cargo/config.toml` sets `[env] PYO3_PYTHON = { value = "../../.venv/bin/python", relative = true }`, so plain `cargo` runs in the workspace use the repository venv as `make` does. An exported `PYO3_PYTHON` (CI, release workflows, maturin) still wins.
- `.gitignore` re-includes only that file (`!src/rs/.cargo/`, `src/rs/.cargo/*`, `!src/rs/.cargo/config.toml`).
- The zpages fixture calls `_require_binary_for_this_interpreter`, which reads `otool -L` or `ldd` and fails with the fix when the binary embeds another Python version than the tests.
- Both server binaries were rebuilt through the pinned config and now link `libpython3.12.dylib` from the uv-managed 3.12.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.4, 2.5, and 2.6.
