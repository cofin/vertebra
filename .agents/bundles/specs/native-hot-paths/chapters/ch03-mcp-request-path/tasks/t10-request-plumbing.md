---
type: Task
id: native-hot-paths:ch03:t10
chapter_id: ch03-mcp-request-path
title: Lower headers once and build one context per request
description: Add LoweredHeaders and enter_request_task, build one AgentContext per MCP request, and skip the task yield for synchronous rejections.
status: draft
state: completed
priority: high
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-hot-paths:ch03:t02", "native-hot-paths:ch03:t06", "native-hot-paths:ch03:t09"]
read_set:
  - src/py/vertebra/agent/core/context.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/models.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/rs/vertebra-py/src/asgi.rs
  - src/py/tests/unit/agent/test_mcp_native_mount.py
files:
  - src/py/vertebra/agent/core/context.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/service.py
tests:
  - src/py/tests/unit/agent/test_mcp_native_mount.py
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: 11dfa042
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 7
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Sections 1.3 and 2.9
  - id: native-stepper
    resource: src/rs/vertebra-py/src/asgi.rs::drive_native_batch
    title: Eager native coroutine stepping
tags: [mcp, headers, context, dispatch]
---
# t10 — Lower headers once and build one context per request

## Objective & Scope Boundary

An MCP request lowers its header names up to four times, copies `AgentContext` three or four times, and yields to the event loop before any work. [^research] After this task the names are lowered once at the edge, one context is built, and the yield is skipped where the response is produced synchronously.

The yield stays for every request that reaches dispatch. The native ingress steps a handler coroutine with `PyIter_Send` outside a task and in the shared ambient context. [^native-stepper] `anyio` primitives need a current task, and `bind_agent_context` before a suspension would leak the caller context to the next stepped request.

Out of scope: `_enter_request_task` in `agent/a2a/routes.py` (ch04) and the Rust stepper.

## Bounded Read Manifest

- `context.py` — `AgentContext.__init__`, `from_headers`, `from_scope`, `from_request`, `_headers`.
- `routes.py` — imports, `_copy_context`, `request_context`, `mount` and its `transport` closure, `dispatch`, `handle_request`, `AsgiMCPApp.__call__`, `_extract_scope_headers`.
- `service.py` — `handle`, `_handle_http` up to the `POST` body decode, `_validate_modern_parameter_headers` and `_validate_mcp_param_headers` under their ch01 names, `_handle_get`.
- `models.py` — `MCPHttpRequest`.
- `a2a/routes.py` — `_enter_request_task` and `_ResolvedIdentitySource`, read only.
- `asgi.rs` — `step_coro_once`, `SteppedCoroutine`, `drive_native_batch`, read only.

## Symbol & Signature Contracts

Signatures as in chapter spec section 2.9. [^chapter-spec]

`context.py`:

- `LoweredHeaders(dict[str, str])` with a `duplicates: frozenset[str]` attribute. `from_pairs(pairs, *, lowered=False)` lowers each name unless `lowered` is true, keeps the last value per name, and records names seen more than once.
- `enter_request_task()` has the body that `_enter_request_task` has today: return when `asyncio.current_task()` is set, otherwise `await asyncio.sleep(0)`. Its docstring states the two reasons the yield exists.
- `AgentContext.from_headers(headers, *, identity_source=None, peer=None, user=None, auth=None, session_id=None, metadata=None)`. When `headers` is a `LoweredHeaders` it is used as is. `metadata` is passed to the constructor.
- Add `LoweredHeaders` and `enter_request_task` to `__all__`.

`service.py`:

- `MCPCore.handle(request, *, adopt_context: bool = False)`. With `adopt_context=True` and an `AgentContext` on the request, use that object. Otherwise copy as now.
- `MCPCore.reject_early(method, headers)` holds the host check, the origin check, the unsupported-version check for `GET` and `DELETE`, and the stateless-mode `405` for `GET` and `DELETE`. It awaits nothing and binds nothing.
- `_handle_http` obtains `LoweredHeaders` once: `request.headers if type(request.headers) is LoweredHeaders else LoweredHeaders.from_pairs(request.headers.items())`. It calls `reject_early` first and uses `headers.duplicates` for the duplicate-header checks.
- The session-mode parameter-header validator receives the lowered mapping and stops calling `.lower()` per name.

`routes.py`:

- Import `enter_request_task` from `vertebra.agent.core.context`. Remove the import of `_enter_request_task` from `agent/a2a/routes.py`.
- `transport`: build `lower = LoweredHeaders.from_pairs(request.headers.items(), lowered=True)`. For `OPTIONS` skip the yield as now. Otherwise call `self.service.reject_early(method, lower)` and return its response when present. Only then `await enter_request_task()`.
- `request_context` builds the context once with `AgentContext.from_headers(lower, ..., metadata={"mcp_http_scheme": ..., "mcp_http_peer": ...})` and does not call `_copy_context`.
- `dispatch` receives the `LoweredHeaders`, does not lower again, and sets `context.identity = authorized` on the request-local context when an authorization policy returns an identity. It calls `self.service.handle(..., adopt_context=True)`.
- When more than one `authorization` header arrives under an authorization policy, drop the name from a copy of the `LoweredHeaders`, as the current code does on the raw mapping.
- `AsgiMCPApp` and other edges that pass mixed-case headers keep working: `_handle_http` lowers once for them.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Native `Headers` yields a name that is not lower case | The public test below fails; pass `lowered=False` at that edge |
| Duplicate `Host` with `allowed_hosts` set | `403`, from `reject_early` |
| Duplicate `Mcp-Method` | Header error `-32020`, from `_handle_http` |
| Disallowed origin on the native mount | `403` returned without a task yield and without building a context |
| Stateless `GET` | `405` without a task yield |
| Caller passes its own `AgentContext` to `MCPCore.handle` without `adopt_context` | Context is copied; caller's metadata is not mutated |
| Handler already running in a task | `enter_request_task` returns at once |
| Request reaches dispatch on the eager path | One yield, then `bind_agent_context` inside the task |

## Public-Seam Test Blueprint

`test_mcp_native_mount.py`, through the mounted app:

- A request with `MCP-Protocol-Version` and `Mcp-Method` in mixed case as sent by a client succeeds, which proves the native headers arrive lowered.
- A disallowed origin returns `403`; a spy on `enter_request_task` records no call.
- A stateless `GET` returns `405` with `Allow: POST, OPTIONS`.
- A `tools/call` records exactly one `AgentContext` construction; count with a subclass or a patch on `AgentContext.__init__`.
- Identity from an authorization policy is visible to the tool through `AgentContext.current()`.
- Two sequential requests with different identities each see only their own identity inside the tool.

`test_core_and_observability.py`:

- `LoweredHeaders.from_pairs` lowers names, keeps the last value, and reports duplicates.
- `AgentContext.from_headers` accepts `LoweredHeaders` and `metadata`.

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q
```

## Acceptance Criteria

- Header names are lowered at most once per request on the native mount; `routes.py` and `_handle_http` contain no dict comprehension that lowers names.
- One `AgentContext` is constructed per native-mount request.
- `tools/call` through the mount's `handle_request` is faster than before; record before and after with a script that times 5000 awaited calls with a 12-header request.
- A rejected origin costs no event-loop iteration; record the time of that path before and after.
- `routes.py` imports nothing private from `agent/a2a/routes.py` except `_ResolvedIdentitySource`.
- No inline `#` comments; Google-style docstrings.

## Notes & Discoveries

- Removing the yield for dispatched requests needs the Rust stepper to run each coroutine in its own `contextvars.Context` and hand that context to the continuation task. No chapter owns `asgi.rs`; see planner notes.

- `enter_request_task` lives in `agent/core/context.py` with the yield unchanged; only its callers changed. The native mount calls `MCPCore.reject_early` first, so host, origin, and stateless `GET`/`DELETE` rejections return before the yield and before any context is built. Every request that reaches dispatch still yields once.
- Native request headers arrive lower case; the mixed-case client headers in the existing mount test pass with `lowered=True`.
- `LoweredHeaders` has a class-level `duplicates = frozenset()` default and a `without(name)` copy used for repeated `authorization` headers.
- `MCPHttpHandler.dispatch` adopts the passed context and writes the authorized identity into it, so callers must pass a request-local context, as `request_context` builds; its docstring says so.
- A test double for `MCPCore.handle` in `test_mcp_protocol_sessions_and_sse.py` accepts the new `adopt_context` keyword.
- Measurement through the native invoker, 12 headers, inside a running task (load average 5–28 during the run): `tools/call` 83.6 µs before, 71.4 µs after; rejected origin 36.8 µs before, 24.2 µs after.
- `agent/a2a/routes.py` awaits the shared `enter_request_task` (ch04 t09).
- Verified: `test_mcp_native_mount.py`, `test_core_and_observability.py`, `test_mcp_core_and_plugin.py` pass; ruff, mypy, pyright clean.
- Native `Request` header dicts come from `Request.headers_dict()` (ch12 t06), which builds the dict straight from the request slot without the `Headers` view. `WsgiMCPApp._dispatch_vertebra_http`, the Django MCP view, and the native chat endpoint in `agent/plugin.py` call it; `AgentPlugin._header_dict` is removed as unused. The native MCP transport keeps `LoweredHeaders.from_pairs(request.headers.items(), lowered=True)`, because `MCPCore` reads `LoweredHeaders.duplicates` (repeated `host` and the duplicated-header checks), which a dict cannot report.
- Measurement (release-built `_vertebra`, `scratchpad/ch03/wsgi_tools_call.py`, `tools/call` of an echo tool through `WsgiMCPApp.handle_vertebra_request` with a fresh 12-header `Request` per call, 5,000 calls, best of 7, load average 2–4): 81.9 µs before, 80.7–83.3 µs after. The header step itself is 670–720 ns with `headers.as_dict()` and 520–570 ns with `headers_dict()`; the saving of about 150 ns is below the run-to-run spread of the portal round trip, which dominates the call.

- Request plumbing on the stateless `tools/call` path:
  - `_handle_http`, `_dispatch_request`, `_with_meta`, `_catalog_scopes`, `_client_capabilities`, `_handle_tools_call`, and `_validate_stateless_parameter_headers` check `type(x) is dict` (or `list`, `str`, `int`) first and fall back to `isinstance(x, Mapping)` or the original check, so behaviour is unchanged for other mappings. `_handle_http` keeps one `request_meta: Mapping | None` instead of repeating the ABC check on `_meta`.
  - `_parse_accept_header` is a module function under `functools.lru_cache(maxsize=64)` and returns a tuple.
  - The `mcp-param-` header scan (`_has_mcp_param_header`) runs only for a batch carrying routing headers or for a session-mode request; the duplicate-header scan runs only when `duplicates` is non-empty.
  - The second `_negotiate_protocol` call runs only when a session was loaded; without one its inputs match the first call.
  - The router registers `_route_tools_call`, which passes `defer_stateless_meta=True`, so a stateless result is stamped once, by `_dispatch_request`. `handle_tool_call` and session mode stamp in `_handle_tools_call` as before.
  - `_format_tool_output` returns early for `str` and `dict` results. `_validate_stateless_parameter_headers` returns before encoding when the tool declares no parameter headers. `protocol._is_plain_header_value` uses a compiled `[\t -~]*` full match instead of a per-character generator.
  - `AgentContext.from_headers` returns a shared frozen `CallerIdentity` (anonymous, or `auth_scheme="jwt"` for a bearer header) when no identity source, user, or auth is given, skipping `msgspec.structs.replace` and the role and scope sorting. `AgentContext()` defaults to the same anonymous instance. `CancellationToken` creates its `anyio.Event` on the first `wait_cancelled`, which re-reads the flag after publishing the event, so a request that never waits on cancellation builds no event. Before this change the event was about 4.6 µs of the profiled request.
- Measurement of the native `tools/call` path (`scratchpad/ch03/native_tools_call.py`): the compiled native invoker for the mounted `POST /mcp` route, a fresh 12-header `Request` per call, an echo tool, stateless `2026-07-28` request with `Mcp-Method` and `Mcp-Name`, 5,000 calls inside a running task, best of 7. Run on the debug `_vertebra` that is installed, because another task is rebuilding Rust; before and after run in alternating processes, with the before tree a copy of `src/py/vertebra` holding the `HEAD` versions of the edited files. macOS arm64 M1 Max, CPython 3.12.13, load average 3 to 9. Results: 44.0 to 45.9 µs before, 34.2 to 35.8 µs after, 22% lower end to end. The debug build's native accessors that the transport calls (`method`, `path`, `headers.items()`, `asgi_scope()` with four `get`s, `body`) cost 13.0 to 13.7 µs by themselves (`scratchpad/ch03/native_floor.py`). Without that floor the Python side goes from about 31 µs to about 21 µs, 33% lower.
- cProfile per request after the change: 4 ABC `isinstance` checks, down from 17 (the rest come from `inspect.isawaitable` in `jsonrpc._invoke_handler` and the harness), 27 `isinstance` calls in total, down from 55, and 57 `dict.get` calls, down from 59. The remaining Python cost outside this chapter's files is the tool span (`agent/telemetry.py` `_Span.__enter__`/`__exit__`, with `telemetry/otel.py` `current()` at about 2 µs profiled), `jsonrpc.dispatch`, and `schema.Tool.call`.

- Tool and RPC spans (`agent/telemetry.py`, `telemetry/otel.py`):
  - The recorder that `MCPCore` builds by default has no OpenTelemetry bridge (`_otel is None`). The "`otel.py:71(current)`" entry in the earlier profile is `TraceContext.current`, whose `isinstance` against the msgspec `TraceContext` costs about 75 ns over the bare `ContextVar.get`. It is not `_OpenTelemetry.current`. `TraceContext.current` now checks `None` and `type(val) is TraceContext` before the `isinstance` fallback. The span path binds `_ACTIVE_TRACE_CTX.get` and `.set` directly, `span_rpc` skips `_remote_parent` when it has neither headers nor params, and `_Span.__exit__` reads `recorder._otel` once.
  - With `emit_otel=True`, `_OpenTelemetry.provider_ready()` decides once whether spans reach a real tracer provider. An explicit provider is resolved at construction; an explicit `NoOpTracerProvider` is never ready. Without one, readiness follows the global provider: construction calls `get_tracer_provider()` once (which applies `OTEL_PYTHON_TRACER_PROVIDER`), and each span then reads `opentelemetry.trace._TRACER_PROVIDER` (63 ns) until a non-placeholder provider shows up, after which `True` is cached. OpenTelemetry sets that global at most once. While no provider is ready, the span skips `start_span`, `use_span` attach and detach, and `finish_span`. It keeps the `otel.current()` lookup when there is no native parent, so a span still nests under an attached OTel span context. With the no-op tracer the result is the same: it returns the parent's span context, and the native child is derived from it. `get_current_span` is bound once.
  - `test_otel_without_a_provider_records_native_spans_under_the_active_otel_span` pins the no-provider ids and parents and passes against the `HEAD` telemetry module as well. The audit byte-equality and exporter tests run the configured-provider path and pass unchanged.
- Measurement of the span changes. Debug `_vertebra`, load average 10 to 27 while a Rust build runs. `scratchpad/ch03/span_interleaved.py` runs the `HEAD` agent telemetry module and the working tree in one process, interleaved, best of 15 x 50,000:

  | Recorder | `span_rpc` before → after | `span_tool` before → after |
  | --- | --- | --- |
  | Default, no OTel | 2571 → 2503 ns | 2562 → 2450 ns |
  | `emit_otel`, no provider | 4228 → 3117 ns | 4285 → 3162 ns |

  On the debug build, 1.28 µs of each default span is native: `new_trace_ids` at about 850 ns and `SpanRing.push` at about 430 ns. The native `tools/call` harness (default recorder) reads 34.9 to 35.6 µs before and 34.6 to 36.3 µs after in alternating processes, so the span change is inside the run-to-run spread there.
- Release measurement. `_vertebra` built with `maturin develop --uv -r`, as the `build` target does; macOS arm64 M1 Max, CPython 3.12.13, load average 2.97 to 3.28 through every run. The before tree is a copy of `src/py/vertebra` with `agent/core/context.py`, `agent/core/sse.py`, `agent/mcp/protocol.py`, and `agent/mcp/service.py` from `e6784a9c^` and `agent/telemetry.py` and `telemetry/otel.py` from `f640bce4^`, plus the same release extension binaries, put first on `PYTHONPATH`.
  - `scratchpad/ch03/native_tools_call.py`, six before and six after processes alternating, each best of 7 x 5,000 calls: before 26.33 to 26.87 µs, after 16.68 to 17.00 µs. Best against best, 26.33 → 16.68 µs is 36.6% lower, which meets the 30% target. Against the 27.6 µs release baseline it is 39.6% lower.
  - `scratchpad/ch03/span_interleaved.py`, best of 15 x 50,000:

    | Recorder | `span_rpc` before → after | `span_tool` before → after |
    | --- | --- | --- |
    | Default, no OTel | 1171 → 1073 ns | 1159 → 1095 ns |
    | `emit_otel`, no provider | 2744 → 1634 ns | 2705 → 1655 ns |

  - cProfile of 5,000 release `tools/call` requests (self time per request, inflated about 3.8x by the profiler: 63 µs profiled against 16.7 µs): `_handle_http` 6.8 µs; `dict.get` 5.6 µs over 57 calls; `_handle_tools_call` 4.4 µs; `isinstance` 2.8 µs over 26 calls, 4 of them ABC checks; `routes.transport` 2.6 µs; `_dispatch_request` 2.6 µs; `schema.Tool.call` 1.8 µs; `_dispatch_decoded` 1.6 µs; `reject_early` 1.4 µs over two calls, one from `transport` and one from `_handle_http`; `request_context`, `LoweredHeaders.from_pairs`, `Headers.items`, and `AgentContext.from_headers` about 1.0 to 1.2 µs each.
  - `sample` over 10 s of the same loop (7,046 samples, including the harness's `Request.from_parts` at 4.4%): the interpreter loop 39% at the top of the stack; `_tlv_get_addr` 16%, the thread-state lookup in the shared `libpython3.12.dylib`; msgspec decode 5.0% and encode 3.4%; `Headers.items` 4.5%; response header extraction (`extract_header_bytes`, `extract_headers_list`) 2.7%; frame clearing 3.0%; allocator 6 to 7% across `_PyObject_Malloc`, `_PyObject_Free`, and the system zone; `AsgiScope.get` 1.6%; `mach_absolute_time` 1.2%.
- Remaining: none.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 7.
[^chapter-spec]: [Chapter spec](../spec.md), sections 1.3 and 2.9.
[^native-stepper]: `src/rs/vertebra-py/src/asgi.rs` — `drive_native_batch`, `step_coro_once`, `SteppedCoroutine`.
