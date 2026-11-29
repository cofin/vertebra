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

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 7.
[^chapter-spec]: [Chapter spec](../spec.md), sections 1.3 and 2.9.
[^native-stepper]: `src/rs/vertebra-py/src/asgi.rs` — `drive_native_batch`, `step_coro_once`, `SteppedCoroutine`.
