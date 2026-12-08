---
type: Task
id: "ch07-agent:t04"
chapter_id: ch07-agent
title: "Remove MCP internal re-checks and private reach-ins"
description: "Drop double Mapping checks, own-type probes, Any annotations, literal frame kinds, pass-through wrappers, and cross-module private calls around MCPCore."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
  - "ch07-agent:t02"
  - "ch07-agent:t03"
read_set:
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._handle_http"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore.reject_early"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._handle_get"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore.aclose"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._resolve_broker"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._is_host_allowed"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._is_origin_allowed"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._cors_allow_origin"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._mcp_param_value_matches"
  - "src/py/vertebra/agent/core/jsonrpc.py::FRAME_KIND_NOTIFICATION"
  - "src/py/vertebra/agent/core/_validation.py::match_allowed_host"
  - "src/py/vertebra/agent/mcp/models.py::MCPConfig"
  - "src/py/vertebra/agent/mcp/tasks.py::MCPTaskStore.__init__"
  - "src/py/vertebra/agent/mcp/tasks.py::CacheMCPTaskStore.__init__"
  - "src/py/vertebra/agent/mcp/sessions.py::CacheMCPSessionStore.aclose"
  - "src/py/vertebra/agent/core/sse.py::SseStreamBroker.has_subscribers"
files:
  - "src/py/vertebra/agent/mcp/service.py"
  - "src/py/vertebra/agent/mcp/models.py"
  - "src/py/vertebra/agent/mcp/tasks.py"
  - "src/py/vertebra/agent/mcp/routes.py"
  - "src/py/vertebra/agent/plugin.py"
  - "src/py/vertebra/agent/mcp/mrtr.py"
  - "src/py/vertebra/agent/mcp/skills.py"
  - "src/py/vertebra/agent/core/_validation.py"
tests:
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
  - "src/py/tests/unit/agent/test_mcp_native_mount.py"
  - "src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py"
  - "src/py/tests/unit/agent/test_mcp_tasks_wire.py"
  - "src/py/tests/unit/agent/test_mcp_mrtr.py"
  - "src/py/tests/unit/agent/test_mcp_skills_wire.py"
estimated_loc: 240
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T00:25:00Z"
last_verified_commit: f112e766
last_reviewed_commit: null
verification_evidence: "ruff/mypy/pyright + 448 MCP tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 7b019b47
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: validation
    resource: src/py/vertebra/agent/core/_validation.py
    title: "match_allowed_host and shared validators"
tags:
  - agent
  - mcp
  - over-check
  - hot-path
---

# Remove MCP internal re-checks and private reach-ins

## Objective & Scope Boundary

Remove internal re-checks around `MCPCore` (scout findings 2, 3, 4, 9, 11, 17, 18, and 20 for MCP)[^scout-agent]. This is a per-request path, so exact-type fast paths stay and no awaits are added. Class: `equivalent`[^root-spec].

## Bounded Read Manifest

- `MCPCore._handle_http`, `reject_early`, `_handle_get`, `_dispatch_request`, `_handle_tools_call`, `aclose`, `_resolve_broker`, the `stream_broker` setter, and the `has_subscribers` site
- `MCPCore._is_host_allowed`, `_is_origin_allowed`, `_cors_allow_origin`, and `_mcp_param_value_matches` (the confirmation-header comparison that wraps `decode_json` in `except Exception`)
- `core/_validation.py::match_allowed_host`[^validation]; `mcp/models.py::MCPConfig`; `mcp/tasks.py::MCPTaskStore.__init__` and `CacheMCPTaskStore.__init__` (`tasks.py:658`)

## Contracts & Edge Cases

- `type(x) is dict or isinstance(x, Mapping)` on `decode_json` or `parse_request` output becomes `type(x) is dict`. Delete the second narrow of the envelope inside `_handle_http`. The `params` check in `_handle_tools_call` stays; the public `handle_tool_call` passes caller-supplied `params` to it.
- Replace `_owns_session_store: bool` with `_owned_session_store: CacheMCPSessionStore | None`, and `_owns_stream_broker` with `_owned_stream_broker: CacheSseStreamBroker | None`. `aclose` calls `aclose()` and `close()` on them directly. The setter clears `_owned_stream_broker`.
- Call `self.stream_broker.has_subscribers(session_id)` directly; `SseStreamBroker` defines it.
- Annotate `MCPCore.__init__(skill_catalog=...)` as `SkillCatalog | None`. Annotate `MCPConfig.session_store`, `task_store`, and `stream_broker` with `MCPSessionStore | CacheMCPSessionStore | None`, `MCPTaskStore | None`, and `SseStreamBroker | None`. If a runtime import would create a cycle, keep `Any` and record it here.
- Annotate `MCPTaskStore.__init__(queue_service=...)` and `CacheMCPTaskStore.__init__(queue_service: QueueService | None = None)` (`tasks.py:658`) as `QueueService | None` under `TYPE_CHECKING`. Their `register` and `registered_tasks` probes stay; the argument is public.
- Replace the frame-kind literals `0`, `1`, `2` in `_handle_http` with `FRAME_KIND_NOTIFICATION`, `FRAME_KIND_SINGLE_REQUEST`, and `FRAME_KIND_BATCH_REQUEST` from `core/jsonrpc.py`.
- Use `maybe_await` only on cold/lifecycle paths in `mcp/service.py` (registration, teardown, session lifecycle). Keep inline `x = f(); if inspect.isawaitable(x): x = await x` on hot per-request paths (`MCPCore._handle_http`, tool dispatch) so synchronous callbacks do not allocate a coroutine object.
- Move host, origin, and CORS checks to `core/_validation.py` as `origin_allowed(origin, host, allowed_origins)` and `cors_allow_origin(origin, host, config)`. Delete `MCPCore._is_host_allowed`, `_is_origin_allowed`, and `_cors_allow_origin`. `MCPCore`, `MCPHttpHandler.dispatch`, and `AgentPlugin` call the functions with `service.config`.
- Delete the version check at the top of `_handle_get` only after confirming every caller reaches it through `reject_early`. If any path skips `reject_early`, keep the check and record the path here.
- Rename `mrtr._check_request`, `mrtr._check_response`, and `skills._has_invalid_skill_uri_chars` to names without the underscore. Do not add them to `__all__`.
- `_route_tools_call` stays as the router entry for `tools/call`; it passes `defer_stateless_meta=True`, which `_dispatch_request` relies on to stamp stateless results once.
- In `_mcp_param_value_matches`, move only the `decode_json` call into its own `try` that catches `msgspec.DecodeError` and returns `False`. The `dict(actual_val)` copy and `ConfirmationGate.arguments_equal` stay inside a separate `try`/`except Exception: return False`, because they can reach user-defined `__eq__` and the replaceable default serializer; a failure there keeps returning a mismatch. Confirm with a malformed-header test that the default serializer raises `msgspec.DecodeError`. Class for this bullet: `equivalent`.
- `type(request.headers) is LoweredHeaders` and the `lru_cache` on `_parse_accept_header` stay untouched.
- Run `make bench-micro` before and after. It does not exercise MCP directly, so also compare `test_mcp_native_mount.py` wall time.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Disallowed host | `Host` outside `allowed_hosts` | HTTP 403 from `reject_early`, the ASGI app, and the Litestar plugin. |
| Batch envelope | JSON array body | Same responses as before. |
| Malformed confirmation header | Non-JSON value | Mismatch result, no exception. |
| Comparison raises | Header decodes; compared value's `__eq__` raises | Mismatch result, no exception (fails closed). |
| Stateless `tools/call` | `tools/call` through the router on a stateless server | `_meta` stamped once, as before. |
| Owned cache stores | `cache_url` set, then `aclose()` | Session store and broker closed once. |
| Unsupported version on GET | `MCP-Protocol-Version: 1999-01-01` | Same 400 response as before. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_mrtr.py src/py/tests/unit/agent/test_mcp_skills_wire.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp/service.py src/py/vertebra/agent/mcp/models.py src/py/vertebra/agent/mcp/tasks.py src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/plugin.py src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/skills.py src/py/vertebra/agent/core/_validation.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/service.py src/py/vertebra/agent/mcp/models.py src/py/vertebra/agent/mcp/tasks.py src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/plugin.py src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/skills.py src/py/vertebra/agent/core/_validation.py
```

`make bench-micro` runs before and after the change; record both results in `verification_evidence`.

## Acceptance Criteria

- `git grep -n "service._is_host_allowed\|srv._is_host_allowed" src/py/vertebra/agent` returns nothing.
- `git grep -n "getattr(self.session_store\|getattr(self._resolved_broker" src/py/vertebra/agent/mcp/service.py` returns nothing.
- No `from vertebra.agent.mcp.(mrtr|skills) import _` imports remain.
- `make bench-micro` shows no regression beyond the `make bench-check` threshold.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^validation]: `src/py/vertebra/agent/core/_validation.py` — match_allowed_host and shared validators.
