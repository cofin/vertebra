---
type: Task
id: "ch07-agent:t05"
chapter_id: ch07-agent
title: "Remove A2A re-checks and task-id copies"
description: "Type A2A config and registry fields, drop hasattr and getattr probes on own types, share task-id extraction, and rename SDK adapter helpers used across modules."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
read_set:
  - "src/py/vertebra/agent/a2a/service.py::A2AConfig"
  - "src/py/vertebra/agent/a2a/service.py::A2AService.__init__"
  - "src/py/vertebra/agent/a2a/service.py::A2AService.handle_tasks_get"
  - "src/py/vertebra/agent/a2a/service.py::A2AService.handle_tasks_resubscribe"
  - "src/py/vertebra/agent/a2a/service.py::A2AService.stream_resubscribe"
  - "src/py/vertebra/agent/a2a/service.py::CacheA2ATaskStore._find"
  - "src/py/vertebra/agent/a2a/service.py::PushNotificationDispatcher._cached_target"
  - "src/py/vertebra/agent/a2a/routes.py::A2AHttpHandler"
  - "src/py/vertebra/agent/a2a/sdk.py"
  - "src/py/vertebra/agent/mcp/registry.py::ToolRegistry.add_listener"
files:
  - "src/py/vertebra/agent/a2a/service.py"
  - "src/py/vertebra/agent/a2a/routes.py"
  - "src/py/vertebra/agent/a2a/sdk.py"
tests:
  - "src/py/tests/unit/agent/test_a2a_lifecycle.py"
  - "src/py/tests/unit/agent/test_a2a_protocol.py"
  - "src/py/tests/unit/agent/test_a2a_http_bindings.py"
  - "src/py/tests/unit/agent/test_a2a_task_store.py"
  - "src/py/tests/unit/agent/test_a2a_sdk.py"
estimated_loc: 200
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
verification_evidence: "ruff/mypy/pyright + 426 A2A tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 567dbd2a
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - a2a
  - over-check
  - dedupe
---

# Remove A2A re-checks and task-id copies

## Objective & Scope Boundary

Clean `a2a/service.py`, `a2a/routes.py`, and `a2a/sdk.py` (scout findings 3, 4, 14, 17, 18, and 20 for A2A)[^scout-agent]. Module moves belong to `t20`. Class: `equivalent` for supported callers, which pass a `ToolRegistry`[^root-spec].

## Bounded Read Manifest

- `A2AConfig` fields `task_store`, `push_dispatcher`, `stream_broker`
- `A2AService.__init__(tool_registry=...)`, the agent-card builder that takes `registry`, and its `hasattr(effective_registry, "list_specs")` check
- `A2AService.handle_tasks_get`, `handle_tasks_cancel`, `handle_tasks_resubscribe`, `stream_resubscribe`, and the other `"Missing 'taskId'"` sites
- `CacheA2ATaskStore._find` and `_load_entry`; `PushNotificationDispatcher._cached_target`, `_resolve_target`, and `_deliver`; the push-config validation in `A2AService` that calls them
- `A2AHttpHandler.__init__` (`getattr(service, "tool_registry", None)` and the `add_listener` probe) and the JSON body decode that falls back on `except Exception`

## Contracts & Edge Cases

- Annotate `A2AConfig.task_store` as `A2ATaskStore | None`, `push_dispatcher` as `PushNotificationDispatcher | None`, and `stream_broker` as `SseStreamBroker | None`. Annotate both `registry` parameters as `ToolRegistry | None`.
- Delete the `hasattr(..., "list_specs")` check; call `list_specs` directly.
- `A2AHttpHandler.__init__` reads `service.tool_registry` and calls `source.add_listener(...)` directly.
- Add private `A2AService._require_task_id(params: dict[str, Any]) -> str` and use it at every "Missing 'taskId'" site.
- Add private `A2AService._get_task_view(task_id: str, context: AgentContext | None) -> dict[str, Any]`. `handle_tasks_get` and `handle_tasks_resubscribe` each keep their own `span_rpc` name and call it.
- Delete `CacheA2ATaskStore._find`; callers use `_load_entry`.
- Add private `PushNotificationDispatcher._ensure_target(url: str) -> None` (async) holding the "cached, else resolve on a worker thread" pair. `_deliver` and the A2A push-config validation call it. The cross-class private call stays; a public method would be new API.
- Rename the `a2a/sdk.py` helpers that `a2a/routes.py` calls (`_message_to_wire`, `_event_to_wire`, `_event_or_message_to_wire`, and the other `adapter._*_to_wire` names) to names without the underscore.
- Narrow the `except Exception` around `decode_json(body)` in `A2AHttpHandler` to `msgspec.DecodeError`.
- Replace two-step `isawaitable` sites in these files with `maybe_await`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Missing task id | `tasks/get`, `tasks/cancel`, `tasks/resubscribe` with `{}` | `INVALID_PARAMS`, same message. |
| Resubscribe | Existing task | Same payload as `tasks/get`; span name `tasks/resubscribe`. |
| Malformed body | Non-JSON POST | Falls through to `handle_payload`, as before. |
| Push config | New webhook URL | Target resolved once and cached. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_task_store.py src/py/tests/unit/agent/test_a2a_sdk.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/a2a/sdk.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/a2a/sdk.py
```

## Acceptance Criteria

- `git grep -n "adapter\._\|push_dispatcher\._cached_target" src/py/vertebra/agent/a2a` returns nothing.
- `git grep -n "def _find" src/py/vertebra/agent/a2a/service.py` returns nothing; `a2a/tasks.py::_find` is a different helper and stays.
- `git grep -c "Missing 'taskId'" src/py/vertebra/agent/a2a/service.py` returns 1.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
