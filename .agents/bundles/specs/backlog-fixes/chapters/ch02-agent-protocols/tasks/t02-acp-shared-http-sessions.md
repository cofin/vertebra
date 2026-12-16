---
type: Task
id: "ch02:t02"
chapter_id: ch02-agent-protocols
title: "Share ACP Streamable HTTP sessions across workers (#443)"
description: "Add ACPConfig.cache_url and back ACPMount Streamable HTTP session records and SSE streams in shared cache stores when configured."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t01"
read_set:
  - "src/py/vertebra/agent/acp/models.py:300-329"
  - "src/py/vertebra/agent/acp/routes.py:90-115"
  - "src/py/vertebra/agent/acp/routes.py:314-465"
  - "src/py/vertebra/agent/acp/routes.py:521-597"
  - "src/py/vertebra/agent/acp/service.py:115-145"
  - "src/py/vertebra/agent/acp/service.py:255-280"
  - "src/py/tests/unit/agent/acp/test_mount_ws.py::test_acp_http_transport_full_lifecycle_and_sse_stream"
files:
  - src/py/vertebra/agent/acp/models.py
  - src/py/vertebra/agent/acp/routes.py
  - src/py/vertebra/agent/acp/service.py
tests:
  - src/py/tests/unit/agent/acp/test_mount_ws.py
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: acp-config
    resource: repo:src/py/vertebra/agent/acp/models.py::ACPConfig
    title: "ACP service configuration struct"
  - id: acp-mount
    resource: repo:src/py/vertebra/agent/acp/routes.py::ACPMount
    title: "ACPMount Streamable HTTP and WebSocket handler"
tags:
  - acp
  - cache
  - http
completed_at: 2026-12-16T01:00:01Z
blocked_reason: null
---

# Task ch02:t02 — Share ACP Streamable HTTP sessions across workers (#443)

## Objective & Scope Boundary

Back `ACPMount` Streamable HTTP transport sessions and SSE replay streams with `vertebra.cache` when `ACPConfig.cache_url` is set so follow-up `POST`, `GET`, and `DELETE` requests route across worker instances, while preserving process-local memory defaults when `cache_url` is `None`. Covers GitHub issue `#443` only.

## Bounded Read Manifest

- `src/py/vertebra/agent/acp/models.py:300-329` (`ACPConfig`)
- `src/py/vertebra/agent/acp/routes.py:90-115` (`ACPMount.__init__`)
- `src/py/vertebra/agent/acp/routes.py:314-465` (`_handle_http_post`, `_handle_http_get`)
- `src/py/vertebra/agent/acp/routes.py:521-597` (`_handle_http_delete`, `_create_http_session`, `_get_http_session`, `_close_http_session`)
- `src/py/vertebra/agent/acp/service.py:115-145` (`ACPService.build_connection`, `_ConnectionState`)
- `src/py/vertebra/agent/acp/service.py:255-280` (`_dispatch_request` initialization check)
- `src/py/tests/unit/agent/acp/test_mount_ws.py::test_acp_http_transport_full_lifecycle_and_sse_stream`

## Contracts & Edge Cases

- In `ACPConfig` (`models.py`)[^acp-config], add:
  - `cache_url: str | None = None` (validated in `__post_init__` via `parse_url_scheme(self.cache_url)`).
  - `http_session_ttl_seconds: float = 3600.0` (validated via `require_positive_finite`).
- In `ACPService` (`service.py`):
  - Add an explicit connection-state read/restore seam on `build_connection(transport, *, context=None, initial_state=None, on_state_change=None)` (or a typed `ACPConnectionStateSnapshot` struct + `get_connection_state(conn)` helper) so `ACPMount` can read `initialized`, `client_capabilities`, and `client_info` after `initialize` and restore them into `conn_state` when materializing a peer-worker `_HttpACPSession`, without bypassing `_dispatch_request`'s `-32600` check for uninitialized connections.
- In `ACPMount` (`routes.py`)[^acp-mount]:
  - When `service.config.cache_url is not None`, initialize an owned `AsyncCacheStore` (`key_prefix="vtb:acp:http:"`, `default_ttl=http_session_ttl_seconds`) and `CacheSseStreamBroker(cache_url=service.config.cache_url, key_prefix="vtb:acp:sse:", ttl_seconds=http_session_ttl_seconds)` (and close both on `lifespan.shutdown`). When `cache_url is None`, keep existing process-local `_http_sessions` and `SseStreamBroker`.
  - Persist a JSON-serializable `_SharedHttpSessionRecord` (`owner_key`, `initialized`, `client_capabilities`, `client_info`, `context_metadata`) keyed by SHA-256 digest of `session_token` (`vtb:acp:http:{digest}`) on `initialize` and update on state changes via the `ACPService.build_connection` state seam.
  - On `POST`, `GET`, or `DELETE` hitting a peer `ACPMount` without the local `_HttpACPSession` in memory, load the shared record, verify `owner_key` matches, materialize a local `_HttpACPSession` via `build_connection(..., initial_state=...)` with restored `initialized`/`client_capabilities`/`client_info` + `AgentContext`, and touch TTL.
  - On `DELETE` or expiry, delete the shared cache key and close the session stream (`_sse_broker.close_session`); subsequent requests on any worker return `404`.

## Test Matrix

- Extend `src/py/tests/unit/agent/acp/test_mount_ws.py` with parameterized tests:
  - Two `ACPMount` instances sharing a `memory://` or `file://` cache URL (`cache_url=...`) initialize on worker A, dispatch `session/new` and `session/prompt` `POST` and `GET` SSE resume on worker B, enforce owner isolation (`404` for wrong owner), and reject after `DELETE` or TTL expiry on both workers.
  - Default `cache_url=None` keeps process-local behavior unchanged.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/acp/models.py src/py/vertebra/agent/acp/routes.py src/py/vertebra/agent/acp/service.py src/py/tests/unit/agent/acp/test_mount_ws.py && uv run --no-sync mypy src/py/vertebra/agent/acp/models.py src/py/vertebra/agent/acp/routes.py src/py/vertebra/agent/acp/service.py src/py/tests/unit/agent/acp/test_mount_ws.py && uv run --no-sync pytest src/py/tests/unit/agent/acp/test_mount_ws.py src/py/tests/unit/agent/acp/test_service.py -q --tb=short
```

## Acceptance Criteria

- Issue `#443` criteria pass: two `ACPMount` instances sharing `cache_url` share, resume, expire, and delete Streamable HTTP sessions cleanly.
- `ruff`, `mypy`, and `test_mount_ws.py` pass with zero errors.
