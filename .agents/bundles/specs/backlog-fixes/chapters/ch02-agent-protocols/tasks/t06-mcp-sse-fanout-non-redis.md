---
type: Task
id: "ch02:t06"
chapter_id: ch02-agent-protocols
title: "Enable SSE fan-out on ASGI-host mounts and non-Redis stores (#447)"
description: "Add adaptive shared-log polling fan-out to CacheSseStreamBroker and route non-Redis shared stores cleanly for ASGI mounts and native mounts."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t07"
read_set:
  - "src/py/vertebra/agent/core/sse_cache.py:41-255"
  - "src/py/vertebra/agent/core/sse_hub.py:552-635"
  - "src/py/vertebra/agent/mcp/routes.py:537-599"
  - "src/py/tests/unit/agent/core/test_sse_cache.py::test_cache_sse_follow_merges_shared_prefix_and_local_frames"
  - "src/py/tests/unit/agent/core/test_sse_hub.py:1-60"
files:
  - src/py/vertebra/agent/core/sse_cache.py
  - src/py/vertebra/agent/core/sse_hub.py
tests:
  - src/py/tests/unit/agent/core/test_sse_cache.py
  - src/py/tests/unit/agent/core/test_sse_hub.py
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: sse-cache
    resource: repo:src/py/vertebra/agent/core/sse_cache.py::CacheSseStreamBroker
    title: "Cache-backed SSE stream broker"
  - id: sse-hub
    resource: repo:src/py/vertebra/agent/core/sse_hub.py::resolve_stream_broker
    title: "SSE broker selection for native and Python hosts"
tags:
  - mcp
  - sse
  - asgi
completed_at: 2026-12-16T01:00:10Z
blocked_reason: null
---

# Task ch02:t06 — Enable SSE fan-out on ASGI-host mounts and non-Redis stores (#447)

## Objective & Scope Boundary

Deliver live cross-worker SSE frames to open `follow()` and `attach()`/`open_stream()` consumers on ASGI-host mounts (`AsgiMCPApp`, FastAPI/Starlette mounts, `ACPMount`) and non-Redis shared cache stores (`shm://`, `sqlite://`, `file://`, SQL, or object stores) without modifying `extensions/` (`ch09`). Covers GitHub issue `#447` only.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/sse_cache.py:41-255` (`CacheSseStreamBroker.__init__`, `publish`, `_position_follower`)
- `src/py/vertebra/agent/core/sse_hub.py:552-635` (`hub_stream_broker`, `resolve_stream_broker`, `_SHARED_SCHEMES`)
- `src/py/vertebra/agent/mcp/routes.py:537-599` (`AsgiMCPApp.__init__` calling `core.require_python_streams()`)
- `src/py/tests/unit/agent/core/test_sse_cache.py::test_cache_sse_follow_merges_shared_prefix_and_local_frames`
- `src/py/tests/unit/agent/core/test_sse_hub.py:1-60` (`resolve_stream_broker` and hub broker tests)

## Contracts & Edge Cases

- In `CacheSseStreamBroker` (`sse_cache.py`)[^sse-cache]:
  - Add configurable `poll_interval_min_s: float = 0.02` and `poll_interval_max_s: float = 0.5` (validated positive finite, `min <= max`).
  - When a local subscriber (`follow`, `attach`, or `open_stream`) is active for `session_id`, start a shared-log adaptive polling task. When `_write_behind` is `True`, read `self._read_head(session_id)` and `_find_top` off the event loop, track the last shared `(epoch, seq)`, fetch newly appended remote frames (deduplicating locally published frames), and fan them out to active local subscribers in shared-log order.
  - Back off exponentially from `poll_interval_min_s` up to `poll_interval_max_s` while idle, reset to `poll_interval_min_s` when new shared frames arrive, and stop the poller when the last subscriber for `session_id` detaches or `close()`/`close_session()` runs.
  - Propagate terminal/pause markers (`frame_flags` / `_TOMBSTONE` -> resync gap) observed in shared frames so remote terminal events close local streams cleanly.
- In `sse_hub.py` (`resolve_stream_broker`)[^sse-hub]:
  - When `native_mount` is `True` and `cache_store` uses a non-Redis shared scheme (`cache_store.scheme not in _SHARED_SCHEMES` and `cache_store.scheme != "memory"`), fall back to `CacheSseStreamBroker` so `AgentChatController` (and any caller using `resolve_stream_broker`) receives cross-worker live fan-out on non-Redis shared stores. ASGI-host mounts (`AsgiMCPApp`, `ACPMount`, FastAPI/Starlette) already route to `CacheSseStreamBroker`; native `MCPCore` and `A2A` hub mounts continue using `hub_stream_broker(...)` unchanged.

## Test Matrix

- Extend `src/py/tests/unit/agent/core/test_sse_cache.py` with tests covering:
  - Live cross-worker fan-out between two `CacheSseStreamBroker` instances on `memory://` and `file://` (non-Redis) stores: worker B opens an SSE stream / `follow()` before worker A publishes, and worker B receives frames live in order including terminal close.
  - `AsgiMCPApp` (`MCPCore(MCPConfig(cache_url=...))`) mounted over ASGI receives live `notifications/message` / `notifications/resources/list_changed` events on worker B's open `GET /mcp` SSE stream when published on worker A, and handles reconnect ordering via `Last-Event-ID`.

- Extend `src/py/tests/unit/agent/core/test_sse_hub.py` verifying `resolve_stream_broker` falls back to `CacheSseStreamBroker` for non-Redis shared stores when `native_mount=True`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core/sse_cache.py src/py/vertebra/agent/core/sse_hub.py src/py/tests/unit/agent/core/test_sse_cache.py src/py/tests/unit/agent/core/test_sse_hub.py && uv run --no-sync mypy src/py/vertebra/agent/core/sse_cache.py src/py/vertebra/agent/core/sse_hub.py src/py/tests/unit/agent/core/test_sse_cache.py src/py/tests/unit/agent/core/test_sse_hub.py && uv run --no-sync pytest src/py/tests/unit/agent/core/test_sse_cache.py src/py/tests/unit/agent/core/test_sse_hub.py src/py/tests/unit/agent/mcp/test_routes.py -q --tb=short
```

## Acceptance Criteria

- Issue `#447` criteria pass: live events published on worker A reach open SSE streams on worker B across ASGI mounts and non-Redis shared stores without polling tasks leaking after stream close.
- `ruff`, `mypy`, and targeted pytest suites pass with zero errors.

## Notes & Discoveries

- `CacheSseStreamBroker.attach_async(..., replay="live")` snapshots the shared head off-loop before attaching when `_write_behind` is `True`; synchronous `follow()` / `open_stream()` on `_write_behind` stores initialize their baseline off-loop on the poller's first tick to avoid blocking the event loop.
- Outside `ch02:t06` scope (`mcp/service.py`, `mcp/_core/subscriptions.py`), `MCPCore.log` only expands target session IDs via `session_store.active_session_ids()` for `HubStreamBroker`, and `_emit_list_changed` targets `self._open_session_stream_ids()`. Cross-worker `stream_broker.publish(sid, ...)` and `notify_resource_updated(...)` reach worker B's open `GET /mcp` SSE stream via `CacheSseStreamBroker` polling.
- Limitations chapter `.agents/bundles/knowledge/domains/agent/mcp-limitations.md` left untouched per `ch02-agent-protocols` spec (deferred to `ch12-packaging-and-docs`).
