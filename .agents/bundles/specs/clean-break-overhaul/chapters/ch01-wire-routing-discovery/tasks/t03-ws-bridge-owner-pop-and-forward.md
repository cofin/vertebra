---
type: Task
id: "ch01:t03"
chapter_id: ch01-wire-routing-discovery
title: "Fix ASGI WebSocket bridge _SESSION_OWNERS_LOCK, owner-checked pop, and _forward cancellation"
description: "Introduce _SESSION_OWNERS_LOCK guarding all _SESSION_OWNERS reads, writes, and owner-checked pops in AsgiWebSocketRegistry, and handle asyncio.CancelledError and RuntimeError cleanly inside _forward(self, owner, req) using self._submit_raw(req.request_id, 410, b'')."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/server/_asgi/_ws_bridge.py:55-88"
  - "src/py/vertebra/server/_asgi/_ws_bridge.py:178-236"
  - "src/py/vertebra/server/_asgi/_ws_bridge.py:315-345"
  - "src/py/vertebra/server/_asgi/_ws_bridge.py:585-620"
  - "src/py/tests/unit/server/test_websocket_asgi.py:1-120"
files:
  - src/py/vertebra/server/_asgi/_ws_bridge.py
tests:
  - src/py/tests/unit/server/test_websocket_asgi.py
estimated_loc: 85
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: py-ws-bridge
    resource: "repo:src/py/vertebra/server/_asgi/_ws_bridge.py::AsgiWebSocketRegistry"
    title: "ASGI WebSocket bridge session registry"
tags:
  - websocket
  - asgi
  - concurrency
  - python
completed_at: 2026-12-12T22:01:35Z
blocked_reason: null
---

# Task ch01:t03 — Fix ASGI WebSocket bridge _SESSION_OWNERS_LOCK, owner-checked pop, and _forward cancellation

## Objective & Scope Boundary

Fix three concurrency bugs in `src/py/vertebra/server/_asgi/_ws_bridge.py`[^py-ws-bridge]:

1. Introduce `_SESSION_OWNERS_LOCK = threading.Lock()` to guard every read, write, and pop on module-global `_SESSION_OWNERS` (`_handle_open`, `handle`, and `_release_session_owner`), eliminating free-threaded check-then-act races.
2. Store `loop: asyncio.AbstractEventLoop` on `_ActiveSession` and remove `conn_id` from `_SESSION_OWNERS` in `close_all` and `_drop_session` only when the current entry belongs to `(self, session.loop)` so a stale registry teardown never evicts a newly registered session reusing `conn_id`.
3. In `_forward(self, owner, req)`, handle `asyncio.CancelledError` and `RuntimeError` raised while awaiting `asyncio.wrap_future(future)` after `asyncio.run_coroutine_threadsafe` when the remote owner loop shuts down or cancels the forwarded coroutine.

Keep all Python code free of inline `#` comments, using PEP 585/604 types and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/server/_asgi/_ws_bridge.py:55-88` — `_SESSION_OWNERS` (line 62, currently unlocked), `AsgiWebSocketTarget`, `AsgiWebSocketRequest`.
- `src/py/vertebra/server/_asgi/_ws_bridge.py:178-236` — `AsgiWebSocketRegistry.handle` (line 188), `close_all` (lines 197–213), `_forward(self, owner, req)` (lines 214–226), `_drop_session` (lines 228–233).
- `src/py/vertebra/server/_asgi/_ws_bridge.py:315-345` — `_handle_open` creating `_ActiveSession` (line 322) and writing `_SESSION_OWNERS[conn_id] = (self, loop)` (line 324).
- `src/py/vertebra/server/_asgi/_ws_bridge.py:585-620` — `_ActiveSession` (`__slots__` class, lines 587–618).
- `src/py/tests/unit/server/test_websocket_asgi.py:1-120` — existing bridge test helpers and fixtures.

## Contracts & Edge Cases

- Add `import threading` and define `_SESSION_OWNERS_LOCK = threading.Lock()` directly beside `_SESSION_OWNERS`.
- Update `_ActiveSession` (`__slots__` class at lines 587–618): add `"loop"` to `__slots__` and `loop: asyncio.AbstractEventLoop` to `__init__`, storing `self.loop = loop`. Pass `loop` from `_handle_open` (line 322).
- Guard ALL `_SESSION_OWNERS` accesses under `_SESSION_OWNERS_LOCK`:
  - In `_handle_open` (line 324): `with _SESSION_OWNERS_LOCK: _SESSION_OWNERS[conn_id] = (self, loop)`.
  - In `handle` (line 188): look up `owner` inside `with _SESSION_OWNERS_LOCK: owner = _SESSION_OWNERS.get(conn_id)` when `conn_id not in self._sessions`, releasing the lock before awaiting `self._forward(owner, req)`.
  - Add module helper `_release_session_owner(conn_id: int, registry: AsgiWebSocketRegistry, loop: asyncio.AbstractEventLoop) -> None`:
    - Under `with _SESSION_OWNERS_LOCK:`: read `current = _SESSION_OWNERS.get(conn_id)` and call `_SESSION_OWNERS.pop(conn_id, None)` only when `current is not None and current[0] is registry and current[1] is loop`.
  - Call `_release_session_owner(session.conn_id, self, session.loop)` from both `close_all` (line 202) and `_drop_session` (line 232) instead of unconditional `_SESSION_OWNERS.pop(...)`.
- Inside `async def _forward(self, owner: tuple["AsgiWebSocketRegistry", asyncio.AbstractEventLoop], req: AsgiWebSocketRequest) -> None`:
  - Keep existing `try/except RuntimeError` around `asyncio.run_coroutine_threadsafe(operation, loop)` closing `operation` and calling `self._submit_raw(req.request_id, 410, b"")`.
  - Wrap `await asyncio.wrap_future(future)` in `try`:
    - `except RuntimeError:` -> call `self._submit_raw(req.request_id, 410, b"")` and return.
    - `except asyncio.CancelledError:` -> check `current = asyncio.current_task()`; if `current is not None and current.cancelling() > 0`, re-raise so local caller cancellation propagates; otherwise (remote owner loop cancelled `future` during teardown) call `self._submit_raw(req.request_id, 410, b"")` and return cleanly without raising.
- Never hold `_SESSION_OWNERS_LOCK` while awaiting or invoking `self._submit_raw`.

## Test Matrix

Add regression tests in `src/py/tests/unit/server/test_websocket_asgi.py`:

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Stale `_drop_session` on reused `conn_id` | Registry A opens `conn_id=7`; Registry B replaces `_SESSION_OWNERS[7]`; Registry A runs `_drop_session(7)` | `_SESSION_OWNERS[7]` still points to Registry B |
| Stale `close_all` on reused `conn_id` | Registry A opens `conn_id=8`; Registry B replaces `_SESSION_OWNERS[8]`; Registry A calls `close_all()` | `_SESSION_OWNERS[8]` remains owned by Registry B |
| Matching owner release | Registry A opens `conn_id=9` and calls `_drop_session(9)` / `close_all()` | `9` is removed from `_SESSION_OWNERS` |
| Remote loop cancels forwarded future | Remote loop cancels coroutine passed to `run_coroutine_threadsafe` while local task is not cancelled | `_forward` calls `_submit_raw(req.request_id, 410, b"")` and returns without raising `CancelledError` |
| Remote loop raises `RuntimeError` during await | Wrapped future fails with `RuntimeError("Event loop is closed")` | `_forward` calls `_submit_raw(req.request_id, 410, b"")` and returns cleanly |
| Local caller cancels `_forward` task | Local task awaiting `_forward` is cancelled (`task.cancel()`) | `asyncio.CancelledError` propagates to the local caller |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_asgi/_ws_bridge.py src/py/tests/unit/server/test_websocket_asgi.py
uv run --no-sync mypy src/py/vertebra/server/_asgi/_ws_bridge.py
uv run --no-sync pytest src/py/tests/unit/server/test_websocket_asgi.py -q --tb=short
```

## Acceptance Criteria

- `_SESSION_OWNERS_LOCK` guards every read, write, and owner-checked pop on `_SESSION_OWNERS`.
- Both `close_all` and `_drop_session` verify `(self, session.loop)` ownership before removing `_SESSION_OWNERS[conn_id]`.
- `_forward(self, owner, req)` distinguishes remote future cancellation/loop-close (`self._submit_raw(req.request_id, 410, b"")`) from local task cancellation (re-raised `CancelledError`).
- All tests in `test_websocket_asgi.py`, `ruff check`, and `mypy` pass with zero errors and zero inline `#` comments.
