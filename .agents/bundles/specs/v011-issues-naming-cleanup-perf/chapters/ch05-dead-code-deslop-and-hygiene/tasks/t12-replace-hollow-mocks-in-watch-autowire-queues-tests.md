---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t12"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Replace hollow mocks and private test hooks in watch, autowire, and queues tests"
description: "Replace MagicMock, AsyncMock, and private _broadcast/_send_to_clients calls with concrete typed fakes, real framework objects, and public seams."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/build/codegen/_watch.py:193-277"
  - "src/py/tests/unit/build/codegen/test_watch.py:77-160"
  - "src/py/vertebra/extensions/litestar/autowire/integration.py:25-90"
  - "src/py/tests/unit/extensions/litestar/test_autowire.py:1-54"
  - "src/py/tests/unit/extensions/litestar/test_queues.py:511-546"
  - "src/py/tests/unit/extensions/litestar/test_queues.py:640-798"
  - "src/py/tests/unit/extensions/litestar/test_queues.py:1550-1581"
  - "src/py/tests/unit/extensions/litestar/test_queues.py:1794-1842"
files: []
tests:
  - src/py/tests/unit/build/codegen/test_watch.py
  - src/py/tests/unit/extensions/litestar/test_autowire.py
  - src/py/tests/unit/extensions/litestar/test_queues.py
estimated_loc: 145
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-watch-test
    resource: src/py/tests/unit/build/codegen/test_watch.py
    title: "HMR event router unit tests"
  - id: src-autowire-test
    resource: src/py/tests/unit/extensions/litestar/test_autowire.py
    title: "Litestar autowire integration unit tests"
  - id: src-queues-test
    resource: src/py/tests/unit/extensions/litestar/test_queues.py
    title: "Litestar queues extension unit tests"
tags:
  - deslop
  - testing
  - python
completed_at: 2026-12-09T23:50:00Z
blocked_reason: null
---

# Task t12: Replace Hollow Mocks and Private Hooks in Unit Tests

## Objective & Scope Boundary

Remove `MagicMock`, `AsyncMock`, and private `_broadcast`/`_send_to_clients` test coupling in `test_watch.py` [^src-watch-test], `extensions/litestar/test_autowire.py` [^src-autowire-test], and `extensions/litestar/test_queues.py` [^src-queues-test] under `REQ-14`. Preserve every behavioral assertion while testing through public seams and concrete types. Use post-`ch01` names (`SharedExecutionBackend`, `SharedQueueBackend`, `SharedQueue`) in `test_queues.py`.

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/_watch.py:193-277` — `HmrEventRouter` public `set_event_loop`, `subscribe`, `unsubscribe`, `client_count`, and `route_event`.
- `src/py/tests/unit/build/codegen/test_watch.py:77-160` — `MagicMock` bridge/callback tests, `patch.object(router, "_broadcast")`, and direct `router._send_to_clients`.
- `src/py/vertebra/extensions/litestar/autowire/integration.py:25-90` — `AutowireBridgeIntegration` and `ensure_autowire_before_route_compiler`.
- `src/py/tests/unit/extensions/litestar/test_autowire.py:1-54` — `MagicMock` `context` and `app_config` tests.
- `src/py/tests/unit/extensions/litestar/test_queues.py:511-546`, `640-798`, `1550-1581`, `1794-1842` — all 13 `MagicMock`/`AsyncMock` sites.

## Contracts & Edge Cases

- In `src/py/tests/unit/build/codegen/test_watch.py`:
  - Remove `from unittest.mock import AsyncMock, MagicMock, patch`.
  - Add minimal concrete doubles `_RecordingBridge` (records `changed_files: list[list[Path]]` in `invalidate`), `_RecordingClient` (records `messages: list[str]` in `async def send_text`), and `_FailingClient` (raises `ConnectionError("gone")` in `send_text`).
  - Test config full-reload and stale client pruning through `router.set_event_loop(loop)`, `router.subscribe(...)`, and `router.route_event(...)` under `@pytest.mark.anyio`. Record `before = set(asyncio.all_tasks(loop))` before calling `route_event(...)`. Flush the `call_soon_threadsafe` callback with `ready = loop.create_future(); loop.call_soon(ready.set_result, None); await ready`. Next, await `asyncio.gather(*(t for t in asyncio.all_tasks(loop) if t not in before))`, then assert decoded JSON payloads and `router.client_count == 1`. Do not use bare `asyncio.sleep(0)`.
- In `src/py/tests/unit/extensions/litestar/test_autowire.py`:
  - Remove `from unittest.mock import MagicMock`.
  - Use real `AppConfig` (`litestar.config.app`) and real `AutowireContext(app_config=app_config, config=AutowireConfig(domain_packages="app.domain"), feature_packages=(), controllers=[], listeners=[])` (`litestar_autowire.integrations`).
- In `src/py/tests/unit/extensions/litestar/test_queues.py`:
  - Remove `from unittest.mock import AsyncMock, MagicMock`.
  - Replace `service_mock`/`record_mock` in `test_shm_execution_backend_execute` with a concrete `_RecordingQueueService` implementing `async def execute_record(self, record, *, worker_id)` and a real `QueuedTaskRecord(task_name="demo")`.
  - Replace `task_mock`/`record_mock`/`missing_mock`/`default_mock`/`bad_task`/`ok_task` in `DITaskDependencyProvider` tests with a frozen `_TaskStub(msgspec.Struct, frozen=True)` carrying `fn: Callable[..., Any]` and `name: str = "demo"` paired with real `QueuedTaskRecord(task_name=...)`.
  - Replace `sqlspec_cfg_mock`, `primary_cfg`, `heartbeat_cfg`, `sqlspec_instance`, and `queue_store_class`/`events_store_class` with concrete typed stub classes (defining `is_replica = False`, `_is_replica = False`, `driver_features: dict[str, Any] = {}`, and real `SQLSpec()` instance).
- Keep zero inline `#` comments in edited Python files.

## Test Matrix

| Case | File | Observable Assertion |
| :--- | :--- | :--- |
| Public-seam HMR routing and stale pruning | `src/py/tests/unit/build/codegen/test_watch.py` | Zero `unittest.mock` imports; config and frontend events deliver real JSON to subscribed clients and drop failing sockets. |
| Real Litestar `AppConfig` and `AutowireContext` | `src/py/tests/unit/extensions/litestar/test_autowire.py` | Zero `MagicMock` usages; `on_autowire` sets `state["vertebra_autowired"] = True` and plugin reordering runs on real `AppConfig`. |
| Concrete queue records, tasks, and configs | `src/py/tests/unit/extensions/litestar/test_queues.py` | Zero `MagicMock` or `AsyncMock` usages; all execution, DI provider, and `create_sqlspec_queue_config` tests pass unchanged. |

## Verification

Run the three test files and Python static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/build/codegen/test_watch.py src/py/tests/unit/extensions/litestar/test_autowire.py src/py/tests/unit/extensions/litestar/test_queues.py -q --tb=short
uv run --no-sync ruff check src/py/tests/unit/build/codegen/test_watch.py src/py/tests/unit/extensions/litestar/test_autowire.py src/py/tests/unit/extensions/litestar/test_queues.py
uv run --no-sync mypy src/py/tests/unit/build/codegen/test_watch.py src/py/tests/unit/extensions/litestar/test_autowire.py src/py/tests/unit/extensions/litestar/test_queues.py
```

## Acceptance Criteria

- [ ] `MagicMock`, `AsyncMock`, and `patch` are removed from all three test files.
- [ ] `test_watch.py` no longer calls private `_broadcast` or `_send_to_clients`.
- [ ] All tests, `ruff`, and `mypy` pass with zero errors.

[^src-watch-test]: `src/py/tests/unit/build/codegen/test_watch.py` — HMR event router unit tests.
[^src-autowire-test]: `src/py/tests/unit/extensions/litestar/test_autowire.py` — Litestar autowire integration unit tests.
[^src-queues-test]: `src/py/tests/unit/extensions/litestar/test_queues.py` — Litestar queues extension unit tests.
