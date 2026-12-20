---
type: Task
id: "ch01:t05"
chapter_id: ch01-baseline-and-p0-safety
title: "Fix thread-local JSON encoders, lock-free SIGTERM, and async LameDuck refcounting"
description: "Isolate custom msgspec.json.Encoder caches per thread for 3.14t safety, remove lock acquisition from Worker.handle_sigterm, and wire async-aware thread-safe refcounting into LameDuckController."
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/lifecycle.py
  - src/py/vertebra/server/worker/runner.py
files:
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/lifecycle.py
  - src/py/vertebra/server/worker/runner.py
tests:
  - src/py/tests/unit/utils/test_serializers.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 210
plan_revision: 3
plan_commit: f9db7db3
commit: 91027aa7
last_verified_at: "2026-12-20T01:32:30Z"
last_verified_commit: 91027aa7
verification_evidence: "ruff check/format, mypy 3 files clean, pytest 112 passed"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch01-spec
    resource: ../spec.md
    title: "Chapter 01 specification"
  - id: py-json
    resource: repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes_with_encoders
    title: "Process-global mutable msgspec Encoder cache race on 3.14t"
  - id: py-lifecycle
    resource: repo:src/py/vertebra/utils/lifecycle.py::LameDuckController
    title: "LameDuckController in-flight request counter"
  - id: py-runner
    resource: repo:src/py/vertebra/server/worker/runner.py::Worker
    title: "Worker.handle_sigterm lock acquisition and sync-only LameDuck release"
tags:
  - python
  - freethreaded
  - serializers
  - worker
  - signals
  - safety
---

# Fix thread-local JSON encoders, lock-free SIGTERM, and async LameDuck refcounting

## Objective & Scope Boundary

Fix three P0 Python runtime concurrency and shutdown bugs: shared mutable `msgspec.json.Encoder` corruption on free-threaded `3.14t`/`3.15t`, lock acquisition inside the `SIGTERM` signal handler, and premature lame-duck drain killing in-flight async tasks[^ch01-spec]. Do not apply hot-path serializer or batch-loop optimizations reserved for `ch04`.

## Bounded Read Manifest

- `src/py/vertebra/utils/serializers/_json.py` — `_CUSTOM_ENCODERS` global dict and `encode_json_bytes_with_encoders`[^py-json].
- `src/py/vertebra/utils/lifecycle.py` — `LameDuckController` counter and `enter_lame_duck` methods[^py-lifecycle].
- `src/py/vertebra/server/worker/runner.py` — `Worker.handle_sigterm`, main drain loop, and `Worker._process_batch` / `Worker._process_native_batch` `acquire_request`/`release_request` pairing[^py-runner].

## Contracts & Edge Cases

1. **Thread-local custom JSON encoders (`src/py/vertebra/utils/serializers/_json.py::encode_json_bytes_with_encoders`)**:
   - Replace the process-global `_CUSTOM_ENCODERS` `dict[key, Encoder]` with a `threading.local()` per-thread cache bounded to `_MAX_CUSTOM_ENCODERS` (evicting the oldest entry per thread on overflow) so two `3.14t`/`3.15t` threads never call `.encode()` concurrently on the same `msgspec.json.Encoder`[^py-json].
   - Preserve exact fallback behavior when `type_encoders` is unhashable (`TypeError`) or empty (`encode_json_bytes(data)`).
   - Remove `_CUSTOM_ENCODER_LOCK` if no cross-thread mutable structure remains.
2. **Lock-free `Worker.handle_sigterm` (`src/py/vertebra/server/worker/runner.py::Worker.handle_sigterm`)**:
   - `handle_sigterm` must ONLY set a simple boolean flag (`self._sigterm_pending = True`) and trigger a non-blocking wakeup (e.g., `self._stop_event.set()` or wakeup fd) without calling `self._shm_policy.validate_environment()` or `self._zpages.set_worker_state(...)` (which acquires `self._zpages._lock` and deadlocks if `SIGTERM` interrupts a thread holding that lock)[^py-runner].
   - Move `self._shm_policy.validate_environment()`, `self._lame_duck.enter_lame_duck()`, and `self._zpages.set_worker_state(self._loop_pool_name, "draining")` into a deferred helper (`self._process_pending_sigterm()`) invoked at safe points on the worker main loop.
   - Preserve direct programmatic behavior when tests call `worker.handle_sigterm()` followed by loop polling or draining checks (expose `self._lame_duck.enter_lame_duck()` safely using lock-free boolean assignment if `is_lame_duck` is checked immediately after `handle_sigterm`, while deferring `_zpages` lock acquisition and SHM validation to the main loop).
3. **Async-aware thread-safe `LameDuckController` (`src/py/vertebra/utils/lifecycle.py::LameDuckController`, `src/py/vertebra/server/worker/runner.py::Worker._process_batch`, `Worker._process_native_batch`)**:
   - Protect `LameDuckController._in_flight` mutations (`acquire_request`, `release_request`, `in_flight`) with a `threading.Lock` so concurrent worker threads and event-loop threads never lose decrements on `3.14t`/`3.15t`[^py-lifecycle].
   - Add `track_task(task: asyncio.Task[Any]) -> None` (or `acquire_async()` + done-callback release) on `LameDuckController` and wire async task dispatches in `Worker._process_batch` and `Worker._process_native_batch` so `in_flight` remains `> 0` until scheduled async coroutines actually finish rather than dropping to `0` as soon as batch dispatch returns[^py-runner].
   - Ensure `release_request` clamps at `0` and never raises if a task is cancelled before completion.

## Test Matrix

| Defect / Area | Test File | Assertion |
|---|---|---|
| Thread-local `encode_json_bytes_with_encoders` | `src/py/tests/unit/utils/test_serializers.py` | 8 threads concurrently encoding distinct payloads with custom type encoders produce exact JSON with distinct per-thread `Encoder` instances and zero corrupted bytes. |
| Lock-free `handle_sigterm` | `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` | Calling `worker.handle_sigterm()` while another thread (or same thread in re-entrant hook) holds `worker.zpages._lock` returns immediately without deadlocking; deferred loop tick updates zPages state to `"draining"`. |
| Async-aware `LameDuckController` | `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` | Scheduling an async request that yields on an `asyncio.Event` keeps `lame_duck.in_flight >= 1` after batch dispatch returns and decrements to `0` only after the coroutine finishes or cancels. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/lifecycle.py src/py/vertebra/server/worker/runner.py
uv run --no-sync mypy src/py/vertebra/utils/serializers/_json.py src/py/vertebra/utils/lifecycle.py src/py/vertebra/server/worker/runner.py
uv run --no-sync pytest src/py/tests/unit/utils/test_serializers.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short
```

## Acceptance Criteria

- [ ] `encode_json_bytes_with_encoders` caches encoders in `threading.local()` and passes multi-thread contention tests.
- [ ] `Worker.handle_sigterm` acquires zero locks and defers `_zpages.set_worker_state` and SHM validation to safe worker-loop points.
- [ ] `LameDuckController` accurately tracks both sync batches and in-flight async tasks until completion or cancellation.

[^ch01-spec]: `../spec.md`
[^py-json]: `src/py/vertebra/utils/serializers/_json.py::encode_json_bytes_with_encoders`
[^py-lifecycle]: `src/py/vertebra/utils/lifecycle.py::LameDuckController`
[^py-runner]: `src/py/vertebra/server/worker/runner.py::Worker`
