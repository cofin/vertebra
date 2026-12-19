---
type: Task
id: "ch06:t05"
chapter_id: ch06-python-extensions-cli-build
title: "Add broker L1 statement cache, single-lock checkout, and stream dedup"
description: "Add process-local L1 statement cache, zero-alloc active_lease_count, single-lock acquire/release, direct non-blocking async ops, pin_session/WeakKeyDictionary/rollback-ID fixes, and base dedup (-650 to -850 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/extensions/broker/transport.py
  - src/py/vertebra/extensions/broker/_stream.py
  - src/py/vertebra/extensions/broker/_lease.py
  - src/py/vertebra/extensions/broker/dbrpc.py
  - src/py/vertebra/extensions/broker/host.py
  - src/py/vertebra/extensions/broker/plugin.py
files:
  - src/py/vertebra/extensions/broker/transport.py
  - src/py/vertebra/extensions/broker/_stream.py
  - src/py/vertebra/extensions/broker/_lease.py
  - src/py/vertebra/extensions/broker/dbrpc.py
  - src/py/vertebra/extensions/broker/host.py
  - src/py/vertebra/extensions/broker/plugin.py
tests:
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/extensions/broker/test_stream.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
estimated_loc: 440
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: broker-transport
    resource: repo:src/py/vertebra/extensions/broker/transport.py
    title: "Broker transport statement cache, lock bounce, async SyncPool offload, and pin_session race"
  - id: broker-stream
    resource: repo:src/py/vertebra/extensions/broker/_stream.py
    title: "SyncBrokerStream and AsyncBrokerStream duplication"
  - id: broker-host
    resource: repo:src/py/vertebra/extensions/broker/host.py
    title: "BrokerHost._send_rollback timestamp-based request_id collision"
  - id: broker-dbrpc
    resource: repo:src/py/vertebra/extensions/broker/dbrpc.py
    title: "DBRPC v2 frame encoding and response validation"
tags:
  - broker
  - ipc
  - concurrency
  - performance
  - debloat
---

# ch06:t05 — Broker Cache, Locking & Streams

## Objective & Scope Boundary

Accelerate shared-memory broker statement caching, lease acquire/release, and async non-blocking SHM calls while fixing concurrency/ID bugs and consolidating `extensions/broker/` by `650-850` LOC[^ch06-spec]. Exposes `active_lease_count` consumed by `ch06:t06`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/{transport,_stream,_lease,dbrpc,host,plugin}.py`

## Contracts & Edge Cases

1. **Process-local L1 statement cache (`transport.py`)**: Add a bounded lock-free/copy-on-write or lock-guarded L1 dictionary `dict[tuple[int, str], StatementPlan]` in `_BaseBrokerTransport.get_or_compile_statement` (capped at `max(256, self._config.statement_cache_capacity)`) that avoids SHM FFI lookup and msgpack/UTF-8 decoding on repeated hits[^broker-transport]. Clear matching entries in `invalidate_statements(dialect=..., raw_sql=...)` and `close()`.
2. **Zero-alloc `active_lease_count` (`transport.py`)**: Add `active_lease_count` property on `_BaseBrokerTransport` returning live active lease count directly without allocating a `BrokerMetrics` snapshot[^ch06-spec].
3. **Single-lock acquire/release & `cached_pid()` (`transport.py`)**: Replace `os.getpid()` with `cached_pid()`; merge `_resolve_partition` / `_register_acquired_lease` and `_release_impl` / `_record_pool_release` so each acquire or release acquires `self._lock` at most once[^broker-transport].
4. **Direct non-blocking `AsyncBrokerTransport` calls (`transport.py`)**: Call `_get_pinned_session_impl`, `_unpin_session_impl`, `_publish_impl`, `_drain_channel_impl`, and `_drain_all_channels_impl` directly without `SyncPool.default().submit_async` threadpool bounce[^broker-transport].
5. **`pin_session` race fix (`transport.py`)**: After calling `acquire()` outside `self._lock` in both sync and async `pin_session`, re-check `self._pinned_sessions.get(session_id)` under `self._lock`; if another caller won with an active lease, release the newly acquired redundant lease and return the winning lease[^broker-transport].
6. **`WeakKeyDictionary` snapshot (`transport.py`)**: In `AsyncBrokerTransport._on_slot_freed`, snapshot `list(self._waiter_queues.items())` under `self._waiter_lock` so concurrent event-loop GC cannot raise `RuntimeError: dictionary changed size during iteration`[^broker-transport].
7. **`BrokerHost._send_rollback` request ID (`host.py`)**: Replace `time.monotonic_ns()` with `self._transport._next_request_id()` so concurrent rollbacks receive strictly unique monotonic IDs[^broker-host].
8. **Base unification (`-650` to `-850` LOC)**: Consolidate duplicated transaction/savepoint/route helpers into `_BaseBrokerTransport`, duplicated cursor iteration/close/cancel state logic into `_BaseBrokerStream`[^broker-stream], and trim redundant frame/lease helpers in `dbrpc.py`, `_lease.py`, and `plugin.py`[^broker-dbrpc].

## Test Matrix

| Scenario | Assertion |
|---|---|
| `get_or_compile_statement` repeated calls + `invalidate_statements` | Second lookup hits L1 without calling native `stmt_cache.lookup`; invalidation clears L1 entry |
| Concurrent `pin_session` for same `session_id` (sync & async) | Exactly one lease stays pinned; losing acquired lease is cleanly released (zero leaked slots) |
| `AsyncBrokerTransport.{publish,drain_channel,get_pinned_session,unpin_session}` | Executes directly without submitting to `SyncPool` |
| `AsyncBrokerTransport._on_slot_freed` while an old loop is GC'd | Snapshots `_waiter_queues` safely without `RuntimeError` |
| `BrokerHost._send_rollback` rapid concurrent recovery | Produces strictly increasing unique `request_id`s from transport counter |
| `transport.active_lease_count` vs `transport.metrics().active_leases` | Exact numeric match without constructing `BrokerMetrics` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/broker
uv run --no-sync mypy src/py/vertebra/extensions/broker
uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py src/py/tests/unit/extensions/broker/test_stream.py src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/unit/extensions/broker/test_lease_broker.py -q --tb=short
```

## Acceptance Criteria

- [ ] L1 statement cache accelerates hits and stays coherent with `invalidate_statements()`.
- [ ] `pin_session` double-check prevents lease leaks under concurrent callers.
- [ ] `AsyncBrokerTransport` calls non-blocking SHM/dict helpers directly and snapshots `_waiter_queues`.
- [ ] `BrokerHost._send_rollback` uses monotonic transport request IDs.
- [ ] Net LOC in `extensions/broker/` drops by `650-850` lines with all broker unit suites passing.

[^ch06-spec]: `../spec.md`
[^broker-transport]: `src/py/vertebra/extensions/broker/transport.py`
[^broker-stream]: `src/py/vertebra/extensions/broker/_stream.py`
[^broker-host]: `src/py/vertebra/extensions/broker/host.py`
[^broker-dbrpc]: `src/py/vertebra/extensions/broker/dbrpc.py`
