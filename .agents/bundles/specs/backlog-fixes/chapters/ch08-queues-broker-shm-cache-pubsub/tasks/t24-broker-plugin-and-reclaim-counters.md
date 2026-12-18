---
type: Task
id: "ch08:t24"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Wire BrokerPlugin state keys/shutdown/unlink, transport close(), and reclaim_worker counters (#549)"
description: "Honor config.state_key and register shutdown/unlink hooks in BrokerPlugin, implement transport close(), and update _pool_counters and _pinned_sessions in reclaim_worker."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t23"
read_set:
  - "src/py/vertebra/extensions/broker/plugin.py:121-185"
  - "src/py/vertebra/extensions/broker/transport.py:214-225"
  - "src/py/vertebra/extensions/broker/transport.py:627-646"
  - "src/py/vertebra/extensions/broker/transport.py:948-960"
  - "src/py/tests/unit/extensions/broker/test_shm_broker.py:138-165"
files:
  - src/py/vertebra/extensions/broker/plugin.py
  - src/py/vertebra/extensions/broker/transport.py
tests:
  - src/py/tests/unit/extensions/broker/test_transport.py
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: broker-plugin
    resource: "repo:src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin"
    title: "BrokerPlugin app init and state registration"
  - id: broker-transport
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::_BaseBrokerTransport"
    title: "Broker transport reclaim_worker and close lifecycle"
tags:
  - broker
  - plugin
  - lifecycle
  - bugfix
  - issue-549
completed_at: 2026-12-16T21:29:33Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#549` across `BrokerPlugin` (`plugin.py`) and broker transports (`transport.py`): honor custom `config.state_key` without overwriting `"db_broker"`, register shutdown/unlink cleanup hooks in `on_app_init`, release transport resources in `SyncBrokerTransport.close()`/`AsyncBrokerTransport.close()`, and update `_pool_counters` and `_pinned_sessions` in `reclaim_worker`[^broker-plugin][^broker-transport].

Scope boundaries:
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/plugin.py:121-185` — `BrokerPlugin.on_app_init`[^broker-plugin]
- `src/py/vertebra/extensions/broker/transport.py:214-225` — `reclaim_worker`[^broker-transport]
- `src/py/vertebra/extensions/broker/transport.py:627-646` — `_reclaim_worker_leases_impl`[^broker-transport]
- `src/py/vertebra/extensions/broker/transport.py:948-960` — `SyncBrokerTransport.close`[^broker-transport]
- `src/py/tests/unit/extensions/broker/test_shm_broker.py:138-165` — worker reclaim tests

## Symbol & Signature Contracts

1. **`src/py/vertebra/extensions/broker/plugin.py`**:
   - In `on_app_init`, store the transport at `self.config.state_key` (`install_state`) and plugin at `f"{self.config.state_key}_plugin"` (using `setdefault` for legacy `"db_broker"` / `"db_broker_plugin"` only when `self.config.state_key == "db_broker"`, never clobbering another plugin's keys when `state_key` is customized).
   - Register a shutdown callback on `app_config.on_shutdown` (when it is a `list`) that unlinks the segment if `self._transport.created` and closes `self._transport` (using `SyncPool` or `await transport.aclose()` for async transports).
2. **`src/py/vertebra/extensions/broker/transport.py`**:
   - In `reclaim_worker(worker_pid)`: delegate to `reclaim = self._reclaim_worker_leases_impl(worker_pid)` and return `len(reclaimed)` so `_active_leases`, `_pinned_sessions`, and `_pool_counters` (including `quarantined`, `total_quarantined`, `total_reclaimed`, and `active_leases`) update identically to `reclaim_worker_leases`.
   - Implement `SyncBrokerTransport.close()` and `AsyncBrokerTransport.close()` / `async def aclose()` to cancel active waiter watcher tasks, clear pending waiters, and clear `_active_leases`/`_pinned_sessions`. Release native handles cleanly without breaking callers that unlink before calling `close()`.

## Edge Cases & Error Semantics

- **Multiple `BrokerPlugin` instances with distinct `state_key`**: Registering two `BrokerPlugin` instances (`state_key="primary_broker"` and `state_key="analytics_broker"`) must preserve both without overwriting each other's state entries.
- **Idempotent `close()` / `aclose()`**: Calling `close()` or `aclose()` multiple times must be a safe no-op.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/broker/test_transport.py`**: Verify custom `BrokerConfig(state_key=...)` isolation in `BrokerPlugin.on_app_init`, shutdown hook execution closing and unlinking owned segments, and `SyncBrokerTransport.close()` / `AsyncBrokerTransport.aclose()` cleanup.
- **`src/py/tests/unit/extensions/broker/test_shm_broker.py`**: Verify `reclaim_worker(worker_pid)` clears `_pinned_sessions` and updates `_pool_counters` (`active_leases`, `quarantined`, `total_reclaimed`, `total_quarantined`) consistently with `reclaim_worker_leases`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/broker/plugin.py src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_transport.py src/py/tests/unit/extensions/broker/test_shm_broker.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/broker/plugin.py src/py/vertebra/extensions/broker/transport.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py src/py/tests/unit/extensions/broker/test_shm_broker.py -q --tb=short`

## Acceptance Criteria

- `BrokerPlugin` honors `config.state_key` and wires shutdown/unlink cleanup.
- `SyncBrokerTransport.close()` / `AsyncBrokerTransport.close()` release waiter/tracking resources, and `reclaim_worker` keeps `_pool_counters` and `_pinned_sessions` accurate.

## Notes & Discoveries

- Delegating `reclaim_worker` through `_reclaim_worker_leases_impl` eliminates divergence between `reclaim_worker` and `reclaim_worker_leases`.
- Updated `test_broker_plugin_vertebra_app_config_persists_di_and_state` and `test_broker_plugin_host_framework_attribute_state_and_zpages` in `src/py/tests/unit/extensions/broker/test_transport.py` to assert `{state_key}_plugin` and non-clobbering `"db_broker"` isolation when `state_key != "db_broker"`.
- Verified with scoped `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` on the owned broker modules and tests; skipped repo-wide `make lint` auto-fixes to avoid mutating files owned by parallel `ch08` tasks.
