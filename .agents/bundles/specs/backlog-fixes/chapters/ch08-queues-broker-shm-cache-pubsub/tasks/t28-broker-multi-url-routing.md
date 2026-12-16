---
type: Task
id: "ch08:t28"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Support multi-URL primary and read-replica routing in BrokerHost and DatabaseRegistry (#499)"
description: "Allow BrokerHost, DatabaseRegistry, and _BaseBrokerTransport to register primary plus named replica pool URLs and route lease acquisition hints."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t27"
read_set:
  - "src/py/vertebra/extensions/broker/host.py:182-212"
  - "src/py/vertebra/extensions/broker/transport.py:194-213"
  - "src/py/vertebra/extensions/broker/transport.py:420-457"
  - "src/py/vertebra/db/registry.py:160-235"
  - "src/py/tests/unit/db/test_registry.py:1-60"
files:
  - src/py/vertebra/extensions/broker/host.py
  - src/py/vertebra/extensions/broker/transport.py
  - src/py/vertebra/db/registry.py
tests:
  - src/py/tests/unit/extensions/broker/test_lease_broker.py
  - src/py/tests/unit/db/test_registry.py
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: broker-host
    resource: "repo:src/py/vertebra/extensions/broker/host.py::BrokerHost"
    title: "BrokerHost engine pool management"
  - id: broker-transport
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::_BaseBrokerTransport"
    title: "Broker transport partition routing"
  - id: db-registry
    resource: "repo:src/py/vertebra/db/registry.py::DatabaseRegistry"
    title: "Named database registry and shared broker pools"
tags:
  - broker
  - routing
  - read-replica
  - registry
  - issue-499
completed_at: 2026-12-16T22:48:34Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#499` by allowing `BrokerHost`, `DatabaseRegistry`, and `_BaseBrokerTransport` to define and route primary and named read-replica pool URLs under a single broker host with explicit lease routing hints[^broker-host][^broker-transport][^db-registry].

Scope boundaries:
- Do not modify `extensions/sqlspec/` (`ch09` owns SQLSpec replica routing integration).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/host.py:182-212` — `register_engine_pool` and `open_engine_pool`[^broker-host]
- `src/py/vertebra/extensions/broker/transport.py:194-213` — `register_partition`[^broker-transport]
- `src/py/vertebra/extensions/broker/transport.py:420-457` — `_resolve_partition`[^broker-transport]
- `src/py/vertebra/db/registry.py:160-235` — `DatabaseRegistry` initialization and `pool_fingerprint`[^db-registry]
- `src/py/tests/unit/db/test_registry.py:1-60` — shared broker registry tests

## Symbol & Signature Contracts

1. **`src/py/vertebra/extensions/broker/transport.py`**:
   - Add `register_pool_routes(self, pool_name: str, *, primary_url: str, replica_urls: Mapping[str, str] | Sequence[str] = (), pool_size: int | None = None, max_overflow: int | None = None) -> dict[str, int]` registering `"<pool_name>"` (primary) and `"<pool_name>:replica:<role>"` (or `"<pool_name>:<replica_name>"`) partitions, plus `resolve_route_bind_key(self, pool_name: str, *, role: str = "primary", replica_name: str | None = None) -> str` returning the matching partition bind key (round-robin or named replica when `role == "read"` / `replica_name` is given, falling back cleanly to primary when no replicas are configured).
   - Accept optional `role: Literal["primary", "read"] | None = None` / `replica_name: str | None = None` on `SyncBrokerTransport.acquire(...)` and `AsyncBrokerTransport.acquire(...)` (defaulting `None` so existing callers remain identical).
2. **`src/py/vertebra/extensions/broker/host.py`**:
   - Add `open_multi_url_pool(self, pool_name: str, dialect_tag: int, *, primary_url: str, replica_urls: Mapping[str, str] | Sequence[str] = (), max_size: int | None = None, replica_max_size: int | None = None) -> dict[str, int]` opening native engine pools on the owning thread for the primary and each replica URL, registering each partition on `self._transport`, and closing all registered primary + replica pools in `stop()`.
3. **`src/py/vertebra/db/registry.py`**:
   - Add `register_pool(self, name: str, primary: AnyDatabaseConfig | BaseDatabaseConfig | str, *, replicas: Mapping[str, AnyDatabaseConfig | BaseDatabaseConfig | str] | Sequence[AnyDatabaseConfig | BaseDatabaseConfig | str] = ()) -> None` and `get_driver(name, *, role: Literal["primary", "read"] = "primary", replica_name: str | None = None)` / `get_sync_driver(...)` / `resolve_pool_route(...)` routing read hints across registered replicas with primary fallback.

## Edge Cases & Error Semantics

- **Unknown `replica_name`**: Raise `KeyError` when an explicit `replica_name` is requested that was not registered, whereas `role="read"` without `replica_name` selects among registered replicas or falls back to primary when none exist.
- **Shutdown cleanup**: `BrokerHost.stop()` closes every primary and replica `engine_pool_id` tracked in `self._pools`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/broker/test_lease_broker.py`**: Add `@pytest.mark.parametrize` test verifying `BrokerHost.open_multi_url_pool`, primary vs read-replica `acquire(..., role="read", replica_name=...)` lease partition routing, fallback to primary, and `stop()` closing all pools.
- **`src/py/tests/unit/db/test_registry.py`**: Verify `DatabaseRegistry.register_pool` routes `role="primary"` vs `role="read"` / `replica_name=...` through a single shared broker host.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/broker/host.py src/py/vertebra/extensions/broker/transport.py src/py/vertebra/db/registry.py src/py/tests/unit/extensions/broker/test_lease_broker.py src/py/tests/unit/db/test_registry.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/broker/host.py src/py/vertebra/extensions/broker/transport.py src/py/vertebra/db/registry.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_lease_broker.py src/py/tests/unit/db/test_registry.py -q --tb=short`

## Acceptance Criteria

- A single `BrokerHost` and `DatabaseRegistry` route primary and named read-replica leases across distinct backend URLs and tear down all pools on `stop()`.
- Ruff, Mypy, and targeted pytest pass.

## Notes & Discoveries

- `ch09` (`#500`) builds SQLSpec read-replica routing on top of these `DatabaseRegistry` and broker routing primitives.
- `DatabaseRegistry(broker=host)` accepts a `BrokerHost` directly (extracting `host.transport` for driver lease compatibility with `CommonDriverMixin._classify_driver_broker` and storing `host` in `registry.broker_host`), a broker transport, a `LeaseBroker`, or `None`.
- Note on `src/py/tests/unit/db/test_registry.py`: 6 pre-existing `__all__` assertions (`test_databricks_adapter_lazy_exports_and_registry_dispatch`, `test_mongodb_registry_url_dispatch`, `test_db2_registry_url_dispatch`) fail on the branch because `ch06` added `*Pipeline` exports to those adapters' `__all__` without updating `test_registry.py`; left untouched as out-of-scope for `ch08:t28`. All 63 remaining tests in `test_registry.py` (including all 3 parametrized `register_pool` cases) and all 46 tests in `test_lease_broker.py` pass.
- Shared `.agents/bundles/knowledge/` chapters were left untouched per `ch08` Non-Goals (`ch12` owns shared docs and limitation updates).
