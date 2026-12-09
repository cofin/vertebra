---
type: Task
id: "ch01-naming-sweep:t19"
chapter_id: ch01-naming-sweep
title: "Rename SQLSpec BrokerRPC*, ChangeFeed*EventsBackend, and finalize SQLSpec broker tests"
description: "Rename BrokerRpcRequest, BrokerRpcResponse, ChangeFeedSyncEventBackend, and ChangeFeedAsyncEventBackend across SQLSpec providers, events, proxy, and tests."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t17"
  - "ch01-naming-sweep:t18"
read_set:
  - "src/py/vertebra/extensions/sqlspec/__init__.py:25-75"
  - "src/py/vertebra/extensions/sqlspec/__init__.py:495-520"
  - "src/py/vertebra/extensions/sqlspec/events.py:40-120"
  - "src/py/vertebra/extensions/sqlspec/events.py:515-540"
  - "src/py/vertebra/extensions/sqlspec/provider/rpc.py:1-51"
  - "src/py/vertebra/extensions/sqlspec/provider/__init__.py:1-32"
  - "src/py/vertebra/extensions/sqlspec/provider/_base.py:1-55"
  - "src/py/vertebra/extensions/sqlspec/provider/_sync.py:70-100"
  - "src/py/vertebra/extensions/sqlspec/provider/_async.py:70-100"
  - "src/py/vertebra/extensions/sqlspec/proxy.py:775-800"
files:
  - src/py/vertebra/extensions/sqlspec/__init__.py
  - src/py/vertebra/extensions/sqlspec/events.py
  - src/py/vertebra/extensions/sqlspec/proxy.py
  - src/py/vertebra/extensions/sqlspec/provider/__init__.py
  - src/py/vertebra/extensions/sqlspec/provider/_base.py
  - src/py/vertebra/extensions/sqlspec/provider/_sync.py
  - src/py/vertebra/extensions/sqlspec/provider/_async.py
  - src/py/vertebra/extensions/sqlspec/provider/rpc.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
estimated_loc: 195
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-sqlspec-init
    resource: src/py/vertebra/extensions/sqlspec/__init__.py
    title: "SQLSpec extension root exports"
  - id: src-sqlspec-rpc
    resource: src/py/vertebra/extensions/sqlspec/provider/rpc.py
    title: "SQLSpec broker RPC payload structs"
  - id: src-sqlspec-events
    resource: src/py/vertebra/extensions/sqlspec/events.py
    title: "SQLSpec change-feed events backends"
tags:
  - naming
  - python
  - sqlspec
  - broker
---

# Task t19 — Rename SQLSpec BrokerRPC*, ChangeFeed*EventsBackend, and finalize SQLSpec broker tests

## Objective & Scope Boundary

Rename `BrokerRpcRequest` -> `BrokerRPCRequest`, `BrokerRpcResponse` -> `BrokerRPCResponse` [^src-sqlspec-rpc], `ChangeFeedSyncEventBackend` -> `ChangeFeedSyncEventsBackend`, and `ChangeFeedAsyncEventBackend` -> `ChangeFeedAsyncEventsBackend` [^src-sqlspec-events]. Update top-level `extensions/sqlspec/__init__.py` [^src-sqlspec-init] and SQLSpec test files for `BigQueryConnection`, `SpannerConnection`, `SyncBrokerTransport`, `AsyncBrokerTransport`, `SyncSessionBroker`, `AsyncSessionBroker`, and `AWSRDSIAMTokenProvider`. Top-level broker transport imports and `SyncBrokerInput`/`AsyncBrokerInput` in `sqlspec/_leases.py` and `sqlspec/plugin.py` were already updated atomically in `t13`. Do not touch upstream `litestar.testing.TestClient` in `test_config_generics.py`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/__init__.py:25-75,495-520` — package exports and lazy map.
- `src/py/vertebra/extensions/sqlspec/events.py:40-120,515-540` — change-feed backend classes and error messages.
- `src/py/vertebra/extensions/sqlspec/provider/{__init__,_base,_sync,_async,rpc}.py` (`__init__.py:1-32`, `rpc.py:1-51`) and `proxy.py:775-800` — `BrokerRpcRequest`/`BrokerRpcResponse` definitions, casts, and error strings.

## Contracts & Edge Cases

- Rename all 4 SQLSpec classes with zero aliases:
  - `BrokerRpcRequest` -> `BrokerRPCRequest`
  - `BrokerRpcResponse` -> `BrokerRPCResponse`
  - `ChangeFeedSyncEventBackend` -> `ChangeFeedSyncEventsBackend`
  - `ChangeFeedAsyncEventBackend` -> `ChangeFeedAsyncEventsBackend`
- Update error messages and casts in `events.py:111,526`, `provider/_{sync,async}.py:85,86`, and `proxy.py:788,1415`.
- Update `sqlspec/__init__.py` lazy exports and `__all__` for `BigQueryConnection`, `SpannerConnection`, `BrokerRPC*`, and `ChangeFeed*EventsBackend`.
- Update `test_config_generics.py`, `test_events.py`, `test_provider.py`, and `test_proxy.py` (preserving `from litestar.testing import TestClient` in `test_config_generics.py`).

## Test Matrix

- SQLSpec config generics, events, provider, and proxy unit tests.
- Ruff check across `src/py/vertebra/extensions/sqlspec/`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_config_generics.py src/py/tests/unit/extensions/sqlspec/test_events.py src/py/tests/unit/extensions/sqlspec/test_provider.py src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/
```

## Acceptance Criteria

- Zero occurrences of `BrokerRpc*`, `ChangeFeed*EventBackend`, `*ConnectionShim`, `*SHMBrokerTransport`, or `*SHMSessionBroker` remain in `src/py/vertebra/extensions/sqlspec/` or owned tests.
- `sqlspec/__init__.py` exports `BigQueryConnection`, `SpannerConnection`, `BrokerRPCRequest`, `BrokerRPCResponse`, `ChangeFeedSyncEventsBackend`, and `ChangeFeedAsyncEventsBackend`.
- All verification commands exit `0`.

[^src-sqlspec-init]: `src/py/vertebra/extensions/sqlspec/__init__.py` — SQLSpec extension root exports.
[^src-sqlspec-rpc]: `src/py/vertebra/extensions/sqlspec/provider/rpc.py` — SQLSpec broker RPC payload structs.
[^src-sqlspec-events]: `src/py/vertebra/extensions/sqlspec/events.py` — SQLSpec change-feed events backends.
