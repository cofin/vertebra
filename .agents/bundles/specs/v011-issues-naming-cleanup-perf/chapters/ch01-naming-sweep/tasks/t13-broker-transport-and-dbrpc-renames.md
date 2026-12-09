---
type: Task
id: "ch01-naming-sweep:t13"
chapter_id: ch01-naming-sweep
title: "Rename broker transport and Python DBRPC classes"
description: "Rename SyncSHMBrokerTransport, AsyncSHMBrokerTransport, _BaseSHMBrokerTransport, and Python DbRpc* structs across broker, db callers, benchmarks, and all unguarded top-level runtime importers."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t10"
  - "ch01-naming-sweep:t16"
read_set:
  - "src/py/vertebra/extensions/broker/__init__.py:1-72"
  - "src/py/vertebra/extensions/broker/dbrpc.py:1-147"
  - "src/py/vertebra/extensions/broker/transport.py:30-95"
  - "src/py/vertebra/extensions/broker/transport.py:640-675"
  - "src/py/vertebra/extensions/broker/_lease.py:1-55"
  - "src/py/vertebra/extensions/broker/_stream.py:1-55"
  - "src/py/vertebra/extensions/broker/host.py:1-55"
  - "src/py/vertebra/extensions/broker/plugin.py:1-55"
  - "src/py/vertebra/db/driver/_common.py:190-210"
  - "src/py/vertebra/db/driver/_common.py:320-355"
  - "src/py/vertebra/db/adapters/postgres/config.py:105-125"
  - "tools/benchmarks/apps/db/core.py:1-55"
  - "src/py/vertebra/extensions/sqlalchemy/pool.py:24-50"
  - "src/py/vertebra/extensions/sqlalchemy/pool.py:165-175"
  - "src/py/vertebra/extensions/sqlalchemy/pool.py:310-475"
  - "src/py/vertebra/extensions/sqlalchemy/pool.py:658-678"
  - "src/py/vertebra/extensions/alchemy/__init__.py:10-30"
  - "src/py/vertebra/extensions/alchemy/__init__.py:65-95"
  - "src/py/vertebra/extensions/alchemy/__init__.py:125-155"
  - "src/py/vertebra/extensions/alchemy/broker.py:10-65"
  - "src/py/vertebra/extensions/alchemy/broker.py:80-120"
  - "src/py/vertebra/extensions/alchemy/broker.py:172-265"
  - "src/py/vertebra/extensions/alchemy/broker.py:350-362"
  - "src/py/vertebra/extensions/alchemy/broker.py:505-610"
  - "src/py/vertebra/extensions/alchemy/plugin.py:82-128"
  - "src/py/vertebra/extensions/sqlspec/_leases.py:10-70"
  - "src/py/vertebra/extensions/sqlspec/_leases.py:108-290"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:10-62"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:298-308"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:414-422"
  - "src/py/vertebra/extensions/sqlspec/plugin.py:498-508"
files:
  - src/py/vertebra/extensions/broker/__init__.py
  - src/py/vertebra/extensions/broker/_lease.py
  - src/py/vertebra/extensions/broker/_stream.py
  - src/py/vertebra/extensions/broker/dbrpc.py
  - src/py/vertebra/extensions/broker/host.py
  - src/py/vertebra/extensions/broker/plugin.py
  - src/py/vertebra/extensions/broker/transport.py
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/adapters/postgres/config.py
  - tools/benchmarks/apps/db/core.py
  - src/py/vertebra/extensions/sqlalchemy/pool.py
  - src/py/vertebra/extensions/alchemy/__init__.py
  - src/py/vertebra/extensions/alchemy/broker.py
  - src/py/vertebra/extensions/alchemy/plugin.py
  - src/py/vertebra/extensions/sqlspec/_leases.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
tests:
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/unit/db/driver/test_lease.py
  - src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py
estimated_loc: 268
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-broker-transport
    resource: src/py/vertebra/extensions/broker/transport.py
    title: "Shared-memory broker transport classes"
  - id: src-broker-dbrpc
    resource: src/py/vertebra/extensions/broker/dbrpc.py
    title: "Python DBRPC framing structs and opcodes"
  - id: src-db-common
    resource: src/py/vertebra/db/driver/_common.py
    title: "Dynamic broker transport validation in db driver"
tags:
  - naming
  - python
  - broker
  - dbrpc
---

# Task t13 — Rename broker transport and Python DBRPC classes

## Objective & Scope Boundary

Rename broker transport classes (`SyncBrokerTransport`, `AsyncBrokerTransport`, `_BaseBrokerTransport`) [^src-broker-transport] and Python `DBRPC*` structs (`DBRPCHeader`, `DBRPCOp`, `DBRPCRequest`, `DBRPCResponse`) [^src-broker-dbrpc] across `vertebra.extensions.broker`, `vertebra.db` callers [^src-db-common], `tools/benchmarks/apps/db/core.py`, and all unguarded top-level runtime importers (`sqlalchemy/pool.py`, `alchemy/{__init__,broker,plugin}.py`, `sqlspec/{_leases,plugin}.py`) with zero aliases. Do not rename idiomatic Rust PascalCase `DbRpcOp`/`DbRpcHeader` types inside `src/rs/`. Leave `SQLAlchemyAsyncDBAPI` in `sqlalchemy/pool.py` for `t14`, and leave `*SHMSessionBroker`, `test_lease_broker.py`, and `test_transport.py` for `t17`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/{__init__,dbrpc,transport,_lease,_stream,host,plugin}.py` — transport and DBRPC definitions, `cast(...)` strings, and exports (`__init__.py:1-72`, `dbrpc.py:1-147`).
- `src/py/vertebra/db/driver/_common.py:190-210` and `320-355` — `getattr(transport_mod, "SyncSHMBrokerTransport", None)` and error message strings.
- `src/py/vertebra/db/adapters/postgres/config.py:105-125` — broker config typing reference.
- `tools/benchmarks/apps/db/core.py:1-55` — benchmark app transport imports.
- `src/py/vertebra/extensions/sqlalchemy/pool.py:24-50`, `165-175`, `310-475`, `658-678` — top-level transport imports, checks, casts, and error strings.
- `src/py/vertebra/extensions/alchemy/{__init__,broker,plugin}.py` — top-level transport imports, re-exports, union types, checks, and error messages.
- `src/py/vertebra/extensions/sqlspec/_leases.py:10-70`, `108-290` and `sqlspec/plugin.py:10-62`, `298-308`, `414-422`, `498-508` — top-level transport imports and local `type SyncBrokerTransport`/`AsyncBrokerTransport` aliases that must be renamed.

## Contracts & Edge Cases

- Rename all 7 Python broker symbols with zero aliases:
  - `SyncSHMBrokerTransport` -> `SyncBrokerTransport`
  - `AsyncSHMBrokerTransport` -> `AsyncBrokerTransport`
  - `_BaseSHMBrokerTransport` -> `_BaseBrokerTransport`
  - `DbRpcHeader` -> `DBRPCHeader`
  - `DbRpcOp` -> `DBRPCOp`
  - `DbRpcRequest` -> `DBRPCRequest`
  - `DbRpcResponse` -> `DBRPCResponse`
- Update string-based reflection and type casts:
  - `src/py/vertebra/db/driver/_common.py:329,332`: `getattr(transport_mod, "SyncBrokerTransport", None)` and `getattr(transport_mod, "AsyncBrokerTransport", None)`, plus error messages at lines `199` and `343`.
  - `src/py/vertebra/extensions/broker/dbrpc.py:134,147` and `_stream.py:174,240`: update `cast("DBRPCRequest", ...)` and `cast("DBRPCResponse", ...)` strings.
- Atomically update all unguarded top-level runtime importers so downstream `t14`, `t17`, `t19`, and `t20` tests remain importable:
  - `src/py/vertebra/extensions/sqlalchemy/pool.py`: update `SyncSHMBrokerTransport`/`AsyncSHMBrokerTransport` imports, type unions, `isinstance` checks, casts, and error messages (leave `SQLAlchemyAsyncDBAPI` for `t14` and `_BaseSHMSessionBroker` for `t17`).
  - `src/py/vertebra/extensions/alchemy/{__init__,broker,plugin}.py`: update `SyncSHMBrokerTransport`/`AsyncSHMBrokerTransport` imports, sorted `__all__`, `_EXPORTS`, `_DEFAULT_TRANSPORT_CLS`, checks, and error messages (leave `*SHMSessionBroker` for `t17`).
  - `src/py/vertebra/extensions/sqlspec/_leases.py`: update all `SyncSHMBrokerTransport`/`AsyncSHMBrokerTransport` imports, union types, checks, and error strings (`63`, `120`, `169`, `242`).
  - `src/py/vertebra/extensions/sqlspec/plugin.py`: update imports at lines `12` and `15` to `AsyncBrokerTransport` and `SyncBrokerTransport`. Rename shadowing local aliases at lines `57-58` to `SyncBrokerInput` and `AsyncBrokerInput`, updating lines `302`, `417`, and `502`.
- Update `test_shm_broker.py`, `test_lease.py`, and `test_multiprocess_pool_sharing.py`. Leave `test_lease_broker.py` and `test_transport.py` for `t17`.

## Test Matrix

- Broker SHM and lease tests (`test_shm_broker.py`, `test_lease.py`).
- Static Ruff check over broker, `_common.py`, `postgres/config.py`, `benchmarks/apps/db/core.py`, `sqlalchemy/pool.py`, `alchemy/{__init__,broker,plugin}.py`, and `sqlspec/{_leases,plugin}.py`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/unit/db/driver/test_lease.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/broker/ src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/postgres/config.py tools/benchmarks/apps/db/core.py src/py/vertebra/extensions/sqlalchemy/pool.py src/py/vertebra/extensions/alchemy/__init__.py src/py/vertebra/extensions/alchemy/broker.py src/py/vertebra/extensions/alchemy/plugin.py src/py/vertebra/extensions/sqlspec/_leases.py src/py/vertebra/extensions/sqlspec/plugin.py
```

## Acceptance Criteria

- Zero occurrences of `*SHMBrokerTransport` or `DbRpc*` remain in `extensions/broker/`, `db/driver/_common.py`, `postgres/config.py`, `tools/benchmarks/apps/db/core.py`, `sqlalchemy/pool.py`, `alchemy/{__init__,broker,plugin}.py`, `sqlspec/{_leases,plugin}.py`, or owned tests.
- `sqlspec/plugin.py` defines `SyncBrokerInput` and `AsyncBrokerInput` without shadowing `SyncBrokerTransport` or `AsyncBrokerTransport`.
- Dynamic transport validation in `db/driver/_common.py` resolves `SyncBrokerTransport` and `AsyncBrokerTransport`.
- All verification commands exit `0`.

[^src-broker-transport]: `src/py/vertebra/extensions/broker/transport.py` — Shared-memory broker transport classes.
[^src-broker-dbrpc]: `src/py/vertebra/extensions/broker/dbrpc.py` — Python DBRPC framing structs and opcodes.
[^src-db-common]: `src/py/vertebra/db/driver/_common.py` — Dynamic broker transport validation in db driver.
