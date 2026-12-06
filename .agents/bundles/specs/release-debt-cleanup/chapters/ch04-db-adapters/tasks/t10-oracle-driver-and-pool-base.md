---
type: Task
id: "ch04-db-adapters:t10"
chapter_id: ch04-db-adapters
title: "Oracle driver and pool base and typed native client"
description: "Share identical no-I/O members of Oracle drivers and pools through oracle/_base.py, type native clients and drop stub-declared probes and always-None TNS packet probes, delete _ = kwargs lines, and update oracle_test_doubles.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t01"
read_set:
  - src/py/vertebra/_oracle.pyi
  - "src/py/vertebra/db/adapters/oracle/_sync.py::SyncOraclePool"
  - "src/py/vertebra/db/adapters/oracle/_sync.py::SyncOracleDriver"
  - "src/py/vertebra/db/adapters/oracle/_async.py::AsyncOraclePool"
  - "src/py/vertebra/db/adapters/oracle/_async.py::AsyncOracleDriver"
  - "src/py/vertebra/db/adapters/oracle/core.py::OracleCore.encode_tns_connect_packet"
  - "src/py/vertebra/db/adapters/oracle/core.py::OracleCore.encode_tns_data_packet"
  - src/py/tests/unit/db/oracle_test_doubles.py
files:
  - src/py/vertebra/db/adapters/oracle/_base.py
  - src/py/vertebra/db/adapters/oracle/_sync.py
  - src/py/vertebra/db/adapters/oracle/_async.py
  - src/py/vertebra/db/adapters/oracle/core.py
  - src/py/tests/unit/db/oracle_test_doubles.py
tests:
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 480
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 320d701c
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 320d701c
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - oracle
  - twins
  - over-check
---

# Oracle driver and pool base and typed native client

## Objective & Scope Boundary

Create `_OracleDriverBase` and `_OraclePoolBase` for identical no-I/O members, type native clients and pools against `_oracle.pyi`, call stub-declared methods directly, drop the always-None `getattr(_vertebra_mod, ...)` probes in the two TNS packet encoders in `oracle/core.py` (keeping their Python `struct.pack` bodies), delete `_ = kwargs` lines, and extend `oracle_test_doubles.py`. Class `behavior_change`, internal. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both pool classes and both driver classes in full, plus `_oracle.pyi` client, pool, and cursor classes.
- Delete sites, by symbol, in `SyncOracleDriver`/`AsyncOracleDriver` and `SyncOraclePool`/`AsyncOraclePool`: `getattr(client|lease|active_client, "closed")` in release/discard paths, `getattr(client|lease, "connection_tag")`, `getattr(client, "was_created" | "requested_tag" | "tag_matched")` in `_run_checkout_session_callback`, `getattr(self._client, "in_transaction", ...)`, `getattr(active|client, "last_piggyback_frame")`, `hasattr(active|client, "set_session_attrs")` with its dead `encode_ttc_piggyback` branch, and `hasattr(self._client, "query_arrow")`. `_oracle.pyi` declares each member.
- Keep sites: `hasattr(self._pool, "acquire_from_pool" | "release_to_pool")` (injected public `pool=` or `native_pool=`), `getattr(conn, "connection_tag")` and `getattr(result, "close")` in `invoke_session_callback` (user session callback), and `getattr(data, "schema" | "num_rows")` and `getattr(schema, "names")` in bulk load (user data).
- `OracleCore.encode_tns_connect_packet` and `encode_tns_data_packet` in `oracle/core.py`; `oracle_test_doubles.py` fakes.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _OracleDriverBase(CommonDriverMixin[OracleConfig])` with `__slots__ = ()`, listed first in both driver bases. `_OraclePoolBase` is a plain class with `__slots__` matching shared pool fields.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- Type client and pool fields with `_oracle.pyi` stub classes.
- `encode_tns_connect_packet` and `encode_tns_data_packet` keep only their `struct.pack` bodies; `_vertebra` exports neither name. Keep `oracle/driver.py` `getattr(oracle_mod, "ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED", False)` (build-feature flag). Other `getattr(_vertebra_mod, ...)` probes in `oracle/core.py` belong to `t34` (PA-10).
- Delete every `_ = kwargs` line in the listed driver files; keep `**kwargs` parameters required by the base driver interface.
- Update fakes in `oracle_test_doubles.py` to implement every method the drivers call.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pool sizing and MRO | same config on both pools, `AsyncOracleDriver.__mro__` | Same limits; `_OracleDriverBase` precedes `AsyncDatabaseDriver` |
| TNS connect packet | descriptor string | Same bytes as before without `getattr` |
| Driver close and session callbacks | fake client from `oracle_test_doubles.py` | Direct calls succeed; fakes implement all called methods |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_oracle_context_notify_and_queues.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/oracle && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle
```

## Acceptance Criteria

- No identical no-I/O method remains in both driver files or both pool classes.
- Every delete site listed in the manifest is gone, every keep site remains, and the TNS encoders contain no `getattr`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
