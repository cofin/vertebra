---
type: Task
id: "ch04-db-adapters:t02"
chapter_id: ch04-db-adapters
title: "MySQL driver base and typed native client"
description: "Move identical no-I/O members of SyncMySQLDriver and AsyncMySQLDriver into _MySQLDriverBase, type _client as SyncMySQLClient/AsyncMySQLClient, delete client probes, and remove _ = kwargs lines."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/mysql/_sync.py::SyncMySQLDriver"
  - "src/py/vertebra/db/adapters/mysql/_async.py::AsyncMySQLDriver"
  - "src/py/vertebra/db/driver/_common.py::CommonDriverMixin"
  - "src/py/vertebra/_mysql.pyi::SyncMySQLClient"
  - "src/py/vertebra/_mysql.pyi::AsyncMySQLClient"
files:
  - src/py/vertebra/db/adapters/mysql/_base.py
  - src/py/vertebra/db/adapters/mysql/_sync.py
  - src/py/vertebra/db/adapters/mysql/_async.py
  - src/py/tests/unit/db/test_mysql_driver.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 420
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 355654ea
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 355654ea
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - mysql
  - twins
  - over-check
---

# MySQL driver base and typed native client

## Objective & Scope Boundary

Create `_MySQLDriverBase` for identical no-I/O members of `SyncMySQLDriver` and `AsyncMySQLDriver`, replace `Any` on `_client` with `_mysql.pyi` stub types, call stub-declared methods directly, and delete `_ = kwargs` lines. Class `behavior_change`, internal (only partial test fakes change). [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `SyncMySQLDriver` and `AsyncMySQLDriver` in full, plus `CommonDriverMixin.__init__` and `__slots__` in `db/driver/_common.py`.
- `_mysql.pyi::SyncMySQLClient` and `AsyncMySQLClient`.
- Delete sites, by symbol, in `SyncMySQLDriver` and `AsyncMySQLDriver`: `getattr(self._client, "in_transaction")` in `in_transaction`, `getattr(self._client, "connection_id")` in `connection_id`, `getattr(self._client, "statement_cache_len")` in `statement_cache_len`, `getattr(client|self._client, "is_closed")` in `close` and `_ensure_open`, `getattr(client|stale, "release_lease")` and `getattr(client|stale, "close")` in `close` and the token-refresh client swap, `hasattr(self._client, "cancel_query")` in `cancel`, and `hasattr(client, "execute_script")` in `execute_script` with its dead fallback loop. `_mysql.pyi` declares each member.
- Keep sites: `getattr(self.config.token_provider, "invalidate")` (user-supplied config object), `getattr(res, "close")` on the awaitable returned by an async close, and `getattr(config, f)` over `__struct_fields__` in `__init__`.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _MySQLDriverBase(CommonDriverMixin[MySQLConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- `dialect`, `dialect_tag`, and shared `__init__` attributes (`_client`, `_owns_client`, `_client_token`, `_dialer`, `_savepoint_seq`, `_lastrowid`, `_has_broker`) move to the base. Driver subclasses define no `__slots__`.
- Type `_client: SyncMySQLClient | None` and `AsyncMySQLClient | None` (and matching `client=` constructor arguments).
- `statement_cache_len` returns `self._client.statement_cache_len()` or `0` when `_client is None`.
- `close` calls `client.release_lease()` and `client.close()` directly; replace `bool(getattr(client, "is_closed", False))` with `client.is_closed`. Keep `contextlib.suppress(Exception)` only inside `except BaseException:` cleanup blocks.
- Delete every `_ = kwargs` line in the listed driver files; keep `**kwargs` parameters required by the base driver interface.
- Update test fakes in `test_mysql_driver.py` to implement every client method the driver calls. Public classes, names, and `__all__` stay unchanged.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Construct with kwargs and MRO | `SyncMySQLDriver(host=..., port=...)`, `AsyncMySQLDriver.__mro__` | Config merged as before; `_MySQLDriverBase` precedes `AsyncDatabaseDriver` |
| Azure token provider | `AzureEntraTokenProvider` without scope | Scope `AZURE_MYSQL_SCOPE` applied on both drivers |
| Cache length, open and None | fake client with `statement_cache_len` or `_client is None` | Returns client value or `0` |
| Close releases lease | driver with broker | `release_lease` then `close` called once each directly |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/mysql && uv run --no-sync mypy src/py/vertebra/db/adapters/mysql
```

## Acceptance Criteria

- No identical no-I/O method remains in both `mysql/_sync.py` and `mysql/_async.py`.
- Every delete site listed in the manifest is gone, every keep site remains (including both `token_provider` `invalidate` probes), and test fakes in `test_mysql_driver.py` implement every called client method.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
