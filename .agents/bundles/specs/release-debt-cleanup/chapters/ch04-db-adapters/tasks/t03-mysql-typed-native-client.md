---
type: Task
id: "ch04-db-adapters:t03"
chapter_id: ch04-db-adapters
title: "Type the MySQL native client and drop probes"
description: "Type _client as SyncMySQLClient/AsyncMySQLClient, delete getattr/hasattr/callable probes on it, and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t02"
read_set:
  - "src/py/vertebra/_mysql.pyi::SyncMySQLClient"
  - "src/py/vertebra/_mysql.pyi::AsyncMySQLClient"
  - src/py/vertebra/db/adapters/mysql/_base.py
  - "src/py/vertebra/db/adapters/mysql/_sync.py::SyncMySQLDriver.statement_cache_len"
  - "src/py/vertebra/db/adapters/mysql/_sync.py::SyncMySQLDriver.close"
  - "src/py/vertebra/db/adapters/mysql/_async.py::AsyncMySQLDriver"
files:
  - src/py/vertebra/db/adapters/mysql/_base.py
  - src/py/vertebra/db/adapters/mysql/_sync.py
  - src/py/vertebra/db/adapters/mysql/_async.py
  - src/py/tests/unit/db/test_mysql_driver.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
estimated_loc: 180
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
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
  - over-check
---

# Type the MySQL native client and drop probes

## Objective & Scope Boundary

Replace `Any` on the MySQL client fields with stub types and call stub-declared methods directly. Class `behavior_change`, internal: only partial test fakes break. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `_mysql.pyi` client classes.
- Delete sites, by symbol, in `SyncMySQLDriver` and `AsyncMySQLDriver`: `getattr(self._client, "in_transaction")` in `in_transaction`, `getattr(self._client, "connection_id")` in `connection_id`, `getattr(self._client, "statement_cache_len")` in `statement_cache_len`, `getattr(client|self._client, "is_closed")` in `close` and `_ensure_open`, `getattr(client|stale, "release_lease")` and `getattr(client|stale, "close")` in `close` and the token-refresh client swap, `hasattr(self._client, "cancel_query")` in `cancel`, and `hasattr(client, "execute_script")` in `execute_script` with its dead fallback loop. `_mysql.pyi` declares each member.
- Keep sites: `getattr(self.config.token_provider, "invalidate")` (user-supplied config object), `getattr(res, "close")` on the awaitable returned by an async close, and `getattr(config, f)` over `__struct_fields__` in `__init__` (a struct field copy, not a probe).

## Contracts & Edge Cases

- `_client: SyncMySQLClient | None` and `AsyncMySQLClient | None`; the `client=` constructor argument takes the same type.
- `statement_cache_len` returns `self._client.statement_cache_len()` or `0` when `_client is None`.
- `close` calls `client.release_lease()` and `client.close()` directly. Keep `contextlib.suppress(Exception)` only where it sits inside an `except BaseException:` cleanup block.
- Replace `bool(getattr(client, "is_closed", False))` with `client.is_closed`.
- Do not add a probe for a name the stub lacks; if one is found, stop and record it in the worksheet.
- Delete every `_ = kwargs` line in the listed driver files; keep the `**kwargs` parameters, which the base driver interface declares.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Cache length, open client | fake client with `statement_cache_len` | Returns the client value |
| Cache length, no client | `_client is None` | Returns `0` |
| Close releases lease | driver with broker | `release_lease` then `close` called once each |
| Fake lacks method | `SimpleNamespace` client | Test rewritten onto a full fake |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/mysql && uv run --no-sync mypy src/py/vertebra/db/adapters/mysql
```

## Acceptance Criteria

- Every delete site listed in the manifest is gone, and every keep site remains, including both `token_provider` `invalidate` probes.
- Test fakes in `test_mysql_driver.py` implement every client method the driver calls.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
