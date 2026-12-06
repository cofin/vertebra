---
type: Task
id: "ch05-sqlspec:t31"
chapter_id: ch05-sqlspec
title: "Narrow provider upstream to SQLSpec configs (PA-12)"
description: "Accept only SQLSpec configs and drivers as SQLSpecSyncProvider/SQLSpecAsyncProvider upstream and delete the factory, raw DB-API, and cursor probes."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch05-sqlspec:t28"
  - "ch05-sqlspec:t30"
read_set:
  - "src/py/vertebra/extensions/sqlspec/provider.py::_BaseSQLSpecProvider._ensure_session_async"
  - "src/py/vertebra/extensions/sqlspec/provider.py::_BaseSQLSpecProvider._extract_result_sync"
  - "src/py/vertebra/extensions/sqlspec/provider.py::_BaseSQLSpecProvider._normalize_collection_result"
  - src/py/vertebra/extensions/sqlspec/plugin.py
files:
  - src/py/vertebra/extensions/sqlspec/provider/_base.py
  - src/py/vertebra/extensions/sqlspec/provider/sync.py
  - src/py/vertebra/extensions/sqlspec/provider/aio.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - CHANGELOG.md
  - docs/reference/extensions.md
tests:
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
estimated_loc: 450
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 205d2c96
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: provider
    resource: src/py/vertebra/extensions/sqlspec/provider/__init__.py
    title: "Broker-side SQLSpec provider"
  - id: plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec plugin and proxied configs"
tags:
  - sqlspec
  - cleanup
  - broker
  - public-api
---

# Narrow provider upstream to SQLSpec configs (PA-12)

## Objective & Scope Boundary

Implement register row PA-12 [^root-spec]. The public `upstream=` argument narrows to SQLSpec configs and drivers. This removes the rest of scout finding 12 [^scout]. Class: `behavior_change`, public. Requirement: R1.

## Bounded Read Manifest

- The provider package files from t27; `_ensure_session_sync`, `_ensure_session_async`, `_exec_many_*`, `_extract_result_*`, `_normalize_collection_result`, and every `execute_many`/`executemany`, `fetchall`, `rowcount`/`rows_affected` probe.
- `plugin.py` provider construction.
- Tests that build providers from factories, raw drivers, and fake cursors in `test_sqlalchemy_and_sqlspec_broker_proxy.py`.

## Contracts & Edge Cases

- `upstream` is typed as the SQLSpec sync or async config base, or a SQLSpec driver adapter base. Other objects raise `TypeError` in `__init__` (public boundary check).
- Sessions come from `config.provide_session()`; results come from SQLSpec `SQLResult`. Delete the callable-factory, `__enter__`/`__aenter__` probe, and raw-cursor branches.
- Rewrite factory and raw-cursor tests onto a SQLite SQLSpec config; delete tests that only cover the removed shapes.
- Add a CHANGELOG entry and update the provider docstrings rendered by `docs/reference/extensions.md`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Config upstream | SQLite SQLSpec config | Requests served as before |
| Factory upstream | `lambda: session` | `TypeError` at construction |
| Raw cursor | DB-API connection | `TypeError` at construction |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py \
  src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py \
  -q --tb=short
```

## Acceptance Criteria

- The provider package has no `execute_many`/`executemany`/`fetchall`/`rowcount` probes.
- CHANGELOG names the change under PA-12.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^provider], [^plugin].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^provider]: `src/py/vertebra/extensions/sqlspec/provider/__init__.py` — Broker-side SQLSpec provider.
[^plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec plugin and proxied configs.
