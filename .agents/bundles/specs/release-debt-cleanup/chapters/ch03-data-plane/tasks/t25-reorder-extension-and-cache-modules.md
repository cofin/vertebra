---
type: Task
id: "ch03-data-plane:t25"
chapter_id: ch03-data-plane
title: "Reorder extension and cache module layout"
description: "Put public API before private helpers in sqlalchemy/dialects/_base.py, broker/transport.py, and cache/{_sync,_async,_backends}.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t06"
  - "ch03-data-plane:t15"
  - "ch03-data-plane:t16"
  - "ch03-data-plane:t22"
read_set:
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py"
  - "src/py/vertebra/extensions/broker/transport.py"
  - "src/py/vertebra/cache/_sync.py"
  - "src/py/vertebra/cache/_async.py"
  - "src/py/vertebra/cache/_backends.py"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/_base.py
  - src/py/vertebra/extensions/broker/transport.py
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/_backends.py
tests:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/framework/test_cache_store.py
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: ac7a9790
last_reviewed_commit: null
verification_evidence: "dialect _base, broker transport, cache modules reordered, 290 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: ac7a9790
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: layout
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - layout
  - cache
  - broker
---

# Reorder extension and cache module layout

## Objective & Scope Boundary

Apply the module and class layout rule to the remaining files the scout lists (scout finding 11)[^scout][^layout]. Pure reorder.

## Bounded Read Manifest

- `dialects/_base.py`: module helpers from `_is_grpc_unavailable` before the mixins.
- `transport.py` after `t22`: remaining module-level helpers.
- `cache/_sync.py`, `_async.py`, `_backends.py` after `t15`.

## Contracts & Edge Cases

- Same ordering rule as `t24`. No body edits.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Listed suites | Existing tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/framework/test_cache_store.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- In each file, the first top-level `def` or `class` after `__all__` is public.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^layout]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
