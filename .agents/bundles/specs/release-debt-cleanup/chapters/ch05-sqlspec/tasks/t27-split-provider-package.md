---
type: Task
id: "ch05-sqlspec:t27"
chapter_id: ch05-sqlspec
title: "Split provider.py into a package"
description: "Pure move of provider.py into provider/{__init__,rpc,arrow,_base,sync,aio}.py with every public import path kept."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t17"
read_set:
  - src/py/vertebra/extensions/sqlspec/provider.py
  - docs/reference/extensions.md
files:
  - src/py/vertebra/extensions/sqlspec/provider.py
  - src/py/vertebra/extensions/sqlspec/provider/__init__.py
  - src/py/vertebra/extensions/sqlspec/provider/rpc.py
  - src/py/vertebra/extensions/sqlspec/provider/arrow.py
  - src/py/vertebra/extensions/sqlspec/provider/_base.py
  - src/py/vertebra/extensions/sqlspec/provider/sync.py
  - src/py/vertebra/extensions/sqlspec/provider/aio.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 2100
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
commit: c2a62db4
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
  - id: ext-docs
    resource: docs/reference/extensions.md
    title: "Extensions API reference"
tags:
  - sqlspec
  - cleanup
  - broker
  - layout
---

# Split provider.py into a package

## Objective & Scope Boundary

Apply the `provider.py` split from scout section 3 [^scout]. Lease helpers already live in `_leases.py` (t16). Pure move. Class: `equivalent`. Requirement: R6.

## Bounded Read Manifest

- `provider.py` after t17.

## Contracts & Edge Cases

- `provider/rpc.py`: `BrokerRpcRequest`, `BrokerRpcResponse`. `provider/arrow.py`: `_coerce_dict_rows`, `_coerce_pyarrow_table`, `_write_vtbarrow_cursor`, `_unlink_arrow_shm`, `_ProviderStream`.
- `provider/_base.py`: `_BaseSQLSpecProvider`. `provider/sync.py`: `SQLSpecSyncProvider`. `provider/aio.py`: `SQLSpecAsyncProvider`.
- `provider/__init__.py` re-exports the old `__all__` plus `_BaseSQLSpecProvider` for `plugin.py`, so `vertebra.extensions.sqlspec.provider.SQLSpecSyncProvider` stays valid for the docs and the root lazy map.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Public paths | `from vertebra.extensions.sqlspec.provider import SQLSpecSyncProvider, BrokerRpcRequest` | Resolves |
| Behavior | Proxy and broker tests | Same pass count as before |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py \
  src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  -q --tb=short
```

## Acceptance Criteria

- `provider.py` no longer exists.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^provider], [^ext-docs].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^provider]: `src/py/vertebra/extensions/sqlspec/provider/__init__.py` — Broker-side SQLSpec provider.
[^ext-docs]: `docs/reference/extensions.md` — Extensions API reference.
