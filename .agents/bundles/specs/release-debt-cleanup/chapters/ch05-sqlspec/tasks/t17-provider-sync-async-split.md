---
type: Task
id: "ch05-sqlspec:t17"
chapter_id: ch05-sqlspec
title: "Move provider I/O methods onto Sync and Async classes"
description: "Move the 49 _x_sync/_x_async method pairs from _BaseSQLSpecProvider onto SQLSpecSyncProvider and SQLSpecAsyncProvider, keep no-I/O members in the base, and split the two 140-line request handlers."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t16"
read_set:
  - "src/py/vertebra/extensions/sqlspec/provider.py::_BaseSQLSpecProvider"
  - "src/py/vertebra/extensions/sqlspec/provider.py::SQLSpecSyncProvider"
  - "src/py/vertebra/extensions/sqlspec/provider.py::SQLSpecAsyncProvider"
  - "src/py/vertebra/extensions/sqlspec/provider.py::_BaseSQLSpecProvider._handle_request_sync"
files:
  - src/py/vertebra/extensions/sqlspec/provider.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
estimated_loc: 600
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
commit: 7e1c81fb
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
tags:
  - sqlspec
  - cleanup
  - broker
  - sync-async
---

# Move provider I/O methods onto Sync and Async classes

## Objective & Scope Boundary

Remove the equivalent part of scout finding 12 and the two `provider.py` long functions from scout section 3 [^scout]. Narrowing `upstream` is PA-12 and lives in t31. Class: `equivalent`. Requirements: R3, R5.

## Bounded Read Manifest

- `provider.py::_BaseSQLSpecProvider` (all `_*_sync` and `_*_async` methods), `::SQLSpecSyncProvider`, `::SQLSpecAsyncProvider`.
- `_BaseSQLSpecProvider._handle_request_sync` and `._handle_request_async`.

## Contracts & Edge Cases

- Every `_*_sync` method moves to `SQLSpecSyncProvider` without the suffix; every `_*_async` method moves to `SQLSpecAsyncProvider` without the suffix. Method names are private.
- The base keeps no-I/O members: lease-key bookkeeping, `_normalize_collection_result`, `_coerce_single_row`, `_extract_scalar`, Arrow threshold checks, and the request-to-operation table.
- Split each request handler into one method per `BrokerRpcRequest` operation, dispatched through a dict built once at class creation.
- `upstream: Any` and its probes stay unchanged in this task.
- Public names `SQLSpecSyncProvider`, `SQLSpecAsyncProvider`, `BrokerRpcRequest`, `BrokerRpcResponse` and their constructors stay.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Request ops | Each `BrokerRpcRequest.op` through sync and async providers | Same `BrokerRpcResponse` as before |
| Arrow handoff | Result above `arrow_threshold_rows` | Arrow SHM path as before |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py \
  src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py \
  -q --tb=short
```

## Acceptance Criteria

- `_BaseSQLSpecProvider` defines no method that performs I/O.
- No function in `provider.py` exceeds 80 lines.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^provider].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^provider]: `src/py/vertebra/extensions/sqlspec/provider/__init__.py` — Broker-side SQLSpec provider.
