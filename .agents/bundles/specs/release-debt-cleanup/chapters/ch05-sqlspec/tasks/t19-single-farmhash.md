---
type: Task
id: "ch05-sqlspec:t19"
chapter_id: ch05-sqlspec
title: "Use the single FarmHash implementation from ch04"
description: "Delete the pure-Python FarmHash Fingerprint64 copy in the SQLSpec Spanner core and call the one ch04 keeps under vertebra/db/adapters/spanner."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t05"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py::farmhash_fingerprint64"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py::farm_fingerprint_shard"
  - "src/py/vertebra/db/adapters/spanner/_farmhash.py::farm_fingerprint64"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
estimated_loc: 180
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
commit: 5ae0c547
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: spanner-core
    resource: src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
    title: "SQLSpec Spanner core helpers and FarmHash copy"
  - id: spanner-queue
    resource: src/py/vertebra/db/adapters/spanner/queue.py
    title: "Spanner queue store and the FarmHash implementation ch04 keeps"
tags:
  - sqlspec
  - cleanup
  - spanner
  - duplication
---

# Use the single FarmHash implementation from ch04

## Objective & Scope Boundary

Remove scout finding 14 [^scout]. ch04 `t16` leaves one FarmHash Fingerprint64 in `vertebra/db/adapters/spanner/_farmhash.py`; this chapter imports it [^spanner-queue]. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- `adapters/spanner/core.py`: `_farmhash_*` helpers, `_FARMHASH_*` constants, `farmhash_fingerprint64`, `farm_fingerprint_shard`, and `__all__`.
- `vertebra/db/adapters/spanner/_farmhash.py::farm_fingerprint64`, which ch04 `t16` creates. Import it as `from vertebra.db.adapters.spanner._farmhash import farm_fingerprint64`.

## Contracts & Edge Cases

- Delete the FarmHash helpers and constants from `adapters/spanner/core.py`.
- `farm_fingerprint_shard` stays public (exported by `adapters/spanner/__init__.py` and `adapters/__init__.py`) and calls the ch04 function.
- `farmhash_fingerprint64` stays in `core.py::__all__`. `core.py` binds it with `from vertebra.db.adapters.spanner._farmhash import farm_fingerprint64 as farmhash_fingerprint64`, so the documented-module name keeps resolving to the single implementation and no wrapper function remains.
- Rewrite `test_sqlspec_spanner.py` vector assertions to import the ch04 function, or delete them when `test_spanner_queue_and_cdc.py` already covers the same vectors.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Vectors | `""`, `"abc"`, `"alphabet"`, 17-32, 33-64, 65+ byte keys | Same signed 64-bit values |
| Shard | `farm_fingerprint_shard(key, 16)` | Equals `abs(farm_fingerprint64(key)) % 16` |
| Export | `from vertebra.extensions.sqlspec.adapters.spanner.core import farmhash_fingerprint64` | Same values as `farm_fingerprint64` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  src/py/tests/unit/db/test_spanner_queue_and_cdc.py \
  -q --tb=short
```

## Acceptance Criteria

- `git grep -n "_farmhash_" src/py/vertebra/extensions` returns nothing.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^spanner-core].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^spanner-core]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py` — SQLSpec Spanner core helpers and FarmHash copy.
[^spanner-queue]: `src/py/vertebra/db/adapters/spanner/queue.py` — Spanner queue store and the FarmHash implementation ch04 keeps.
