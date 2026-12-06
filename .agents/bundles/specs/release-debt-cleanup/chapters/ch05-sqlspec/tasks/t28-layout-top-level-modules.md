---
type: Task
id: "ch05-sqlspec:t28"
chapter_id: ch05-sqlspec
title: "Reorder top-level SQLSpec modules"
description: "Layout pass on top-level modules and the new _adk, _driver, and provider packages: public before private, class attributes first, single-use helpers onto classes, no _ = x lines."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t18"
  - "ch05-sqlspec:t20"
  - "ch05-sqlspec:t23"
  - "ch05-sqlspec:t26"
  - "ch05-sqlspec:t27"
read_set:
  - .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
files:
  - src/py/vertebra/extensions/sqlspec/_adk/
  - src/py/vertebra/extensions/sqlspec/_driver/
  - src/py/vertebra/extensions/sqlspec/provider/
  - src/py/vertebra/extensions/sqlspec/_leases.py
  - src/py/vertebra/extensions/sqlspec/_litestar.py
  - src/py/vertebra/extensions/sqlspec/_reconcile.py
  - src/py/vertebra/extensions/sqlspec/events.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/vertebra/extensions/sqlspec/proxy.py
  - src/py/vertebra/extensions/sqlspec/storage.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 500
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
commit: 93af5c90
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - sqlspec
  - cleanup
  - layout
  - readability
---

# Reorder top-level SQLSpec modules

## Objective & Scope Boundary

Apply scout finding 16 to top-level modules [^scout]. Class: `equivalent`. Requirement: R5.

## Bounded Read Manifest

- The modules and packages in `files`.
- The layout pattern chapter [^layout-pattern].

## Contracts & Edge Cases

- Order each module as docstring, imports, `TYPE_CHECKING`, `__all__`, public, private [^layout-pattern].
- Order each class as slots, class attributes, `__init__`, properties, public, private. Move class attributes declared after methods (scout finding 16) to the top.
- Move module-level private functions used by one class onto that class as static or private methods.
- Delete `_ = x` unused-argument lines. Ruff selects `E, F, I, UP, B, SIM`, so no rule needs them.
- Hot-path functions keep their bodies; only position changes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Behavior | Listed tests | Same pass count as before |
| Unused-arg lines | `git grep -n "^\s*_ = " src/py/vertebra/extensions/sqlspec/{_adk,_driver,provider}` | No hits |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py \
  src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  -q --tb=short
```

Run `make bench-micro` before the first edit and after the last; compare with `make bench-check`. This is outside the 60-second check.

## Acceptance Criteria

- Every touched module follows the layout order.
- `make bench-micro` shows no regression beyond threshold.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
