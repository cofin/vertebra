---
type: Task
id: "ch05-sqlspec:t20"
chapter_id: ch05-sqlspec
title: "Audit and cut storage, events, plugin, reconcile"
description: "Line-by-line R1-R4 audit of storage.py, events.py, plugin.py, and _reconcile.py, which the scout covered only by counts."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/vertebra/extensions/sqlspec/storage.py
  - src/py/vertebra/extensions/sqlspec/events.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/vertebra/extensions/sqlspec/_reconcile.py
files:
  - src/py/vertebra/extensions/sqlspec/storage.py
  - src/py/vertebra/extensions/sqlspec/events.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/vertebra/extensions/sqlspec/_reconcile.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
estimated_loc: 250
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
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: plugin
    resource: src/py/vertebra/extensions/sqlspec/plugin.py
    title: "SQLSpec plugin and proxied configs"
tags:
  - sqlspec
  - cleanup
  - audit
  - over-check
---

# Audit and cut storage, events, plugin, reconcile

## Objective & Scope Boundary

Cover the scout's evidence limit on top-level modules [^scout]. Class: `equivalent` for each cut; anything else becomes a Root Spec Issue. Requirements: R1-R4.

## Bounded Read Manifest

- `storage.py`, `events.py`, `plugin.py`, `_reconcile.py` in full.
- `plugin.py` keeps `isinstance(broker, _BaseSQLSpecProvider)`: it chooses between a provider and a transport argument at a public boundary.

## Contracts & Edge Cases

- Look for: `isinstance`/`hasattr`/`getattr` with default/`callable`/`inspect.isawaitable` on values our code or stubs type (R1); `except Exception` or `suppress(Exception)` around our own code (R2); copies of helpers that already exist in `_adk.py`, `_driver.py`, `_leases.py`, or `vertebra/db` (R3); symbols with no caller after a repo-wide `git grep -n -F` plus `__all__`, docs, and config checks (R4).
- Limit: the chapter keep list. Optional third-party imports, user callbacks, and `except BaseException` rollback blocks stay.
- A symbol that appears in docs or a knowledge chapter is public. Do not cut it; list it under Root Spec Issues for a new register row.
- Record each cut and each keep decision in `planner-notes.md` under the task id.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Plugin wiring | `SQLSpecPlugin` with provider and with broker transport | Same configs as before |
| Events | Change-feed event backends | Same events as before |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py \
  src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py \
  src/py/tests/unit/extensions/test_drop_in_names_and_generics.py \
  -q --tb=short
```

## Acceptance Criteria

- Each file's guard and `except Exception` count drops, or `planner-notes.md` records why not.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^plugin].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^plugin]: `src/py/vertebra/extensions/sqlspec/plugin.py` — SQLSpec plugin and proxied configs.
