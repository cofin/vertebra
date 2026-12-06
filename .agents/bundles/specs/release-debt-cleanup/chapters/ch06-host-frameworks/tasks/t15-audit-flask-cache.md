---
type: Task
id: "ch06-host-frameworks:t15"
chapter_id: ch06-host-frameworks
title: "Audit and cut the Flask cache module"
description: "Audit flask/cache.py outside the lines the scout read for R1-R5 debt and cut what the keep list allows."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t07"
read_set:
  - "src/py/vertebra/extensions/flask/cache.py"
files:
  - src/py/vertebra/extensions/flask/cache.py
tests:
  - src/py/tests/unit/extensions/test_flask_plugin.py
estimated_loc: 150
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
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - audit
  - flask
---

# Audit and cut the Flask cache module

## Objective & Scope Boundary

The scout read only `flask/cache.py::CacheBackend` methods `get` through `aset` [^scout]. Audit the rest of the module (845 lines) for R1 to R4 from the root spec [^root-spec]. `CacheBackend` and `_FlaskCachingBackendImpl` share several method bodies; merge copies that do no I/O into one private base or helper (R3, settled sync/async rule).

## Bounded Read Manifest

- `flask/cache.py` (full file).

## Contracts & Edge Cases

- Method names stay. Renaming `aget`/`get_sync` style methods is task t24 (PA-16).
- Probes on Flask `app.config` and `app.extensions` stay.
- Keep explicit duplication where merging needs flags.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Sync and async get, set, many, delete | `test_flask_plugin.py` | Passes unchanged |
| Flask-Caching backend adapter | `test_flask_plugin.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_flask_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- No public name changes.
- Each remaining probe reads a Flask or user object.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
