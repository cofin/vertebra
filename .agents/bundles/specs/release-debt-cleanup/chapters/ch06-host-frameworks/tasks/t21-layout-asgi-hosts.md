---
type: Task
id: "ch06-host-frameworks:t21"
chapter_id: ch06-host-frameworks
title: "Reorder Litestar, Starlette, FastAPI, and _web modules"
description: "Apply R5 module and class ordering and fix stale docstrings across the Litestar, Starlette, FastAPI, and _web packages."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: static_validation
depends_on:
  - "ch06-host-frameworks:t04"
  - "ch06-host-frameworks:t06"
  - "ch06-host-frameworks:t08"
  - "ch06-host-frameworks:t11"
  - "ch06-host-frameworks:t12"
  - "ch06-host-frameworks:t13"
  - "ch06-host-frameworks:t17"
  - "ch06-host-frameworks:t18"
  - "ch06-host-frameworks:t20"
  - "ch06-host-frameworks:t26"
read_set:
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
files:
  - src/py/vertebra/extensions/litestar/
  - src/py/vertebra/extensions/starlette/
  - src/py/vertebra/extensions/fastapi/
  - src/py/vertebra/extensions/_web/
tests:
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
estimated_loc: 600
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
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - cleanup
  - layout
  - litestar
  - starlette
  - fastapi
---

# Reorder Litestar, Starlette, FastAPI, and _web modules

## Objective & Scope Boundary

Reorder every module under `litestar/`, `starlette/`, `fastapi/`, and `_web/` as docstring, imports, `TYPE_CHECKING`, `__all__`, public, private (R5) [^root-spec] [^layout-pattern]. Order classes as slots, `__init__`, properties, public, private. Move module helpers used by one class onto that class when the helper reads no other module state.

In the same pass, rewrite module and function docstrings that no longer describe the code, and remove puffery wording. Pure reorder; no logic change.

## Bounded Read Manifest

- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`.
- Files with a public definition after a private one at plan time: `litestar/{channels,store}.py`, `litestar/email/backend.py`, `litestar/queues/{backend,shm_backend}.py`, `litestar/security/{ingress,jwt}.py`, `litestar/vite/plugin.py`, `starlette/fastpath.py`, `fastapi/{dependencies,plugin}.py`, `_web/fastpath_base.py`. Re-run the check below to find files the earlier tasks changed.

## Contracts & Edge Cases

- Module `__getattr__` and `__dir__` hooks count as private and sit last.
- Module constants used by one function sit above the public section, not between functions.
- Do not move code across modules in this task.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Full ASGI host suites | listed files | Pass unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/server/test_litestar_direct_fastpath.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
for f in $(git ls-files 'src/py/vertebra/extensions/litestar/*.py' 'src/py/vertebra/extensions/starlette/*.py' 'src/py/vertebra/extensions/fastapi/*.py' 'src/py/vertebra/extensions/_web/*.py'); do awk -v f="$f" '/^(async def|def|class) _/{p=1} /^(async def|def|class) [A-Za-z]/{if(p){print f; exit}}' "$f"; done
```

The last loop prints nothing.

## Acceptance Criteria

- The ordering check prints no files in the four packages.
- The diff contains no logic change.

Provenance: [^scout].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
