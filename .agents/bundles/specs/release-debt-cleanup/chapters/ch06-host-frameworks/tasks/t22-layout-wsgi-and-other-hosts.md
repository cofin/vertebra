---
type: Task
id: "ch06-host-frameworks:t22"
chapter_id: ch06-host-frameworks
title: "Reorder Django, Flask, gRPC, and APEX modules"
description: "Apply R5 module and class ordering and fix stale docstrings across the Django, Flask, gRPC, and APEX packages."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: static_validation
depends_on:
  - "ch06-host-frameworks:t05"
  - "ch06-host-frameworks:t07"
  - "ch06-host-frameworks:t10"
  - "ch06-host-frameworks:t14"
  - "ch06-host-frameworks:t19"
read_set:
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
files:
  - src/py/vertebra/extensions/django/
  - src/py/vertebra/extensions/flask/
  - src/py/vertebra/extensions/grpc/
  - src/py/vertebra/extensions/apex/
tests:
  - src/py/tests/unit/extensions/test_django_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/extensions/test_oracle_apex.py
estimated_loc: 600
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 36f9bc54
last_reviewed_commit: null
verification_evidence: "42 Django/Flask/gRPC/APEX modules reordered + docstrings cleaned, AWK_OK, 225 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: 36f9bc54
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
  - django
  - flask
  - grpc
---

# Reorder Django, Flask, gRPC, and APEX modules

## Objective & Scope Boundary

Reorder every module under `django/`, `flask/`, `grpc/`, and `apex/` per R5 [^root-spec] [^layout-pattern], and fix stale docstrings and puffery wording in the same pass. Pure reorder; no logic change.

## Bounded Read Manifest

- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`.
- Files with a public definition after a private one at plan time: `django/{apps,cache,channels,fastpath,mail,mcp,ninja,offload,orm,router,security,storage,tasks}.py`, `django/db/backends/__init__.py`, all five `django/db/backends/*/base.py`, `django/management/commands/vertebra_worker.py`, `django/templatetags/vertebra_vite.py`, `flask/{cache,channels,router,storage}.py`, `grpc/routes.py`, `apex/gateway.py`.

## Contracts & Edge Cases

- Django `management/commands` and `templatetags` modules keep the names Django discovers (`Command`, `register`).
- Do not move code across modules in this task.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Full Django, Flask, gRPC, APEX suites | listed files | Pass unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_django_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_grpc_service.py src/py/tests/unit/extensions/test_oracle_apex.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
for f in $(git ls-files 'src/py/vertebra/extensions/django/*.py' 'src/py/vertebra/extensions/flask/*.py' 'src/py/vertebra/extensions/grpc/*.py' 'src/py/vertebra/extensions/apex/*.py'); do awk -v f="$f" '/^(async def|def|class) _/{p=1} /^(async def|def|class) [A-Za-z]/{if(p){print f; exit}}' "$f"; done
```

The last loop prints nothing.

## Acceptance Criteria

- The ordering check prints no files in the four packages.
- The diff contains no logic change.

Provenance: [^scout].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
