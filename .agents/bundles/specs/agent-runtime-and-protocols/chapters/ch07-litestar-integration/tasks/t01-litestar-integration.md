---
type: Task
id: agent-runtime-and-protocols:ch07-litestar-integration:t01
chapter_id: ch07-litestar-integration
title: Integrate and verify Litestar protocol mounts
description: Integrate and verify Litestar protocol mounts with public-interface regression coverage.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/extensions/litestar/plugin.py, src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py]
files: [src/py/vertebra/extensions/litestar/plugin.py]
tests: [src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py]
estimated_loc: 230
plan_revision: 1
plan_commit: 627c6942
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: implementation
    resource: src/py/vertebra/extensions/litestar/plugin.py
    title: Existing implementation
tags: [agent, tests]
---
# Integrate and verify Litestar protocol mounts

## Objective & Scope Boundary

Use litestar-mcp 0.20.2 or later. Wire its actual A2A SDK constructor and optional dependency, make endpoint ownership explicit, and produce descriptors from the effective filtered catalog. Preserve upstream route dispatch, dependency injection and guards. Enforce aggregate object-store skill limits and invalidate catalogs on updates. Verify actual endpoints and document the tested capability matrix.

## Bounded Read Manifest

Read the implementation and tests listed in frontmatter and the chapter specification. [^implementation]

## Contracts & Edge Cases

Preserve the existing public entry points and stored data compatibility. Use the typed interfaces described by the chapter and retain optional dependencies.

## Test Matrix

Exercise the chapter's positive and failure-path contracts through the listed public-interface tests. Verify buffered, streamed, cancellation, retry or resume behavior where the chapter exposes those modes.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py
.venv/bin/ruff check src/py/vertebra/extensions/litestar/plugin.py src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py
```

## Acceptance Criteria

Regression fixtures exercise the behavior described in the objective. The targeted gate passes and the chapter documents its supported behavior.

[^implementation]: `src/py/vertebra/extensions/litestar/plugin.py` — existing implementation.
