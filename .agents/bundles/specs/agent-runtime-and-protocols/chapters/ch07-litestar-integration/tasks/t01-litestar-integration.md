---
type: Task
id: agent-runtime-and-protocols:ch07-litestar-integration:t01
chapter_id: ch07-litestar-integration
title: Integrate and verify Litestar protocol mounts
description: Integrate and verify Litestar protocol mounts with public-interface regression coverage.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch06-mcp-extensions:t07, agent-runtime-and-protocols:ch06-mcp-extensions:t10]
read_set: [src/py/vertebra/extensions/litestar/plugin.py, src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py]
files: [src/py/vertebra/extensions/litestar/plugin.py, src/py/vertebra/extensions/litestar/mcp, src/py/vertebra/agent/plugin.py]
tests: [src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py]
estimated_loc: 230
plan_revision: 1
plan_commit: 627c6942
claimed_by: null
claimed_at: null
commit: 67de91fe
sources:
  - id: implementation
    resource: src/py/vertebra/extensions/litestar/plugin.py
    title: Existing implementation
tags: [agent, tests]
last_verified_commit: 67de91fe
last_verified_at: "2026-11-29T02:53:38.051053+00:00"
verification_evidence: "Installed litestar-mcp 0.20.2 and Litestar 2.25.0. Native and configured endpoint owner, guarded catalogs, storage limits, and A2A mount paths pass."
---
# Integrate and verify Litestar protocol mounts

## Objective & Scope Boundary

Use litestar-mcp 0.20.2 or later. Wire its actual A2A SDK constructor and optional dependency, make endpoint ownership explicit, and produce descriptors from the effective filtered catalog. Preserve upstream route dispatch, dependency injection and guards. Enforce aggregate object-store skill limits and invalidate catalogs on updates. Verify actual endpoints and document the tested capability matrix.

## Bounded Read Manifest

Read the implementation and tests listed in frontmatter and the chapter specification. [^implementation]

## Contracts & Edge Cases

Use the upstream MCP plugin for its own configured endpoint and filtered routes/resources, and Vertebra native A2A streaming where the upstream LitestarA2A optional extra requires sse-starlette. Keep such an SDK extra out of this deployment. Preserve the existing public entry points and stored data compatibility. Use the typed interfaces described by the chapter and retain optional dependencies.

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
