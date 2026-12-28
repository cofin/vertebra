---
type: Task
id: "hot-path-debloat:ch01:t06"
chapter_id: ch01-tasks-and-queues
title: "Update docs, knowledge, changelog, and verify Chapter 1"
description: "Update Unreleased changelog and OKF knowledge files affected by Chapter 1, run full lint/tests/coverage/wheels/docs/OKF checks, and verify Python 3.14 glob tests and FastAPI middleware manually."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "hot-path-debloat:ch01:t02"
  - "hot-path-debloat:ch01:t03"
  - "hot-path-debloat:ch01:t05"
read_set:
  - "docs/changelog/index.md:1-60"
  - ".agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:305-345"
  - ".agents/bundles/knowledge/domains/server/server-runtime-limitations.md:210-235"
  - ".agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:140-245"
  - ".agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md:125-175"
files:
  - docs/changelog/index.md
  - .agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md
  - .agents/bundles/knowledge/domains/server/server-runtime-limitations.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/architecture/worker/asgi-and-wsgi-runners.md
  - .agents/bundles/knowledge/domains/extensions/litestar.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
tests: []
estimated_loc: 150
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: 167052ec0
sources:
  - id: changelog
    resource: repo:docs/changelog/index.md
    title: "Unreleased changelog"
tags:
  - docs
  - okf
  - verification
---

# Update docs, knowledge, changelog, and verify Chapter 1

## Objective & Scope Boundary
Synchronize docs, Unreleased changelog, and OKF knowledge chapters with Chapter 1 changes and run the full Chapter 1 verification suite before opening the PR.[^changelog]

## Bounded Read Manifest
- `docs/changelog/index.md:1-60`
- `.agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md:305-345`
- `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md:210-235`
- `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md:140-245`

## Contracts & Edge Cases
- Remove stale references to `_SteppedCoroutine`, `enter_request_task`, and `_cleared_execution_refs` across OKF knowledge and changelog.
- Record every caveat or unverified live-cloud target explicitly.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Full Chapter 1 gate | `make dev && make lint-all && make rs-test && make py-test && make ts-test && make coverage && make rs-coverage && make core-wheel-check && make server-wheel-check && make docs` | Exit 0 |
| OKF validation | `bb okf validate --strict --include-specs` | Zero errors |
| Live FastAPI middleware | `vtb run` on embedded and shm topologies | HTTP 200 |

## Verification
- `make dev && make lint && make rs-test && make py-test && make ts-test && make docs && bb okf validate --strict --include-specs`

## Acceptance Criteria
- [x] All automated and manual Chapter 1 checks pass and `git status` is clean after signed commit.
