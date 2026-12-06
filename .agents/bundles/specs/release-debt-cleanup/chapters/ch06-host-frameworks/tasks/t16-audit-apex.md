---
type: Task
id: "ch06-host-frameworks:t16"
chapter_id: ch06-host-frameworks
title: "Audit and cut the Oracle APEX extension"
description: "Audit apex bridge, gateway, openapi, and session modules for R1-R5 debt and cut what the keep list allows."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/apex/"
files:
  - src/py/vertebra/extensions/apex/__init__.py
  - src/py/vertebra/extensions/apex/bridge.py
  - src/py/vertebra/extensions/apex/gateway.py
  - src/py/vertebra/extensions/apex/openapi.py
  - src/py/vertebra/extensions/apex/session.py
tests:
  - src/py/tests/unit/extensions/test_oracle_apex.py
estimated_loc: 120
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
  - apex
  - oracle
---

# Audit and cut the Oracle APEX extension

## Objective & Scope Boundary

The scout read three snippets of `apex/` [^scout]. Audit all five files (1,573 lines) for R1 to R4 from the root spec [^root-spec] and cut within the keep list.

## Bounded Read Manifest

- Every file under `apex/`.

## Contracts & Edge Cases

- `apex/session.py` probes on Oracle connection objects stay (keep list).
- No public name or signature changes.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Bridge, gateway, OpenAPI, and session flows | `test_oracle_apex.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_oracle_apex.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- Each remaining probe reads an Oracle driver, host, or user object.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
