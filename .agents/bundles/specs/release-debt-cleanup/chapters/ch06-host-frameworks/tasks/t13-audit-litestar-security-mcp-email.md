---
type: Task
id: "ch06-host-frameworks:t13"
chapter_id: ch06-host-frameworks
title: "Audit and cut Litestar security, MCP, email"
description: "Audit litestar/security, litestar/mcp, and litestar/email for R1-R5 debt and cut what the chapter keep list allows."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t08"
read_set:
  - "src/py/vertebra/extensions/litestar/security/"
  - "src/py/vertebra/extensions/litestar/mcp/"
  - "src/py/vertebra/extensions/litestar/email/"
files:
  - src/py/vertebra/extensions/litestar/security/exclusions.py
  - src/py/vertebra/extensions/litestar/security/ingress.py
  - src/py/vertebra/extensions/litestar/security/jwt.py
  - src/py/vertebra/extensions/litestar/security/ratelimit.py
  - src/py/vertebra/extensions/litestar/mcp/a2a.py
  - src/py/vertebra/extensions/litestar/mcp/accelerator.py
  - src/py/vertebra/extensions/litestar/mcp/card.py
  - src/py/vertebra/extensions/litestar/mcp/plugin.py
  - src/py/vertebra/extensions/litestar/mcp/skills.py
  - src/py/vertebra/extensions/litestar/mcp/tasks.py
  - src/py/vertebra/extensions/litestar/email/backend.py
tests:
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_email.py
estimated_loc: 180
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
  - litestar
  - security
---

# Audit and cut Litestar security, MCP, email

## Objective & Scope Boundary

The scout did not audit `litestar/security/`, `litestar/mcp/`, or `litestar/email/` [^scout]. Audit each file for R1 to R4 from the root spec [^root-spec] and cut within the keep list. Start with `git grep -n -E 'getattr\(|hasattr\(|isinstance\(|callable\(|except Exception|suppress\(' -- <dir>`.

## Bounded Read Manifest

- Every `.py` file under the three directories.
- `src/py/vertebra/framework/security.py` names imported by `litestar/security/` (read signatures only).

## Contracts & Edge Cases

- Auth paths that fail closed keep their `except` blocks (R2 exception). Every other swallowed error around our own code goes.
- Probes on Litestar connections, handlers, and third-party `litestar_mcp`/`litestar_email` objects stay.
- `litestar/security/ingress.py` keeps its scope check: that scope comes from user code.
- No public name or signature changes.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| JWT and ingress auth success and failure | `test_litestar_ecosystem_security.py` | Failures still reject |
| MCP tool and A2A card routes | `test_litestar_ecosystem_mcp.py` | Passes unchanged |
| SES email backend send | `test_litestar_ecosystem_email.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_ecosystem_security.py src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py src/py/tests/unit/extensions/test_litestar_ecosystem_email.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- Each remaining probe reads a host, third-party, or user object.
- Auth failure tests still pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
