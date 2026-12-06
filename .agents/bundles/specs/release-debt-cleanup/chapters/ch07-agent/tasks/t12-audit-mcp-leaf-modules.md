---
type: Task
id: "ch07-agent:t12"
chapter_id: ch07-agent
title: "Audit and cut MCP leaf modules"
description: "Audit the MCP auth, skills, tasks, sessions, events, client, MRTR, and experimental modules for R1 to R5 patterns and apply the cuts."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t02"
  - "ch07-agent:t04"
read_set:
  - "src/py/vertebra/agent/mcp/auth.py"
  - "src/py/vertebra/agent/mcp/skills.py"
  - "src/py/vertebra/agent/mcp/skills_binding.py"
  - "src/py/vertebra/agent/mcp/tasks.py"
  - "src/py/vertebra/agent/mcp/sessions.py"
  - "src/py/vertebra/agent/mcp/events.py"
  - "src/py/vertebra/agent/mcp/client.py"
  - "src/py/vertebra/agent/mcp/mrtr.py"
  - "src/py/vertebra/agent/mcp/experimental/files.py"
  - "src/py/vertebra/agent/mcp/experimental/interceptors.py"
  - "src/py/vertebra/agent/mcp/experimental/resource_operations.py"
  - "src/py/vertebra/agent/mcp/experimental/tool_annotations.py"
  - "src/py/vertebra/agent/mcp/experimental/variants.py"
files:
  - "src/py/vertebra/agent/mcp/auth.py"
  - "src/py/vertebra/agent/mcp/skills.py"
  - "src/py/vertebra/agent/mcp/skills_binding.py"
  - "src/py/vertebra/agent/mcp/tasks.py"
  - "src/py/vertebra/agent/mcp/sessions.py"
  - "src/py/vertebra/agent/mcp/events.py"
  - "src/py/vertebra/agent/mcp/client.py"
  - "src/py/vertebra/agent/mcp/mrtr.py"
  - "src/py/vertebra/agent/mcp/experimental/files.py"
  - "src/py/vertebra/agent/mcp/experimental/interceptors.py"
  - "src/py/vertebra/agent/mcp/experimental/resource_operations.py"
  - "src/py/vertebra/agent/mcp/experimental/tool_annotations.py"
  - "src/py/vertebra/agent/mcp/experimental/variants.py"
tests:
  - "src/py/tests/unit/agent/test_mcp_auth_extensions.py"
  - "src/py/tests/unit/agent/test_mcp_skills_wire.py"
  - "src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py"
  - "src/py/tests/unit/agent/test_mcp_tasks_wire.py"
  - "src/py/tests/unit/agent/test_mcp_event_binding.py"
  - "src/py/tests/unit/agent/test_mcp_client_wire.py"
  - "src/py/tests/unit/agent/test_mcp_mrtr.py"
  - "src/py/tests/unit/agent/test_mcp_experimental_bindings.py"
  - "src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py"
estimated_loc: 200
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
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - mcp
  - audit
---

# Audit and cut MCP leaf modules

## Objective & Scope Boundary

The scout gave these MCP modules grep-level coverage only (scout section 6)[^scout-agent]. Audit them against R1 to R5 and apply `equivalent` cuts[^root-spec]. Removing `MCPSkillsConfig.resolved_paths` and `SkillController.get_guard_chain` belongs to `t21`.

## Bounded Read Manifest

- Every file in `files`, read in full

## Contracts & Edge Cases

- Look for: re-checks on values our code produced, `Any` on our own types, `except Exception` around our own code, zero-reference private helpers, and private helpers with one caller.
- Keep: `except Exception` in `mcp/auth.py` (auth fails closed without leaking detail); `isinstance` in `mcp/client.py` on decoded server frames; `isawaitable` on user callbacks; the `queue_service` probes in `MCPTaskStore`.
- Any cut that changes a public name, argument, return value, or error stops here and goes to `/flow:revise`.
- Record each file's outcome in `verification_evidence`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Auth failure | Invalid token | Same 401 and no detail leak. |
| Session expiry | Cache-backed session past TTL | Same error as before. |
| Existing suites | Listed test files | Pass; only tests of removed guards change. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_auth_extensions.py src/py/tests/unit/agent/test_mcp_skills_wire.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_event_binding.py src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/agent/test_mcp_mrtr.py src/py/tests/unit/agent/test_mcp_experimental_bindings.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp
uv run --no-sync mypy src/py/vertebra/agent/mcp
```

## Acceptance Criteria

- Each file has a recorded audit outcome.
- No new `Any`, `cast`, or ignore markers are added.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
