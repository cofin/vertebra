---
type: Task
id: "ch07-agent:t09"
chapter_id: ch07-agent
title: "Declare provider attributes instead of probing them"
description: "Declare model, replay_key, provider_name, and operation on ModelProvider and stop reading them through getattr with defaults."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch07-agent:t08"
  - "ch07-agent:t19"
  - "ch07-agent:t24"
read_set:
  - "src/py/vertebra/agent/runtime.py::ModelProvider"
  - "src/py/vertebra/agent/runtime.py::AgentRuntime._run_turn"
  - "src/py/vertebra/agent/runtime.py::AgentRuntime._consume_model"
files:
  - "src/py/vertebra/agent/runtime.py"
  - "src/py/vertebra/agent/providers/_stream.py"
  - "docs/reference/agent/runtime.md"
  - "CHANGELOG.md"
tests:
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
  - "src/py/tests/unit/agent/test_provider_chat.py"
estimated_loc: 60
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
  - runtime
  - public-api
---

# Declare provider attributes instead of probing them

## Objective & Scope Boundary

`AgentRuntime` reads `model`, `replay_key`, `provider_name`, and `operation` with `getattr(provider, ..., default)` because `ModelProvider` does not declare them (scout finding 5)[^scout-agent]. Every bundled provider sets them. Declaring them breaks third-party providers that omit them, so this is `behavior_change`, public, under register row PA-34[^root-spec].

## Bounded Read Manifest

- `runtime.py::ModelProvider` and `BatchedModelProvider`
- The `getattr(provider, ...)` reads in `_run_turn` and `_consume_model` (or the steps `t08` extracts)

## Contracts & Edge Cases

- Add `model: str`, `replay_key: str | None`, `provider_name: str`, and `operation: str` to `ModelProvider`.
- Replace the four `getattr` reads with attribute access.
- `stream_chat_batches` lookup in `_consume_model` stays a probe; batching is optional in the protocol.
- Test doubles that lack the attributes gain them.
- `CHANGELOG.md` records the new required attributes under the release's breaking changes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Bundled provider | Any provider in `providers/` | Same span attributes as before. |
| Third-party provider without attributes | Minimal double | `AttributeError` at the first step. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/agent/test_provider_chat.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/runtime.py
uv run --no-sync mypy src/py/vertebra/agent/runtime.py
```

## Acceptance Criteria

- `git grep -n 'getattr(provider, "' src/py/vertebra/agent/runtime.py` returns only the `stream_chat_batches` probe.
- `docs/reference/agent/runtime.md` and `CHANGELOG.md` describe the attribute contract.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
