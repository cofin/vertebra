---
type: Task
id: agent-runtime-and-protocols:ch04-provider-adapters:t04
chapter_id: ch04-provider-adapters
title: Optional HTTP transport and public model exports
description: Optional HTTP transport and public model exports with public-interface regression coverage.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/runtime.py]
files: [src/py/vertebra/agent/providers/_http.py, src/py/vertebra/agent/providers/__init__.py, src/py/vertebra/agent/__init__.py]
tests: [src/py/tests/unit/agent/test_provider_transport.py, src/py/tests/unit/agent/test_provider_live.py]
estimated_loc: 240
plan_revision: 2
plan_commit: 905f7f54
claimed_by: null
claimed_at: null
commit: 4c730da7
last_verified_commit: 4c730da7
last_verified_at: "2026-11-28T22:42:42.598631+00:00"
verification_evidence: "396 agent tests passed, 13 live cases skipped, Ruff, mypy, correctness and quality reviews"
sources:
  - id: model-contract
    resource: src/py/vertebra/agent/runtime.py
    title: Agent runtime model provider contract
tags: [agent, provider, tests]
---
# Optional HTTP transport and public model exports

## Objective & Scope Boundary

Share bounded SSE framing and async HTTP transport with redacted errors, and publish lazy provider exports. Keep SDK and HTTP dependencies optional.

## Bounded Read Manifest

Read the model contract and provider-specific public wire documentation. [^model-contract]

## Contracts & Edge Cases

Adapters use ModelProvider, preserve native replay scoped to provider and endpoint, and emit complete tool calls only after a successful provider completion. Report actual usage and keep missing usage unknown.

## Test Matrix

Exercise actual adapters against transport fixtures with streamed arguments, signed replay, failure, and measured usage.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_provider_transport.py src/py/tests/unit/agent/test_provider_live.py
```

## Acceptance Criteria

Public behavior is verified through async adapter transport fixtures and documented.

[^model-contract]: `src/py/vertebra/agent/runtime.py` — public provider integration.
