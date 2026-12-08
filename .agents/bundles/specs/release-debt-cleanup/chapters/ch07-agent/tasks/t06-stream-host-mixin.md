---
type: Task
id: "ch07-agent:t06"
chapter_id: ch07-agent
title: "Share stream-host methods across services"
description: "Move the duplicated native-mount, Python-stream, and owned sync-cache members of MCPCore, A2AService, and AgentChatController into one private mixin."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t04"
  - "ch07-agent:t05"
read_set:
  - "src/py/vertebra/agent/mcp/service.py::MCPCore.mark_native_mount"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore.require_python_streams"
  - "src/py/vertebra/agent/mcp/service.py::MCPCore._ensure_owned_sync_cache"
  - "src/py/vertebra/agent/a2a/service.py::A2AService.mark_native_mount"
  - "src/py/vertebra/agent/controller.py::AgentChatController.mark_native_mount"
  - "src/py/vertebra/agent/controller.py::AgentChatController.require_python_streams"
files:
  - "src/py/vertebra/agent/core/_stream_host.py"
  - "src/py/vertebra/agent/mcp/service.py"
  - "src/py/vertebra/agent/a2a/service.py"
  - "src/py/vertebra/agent/controller.py"
tests:
  - "src/py/tests/unit/agent/test_mcp_native_mount.py"
  - "src/py/tests/unit/agent/test_a2a_lifecycle.py"
  - "src/py/tests/unit/agent/test_core_and_observability.py"
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
estimated_loc: 120
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T00:25:00Z"
last_verified_commit: f112e766
last_reviewed_commit: null
verification_evidence: "ruff/mypy/pyright + 505 agent tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 6b833fb2
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - dedupe
  - streams
---

# Share stream-host methods across services

## Objective & Scope Boundary

`MCPCore`, `A2AService`, and `AgentChatController` carry copies of `mark_native_mount`, `require_python_streams`, `_ensure_owned_sync_cache`, and owned-cache teardown (scout finding 16)[^scout-agent]. Move identical bodies into one mixin. Class: `equivalent`[^root-spec].

## Bounded Read Manifest

- The three methods and their flags (`_native_mount`, `_python_streams`, owned cache attributes) in each class
- `MCPCore.aclose` and `A2AService` teardown for the owned sync cache

## Contracts & Edge Cases

- New private module `src/py/vertebra/agent/core/_stream_host.py` with `class StreamHostMixin` holding `mark_native_mount()`, `require_python_streams()`, `_ensure_owned_sync_cache()`, and the owned-cache close step.
- Move a method only when its body is identical across classes. A class whose body differs keeps its own method and records why here.
- Public method names and signatures stay. Each class docstring states the mount behavior its old method docstring described, so mkdocstrings output keeps the information.
- Declare the mixin's attribute annotations at class level so Pyright resolves `self` attributes.
- `__slots__` rules: if any host class defines `__slots__`, the mixin declares `__slots__ = ()`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Native mount | `mark_native_mount()` then stream request | Hub broker chosen, as before. |
| Python host | `require_python_streams()` | Python broker chosen. |
| Owned cache close | `cache_url` set, then `aclose()` | Cache closed once. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_runtime_and_workflows.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/core/_stream_host.py src/py/vertebra/agent/mcp/service.py src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/controller.py
uv run --no-sync mypy src/py/vertebra/agent/core/_stream_host.py src/py/vertebra/agent/mcp/service.py src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/controller.py
```

## Acceptance Criteria

- Each moved method has one definition under `src/py/vertebra/agent`.
- The listed tests pass unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
