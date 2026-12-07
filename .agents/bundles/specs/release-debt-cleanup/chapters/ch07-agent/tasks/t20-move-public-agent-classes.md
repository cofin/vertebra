---
type: Task
id: "ch07-agent:t20"
chapter_id: ch07-agent
title: "Move provider, confirmation, and A2A classes to modules"
description: "Move GoogleGenAIProvider, the confirmation gate types, A2AConfig, PushNotificationDispatcher, and CacheA2ATaskStore into their own modules with package-level names kept."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch07-agent:t07"
  - "ch07-agent:t08"
  - "ch07-agent:t09"
  - "ch07-agent:t15"
  - "ch07-agent:t16"
  - "ch07-agent:t17"
  - "ch07-agent:t18"
  - "ch07-agent:t19"
  - "ch07-agent:t24"
read_set:
  - "src/py/vertebra/agent/runtime.py::GoogleGenAIProvider"
  - "src/py/vertebra/agent/runtime.py::ConfirmationGate"
  - "src/py/vertebra/agent/runtime.py::ConfirmationTicket"
  - "src/py/vertebra/agent/runtime.py::ConfirmationCapacityError"
  - "src/py/vertebra/agent/a2a/service.py::A2AConfig"
  - "src/py/vertebra/agent/a2a/service.py::PushNotificationDispatcher"
  - "src/py/vertebra/agent/a2a/service.py::CacheA2ATaskStore"
  - "docs/reference/agent/runtime.md"
  - "docs/reference/agent/a2a.md"
files:
  - "src/py/vertebra/agent/runtime.py"
  - "src/py/vertebra/agent/providers/google.py"
  - "src/py/vertebra/agent/providers/__init__.py"
  - "src/py/vertebra/agent/confirmation.py"
  - "src/py/vertebra/agent/__init__.py"
  - "src/py/vertebra/agent/mcp/registry.py"
  - "src/py/vertebra/agent/mcp/service.py"
  - "src/py/vertebra/agent/mcp/_core/tools.py"
  - "src/py/vertebra/agent/a2a/service.py"
  - "src/py/vertebra/agent/a2a/config.py"
  - "src/py/vertebra/agent/a2a/push.py"
  - "src/py/vertebra/agent/a2a/task_cache.py"
  - "src/py/vertebra/agent/a2a/__init__.py"
  - "docs/reference/agent/runtime.md"
  - "docs/reference/agent/a2a.md"
  - "CHANGELOG.md"
tests:
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
  - "src/py/tests/unit/agent/test_a2a_lifecycle.py"
  - "src/py/tests/unit/agent/test_a2a_task_store.py"
  - "src/py/tests/unit/agent/test_a2a_protocol.py"
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
  - "src/py/tests/unit/agent/test_provider_transport.py"
estimated_loc: 1500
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
verification_evidence: "ruff/mypy/pyright + 1505 agent + 268 extension/docs tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: d0626b8f
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: runtime-docs
    resource: docs/reference/agent/runtime.md
    title: "mkdocstrings path vertebra.agent.runtime.ConfirmationGate"
  - id: a2a-docs
    resource: docs/reference/agent/a2a.md
    title: "mkdocstrings paths for A2AConfig and PushNotificationDispatcher"
tags:
  - agent
  - file-split
  - public-api
---

# Move provider, confirmation, and A2A classes to modules

## Objective & Scope Boundary

Split `runtime.py` (1,667 lines) and `a2a/service.py` (2,389 lines) along the scout's seams (scout section 3)[^scout-agent]. Module paths in `docs/reference/agent/*.md` change, so this is `behavior_change`, public, under approved register row PA-18[^root-spec][^runtime-docs][^a2a-docs]. Pure move.

## Bounded Read Manifest

- The classes named in `read_set`, read after every dependency lands
- `docs/reference/agent/runtime.md` and `docs/reference/agent/a2a.md`

## Contracts & Edge Cases

| New module | Moves | Package names kept |
| --- | --- | --- |
| `src/py/vertebra/agent/providers/google.py` | `GoogleGenAIProvider` | `vertebra.agent.GoogleGenAIProvider`, `vertebra.agent.providers.GoogleGenAIProvider` (added to the provider export map) |
| `src/py/vertebra/agent/confirmation.py` | `ConfirmationGate`, `ConfirmationTicket`, `ConfirmationCapacityError` | `vertebra.agent.ConfirmationGate` and the other two where `vertebra.agent.__all__` lists them |
| `src/py/vertebra/agent/a2a/config.py` | `A2AConfig` | `vertebra.agent.A2AConfig`, `vertebra.agent.a2a.A2AConfig` |
| `src/py/vertebra/agent/a2a/push.py` | `PushNotificationDispatcher`, `_WebhookTarget`, `_LoopDelivery` | `vertebra.agent.PushNotificationDispatcher`, `vertebra.agent.a2a.PushNotificationDispatcher` |
| `src/py/vertebra/agent/a2a/task_cache.py` | `CacheA2ATaskStore`, `_task_order`, `_task_page_token`, `_parse_task_page_token` | `vertebra.agent.a2a.CacheA2ATaskStore` if the package exports it; otherwise import from the new module |

- `runtime.py` keeps the protocols, turn models, and `AgentRuntime`. `a2a/service.py` keeps `A2AService`, error codes, `get_owner_key`, `A2ATaskStore`, and `A2AMessageResponder`.
- No alias stays at the old module paths. `vertebra.agent.runtime.ConfirmationGate` and `vertebra.agent.a2a.service.A2AConfig` stop resolving.
- `mcp/registry.py` keeps its `ConfirmationGate` import under `TYPE_CHECKING`, now from `vertebra.agent.confirmation`.
- Update mkdocstrings paths in both docs files and add one `CHANGELOG.md` entry listing every old and new path.
- PA-18 names all seven classes, including `ConfirmationTicket`, `ConfirmationCapacityError`, and `CacheA2ATaskStore`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Package imports | `from vertebra.agent import ConfirmationGate, A2AConfig, GoogleGenAIProvider, PushNotificationDispatcher` | Resolve. |
| Old module path | `from vertebra.agent.runtime import ConfirmationGate` | `ImportError`. |
| Import cycle | `import vertebra.agent.mcp.service`, `import vertebra.agent.a2a` | No cycle. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_task_store.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_provider_transport.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent
uv run --no-sync mypy src/py/vertebra/agent
```

## Acceptance Criteria

- `runtime.py` is under 1,000 lines and `a2a/service.py` under 1,600 lines.
- `git grep -n "vertebra.agent.runtime.ConfirmationGate\|a2a.service.A2AConfig\|a2a.service.PushNotificationDispatcher" docs src` returns nothing.
- `CHANGELOG.md` lists every moved path.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^runtime-docs]: `docs/reference/agent/runtime.md` — mkdocstrings path vertebra.agent.runtime.ConfirmationGate.
[^a2a-docs]: `docs/reference/agent/a2a.md` — mkdocstrings paths for A2AConfig and PushNotificationDispatcher.
