---
type: Task
id: "ch07-agent:t23"
chapter_id: ch07-agent
title: "Move the cache SSE broker and rename the stdio bridge"
description: "Move CacheSseStreamBroker out of the 1,867-line core/sse.py into core/sse_cache.py and rename mcp/bridge.py to mcp/stdio_bridge.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch07-agent:t10"
  - "ch07-agent:t15"
  - "ch07-agent:t16"
  - "ch07-agent:t17"
  - "ch07-agent:t18"
  - "ch07-agent:t19"
  - "ch07-agent:t21"
  - "ch07-agent:t22"
read_set:
  - "src/py/vertebra/agent/core/sse.py::CacheSseStreamBroker"
  - "src/py/vertebra/agent/core/sse.py::_WriteOp"
  - "src/py/vertebra/agent/core/sse.py::_decode_slot"
  - "src/py/vertebra/agent/core/sse.py::_pending_after"
  - "src/py/vertebra/agent/mcp/bridge.py"
  - "src/py/vertebra/cli/ai.py"
files:
  - "src/py/vertebra/agent/core/sse.py"
  - "src/py/vertebra/agent/core/sse_cache.py"
  - "src/py/vertebra/agent/core/sse_hub.py"
  - "src/py/vertebra/agent/controller.py"
  - "src/py/vertebra/agent/a2a/service.py"
  - "src/py/vertebra/agent/a2a/task_cache.py"
  - "src/py/vertebra/agent/mcp/service.py"
  - "src/py/vertebra/agent/mcp/bridge.py"
  - "src/py/vertebra/agent/mcp/stdio_bridge.py"
  - "src/py/vertebra/agent/mcp/__init__.py"
  - "src/py/vertebra/cli/ai.py"
  - "src/py/tests/unit/agent/test_mcp_client_wire.py"
  - "src/py/tests/unit/cli/test_mcp_cli.py"
  - "src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py"
  - "src/py/tests/unit/agent/test_a2a_protocol.py"
  - "src/py/tests/unit/agent/test_core_and_observability.py"
  - "docs/usage/agent-protocols.md"
  - ".agents/bundles/knowledge/domains/agent/mcp-and-a2a-protocol-harness.md"
  - ".agents/bundles/knowledge/domains/agent/mcp-limitations.md"
  - "CHANGELOG.md"
tests:
  - "src/py/tests/unit/agent/test_core_and_observability.py"
  - "src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py"
  - "src/py/tests/unit/agent/test_a2a_protocol.py"
  - "src/py/tests/unit/agent/test_mcp_client_wire.py"
  - "src/py/tests/unit/cli/test_mcp_cli.py"
estimated_loc: 700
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
verification_evidence: "ruff/mypy/pyright + 454 SSE/CLI/MCP tests; core/sse.py 1230L"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 5ed213ce
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
tags:
  - agent
  - file-split
  - public-api
---

# Move the cache SSE broker and rename the stdio bridge

## Objective & Scope Boundary

`core/sse.py` is 1,867 lines, and `mcp/bridge.py` collides in name with `agent/bridges/mcp.py` (scout section 3)[^scout-agent]. `CacheSseStreamBroker` is in `vertebra.agent.core.sse.__all__`, and the bridge module's eight `__all__` names change import path. Both changes are `behavior_change`, public, under register row PA-35[^root-spec].

## Bounded Read Manifest

- `core/sse.py::CacheSseStreamBroker`, `_WriteOp`, `_decode_slot`, `_pending_after`
- `mcp/bridge.py` `__all__` and every importer (`git grep -n "agent.mcp.bridge\|core.sse import.*CacheSseStreamBroker"`)

## Contracts & Edge Cases

- New `src/py/vertebra/agent/core/sse_cache.py` holds `CacheSseStreamBroker`, `_WriteOp`, `_decode_slot`, and `_pending_after`, with `__all__ = ("CacheSseStreamBroker",)`. Remove the name from `core/sse.py::__all__`.
- `git mv src/py/vertebra/agent/mcp/bridge.py src/py/vertebra/agent/mcp/stdio_bridge.py`. `vertebra.agent.mcp.run_stdio_http_bridge` stays as a package-level name.
- Update importers: `controller.py`, `core/sse_hub.py`, `a2a/task_cache.py` and `a2a/service.py`, the `mcp/_core` module that imports the broker, `mcp/__init__.py`, `cli/ai.py`, and the listed tests, including the `monkeypatch.setattr` target string in `test_mcp_cli.py`.
- The `SseSubscription`, `SseByteStream`, and `SseAttachStream` readers stay in `core/sse.py`.
- Update module paths in `docs/usage/agent-protocols.md` and the two knowledge chapters; add a `CHANGELOG.md` entry.
- Depends on `t21` (transitively after `t20` and `t24`) and deferred `t22` (which counts as satisfied), serializing `a2a/service.py`, `a2a/task_cache.py`, `mcp/service.py`, `docs/usage/agent-protocols.md`, the two knowledge chapters, and `CHANGELOG.md` cleanly.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Cache broker import | `from vertebra.agent.core.sse_cache import CacheSseStreamBroker` | Resolves. |
| Old path | `from vertebra.agent.core.sse import CacheSseStreamBroker` | `ImportError`. |
| CLI bridge | `vtb ai mcp` bridge tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_mcp_client_wire.py src/py/tests/unit/cli/test_mcp_cli.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/core src/py/vertebra/agent/mcp src/py/vertebra/cli/ai.py
uv run --no-sync mypy src/py/vertebra/agent/core src/py/vertebra/agent/mcp src/py/vertebra/cli/ai.py
```

## Acceptance Criteria

- `core/sse.py` is under 1,300 lines.
- `git grep -n "agent.mcp.bridge\b\|mcp/bridge.py" src docs .agents/bundles/knowledge` returns nothing.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
