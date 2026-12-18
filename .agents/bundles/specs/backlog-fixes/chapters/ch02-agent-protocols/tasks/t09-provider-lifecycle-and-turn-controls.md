---
type: Task
id: "ch02:t09"
chapter_id: ch02-agent-protocols
title: "Close provider clients on shutdown and add TurnRequest generation controls (#543)"
description: "Add AgentRuntime.aclose() and AgentPlugin shutdown registration for provider clients plus GenerationOptions on TurnRequest passed via AgentContext."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/runtime.py:195-295"
  - "src/py/vertebra/agent/runtime.py:350-470"
  - "src/py/vertebra/agent/plugin.py:292-345"
  - "src/py/vertebra/agent/plugin.py:435-502"
  - "src/py/tests/unit/agent/test_runtime.py::test_agent_runtime_tool_calling_and_budget"
  - "src/py/tests/unit/agent/test_plugin.py::test_agent_plugin_dual_host_mounting"
files:
  - src/py/vertebra/agent/runtime.py
  - src/py/vertebra/agent/plugin.py
tests:
  - src/py/tests/unit/agent/test_runtime.py
  - src/py/tests/unit/agent/test_plugin.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: agent-runtime
    resource: repo:src/py/vertebra/agent/runtime.py::AgentRuntime
    title: "AgentRuntime turn runner and provider references"
  - id: agent-plugin
    resource: repo:src/py/vertebra/agent/plugin.py::AgentPlugin
    title: "AgentPlugin native and host shutdown hooks"
tags:
  - agent
  - providers
  - lifecycle
completed_at: 2026-12-16T00:48:47Z
blocked_reason: null
---

# Task ch02:t09 — Close provider clients on shutdown and add TurnRequest generation controls (#543)

## Objective & Scope Boundary

Close managed model provider HTTP clients cleanly in `AgentRuntime.aclose()`[^agent-runtime] and `AgentPlugin`[^agent-plugin] shutdown hooks, and introduce `GenerationOptions` on `TurnRequest` propagated through `AgentContext` metadata without breaking existing `ModelProvider` / `BatchedModelProvider` signatures. Covers the runtime and plugin portion of GitHub issue `#543`.

## Bounded Read Manifest

- `src/py/vertebra/agent/runtime.py:195-295` (`TurnRequest`, `AgentRuntime.__init__`)
- `src/py/vertebra/agent/runtime.py:350-470` (`_run_turn`, provider invocation)
- `src/py/vertebra/agent/plugin.py:292-345` (`_mount_native_protocols`)
- `src/py/vertebra/agent/plugin.py:435-502` (`on_app_init` shutdown hooks)
- `src/py/tests/unit/agent/test_runtime.py::test_agent_runtime_tool_calling_and_budget`
- `src/py/tests/unit/agent/test_plugin.py::test_agent_plugin_dual_host_mounting`

## Contracts & Edge Cases

- In `runtime.py`:
  - Add `GENERATION_OPTIONS_CONTEXT_KEY: Final = "agent.generation_options"` and frozen `GenerationOptions(msgspec.Struct, frozen=True, kw_only=True)` with validated fields: `temperature: float | None = None` (`>= 0.0`, finite), `max_tokens: int | None = None` (`> 0`), `top_p: float | None = None` (`0.0 < top_p <= 1.0`), `top_k: int | None = None` (`> 0`), `stop_sequences: tuple[str, ...] | None = None` (non-empty strings). Export `GenerationOptions` in `__all__`.
  - Add `generation: GenerationOptions | None = None` to `TurnRequest`; when set, bind it onto a forked `AgentContext.metadata[GENERATION_OPTIONS_CONTEXT_KEY]` passed to `stream_chat` / `stream_chat_batches`.
  - Add `async def aclose(self) -> None` on `AgentRuntime`: deduplicate `self.model_provider` and `self.model_providers.values()` by `id()`, invoke `await provider.aclose()` (or sync `provider.close()`) using typed `@runtime_checkable` protocols without speculative `getattr` probing, and remain idempotent on repeated calls.
- In `plugin.py`:
  - Register `self.runtime.aclose` once per app shutdown hook list in `_mount_native_protocols` (native `Vertebra`), `on_app_init` (`AppConfig`), and host fallback (`on_shutdown`), using the same deduplication guard as `mcp_service.aclose`.

## Test Matrix

- Extend `src/py/tests/unit/agent/test_runtime.py`:
  - Verify `AgentRuntime.aclose()` closes `model_provider` and all `model_providers` values once each even if shared, and is idempotent.
  - Verify `TurnRequest(generation=GenerationOptions(temperature=0.2, max_tokens=128, top_p=0.9, stop_sequences=("END",)))` propagates `GENERATION_OPTIONS_CONTEXT_KEY` into the provider's `context.metadata`.
- Extend `src/py/tests/unit/agent/test_plugin.py` verifying native app shutdown invokes `runtime.aclose()` once.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/runtime.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_runtime.py src/py/tests/unit/agent/test_plugin.py && uv run --no-sync mypy src/py/vertebra/agent/runtime.py src/py/vertebra/agent/plugin.py src/py/tests/unit/agent/test_runtime.py src/py/tests/unit/agent/test_plugin.py && uv run --no-sync pytest src/py/tests/unit/agent/test_runtime.py src/py/tests/unit/agent/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- Provider `aclose()` executes cleanly on `AgentRuntime.aclose()` and `AgentPlugin` app shutdown, and `GenerationOptions` propagates on `TurnRequest`.
- `ruff`, `mypy`, `test_runtime.py`, and `test_plugin.py` pass with zero errors.
