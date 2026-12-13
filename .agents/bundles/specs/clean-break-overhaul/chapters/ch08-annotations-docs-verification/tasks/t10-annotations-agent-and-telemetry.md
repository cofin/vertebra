---
type: Task
id: "ch08:t10"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations across non-MCP vertebra/agent and telemetry"
description: "Remove from __future__ import annotations from non-MCP agent subpackages (a2a, acp, aistudio, bridges, core, live, providers, tools, ui), root agent modules, and src/py/vertebra/telemetry (#355) in Step 1 parallel with agent/mcp tasks."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/py/vertebra/agent/runtime.py:1-55"
  - "src/py/vertebra/telemetry/otel.py:1-50"
files:
  - src/py/vertebra/agent/a2a
  - src/py/vertebra/agent/acp
  - src/py/vertebra/agent/aistudio
  - src/py/vertebra/agent/bridges
  - src/py/vertebra/agent/core
  - src/py/vertebra/agent/live
  - src/py/vertebra/agent/providers
  - src/py/vertebra/agent/tools
  - src/py/vertebra/agent/ui
  - src/py/vertebra/agent/__init__.py
  - src/py/vertebra/agent/_lazy.py
  - src/py/vertebra/agent/agents.py
  - src/py/vertebra/agent/confirmation.py
  - src/py/vertebra/agent/controller.py
  - src/py/vertebra/agent/planning.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/runtime.py
  - src/py/vertebra/agent/services.py
  - src/py/vertebra/agent/sessions.py
  - src/py/vertebra/agent/stdio.py
  - src/py/vertebra/agent/telemetry.py
  - src/py/vertebra/agent/workflow.py
  - src/py/vertebra/agent/workflow_store.py
  - src/py/vertebra/telemetry
tests:
  - src/py/tests/unit/agent/test_plugin.py
  - src/py/tests/unit/telemetry/test_otel.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: agent-runtime
    resource: "repo:src/py/vertebra/agent/runtime.py"
    title: "Agent runtime module"
  - id: telemetry-otel
    resource: "repo:src/py/vertebra/telemetry/otel.py"
    title: "OpenTelemetry tracing and GenAI metrics module"
tags:
  - annotations
  - agent
  - telemetry
---

# ch08:t10 — Remove Future Annotations Across Non-MCP `vertebra/agent` and `telemetry`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every non-MCP `.py` module under `src/py/vertebra/agent/` (`a2a/` including `a2a/service/` from `ch06`, `acp/`, `aistudio/`, `bridges/`, `core/`, `live/`, `providers/`, `tools/`, `ui/`, and top-level `agent/*.py`) plus `src/py/vertebra/telemetry/` (`#355`)[^agent-runtime][^telemetry-otel].

Runs in Step 1 on completely separate paths from `src/py/vertebra/agent/mcp/` (`ch08:t08`, `ch08:t09`), eliminating the Step 3 serial bottleneck.

## Bounded Read Manifest

- `src/py/vertebra/agent/runtime.py:1-55` — future import and agent runtime annotations.
- `src/py/vertebra/telemetry/otel.py:1-50` — future import and trace/metric struct annotations.
- Discover every matching file via `rg -l "from __future__ import annotations" --glob '!src/py/vertebra/agent/mcp/**' src/py/vertebra/agent src/py/vertebra/telemetry`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` from all non-MCP modules in `agent/` and all modules in `telemetry/`.
- Keep optional `a2a`, `websockets`, `grpc`, and OpenTelemetry imports inside `if TYPE_CHECKING:` blocks, quoting only references to `TYPE_CHECKING`-only names and forward/self references.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | Non-MCP `src/py/vertebra/agent`, `src/py/vertebra/telemetry` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | Non-MCP `src/py/vertebra/agent`, `src/py/vertebra/telemetry` | All exit `0` |
| Unit suites | `test_plugin.py`, `test_otel.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" --glob '!src/py/vertebra/agent/mcp/**' src/py/vertebra/agent src/py/vertebra/telemetry && exit 1 || true
uv run --no-sync ruff check src/py/vertebra/agent/a2a src/py/vertebra/agent/acp src/py/vertebra/agent/aistudio src/py/vertebra/agent/bridges src/py/vertebra/agent/core src/py/vertebra/agent/live src/py/vertebra/agent/providers src/py/vertebra/agent/tools src/py/vertebra/agent/ui src/py/vertebra/agent/*.py src/py/vertebra/telemetry
uv run --no-sync mypy src/py/vertebra/agent/a2a src/py/vertebra/agent/acp src/py/vertebra/agent/aistudio src/py/vertebra/agent/bridges src/py/vertebra/agent/core src/py/vertebra/agent/live src/py/vertebra/agent/providers src/py/vertebra/agent/tools src/py/vertebra/agent/ui src/py/vertebra/agent/*.py src/py/vertebra/telemetry
uv run --no-sync pyright src/py/vertebra/agent/a2a src/py/vertebra/agent/acp src/py/vertebra/agent/aistudio src/py/vertebra/agent/bridges src/py/vertebra/agent/core src/py/vertebra/agent/live src/py/vertebra/agent/providers src/py/vertebra/agent/tools src/py/vertebra/agent/ui src/py/vertebra/agent/*.py src/py/vertebra/telemetry
uv run --no-sync pytest src/py/tests/unit/agent/test_plugin.py src/py/tests/unit/telemetry/test_otel.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain anywhere under non-MCP `src/py/vertebra/agent` and `src/py/vertebra/telemetry`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical agent/telemetry tests exit `0`.
