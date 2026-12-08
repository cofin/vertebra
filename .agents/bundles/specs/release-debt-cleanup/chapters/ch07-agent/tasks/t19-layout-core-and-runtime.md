---
type: Task
id: "ch07-agent:t19"
chapter_id: ch07-agent
title: "Reorder core, runtime, provider, and session layout"
description: "Put __all__ first and order public before private in agent core, sessions, bridges, providers, runtime, telemetry, planning, controller, and the Google embedder."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t02"
  - "ch07-agent:t06"
  - "ch07-agent:t07"
  - "ch07-agent:t08"
  - "ch07-agent:t11"
  - "ch07-agent:t13"
  - "ch07-agent:t14"
read_set:
  - "src/py/vertebra/agent/core/sse.py"
  - "src/py/vertebra/agent/core/sse_hub.py"
  - "src/py/vertebra/agent/core/context.py"
  - "src/py/vertebra/agent/core/cursor.py"
  - "src/py/vertebra/agent/core/jsonrpc.py"
  - "src/py/vertebra/agent/core/schema.py"
  - "src/py/vertebra/agent/sessions.py"
  - "src/py/vertebra/agent/bridges/mcp.py"
  - "src/py/vertebra/agent/providers/chat.py"
  - "src/py/vertebra/agent/providers/_http.py"
  - "src/py/vertebra/agent/providers/bedrock.py"
  - "src/py/vertebra/agent/providers/anthropic.py"
  - "src/py/vertebra/agent/runtime.py"
  - "src/py/vertebra/agent/telemetry.py"
  - "src/py/vertebra/agent/planning.py"
  - "src/py/vertebra/agent/controller.py"
  - "src/py/vertebra/embeddings/_google.py"
files:
  - "src/py/vertebra/agent/core/sse.py"
  - "src/py/vertebra/agent/core/sse_hub.py"
  - "src/py/vertebra/agent/core/context.py"
  - "src/py/vertebra/agent/core/cursor.py"
  - "src/py/vertebra/agent/core/jsonrpc.py"
  - "src/py/vertebra/agent/core/schema.py"
  - "src/py/vertebra/agent/sessions.py"
  - "src/py/vertebra/agent/bridges/mcp.py"
  - "src/py/vertebra/agent/providers/chat.py"
  - "src/py/vertebra/agent/providers/_http.py"
  - "src/py/vertebra/agent/providers/bedrock.py"
  - "src/py/vertebra/agent/providers/anthropic.py"
  - "src/py/vertebra/agent/runtime.py"
  - "src/py/vertebra/agent/telemetry.py"
  - "src/py/vertebra/agent/planning.py"
  - "src/py/vertebra/agent/controller.py"
  - "src/py/vertebra/embeddings/_google.py"
tests:
  - "src/py/tests/unit/agent/test_core_and_observability.py"
  - "src/py/tests/unit/agent/test_runtime_and_workflows.py"
  - "src/py/tests/unit/agent/test_provider_chat.py"
  - "src/py/tests/unit/agent/test_provider_bedrock.py"
  - "src/py/tests/unit/agent/test_agent_telemetry.py"
  - "src/py/tests/unit/agent/test_workflow_planning.py"
  - "src/py/tests/unit/agent/test_a2a_bridge_wire.py"
  - "src/py/tests/unit/embeddings/test_google_embedders.py"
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
verification_evidence: "AST layout ok + ruff/mypy/pyright + 655 core/runtime/embeddings tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 763494f3
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification contract, and Owner Approval Register"
  - id: scout-agent
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-agent.md
    title: "Scout audit: Agent and Embeddings"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - agent
  - embeddings
  - layout
---

# Reorder core, runtime, provider, and session layout

## Objective & Scope Boundary

Apply R5 to the remaining agent modules and the Google embedder (scout finding 21)[^scout-agent][^layout-pattern]. Pure moves; no logic edits.

## Bounded Read Manifest

- Every file in `files`
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`

## Contracts & Edge Cases

- Module and class order as in R5[^root-spec].
- Move `__all__` to the top in `core/sse.py`, `core/sse_hub.py`, `core/context.py`, `core/cursor.py`, `core/jsonrpc.py`, and `sessions.py`.
- Public-before-private ordering in `core/sse.py`, `core/sse_hub.py`, `bridges/mcp.py`, `providers/chat.py`, `core/schema.py`, `runtime.py`, `providers/_http.py`, `src/py/vertebra/embeddings/_google.py`, `telemetry.py`, `providers/bedrock.py`, `providers/anthropic.py`, `planning.py`, `core/context.py`, and `controller.py`.
- Exception: a private class used as a base class, decorator, default value, or module-level constant stays above its first use. In `core/sse.py`, `_MarkedFrame`, `_StoredFrame`, and `_FollowReader` stay above the public classes that use them.
- `src/py/vertebra/embeddings/_google.py` reordering leaves the `t22` scope (`_initialized` guards) byte-identical apart from position.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Layout scan | Script below | `layout ok`. |
| Existing suites | Listed test files | Pass unchanged. |

## Verification

```bash
uv run --no-sync python - src/py/vertebra/agent/core/sse.py src/py/vertebra/agent/core/sse_hub.py src/py/vertebra/agent/core/context.py src/py/vertebra/agent/core/cursor.py src/py/vertebra/agent/core/jsonrpc.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/sessions.py src/py/vertebra/agent/bridges/mcp.py src/py/vertebra/agent/providers/chat.py src/py/vertebra/agent/providers/_http.py src/py/vertebra/agent/providers/bedrock.py src/py/vertebra/agent/providers/anthropic.py src/py/vertebra/agent/runtime.py src/py/vertebra/agent/telemetry.py src/py/vertebra/agent/planning.py src/py/vertebra/agent/controller.py src/py/vertebra/embeddings/_google.py <<'EOF'
import ast, sys
bad = []
for f in sys.argv[1:]:
    body = ast.parse(open(f).read()).body
    defs = [i for i, n in enumerate(body) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))]
    alls = [i for i, n in enumerate(body) if isinstance(n, (ast.Assign, ast.AnnAssign)) and getattr(n.targets[0] if isinstance(n, ast.Assign) else n.target, "id", None) == "__all__"]
    if defs and not alls:
        bad.append(f"{f}: missing __all__")
    elif defs and alls[0] > defs[0]:
        bad.append(f"{f}: __all__ after first definition")
print("\n".join(bad) or "layout ok")
sys.exit(1 if bad else 0)
EOF
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/agent/test_provider_chat.py src/py/tests/unit/agent/test_provider_bedrock.py src/py/tests/unit/agent/test_agent_telemetry.py src/py/tests/unit/agent/test_workflow_planning.py src/py/tests/unit/agent/test_a2a_bridge_wire.py src/py/tests/unit/embeddings/test_google_embedders.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/core/sse.py src/py/vertebra/agent/core/sse_hub.py src/py/vertebra/agent/core/context.py src/py/vertebra/agent/core/cursor.py src/py/vertebra/agent/core/jsonrpc.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/sessions.py src/py/vertebra/agent/bridges/mcp.py src/py/vertebra/agent/providers/chat.py src/py/vertebra/agent/providers/_http.py src/py/vertebra/agent/providers/bedrock.py src/py/vertebra/agent/providers/anthropic.py src/py/vertebra/agent/runtime.py src/py/vertebra/agent/telemetry.py src/py/vertebra/agent/planning.py src/py/vertebra/agent/controller.py src/py/vertebra/embeddings/_google.py
uv run --no-sync mypy src/py/vertebra/agent/core/sse.py src/py/vertebra/agent/core/sse_hub.py src/py/vertebra/agent/core/context.py src/py/vertebra/agent/core/cursor.py src/py/vertebra/agent/core/jsonrpc.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/sessions.py src/py/vertebra/agent/bridges/mcp.py src/py/vertebra/agent/providers/chat.py src/py/vertebra/agent/providers/_http.py src/py/vertebra/agent/providers/bedrock.py src/py/vertebra/agent/providers/anthropic.py src/py/vertebra/agent/runtime.py src/py/vertebra/agent/telemetry.py src/py/vertebra/agent/planning.py src/py/vertebra/agent/controller.py src/py/vertebra/embeddings/_google.py
```

## Acceptance Criteria

- The layout scan prints `layout ok`.
- No private top-level definition precedes a public one except the exceptions above.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
