---
type: Task
id: "ch07-agent:t18"
chapter_id: ch07-agent
title: "Reorder the MCP package layout"
description: "Put __all__ first, add it where missing, order public before private, and fold single-class helpers onto their classes across the MCP package."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t04"
  - "ch07-agent:t16"
read_set:
  - "src/py/vertebra/agent/mcp/service.py"
  - "src/py/vertebra/agent/mcp/_core/http.py"
  - "src/py/vertebra/agent/mcp/_core/streams.py"
  - "src/py/vertebra/agent/mcp/_core/subscriptions.py"
  - "src/py/vertebra/agent/mcp/_core/lifecycle.py"
  - "src/py/vertebra/agent/mcp/_core/tools.py"
  - "src/py/vertebra/agent/mcp/_core/resources.py"
  - "src/py/vertebra/agent/mcp/_core/skills.py"
  - "src/py/vertebra/agent/mcp/_core/tasks.py"
  - "src/py/vertebra/agent/mcp/skills.py"
  - "src/py/vertebra/agent/mcp/tasks.py"
  - "src/py/vertebra/agent/mcp/events.py"
  - "src/py/vertebra/agent/mcp/protocol.py"
  - "src/py/vertebra/agent/mcp/skills_binding.py"
  - "src/py/vertebra/agent/mcp/mrtr.py"
  - "src/py/vertebra/agent/mcp/auth.py"
  - "src/py/vertebra/agent/mcp/client.py"
  - "src/py/vertebra/agent/mcp/task_binding.py"
  - "src/py/vertebra/agent/mcp/routes.py"
  - "src/py/vertebra/agent/mcp/experimental/files.py"
  - "src/py/vertebra/agent/mcp/experimental/interceptors.py"
  - "src/py/vertebra/agent/mcp/experimental/resource_operations.py"
  - "src/py/vertebra/agent/mcp/experimental/tool_annotations.py"
  - "src/py/vertebra/agent/mcp/experimental/variants.py"
files:
  - "src/py/vertebra/agent/mcp/service.py"
  - "src/py/vertebra/agent/mcp/_core/http.py"
  - "src/py/vertebra/agent/mcp/_core/streams.py"
  - "src/py/vertebra/agent/mcp/_core/subscriptions.py"
  - "src/py/vertebra/agent/mcp/_core/lifecycle.py"
  - "src/py/vertebra/agent/mcp/_core/tools.py"
  - "src/py/vertebra/agent/mcp/_core/resources.py"
  - "src/py/vertebra/agent/mcp/_core/skills.py"
  - "src/py/vertebra/agent/mcp/_core/tasks.py"
  - "src/py/vertebra/agent/mcp/skills.py"
  - "src/py/vertebra/agent/mcp/tasks.py"
  - "src/py/vertebra/agent/mcp/events.py"
  - "src/py/vertebra/agent/mcp/protocol.py"
  - "src/py/vertebra/agent/mcp/skills_binding.py"
  - "src/py/vertebra/agent/mcp/mrtr.py"
  - "src/py/vertebra/agent/mcp/auth.py"
  - "src/py/vertebra/agent/mcp/client.py"
  - "src/py/vertebra/agent/mcp/task_binding.py"
  - "src/py/vertebra/agent/mcp/routes.py"
  - "src/py/vertebra/agent/mcp/experimental/files.py"
  - "src/py/vertebra/agent/mcp/experimental/interceptors.py"
  - "src/py/vertebra/agent/mcp/experimental/resource_operations.py"
  - "src/py/vertebra/agent/mcp/experimental/tool_annotations.py"
  - "src/py/vertebra/agent/mcp/experimental/variants.py"
tests:
  - "src/py/tests/unit/agent/test_mcp_core_and_plugin.py"
  - "src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py"
  - "src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py"
  - "src/py/tests/unit/agent/test_mcp_skills_wire.py"
  - "src/py/tests/unit/agent/test_mcp_tasks_wire.py"
  - "src/py/tests/unit/agent/test_mcp_mrtr.py"
  - "src/py/tests/unit/agent/test_mcp_auth_extensions.py"
  - "src/py/tests/unit/agent/test_mcp_experimental_bindings.py"
  - "src/py/tests/unit/agent/test_mcp_event_binding.py"
estimated_loc: 800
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
verification_evidence: "AST layout ok + ruff/mypy/pyright + 445 MCP tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: 56de695b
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
  - mcp
  - layout
---

# Reorder the MCP package layout

## Objective & Scope Boundary

Apply R5 to the MCP package after the `t16` split (scout findings 21 and 22)[^scout-agent][^layout-pattern]. Pure moves; no logic edits. `mcp/bridge.py` is handled by `t10`.

## Bounded Read Manifest

- Every file in `files`
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`

## Contracts & Edge Cases

- Module and class order as in R5[^root-spec].
- Move `__all__` to the top in `mcp/service.py` (above the helpers that precede it today), `mcp/skills.py`, `mcp/tasks.py`, `mcp/events.py`, and the five `mcp/experimental/*.py` modules.
- Add `__all__` to `mcp/protocol.py` and `mcp/skills_binding.py`, listing only names other modules or docs import.
- Public-before-private ordering in `mcp/mrtr.py`, `mcp/auth.py`, `mcp/skills.py`, `mcp/client.py`, `mcp/task_binding.py`, `mcp/skills_binding.py`, `mcp/service.py`, `mcp/protocol.py`, `mcp/routes.py`, and `mcp/tasks.py`.
- Fold the five single-class helpers in `mcp/skills_binding.py` onto `SkillsBinding`.
- Exception: a private class used as a base class, decorator, default value, or module-level constant stays above its first use.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Layout scan | Script below | `layout ok`. |
| Existing suites | Listed test files | Pass unchanged. |

## Verification

```bash
uv run --no-sync python - src/py/vertebra/agent/mcp/service.py src/py/vertebra/agent/mcp/_core/http.py src/py/vertebra/agent/mcp/_core/streams.py src/py/vertebra/agent/mcp/_core/subscriptions.py src/py/vertebra/agent/mcp/_core/lifecycle.py src/py/vertebra/agent/mcp/_core/tools.py src/py/vertebra/agent/mcp/_core/resources.py src/py/vertebra/agent/mcp/_core/skills.py src/py/vertebra/agent/mcp/_core/tasks.py src/py/vertebra/agent/mcp/skills.py src/py/vertebra/agent/mcp/tasks.py src/py/vertebra/agent/mcp/events.py src/py/vertebra/agent/mcp/protocol.py src/py/vertebra/agent/mcp/skills_binding.py src/py/vertebra/agent/mcp/mrtr.py src/py/vertebra/agent/mcp/auth.py src/py/vertebra/agent/mcp/client.py src/py/vertebra/agent/mcp/task_binding.py src/py/vertebra/agent/mcp/routes.py src/py/vertebra/agent/mcp/experimental/files.py src/py/vertebra/agent/mcp/experimental/interceptors.py src/py/vertebra/agent/mcp/experimental/resource_operations.py src/py/vertebra/agent/mcp/experimental/tool_annotations.py src/py/vertebra/agent/mcp/experimental/variants.py <<'EOF'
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
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_mcp_skills_wire.py src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_mrtr.py src/py/tests/unit/agent/test_mcp_auth_extensions.py src/py/tests/unit/agent/test_mcp_experimental_bindings.py src/py/tests/unit/agent/test_mcp_event_binding.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/mcp
uv run --no-sync mypy src/py/vertebra/agent/mcp
```

## Acceptance Criteria

- The layout scan prints `layout ok`.
- `SkillsBinding` helpers live on the class.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
