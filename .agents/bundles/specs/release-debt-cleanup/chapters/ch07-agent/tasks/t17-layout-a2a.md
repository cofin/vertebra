---
type: Task
id: "ch07-agent:t17"
chapter_id: ch07-agent
title: "Reorder the A2A package layout"
description: "Put __all__ first, add it where missing, order public before private, and fold single-class helpers onto their classes across the A2A package."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch07-agent:t01"
  - "ch07-agent:t05"
  - "ch07-agent:t06"
  - "ch07-agent:t13"
read_set:
  - "src/py/vertebra/agent/a2a/sdk.py"
  - "src/py/vertebra/agent/a2a/routes.py"
  - "src/py/vertebra/agent/a2a/service.py"
  - "src/py/vertebra/agent/a2a/wire.py"
  - "src/py/vertebra/agent/a2a/models.py"
  - "src/py/vertebra/agent/a2a/tasks.py"
  - "src/py/vertebra/agent/a2a/grpc_routes.py"
  - "src/py/vertebra/agent/a2a/grpc.py"
files:
  - "src/py/vertebra/agent/a2a/sdk.py"
  - "src/py/vertebra/agent/a2a/routes.py"
  - "src/py/vertebra/agent/a2a/service.py"
  - "src/py/vertebra/agent/a2a/wire.py"
  - "src/py/vertebra/agent/a2a/models.py"
  - "src/py/vertebra/agent/a2a/tasks.py"
  - "src/py/vertebra/agent/a2a/grpc_routes.py"
  - "src/py/vertebra/agent/a2a/grpc.py"
tests:
  - "src/py/tests/unit/agent/test_a2a_lifecycle.py"
  - "src/py/tests/unit/agent/test_a2a_protocol.py"
  - "src/py/tests/unit/agent/test_a2a_http_bindings.py"
  - "src/py/tests/unit/agent/test_a2a_wire.py"
  - "src/py/tests/unit/agent/test_a2a_sdk.py"
  - "src/py/tests/unit/agent/test_a2a_grpc_binding.py"
  - "src/py/tests/unit/agent/test_a2a_task_store.py"
estimated_loc: 900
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
verification_evidence: "AST layout ok + ruff/mypy/pyright + 423 A2A tests"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T00:25:00Z"
commit: bd47f5ec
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
  - a2a
  - layout
---

# Reorder the A2A package layout

## Objective & Scope Boundary

Apply R5 to the A2A package (scout findings 21 and 22)[^scout-agent][^layout-pattern]. Pure moves and docstring fixes; no logic edits. Module moves out of `a2a/service.py` belong to `t20`.

## Bounded Read Manifest

- Every file in `files`
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`

## Contracts & Edge Cases

- Module order: docstring, imports, `TYPE_CHECKING`, `__all__`, public, private. Class order: slots, `__init__`, properties, public, private.
- Move `__all__` to the top in `a2a/wire.py` and `a2a/models.py`. Add `__all__` to `a2a/sdk.py` and `a2a/tasks.py` listing only names other modules or docs import, excluding the helpers `t05` renamed for `a2a/routes.py`.
- Public-before-private ordering in `a2a/sdk.py`, `a2a/routes.py`, `a2a/service.py`, `a2a/wire.py`, `a2a/grpc_routes.py`, `a2a/models.py`, `a2a/tasks.py`, and `a2a/grpc.py`.
- Exception: a private class used as a base class, decorator, default value, or module-level constant stays above its first use.
- Fold module helpers used by one class onto it: `_scoped_owner`, `_task_view`, `_status_update`, and `_ends_stream` onto `A2AService` as private static methods when only `A2AService` calls them; the five single-class helpers in `a2a/routes.py` onto `A2AHttpHandler`.
- In `A2AService`, group the 0.3 JSON-RPC `handle_*` methods in one block, apart from the typed 1.0 methods. Each docstring names the protocol version its route serves; confirm it from the `handle_payload` routing table.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Layout scan | Script below | `layout ok`. |
| Existing suites | Listed test files | Pass unchanged. |

## Verification

```bash
uv run --no-sync python - src/py/vertebra/agent/a2a/sdk.py src/py/vertebra/agent/a2a/routes.py src/py/vertebra/agent/a2a/service.py src/py/vertebra/agent/a2a/wire.py src/py/vertebra/agent/a2a/models.py src/py/vertebra/agent/a2a/tasks.py src/py/vertebra/agent/a2a/grpc_routes.py src/py/vertebra/agent/a2a/grpc.py <<'EOF'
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
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_wire.py src/py/tests/unit/agent/test_a2a_sdk.py src/py/tests/unit/agent/test_a2a_grpc_binding.py src/py/tests/unit/agent/test_a2a_task_store.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/agent/a2a
uv run --no-sync mypy src/py/vertebra/agent/a2a
```

## Acceptance Criteria

- The layout scan prints `layout ok`.
- No private top-level definition precedes a public one except the base-class and constant exceptions above.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification contract, and Owner Approval Register.
[^scout-agent]: `.agents/bundles/specs/release-debt-cleanup/research/scout-agent.md` — Scout audit: Agent and Embeddings.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
