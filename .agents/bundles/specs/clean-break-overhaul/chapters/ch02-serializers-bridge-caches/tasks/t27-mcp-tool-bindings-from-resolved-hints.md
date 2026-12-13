---
type: Task
id: "ch02:t27"
chapter_id: ch02-serializers-bridge-caches
title: "Resolve MCP tool dependency bindings from the hints the Tool resolved at construction"
description: "Let inspect_callable_bindings and DIRegistry.resolve_callable_bindings accept resolved hints, expose the Tool signature and hints, and pass them from ToolHandlers._invoke_tool_with_di, so a tool whose dependency type is local to the defining function resolves at call time at any stack depth."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t06"
read_set:
  - "src/py/vertebra/framework/di/_core.py:735-750"
  - "src/py/vertebra/framework/di/_core.py:1099-1135"
  - "src/py/vertebra/framework/di/_registry.py:467-474"
  - "src/py/vertebra/agent/core/schema.py:364-409"
  - "src/py/vertebra/agent/core/schema.py:676-684"
  - "src/py/vertebra/agent/mcp/_core/tools.py:590-612"
  - "src/py/tests/unit/agent/mcp/core/test_tools.py:1277-1345"
files:
  - src/py/vertebra/framework/di/_core.py
  - src/py/vertebra/framework/di/_registry.py
  - src/py/vertebra/agent/core/schema.py
  - src/py/vertebra/agent/mcp/_core/tools.py
tests:
  - src/py/tests/unit/framework/test_di_provider.py
  - src/py/tests/unit/agent/mcp/core/test_tools.py
estimated_loc: 90
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: eb524a03
sources:
  - id: di-core
    resource: "repo:src/py/vertebra/framework/di/_core.py::inspect_callable_bindings"
    title: "Dependency binding inspection"
  - id: tool-schema
    resource: "repo:src/py/vertebra/agent/core/schema.py::Tool"
    title: "Tool wrapper with resolved signature and hints"
  - id: mcp-tools
    resource: "repo:src/py/vertebra/agent/mcp/_core/tools.py::ToolHandlers"
    title: "MCP tool call handlers"
tags:
  - di
  - mcp
  - python
---

## Objective & Scope Boundary

`ToolHandlers._invoke_tool_with_di` calls `mcp_registry.resolve_callable_bindings(target_tool.fn)` on every tool call[^mcp-tools]. That re-resolves the tool's annotations through `_safe_get_type_hints`, which finds a type local to the defining function only by walking 12 caller frames[^di-core]. The JSON-RPC dispatcher in `src/py/vertebra/agent/core/jsonrpc.py` adds one frame to the call path, which puts the defining frame out of range: `test_closure_local_di_type_dependency_stripped_from_schema_and_resolved` fails with `Missing required dependency: svc`.

`Tool.__init__` already resolves the signature and hints once, next to the defining frame[^tool-schema]. This task passes those to the binding inspection so a tool call does not depend on stack depth and does not re-resolve annotations per call.

Out of scope: the frame walks in `_safe_get_type_hints` and `SchemaBuilder.resolve_callable_hints`.

## Bounded Read Manifest

Read the ranges in `read_set`.

## Contracts & Edge Cases

1. **`inspect_callable_bindings(fn, *, di_plugins=(), signature=None, hints=None)`**: add `hints: Mapping[str, Any] | None = None`. When `signature` is given and `hints` is given, return `_bindings_from_signature(signature, hints, skip_receiver=False)` without calling `_safe_get_type_hints`. When `hints` is `None`, behavior is unchanged.
2. **`DIRegistry.resolve_callable_bindings(fn, *, signature=None, hints=None)`**: forward `hints`.
3. **`Tool`**: add read-only properties `signature -> inspect.Signature` and `resolved_hints -> Mapping[str, Any]` returning `self._signature` and `self._all_hints`.
4. **`ToolHandlers._invoke_tool_with_di`**: call `mcp_registry.resolve_callable_bindings(target_tool.fn, signature=target_tool.signature, hints=target_tool.resolved_hints)`.
5. Write zero inline `#` comments.

## Test Matrix

- `src/py/tests/unit/framework/test_di_provider.py`: `inspect_callable_bindings` with a function whose parameter annotation is a string naming a type no namespace holds returns a binding with that type as `dependency_key` when `signature` and `hints` are passed, and `signature` without `hints` keeps today's result.
- `src/py/tests/unit/agent/mcp/core/test_tools.py::test_closure_local_di_type_dependency_stripped_from_schema_and_resolved` passes unchanged.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/di/_core.py src/py/vertebra/framework/di/_registry.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/mcp/_core/tools.py src/py/tests/unit/framework/test_di_provider.py
uv run --no-sync mypy src/py/vertebra/framework/di/_core.py src/py/vertebra/framework/di/_registry.py src/py/vertebra/agent/core/schema.py src/py/vertebra/agent/mcp/_core/tools.py
uv run --no-sync pytest src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/agent/mcp/ -q --tb=short
```

## Acceptance Criteria

- A tool call resolves dependency bindings from `Tool.signature` and `Tool.resolved_hints`.
- All commands above exit `0`.
