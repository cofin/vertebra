---
type: Task
id: "t22"
chapter_id: ch05-codegen
title: "Register procedures only on the chosen application"
description: "Register procedures only on the chosen application."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t01", "t17"]
read_set: ["src/py/vertebra/build/codegen/procedures.py::ProcedureInfo","src/py/vertebra/build/codegen/procedures.py:219-278","src/py/vertebra/build/codegen/plugin.py:146-175","src/py/vertebra/agent/mcp/registry/core.py:201-225","src/py/vertebra/agent/core/schema.py:674-697","src/py/vertebra/extensions/grpc/registry.py:46-78"]
files: ["src/py/vertebra/build/codegen/procedures.py","src/py/vertebra/build/codegen/plugin.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_procedure_binding.py"
estimated_loc: 245
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2a2990d2
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/procedures.py::ProcedureInfo"
    title: "ProcedureInfo"
tags: [codegen, compatibility]
---
# Register procedures only on the chosen application

## Objective & Scope Boundary

Register procedures only on the chosen application. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/procedures.py::ProcedureInfo`
- `src/py/vertebra/build/codegen/procedures.py:219-278`
- `src/py/vertebra/build/codegen/plugin.py:146-175`
- `src/py/vertebra/agent/mcp/registry/core.py:201-225`
- `src/py/vertebra/agent/core/schema.py:674-697`
- `src/py/vertebra/extensions/grpc/registry.py:46-78`

## Contracts & Edge Cases

Add CodegenPlugin constructor keywords `procedures: tuple[Callable[..., Any], ...] = ()`, `mcp_registry: ToolRegistry | None = None` and `grpc_registry: GrpcServiceRegistry | None = None`. At app initialization project only supplied decorated callables into supplied app-owned destinations when the matching flag is true. Never enumerate global registrations for exposure. Prevalidate duplicate names, destinations and signatures before registration. Use Tool with name, description and annotations for MCP. Use grpc_method with configured package, service and registered name for gRPC. Require one typed struct request and typed unary or server stream response. Adapt sync unary calls off-loop. Reject unsupported signatures with ValueError. Stub emission never registers procedures.

Handle `inspect.isasyncgenfunction(fn)` and extend `CodegenPlugin.__slots__` (`plugin.py:149`).

## Test Matrix

Enumerate and invoke allowed methods and tools on two independently configured apps. Toggle transports and generation separately. Verify duplicate names fail before either registry changes.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_suite.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/procedures.py src/py/vertebra/build/codegen/plugin.py src/py/tests/unit/build/codegen/test_codegen_suite.py
```

## Acceptance Criteria

- [ ] Enumerate and invoke allowed methods and tools on two independently configured apps.
- [ ] All listed cases pass through the public interface. Report skipped dependencies separately.
