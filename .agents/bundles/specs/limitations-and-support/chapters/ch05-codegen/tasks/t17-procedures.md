---
type: Task
id: "t17"
chapter_id: ch05-codegen
title: "Version callable contracts and emit usable clients"
description: "Version callable contracts and emit usable clients."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: ["t04", "t06"]
read_set: ["src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry","src/py/vertebra/build/codegen/procedures.py:88-175","src/py/vertebra/build/codegen/procedures.py:231-259","src/py/vertebra/build/codegen/procedures.py:287-330"]
files: ["src/py/vertebra/build/codegen/procedures.py"]
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_procedures.py"
estimated_loc: 200
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2a2990d2
sources:
  - id: seam
    resource: "repo:src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry"
    title: "ProcedureRegistry"
tags: [codegen, compatibility]
---
# Version callable contracts and emit usable clients

## Objective & Scope Boundary

Version callable contracts and emit usable clients. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry`
- `src/py/vertebra/build/codegen/procedures.py:88-175`
- `src/py/vertebra/build/codegen/procedures.py:231-259`
- `src/py/vertebra/build/codegen/procedures.py:287-330`

## Contracts & Edge Cases

Keep sixteen SHA-256 hex characters over sorted canonical JSON including name, ordered wire parameters, location, constraints, defaults, optionality, recursive return graph, async and stream kind, mcp_enabled, description, hints and grpc_enabled. Sort unordered collections. Emit ProcedureRpcClient and `createProcedureClient(call: (name: string, args: Record<string, unknown>) => Promise<unknown> | AsyncIterable<unknown>): ProcedureRpcClient`. Delegate by registered name, quote keys, omit undefined and preserve streaming. Do not register endpoints.

Detect async generators with `inspect.isasyncgenfunction(fn)` (`procedures.py:251`).

## Test Matrix

Vary each signature or flag and assert digest changes. Reorder registrations and hints without changing the digest. Compile and invoke unary and streaming clients.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/build/codegen/test_codegen_suite.py
uv run --no-sync ruff check src/py/vertebra/build/codegen/procedures.py src/py/tests/unit/build/codegen/test_codegen_suite.py
```

## Acceptance Criteria

- [x] Vary each signature or flag and assert digest changes.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
