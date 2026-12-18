---
type: Task
id: "ch03:t04"
chapter_id: ch03-build-codegen-grpc-apex
title: "Issue #546 (part 1): Emit OpenAPI 3.1 numeric bounds, fix Zod regex/unions, and align CodegenConfig"
description: "Use JSON Schema 2020-12 numeric exclusiveMinimum/exclusiveMaximum in OpenAPIGenerator, fix Zod regex escaping and empty unions, and align CodegenConfig.enable_procedures."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/codegen/openapi.py:194-221"
  - "src/py/vertebra/build/codegen/zod.py:51-66"
  - "src/py/vertebra/build/codegen/valibot.py:82-97"
  - "src/py/vertebra/build/codegen/plugin.py:43-120"
  - "src/py/tests/unit/build/codegen/test_codegen_suite.py:165-190"
  - "src/py/tests/unit/build/codegen/test_codegen_zod.py:100-115"
files:
  - src/py/vertebra/build/codegen/openapi.py
  - src/py/vertebra/build/codegen/zod.py
  - src/py/vertebra/build/codegen/plugin.py
tests:
  - src/py/tests/unit/build/codegen/test_codegen_suite.py
  - src/py/tests/unit/build/codegen/test_codegen_zod.py
estimated_loc: 90
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: codegen-openapi
    resource: repo:src/py/vertebra/build/codegen/openapi.py::OpenAPIGenerator._apply_constraints
    title: "OpenAPI 3.1.0 constraint emitter"
  - id: codegen-zod
    resource: repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator._apply_constraints
    title: "Zod 4 constraint and union emitter"
  - id: codegen-plugin
    resource: repo:src/py/vertebra/build/codegen/plugin.py::CodegenConfig
    title: "CodegenConfig defaults and from_targets"
tags:
  - codegen
  - openapi
  - zod
completed_at: 2026-12-16T00:59:34Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the OpenAPI, Zod, and `CodegenConfig` defects in GitHub issue `#546` across `openapi.py`, `zod.py`, and `plugin.py`. Leave `procedures.py` and `protobuf.py` to `ch03:t05`.

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/openapi.py:194-221` — `_apply_constraints` Draft-04 exclusive bounds emission.
- `src/py/vertebra/build/codegen/zod.py:51-66` — `_render_union` and `_apply_constraints`.
- `src/py/vertebra/build/codegen/valibot.py:82-97` — reference regex escape preservation pattern.
- `src/py/vertebra/build/codegen/plugin.py:43-120` — `CodegenConfig.enable_procedures` vs `from_targets`.
- `src/py/tests/unit/build/codegen/test_codegen_suite.py:165-190` — OpenAPI 3.1.0 generator test.
- `src/py/tests/unit/build/codegen/test_codegen_zod.py:100-115` — Zod 4 format/enum tests.

## Contracts & Edge Cases

- `OpenAPIGenerator._apply_constraints`:
  - `key == "gt"` sets `result["exclusiveMinimum"] = value` (without setting `"minimum"` or boolean `True`).
  - `key == "lt"` sets `result["exclusiveMaximum"] = value` (without setting `"maximum"` or boolean `True`).
  - `key == "ge"` and `key == "le"` continue setting `"minimum"` and `"maximum"`.
- `ZodGenerator._apply_constraints`:
  - Escape regex literals using `re.sub(r"\\.|/", lambda m: r"\/" if m.group(0) == "/" else m.group(0), str(value))` so `\d+` stays `/\d+/` while `/` becomes `\/`.
- `ZodGenerator._render_union`:
  - Guard `if values and len(values) == len(node.variants) and all(isinstance(value, str) for value in values):` so an empty `UnionType(())` falls back to `super()._render_union(node)` (`z.never()` / `z.unknown()`) rather than `z.enum([])`.
- `CodegenConfig.enable_procedures`:
  - Default `enable_procedures: bool = False` on `CodegenConfig` to match `CodegenConfig.from_targets` and all other opt-in targets.

## Test Matrix

- In `test_codegen_suite.py`, assert `gt=0` and `lt=100` produce numeric `"exclusiveMinimum": 0` and `"exclusiveMaximum": 100` without `"minimum"`/`"maximum"` boolean pairs, and assert `CodegenConfig().enable_procedures is False` matching `CodegenConfig.from_targets(["zod"]).enable_procedures`.
- In `test_codegen_zod.py`, parametrize regex patterns (such as `r"^\d+/[a-z]+$"`) verifying single-backslash output (`/\^\d+\/[a-z]+$/` without double-escaping `\\d`), plus an empty `UnionType(())` verifying `z.enum([])` is never emitted.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/codegen/openapi.py src/py/vertebra/build/codegen/zod.py src/py/vertebra/build/codegen/plugin.py src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/build/codegen/test_codegen_zod.py && uv run --no-sync mypy src/py/vertebra/build/codegen/openapi.py src/py/vertebra/build/codegen/zod.py src/py/vertebra/build/codegen/plugin.py src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/build/codegen/test_codegen_zod.py && uv run --no-sync pytest src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/build/codegen/test_codegen_zod.py -q --tb=short
```

## Acceptance Criteria

- [ ] `OpenAPIGenerator` emits numeric `exclusiveMinimum` and `exclusiveMaximum` under OpenAPI 3.1.0.
- [ ] `ZodGenerator` preserves `\d`-style regex escapes, escapes `/`, and never emits `z.enum([])`.
- [ ] `CodegenConfig.enable_procedures` defaults to `False` everywhere.
