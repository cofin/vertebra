---
type: Task
id: "ch02-framework:t15"
chapter_id: ch02-framework
title: "Split params.py into package params/"
description: "Move params.py into a params/ package along markers, layer parameters, declaration, and request extraction seams, with every public name re-exported from params/__init__.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch02-framework:t01"
read_set:
  - "src/py/vertebra/framework/params.py"
  - "src/py/vertebra/framework/__init__.py"
  - "src/py/vertebra/build/codegen/_json_schema.py"
files:
  - src/py/vertebra/framework/params.py
  - src/py/vertebra/framework/params/__init__.py
  - src/py/vertebra/framework/params/_markers.py
  - src/py/vertebra/framework/params/_layers.py
  - src/py/vertebra/framework/params/_declaration.py
  - src/py/vertebra/framework/params/_request.py
  - src/py/vertebra/build/codegen/_json_schema.py
tests:
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_router_di.py
  - src/py/tests/unit/framework/test_typing.py
estimated_loc: 1500
plan_revision: 1
plan_commit: 83450587
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - framework
  - params
  - split
---

# Split params.py into package params/

## Objective & Scope Boundary

Class `equivalent`; pure move [^scout-framework]. It runs on current code after `t01`. The duck-typed request probes that PA-04 later removes (`getattr(request, ...)`, the `query_params` fallback, the `request.cookies` merge, the `request.read()` branch) move into `params/_request.py` unchanged; blocked task `t07` removes them there.

| New module | Contents |
| --- | --- |
| `params/_markers.py` | `_Location`, `_SkipValidation`, `KwargDefinition`, `ParameterKwarg` and subclasses, `BodyKwarg`, `Body`, `From*` and body aliases, `RawBody`, errors |
| `params/_layers.py` | `LayerParameters`, `coerce_layer_parameters`, `merge_parameter_kwargs`, `apply_layer_parameters` |
| `params/_declaration.py` | `ParamDeclaration`, `extract_param_declaration`, annotation helpers |
| `params/_request.py` | `RequestParams`, `compile_request_params`, header, query, cookie, and body readers |

`params/__init__.py` re-exports the current `__all__`. Delete `params.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/params.py`
- `git grep -n 'from vertebra.framework.params import' -- src/py` (16 importers outside the package)

## Contracts & Edge Cases

- Importers of private names switch to the new submodule path. Today that is `build/codegen/_json_schema.py`, which imports `_Location` and `_SkipValidation` and now reads them from `params/_markers.py`. The server modules import only `__all__` names and keep `vertebra.framework.params`.
- Lazy map entries in `src/py/vertebra/framework/__init__.py` keep resolving.

## Test Matrix

| Case | Test |
| --- | --- |
| Every `__all__` name imports from `vertebra.framework.params` | `test_typing.py` |
| Extraction behavior unchanged | `test_params.py`, `test_router_di.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/framework/test_typing.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- `src/py/vertebra/framework/params.py` no longer exists; `vertebra.framework.params.__all__` is unchanged.
- No module in `params/` exceeds 600 lines.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
