---
type: Task
id: "ch02-framework:t15"
chapter_id: ch02-framework
title: "Split params.py into package params/"
description: "Move the cleaned params.py into a params/ package along markers, layer parameters, declaration, and request extraction seams, with every public name re-exported from params/__init__.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch02-framework:t07"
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
estimated_loc: 1400
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 86e200b6
last_reviewed_commit: null
verification_evidence: "params.py split into 5 modules all <=563 LOC, di/_core updated, 239 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 86e200b6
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

# Split `params.py` into package `params/`

## Objective & Scope Boundary

Class `equivalent`; pure move [^scout-framework] [^layout-pattern]. Runs after `t01` and `t07` (PA-04), so `params.py` already carries the optimized source-granularity extraction loops and native `Request` typing before splitting into package `params/`.

| New module | Contents |
| --- | --- |
| `params/_markers.py` | `_Location`, `_SkipValidation`, `KwargDefinition`, `ParameterKwarg` and subclasses, `BodyKwarg`, `Body`, `From*` and body aliases, `RawBody`, errors |
| `params/_layers.py` | `LayerParameters`, `coerce_layer_parameters`, `merge_parameter_kwargs`, `apply_layer_parameters` |
| `params/_declaration.py` | `ParamDeclaration`, `extract_param_declaration`, annotation helpers |
| `params/_request.py` | `RequestParams`, `compile_request_params`, native `Request` header, query, cookie, and body readers |

`params/__init__.py` re-exports the current `__all__`. Delete `params.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/params.py`
- `git grep -n 'from vertebra.framework.params import' -- src/py` (16 importers outside the package)

## Contracts & Edge Cases

- Importers of private names switch to the new submodule path: `build/codegen/_json_schema.py` reads `_Location` and `_SkipValidation` from `params._markers`, and `procedures.py` reads the shared content-type helper from `params._request` if imported as a private name. Server modules import only `__all__` names and keep `vertebra.framework.params`.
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
