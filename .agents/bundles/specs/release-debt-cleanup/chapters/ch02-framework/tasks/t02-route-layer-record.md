---
type: Task
id: "ch02-framework:t02"
chapter_id: ch02-framework
title: "Replace dunder readback with a typed route-layer record"
description: "Store route-own guards, exception handlers, opt, parameters, and type encoders in one typed record per handler instead of five dunder attributes read back with getattr and isinstance."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/_app.py::Vertebra.add_route"
  - "src/py/vertebra/framework/_app.py::Vertebra._refresh_bound_route_metadata"
  - "src/py/vertebra/framework/_router.py::normalize_prefix"
files:
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/_router.py
tests:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_router_di.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 8db602d5
last_reviewed_commit: null
verification_evidence: "typed _RouteLayers record, 125 tests passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 8db602d5
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - routing
  - app
---

# Replace dunder readback with a typed route-layer record

## Objective & Scope Boundary

Class `equivalent`. Three small cuts in `src/py/vertebra/framework/_app.py` and `src/py/vertebra/framework/_router.py` [^scout-framework].

1. `Vertebra.add_route` sets `__vertebra_route_exception_handlers__`, `__vertebra_route_guards__`, `__vertebra_route_opt__`, `__vertebra_route_parameters__`, and `__vertebra_route_type_encoders__` on the wrapped handler. Only `Vertebra._refresh_bound_route_metadata` reads them, each through `getattr` plus `isinstance` plus a fallback. Replace the five attributes with one private frozen `msgspec.Struct` (for example `_RouteLayers`) kept in a dict on the app keyed by `handler_id`. `_refresh_bound_route_metadata` reads typed fields with no checks.
2. Delete the alias `_normalize_prefix = normalize_prefix` in `_router.py`. Call `normalize_prefix` at every former alias site in `_router.py` and `_app.py`.
3. Replace both `getattr(openapi_mod, "OpenAPIPlugin", None)` reads in `Vertebra.__init__` with `openapi_mod.OpenAPIPlugin`, since the module is our own.

## Bounded Read Manifest

- `src/py/vertebra/framework/_app.py::Vertebra.add_route`
- `src/py/vertebra/framework/_app.py::Vertebra._refresh_bound_route_metadata`
- `src/py/vertebra/framework/_app.py::Vertebra.__init__`
- `src/py/vertebra/framework/_router.py::normalize_prefix`
- `git grep -n '__vertebra_route_' -- src/py/vertebra` to confirm no reader outside `_app.py`

## Contracts & Edge Cases

- `__vertebra_bound_route__` and `__vertebra_app_hooks__` stay on the wrapped handler: `server/_dispatch.py` reads them.
- Merge semantics stay: app values first, route values override, and a route with no own value falls back to the bound route field.
- The record is created in `add_route` for every handler, so the refresh loop never meets a missing entry.
- The `hasattr` and `getattr` request probes in `_register_procedure_and_mount` and `_router.py::_compile_path_extractor` stay unchanged here; `t07` removes them next under approved PA-04.

## Test Matrix

| Case | Test |
| --- | --- |
| Route guards, opt, parameters, encoders, and exception handlers merge with app layers after late registration | existing tests in `test_app.py` |
| Router prefixes normalize the same way | `test_router_di.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_router_di.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- `git grep -n '__vertebra_route_' -- src/py/vertebra` returns no hits.
- `git grep -n '_normalize_prefix' -- src/py/vertebra` returns no hits.
- `_refresh_bound_route_metadata` has no `getattr` or `isinstance` calls.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
