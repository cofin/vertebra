---
type: Task
id: "ch06-host-frameworks:t07"
chapter_id: ch06-host-frameworks
title: "Add one lazy host-base binder"
description: "Add a shared helper that binds a Vertebra implementation class to a lazily imported host base class, and convert the Starlette responses, Starlette security, and Flask cache modules to it."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/starlette/responses.py"
  - "src/py/vertebra/extensions/starlette/security.py"
  - "src/py/vertebra/extensions/flask/cache.py::__getattr__"
  - "src/py/vertebra/extensions/litestar/store.py::_get_store_class"
  - "src/py/vertebra/utils/module_loader.py::ensure_module"
files:
  - src/py/vertebra/extensions/_web/host_bind.py
  - src/py/vertebra/extensions/starlette/responses.py
  - src/py/vertebra/extensions/starlette/security.py
  - src/py/vertebra/extensions/flask/cache.py
tests:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 2c104663
last_reviewed_commit: null
verification_evidence: "_web/host_bind.py added + Starlette/Flask modules converted + identity tests, 268+ passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: 2c104663
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - indirection
  - starlette
  - flask
---

# Add one lazy host-base binder

## Objective & Scope Boundary

About 14 classes in 12 modules bind an `_XImpl` class to a host base at first access (scout finding 8, class `equivalent`) [^scout]. Each hand-writes a lock, a cache global, a `type(...)` call, a module `__getattr__`, a `__dir__`, and a `TYPE_CHECKING` class. Three styles exist.

Create `_web/host_bind.py` with one helper that takes the module name, a mapping of public name to `(impl_cls, host_module, host_attr, package)`, and returns `__getattr__` and `__dir__` callables. It builds each class once under one lock. Convert `starlette/responses.py`, `starlette/security.py`, and `flask/cache.py` to it. Task t08 converts the Litestar modules.

## Bounded Read Manifest

- `starlette/responses.py` (full file, 68 lines).
- `starlette/security.py` lazy block (`_CACHED_BACKEND_LOCK` through `__dir__`).
- `flask/cache.py` lazy block at the end of the file (`__getattr__`).
- `litestar/store.py::_get_store_class` as the reference for a class built on another bound class (`ResponseCacheStore`).
- `utils/module_loader.py::ensure_module`.

## Contracts & Edge Cases

- Built classes keep `__module__` equal to the owning module and `__doc__` equal to the impl docstring.
- Missing host packages still raise `MissingDependencyError` through `ensure_module` on first access, not at import.
- The `TYPE_CHECKING` class declarations stay so type checkers see the host base.
- The helper must support a class whose base is another bound class (Litestar `ResponseCacheStore`), so t08 needs no second helper.
- `isinstance` checks against the bound classes keep working: each name resolves to one cached class object.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Drop-in names resolve and subclass the host base | `test_drop_in_names_and_generics.py` | Passes unchanged |
| Repeated access returns the same class object | `test_drop_in_names_and_generics.py` | Add one parametrized identity assertion if none exists |
| Starlette response renders msgspec JSON | `test_starlette_plugin.py` | Passes unchanged |
| Flask caching backend import and use | `test_flask_plugin.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- The three modules have no hand-written lock, cache global, or `type(...)` call for host binding.
- `_web/host_bind.py` is the only binder implementation in those modules.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
