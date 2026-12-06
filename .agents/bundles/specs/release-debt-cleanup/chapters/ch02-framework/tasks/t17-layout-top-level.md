---
type: Task
id: "ch02-framework:t17"
chapter_id: ch02-framework
title: "Reorder top-level framework modules and trim docstrings"
description: "Apply module and class layout order to top-level framework modules plus security/ and params/, move single-class helpers onto their class, move _is_plugin and _run_dynamic_plugin_init below Vertebra, and trim restating property docstrings."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch02-framework:t13"
  - "ch02-framework:t14"
  - "ch02-framework:t15"
read_set:
  - "src/py/vertebra/framework/_app.py"
  - "src/py/vertebra/framework/_router.py"
  - "src/py/vertebra/framework/procedures.py"
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
files:
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/framework/procedures.py
  - src/py/vertebra/framework/_exceptions.py
  - src/py/vertebra/framework/problem_details.py
  - src/py/vertebra/framework/_plugins.py
  - src/py/vertebra/framework/_config.py
  - src/py/vertebra/framework/_expiry.py
  - src/py/vertebra/framework/_welcome.py
  - src/py/vertebra/framework/asyncapi.py
  - src/py/vertebra/framework/autowire.py
  - src/py/vertebra/framework/channels.py
  - src/py/vertebra/framework/database.py
  - src/py/vertebra/framework/live.py
  - src/py/vertebra/framework/storage.py
  - src/py/vertebra/framework/openapi.py
  - src/py/vertebra/framework/stores.py
  - src/py/vertebra/framework/vite.py
  - src/py/vertebra/framework/dev.py
  - src/py/vertebra/framework/htmx.py
  - src/py/vertebra/framework/security/
  - src/py/vertebra/framework/params/
tests:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_router_di.py
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/test_plugins.py
  - src/py/tests/unit/framework/test_typing.py
estimated_loc: 400
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: d46258ea
last_reviewed_commit: null
verification_evidence: "31 top-level/security/params modules reordered, property docstrings trimmed, 635 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: d46258ea
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - framework
  - layout
  - docstrings
---

# Reorder top-level framework modules and trim docstrings

## Objective & Scope Boundary

Class `equivalent`; mechanical. Apply the layout pattern [^layout-pattern] to the files listed in `files:` after all logic cuts, PA-04/06/07 removals, and `security/` + `params/` package splits are complete:

- Module order: docstring, imports, `TYPE_CHECKING`, `__all__`, public symbols, then private symbols.
- Class order: slots, `__init__`, properties, public methods, private methods.
- Move a module-level private helper used by one class onto that class as a private method or `staticmethod`.
- Move `_app.py::_is_plugin` and `_app.py::_run_dynamic_plugin_init` below `Vertebra` or onto it as private static methods.
- Trim property docstrings that restate the name ("Return the ...") to a short noun phrase that adds the unit, range, or meaning.

The scout found 24 of 54 files with a public symbol after a private one and 116 restating property docstrings [^scout-framework].

## Bounded Read Manifest

- Files in `files:`
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`

## Contracts & Edge Cases

- No logic edits; a diff hunk is a move or a docstring change.
- Moving a helper onto a class must not add an attribute lookup on a per-request path; keep such helpers at module level and record them.
- Keep `__all__` contents unchanged.

## Test Matrix

| Case | Test |
| --- | --- |
| Behavior unchanged | the test files in `tests:` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_plugins.py src/py/tests/unit/framework/test_typing.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- Every listed file puts public symbols before private ones.
- No property docstring in the listed files starts with "Return the" followed by the property name.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
