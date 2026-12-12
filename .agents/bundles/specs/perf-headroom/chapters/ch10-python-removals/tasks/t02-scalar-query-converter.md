---
type: Task
id: "perf-headroom:ch10:t02"
chapter_id: ch10-python-removals
title: Remove scalar_query_converter and its helper
description: Delete the uncalled lenient scalar query converter and parse_lenient_bool_query, which only it calls, from the shared fastpath core.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/server/_fastpath_core.py
files:
  - src/py/vertebra/server/_fastpath_core.py
tests:
  - src/py/tests/unit/server/test_routing.py
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
estimated_loc: 35
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: fastpath-core
    resource: repo:src/py/vertebra/server/_fastpath_core.py::scalar_query_converter
    title: "Uncalled lenient converter"
  - id: resolver
    resource: repo:src/py/vertebra/server/_fastpath_core.py::resolve_scalar_query_converter
    title: "Live strict converter used by the extensions"
tags: [cleanup, dead-code, fastpath]
---

# ch10:t02 — Remove `scalar_query_converter` and Its Helper

## Objective & Scope Boundary

Delete `scalar_query_converter` and `parse_lenient_bool_query` with their `__all__` entries (R10.1).[^fastpath-core] `resolve_scalar_query_converter` is the converter the extensions call and stays.[^resolver]

## Bounded Read Manifest

- `src/py/vertebra/server/_fastpath_core.py` — `__all__`, `parse_bool_query`, `parse_lenient_bool_query`, `resolve_scalar_query_converter`, `scalar_query_converter`.

## Contracts & Edge Cases

1. Re-read the module at HEAD, after ch04 has landed, and confirm both functions still exist with no new caller.
2. Annotation rule: no earlier chapter edits this file, so this task drops `from __future__ import annotations`. An AST scan of the planning snapshot finds no annotation that needs quotes; quote any forward reference that Mypy or the import below reports. Run Mypy, `"$PYO3_PYTHON" -c 'import vertebra.server._fastpath_core'`, and the tests below before the removal.
3. Run the search for each name before and after the edit. `-w` keeps `resolve_scalar_query_converter` out of the results.

   ```bash
   rg -n -w 'scalar_query_converter' src/py src/rs tools docs .agents/bundles/knowledge .agents/bundles/product
   rg -n -w 'parse_lenient_bool_query' src/py src/rs tools docs .agents/bundles/knowledge .agents/bundles/product
   ```

   Removal is allowed when every hit is in `_fastpath_core.py`: each definition, its `__all__` entry, and the call from `scalar_query_converter` to `parse_lenient_bool_query`. After the edit both searches return nothing.
4. Delete both functions and both `__all__` entries. `parse_bool_query` stays; `resolve_scalar_query_converter` returns it.
5. If an extension module gained a call to either name since planning, keep that name and record the caller in the commit body.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `test_routing.py` | Passes unchanged; it covers `resolve_scalar_query_converter` |
| `extensions/litestar/test_fastpath.py`, `extensions/fastapi/test_plugin.py` | Pass unchanged; both extensions call the strict resolver |

## Verification

```bash
source .tmp/bench-env.sh
! rg -n '^from __future__' src/py/vertebra/server/_fastpath_core.py
"$PYO3_PYTHON" -c 'import vertebra.server._fastpath_core'
uv run --no-sync ruff check src/py/vertebra/server/_fastpath_core.py
uv run --no-sync mypy src/py/vertebra/server/_fastpath_core.py
uv run --no-sync pytest src/py/tests/unit/server/test_routing.py src/py/tests/unit/extensions/litestar/test_fastpath.py src/py/tests/unit/extensions/fastapi/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- Both searches return nothing after the edit.
- `_fastpath_core.py` has no `from __future__ import annotations`.
- Ruff, Mypy, and the listed tests pass.

[^fastpath-core]: repo:src/py/vertebra/server/_fastpath_core.py::scalar_query_converter
[^resolver]: repo:src/py/vertebra/server/_fastpath_core.py::resolve_scalar_query_converter
