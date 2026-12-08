---
type: Task
id: "ch02-framework:t01"
chapter_id: ch02-framework
title: "Collapse params extraction loops and optimize request param lookup"
description: "Fold the repeated assign loops in RequestParams.extract_and_validate at source granularity via _assign_map, pre-unpack declaration tuples, skip raw dict allocation when validation_struct is None, use single-lookup map reads, and collapse extract_param_declaration."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/params.py::RequestParams"
  - "src/py/vertebra/framework/params.py::extract_param_declaration"
  - "src/py/vertebra/framework/params.py::_resolve_missing_skip_validation"
files:
  - src/py/vertebra/framework/params.py
tests:
  - src/py/tests/unit/framework/test_params.py
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 5dff50d5
last_reviewed_commit: null
verification_evidence: "params_extract_invoke 174.8k ops/s (+9.5%), 112 tests passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 5dff50d5
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - params
  - hot-path
---

# Collapse params extraction loops and optimize request param lookup

## Objective & Scope Boundary

Class `equivalent`. Remove duplication and eliminate per-request allocation and lookup overhead inside `src/py/vertebra/framework/params.py` without changing what any request extracts [^scout-framework].

- **Source-granularity folding (perf guard):** fold the repeated extraction loops in `RequestParams.extract_and_validate` at **source granularity** (`_assign_map(decls, mapping, raw, result)`), never via per-parameter `_assign(...)` call frames.
- **Skip `raw = {}` allocation:** at `params.py:744`, skip allocating `raw = {}` when `self.validation_struct is None`.
- **Single-lookup dict access:** replace two-lookup `if wire_name in m: val = m[wire_name]` with single-lookup `val = m.get(wire_name, _MISSING); if val is not _MISSING:`.
- **Pre-unpacked declaration tuples:** pre-unpack `(decl.wire_name, decl.param_key, field_name, decl)` tuples once in `RequestParams.__init__` so the per-request loop avoids repeated attribute lookups on `ParamDeclaration`.
- **`extract_param_declaration`:** compute the differing fields first, then construct `ParamDeclaration` once instead of seven near-identical calls.
- Leave request access (`getattr(request, ...)`) untouched; `t07` removes it under PA-04.
- Do not change `_parse_query_dict`, `_lookup_header`, or other request readers here.

## Bounded Read Manifest

- `src/py/vertebra/framework/params.py::RequestParams` (including `__init__` and `extract_and_validate` around line 744)
- `src/py/vertebra/framework/params.py::extract_param_declaration`
- `src/py/tests/unit/framework/test_params.py`

## Contracts & Edge Cases

- The single-header fast path (`len(self._header_decls) == 1` with `_lookup_header`) stays a separate branch, because it skips building the header map.
- Sequence query handling (`values if is_seq else values[-1]`) keeps its semantics.
- Missing values with `field_name is None` still resolve through `_resolve_missing_skip_validation`.
- Never introduce a per-parameter helper call frame inside `extract_and_validate`; keep folding strictly at source granularity (`_assign_map(decls, mapping, raw, result)`) or inline loops.
- Run `make bench-micro` before the change and after it, and record the `params_extract_invoke` medians in `verification_evidence`. A regression beyond the `make bench-check BASELINE=pre-cleanup` threshold reverts the commit and blocks the task with the numbers.

## Test Matrix

| Case | Test |
| --- | --- |
| Existing path, query, header, cookie, body extraction | `test_params.py` unchanged and passing |
| Route with `validation_struct is None` (skip-validation params only) | `test_params.py` passes without allocating `raw` |
| Sequence query param keeps every value | existing test in `test_params.py` |
| Skip-validation param absent from request | existing test in `test_params.py` |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_router_di.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
make bench-micro
```

## Acceptance Criteria

- `extract_and_validate` folds extraction at source granularity (`_assign_map`) with pre-unpacked tuples, single-lookup `.get(..., _MISSING)`, and no `raw = {}` allocation when `self.validation_struct is None`.
- `extract_param_declaration` constructs `ParamDeclaration` once.
- `make bench-micro` shows no regression beyond threshold in `params_extract_invoke`.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
