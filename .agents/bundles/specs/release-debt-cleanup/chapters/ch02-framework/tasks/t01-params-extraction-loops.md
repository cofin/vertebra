---
type: Task
id: "ch02-framework:t01"
chapter_id: ch02-framework
title: "Collapse params extraction loops and declaration blocks"
description: "Fold the six repeated assign loops in RequestParams.extract_and_validate and the seven ParamDeclaration blocks in extract_param_declaration into one helper each, with no behavior change."
worksheet_format: compact
status: stable
state: pending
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
estimated_loc: 250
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
tags:
  - framework
  - params
  - hot-path
---

# Collapse params extraction loops and declaration blocks

## Objective & Scope Boundary

Class `equivalent`. Remove duplication inside `src/py/vertebra/framework/params.py` without changing what any request extracts [^scout-framework].

- `RequestParams.extract_and_validate` repeats one loop for path, query (two forms), single header, header map, and cookies: look up the wire name, put the value in `result` when `field_name is None`, else in `raw`, else call `_resolve_missing_skip_validation`. Replace the copies with one private method on `RequestParams`, for example `_assign(decl, field_name, value_map, raw, result)`, or a local loop over `(decls, value_map)` pairs.
- `extract_param_declaration` builds seven near-identical `ParamDeclaration(...)` calls. Compute the differing fields first, then build one `ParamDeclaration` at the end.
- Leave request access (`getattr(request, ...)`) untouched; `t07` owns it.
- Do not change `_parse_query_dict`, `_lookup_header`, or other request readers.

## Bounded Read Manifest

- `src/py/vertebra/framework/params.py::RequestParams`
- `src/py/vertebra/framework/params.py::extract_param_declaration`
- `src/py/tests/unit/framework/test_params.py`

## Contracts & Edge Cases

- The single-header fast path (`len(self._header_decls) == 1` with `_lookup_header`) stays a separate branch, because it skips building the header map.
- Sequence query handling (`values if is_seq else values[-1]`) keeps its semantics.
- Missing values with `field_name is None` still resolve through `_resolve_missing_skip_validation`.
- If a shared helper adds a call frame per declaration and the benchmark regresses, keep a local loop inside `extract_and_validate` instead and record that in the commit.
- Run `make bench-micro` before the change and after it, and record the `params_extract_invoke` medians in the commit message. `ch01-server-runtime:t20` adds these cases. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the numbers.

## Test Matrix

| Case | Test |
| --- | --- |
| Existing path, query, header, cookie, body extraction | `test_params.py` unchanged and passing |
| Sequence query param keeps every value | existing test in `test_params.py` |
| Skip-validation param absent from request | existing test in `test_params.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_params.py src/py/tests/unit/framework/test_router_di.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- `extract_and_validate` holds one assign loop shape instead of six.
- `extract_param_declaration` constructs `ParamDeclaration` once.
- `make bench-micro` shows no regression beyond threshold in `params_extract_invoke`.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
