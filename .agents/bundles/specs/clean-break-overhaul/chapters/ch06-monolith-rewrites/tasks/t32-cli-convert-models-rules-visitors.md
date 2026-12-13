---
type: Task
id: "ch06:t32"
chapter_id: ch06-monolith-rewrites
title: "Extract cli/_convert/{models,rules,visitors}.py from cli/_convert_litestar.py"
description: "Create models, rules, and AST visitor submodules under src/py/vertebra/cli/_convert/ from cli/_convert_litestar.py."
worksheet_format: compact
status: stable
state: in_progress
priority: low
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/cli/_convert_litestar.py:17-358"
  - "src/py/vertebra/cli/_convert_litestar.py:360-717"
  - "src/py/vertebra/cli/_convert_litestar.py:1290-1770"
files:
  - src/py/vertebra/cli/_convert/models.py
  - src/py/vertebra/cli/_convert/rules.py
  - src/py/vertebra/cli/_convert/visitors.py
tests:
  - src/py/tests/unit/cli/test_convert_engine.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: cli-convert
    resource: "repo:src/py/vertebra/cli/_convert_litestar.py::_LitestarConverter"
    title: "Litestar-to-Vertebra AST converter monolith"
tags:
  - refactoring
  - python
  - cli
  - modularity
---

# Task ch06:t32 — Extract cli/_convert/{models,rules,visitors}.py from cli/_convert_litestar.py

## Objective & Scope Boundary

Create `models.py`, `rules.py`, and `visitors.py` inside `src/py/vertebra/cli/_convert/` from `src/py/vertebra/cli/_convert_litestar.py`[^cli-convert]. Do not delete `_convert_litestar.py` until `ch06:t33` finishes `rewriter.py`, `io.py`, `__init__.py`, and caller updates.

## Bounded Read Manifest

- `src/py/vertebra/cli/_convert_litestar.py:17-358` — `__all__`, public structs (`ConversionDiagnostic`, `FileConversionResult`, `ConversionReport`), internal structs (`_TextEdit`, `_ImportRule`, `_DiagSpec`, `_ImportBinding`), `_SourceIndex`.
- `src/py/vertebra/cli/_convert_litestar.py:360-717` and `:1401-1595` — symbol classification tables, diagnostic rule tables, `_is_tracked_source_module`, `_match_module_diagnostic`, `_classify_import_symbol`, `_classify_convertible_litestar_symbol`.
- `src/py/vertebra/cli/_convert_litestar.py:1290-1400` and `:1597-1770` — `_StateAttributeVisitor`, `_ReferenceRenameVisitor`, AST/annotation helpers, import formatting, span editing, and diff builder.

## Contracts & Edge Cases

- `src/py/vertebra/cli/_convert/models.py`:
  - Own `DEFAULT_EXCLUDED_DIRS`, `ConversionMode`, `DiagnosticSeverity`, `ConversionDiagnostic`, `FileConversionResult`, `ConversionReport`, `_TextEdit`, `_ImportRule`, `_DiagSpec`, `_ImportBinding`, and `_SourceIndex`.
- `src/py/vertebra/cli/_convert/rules.py`:
  - Own all constant symbol and diagnostic mapping tables plus `_is_tracked_source_module`, `_match_module_diagnostic`, `_classify_import_symbol`, and `_classify_convertible_litestar_symbol`.
- `src/py/vertebra/cli/_convert/visitors.py`:
  - Own `_StateAttributeVisitor`, `_ReferenceRenameVisitor`, `_collect_args_with_defaults`, `_decorator_has_kwarg`, `_route_decorator_accepts_body`, `_is_explicit_param_or_di_call`, `_extract_simple_name`, `_annotation_skips_request_body`, `_string_annotation_skips_request_body`, `_annotation_mentions_any`, `_format_import_from`, `_find_import_insertion_offset`, `_apply_edits`, and `_build_diff`.
- Zero inline `#` comments, sorted `__all__` tuples, strict typing.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Static checks on new submodules | Run `ruff check`, `mypy`, and `pyright` on `cli/_convert/{models,rules,visitors}.py` | Zero errors |
| Existing converter baseline | Run `test_convert_engine.py` | Remains green prior to switchover |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/cli/_convert/models.py src/py/vertebra/cli/_convert/rules.py src/py/vertebra/cli/_convert/visitors.py
uv run --no-sync mypy src/py/vertebra/cli/_convert/models.py src/py/vertebra/cli/_convert/rules.py src/py/vertebra/cli/_convert/visitors.py
uv run --no-sync pyright src/py/vertebra/cli/_convert/models.py src/py/vertebra/cli/_convert/rules.py src/py/vertebra/cli/_convert/visitors.py
uv run --no-sync pytest src/py/tests/unit/cli/test_convert_engine.py -q --tb=short
```

## Acceptance Criteria

- `models.py`, `rules.py`, and `visitors.py` exist under `src/py/vertebra/cli/_convert/` passing `ruff`, `mypy`, and `pyright` with zero inline `#` comments.
