---
type: Task
id: "ch06:t33"
chapter_id: ch06-monolith-rewrites
title: "Extract cli/_convert/{rewriter,io,__init__}.py, update callers, and delete _convert_litestar.py"
description: "Create rewriter.py, io.py, and __init__.py under cli/_convert/, switch cli/convert.py and test_convert_engine.py to cli._convert, and delete cli/_convert_litestar.py."
worksheet_format: compact
status: stable
state: in_progress
priority: low
verification_strategy: characterization
depends_on:
  - "ch06:t32"
read_set:
  - "src/py/vertebra/cli/_convert_litestar.py:109-245"
  - "src/py/vertebra/cli/_convert_litestar.py:718-1290"
  - "src/py/vertebra/cli/_convert_litestar.py:1770-1851"
  - "src/py/vertebra/cli/convert.py:1-30"
files:
  - src/py/vertebra/cli/_convert/rewriter.py
  - src/py/vertebra/cli/_convert/io.py
  - src/py/vertebra/cli/_convert/__init__.py
  - src/py/vertebra/cli/convert.py
  - src/py/vertebra/cli/_convert_litestar.py
tests:
  - src/py/tests/unit/cli/test_convert_engine.py
  - src/py/tests/unit/cli/test_convert_cli.py
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: cli-convert
    resource: "repo:src/py/vertebra/cli/_convert_litestar.py::convert_path"
    title: "Litestar converter AST engine and file runner"
tags:
  - refactoring
  - python
  - cli
  - clean-break
---

# Task ch06:t33 — Extract cli/_convert/{rewriter,io,__init__}.py, update callers, and delete _convert_litestar.py

## Objective & Scope Boundary

Finish splitting `src/py/vertebra/cli/_convert_litestar.py` into `src/py/vertebra/cli/_convert/` by creating `rewriter.py`, `io.py`, and `__init__.py`, updating `src/py/vertebra/cli/convert.py` and `src/py/tests/unit/cli/test_convert_engine.py`, and deleting `_convert_litestar.py` with zero compatibility shim (`PY-07`)[^cli-convert].

## Bounded Read Manifest

- `src/py/vertebra/cli/_convert_litestar.py:109-245` — `convert_source`, `convert_path`, `_write_text_atomic`.
- `src/py/vertebra/cli/_convert_litestar.py:718-1290` — `_LitestarConverter` two-phase AST rewriter.
- `src/py/vertebra/cli/_convert_litestar.py:1770-1851` — `_matches_exclude`, `_collect_python_files`, `_resolve_output_destination`, `_summarize_report`.
- `src/py/vertebra/cli/convert.py:1-30` — CLI command import of `ConversionMode`, `ConversionReport`, `convert_path`.

## Contracts & Edge Cases

- `src/py/vertebra/cli/_convert/rewriter.py`:
  - Own `_LitestarConverter` and `convert_source`.
- `src/py/vertebra/cli/_convert/io.py`:
  - Own `convert_path`, `_write_text_atomic`, `_matches_exclude`, `_collect_python_files`, `_resolve_output_destination`, and `_summarize_report`.
- `src/py/vertebra/cli/_convert/__init__.py`:
  - Export `__all__ = ("DEFAULT_EXCLUDED_DIRS", "ConversionDiagnostic", "ConversionMode", "ConversionReport", "DiagnosticSeverity", "FileConversionResult", "convert_path", "convert_source")`.
- Update `src/py/vertebra/cli/convert.py` and `src/py/tests/unit/cli/test_convert_engine.py` to import from `vertebra.cli._convert`.
- Delete `src/py/vertebra/cli/_convert_litestar.py` and confirm `rg -l --no-ignore-vcs "cli\._convert_litestar|from vertebra\.cli import.*\b_convert_litestar\b" src/py/ src/rs/vertebra-* tools/` is empty. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Zero stale references | Run `rg -l --no-ignore-vcs "cli\._convert_litestar\|from vertebra\.cli import.*\b_convert_litestar\b" src/py/ src/rs/vertebra-* tools/` | Zero matches (ignoring `def test_convert_litestar_*` function names) |
| Converter engine and CLI suites | Run `test_convert_engine.py` and `test_convert_cli.py` | All AST rewrite, diff, and atomic write tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `src/py/vertebra/cli/` | Zero errors |

## Verification

```bash
test -z "$(rg -l --no-ignore-vcs "cli\._convert_litestar|from vertebra\.cli import.*\b_convert_litestar\b" src/py/ src/rs/vertebra-* tools/)"
uv run --no-sync ruff check src/py/vertebra/cli/_convert/ src/py/vertebra/cli/convert.py
uv run --no-sync mypy src/py/vertebra/cli/_convert/ src/py/vertebra/cli/convert.py
uv run --no-sync pyright src/py/vertebra/cli/_convert/ src/py/vertebra/cli/convert.py
uv run --no-sync pytest src/py/tests/unit/cli/test_convert_engine.py src/py/tests/unit/cli/test_convert_cli.py -q --tb=short
```

## Acceptance Criteria

- `cli/_convert_litestar.py` is deleted and replaced by `cli/_convert/{__init__,models,rules,visitors,rewriter,io}.py`.
- All static checks and CLI converter tests pass with zero inline `#` comments.
