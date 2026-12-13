---
type: Task
id: "ch08:t27"
chapter_id: ch08-annotations-docs-verification
title: "Remove future annotations in tools/benchmarks and tools/scripts"
description: "Remove from __future__ import annotations across tools/benchmarks (47 files) and tools/scripts (7 files) (#355), quoting only genuine forward and TYPE_CHECKING-only names."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch08:t26"
read_set:
  - "tools/benchmarks/cli.py:1-50"
  - "tools/scripts/verify_wheels.py:1-50"
  - "tools/scripts/check_extras.py:1-45"
files:
  - tools/benchmarks
  - tools/scripts
tests:
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/tests/unit/tools/test_bench_infrastructure.py
estimated_loc: 85
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch08
claimed_at: 2026-12-13T15:33:56Z
commit: null
sources:
  - id: bench-cli
    resource: "repo:tools/benchmarks/cli.py"
    title: "Benchmark harness CLI"
  - id: verify-wheels
    resource: "repo:tools/scripts/verify_wheels.py"
    title: "Wheel isolation verifier"
tags:
  - annotations
  - tools
  - benchmarks
---

# ch08:t27 — Remove Future Annotations in `tools/benchmarks` and `tools/scripts`

## Objective & Scope Boundary

Remove `from __future__ import annotations` from every `.py` module under `tools/benchmarks/` (47 files) and `tools/scripts/` (7 files: `verify_wheels.py`, `_wheel_verify.py`, `capture_sybase_fixtures.py`, `build_server_binary.py`, `check_extras.py`, `build_ci_wheels.py`, `smoke_vtb_run.py`), leaving zero occurrences across the entire `tools/` tree (`#355`)[^bench-cli][^verify-wheels].

Runs after `ch08:t26` so `tools/scripts/review_setup/validator.py` edits are already complete.

## Bounded Read Manifest

- `tools/benchmarks/cli.py:1-50` — future import and benchmark CLI types.
- `tools/scripts/verify_wheels.py:1-50` — future import and wheel spec annotations.
- `tools/scripts/check_extras.py:1-45` — future import and AST walker types.
- Discover all matching `.py` files via `rg -l "from __future__ import annotations" tools`.

## Contracts & Edge Cases

- Delete `from __future__ import annotations` across all modules in `tools/`.
- Keep optional benchmark comparator dependencies (`duckdb`, `uvicorn`, `granian`, `spikard`, `asyncpg`, `psycopg`, `oracledb`, etc.) inside `if TYPE_CHECKING:` blocks or lazy imports so `tools/benchmarks` remains importable without `[dependency-groups].bench-comparators`.
- Keep zero inline `#` comments (`PY-02`) and satisfy Ruff `UP037`, Mypy `strict = true`, and bare Pyright (`tools` is included in `[tool.pyright]`).

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| Zero future imports | `tools` | `rg` returns zero matches |
| Ruff, Mypy, Pyright | `tools` | All exit `0` |
| Unit suites | `test_benchmarks_cli.py`, `test_bench_infrastructure.py` | Pass cleanly |

## Verification

```bash
rg -n "from __future__ import annotations" tools && exit 1 || true
uv run --no-sync ruff check tools
uv run --no-sync mypy tools/scripts tools/pgo tools/docs tools/benchmarks
uv run --no-sync pyright tools
uv run --no-sync pytest src/py/tests/unit/tools/test_benchmarks_cli.py src/py/tests/unit/tools/test_bench_infrastructure.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `from __future__ import annotations` lines remain anywhere under `tools/`.
- [ ] `ruff check`, `mypy`, `pyright`, and canonical tools unit tests exit `0`.
