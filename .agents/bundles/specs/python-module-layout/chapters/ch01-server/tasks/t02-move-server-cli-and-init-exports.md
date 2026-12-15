---
type: Task
id: "ch01:t02"
chapter_id: ch01-server
title: "Move server/ and cli/ modules, add docstring-only __init__.py files, and run AST rewrite"
description: "Run rewrite_layout.py --chapter ch01-server --apply to move the 34 server/ and 2 cli/ modules via git mv, create the 5 docstring-only subpackage __init__.py files, update server/__init__.py and server/worker/__init__.py, and fix split imports with ruff."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch01:t01"
read_set:
  - "src/py/vertebra/server/__init__.py:1-69"
  - "src/py/vertebra/server/worker/__init__.py:1-7"
  - "src/py/vertebra/server/_asgi/__init__.py:1-76"
  - "src/py/vertebra/server/_rsgi/__init__.py:1-13"
  - "src/py/vertebra/server/_wsgi/__init__.py:1-27"
files:
  - src/py/vertebra/server/__init__.py
  - src/py/vertebra/server/worker/__init__.py
  - src/py/vertebra/server/protocols/__init__.py
  - src/py/vertebra/server/routing/__init__.py
  - src/py/vertebra/server/dispatch/__init__.py
  - src/py/vertebra/server/mounts/__init__.py
  - src/py/vertebra/server/realtime/__init__.py
tests: []
estimated_loc: 45
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b5fe7c22
sources:
  - id: ch01-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch01-server/spec.md"
    title: "Chapter 01 specification"
  - id: server-init
    resource: "repo:src/py/vertebra/server/__init__.py"
    title: "Server package lazy-export table"
  - id: server-worker-init
    resource: "repo:src/py/vertebra/server/worker/__init__.py"
    title: "Server worker package exports"
tags:
  - python-layout
  - server
  - cli
completed_at: 2026-12-15T03:45:16Z
blocked_reason: null
---

# `ch01:t02` — Move `server/` and `cli/` modules, add docstring-only `__init__.py` files, and run AST rewrite

## Objective & Scope Boundary

Execute `.agents/scratch/rewrite_layout.py --chapter ch01-server --apply` to move all 34 `server/` files and 2 `cli/` files (`_launch.py` -> `launch.py`, `_logging.py` -> `logging_setup.py`) via `git mv` and rewrite callers across the repository[^ch01-spec]. Add docstring-only `__init__.py` files for the five new subpackages (`protocols`, `routing`, `dispatch`, `mounts`, `realtime`), verify `server/__init__.py`[^server-init] and `server/worker/__init__.py`[^server-worker-init] export tables, and run `ruff check --fix` to merge duplicate import lines.

## Bounded Read Manifest

- `src/py/vertebra/server/__init__.py:1-69` — `TYPE_CHECKING`, `__lazy_modules__`, and `_EXPORT_MAP` referencing `vertebra.server._webtransport`.
- `src/py/vertebra/server/worker/__init__.py:1-7` — Internal re-exports from `vertebra.server.worker.mounts` (moving to `vertebra.server.mounts.runners`).
- `src/py/vertebra/server/_asgi/__init__.py:1-76`, `src/py/vertebra/server/_rsgi/__init__.py:1-13`, `src/py/vertebra/server/_wsgi/__init__.py:1-27` — Protocol package root exports to preserve under `protocols/{asgi,rsgi,wsgi}/__init__.py`.

## Contracts & Edge Cases

- **New package `__init__.py` files**: Create `protocols/__init__.py`, `routing/__init__.py`, `dispatch/__init__.py`, `mounts/__init__.py`, and `realtime/__init__.py` under `src/py/vertebra/server/` containing a single module docstring and no runtime imports so importing one child never loads its siblings.
- **Moved package roots**: Preserve `__all__`, `__lazy_modules__`, and `_EXPORT_MAP` in `server/__init__.py`, `server/worker/__init__.py`, and `server/protocols/{asgi,rsgi,wsgi}/__init__.py` with updated internal module targets; remove empty leftover `server/_asgi/`, `server/_rsgi/`, and `server/_wsgi/` directories if `__pycache__` remains.
- **String-literal module paths**: Confirm `MOUNT_ENTRYPOINT_APP_PATH` in `server/mounts/spec.py` updates to `"vertebra.server.mounts.spec:app"` and `ensure_module("vertebra.server._loops")` in `server/platform.py` updates to `ensure_module("vertebra.server.loops")`.
- **Import cleanup**: Run `uv run --no-sync ruff check --select I,F401 --fix src/py tools` (or full `ruff check --fix` on touched files) after the rewrite script so split `from ... import ...` lines sort and merge cleanly.

## Test Matrix

Static validation confirms the rewrite script reports zero remaining old Chapter 01 paths across Python, Rust, docs, `.agents/`, and `pyproject.toml`, and `ruff check` + `mypy` pass on the moved packages (final unit suite runs in `ch01:t04` after `make dev` updates the Rust strings).

## Verification

```bash
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch01-server --apply
uv run --no-sync ruff check --fix src/py tools
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch01-server --check
uv run --no-sync ruff check src/py tools
```

## Acceptance Criteria

- All 36 Chapter 01 files reside at their exact target paths in `move-map.json` with `git mv` rename tracking preserved.
- `server/protocols/__init__.py`, `routing/__init__.py`, `dispatch/__init__.py`, `mounts/__init__.py`, and `realtime/__init__.py` each contain a docstring only.
- `rewrite_layout.py --chapter ch01-server --check` reports zero remaining old Chapter 01 paths across the scanned repository.
