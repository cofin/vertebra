---
type: Task
id: "ch01:t01"
chapter_id: ch01-server
title: "Create move-map.json and uncommitted AST/path rewrite script"
description: "Author .agents/bundles/specs/python-module-layout/move-map.json with all 36 Chapter 01 module moves and implement the local git-ignored rewrite script in .agents/scratch/rewrite_layout.py."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - ".agents/bundles/specs/python-module-layout/spec.md:121-130"
  - ".agents/bundles/specs/python-module-layout/chapters/ch01-server/spec.md:102-151"
  - "pyproject.toml:420-425"
files:
  - .agents/bundles/specs/python-module-layout/move-map.json
tests: []
estimated_loc: 260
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
  - id: root-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/spec.md"
    title: "Python Package Layout Reorganization root specification"
  - id: gitignore
    resource: "repo:.gitignore"
    title: "Repository gitignore confirming .agents/scratch/ is untracked"
tags:
  - python-layout
  - tooling
  - ast-rewrite
completed_at: 2026-12-15T03:12:54Z
blocked_reason: null
---

# `ch01:t01` — Create `move-map.json` and uncommitted AST/path rewrite script

## Objective & Scope Boundary

Create the authoritative move map file `.agents/bundles/specs/python-module-layout/move-map.json` seeded with all 36 `ch01-server` move rows, and build the reusable local rewrite script at `.agents/scratch/rewrite_layout.py` (git-ignored and never committed)[^ch01-spec][^gitignore]. Do not move any Python files or modify production, test, or Rust files in this task.

## Bounded Read Manifest

- `.agents/bundles/specs/python-module-layout/spec.md:121-130` — `R1` and `R2` move-map and script invariants.
- `.agents/bundles/specs/python-module-layout/chapters/ch01-server/spec.md:102-151` — Exact Chapter 01 move table and rewrite script CLI contract.
- `pyproject.toml:420-425` — Example repo-relative file path entries (`src/py/vertebra/server/_dispatch.py`, `src/py/vertebra/server/_vertebra_mount.py`).

## Symbol & Signature Contracts

- **Move map JSON schema (`.agents/bundles/specs/python-module-layout/move-map.json`)**:
  - Top-level keys: `schema_version` (`1`), `entries` (`list[MoveEntry]`), and `symbol_entries` (`list[SymbolEntry]`).
  - Each `MoveEntry` object is strictly per-file (zero directory-level `git mv` entries; `__init__.py` moves as a file and empty old directories are removed afterwards) and contains:
    - `chapter`: `"ch01-server"` (subsequent chapters append `"ch02-framework"` through `"ch05-extensions-agent"`).
    - `kind`: `"move"` for 1-to-1 file moves, or `"merge"` when multiple old files map to the same new target file.
    - `old`: old dotted Python path (for example `"vertebra.server._dispatch"`, or `"vertebra.server._asgi"` for `_asgi/__init__.py`).
    - `new`: new dotted Python path (for example `"vertebra.server.dispatch.batch"`, or `"vertebra.server.protocols.asgi"` for `protocols/asgi/__init__.py`).
    - `old_file`: repo-relative old `.py` file path (for example `"src/py/vertebra/server/_dispatch.py"` or `"src/py/vertebra/server/_asgi/__init__.py"`).
    - `new_file`: repo-relative new `.py` file path (for example `"src/py/vertebra/server/dispatch/batch.py"` or `"src/py/vertebra/server/protocols/asgi/__init__.py"`).
  - Each `SymbolEntry` object maps a symbol moving between modules (`chapter`, `old_module`, `old_name`, `new_module`, `new_name`, and optional `importer_scope` when routing out-of-package callers of a reserved-name module to a package root).
  - Chapter 01 seeds all 36 `ch01-server` 1-to-1 `.py` file moves with zero directory-level `"move"` entries. This includes 21 top-level/worker files, 7 `_asgi/` files (`__init__.py`, `_runner.py` -> `runner.py`, `_queues.py` -> `queues.py`, `_ws_bridge.py` -> `ws_bridge.py`, and kept private `_sse.py`, `_websocket.py`, `_wire.py`), 3 `_rsgi/` files (`__init__.py`, `_adapter.py` -> `adapter.py`, `_websocket.py` -> `websocket.py`), 3 `_wsgi/` files (`__init__.py`, `_adapter.py` -> `adapter.py`, and kept private `_frameworks.py`), and 2 `cli/` files (`_launch.py` -> `launch.py`, `_logging.py` -> `logging_setup.py`).
- **Rewrite script CLI (`.agents/scratch/rewrite_layout.py`)**:
  - `main(argv: list[str] | None = None) -> int` using `argparse` with `--chapter <chapter_id>`, `--all-chapters`, and mutually exclusive mode flags `--dry-run`, `--apply`, and `--check`.
  - `rewrite_symbol_imports(source: str, symbol_entries: list[SymbolEntry], file_path: Path) -> str` — applies `symbol_entries` via `ast.parse` to `from M import ...` statements and `M.name` string references. It splits a statement when its names go to different modules, renames symbols when `new_name != old_name`, and routes outside callers of reserved-name modules to package roots when `importer_scope` applies.
  - `rewrite_from_imports(source: str, dotted_map: dict[str, str]) -> str` — parses Python source via `ast.parse` and rewrites `ast.ImportFrom` nodes when `f"{node.module}.{alias.name}"` exists in `dotted_map`. It keeps unmapped aliases on the original statement and emits `from <new_parent> import <new_leaf>` (with `as <bound_name>` when leaf names differ).
  - `rewrite_text_paths(text: str, ordered_pairs: list[tuple[str, str]], new_tree_modules: set[str]) -> str` — replaces dotted paths and repo-relative file paths sorted longest-`old`-first. An old dotted path matches when not preceded by an identifier character or dot and not followed by an identifier character, keeping a trailing `.Symbol`. A match is skipped when the old path plus the next dotted component is a module in `new_tree_modules`. So `vertebra.framework.queues.backends.memory` is left alone and `vertebra.framework.queues.backends.SharedQueueBackend` becomes `vertebra.framework.queues.backends.core.SharedQueueBackend`.
  - `collect_target_files(repo_root: Path) -> list[Path]` — walks `src/`, `tools/`, `docs/`, `examples/` (if present), `.agents/`, `.github/`, and `pyproject.toml` matching `*.py`, `*.pyi`, `*.rs`, `*.md`, `*.toml`, `*.yml`, and `Makefile`. It never reads or rewrites `.agents/bundles/log.md`, `CHANGELOG.md`, `docs/changelog/index.md`, `.agents/scratch/`, `.agents/bundles/specs/python-module-layout/`, `.venv`, `.venv-ft`, `node_modules`, `site`, `src/rs/target*`, or `__pycache__`.
  - `find_file_relative_depth_changes(entries: list[MoveEntry]) -> list[str]` — scans moved `.py` files whose directory depth changed for `__file__`-relative path computations (`Path(__file__)`, `os.path.dirname(__file__)`, etc.) and prints every site so the chapter fixes each one.
  - `check_underscore_leaks(repo_root: Path, finished_packages: set[str]) -> list[str]` — runs the directory-privacy rule over finished packages after each chapter. It allows imports from the same directory, inside the underscore package itself, or `_sync.py`/`_async.py`/`_common.py`/`_typing.py` inside the same top-level package or same extension under `extensions/`, and reports any violation.

## Edge Cases & Error Semantics

- **Order of operations in `rewrite_layout.py --apply`**:
  1. Run per-file `git mv` for each `"move"` entry whose `old_file` exists on disk (creating new parent directories first), and remove any empty old directories afterwards.
  2. Run `rewrite_symbol_imports` and `rewrite_from_imports` on `.py` and `.pyi` files before `rewrite_text_paths` so `from vertebra.server import _dispatch, responses` and split symbol imports rewrite cleanly while preserving bound names.
  3. Run `rewrite_text_paths` across all collected text files (`*.py`, `*.pyi`, `*.rs`, `*.md`, `*.toml`, `*.yml`, `Makefile`).
  4. Print any `__file__`-relative path computations detected in moved files whose directory depth changed.
- **Quoted and relative file paths**: Include both `src/py/vertebra/...` and `vertebra/server/_...` file-path forms when sorting replacement pairs so `pyproject.toml` and docs links update without partial matches.
- **No inline `#` comments**: Write Google-style docstrings in `.agents/scratch/rewrite_layout.py` and keep `.agents/scratch/` untracked.
- **Read-only Git index**: When `git mv` fails because the Git index cannot be written, the script moves that file with `Path.rename` and continues. Git records the move as a rename when the chapter is staged.
- **Validation**: `--check` uses the exact same exclusions as `collect_target_files` and reports the exact places the rewriter would still change, exiting `0` only when zero remain. It also reports cross-directory underscore imports for finished packages. Any leak exposed by a move is fixed in that chapter by dropping the underscore while keeping the stem (recorded in `move-map.json` and the chapter notes); a name clash is recorded as an open decision instead.

## Public-Seam Test Blueprint

- Run `uv run --no-sync python -m json.tool .agents/bundles/specs/python-module-layout/move-map.json > /dev/null` to confirm valid JSON and expected row count.
- Run `uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch01-server --dry-run` against the unmodified tree to confirm all 36 source files exist on disk, `git mv` plans validate cleanly, and the AST/text preview reports candidate matches without modifying any files.

## Verification

```bash
uv run --no-sync python -m json.tool .agents/bundles/specs/python-module-layout/move-map.json > /dev/null
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch01-server --dry-run
uv run --no-sync ruff check .agents/scratch/rewrite_layout.py
```

## Acceptance Criteria

- `.agents/bundles/specs/python-module-layout/move-map.json` exists, parses cleanly, and encodes every Chapter 01 move row from the approved layout plan.
- `.agents/scratch/rewrite_layout.py` exists (git-ignored), passes `ruff check`, handles `from <pkg> import <_mod>` AST splitting and longest-first whole-identifier replacement, and succeeds in `--dry-run` mode with zero working-tree mutations.

## Notes & Discoveries

- `src/py/vertebra/server/` contains stale `__pycache__` files (`_responses.*.pyc`, `_route_matcher.*.pyc`) with no source `.py` files; only tracked `.py` source files appear in `move-map.json`.
- `.agents/scratch/rewrite_layout.py` expects `SymbolEntry.importer_scope` values as `"outside:<pkg>"`, `"outside_package"`, `"inside:<pkg>"`, or `"<pkg>"` (outside `<pkg>`).
- In `--dry-run` on the unmodified tree, `rewrite_layout.py` verified all 36 `ch01-server` source files exist and identified 218 files with pending rewrites across 2633 scanned files.
