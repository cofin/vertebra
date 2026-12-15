---
type: Spec
kind: Spec
parent_prd: null
parent_flow: python-module-layout
chapter_id: ch01-server
title: "Chapter 01: Move Map, AST Rewrite Script, server/, cli/, supervisor/ & Rust Strings"
description: "Create the move map data file and local AST rewrite script, reorganize server/ and cli/ modules into domain subpackages, switch external supervisor._supervisor callers to vertebra.supervisor, update Rust module strings and pyproject.toml ignores, and rebuild native extensions with make dev."
status: draft
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
last_reviewed_commit: 3af315fb
created_at: "2026-12-15T01:45:14Z"
tags:
  - python-layout
  - server
  - cli
  - supervisor
  - pyo3-strings
sources:
  - id: server-init
    resource: "repo:src/py/vertebra/server/__init__.py"
    title: "Server root lazy-export table"
  - id: server-worker-init
    resource: "repo:src/py/vertebra/server/worker/__init__.py"
    title: "Server worker package exports"
  - id: server-asgi-init
    resource: "repo:src/py/vertebra/server/_asgi/__init__.py"
    title: "ASGI protocol package exports"
  - id: server-rsgi-init
    resource: "repo:src/py/vertebra/server/_rsgi/__init__.py"
    title: "RSGI protocol package exports"
  - id: server-wsgi-init
    resource: "repo:src/py/vertebra/server/_wsgi/__init__.py"
    title: "WSGI protocol package exports"
  - id: supervisor-init
    resource: "repo:src/py/vertebra/supervisor/__init__.py"
    title: "Supervisor root lazy-export table"
  - id: supervisor-worker
    resource: "repo:src/py/vertebra/supervisor/_worker.py"
    title: "Supervisor worker subprocess entrypoint"
  - id: cli-dev
    resource: "repo:src/py/vertebra/cli/dev.py"
    title: "CLI dev command importing cli and supervisor modules"
  - id: cli-run
    resource: "repo:src/py/vertebra/cli/run.py"
    title: "CLI run command importing cli, server, and supervisor modules"
  - id: litestar-cli
    resource: "repo:src/py/vertebra/extensions/litestar/cli.py"
    title: "Litestar run command importing cli, server, and supervisor modules"
  - id: rust-asgi-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs"
    title: "Rust ASGI response finalizer importing vertebra.server._dispatch"
  - id: rust-wsgi-mount
    resource: "repo:src/rs/vertebra-py/src/wsgi/runner/mount.rs"
    title: "Rust WSGI mount importing vertebra.server._wsgi._adapter"
  - id: rust-http-main
    resource: "repo:src/rs/vertebra-http/src/main.rs"
    title: "Rust HTTP entrypoint importing vertebra.cli._logging"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Ruff per-file ignores and package configuration"
  - id: import-boundaries-test
    resource: "repo:src/py/tests/unit/test_import_boundaries.py"
    title: "Existing AST import-boundary test suite"
---

# Chapter 01: Move Map, AST Rewrite Script, `server/`, `cli/`, `supervisor/` & Rust Strings

<!-- truth: start -->
- Chapter 01 builds the move map data file (`move-map.json`) inside `.agents/bundles/specs/python-module-layout/` and the uncommitted rewrite script (`.agents/scratch/rewrite_layout.py`) used across Chapters 01 through 05.
- 34 files under `src/py/vertebra/server/` move via `git mv` into `protocols/{asgi,rsgi,wsgi}/`, `routing/`, `dispatch/`, `mounts/`, `realtime/`, and plain top-level modules (`offload.py`, `discovery.py`, `channels.py`, `loops.py`, `gil_audit.py`), with docstring-only `__init__.py` files on the five new subpackages.
- `cli/_launch.py` moves to `cli/launch.py` and `cli/_logging.py` moves to `cli/logging_setup.py`, while `supervisor/_worker.py` keeps its module path (`-m vertebra.supervisor._worker`) and external callers of `supervisor._supervisor` switch to `vertebra.supervisor`.
- Rust Python-import strings in `finalize.rs`, `mount.rs`, and `main.rs` and `pyproject.toml` per-file ignores update to the new module paths, followed by `make dev`.
- Chapter 01 finishes with zero remaining old Chapter 01 paths reported by the rewrite script, clean `ruff check`, `mypy`, `test_import_boundaries.py`, and `tests/unit/{server,cli}`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 01 starts the single-PR `src/py/vertebra` reorganization on `feat/dunder-stuff`. All 36 source files listed for Chapter 01 in the approved layout plan (`34` under `server/` and `2` under `cli/`) are present in the working tree. The three Rust import sites[^rust-asgi-finalize][^rust-wsgi-mount][^rust-http-main] and two `pyproject.toml` Ruff entries[^pyproject] were also verified present.

Two existing `__pycache__` artifacts in `src/py/vertebra/server/` (`_responses` and `_route_matcher`) have no backing `.py` source files and are ignored. Existing subpackage roots (`server/__init__.py`[^server-init], `server/worker/__init__.py`[^server-worker-init], `_asgi/__init__.py`[^server-asgi-init], `_rsgi/__init__.py`[^server-rsgi-init], `_wsgi/__init__.py`[^server-wsgi-init]) keep their public export symbols intact while updating internal import targets. Five brand-new package directories (`protocols`, `routing`, `dispatch`, `mounts`, `realtime`) receive docstring-only `__init__.py` files so importing one child module never pulls in siblings.

## 2. Requirements, Concrete Contracts & Architecture

### Alternatives Considered

| Option | Depth & Cohesion | Locality of Change | Adapter / File Count | Verdict |
| --- | --- | --- | --- | --- |
| JSON move map in spec directory + uncommitted AST/regex rewrite script + `git mv` | High: single source of truth drives moves, longest-first identifier rewrites, AST `from pkg import _mod` splitting, and zero-stale-path audits | Rewrites callers across `src/`, `tools/`, `docs/`, `.agents/`, `.github/`, and `pyproject.toml` in one pass per chapter | 1 JSON data file + 1 scratch script | Selected |
| Hand-edit imports file by file with `rg` after `git mv` | Low: manual edits risk missing string literals (`MOUNT_ENTRYPOINT_APP_PATH`, `ensure_module`) or matching `_fastpath` inside `_fastpath_core` | High churn and manual inspection across hundreds of files | 0 tooling files, high error rate | Rejected |
| Leave temporary re-export shims at old `server/_*` and `cli/_*` paths | Low: keeps cross-directory underscore imports alive and contradicts the single-PR clean-break rule | Splits migrations into two commits per module | +36 compatibility shim files | Rejected |

### Concrete Contracts

- **Move map data file (`.agents/bundles/specs/python-module-layout/move-map.json`)**:
  - JSON object with `schema_version: 1`, `entries: list[MoveEntry]`, and `symbol_entries: list[SymbolEntry]`.
  - Each `MoveEntry` is per-file (zero directory-level `git mv`; `__init__.py` files move as files and empty old directories are removed afterwards) and defines `chapter`, `kind` (`"move"` or `"merge"`), `old` (dotted module path), `new` (dotted module path), `old_file` (repo-relative path), and `new_file` (repo-relative path).
  - Each `SymbolEntry` defines `chapter`, `old_module`, `old_name`, `new_module`, and `new_name` (and optional `importer_scope` when routing out-of-package importers of a reserved-name module to a package root).
  - Chapter 01 populates all 36 `ch01-server` per-file move entries:
    - `vertebra.server._offload` -> `vertebra.server.offload`
    - `vertebra.server._discovery` -> `vertebra.server.discovery`
    - `vertebra.server._channels` -> `vertebra.server.channels`
    - `vertebra.server._loops` -> `vertebra.server.loops`
    - `vertebra.server._gil_audit` -> `vertebra.server.gil_audit`
    - `vertebra.server._protocol` -> `vertebra.server.protocols.detect`
    - `vertebra.server._asgi` -> `vertebra.server.protocols.asgi` (`__init__.py` plus all 3 kept private files `_sse.py`, `_websocket.py`, `_wire.py` and `_runner.py` -> `runner.py`, `_queues.py` -> `queues.py`, `_ws_bridge.py` -> `ws_bridge.py`)
    - `vertebra.server._rsgi` -> `vertebra.server.protocols.rsgi` (`__init__.py` plus `_adapter.py` -> `adapter.py`, `_websocket.py` -> `websocket.py`)
    - `vertebra.server._wsgi` -> `vertebra.server.protocols.wsgi` (`__init__.py` plus `_adapter.py` -> `adapter.py`, and kept private `_frameworks.py`)
    - `vertebra.server._routing` -> `vertebra.server.routing.paths`
    - `vertebra.server._fastpath_core` -> `vertebra.server.routing.compiled`
    - `vertebra.server._fastpath` -> `vertebra.server.routing.direct`
    - `vertebra.server._dispatch` -> `vertebra.server.dispatch.batch`
    - `vertebra.server._handler_spec` -> `vertebra.server.dispatch.handlers`
    - `vertebra.server._args` -> `vertebra.server.dispatch.arguments`
    - `vertebra.server._guards` -> `vertebra.server.dispatch.guards`
    - `vertebra.server._exception_policy` -> `vertebra.server.dispatch.exceptions`
    - `vertebra.server._websocket_routes` -> `vertebra.server.dispatch.websocket`
    - `vertebra.server._mounts` -> `vertebra.server.mounts.spec`
    - `vertebra.server._mount_pipeline` -> `vertebra.server.mounts.middleware`
    - `vertebra.server._vertebra_mount` -> `vertebra.server.mounts.nested`
    - `vertebra.server.worker.mounts` -> `vertebra.server.mounts.runners`
    - `vertebra.server._realtime` -> `vertebra.server.realtime.sessions`
    - `vertebra.server._webtransport` -> `vertebra.server.realtime.webtransport`
    - `vertebra.cli._launch` -> `vertebra.cli.launch`
    - `vertebra.cli._logging` -> `vertebra.cli.logging_setup`
- **Local AST & path rewrite script (`.agents/scratch/rewrite_layout.py`, git-ignored)**:
  - CLI modes: `--chapter <ch_id> --dry-run`, `--chapter <ch_id> --apply`, and `--chapter <ch_id> --check` (plus `--all-chapters --check` for final closeout).
  - In `--apply`, runs per-file `git mv` for each `"move"` entry in the target chapter whose `old_file` exists, creating parent directories and docstring-only `__init__.py` files for new subpackages (`protocols`, `routing`, `dispatch`, `mounts`, `realtime`), and removes empty old directories afterwards.
  - Rewrites `*.py`, `*.pyi`, `*.rs`, `*.md`, `*.toml`, `*.yml`, and `Makefile` across `src/`, `tools/`, `docs/`, `examples/` (when present), `.agents/`, `.github/`, and `pyproject.toml`, skipping `.agents/bundles/log.md`, `CHANGELOG.md`, `docs/changelog/index.md`, `.agents/scratch/`, `.agents/bundles/specs/python-module-layout/`, `.venv`, `.venv-ft`, `node_modules`, `site`, `src/rs/target*`, and `__pycache__`.
  - Applies `symbol_entries` via Python `ast` to `from M import ...` statements (splitting a statement when its names go to different modules) and to `M.name` string references, and rewrites `from <pkg> import <_mod>` imports via `ast` before running longest-path-first text replacement.
  - Dotted-path matching matches when an old path is not preceded by an identifier character or a dot and not followed by an identifier character, keeping a trailing `.Symbol`. It skips a match when the old path plus the next dotted component is a module in the new tree.
  - Lists every `__file__`-relative path computation in a moved file whose directory depth changed so the chapter fixes each one.
  - In `--check`, uses the exact same exclusions to report any places the rewriter would still change (exiting non-zero if any remain), and reports cross-directory underscore imports for the packages finished so far. Any leak exposed by a move is fixed in that chapter by dropping the underscore while keeping the stem (recorded in `move-map.json` and the chapter notes), or recorded as an open decision on a name clash.
- **External `supervisor._supervisor` callers & `supervisor/_worker.py`**[^supervisor-init][^supervisor-worker][^cli-dev][^cli-run][^litestar-cli]:
  - Keep `supervisor/_worker.py` and `supervisor/__init__.py` paths unchanged (`-m vertebra.supervisor._worker`).
  - Switch `cli/dev.py`, `cli/run.py`, `extensions/litestar/cli.py`, `cli/banner/renderer.py`, `build/packaging/standalone.py`, and `tools/benchmarks/realtime_fanout.py` from `vertebra.supervisor._supervisor` to `vertebra.supervisor`.
  - Keep `tests/unit/server/test_platform.py` (`_wait_or_force_stop` import) and `tests/unit/cli/test_cli_commands.py` (`monkeypatch.setattr` targets on `vertebra.supervisor._supervisor`) pointing to `_supervisor`.
- **Rust module strings & `pyproject.toml`**[^rust-asgi-finalize][^rust-wsgi-mount][^rust-http-main][^pyproject]:
  - Update `src/rs/vertebra-py/src/asgi/finalize.rs` (line 189 and inline test at line 1008) from `vertebra.server._dispatch` to `vertebra.server.dispatch.batch`.
  - Update `src/rs/vertebra-py/src/wsgi/runner/mount.rs` (line 44) from `vertebra.server._wsgi._adapter` to `vertebra.server.protocols.wsgi.adapter`.
  - Update `src/rs/vertebra-http/src/main.rs` (line 115) from `vertebra.cli._logging` to `vertebra.cli.logging_setup`.
  - Update `pyproject.toml` lines 421 and 423 (`server/_dispatch.py` -> `server/dispatch/batch.py`, `server/_vertebra_mount.py` -> `server/mounts/nested.py`) and rebuild native extensions via `make dev`.

### Non-Goals / Out-of-Scope

- Moving or renaming `server/lanes.py`, `server/platform.py`, `server/responses/`, `server/worker/{lifespan,runner,runtime}.py`, `server/_js/`, `cli/_convert/`, or `supervisor/_worker.py`.
- Any changes in `framework/`, `db/`, `storage/`, `cache/`, `testing/`, `embeddings/`, `utils/`, `build/` (beyond switching `standalone.py` from `supervisor._supervisor` to `vertebra.supervisor`), `extensions/` (beyond `litestar/cli.py`), or `agent/`.
- Adding compatibility aliases, re-export modules, or new test files.

### Failure Modes & Invariants

- **Prefix collisions during text replacement**: `_fastpath` matching inside `_fastpath_core` or `_mounts` inside `_mount_pipeline` -> prevented by sorting `(old, new)` pairs longest-first and requiring non-identifier boundaries around matched paths.
- **Unquoted string entrypoints**: `MOUNT_ENTRYPOINT_APP_PATH = "vertebra.server._mounts:app"`, `ensure_module("vertebra.server._loops")`, and Rust `pyo3::intern!(py, ...)` strings -> prevented by running dotted-path replacement across all `*.py` and `*.rs` files and rebuilding extensions via `make dev`.
- **Stale `.agents/bundles/specs/python-module-layout/` self-rewrites**: Rewrite script mutating the spec's own old->new documentation -> prevented by excluding `.agents/bundles/specs/python-module-layout/` and `.agents/scratch/` from text scanning.

## 3. Documentation & OKF Knowledge Plan

| Artifact | Action | Purpose | Task |
| --- | --- | --- | --- |
| `.agents/bundles/specs/python-module-layout/move-map.json` | Create | Authoritative Chapter 01–05 move-map data file seeded with all 36 `ch01-server` entries | `ch01:t01` |
| `.agents/scratch/rewrite_layout.py` | Create (untracked) | Reusable `git mv`, AST import splitter, longest-first identifier rewriter, and stale-path checker | `ch01:t01` |
| `.agents/bundles/knowledge/**` | Automated rewrite pass | Update `vertebra.server._*` and `vertebra.cli._*` path mentions via the rewrite script | `ch01:t02` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R1` Move map data file and uncommitted AST rewrite script | `ch01:t01` | `.agents/bundles/specs/python-module-layout/move-map.json` (plus untracked `.agents/scratch/rewrite_layout.py`) |
| `R2` `server/` and `cli/` moves, docstring-only `__init__.py`s, and package root updates | `ch01:t02` | `server/__init__.py`, `server/worker/__init__.py`, `server/{protocols,routing,dispatch,mounts,realtime}/__init__.py` (plus script-driven `git mv` and caller rewrites) |
| `R2` Switch external `supervisor._supervisor` callers to `vertebra.supervisor` | `ch01:t03` | `cli/dev.py`, `cli/run.py`, `extensions/litestar/cli.py`, `cli/banner/renderer.py`, `build/packaging/standalone.py`, `tools/benchmarks/realtime_fanout.py`, `tests/integration/server/{conftest,test_realtime_ingress}.py` |
| `R2`, `R10` Rust import strings, `pyproject.toml`, `make dev`, stale-path check, and unit suites | `ch01:t04` | `finalize.rs`, `mount.rs`, `main.rs`, `pyproject.toml`, `test_import_boundaries.py` |

## 5. Implementation Plan

- [x] [b5fe7c2] `ch01:t01` — Create `move-map.json` with all 36 `ch01-server` rows and build `.agents/scratch/rewrite_layout.py` (tasks/t01-move-map-and-rewrite-script.md)
- [x] [b5fe7c2] `ch01:t02` — Execute `rewrite_layout.py --chapter ch01-server --apply`, create docstring-only subpackage `__init__.py` files, and update `server` package roots (tasks/t02-move-server-cli-and-init-exports.md)
- [x] [b5fe7c2] `ch01:t03` — Switch external `vertebra.supervisor._supervisor` importers to `vertebra.supervisor` while keeping `supervisor/_worker.py` intact (tasks/t03-switch-supervisor-external-callers.md)
- [x] [b5fe7c2] `ch01:t04` — Finalize Rust module strings and `pyproject.toml` ignores, rebuild with `make dev`, verify zero old paths, and pass Chapter 01 checks (tasks/t04-rust-strings-pyproject-and-verify.md)

### Chapter Check

```bash
make dev && uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch01-server --check && uv run --no-sync ruff check src/py tools && uv run --no-sync mypy src/py/vertebra tools && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/server src/py/tests/unit/cli -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 01 (`ch01-server`) is `state: planned` and ready to start on `feat/dunder-stuff`. All four tasks execute in sequence (`ch01:t01` -> `ch01:t02` -> `ch01:t03` -> `ch01:t04`), seeding the move map and rewrite script before moving `server/` and `cli/` modules, updating `supervisor._supervisor` callers, rebuilding the Rust extensions with `make dev`, and passing the Chapter 01 verification suite.
