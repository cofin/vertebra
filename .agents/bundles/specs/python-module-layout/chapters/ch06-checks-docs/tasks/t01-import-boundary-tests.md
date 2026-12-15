---
type: Task
id: "ch06:t01"
chapter_id: ch06-checks-docs
title: "Add directory-private underscore and upward-import checks to test_import_boundaries.py"
description: "Extend src/py/tests/unit/test_import_boundaries.py with test_underscore_modules_private_to_directory and test_top_level_packages_do_not_import_upward after Chapter 05 moves land."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/tests/unit/test_import_boundaries.py:1-121"
  - "src/py/tests/unit/test_import_boundaries.py::_iter_imported_targets"
  - "src/py/vertebra/typing.py:1-60"
files: []
tests:
  - src/py/tests/unit/test_import_boundaries.py
estimated_loc: 150
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: c2662fbd
sources:
  - id: ch06-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch06-checks-docs/spec.md"
    title: "Chapter 06 specification"
  - id: import-boundaries-test
    resource: "repo:src/py/tests/unit/test_import_boundaries.py::_iter_imported_targets"
    title: "Existing AST and subprocess import-boundary tests"
  - id: typing-facade
    resource: "repo:src/py/vertebra/typing.py"
    title: "Public typing facade restricting vertebra._typing"
tags:
  - python-layout
  - import-boundaries
  - testing
completed_at: 2026-12-15T05:31:39Z
blocked_reason: null
---

# `ch06:t01` — Add directory-private underscore and upward-import checks to `test_import_boundaries.py`

## Objective & Scope Boundary

Add two permanent AST boundary test functions (`test_underscore_modules_private_to_directory` and `test_top_level_packages_do_not_import_upward`) to `src/py/tests/unit/test_import_boundaries.py`[^import-boundaries-test] per Chapter 06[^ch06-spec]. Do not create new test files or modify any `src/py/vertebra/` production modules.

## Bounded Read Manifest

- `src/py/tests/unit/test_import_boundaries.py:1-121` — Existing test functions, `_REPO_ROOT`, `_EXTENSION_HOSTS`, `_iter_imported_targets`, and `_find_forbidden_imports`.
- `src/py/vertebra/typing.py:1-60` — Public typing facade[^typing-facade] importing `vertebra._typing`.

## Symbol & Signature Contracts

- `_RESERVED_INTERNAL_MODULES: frozenset[str] = frozenset({"_sync", "_async", "_common", "_typing"})`
- `_EXTENSION_STUBS: frozenset[str]` — Root native extension modules (`_vertebra`, `_storage`, `_bundler`, `_bigquery`, `_databricks`, `_db2`, `_duckdb`, `_mongodb`, `_mssql`, `_mysql`, `_oracle`, `_postgres`, `_redis`, `_spanner`, `_sqlite`, `_sybase`, `_valkey`, `_vertebra_shmcache`) exempt from underscore-privacy checks and ranked `0`.
- `_PACKAGE_LAYER_RANK: dict[str, int]` — Exact ranking from the approved layout plan:
  - `8`: `cli`, `supervisor`
  - `7`: `extensions`
  - `6`: `agent`, `build`, `testing`
  - `5`: `framework`, `server`
  - `4`: `cache`, `embeddings`
  - `3`: `db`
  - `2`: `storage`, `telemetry`, `wasm`
  - `1`: `utils`
  - `0`: `typing`, `_typing` (plus `_EXTENSION_STUBS`)
- `_NEUTRAL_SERVER_PREFIXES: tuple[str, ...]` = `("vertebra.server.protocols", "vertebra.server.routing", "vertebra.server.offload", "vertebra.server.discovery", "vertebra.server.channels", "vertebra.server.loops", "vertebra.server.gil_audit")`
- `_UPWARD_IMPORT_ALLOWLIST: frozenset[tuple[str, str]]` — The set of `(importing module, imported top-level package)` pairs reported on the finished post-Chapter 05 tree. Every pair comes from the layering table of the approved layout plan or the Notes section below (which adds `extensions.{alchemy,litestar,sqlspec}.cli` importing `cli` and `supervisor`):
  - `("vertebra.utils.sync_tools", "server")`
  - `("vertebra.typing", "utils")`
  - `("vertebra.telemetry.logger", "server")`
  - `("vertebra.telemetry.plugin", "framework")`
  - `("vertebra.embeddings._broker", "server")`
  - `("vertebra.embeddings._remote", "extensions")`
  - `("vertebra.framework.stores", "extensions")`
  - `("vertebra.framework.security.sessions", "extensions")`
  - `("vertebra.framework.security.revocation", "extensions")`
  - `("vertebra.framework.security._refresh_stores", "extensions")`
  - `("vertebra.framework.frontend.vite", "build")`
  - `("vertebra.framework.frontend.static", "build")`
  - `("vertebra.framework.frontend.fragments", "build")`
  - `("vertebra.framework.frontend.inertia", "build")`
  - `("vertebra.framework.frontend.ssr", "build")`
  - `("vertebra.framework.frontend.dev", "build")`
  - `("vertebra.framework.openapi", "build")`
  - `("vertebra.server.worker.lifespan", "extensions")`
  - `("vertebra.agent.a2a.grpc_routes", "extensions")`
  - `("vertebra.agent.plugin", "extensions")`
  - `("vertebra.extensions.alchemy.cli", "cli")`
  - `("vertebra.extensions.litestar.cli", "cli")`
  - `("vertebra.extensions.litestar.cli", "supervisor")`
  - `("vertebra.extensions.sqlspec.cli", "cli")`
  - `("vertebra.framework.openapi", "server")`
  - `("vertebra.framework.queues", "server")`
  - `("vertebra.framework.queues._asgi", "server")`
  - `("vertebra.framework.queues.plugin", "server")`
  - `("vertebra.framework.email.plugin", "server")`
  - `("vertebra.framework.exceptions", "server")`
  - `("vertebra.framework.problem_details", "server")`
  - `("vertebra.server.protocols.asgi.ws_bridge", "framework")`
- `_module_name_for_path(py_file: Path) -> str` — Converts `py_file` under `_REPO_ROOT / "src/py"` into a dotted module name, stripping trailing `.__init__` so package `__init__.py` files match `vertebra.framework.frontend.inertia` and `vertebra.framework.queues`.
- `_resolve_underscore_module_targets(target: str) -> list[Path]` — Given an imported dotted name under `vertebra.` (`from M import n` counts `M` and also `M.n` when `M.n` is a module), inspects module-level, nested, and `TYPE_CHECKING` imports. Returns each path component that starts with a single underscore (excluding dunders `__*__` and `_EXTENSION_STUBS`) and resolves to a `.py` file or `__init__.py` package directory in `src/py/vertebra`.
- `def test_underscore_modules_private_to_directory() -> None` — Scans every `.py` file under `src/py/vertebra` via `_iter_imported_targets(py_file)` and applies the directory-privacy rule to each single-underscore module or package component. Imports are allowed from the same directory, from inside that underscore package itself, or for `_sync.py`/`_async.py`/`_common.py`/`_typing.py` from anywhere in the same top-level package or same extension under `extensions/` (with `vertebra._typing` restricted to `src/py/vertebra/typing.py`), asserting `violations == []`.
- `def test_top_level_packages_do_not_import_upward() -> None` — Collects all `.py` files under `src/py/vertebra`, skips `src/py/vertebra/__init__.py` and `src/py/vertebra/__main__.py`, maps importer and target top-level packages via `_PACKAGE_LAYER_RANK`, enforces both upward ordering and the rank-5 neutral `server` boundary outside `_UPWARD_IMPORT_ALLOWLIST`, and asserts `violations == []`.

## Edge Cases & Error Semantics

- **Symbol vs module disambiguation**: `from vertebra.framework.app import _private_helper` counts `vertebra.framework.app` and checks whether `vertebra.framework.app._private_helper` is a module or package on disk. Because `_private_helper` is a symbol inside a public module rather than a `.py` file or package directory, it is not flagged.
- **Same-directory and inside-package imports**: An underscore module or package is private to the directory that contains it. An import is allowed when the importing file is in that same directory or inside that underscore package itself (so `src/py/vertebra/agent/mcp/_core/` stays valid because its importers are `agent/mcp/*.py` and its own members).
- **Reserved internal modules**: `_sync.py`, `_async.py`, `_common.py`, and `_typing.py` may also be imported from anywhere inside the same top-level package (`vertebra.<pkg>`) or the same extension under `vertebra.extensions.<ext>`. Root `vertebra._typing` remains restricted to `src/py/vertebra/typing.py`.
- **Root dunder entrypoints**: `test_top_level_packages_do_not_import_upward` skips `src/py/vertebra/__init__.py` and `src/py/vertebra/__main__.py` before checking `_PACKAGE_LAYER_RANK`.
- **Neutral `server` boundary**: At rank 5, modules matching `_NEUTRAL_SERVER_PREFIXES` never import `vertebra.framework`, and `vertebra.framework` modules importing `vertebra.server` may import only targets matching `_NEUTRAL_SERVER_PREFIXES`, unless `(importer_module, target_top_level_pkg)` is in `_UPWARD_IMPORT_ALLOWLIST`.
- **Unmapped top-level packages**: If any non-root `.py` file belongs to a top-level package missing from `_PACKAGE_LAYER_RANK`, `test_top_level_packages_do_not_import_upward` fails explicitly so new packages cannot bypass layering.
- **No inline `#` comments**: All helper docstrings use Google style with zero inline `#` comments, matching Ruff and `review-python-framework` rules.

## Public-Seam Test Blueprint

- Verify `test_underscore_modules_private_to_directory` passes cleanly on the post-Chapter 05 `src/py/vertebra` tree, and verify with a temporary isolated invocation of `_resolve_underscore_module_target` / `_is_allowed_underscore_import` during development (leaving zero extra files behind) that cross-directory `_foo.py` imports are flagged while same-package `_sync.py` imports pass.
- Verify `test_top_level_packages_do_not_import_upward` asserts `violations == []` across all post-Chapter 05 top-level packages and prints `rel:lineno: rendered (importer -> target)` on failure.

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/test_import_boundaries.py
uv run --no-sync mypy src/py/tests/unit/test_import_boundaries.py
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short
```

## Acceptance Criteria

- Both `test_underscore_modules_private_to_directory` and `test_top_level_packages_do_not_import_upward` exist in `src/py/tests/unit/test_import_boundaries.py` with strict PEP 585/604 types and zero inline `#` comments.
- No new test files exist anywhere under `src/py/tests/`.
- `ruff check`, `mypy`, and `pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short` exit `0`.

## Notes & Discoveries

- Every rank in `_PACKAGE_LAYER_RANK` and `_NEUTRAL_SERVER_PREFIXES` comes from the approved layout plan. `_UPWARD_IMPORT_ALLOWLIST` contains the pairs from the approved layout plan's layering table plus `extensions.alchemy.cli`, `extensions.litestar.cli`, and `extensions.sqlspec.cli` importing `cli` and `supervisor` (existing CLI plugin entrypoints).
