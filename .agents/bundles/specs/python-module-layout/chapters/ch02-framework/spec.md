---
type: Spec
kind: Spec
parent_prd: null
parent_flow: python-module-layout
chapter_id: ch02-framework
title: "Chapter 02: framework/ Domain Subpackages & Leak Cleanup"
description: "Group flat framework/ modules into routing/, frontend/, realtime/, and queues/backends/, remove directory-escaping underscores, merge middleware/pipeline.py, update lazy exports and __file__-relative depths in vite.py and dev.py, and verify zero remaining old paths."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch01-server
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
last_reviewed_commit: 9db98521
created_at: "2026-12-15T01:43:09Z"
tags:
  - python-layout
  - framework
  - domain-subpackages
  - lazy-exports
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/spec.md"
    title: "Python package layout reorganization root specification"
  - id: framework-init
    resource: "repo:src/py/vertebra/framework/__init__.py"
    title: "Framework root package lazy-export table"
  - id: vertebra-init
    resource: "repo:src/py/vertebra/__init__.py"
    title: "Top-level package lazy-export resolver"
  - id: middleware-pipeline
    resource: "repo:src/py/vertebra/framework/middleware/_pipeline.py"
    title: "Middleware chain compiler module"
  - id: middleware-types
    resource: "repo:src/py/vertebra/framework/middleware/_types.py"
    title: "Middleware protocol and type aliases module"
  - id: middleware-init
    resource: "repo:src/py/vertebra/framework/middleware/__init__.py"
    title: "Middleware package lazy-export table"
  - id: queues-init
    resource: "repo:src/py/vertebra/framework/queues/__init__.py"
    title: "Queues package lazy-export table"
  - id: queues-backends
    resource: "repo:src/py/vertebra/framework/queues/backends.py"
    title: "Aggregated queue backend exports and SharedQueueBackend"
  - id: framework-vite
    resource: "repo:src/py/vertebra/framework/vite.py::get_vertebra_client_path"
    title: "Vite helper resolving bundled client path relative to __file__"
  - id: framework-dev
    resource: "repo:src/py/vertebra/framework/dev.py::_CLIENT_SRC"
    title: "Dev middleware resolving client source path relative to __file__"
  - id: framework-app-tests
    resource: "repo:src/py/tests/unit/framework/test_app.py"
    title: "Framework application and lazy-submodule unit tests"
  - id: framework-vite-tests
    resource: "repo:src/py/tests/unit/framework/test_vite.py"
    title: "Framework Vite client path unit tests"
  - id: framework-dev-tests
    resource: "repo:src/py/tests/unit/framework/test_dev_middleware.py"
    title: "Framework dev middleware unit tests"
  - id: import-boundaries-test
    resource: "repo:src/py/tests/unit/test_import_boundaries.py"
    title: "Permanent AST import-boundary tests"
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Ruff per-file lint rules"
---

# Chapter 02: `framework/` Domain Subpackages & Leak Cleanup

<!-- truth: start -->
- Chapter 02 runs sequentially after `ch01-server`, appends all `framework/` moves to the Chapter 01 move map, scaffolds docstring-only `__init__.py` files for `routing/`, `frontend/`, `realtime/`, and `queues/backends/`, and runs the Chapter 01 AST rewrite script.
- Top-level renames (`config.py`, `exceptions.py`, `plugins.py`, `store_utils.py`, `expiring_store.py`) and subpackage renames across `di/`, `params/`, `middleware/`, `security/` (including `security/plugin/`), and `queues/identity.py` remove directory-escaping underscores while leaving directory-private files (`_welcome.py`, `_openapi_pydantic.py`, `di/_context.py`, `params/{_layers,_multipart}.py`, `queues/_asgi.py`, `security/_refresh_stores.py`, `auth/_common.py`, `inertia/_*.py`, `ssr/_*.py`) and `stores.py` intact.
- `middleware/_types.py` and `middleware/_pipeline.py` merge in dependency order into `middleware/pipeline.py`, and lazy-export tables in `vertebra/__init__.py`, `vertebra/framework/__init__.py`, `middleware/__init__.py`, and `queues/__init__.py` update to the new module targets while keeping root imports working.
- `framework/assets/` stays at its current path for `framework/_welcome.py`. Moving `vite.py` and `dev.py` one directory deeper into `framework/frontend/` updates their `__file__`-relative paths (`get_vertebra_client_path` and `_CLIENT_SRC`) with unit test coverage, `test_app.py` updates lazy submodule resolution assertions, `pyproject.toml` updates `framework/di/core.py`, and `test_import_boundaries.py` updates the Valkey queue boundary check path.
- Chapter 02 closes with zero remaining old `framework/` paths and zero cross-directory underscore leaks reported by the rewrite script, and green `ruff check`, `mypy`, `test_import_boundaries.py`, and `src/py/tests/unit/framework` runs.
<!-- truth: end -->

## 1. Specification, Context & Provenance

`src/py/vertebra/framework/` currently mixes 29 top-level modules across core config, routing, frontend integrations, and realtime subsystems, while 20+ underscore-prefixed modules inside `framework/`, `di/`, `params/`, `middleware/`, `security/`, and `queues/` are imported across directory boundaries[^root-spec]. Chapter 02 executes Requirement `R3` and the Chapter 02 verification checks of `R10` from the root specification[^root-spec] in four sequential tasks on `feat/dunder-stuff`.

Every source file and directory named in the approved layout plan for `framework/` was verified present on disk prior to planning. No behavior changes, compatibility aliases, or re-export shims are introduced; package-root lazy exports on `vertebra`[^vertebra-init], `vertebra.framework`[^framework-init], `vertebra.framework.middleware`[^middleware-init], and `vertebra.framework.queues`[^queues-init] preserve existing public root imports.

## 2. Requirements, Concrete Contracts & Architecture

### Alternatives Considered

| Option | Module Depth | Locality of Change | Adapter / File Count | Verdict |
| --- | --- | --- | --- | --- |
| Group into `routing/`, `frontend/`, `realtime/`, and `queues/backends/` with docstring-only `__init__.py` files, merge `middleware/pipeline.py`, and keep existing root lazy exports[^framework-init][^middleware-pipeline] | High: each domain subpackage groups cohesive modules without eager import side effects, and `middleware/pipeline.py` removes the 29-line `_types.py` fragment[^middleware-types] | Reuses Chapter 01 move map and AST rewrite script; hand-edits limited to 4 new `__init__.py` files, `middleware/pipeline.py`, root lazy-export tables, `__file__` depth updates in `vite.py`[^framework-vite] and `dev.py`[^framework-dev], and unit tests | 4 new domain packages, 1 merged `pipeline.py`, 0 compatibility shims | Selected |
| Rename underscore modules in place at `framework/` top level without adding `routing/`, `frontend/`, `realtime/`, or `queues/backends/` | Low: leaves 29 unrelated modules and 11 queue backend files mixed in flat directories | Fewer directory moves, but preserves flat layout clutter and delays subpackage separation | 0 new packages, retains flat `framework/` and `queues/` layouts | Rejected |
| Expose full re-export tables in `routing/__init__.py`, `frontend/__init__.py`, `realtime/__init__.py`, and `queues/backends/__init__.py` | Medium: duplicates export maintenance across `framework/__init__.py` and child packages and risks eager sibling imports | Adds 4 extra `__getattr__` tables on top of `framework/__init__.py` and `queues/__init__.py` | +4 lazy/eager export surfaces | Rejected |

### Concrete Contracts

- **Move map & whole-file moves (`ch02:t01`)**:
  - Append all Chapter 02 `vertebra.framework.*` dotted-path mappings to the Chapter 01 move map before running the AST rewrite script.
  - Top-level renames: `_config.py` -> `config.py`, `_exceptions.py` -> `exceptions.py`, `_plugins.py` -> `plugins.py`, `_store_utils.py` -> `store_utils.py`, `_expiry.py` -> `expiring_store.py`.
  - `framework/routing/` (docstring-only `__init__.py`): `_router.py` -> `routing/router.py`, `_websocket.py` -> `routing/websocket.py`, `procedures.py` -> `routing/procedures.py`, `_negotiation.py` -> `routing/negotiation.py`, `_cache.py` -> `routing/response_cache.py`.
  - `framework/frontend/` (docstring-only `__init__.py`): `vite.py`, `static.py`, `htmx.py`, `fragments.py`, `dev.py`, `inertia/`, and `ssr/` move per-file under `framework/frontend/`, preserving `inertia/_*.py` and `ssr/_*.py` inside their subdirectories and removing empty old directories afterwards. `framework/assets/` stays in place.
  - `framework/realtime/` (docstring-only `__init__.py`): `live.py` -> `realtime/live.py`, `channels.py` -> `realtime/channels.py`, `realtime_auth.py` -> `realtime/auth.py`.
  - `framework/di/`, `framework/params/`, `framework/middleware/`, `framework/security/`:
    - `di/_core.py` -> `di/core.py`, `di/_registry.py` -> `di/registry.py`.
    - `params/_declaration.py` -> `params/declaration.py`, `params/_markers.py` -> `params/markers.py`, `params/_request.py` -> `params/request.py`.
    - `middleware/_builtin.py` -> `middleware/builtin.py`, `middleware/_config.py` -> `middleware/config.py`, and `_types.py` + `_pipeline.py` -> `middleware/pipeline.py` (mapped as two old paths to one new path).
    - `security/_config.py`, `_crypto.py`, `_policy.py`, `_principal.py`, `_surface.py` -> plain names without leading underscore; `security/_plugin/` -> `security/plugin/`.
  - `framework/queues/` and `framework/queues/backends/` (docstring-only `__init__.py`):
    - `queues/backends.py`[^queues-backends] -> `queues/backends/core.py`.
    - `queues/{memory,oracle,postgres,redis,valkey,spanner,sqlite}.py` -> `queues/backends/<engine>.py`.
    - `queues/{_resp,_sql,_shm_ops}.py` -> `queues/backends/{resp,sql,shm}.py`.
    - `queues/_identity.py` -> `queues/identity.py`.
- **Merged `middleware/pipeline.py` (`ch02:t02`)**:
  - Combine `middleware/_types.py`[^middleware-types] first (`NextHandler`, `MiddlewareProtocol`, `MiddlewareCallable`, `MiddlewareInput`) and `middleware/_pipeline.py`[^middleware-pipeline] second (`compile_middleware_chain`, `_wrap_middleware`) into `src/py/vertebra/framework/middleware/pipeline.py`, deduplicating `TYPE_CHECKING` and `collections.abc` imports and merging `__all__` once. Remove `middleware/_types.py` and `middleware/_pipeline.py` after merging.
  - Update `src/py/vertebra/framework/middleware/__init__.py`[^middleware-init] (`TYPE_CHECKING`, `__lazy_modules__`, `_EXPORT_MAP`) so all symbols map to `builtin`, `config`, and `pipeline`.
- **Root and subpackage lazy-export tables (`ch02:t03`)**:
  - Update `src/py/vertebra/framework/__init__.py`[^framework-init] `TYPE_CHECKING`, `__lazy_modules__`, and `_EXPORT_MAP` so moved symbols and submodule entries (`channels`, `htmx`, `inertia`, `live`, `procedures`, `realtime_auth`, `ssr`, `static`, `vite`) resolve to their new `routing.*`, `frontend.*`, `realtime.*`, `config`, `exceptions`, and `plugins` targets.
  - Update `src/py/vertebra/__init__.py`[^vertebra-init] `__getattr__` lazy imports for `_CACHE_EXPORTS`, `_CONFIG_EXPORTS`, `_EXCEPTION_EXPORTS`, `_PLUGIN_EXPORTS`, `_ROUTER_EXPORTS`, `_WEBSOCKET_EXPORTS`, and `_PROCEDURE_EXPORTS`.
  - Update `src/py/vertebra/framework/queues/__init__.py`[^queues-init] `TYPE_CHECKING` and `_EXPORT_MAP` so `SharedQueueBackend` resolves from `vertebra.framework.queues.backends.core`, engine backends resolve from `vertebra.framework.queues.backends.<engine>`, `AsyncRESPStreamClient`/`SyncRESPStreamClient` resolve from `vertebra.framework.queues.backends.resp`, and identity helpers resolve from `vertebra.framework.queues.identity`.
- **`__file__`-relative paths, lint config, boundary test & verification (`ch02:t04`)**:
  - Update `src/py/vertebra/framework/frontend/vite.py`[^framework-vite] `get_vertebra_client_path` from `Path(__file__).resolve().parent.parent` to `Path(__file__).resolve().parents[2]`, and add fallback test coverage in `src/py/tests/unit/framework/test_vite.py`[^framework-vite-tests].
  - Update `src/py/vertebra/framework/frontend/dev.py`[^framework-dev] `_CLIENT_SRC` from `Path(__file__).resolve().parents[3]` to `Path(__file__).resolve().parents[4]`, and add path-resolution test coverage in `src/py/tests/unit/framework/test_dev_middleware.py`[^framework-dev-tests].
  - Fix any other `__file__`-relative path computations reported by `rewrite_layout.py` for moved Chapter 02 files whose directory depth changed.
  - Update `test_framework_package_lazy_submodule_exports` in `src/py/tests/unit/framework/test_app.py`[^framework-app-tests] so `"realtime_auth"` resolves to `vertebra.framework.realtime.auth` and `"vite"` resolves to `vertebra.framework.frontend.vite`.
  - Verify `pyproject.toml`[^pyproject] (`src/py/vertebra/framework/di/core.py`, leaving `src/py/vertebra/framework/assets/*` unchanged) and `src/py/tests/unit/test_import_boundaries.py`[^import-boundaries-test] (`src/py/vertebra/framework/queues/backends/valkey.py` and `vertebra.framework.queues.backends.redis`), run `ruff check --fix` to merge duplicate caller import lines, confirm zero old paths and zero cross-directory underscore leaks via the rewrite script, and pass the Chapter 02 verification commands.

### Non-Goals

- Moving `framework/assets/`, `stores.py`, `sessions.py`, `security/sessions.py`, `telemetry/plugin.py`, or any directory-private module (`_welcome.py`, `_openapi_pydantic.py`, `di/_context.py`, `params/_layers.py`, `params/_multipart.py`, `queues/_asgi.py`, `security/_refresh_stores.py`, `auth/_common.py`, `inertia/_*.py`, `ssr/_*.py`).
- Splitting `framework/security/` beyond in-place underscore removal or adding compatibility aliases.
- Modifying `db/`, `storage/`, `extensions/`, `agent/`, or creating new test files.

### Failure Modes

- **Prefix collision on `queues.backends`**: `vertebra.framework.queues.backends` -> `vertebra.framework.queues.backends.core` shares a dotted prefix with the new `vertebra.framework.queues.backends.<engine>` package. The rewrite script matches an old dotted path when not preceded by an identifier character or dot and not followed by an identifier character, keeping a trailing `.Symbol`. It skips a match when the old path plus the next dotted component is a module in the new tree, leaving `vertebra.framework.queues.backends.memory` alone while rewriting `vertebra.framework.queues.backends.SharedQueueBackend` to `vertebra.framework.queues.backends.core.SharedQueueBackend`.
- **`__file__`-relative depth drift**: Moving `vite.py` and `dev.py` one directory deeper breaks `Path(__file__).resolve().parent.parent` and `parents[3]` outside the repo-root fallback; `ch02:t04` updates both depths and adds explicit fallback tests in `test_vite.py`[^framework-vite-tests] and `test_dev_middleware.py`[^framework-dev-tests].
- **Dynamic submodule import test**: `test_app.py`[^framework-app-tests] checks `getattr(framework_pkg, name) is importlib.import_module(f"vertebra.framework.{name}")`, which breaks for `"realtime_auth"` and `"vite"` unless updated to map those two exports to their new modules.
- **Dynamic string `ensure_module` calls**: `security/plugin/core.py` passes `"vertebra.framework.security._plugin.token_routes"` as a string literal, and `queues/service/enqueue.py` maps queue schemes to dotted backend class strings; both are covered by the rewrite script's `*.py` string pass and verified by the zero-old-path check.

## 3. Documentation & OKF Knowledge Plan

| Artifact | Action | Purpose | Owning Task |
| --- | --- | --- | --- |
| `docs/` and `.agents/` `vertebra.framework.*` references | Automated rewrite | Rewrite old `framework/` module and file paths via the Chapter 01 AST rewrite script (`ch06:t02` and `ch06:t03` author the final changelog table and OKF layout updates) | `ch02:t01` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests | Verification |
| --- | --- | --- | --- |
| `R3` Move map rows, subpackage `__init__.py` files (`routing`, `frontend`, `realtime`), and AST rewrite pass | `ch02:t01` | `routing/__init__.py`, `frontend/__init__.py`, `realtime/__init__.py` (plus move map and script-rewritten files) | Script zero-old-path check on moved modules |
| `R3` Hand-merge `middleware/pipeline.py`, update `middleware/__init__.py`, scaffold `queues/backends/__init__.py` | `ch02:t02` | `middleware/pipeline.py`, `middleware/__init__.py`, `queues/backends/__init__.py` | `ruff check` and `mypy` on `middleware` and `queues/backends` |
| `R3` Update lazy-export tables on `vertebra`, `vertebra.framework`, and `vertebra.framework.queues` | `ch02:t03` | `vertebra/__init__.py`, `framework/__init__.py`, `queues/__init__.py` | `ruff check` and `mypy` on root and framework exports |
| `R3`, `R10` Update `__file__` depths in `vite.py` and `dev.py`, update `test_app.py`, `test_vite.py`, `test_dev_middleware.py`, `test_import_boundaries.py`, verify `pyproject.toml`, and run Chapter 02 suite | `ch02:t04` | `framework/frontend/{vite,dev}.py`, `tests/unit/framework/{test_app,test_vite,test_dev_middleware}.py`, `tests/unit/test_import_boundaries.py` | `ruff check src/py tools`, `mypy src/py/vertebra tools`, `test_import_boundaries.py`, `tests/unit/framework` |

## 5. Implementation Plan

- [x] [ed33e76] `ch02:t01` — Append Chapter 02 `framework/` rows to the Chapter 01 move map, create docstring-only `__init__.py` files for `routing/`, `frontend/`, and `realtime/`, and run the AST rewrite script (`tasks/t01-move-map-and-subpackage-moves.md`)
- [x] [ed33e76] `ch02:t02` — Hand-merge `middleware/_types.py` and `middleware/_pipeline.py` into `middleware/pipeline.py`, update `middleware/__init__.py`, and create docstring-only `queues/backends/__init__.py` (`tasks/t02-middleware-merge-and-package-inits.md`)
- [x] [ed33e76] `ch02:t03` — Update lazy-export tables and `TYPE_CHECKING` imports in `vertebra/__init__.py`, `framework/__init__.py`, and `framework/queues/__init__.py` (`tasks/t03-framework-and-queues-lazy-exports.md`)
- [x] [ed33e76] `ch02:t04` — Update `__file__`-relative paths in `vite.py` and `dev.py`, update framework and import-boundary tests, verify `pyproject.toml` and zero old paths, and run the Chapter 02 checks (`tasks/t04-relative-paths-boundary-and-verify.md`)

### Chapter Verification

```bash
uv run --no-sync ruff check src/py tools
uv run --no-sync mypy src/py/vertebra tools
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short
uv run --no-sync pytest src/py/tests/unit/framework -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 02 is `status: draft` and `state: planned`, waiting on `ch01-server`. All four sequential tasks (`ch02:t01` -> `ch02:t02` -> `ch02:t03` -> `ch02:t04`) are ready for single-worker execution on `feat/dunder-stuff`.
