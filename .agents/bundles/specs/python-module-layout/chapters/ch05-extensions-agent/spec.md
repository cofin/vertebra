---
type: Spec
kind: Spec
parent_prd: null
parent_flow: python-module-layout
chapter_id: ch05-extensions-agent
title: "Chapter 05: extensions/ & agent/ Alignment"
description: "Rename extensions/_web/, extensions/_storage_common.py, extensions/sqlspec/ shared modules and proxy/provider splits, plus agent/_lazy.py, agent/core/ leaks, and two agent/mcp/ modules without behavior changes."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch04-support
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
last_reviewed_commit: 9db98521
created_at: "2026-12-15T01:50:16Z"
tags:
  - python-layout
  - extensions
  - sqlspec
  - agent
  - mcp
sources:
  - id: web-init
    resource: "repo:src/py/vertebra/extensions/_web/__init__.py"
    title: "Framework-neutral web helper package becoming extensions/web"
  - id: storage-common
    resource: "repo:src/py/vertebra/extensions/_storage_common.py"
    title: "Shared ORM/SQLSpec storage helper becoming extensions/storage_common.py"
  - id: sqlspec-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/__init__.py"
    title: "SQLSpec extension root lazy-export table"
  - id: sqlspec-adk-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/_adk/__init__.py"
    title: "SQLSpec shared ADK store base package becoming sqlspec/adk"
  - id: sqlspec-driver-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/__init__.py"
    title: "SQLSpec shared driver base package becoming sqlspec/driver"
  - id: sqlspec-adapters-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/__init__.py"
    title: "SQLSpec adapters lazy-export table referencing _driver"
  - id: sqlspec-proxy-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/proxy/__init__.py"
    title: "SQLSpec proxy package exports"
  - id: sqlspec-provider-init
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/__init__.py"
    title: "SQLSpec provider package exports"
  - id: sqlspec-reconcile
    resource: "repo:src/py/vertebra/extensions/sqlspec/_reconcile.py"
    title: "SQLSpec shared adapter schema reconciler factory"
  - id: agent-init
    resource: "repo:src/py/vertebra/agent/__init__.py"
    title: "Agent root lazy-export table importing agent._lazy"
  - id: agent-lazy
    resource: "repo:src/py/vertebra/agent/_lazy.py"
    title: "Agent lazy-export helper becoming agent/lazy.py"
  - id: agent-core-async
    resource: "repo:src/py/vertebra/agent/core/_async.py"
    title: "Awaitable and stream cleanup helpers becoming agent/core/awaitables.py"
  - id: fastapi-plugin-tests
    resource: "repo:src/py/tests/unit/extensions/fastapi/test_plugin.py"
    title: "FastAPI plugin subprocess import tests"
  - id: adapter-contract-tests
    resource: "repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py"
    title: "SQLSpec adapter contract tests importing _driver dynamically"
  - id: sqlspec-driver-tests
    resource: "repo:src/py/tests/unit/extensions/sqlspec/test_driver.py"
    title: "SQLSpec driver and isolation subprocess tests"
  - id: extensions-import-boundaries
    resource: "repo:src/py/tests/unit/extensions/test_import_boundaries.py"
    title: "SQLSpec adapter isolation boundary tests"
---

# Chapter 05: `extensions/` & `agent/` Alignment

<!-- truth: start -->
- Chapter 05 runs after Chapter 04 (`ch04-support`) on branch `feat/dunder-stuff`, appending all 35 `extensions/` and `agent/` file move entries from the approved layout plan to `.agents/bundles/specs/python-module-layout/move-map.json` and running `.agents/scratch/rewrite_layout.py --chapter ch05-extensions-agent --apply`.
- Under `extensions/`, `_web/` moves to `web/`, `_storage_common.py` moves to `storage_common.py`, `sqlspec/_adk/` moves to `sqlspec/adk/` with `_adk/_exec.py` becoming `adk/_common.py`, `sqlspec/_driver/` moves to `sqlspec/driver/`, `sqlspec/{_leases,_litestar,_reconcile,_statement}.py` drop their leading underscores, `sqlspec/proxy/{sync,async_driver,base}.py` become `proxy/{_sync,_async,_common}.py`, and `sqlspec/provider/_base.py` becomes `provider/_common.py`.
- Under `agent/`, `_lazy.py` becomes `lazy.py`, `core/_async.py` becomes `core/awaitables.py`, `core/{_validation,_stream_host}.py` become `core/{validation,stream_host}.py`, and `mcp/{_catalog_pages,_sse_text}.py` become `mcp/{catalog_pages,sse_text}.py` while `agent/mcp/_core/` and the rest of `agent/mcp/` stay as they are.
- Existing lazy-export tables in `extensions/sqlspec/`, `extensions/sqlspec/adapters/`, `extensions/sqlspec/proxy/`, `extensions/sqlspec/provider/`, `agent/`, and seven `agent/*/` subpackages preserve every public root export with zero compatibility aliases, and `src/py/tests/unit/extensions/test_import_boundaries.py` updates its adapter-core check to match `vertebra.extensions.sqlspec.driver`.
- Chapter 05 closes with zero remaining old Chapter 05 paths and zero cross-directory underscore leaks reported by `rewrite_layout.py --chapter ch05-extensions-agent --check` and passing `ruff check`, `mypy`, `test_import_boundaries.py`, `src/py/tests/unit/extensions`, and `src/py/tests/unit/agent`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 05 executes Requirement `R6` and the Chapter 05 verification requirements of `R10` from the root specification on `feat/dunder-stuff`. Every source path in the `extensions/` and `agent/` move tables of the approved layout plan (`35` `.py` files across `18` listed modules and packages) was verified present in the working tree.

Under the directory-privacy rule, `src/py/vertebra/agent/mcp/_core/` stays as it is because its importers are `agent/mcp/*.py` and its own members. `src/py/vertebra/extensions/sqlspec/_adk/_exec.py` moves to `src/py/vertebra/extensions/sqlspec/adk/_common.py`, holding what the ADK stores and the adapter `adk/_common.py` modules share (`_common.py` is a reserved name inside the `sqlspec` extension). In addition, `extensions/sqlspec/adapters/*/reconcile.py` retains `down = downgrade` because `test_reconcile.py` and upstream SQLSpec migration loaders expect it, matching the approved layout plan note to keep adapter `reconcile.py` intact.

## 2. Requirements, Concrete Contracts & Architecture

### Alternatives Considered

| Option | Module Depth | Locality of Change | Adapter / File Count | Verdict |
| --- | --- | --- | --- | --- |
| Rename `extensions/` and `sqlspec/` shared packages (`web/`, `adk/`, `driver/`), align `proxy`/`provider` to `_sync`/`_async`/`_common`, rename `agent/core/awaitables.py` and five leak modules via `move-map.json` + AST rewrite[^sqlspec-init][^agent-init] | High: aligns `extensions/sqlspec/` naming (`driver/`, `adk/`, `litestar.py`, `reconcile.py`) with upstream SQLSpec and restricts reserved `_sync`/`_async`/`_common` names to execution splits | Reuses Chapter 01 `rewrite_layout.py`; hand-edits limited to appending `move-map.json`, verifying lazy-export tables, and checking 3 dynamic test sites | 35 moved `.py` files, 0 compatibility shims | Selected |
| Flatten `sqlspec/proxy/` and `sqlspec/provider/` into plain `sync.py`/`async_driver.py`/`base.py` names without `_sync`/`_async`/`_common` | Medium: breaks the single reserved-name rule shared with `db/driver/` and `storage/` across the codebase | Leaves inconsistent execution-split filenames inside `extensions/sqlspec/` | 4 non-standard split filenames retained | Rejected |
| Leave `extensions/_web/`, `sqlspec/_driver/`, and `agent/core/_async.py` at current paths behind compatibility re-exports | Low: preserves 19 cross-directory underscore imports and keeps `core/_async.py` (`maybe_await`, `aclose_quietly`) mislabeled as an execution-mode split | Doubles export maintenance across `sqlspec/__init__.py` and `agent/__init__.py` | +18 temporary re-export modules | Rejected |

Moving whole files via `git mv` with the Chapter 01 AST rewrite script keeps all `35` module relocations mechanical while preserving `vertebra.extensions.sqlspec`, `vertebra.extensions.sqlspec.adapters`, and `vertebra.agent` public root exports.

### Concrete Contracts

- **Move map rows & AST rewrite pass (`ch05:t01`)**:
  - Append all `35` `ch05-extensions-agent` `"move"` entries to `.agents/bundles/specs/python-module-layout/move-map.json`:
    - `extensions/_web/` -> `extensions/web/`[^web-init] (`__init__.py`, `asgi_headers.py`, `docs.py`, `fastpath_base.py`, `host_bind.py`, `offload.py`, `state.py`, `vite.py`, `wsgi_fastpath.py`, `wsgi_shared.py`).
    - `extensions/_storage_common.py` -> `extensions/storage_common.py`[^storage-common].
    - `extensions/sqlspec/_adk/` -> `extensions/sqlspec/adk/`[^sqlspec-adk-init] (`__init__.py`, `_exec.py` -> `_common.py`, `artifact.py`, `memory.py`, `session.py`).
    - `extensions/sqlspec/_driver/` -> `extensions/sqlspec/driver/`[^sqlspec-driver-init] (`__init__.py`, `base.py`, `config.py`, `contexts.py`, `projection.py`).
    - `extensions/sqlspec/{_leases,_litestar,_reconcile,_statement}.py` -> `extensions/sqlspec/{leases,litestar,reconcile,statement}.py`[^sqlspec-reconcile].
    - `extensions/sqlspec/proxy/{sync,async_driver,base}.py` -> `extensions/sqlspec/proxy/{_sync,_async,_common}.py`[^sqlspec-proxy-init].
    - `extensions/sqlspec/provider/_base.py` -> `extensions/sqlspec/provider/_common.py`[^sqlspec-provider-init].
    - `agent/_lazy.py` -> `agent/lazy.py`[^agent-lazy], `agent/core/_async.py` -> `agent/core/awaitables.py`[^agent-core-async], `agent/core/{_validation,_stream_host}.py` -> `agent/core/{validation,stream_host}.py`, and `agent/mcp/{_catalog_pages,_sse_text}.py` -> `agent/mcp/{catalog_pages,sse_text}.py`.
  - Run `.agents/scratch/rewrite_layout.py --chapter ch05-extensions-agent --apply`, remove any leftover empty `extensions/_web/`, `extensions/sqlspec/_adk/`, or `extensions/sqlspec/_driver/` directories holding only `__pycache__`, and run `ruff check --fix` to collapse split imports.
- **Package roots, boundary test update, dynamic string sites & Chapter 05 verification (`ch05:t02`)**:
  - Verify and finalize `src/py/vertebra/extensions/sqlspec/__init__.py`[^sqlspec-init] (`TYPE_CHECKING` import from `vertebra.extensions.sqlspec.driver`) and `src/py/vertebra/extensions/sqlspec/adapters/__init__.py`[^sqlspec-adapters-init] (`TYPE_CHECKING` and `_EXPLICIT_EXPORTS` targeting `vertebra.extensions.sqlspec.driver`).
  - Verify and finalize `src/py/vertebra/extensions/sqlspec/driver/__init__.py`[^sqlspec-driver-init] (imports from `driver.{base,config,contexts}` and `vertebra.extensions.sqlspec.statement`), `proxy/__init__.py`[^sqlspec-proxy-init] (`proxy._sync`, `proxy._async`), `provider/__init__.py`[^sqlspec-provider-init] (`provider._common`), and `adk/__init__.py`[^sqlspec-adk-init].
  - Update `src/py/tests/unit/extensions/test_import_boundaries.py`[^extensions-import-boundaries] (`test_isolated_adapter_core_has_no_driver_or_sibling_imports`, lines 48, 56, 70) so it checks for `vertebra.extensions.sqlspec.driver` instead of `"_driver"`. Keep `adapters/*/reconcile.py` (`down = downgrade`) unchanged.
  - Verify `src/py/vertebra/agent/__init__.py`[^agent-init] and its seven subpackage `__init__.py` files (`acp`, `bridges`, `live`, `mcp`, `mcp/transports`, `providers`, `ui`) import `agent_lazy_exports` from `vertebra.agent.lazy`.
  - Verify and finalize dynamic `import_module` string literals in `src/py/tests/unit/extensions/fastapi/test_plugin.py`[^fastapi-plugin-tests] (lines 1011, 1016, 1663), `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py`[^adapter-contract-tests] (lines 1272–1285), and `src/py/tests/unit/extensions/sqlspec/test_driver.py`[^sqlspec-driver-tests] (lines 1209–1210).
  - Run `rewrite_layout.py --chapter ch05-extensions-agent --check` (zero remaining old paths, `__file__`-relative depth check, and zero cross-directory underscore leaks across all packages finished through Chapter 05), `ruff check src/py tools`, `mypy src/py/vertebra tools`, `test_import_boundaries.py`, `src/py/tests/unit/extensions`, and `src/py/tests/unit/agent`.

### Non-Goals / Out-of-Scope

- Splitting `agent/mcp/` beyond renaming `_catalog_pages.py` and `_sse_text.py`, renaming `agent/mcp/_core/` (which stays as it is under the directory-privacy rule), or modifying `extensions/grpc`, `extensions/broker`, `extensions/alchemy`, or framework host adapter layouts (`litestar`, `starlette`, `fastapi`, `flask`, `django`).
- Removing `down = downgrade` in `extensions/sqlspec/adapters/*/reconcile.py` or introducing compatibility shims.

### Failure Modes & Invariants

- **Short-stem collision in `extensions/sqlspec/proxy/`**: `proxy.base` or `proxy.sync` strings could collide with longer attributes if matched without word boundaries -> prevented by `rewrite_layout.py` longest-first whole-identifier matching.
- **Subprocess string literals in tests**: `fastapi/test_plugin.py`[^fastapi-plugin-tests] and `sqlspec/test_driver.py`[^sqlspec-driver-tests] pass dotted module names inside triple-quoted subprocess test scripts -> verified directly in `ch05:t02` alongside `rewrite_layout.py --check`.
- **Disabled adapter-core boundary guard**: Leaving `"_driver"` in `src/py/tests/unit/extensions/test_import_boundaries.py`[^extensions-import-boundaries] after renaming `_driver` to `driver` would silently disable the check -> prevented by updating it to match `vertebra.extensions.sqlspec.driver` in `ch05:t02`.

## 3. Documentation & OKF Knowledge Plan

| Artifact | Action | Purpose | Owning Task |
| --- | --- | --- | --- |
| `docs/reference/extensions/sqlspec.md` | Automated rewrite | Update `::: vertebra.extensions.sqlspec._driver.*` directives to `vertebra.extensions.sqlspec.driver.*` via `rewrite_layout.py` | `ch05:t01` |
| `.agents/` `extensions` & `agent` references | Automated rewrite | Update old `extensions._*`, `sqlspec._*`, and `agent.*` path mentions across knowledge chapters and skills (`ch06:t02` and `ch06:t03` author the final changelog and layout updates) | `ch05:t01` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests | Verification |
| --- | --- | --- | --- |
| `R6` Append 35 `ch05-extensions-agent` rows to `move-map.json` and run AST/path rewrite + `git mv` | `ch05:t01` | `.agents/bundles/specs/python-module-layout/move-map.json` (plus script-moved files) | `rewrite_layout.py --chapter ch05-extensions-agent --check`, `ruff check` |
| `R6`, `R10` Verify `extensions/sqlspec` and `agent/` roots, update `extensions/test_import_boundaries.py`, verify dynamic test string sites, and pass Chapter 05 checks | `ch05:t02` | `extensions/sqlspec/__init__.py`, `extensions/sqlspec/adapters/__init__.py`, `extensions/sqlspec/driver/__init__.py`, `tests/unit/extensions/test_import_boundaries.py`, `tests/unit/extensions/fastapi/test_plugin.py`, `tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py`, `tests/unit/extensions/sqlspec/test_driver.py` | `rewrite_layout.py --check`, `ruff check`, `mypy`, `test_import_boundaries.py`, `tests/unit/{extensions,agent}` |

## 5. Implementation Plan

- [x] [9db9852] `ch05:t01` — Append all 35 Chapter 05 per-file rows (including `_adk/_exec.py` -> `adk/_common.py`) to `move-map.json`, run `rewrite_layout.py --chapter ch05-extensions-agent --apply`, clean empty old directories, and run `ruff check --fix` (`tasks/t01-move-map-and-ast-rewrite.md`)
- [x] [9db9852] `ch05:t02` — Verify and finalize `extensions/sqlspec` and `agent/` package roots, update `tests/unit/extensions/test_import_boundaries.py` to match `vertebra.extensions.sqlspec.driver`, verify dynamic test string sites, confirm zero leftover old paths and underscore leaks, and pass Chapter 05 verification (`tasks/t02-extensions-package-roots-and-sqlspec-adapters.md`)

### Chapter Check

```bash
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch05-extensions-agent --check
uv run --no-sync ruff check src/py tools
uv run --no-sync mypy src/py/vertebra tools
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/extensions src/py/tests/unit/agent -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 05 (`ch05-extensions-agent`) is `status: draft` and `state: planned`, waiting sequentially on `ch04-support`. Both sequential tasks (`ch05:t01` -> `ch05:t02`) cover all 35 approved `extensions/` and `agent/` moves (including `sqlspec/adk/_common.py` while keeping `agent/mcp/_core/` in place) on `feat/dunder-stuff`.
