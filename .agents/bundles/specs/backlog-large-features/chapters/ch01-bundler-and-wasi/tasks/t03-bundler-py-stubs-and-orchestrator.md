---
type: Task
id: "ch01:t03"
chapter_id: ch01-bundler-and-wasi
title: "Issue #397 (part 3): Sync _bundler.pyi, wire BuildOrchestrator, and test multi-file builds"
description: "Expose project_root, aliases, external, and manifest on BundleConfig in _bundler.pyi, wire native project_root/aliases/manifest into BuildOrchestrator._run_native, and add Python multi-file bundling tests."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: integration_acceptance
depends_on:
  - "ch01:t02"
read_set:
  - "src/py/vertebra/_bundler.pyi:85-105"
  - "src/py/vertebra/build/_orchestrator.py:278-395"
  - "src/py/vertebra/build/import_map.py:97-120"
  - "src/py/vertebra/framework/frontend/assets.py:126-151"
  - "src/rs/vertebra-bundler/src/hmr.rs:68-105"
  - "src/py/tests/unit/build/test_orchestrator.py:312-422"
  - "src/py/tests/unit/build/test_orchestrator.py:463-555"
files:
  - src/py/vertebra/_bundler.pyi
  - src/py/vertebra/build/_orchestrator.py
tests:
  - src/py/tests/unit/build/test_orchestrator.py
estimated_loc: 120
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b606452c4
sources:
  - id: bundler-pyi
    resource: "repo:src/py/vertebra/_bundler.pyi::BundleConfig"
    title: "Native Bundler Python stub definitions"
  - id: build-orchestrator
    resource: "repo:src/py/vertebra/build/_orchestrator.py::BuildOrchestrator._run_native"
    title: "Native build orchestration and watcher wiring"
  - id: import-map-sync
    resource: "repo:src/py/vertebra/build/import_map.py::ImportMapGenerator.sync_wheel_client"
    title: "Wheel client sync returning Path | None"
  - id: client-subpaths
    resource: "repo:src/py/vertebra/framework/frontend/assets.py::load_client_subpaths"
    title: "SDK subpath resolver for @vertebra/client"
  - id: sdk-aliases-ref
    resource: "repo:src/py/vertebra/build/spa.py::_sdk_aliases"
    title: "Reference mapping from client subpaths to @vertebra/client alias keys"
tags:
  - bundler
  - python
  - stubs
completed_at: 2026-12-17T15:18:10Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#397` on the Python facade and orchestration side: update `BundleConfig` in `src/py/vertebra/_bundler.pyi`, pass `project_root`, SDK wheel `aliases`, and `manifest=True` from `BuildOrchestrator._run_native` in `src/py/vertebra/build/_orchestrator.py`, and add Python integration tests in `src/py/tests/unit/build/test_orchestrator.py`.

## Bounded Read Manifest

- `src/py/vertebra/_bundler.pyi:85-105` — `BundleConfig` stub attributes and `__new__` signature.
- `src/py/vertebra/build/_orchestrator.py:278-395` — `BuildOrchestrator._run_native` setup, `BundleConfig` construction, `watch_dirs`, and `_dev_loop`.
- `src/py/vertebra/build/import_map.py:97-120` — `ImportMapGenerator.sync_wheel_client` (`Path | None` return type).
- `src/py/vertebra/framework/frontend/assets.py:126-151` — `load_client_subpaths` returning relative subpath keys (`"."`, `"./csrf"`, `"./react"`).
- `src/rs/vertebra-bundler/src/hmr.rs:68-105` — `SourceWatcher::start` recursive watching without `dist/` or `.vertebra/` ignores.
- `src/py/tests/unit/build/test_orchestrator.py:312-422` — native build, dev watcher, and `test_isolated_dev_reuses_one_sdk_client_copy` assertions.
- `src/py/tests/unit/build/test_orchestrator.py:463-555` — multi-entry `frontend_root` and worker build tests.

## Contracts & Edge Cases

- **`src/py/vertebra/_bundler.pyi`**:
  - Add `project_root: str | None`, `aliases: dict[str, str]`, `external: list[str]`, and `manifest: bool` attributes and `__new__` keyword-capable parameters (`project_root: str | None = None`, `aliases: dict[str, str] | None = None`, `external: list[str] = ...`, `manifest: bool = False` — match exact Rust `BundleConfig::new` PyO3 signature so `mypy.stubtest vertebra._bundler` passes).
- **`src/py/vertebra/build/_orchestrator.py`**:
  - In `_run_native`, compute `aliases: dict[str, str] = {}`. When `self._frontend_base is None` and not `(frontend_root / "node_modules" / "@vertebra" / "client").is_dir()`, resolve `sdk_dir = ImportMapGenerator.sync_wheel_client(self.project_dir / ".vertebra")`. Guard `if sdk_dir is not None:` before reading `sdk_dir / "package.json"`, and map each `(subpath, file, _)` from `load_client_subpaths(sdk_dir / "package.json")` using `specifier = "@vertebra/client" + ("" if subpath == "." else subpath.removeprefix("."))` and `target = sdk_dir / file.removeprefix("./")` when `target.is_file()` (matching `src/py/vertebra/build/spa.py::_sdk_aliases`). Keeping `self._frontend_base is None` as the guard ensures `test_isolated_dev_reuses_one_sdk_client_copy` sees no extra `sync_wheel_client` calls.
  - Pass `project_root=str(frontend_root)`, `aliases=aliases`, and `manifest=True` to `bundler_mod.BundleConfig(...)`.
  - When `dev=True`, do **not** add `frontend_root` itself to `watch_dirs` (`SourceWatcher::start` watches every directory recursively and emits `.js` updates without ignoring `dist/`, `.vertebra/`, or `node_modules/`, which would cause an infinite rebuild loop when `frontend_root == project_dir`). Keep the existing `roots` (`frontend_root / "src"`, entry parents, `html_template` parent, `public` when isolated); if adding resolved `tsconfig.json` `baseUrl`/`paths` source subdirectories, include only existing directories that are distinct from `frontend_root`, `outdir`, `.vertebra`, and `node_modules` and are not ancestors of `outdir` or `.vertebra`.
- **Python Style**: Omit `from __future__ import annotations`, use PEP 585/604 types, Google docstrings, and zero inline `#` comments.

## Test Matrix

- In `src/py/tests/unit/build/test_orchestrator.py`, add tests covering:
  - `Bundler.build` with relative imports, re-exports, `tsconfig.json` `paths` alias (`@/*`), and an installed `node_modules` ESM package, verifying combined `.js.map` `sources` point to the original `.ts`/`.js` files, executing the bundled JS via `vertebra._bundler.run_js_tests` (or `rquickjs`-backed runner) with zero unresolved imports.
  - Missing module import raising `RuntimeError` naming the unresolved module and importing file.
  - `BuildOrchestrator.build()` with `bundler="native"` and multi-file imports + `frontend_root`, writing `dist/manifest.json` loadable via `AssetManifest.from_file(tmp_path / "dist")`, and verifying SDK wheel aliases map `"@vertebra/client"` (and subpaths) without crashing when `sync_wheel_client` returns `None`.

## Verification

```bash
make dev-ext EXT=bundler && uv run --no-sync mypy.stubtest vertebra._bundler && uv run --no-sync ruff check src/py/vertebra/_bundler.pyi src/py/vertebra/build/_orchestrator.py src/py/tests/unit/build/test_orchestrator.py && uv run --no-sync mypy src/py/vertebra/_bundler.pyi src/py/vertebra/build/_orchestrator.py src/py/tests/unit/build/test_orchestrator.py && uv run --no-sync pytest src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/test_freethreaded_gil.py -q --tb=short
```

## Acceptance Criteria

- [x] `mypy.stubtest vertebra._bundler` passes with zero signature mismatches.
- [x] `BuildOrchestrator.build()` bundles multi-file TS/JS graphs, maps `@vertebra/client` aliases safely when `sync_wheel_client` returns `Path | None`, avoids adding `frontend_root` to recursive `watch_dirs`, and writes an `AssetManifest`-compatible `manifest.json` without Vite.
- [x] `test_orchestrator.py` passes including existing `test_isolated_dev_reuses_one_sdk_client_copy`, `test_native_dev_retains_watcher_and_rebuilds_on_change`, and new multi-file, re-export, npm, sourcemap, and missing-module tests.
