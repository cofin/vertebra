---
type: Task
id: "ch04-build-pipeline-and-webmcp:t06"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Anchor BuildOrchestrator, tauri.py, and _executor.py at frontend_root"
description: "Resolve entry paths, watch dirs, Vite cwd, lockfiles, local node_modules/.bin, and Tauri collision checks using BuildConfig.frontend_root across _orchestrator.py, tauri.py, and _executor.py."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04-build-pipeline-and-webmcp:t02"
  - "ch04-build-pipeline-and-webmcp:t04"
  - "ch04-build-pipeline-and-webmcp:t05"
read_set:
  - "src/py/vertebra/build/_config.py:119-270"
  - "src/py/vertebra/build/_orchestrator.py:206-325"
  - "src/py/vertebra/build/tauri.py:199-330"
  - "src/py/vertebra/build/_executor.py:44-225"
files:
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/build/tauri.py
  - src/py/vertebra/build/_executor.py
tests:
  - src/py/tests/unit/build/test_orchestrator.py
  - src/py/tests/unit/build/test_tauri_target_and_executor.py
estimated_loc: 175
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-orchestrator
    resource: src/py/vertebra/build/_orchestrator.py
    title: "BuildOrchestrator native and Vite coordination"
  - id: src-tauri
    resource: src/py/vertebra/build/tauri.py
    title: "Tauri target resolution and static SPA export"
  - id: src-executor
    resource: src/py/vertebra/build/_executor.py
    title: "Lockfile-aware JS package manager and executor argv resolution"
tags:
  - frontend
  - orchestrator
  - tauri
  - executor
completed_at: 2026-12-09T23:20:01Z
blocked_reason: null
---

# Task t06: Anchor `BuildOrchestrator`, `tauri.py`, and `_executor.py` at `frontend_root`

## Objective & Scope Boundary

Wire `BuildConfig.frontend_root` (`#314`) and `"worker"` multi-entry support (`#313`) into `src/py/vertebra/build/_orchestrator.py` [^src-orchestrator], `src/py/vertebra/build/tauri.py` [^src-tauri], and `src/py/vertebra/build/_executor.py` [^src-executor]. Keep `outdir`, `.vertebra/`, `codegen_output`, and `tauri.*` (`conf_path`, `frontend_dist`) anchored at `project_dir`. Do not edit `cli/js.py` or `cli/doctor.py` here (`t07`).

## Bounded Read Manifest

- `src/py/vertebra/build/_config.py:119-270`: Inspect `BuildConfig.resolve_frontend_root` and `resolve_frontend_path`.
- `src/py/vertebra/build/_orchestrator.py:206-325`: Inspect `_run_native`, `_run_vite`, and `_resolve_js_deps`.
- `src/py/vertebra/build/tauri.py:199-330`: Inspect `resolve_tauri_target` and `export_tauri_spa`.
- `src/py/vertebra/build/_executor.py:44-225`: Inspect `detect_package_manager`, `resolve_local_bin`, `build_exec_argv`, `build_vite_argv`, and `_detect_from_project_files`.

## Symbol & Signature Contracts

Update `src/py/vertebra/build/_orchestrator.py` [^src-orchestrator]:

- In `_run_native(self, *, dev: bool) -> None`:
  - Resolve `frontend_root = self.config.resolve_frontend_root(self.project_dir)`.
  - Resolve every `item.src` in `resolved_entries` via `self.config.resolve_frontend_path(self.project_dir, item.src, field_name="entry src")`.
  - Pass `target=item.target` (supporting `"browser"`, `"service-worker"`, and `"worker"`) and `outdir=str(self.project_dir / self.config.outdir)` to `BundleEntrySpec` and `BundleConfig`.
  - Build dev `watch_dirs` from `frontend_root / "src"`, each resolved entry's `.parent`, `html_template.parent` when `self.config.html_template` is set, and `frontend_root / "public"` when `self._frontend_base is not None`.
- In `_run_vite(self, *, dev: bool) -> None`:
  - Resolve `frontend_root = self.config.resolve_frontend_root(self.project_dir)`.
  - Pass `frontend_root` to `DevServerProcess(frontend_root, ...)` and `run_vite_build(frontend_root)`.
- In `_resolve_js_deps(self) -> None`:
  - Check `frontend_root / "vertebra-js.lock"` and `frontend_root / "node_modules"` instead of `project_dir`, while keeping `vertebra_dir = self.project_dir / ".vertebra"`.

Update `src/py/vertebra/build/tauri.py` [^src-tauri]:

- Update `resolve_tauri_target(project_dir, tauri_config=None, *, serve=False, scheme="http", host="127.0.0.1", port=5173, build_config: BuildConfig | None = None) -> TauriTargetPlan`:
  - Keep `conf_path`, `frontend_dist`, and explicit `public_dir` anchored at `project_dir`.
  - Load `bcfg = build_config if build_config is not None else BuildConfig.load(root)` and resolve `frontend_root = bcfg.resolve_frontend_root(root)`.
  - When `frontend_root != root`, reject `frontend_dist == frontend_root` and add `frontend_root / "src"`, `frontend_root / "public"`, and `frontend_root / "node_modules"` to `protected_paths`.
- In `export_tauri_spa(...)`:
  - Pass `build_config=bcfg` into `resolve_tauri_target(...)` and preserve `bcfg.frontend_root`, `title`, `root_id`, `html_template`, and `entry_configs` when calling `msgspec.structs.replace(bcfg, outdir=rel_outdir)`.

Update `src/py/vertebra/build/_executor.py` [^src-executor]:

- Add private `_resolve_frontend_dir(project_dir: Path) -> Path`:
  - When `(project_dir / "pyproject.toml").is_file()`, return `BuildConfig.load(project_dir).resolve_frontend_root(project_dir)`.
  - Otherwise return `project_dir.resolve()`.
- Use `_resolve_frontend_dir(project_dir)` inside `detect_package_manager`, `resolve_local_bin`, `build_exec_argv`, and `build_vite_argv` so lockfiles, `package.json`, and `node_modules/.bin` resolve from `frontend_root` whether callers pass `project_dir` or an already-resolved `frontend_root`.

## Edge Cases & Error Semantics

- Passing `frontend_root` directly to `_executor.py` functions when `frontend_root` lacks `pyproject.toml` is idempotent and does not double-nest the subdirectory.
- When `frontend_root = "frontend"`, a Tauri `frontend_dist = "frontend/native-dist"` succeeds because it does not equal `frontend_root` and does not collide with `frontend/{src,public,node_modules}`, whereas `frontend_dist = "frontend"` or `"frontend/public"` raises `ValueError`.
- Native `BuildOrchestrator.build()` with `frontend_root = "frontend"` and a `target = "worker"` entry compiles both browser and worker files into `<project_dir>/<outdir>`.
- Dev watcher includes `html_template.parent` when `html_template` is configured so template edits trigger rebuilds.

## Public-Seam Test Blueprint

- `src/py/tests/unit/build/test_orchestrator.py`:
  - Add tests with `frontend_root = "frontend"` verifying native multi-entry build (browser + `"worker"`), dev watch directories (`frontend/src`, `frontend/public`, and `html_template` parent), and Vite `cwd` delegation to `frontend/`.
  - Verify `_resolve_js_deps` checks `frontend/vertebra-js.lock` while writing `<project>/.vertebra/import_map.json`.
- `src/py/tests/unit/build/test_tauri_target_and_executor.py`:
  - Add tests with `frontend_root = "frontend"` verifying `resolve_tauri_target` protects `frontend/{src,public,node_modules}` and rejects `frontend_dist = "frontend"`, while `export_tauri_spa` exports `frontend/src/main.ts` and `frontend/public/` into `<project>/native-dist`.
  - Add tests with `frontend_root = "frontend"` verifying `detect_package_manager`, `resolve_local_bin`, `build_exec_argv`, and `build_vite_argv` detect lockfiles and `node_modules/.bin` inside `frontend/`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/build/test_tauri_target_and_executor.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/tauri.py src/py/vertebra/build/_executor.py
uv run --no-sync mypy src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/tauri.py src/py/vertebra/build/_executor.py
uv run --no-sync pyright src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/tauri.py src/py/vertebra/build/_executor.py
```

## Acceptance Criteria

- [ ] `BuildOrchestrator` resolves entries, watch directories, Vite `cwd`, and JS lockfile checks at `frontend_root` while keeping `outdir` and `.vertebra/` at `project_dir`.
- [ ] `tauri.py` keeps `tauri.*` anchored at `project_dir`, protects `frontend_root` source/public/node_modules directories, and exports SPAs from `frontend_root`.
- [ ] `_executor.py` detects lockfiles, `package.json`, and `node_modules/.bin` under `frontend_root` idempotently.
- [ ] Both test suites plus Ruff, Mypy, and Pyright pass cleanly.

## Notes & Discoveries

Do not alter `DevServerProcess` or `run_vite_build` signatures in `src/py/vertebra/build/_vite.py`; passing `frontend_root` from `BuildOrchestrator._run_vite` covers Vite cwd and local binary lookup directly.

[^src-orchestrator]: `src/py/vertebra/build/_orchestrator.py` — BuildOrchestrator native and Vite coordination.
[^src-tauri]: `src/py/vertebra/build/tauri.py` — Tauri target resolution and static SPA export.
[^src-executor]: `src/py/vertebra/build/_executor.py` — Lockfile-aware JS package manager and executor argv resolution.
