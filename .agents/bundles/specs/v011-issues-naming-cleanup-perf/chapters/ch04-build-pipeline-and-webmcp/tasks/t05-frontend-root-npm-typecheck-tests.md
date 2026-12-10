---
type: Task
id: "ch04-build-pipeline-and-webmcp:t05"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Anchor npm install, tsgo typecheck, and JS test runner at frontend_root"
description: "Resolve package.json, node_modules/, lockfiles, default tsconfig.json, and JS test discovery against BuildConfig.frontend_root in _npm.py, _typecheck.py, and _test_runner.py."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04-build-pipeline-and-webmcp:t01"
read_set:
  - "src/py/vertebra/build/_config.py:119-270"
  - "src/py/vertebra/build/_npm.py:22-145"
  - "src/py/vertebra/build/_typecheck.py:177-200"
  - "src/py/vertebra/build/_typecheck.py:282-317"
  - "src/py/vertebra/build/_test_runner.py:71-196"
  - "src/py/vertebra/build/_test_runner.py:244-294"
files:
  - src/py/vertebra/build/_npm.py
  - src/py/vertebra/build/_typecheck.py
  - src/py/vertebra/build/_test_runner.py
tests:
  - src/py/tests/unit/build/test_npm_install.py
  - src/py/tests/unit/build/test_typecheck.py
  - src/py/tests/unit/build/test_js_test_runner.py
estimated_loc: 160
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-npm
    resource: src/py/vertebra/build/_npm.py
    title: "Native npm dependency installation orchestration"
  - id: src-typecheck
    resource: src/py/vertebra/build/_typecheck.py
    title: "Managed tsgo TypeScript typechecker"
  - id: src-test-runner
    resource: src/py/vertebra/build/_test_runner.py
    title: "JS/TS test discovery and multi-runner dispatch"
tags:
  - frontend
  - npm
  - typecheck
  - testing
completed_at: 2026-12-09T23:06:20Z
blocked_reason: null
---

# Task t05: Anchor npm Install, `tsgo` Typecheck, and JS Test Runner at `frontend_root`

## Objective & Scope Boundary

Wire `BuildConfig.frontend_root` (`#314`) into `src/py/vertebra/build/_npm.py` [^src-npm], `src/py/vertebra/build/_typecheck.py` [^src-typecheck], and `src/py/vertebra/build/_test_runner.py` [^src-test-runner]. Keep `.vertebra/` (`import_map.json` and `.vertebra/client`) anchored at `project_dir` while anchoring `package.json`, `node_modules/`, lockfiles, `tsconfig.json`, and JS test discovery at `frontend_root`.

## Bounded Read Manifest

- `src/py/vertebra/build/_config.py:119-270`: Inspect `BuildConfig.resolve_frontend_root` and `resolve_frontend_path`.
- `src/py/vertebra/build/_npm.py:22-145`: Inspect `collect_js_dependencies` and `install_js_dependencies`.
- `src/py/vertebra/build/_typecheck.py:177-200`, `282-317`: Inspect `resolve_tsconfig_path` and `run_typecheck`.
- `src/py/vertebra/build/_test_runner.py:71-196`, `244-294`: Inspect `discover_js_test_files`, `run_js_test_suite`, `_resolve_client_aliases`, and `_run_subprocess_runner`.

## Symbol & Signature Contracts

Update `src/py/vertebra/build/_npm.py` [^src-npm]:

- `collect_js_dependencies(project_dir: Path, *, js_config: JsConfig | None = None)`:
  - Load `build_cfg = BuildConfig.load(root)` and resolve `frontend_root = build_cfg.resolve_frontend_root(root)`.
  - Read `frontend_root / "package.json"` instead of `root / "package.json"`.
  - Use `js_config` when provided, otherwise `build_cfg.js`.
- `install_js_dependencies(...)`:
  - Resolve `frontend_root = config.resolve_frontend_root(root)`.
  - Keep `vertebra_dir = root / ".vertebra"` for `ImportMapGenerator.write` and `ImportMapGenerator.sync_wheel_client`.
  - Pass `project_dir=str(frontend_root)` to `NpmInstallConfig` so Rust writes `node_modules/` and default `vertebra-js.lock` inside `frontend_root`.

Update `src/py/vertebra/build/_typecheck.py` [^src-typecheck]:

- `resolve_tsconfig_path(project_dir: Path, tsconfig: str | None = None) -> Path`:
  - Load `build_cfg = BuildConfig.load(root)` and resolve `frontend_root = build_cfg.resolve_frontend_root(root)`.
  - If `tsconfig` is an explicit absolute path, check it directly.
  - Otherwise set `rel = tsconfig if tsconfig is not None else (build_cfg.js.tsconfig or "tsconfig.json")`. Check `frontend_root / rel` first, fall back to `root / rel` when distinct and present, and raise `FileNotFoundError` pointing to `frontend_root / rel` when absent.
- `run_typecheck(...)`:
  - Run `tsgo` with `cwd=frontend_root` (falling back to `root` only if `frontend_root` does not exist).

Update `src/py/vertebra/build/_test_runner.py` [^src-test-runner]:

- `discover_js_test_files(project_dir: Path, paths: Sequence[Path | str] = ()) -> list[Path]`:
  - Load `build_cfg = BuildConfig.load(root)` and resolve `frontend_root = build_cfg.resolve_frontend_root(root)`.
  - When `paths` is empty, walk `frontend_root` (not `root`) when `frontend_root.is_dir()`.
  - When `paths` is non-empty, resolve relative entries against `frontend_root` first and fall back to `root` when present there; raise `FileNotFoundError` if missing from both.
- `run_js_test_suite(...)`:
  - Keep `_resolve_client_aliases(root)` anchored at `root / ".vertebra" / "client"`.
  - Compute `runner_cwd = frontend_root if frontend_root.is_dir() else root` (matching `run_typecheck` fallback when explicit `paths` resolve under `project_dir` while `frontend_root` does not exist).
  - Pass `str(runner_cwd)` as the root directory to `backend.run_js_tests(...)` and `runner_cwd` as `cwd` to `_run_subprocess_runner(...)` for `"bun"` and `"node"`.

## Edge Cases & Error Semantics

- Default `frontend_root = "."` resolves `frontend_root == root`, preserving existing behavior without changes.
- Symlinked or escaping `frontend_root` in `pyproject.toml` raises `ValueError` cleanly across all three modules.
- When `frontend_root = "frontend"`, stray `*.test.ts` files outside `frontend/` are not picked up by default `discover_js_test_files(project_dir)`.
- Explicit relative paths such as `src/app.test.ts` or `frontend/src/app.test.ts` both resolve when `frontend_root = "frontend"`. When `frontend_root` does not exist yet and an explicit path falls back to `project_dir`, `run_js_test_suite` uses `project_dir` as `cwd`.
- Zero-dependency `install_js_dependencies` still syncs `<project_dir>/.vertebra/import_map.json` and `<project_dir>/.vertebra/client` without requiring `frontend_root/package.json`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/build/test_npm_install.py`:
  - Add tests with `frontend_root = "frontend"` verifying `collect_js_dependencies` reads `frontend/package.json` and offline frozen `install_js_dependencies` unpacks `frontend/node_modules/` from `frontend/vertebra-js.lock` while writing `<project>/.vertebra/import_map.json`.
- `src/py/tests/unit/build/test_typecheck.py`:
  - Add tests with `frontend_root = "frontend"` verifying `resolve_tsconfig_path` defaults to `frontend/tsconfig.json`, resolves relative `[tool.vertebra.js].tsconfig` under `frontend/`, falls back to project-root paths, and runs `tsgo` with `cwd == frontend`.
- `src/py/tests/unit/build/test_js_test_runner.py`:
  - Add tests with `frontend_root = "frontend"` verifying `discover_js_test_files` scans only `frontend/` by default and resolves explicit paths relative to `frontend/` or `project_dir`.
  - Verify native, `bun`, and `node` runners receive `cwd == frontend` when `frontend/` exists, fall back to `cwd == project_dir` when `frontend/` is absent with explicit root paths, and resolve `.vertebra/client` from `project_dir`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/build/test_npm_install.py src/py/tests/unit/build/test_typecheck.py src/py/tests/unit/build/test_js_test_runner.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/build/_npm.py src/py/vertebra/build/_typecheck.py src/py/vertebra/build/_test_runner.py
uv run --no-sync mypy src/py/vertebra/build/_npm.py src/py/vertebra/build/_typecheck.py src/py/vertebra/build/_test_runner.py
uv run --no-sync pyright src/py/vertebra/build/_npm.py src/py/vertebra/build/_typecheck.py src/py/vertebra/build/_test_runner.py
```

## Acceptance Criteria

- [ ] `_npm.py` reads `package.json`, reads lockfiles, and installs `node_modules/` at `frontend_root` while writing `.vertebra/` at `project_dir`.
- [ ] `_typecheck.py` locates default `tsconfig.json` and runs `tsgo` under `frontend_root`.
- [ ] `_test_runner.py` discovers tests and runs JS test suites under `frontend_root` while reading `.vertebra/client` from `project_dir`.
- [ ] All three test suites plus Ruff, Mypy, and Pyright pass cleanly.

## Notes & Discoveries

Preserve all existing public function signatures so external callers pass `project_dir` unchanged.

[^src-npm]: `src/py/vertebra/build/_npm.py` — Native npm dependency installation orchestration.
[^src-typecheck]: `src/py/vertebra/build/_typecheck.py` — Managed tsgo TypeScript typechecker.
[^src-test-runner]: `src/py/vertebra/build/_test_runner.py` — JS/TS test discovery and multi-runner dispatch.
