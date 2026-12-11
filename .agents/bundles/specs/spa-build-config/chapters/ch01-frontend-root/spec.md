---
type: Spec
flow_id: spa-build-config
title: Frontend Root Resolution
description: Bun subprocesses resolve packages from frontend_root/node_modules for every source, and the Tauri public_dir resolves frontend-first in exports and vtb doctor.
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
parent_flow: spa-build-config
chapter_id: ch01-frontend-root
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
plan_revision: 2
plan_commit: 06acb8fb6
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-314
    resource: https://github.com/cofin/vertebra/issues/314
    title: "Polyglot frontend_root for subdirectory package.json and node_modules"
  - id: static-export
    resource: repo:src/py/vertebra/build/spa.py::export_static_spa
    title: "Static SPA export pipeline"
  - id: bundle
    resource: repo:src/py/vertebra/build/spa.py::_bundle
    title: "Browser graph Bun subprocess"
  - id: compile-worker
    resource: repo:src/py/vertebra/build/spa.py::_compile_worker
    title: "Dedicated worker Bun subprocess"
  - id: bundle-sw
    resource: repo:src/py/vertebra/build/spa.py::_bundle_service_worker
    title: "Service worker Bun subprocess"
  - id: resolve-frontend-path
    resource: repo:src/py/vertebra/build/_config.py::BuildConfig
    title: "BuildConfig.resolve_frontend_root and resolve_frontend_path"
  - id: tauri-target
    resource: repo:src/py/vertebra/build/tauri.py::resolve_tauri_target
    title: "Tauri target path resolution and guards"
  - id: doctor
    resource: repo:src/py/vertebra/cli/doctor.py::FrontendDoctor
    title: "vtb doctor protected-metadata scan"
  - id: zod-codegen
    resource: repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator
    title: "Generated Zod schemas import zod"
  - id: bun-resolution
    resource: https://bun.sh/docs/runtime/modules
    title: "Bun module resolution"
tags: [build, frontend, tauri, bundler, doctor]
---

<!-- truth: start -->
- Bun resolves a bare import by walking up from the importing file. It ignores the subprocess `cwd`.
- With Bun 1.4.5, a source outside `frontend_root` fails to resolve `<frontend_root>/node_modules` packages. Setting `NODE_PATH=<frontend_root>/node_modules` fixes it.
- Generated codegen output lives at project-root `.vertebra/generated` and imports `zod` or `valibot`. With `frontend_root = "src/js"` it cannot build today.
- `export_static_spa` computes one environment through `_bun_env(frontend_root)` and passes it to all three Bun subprocesses.
- `_bun_env` returns `None` (inherit unchanged) when `<frontend_root>/node_modules` is not a directory.
- Otherwise it prepends that directory to any caller `NODE_PATH`, joined with `os.pathsep`.
- `[tool.vertebra.tauri].public_dir` resolves through `BuildConfig.resolve_frontend_path(root, value, field_name="public_dir")`.
- A Tauri `public_dir` that contains `frontend_root`, or overlaps `<frontend_root>/src`, `<frontend_root>/node_modules`, the Tauri configuration directory, or a protected top-level project directory (`src`, `.git`, `node_modules`, `dist`, `.vertebra`) unless the directory sits inside a `frontend_root` that one of them contains, raises `ValueError`.
- `TauriConfig.resolve_public_dir` holds the lookup plus every rejection. `resolve_tauri_target` and `vtb doctor` both call it.
- Doctor warns about a rejected value instead of scanning it. The warning reads `Tauri public_dir was not scanned: <reason>`, and the reason names the rejected value.
- Tests drive a `src/py` plus `src/js` layout end to end through `vtb js build --target static` and `export_tauri_spa`.
- Check: Ruff and Mypy on `spa.py`, `tauri.py`, and `doctor.py`, plus three pytest modules. It runs in under 5 seconds.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue 314[^issue-314] asks for builds that need no `NODE_PATH` in polyglot layouts.
The 0.12.0 code runs Bun with `cwd=<frontend_root>`[^static-export], and that is enough only for sources inside `frontend_root`[^bun-resolution].
Generated Zod schemas[^zod-codegen] and shared modules at the project root still fail to resolve.
The Tauri `public_dir` override is also the only frontend-owned path that ignores `frontend_root`[^tauri-target].

### 1.2 Upstream Execution Baseline

- `frontend_root`, its aliases, and validation exist in `BuildConfig`[^resolve-frontend-path]. `vtb js install`, `typecheck`, `test`, `exec`, and `vtb doctor` already respect it.
- `_bundle`[^bundle], `_compile_worker`[^compile-worker], and `_bundle_service_worker`[^bundle-sw] each call `subprocess.run` with `cwd=frontend_root` and no `env=`.
- `resolve_tauri_target` resolves `public_dir` through `_resolve_project_subpath(root, ...)`.
- `FrontendDoctor._check_protected_metadata_exposure`[^doctor] resolves it as `(project_dir / public_dir).resolve()`.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Interface & Dependency Category | Affected Docs |
| --- | --- | --- | --- |
| Bun subprocess environment | `src/py/vertebra/build/spa.py::export_static_spa`, `::_bundle`, `::_compile_worker`, `::_bundle_service_worker` | Private helpers. Bun is an external boundary, exercised for real in tests. | `docs/usage/frontend-and-ssr.md`, `client-and-packaging-limitations.md` |
| Tauri `public_dir` | `src/py/vertebra/build/tauri.py::resolve_tauri_target` | Public behavior of `TauriConfig.public_dir` | `docs/usage/frontend-and-ssr.md` |
| Doctor scan | `src/py/vertebra/cli/doctor.py::FrontendDoctor` | In-process CLI diagnostics | none |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` (Static SPA export).
- `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md` (Operational Boundaries).
- `.agents/skills/python-framework/SKILL.md`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R1**: All three Bun subprocesses resolve bare imports from `<frontend_root>/node_modules` for any source file. No caller sets `NODE_PATH`.
- **R2**: The Tauri `public_dir` resolves frontend-first with a project fallback. It rejects symlinks, escapes, `..` segments, backslashes, and any directory that contains `frontend_root` or overlaps its `src/` or `node_modules/`, the Tauri configuration directory, or a protected top-level project directory (`src`, `.git`, `node_modules`, `dist`, `.vertebra`) unless the directory sits inside a `frontend_root` that one of them contains.
- **R3**: `vtb doctor` resolves `public_dir` through the same `TauriConfig.resolve_public_dir` call. It warns about a rejected value and does not scan it.
- **R4**: `src/py` plus `src/js` end-to-end tests cover static and Tauri targets.

### 2.2 Contracts

```python
def _bun_env(frontend_root: Path) -> dict[str, str] | None:
    """Return the Bun subprocess environment with the frontend ``node_modules`` first on ``NODE_PATH``.

    Args:
        frontend_root: Resolved frontend root directory.

    Returns:
        A copy of ``os.environ`` whose ``NODE_PATH`` starts with ``<frontend_root>/node_modules``
        followed by any existing entries, or ``None`` when that directory does not exist.
    """
```

- `export_static_spa` calls `_bun_env(frontend_root)` once, after `_output_directory` succeeds.
- `_bundle`, `_compile_worker`, and `_bundle_service_worker` each gain a keyword-only `env: Mapping[str, str] | None` parameter and forward it to `subprocess.run(env=...)`.
```python
def resolve_public_dir(self, project_dir: Path, build_config: BuildConfig) -> Path | None:
    """Resolve the configured public directory override frontend-first.

    Args:
        project_dir: Resolved project root directory.
        build_config: Build configuration that supplies ``frontend_root``.

    Returns:
        The resolved directory, or ``None`` when ``public_dir`` is unset.

    Raises:
        ValueError: If the path is invalid, escapes, traverses a symlink, contains ``frontend_root``,
            overlaps ``<frontend_root>/src`` or ``<frontend_root>/node_modules``, overlaps the Tauri
            configuration directory, or overlaps a protected top-level project directory such as
            ``src``, ``.git``, ``node_modules``, ``dist``, or ``.vertebra``. A directory inside
            ``frontend_root`` may sit below a protected directory that contains ``frontend_root``.
    """
```

- `TauriConfig.resolve_public_dir` calls `build_config.resolve_frontend_path(project_dir, self.public_dir, field_name="public_dir")`.
- `resolve_tauri_target` replaces `_resolve_project_subpath(root, cfg.public_dir, label="public_dir")` with `cfg.resolve_public_dir(root, bcfg)`. The method then raises `ValueError` when `frontend_root.is_relative_to(public_dir)`, or when `_paths_overlap(public_dir, p)` holds for `p` in `(frontend_root / "src", frontend_root / "node_modules")`. The first condition also covers the project root.
- `FrontendDoctor._check_protected_metadata_exposure` gains the loaded `BuildConfig` and calls `tauri_config.resolve_public_dir(self.project_dir, build_config)`. A `ValueError` becomes the warning `f"Tauri public_dir was not scanned: {exc}"`, and the directory is not scanned.

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| `vtb js build --target static` | `export_static_spa` -> `_bun_env` | `subprocess.run(env=...)` -> Bun |
| `vtb js build --target tauri` | `export_tauri_spa` -> `resolve_tauri_target` | `TauriConfig.resolve_public_dir` -> `BuildConfig.resolve_frontend_path` |
| `vtb doctor` | `FrontendDoctor.run` | `TauriConfig.resolve_public_dir` |

### 2.4 Edge-Case & Failure-Mode Matrix

| Case | Behavior |
| --- | --- |
| `<frontend_root>/node_modules` absent | `_bun_env` returns `None`, and Bun inherits the environment. |
| `NODE_PATH` set by caller to `/opt/shared` | Bun sees `<frontend_root>/node_modules` + `os.pathsep` + `/opt/shared`. |
| `frontend_root = "."` with `node_modules/` | `NODE_PATH` starts with `<project>/node_modules`. Resolution order for in-tree files is unchanged. |
| Tauri `public_dir = "public-desktop"`, exists under `src/js/` | Resolves to `src/js/public-desktop`. |
| Tauri `public_dir = "src/js/public-desktop"` | Frontend candidate is missing, so it falls back to the project path. |
| Tauri `public_dir = "src/js"` with `frontend_root = "src/js"` | `ValueError` naming `public_dir` |
| Tauri `public_dir = "src"` with `frontend_root = "src/js"` | Resolves to `src/js/src` (TypeScript sources) or the project `src/` (an ancestor of `frontend_root`). Both raise `ValueError`. `vtb doctor` warns about `'src'` and scans neither directory. |
| Tauri `public_dir = "assets/../desktop"` or a value with a backslash | `ValueError` from `resolve_frontend_path`, which rejects these values with any `frontend_root`. |
| Tauri `public_dir` = `"src/py"` (with `frontend_root = "src/js"`), `".git"`, `"src-tauri"`, `".vertebra"`, or a hoisted project `"node_modules"` | `ValueError` naming the protected directory |
| Tauri `public_dir = "src/js/public-desktop"` with `frontend_root = "src/js"` | Allowed. It sits inside `frontend_root`, which the protected `src/` contains. |
| Tauri `public_dir` missing under both bases | Resolves to the frontend candidate instead of the project path. Nothing is copied either way, so the output does not change. |
| Tauri `public_dir = "../outside"` | `ValueError` from `resolve_tauri_target` saying the value must not escape the project. Doctor reports it as `Tauri public_dir was not scanned: ...`. |
| Tauri `public_dir` through a symlinked segment | `ValueError` mentioning symbolic links |

### 2.5 Acceptance Scenarios

1. `frontend_root = "src/js"`, `src/js/node_modules/pkg`, browser entry `src/main.ts` importing `../../../.vertebra/generated/schemas.ts`, which imports `pkg`. `vtb js build --target static` succeeds with `NODE_PATH` unset.
2. The same project with a `target = "worker"` entry and a `target = "service-worker"` entry under project-root `shared/` that import `pkg`. Both bundles build.
3. `[tool.vertebra.tauri] public_dir = "public-desktop"` exports `src/js/public-desktop/marker.txt` into `native-dist`.

### 2.6 Alternatives Considered

- A Bun `onResolve` fallback calling `Bun.resolveSync(path, frontendRoot)` was rejected. It must be duplicated in three driver scripts, and it intercepts every bare import.
- Rejecting sources outside `frontend_root` was rejected because it breaks the project-root codegen output.

### 2.7 Non-Goals / Out-of-Scope

- Native Rust bundler (`--target assets`), `vtb js typecheck`, and `vtb js test` resolution outside `frontend_root`.
- Changing `conf_path` or `frontend_dist`, which stay project-root outputs.

### 2.8 Failure Modes / Invariants

- `os.environ` is never mutated. `_bun_env` returns a copy.
- Path errors raise before any Bun subprocess starts, so the previous output stays published.
- Build-time only. No request path is touched.

## 3. Documentation & OKF Knowledge Plan

`[6/6 files documented]`, owned by `spa-build-config:ch01:t03`:

- [x] `docs/usage/frontend-and-ssr.md`: path resolution table and Tauri `public_dir` rule.
- [x] `docs/usage/native-webview.md`: frontend-first Tauri `public_dir` rule in the Tauri target configuration section.
- [x] `docs/changelog/index.md`: fixes for package resolution and Tauri `public_dir`, including the newly rejected `..` and backslash values.
- [x] `CHANGELOG.md`: the same bullets with identical text.
- [x] `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`: Static SPA export paragraph.
- [x] `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md`: `NODE_PATH` boundary and native-bundler non-goal.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task |
| --- | --- |
| R1 | `spa-build-config:ch01:t01` |
| R2, R3 | `spa-build-config:ch01:t02` |
| R4 | `spa-build-config:ch01:t01` (static), `spa-build-config:ch01:t02` (Tauri) |
| Docs | `spa-build-config:ch01:t03` |

## 5. Implementation Plan

`t01` and `t02` edit separate files. `t02` still runs after `t01` because its end-to-end Tauri test imports a project-root module. `t03` follows both.

- [x] [0aa8a6279] spa-build-config:ch01:t01 — Bun subprocess `NODE_PATH` from `frontend_root` (tasks/t01-bun-module-resolution.md)
- [x] [209838d8d] spa-build-config:ch01:t02 — Frontend-first Tauri `public_dir` and doctor scan (tasks/t02-tauri-public-dir.md)
- [x] [90b5a5388] spa-build-config:ch01:t03 — Path resolution docs and knowledge (tasks/t03-docs-frontend-root.md)

**Chapter Recovery Checkpoint** (`< 60s`):

```bash
uv run --no-sync ruff check src/py/vertebra/build/spa.py src/py/vertebra/build/tauri.py src/py/vertebra/cli/doctor.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py src/py/tests/unit/cli/test_doctor_cli.py
uv run --no-sync ruff format --check src/py/vertebra/build/spa.py src/py/vertebra/build/tauri.py src/py/vertebra/cli/doctor.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py src/py/tests/unit/cli/test_doctor_cli.py
uv run --no-sync mypy src/py/vertebra/build/spa.py src/py/vertebra/build/tauri.py src/py/vertebra/cli/doctor.py
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py src/py/tests/unit/cli/test_doctor_cli.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- State: completed. All 3 tasks are implemented and verified; the chapter awaits independent review.
- Next: ch02-html-shell.

[^issue-314]: https://github.com/cofin/vertebra/issues/314
[^static-export]: repo:src/py/vertebra/build/spa.py::export_static_spa
[^bundle]: repo:src/py/vertebra/build/spa.py::_bundle
[^compile-worker]: repo:src/py/vertebra/build/spa.py::_compile_worker
[^bundle-sw]: repo:src/py/vertebra/build/spa.py::_bundle_service_worker
[^resolve-frontend-path]: repo:src/py/vertebra/build/_config.py::BuildConfig
[^tauri-target]: repo:src/py/vertebra/build/tauri.py::resolve_tauri_target
[^doctor]: repo:src/py/vertebra/cli/doctor.py::FrontendDoctor
[^zod-codegen]: repo:src/py/vertebra/build/codegen/zod.py::ZodGenerator
[^bun-resolution]: https://bun.sh/docs/runtime/modules
