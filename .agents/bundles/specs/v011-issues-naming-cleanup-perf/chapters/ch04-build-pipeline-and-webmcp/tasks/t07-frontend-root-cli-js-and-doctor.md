---
type: Task
id: "ch04-build-pipeline-and-webmcp:t07"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Wire frontend_root into vtb js and vtb doctor CLI commands"
description: "Run vtb js exec inside BuildConfig.frontend_root and scan frontend_root lockfiles and public/ directories in FrontendDoctor."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch04-build-pipeline-and-webmcp:t06"
read_set:
  - "src/py/vertebra/cli/js.py:387-412"
  - "src/py/vertebra/cli/doctor.py:74-266"
  - "src/py/tests/unit/cli/test_cli_js.py:452-478"
  - "src/py/tests/unit/cli/test_doctor_cli.py:63-160"
files:
  - src/py/vertebra/cli/js.py
  - src/py/vertebra/cli/doctor.py
tests:
  - src/py/tests/unit/cli/test_cli_js.py
  - src/py/tests/unit/cli/test_doctor_cli.py
estimated_loc: 115
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-cli-js
    resource: src/py/vertebra/cli/js.py
    title: "vtb js CLI command group"
  - id: src-cli-doctor
    resource: src/py/vertebra/cli/doctor.py
    title: "FrontendDoctor and vtb doctor CLI command"
tags:
  - frontend
  - cli
  - doctor
completed_at: 2026-12-09T23:24:10Z
blocked_reason: null
---

# Task t07: Wire `frontend_root` into `vtb js` and `vtb doctor` CLI Commands

## Objective & Scope Boundary

Complete issue `#314` across the CLI layer in `src/py/vertebra/cli/js.py` [^src-cli-js] and `src/py/vertebra/cli/doctor.py` [^src-cli-doctor]. Run `vtb js exec` in `frontend_root`, validate `frontend_root` diagnostics in `FrontendDoctor`, and scan `frontend_root` for lockfiles and exposed `public/` metadata.

## Bounded Read Manifest

- `src/py/vertebra/cli/js.py:387-412`: Inspect `exec_cmd` argv construction and `subprocess.run` invocation.
- `src/py/vertebra/cli/doctor.py:74-266`: Inspect `FrontendDoctor.run`, `_check_lockfile_runtime_alignment`, and `_check_protected_metadata_exposure`.
- `src/py/tests/unit/cli/test_cli_js.py:452-478`: Inspect `test_js_exec_delegates_to_build_exec_argv`.
- `src/py/tests/unit/cli/test_doctor_cli.py:63-160`: Inspect lockfile and protected metadata exposure tests.

## Symbol & Signature Contracts

Update `src/py/vertebra/cli/js.py` [^src-cli-js]:

- In `exec_cmd(cmd: tuple[str, ...]) -> None`:
  - Resolve `frontend_root = BuildConfig.load(project_dir).resolve_frontend_root(project_dir)`, catching `ValueError` and raising `CLIError(str(exc))`.
  - Check `if not frontend_root.is_dir():` before calling `build_exec_argv` or `subprocess.run`, raising `CLIError(f"Frontend root directory does not exist: {frontend_root}")` so missing directories never trigger the misleading `"Command not found"` `FileNotFoundError` handler.
  - Pass `project_dir=frontend_root` to `build_exec_argv(cmd, project_dir=frontend_root)` and run `subprocess.run(full_cmd, cwd=frontend_root, check=False)`.
  - Note: when `frontend_root` is `"."`, `frontend_root` equals `project_dir.resolve()`, preserving existing tests unchanged.

Update `src/py/vertebra/cli/doctor.py` [^src-cli-doctor]:

- In `FrontendDoctor.run(self) -> DoctorReport`:
  - Load `build_config = BuildConfig.load(self.project_dir)` and resolve `frontend_root = build_config.resolve_frontend_root(self.project_dir)` inside the same `try ... except ValueError` block.
  - On `ValueError`, record a single `DoctorIssue(check="build_config", severity="error", ...)`, reset `build_config = BuildConfig()`, and fall back to `frontend_root = self.project_dir` for remaining checks.
  - Pass `frontend_root` to `_check_lockfile_runtime_alignment(frontend_root, issues)` and `_check_protected_metadata_exposure(frontend_root, tauri_config, issues)`.
- In `_check_tauri_target(self, build_config: BuildConfig, issues: list[DoctorIssue]) -> TauriConfig | None`:
  - Pass `build_config=build_config` into `resolve_tauri_target(self.project_dir, effective_cfg, serve=True, port=dev_port, build_config=build_config)`.
  - This reuses the validated or fallback `BuildConfig` instead of reloading `pyproject.toml`, preventing duplicate `check="tauri_target"` errors when `BuildConfig` or `frontend_root` is invalid.
- In `_check_lockfile_runtime_alignment(self, frontend_root: Path, issues: list[DoctorIssue]) -> None`:
  - Check `(frontend_root / filename).is_file()` across `LOCKFILE_PRIORITY`.
- In `_check_protected_metadata_exposure(self, frontend_root: Path, tauri_config: TauriConfig | None, issues: list[DoctorIssue]) -> None`:
  - Include `frontend_root / "public"` first, plus `self.project_dir / "public"` when distinct, plus `tauri_config.public_dir` when set and inside `self.project_dir`.
  - Keep `_check_manifest_presence`, `_check_tauri_target`, and `_check_codegen_output_freshness` anchored at `self.project_dir`.

## Edge Cases & Error Semantics

- Invalid or symlinked `frontend_root` in `pyproject.toml` raises `CLIError` in `vtb js exec`. In `vtb doctor --json`, it emits one `check="build_config"` error issue and exits with status `1`, without a duplicate `check="tauri_target"` error.
- When `frontend_root = "frontend"` does not yet exist on disk, `vtb js exec` raises `CLIError` naming the missing directory before calling `build_exec_argv` or `subprocess.run`.
- Deduplicate `candidate_dirs` in `_check_protected_metadata_exposure` so files in `public/` are never reported twice when `frontend_root == "."`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/cli/test_cli_js.py`:
  - Add a test with `frontend_root = "frontend"` verifying `vtb js exec vite --version` invokes `build_exec_argv` with `project_dir == tmp_path / "frontend"` and `subprocess.run` with `cwd == tmp_path / "frontend"`.
  - Add negative tests verifying a missing `frontend_root` directory fails with `CLIError` naming the missing directory (not `"Command not found"`) and an escaping `frontend_root` exits non-zero.
- `src/py/tests/unit/cli/test_doctor_cli.py`:
  - Add a test with `frontend_root = "frontend"` verifying `FrontendDoctor` detects conflicting or missing-runtime lockfiles in `frontend/`, detects exposed `tauri.conf.json` / `.litestar.json` inside `frontend/public/`, and still checks `dist/manifest.json` at `project_dir`.
  - Add a test verifying a symlinked `frontend_root` in a Tauri project reports a single `build_config` error in `vtb doctor --json` with zero duplicate `tauri_target` errors.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cli/test_cli_js.py src/py/tests/unit/cli/test_doctor_cli.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/cli/js.py src/py/vertebra/cli/doctor.py
uv run --no-sync mypy src/py/vertebra/cli/js.py src/py/vertebra/cli/doctor.py
uv run --no-sync pyright src/py/vertebra/cli/js.py src/py/vertebra/cli/doctor.py
```

## Acceptance Criteria

- [x] `vtb js exec` resolves local binaries and runs subprocess commands with `cwd` set to `frontend_root`.
- [x] `FrontendDoctor` scans lockfiles and `public/` exposure under `frontend_root` while keeping `outdir`, `tauri.*`, and `.vertebra/` anchored at `project_dir`.
- [x] Invalid or symlinked `frontend_root` surfaces cleanly as a CLI error or `build_config` doctor issue.
- [x] `test_cli_js.py`, `test_doctor_cli.py`, Ruff, Mypy, and Pyright pass cleanly.

## Notes & Discoveries

Verified `vtb js install`, `typecheck`, `test`, and `build` inherit `frontend_root` automatically through `_npm.py`, `_typecheck.py`, `_test_runner.py`, `_orchestrator.py`, `_executor.py`, `spa.py`, and `tauri.py`, all of which call `BuildConfig.resolve_frontend_root`. No caveats encountered during implementation; sandboxed `uv run` requires `UV_CACHE_DIR=/tmp/uv-cache` when `~/.cache/uv` is read-only.

[^src-cli-js]: `src/py/vertebra/cli/js.py` — vtb js CLI command group.
[^src-cli-doctor]: `src/py/vertebra/cli/doctor.py` — FrontendDoctor and vtb doctor CLI command.
