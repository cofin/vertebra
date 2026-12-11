---
type: Task
id: "spa-build-config:ch01:t02"
chapter_id: ch01-frontend-root
title: Frontend-first Tauri public_dir and doctor scan
description: Resolve [tool.vertebra.tauri].public_dir through one TauriConfig.resolve_public_dir method shared by Tauri exports and vtb doctor, reject directories that contain frontend_root or overlap its src and node_modules, and cover a src/py plus src/js Tauri export end to end.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["spa-build-config:ch01:t01"]
read_set:
  - .agents/bundles/specs/spa-build-config/chapters/ch01-frontend-root/spec.md
  - src/py/vertebra/build/tauri.py
  - src/py/vertebra/build/_config.py
  - src/py/vertebra/cli/doctor.py
  - src/py/tests/unit/build/test_tauri_target_and_executor.py
  - src/py/tests/unit/cli/test_doctor_cli.py
files:
  - src/py/vertebra/build/tauri.py
  - src/py/vertebra/cli/doctor.py
tests:
  - src/py/tests/unit/build/test_tauri_target_and_executor.py
  - src/py/tests/unit/cli/test_doctor_cli.py
estimated_loc: 195
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: 209838d8dfd7a13feb6316d310789cc02a282551
last_verified_at: "2026-12-11T01:48:48Z"
last_verified_commit: 6e92eb109715013c1ffceeba76d055fbedac2258
verification_evidence: "ruff check/format + mypy + pyright tauri.py doctor.py clean; pytest test_tauri_target_and_executor.py test_doctor_cli.py 48 passed"
sources:
  - id: tauri-target
    resource: repo:src/py/vertebra/build/tauri.py::resolve_tauri_target
    title: "Tauri target path resolution and guards"
  - id: tauri-config
    resource: repo:src/py/vertebra/build/tauri.py::TauriConfig
    title: "[tool.vertebra.tauri] configuration"
  - id: build-config
    resource: repo:src/py/vertebra/build/_config.py::BuildConfig
    title: "BuildConfig.resolve_frontend_path"
  - id: doctor
    resource: repo:src/py/vertebra/cli/doctor.py::FrontendDoctor
    title: "vtb doctor protected-metadata scan"
  - id: tauri-tests
    resource: repo:src/py/tests/unit/build/test_tauri_target_and_executor.py::test_export_tauri_spa_with_frontend_root_exports_sources_and_public
    title: "Existing Tauri frontend_root export test"
  - id: doctor-tests
    resource: repo:src/py/tests/unit/cli/test_doctor_cli.py::test_doctor_out_of_tree_tauri_public_dir_reports_diagnostic_without_crashing
    title: "Existing doctor out-of-tree public_dir test"
tags: [build, tauri, doctor, frontend]
---

## Objective & Scope Boundary

Make the `TauriConfig.public_dir`[^tauri-config] override follow the frontend-first rule that `entry` and `html_template` already use.
Apply it in `resolve_tauri_target`[^tauri-target] and in `FrontendDoctor`[^doctor].
Out of scope: `conf_path` and `frontend_dist`, which stay project-root outputs, and any `spa.py` change.
This task depends on t01 only because its end-to-end Tauri test imports a project-root module.

## Bounded Read Manifest

- `src/py/vertebra/build/tauri.py`: `resolve_tauri_target`, `_resolve_project_subpath`, `export_tauri_spa`.
- `src/py/vertebra/build/_config.py`: `BuildConfig.resolve_frontend_path`[^build-config] (read only).
- `src/py/vertebra/cli/doctor.py`: `FrontendDoctor.run`, `_check_protected_metadata_exposure`.
- Existing tests[^tauri-tests][^doctor-tests].

## Contracts & Edge Cases

- Add `TauriConfig.resolve_public_dir(self, project_dir: Path, build_config: BuildConfig) -> Path | None` with the docstring in chapter spec section 2.2. It returns `None` when `public_dir` is unset and otherwise calls `build_config.resolve_frontend_path(project_dir, self.public_dir, field_name="public_dir")`, then applies the checks below.
- In `resolve_tauri_target`, set `public_dir = cfg.resolve_public_dir(root, bcfg)`.
- Raise `ValueError(f"Tauri public_dir {cfg.public_dir!r} must name a dedicated directory outside frontend sources")` when `frontend_root.is_relative_to(public_dir)`, or when `_paths_overlap(public_dir, p)` holds for `p` in `(frontend_root / "src", frontend_root / "node_modules")`. The first check also rejects the project root.
- Then raise `ValueError(f"Tauri public_dir {self.public_dir!r} overlaps protected directory {protected}")` when the directory overlaps `(project_dir / self.conf_path).resolve().parent` or `project_dir / name` for each name in `_PROTECTED_TOP_LEVEL_DIRS` except `public`. A protected directory that contains `frontend_root` is skipped when the resolved directory sits inside `frontend_root`, so `src/js/public-desktop` stays valid with `frontend_root = "src/js"`.
- `"."`, `..` segments (including in-project values such as `"assets/../desktop"`), backslashes, absolute paths, and symlinked segments raise the `ValueError` that `resolve_frontend_path` already produces.
- When the directory exists under neither base, the result is the frontend candidate. `_copy_public` skips a missing directory, so the output does not change.
- The existing overlap check against `frontend_dist` still runs on the resolved `public_dir`.
- `_check_protected_metadata_exposure(self, build_config: BuildConfig, frontend_root: Path, tauri_config: TauriConfig | None, issues: list[DoctorIssue]) -> None` calls `tauri_config.resolve_public_dir(self.project_dir, build_config)`. Doctor runs no separate path logic.
- On `ValueError`, doctor appends the existing warning naming the rejected value and does not scan that directory. Its message keeps `outside the project root` and appends the error text.
- Update the `TauriConfig.public_dir` docstring to say it resolves relative to `frontend_root` with a project-prefixed fallback.

## Test Matrix

| Test (file) | Cases | Assertions |
| --- | --- | --- |
| `test_resolve_tauri_target_resolves_public_dir_frontend_first_with_project_fallback` (`test_tauri_target_and_executor.py`) | Parametrize: `"public-desktop"` existing under `src/js/` resolves there. `"src/js/public-desktop"` existing only at the project path falls back to it. `"public-desktop"` existing under both resolves to the frontend one. | `plan.public_dir` equals the expected resolved path. |
| `test_resolve_tauri_target_rejects_public_dir_naming_roots_or_escaping` (`test_tauri_target_and_executor.py`) | Parametrize: `"."`, `"src/js"` (equal to `frontend_root`), `"src"` (create both `src/js/src/` and the project `src/`), `"assets/../desktop"`, `"../outside"`, and a symlinked segment | `pytest.raises(ValueError)` |
| `test_export_tauri_spa_polyglot_src_js_layout_resolves_packages_and_public_dir` (`test_tauri_target_and_executor.py`, skip without Bun) | Use `src/py/app/__init__.py`, `src/js/node_modules/pkg`, and `src/js/src/main.ts` importing `../../../.vertebra/generated/schemas.ts`, which imports `pkg`. Add `src/js/public-desktop/marker.txt`, `src-tauri/tauri.conf.json` with `frontendDist = "../native-dist"`, and `[tool.vertebra.tauri] public_dir = "public-desktop"`. | `export_tauri_spa` succeeds. `native-dist/marker.txt` is copied. The main bundle contains the `pkg` label. |
| `test_doctor_scans_tauri_public_dir_relative_to_frontend_root` (`test_doctor_cli.py`) | `frontend_root = "src/js"`, Tauri `public_dir = "public-desktop"`, and `src/js/public-desktop/.litestar.json` | A `protected_metadata_exposure` warning names `src/js/public-desktop/.litestar.json`. |
| `test_doctor_warns_and_skips_rejected_tauri_public_dir` (`test_doctor_cli.py`) | `frontend_root = "src/js"`, Tauri `public_dir = "src"`, with `src/js/src/.litestar.json` present | A `protected_metadata_exposure` warning names `'src'` and contains `outside the project root`. No issue names `src/js/src/.litestar.json`. |

The existing doctor out-of-tree test and the Tauri `public-dir = "desktop-public"` load test stay green.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/tauri.py src/py/vertebra/cli/doctor.py src/py/tests/unit/build/test_tauri_target_and_executor.py src/py/tests/unit/cli/test_doctor_cli.py
uv run --no-sync ruff format --check src/py/vertebra/build/tauri.py src/py/vertebra/cli/doctor.py src/py/tests/unit/build/test_tauri_target_and_executor.py src/py/tests/unit/cli/test_doctor_cli.py
uv run --no-sync mypy src/py/vertebra/build/tauri.py src/py/vertebra/cli/doctor.py
uv run --no-sync pytest src/py/tests/unit/build/test_tauri_target_and_executor.py src/py/tests/unit/cli/test_doctor_cli.py -q --tb=short
```

## Acceptance Criteria

- `public_dir` resolution matches `entry` and `html_template` resolution for every case in the matrix.
- With `frontend_root = "."` every existing Tauri and doctor test passes unchanged.
- `_resolve_project_subpath` keeps serving `conf_path` and `frontend_dist`. Remove it only if it has no remaining caller.

[^tauri-target]: repo:src/py/vertebra/build/tauri.py::resolve_tauri_target
[^tauri-config]: repo:src/py/vertebra/build/tauri.py::TauriConfig
[^build-config]: repo:src/py/vertebra/build/_config.py::BuildConfig
[^doctor]: repo:src/py/vertebra/cli/doctor.py::FrontendDoctor
[^tauri-tests]: repo:src/py/tests/unit/build/test_tauri_target_and_executor.py::test_export_tauri_spa_with_frontend_root_exports_sources_and_public
[^doctor-tests]: repo:src/py/tests/unit/cli/test_doctor_cli.py::test_doctor_out_of_tree_tauri_public_dir_reports_diagnostic_without_crashing
