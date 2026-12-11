---
type: Task
id: "spa-build-config:ch01:t01"
chapter_id: ch01-frontend-root
title: Bun subprocess NODE_PATH from frontend_root
description: Give the browser, worker, and service-worker Bun subprocesses an environment whose NODE_PATH starts with frontend_root/node_modules, so sources outside frontend_root resolve frontend packages.
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/spa-build-config/chapters/ch01-frontend-root/spec.md
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/_config.py
  - src/py/tests/unit/build/test_spa_export.py
files:
  - src/py/vertebra/build/spa.py
tests:
  - src/py/tests/unit/build/test_spa_export.py
estimated_loc: 140
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: 0aa8a62799b58bf818deedff08aab019b05240fe
last_verified_at: "2026-12-11T01:48:48Z"
last_verified_commit: 78e64bdde5392b133ff8dfd3fee93d8d10d66f5c
verification_evidence: "ruff check/format + mypy + pyright clean; pytest test_spa_export.py polyglot cases 2/2 pass, including frontend package shadowing a same-named caller NODE_PATH package; 4 SDK-client tests need the gitignored server/_js/bundle, absent in this worktree"
sources:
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
  - id: spa-tests
    resource: repo:src/py/tests/unit/build/test_spa_export.py::test_static_export_resolves_entries_public_and_node_modules_from_frontend_root
    title: "Existing frontend_root static export test"
tags: [build, frontend, bundler, regression]
---

## Objective & Scope Boundary

Add `_bun_env(frontend_root)` to `spa.py` as specified in the chapter spec section 2.2.
Thread its result through `_bundle`[^bundle], `_compile_worker`[^compile-worker], and `_bundle_service_worker`[^bundle-sw] as `subprocess.run(env=...)`.
`export_static_spa`[^static-export] computes it once.
Out of scope: Tauri path handling (t02), templates (ch02), and worker manifest changes (ch03).

## Bounded Read Manifest

- `src/py/vertebra/build/spa.py`: `export_static_spa`, `_bundle`, `_compile_worker`, `_bundle_service_worker`.
- `src/py/vertebra/build/_config.py`: `BuildConfig.resolve_frontend_root` and `resolve_frontend_path` (read only).
- `src/py/tests/unit/build/test_spa_export.py`: `_project` helper and the existing frontend_root test[^spa-tests].

## Contracts & Edge Cases

- `_bun_env(frontend_root: Path) -> dict[str, str] | None` returns `None` when `frontend_root / "node_modules"` is not a directory.
- Otherwise it returns `dict(os.environ)` with `NODE_PATH = os.pathsep.join([str(frontend_root / "node_modules"), *existing])`. `existing` is the non-empty entries of the current `NODE_PATH`.
- It never mutates `os.environ`.
- The three subprocess helpers take keyword-only `env: Mapping[str, str] | None = None` and pass `env=env` to `subprocess.run`. Converting a `Mapping` with `dict(env)` is acceptable.
- Call `_bun_env` after `_output_directory` validation and before the first Bun subprocess.
- Write Google-style docstrings with no inline comments.

## Test Matrix

Add one test to `test_spa_export.py`, skipped when Bun is absent:

| Test | Setup | Assertions |
| --- | --- | --- |
| `test_static_cli_polyglot_src_js_layout_resolves_frontend_packages_for_project_root_sources` (parametrize `caller_node_path` over `None` and `"extra"`) | Project root has `pyproject.toml` with `frontend_root = "src/js"`, `entry = "src/main.ts"`, `outdir = "src/py/app/static/dist"`, and `precompress = false`. Add a worker entry `shared/calc.worker.ts` (`output = "calc.worker.js"`) and a service-worker entry `shared/sw.ts` (`output = "sw.js"`). Create `src/js/node_modules/pkg`, `src/js/public/logo.txt`, and `.vertebra/generated/schemas.ts` importing `pkg`. `src/js/src/main.ts` imports the schema module. Both `shared/*.ts` files import `pkg`. For `"extra"`, `monkeypatch.setenv("NODE_PATH", <tmp>/extra_modules)` holds `extra-pkg`, and `main.ts` also imports it. For `None`, `monkeypatch.delenv("NODE_PATH", raising=False)`. Run `CliRunner().invoke(js, ["build", "--target", "static"])` after `monkeypatch.chdir(tmp_path)`. | Exit code 0. Output lives under `src/py/app/static/dist`. The hashed main bundle contains the `pkg` label, plus the `extra-pkg` label in the `"extra"` case. `calc.worker.js` and `sw.js` contain the `pkg` label. `logo.txt` is copied. `os.environ.get("NODE_PATH")` is unchanged after the build. |

The existing frontend_root, worker, and service-worker tests stay green unchanged.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py
uv run --no-sync ruff format --check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py
uv run --no-sync mypy src/py/vertebra/build/spa.py
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py -q --tb=short
```

## Acceptance Criteria

- The new test fails on the current code with a Bun `Could not resolve: "pkg"` error and passes after the change.
- All three Bun subprocess calls receive the same environment object.
- No caller-visible signature of `export_static_spa` changes.

[^static-export]: repo:src/py/vertebra/build/spa.py::export_static_spa
[^bundle]: repo:src/py/vertebra/build/spa.py::_bundle
[^compile-worker]: repo:src/py/vertebra/build/spa.py::_compile_worker
[^bundle-sw]: repo:src/py/vertebra/build/spa.py::_bundle_service_worker
[^spa-tests]: repo:src/py/tests/unit/build/test_spa_export.py::test_static_export_resolves_entries_public_and_node_modules_from_frontend_root
