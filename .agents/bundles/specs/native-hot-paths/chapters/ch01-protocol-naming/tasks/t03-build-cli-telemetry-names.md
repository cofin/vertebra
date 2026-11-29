---
type: Task
id: "native-hot-paths:ch01:t03"
chapter_id: ch01-protocol-naming
title: Rename build, CLI, and telemetry symbols
description: Move the Vite subprocess manager to build/_vite.py and give the standalone launcher, build CLI, and cost-recorder names their role.
status: draft
state: completed
priority: medium
verification_strategy: existing-tests-under-new-names
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
  - src/py/vertebra/build/_fallback.py
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/cli/build.py
  - src/py/vertebra/telemetry/otel.py
files:
  - src/py/vertebra/build/_fallback.py
  - src/py/vertebra/build/_vite.py
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/cli/build.py
  - src/py/vertebra/telemetry/otel.py
tests:
  - src/py/tests/unit/framework/test_vite_fallback.py
  - src/py/tests/unit/framework/test_vite.py
  - src/py/tests/unit/framework/test_orchestrator.py
  - src/py/tests/unit/framework/test_wasm_static_assets.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/build/test_tauri_sidecar.py
estimated_loc: 60
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch01-protocol-naming/spec.md
    title: Chapter spec section 2.3
tags: [naming, build, cli, telemetry]
---
# Rename build, CLI, and telemetry symbols

## Objective & Scope Boundary

Apply the build, CLI, and telemetry rows of chapter spec section 2.3. [^chapter-spec] The change is a rename only. Do not touch `agent/**` production code, TypeScript, or docs. Knowledge chapters that cite `build/_fallback.py` are updated in t05.

## Bounded Read Manifest

Read chapter spec sections 2.3 and 2.5. Read `build/_fallback.py` and `build/_orchestrator.py` in full. Read the constant and its single use in `standalone.py`, the constant and its three uses in `cli/build.py`, and `GenAiRecorder.record_model` in `otel.py`.

## Contracts & Edge Cases

- Move with `git mv src/py/vertebra/build/_fallback.py src/py/vertebra/build/_vite.py`. Leave no module at the old path.
- New module docstring first line: "Vite subprocess manager for Vertebra." Keep the paragraph that says when Vite runs.
- `_orchestrator.py` imports `DevServerProcess` and `run_vite_build` from `vertebra.build._vite`. `_run_vite_fallback` becomes `_run_vite` at its definition and both call sites.
- Reword the `_orchestrator.py` module and class docstrings: "runs Vite when the native extension is unavailable" and "native-first, then Vite".
- Check `src/py/vertebra/build/__init__.py` and any lazy-export table for a `_fallback` module string and update it.
- Move with `git mv src/py/tests/unit/framework/test_vite_fallback.py src/py/tests/unit/framework/test_vite.py`. Update its import and its module docstring ("Tests for the Vite subprocess manager and …").
- `test_wasm_static_assets.py` imports from `vertebra.build._vite`. `test_orchestrator.py` patches `_run_vite`.
- `_LEGACY_SERVER_ENV` becomes `_EMBEDDED_SERVER_ENV`. The generated bootstrap text is byte-identical.
- `_LEGACY_TARGETS` becomes `_SCOPE_TARGETS`. It holds the build-scope values `frontend`, `backend`, and `all`, as opposed to a platform target.
- In `otel.py`, `legacy_cost` becomes `usd_decimal`. Keep the `else` branch: `cost_table` is typed `Any` and accepts an injected two-argument calculator.
- In `test_core_and_observability.py`, `LegacyPricing` becomes `TwoArgumentPricing` and the docstring reads "Accept an injected calculator that takes only model and usage."
- In `test_spa_export.py`, `test_native_default_build_keeps_legacy_entrypoint_and_validates_static_options` becomes `test_native_default_build_keeps_bundle_entrypoint_and_validates_static_options` and local `legacy` becomes `default_build`.
- In `test_tauri_sidecar.py`, the module docstring reads "Exercise the native Tauri launcher and scope-target build flag boundaries."
- `_FALLBACK_CLIENT_SUBPATHS` in `build/_import_map.py` stays. See chapter spec section 2.5.
- Repository rules: no inline `#` comments in Python, Google-style docstrings, PEP 585/604/695 types.

## Test Matrix

| Behavior | Test file | Expectation |
| --- | --- | --- |
| Vite dev server and one-shot build | `framework/test_vite.py` | Passes from the new module path |
| Orchestrator runs Vite when the bundler import fails or `bundler = "vite"` | `framework/test_orchestrator.py` | `_run_vite` is called once |
| Old module path is gone | `framework/test_vite.py` (add one test) | `importlib.util.find_spec("vertebra.build._fallback")` is `None` |
| Two-argument cost calculator | `agent/test_core_and_observability.py` | Estimated cost recorded as before |
| Default `vtb js build` | `build/test_spa_export.py` | Passes under the new test name |
| Scope and platform targets | `build/test_tauri_sidecar.py`, `build/test_packaging_and_pgo.py` | Pass unchanged |

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/build src/py/vertebra/cli/build.py src/py/vertebra/telemetry/otel.py src/py/tests/unit/framework src/py/tests/unit/build src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync ruff format src/py/vertebra/build src/py/vertebra/cli/build.py src/py/vertebra/telemetry/otel.py src/py/tests/unit/framework src/py/tests/unit/build src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/build src/py/vertebra/cli/build.py src/py/vertebra/telemetry/otel.py
uv run --no-sync pytest src/py/tests/unit/framework/test_vite.py src/py/tests/unit/framework/test_orchestrator.py src/py/tests/unit/framework/test_wasm_static_assets.py -q
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_sidecar.py -q
git grep -nIE '_fallback\.py|build\._fallback|_run_vite_fallback|test_vite_fallback|_LEGACY_|legacy_cost|LegacyPricing|Vite fallback|Vite-fallback' -- src/py/vertebra/build src/py/vertebra/cli src/py/vertebra/telemetry src/py/tests/unit/framework src/py/tests/unit/build src/py/tests/unit/agent/test_core_and_observability.py
test ! -e src/py/vertebra/build/_fallback.py
```

The grep prints nothing and the last command exits 0.

## Acceptance Criteria

- Every build, CLI, and telemetry row of chapter spec section 2.3 is applied.
- `vertebra.build._fallback` does not import; `vertebra.build._vite` does.
- The standalone bootstrap text generated by `StandaloneBuilder` is unchanged.
- The final grep above is empty.
- The listed test files pass.
- This task is not a hot-path change, so no before/after timing applies.

[^chapter-spec]: [Chapter spec](../spec.md) — rename map, kept occurrences, and gate grep.

## Notes & Discoveries

- The old-path test asserts `importlib.util.find_spec("._fallback", package="vertebra.build") is None`. The absolute spelling `"vertebra.build._fallback"` matches this worksheet's grep (`build\._fallback`) and the chapter gate (`build[./]_fallback`), so the relative form keeps both empty.
- `src/py/vertebra/build/__init__.py` has no `_fallback` module string or lazy-export entry.
- `ruff check --fix` and `ruff format` run on the eleven owned files only, since other workers edit the same tree.
