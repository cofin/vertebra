---
okf_version: "0.2"
kind: task
flow_id: ecosystem-parity-and-toolchain
task_id: t05
title: Python Build Toolchain (Multi-Entry SPA, Managed tsgo Typecheck, Native npm, JS Test Dispatcher, Tauri Target, pnpm/yarn Executor)
state: completed
commit: 90dd0b0e
---

# t05: Python Build Toolchain (Multi-Entry SPA, Managed `tsgo` Typecheck, Native npm, JS Test Dispatcher, Tauri Target, `pnpm`/`yarn` Executor)

## Read List

- `src/py/vertebra/build/{_config.py,_orchestrator.py,spa.py,_vite.py,__init__.py}`
- `src/py/vertebra/_bundler.pyi`

## Scope

1. **Multi-entry `BuildConfig`, `_orchestrator.py`, and `spa.py` (`#256`)**: Add `BuildEntryConfig` (`[[tool.vertebra.entries]]` / `[[tool.vtb.entries]]`, `target="browser" | "service-worker"`), `BuildConfig.resolved_entries`, add `"asyncapi"` and `"inertia"` to `CODEGEN_SCHEMA_TARGETS`, pass all entries into `_bundler.BundleConfig`, and build unhashed non-HMR `service-worker` outputs alongside the browser bundle in `export_static_spa`.
2. **Managed `tsgo` typechecker (`#258`)**: Add `build/_typecheck.py` (`TypecheckConfig`, `TypecheckResult`, platform mapping, SHA-256 verification before cache activation, `VERTEBRA_TSGO_BIN` / `--tsgo-bin`, `--offline` mode, `run_typecheck`).
3. **Native npm install orchestration (`#255`)**: Add `build/_npm.py` calling `vertebra._bundler.install_npm_packages` for `[tool.vertebra.js]` / `[tool.vtb.js]` / `package.json`, preserving zero-dep fast path and syncing import maps + `@vertebra/client`.
4. **JS test runner dispatcher (`#257`)**: Add `build/_test_runner.py` discovering `*.test.ts(x)`/`*.spec.ts(x)` and dispatching `--runner auto|native|bun|node`.
5. **Tauri SPA target & lockfile-aware package-manager executor (`litestar-vite 0.35.0`)**: Add `build/tauri.py` (`TauriConfig`, `TauriTargetPlan`, `validate_tauri_dev_url`, `resolve_tauri_target`, `export_tauri_spa`) and `build/_executor.py` (`detect_package_manager`, `resolve_local_bin`, `build_exec_argv`, `build_vite_argv` supporting `bun`, `pnpm`, `yarn`, `deno`, `npm` + `node_modules/.bin`), and wire `_vite.py` onto `build_vite_argv` with bounded stderr ring buffer + stdin EOF shutdown.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/build/test_config.py src/py/tests/unit/build/test_orchestrator.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_typecheck.py src/py/tests/unit/build/test_npm_install.py src/py/tests/unit/build/test_js_test_runner.py src/py/tests/unit/build/test_tauri_target_and_executor.py -q`
