---
type: Task
id: native-hot-paths:ch10:t10
chapter_id: ch10-sidecar-startup
title: Lighter isolated dev rebuild
description: Measure the isolated dev-mode rebuild, then skip minification and reuse one SDK client copy per dev session so each file change costs less.
status: draft
state: completed
priority: low
verification_strategy: measure-first-then-export-and-orchestrator-tests
worksheet_format: compact
depends_on: ["native-hot-paths:ch10:t09"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/_import_map.py
  - src/py/tests/unit/framework/test_orchestrator.py
  - src/py/tests/unit/build/test_spa_export.py
files:
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/build/spa.py
tests:
  - src/py/tests/unit/framework/test_orchestrator.py
  - src/py/tests/unit/build/test_spa_export.py
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: 6136d5a6
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch10-sidecar-startup/spec.md
    title: Chapter spec section 2.11
tags: [dev-mode, frontend, build, performance]
---
# Lighter isolated dev rebuild

## Objective & Scope Boundary

Fix brief item 7, which the brief marks SUSPECTED. [^chapter-spec] The planner measured it: the finding is real and small on a small project. Step one of this task repeats the measurement on the executor's host and records it. Step two applies the lighter path. The production export and the non-isolated native dev path are not changed. Use the ch01 names `vertebra.build._vite` and `_run_vite`.

## Bounded Read Manifest

Read chapter spec section 2.11 for the planner's numbers. In `_orchestrator.py`, read `_run_native` and its nested `build` and `_dev_loop`. In `spa.py`, read `export_static_spa`, `_sdk_aliases`, `_bundle`, and `_BUN_DRIVER`. In `_import_map.py`, read `ImportMapGenerator.sync_wheel_client`.

## Contracts & Edge Cases

Step one, before any edit:

- Create the fixture: `pyproject.toml` with `[tool.vertebra] entry = "src/main.ts"`; `src/main.ts` importing `./helper`, `./main.css`, and a dynamic `./lazy`; `public/robots.txt`.
- Time seven calls of `export_static_spa(project, config, asset_base_url="/app/", development=True)`, drop the first, and take the median.
- Profile one call with `cProfile` and record the cumulative time of `sync_wheel_client` and of `subprocess.run`.
- Planner result on an Apple M1 Max: 64 ms median, 28 ms in `sync_wheel_client` for 81 files, 23 ms in the Bun subprocess.

Step two:

- `export_static_spa` gains the keyword `sdk_client: Path | None = None`. It resolves the client once, `sdk_client` or `ImportMapGenerator.sync_wheel_client(scratch)`, and passes it to `_sdk_aliases(client)`, which reads `package.json` and the client files from that directory. With `sdk_client` given, `sync_wheel_client` is not called.
- `_bundle` adds `"minify": not development` to the Bun request. `_BUN_DRIVER` reads `minify` from the request in place of the literal `true`.
- `BuildOrchestrator` gains `self._dev_sdk_client: Path | None = None`. In `_run_native`, when `dev` and `self._frontend_base is not None`, it calls `ImportMapGenerator.sync_wheel_client(self.project_dir / ".vertebra" / "dev-sdk")` once before the first build and stores the result.
- The nested `build` passes `sdk_client=self._dev_sdk_client` to `export_static_spa`.
- Precompression is already skipped for `development=True` by t09.
- `.vertebra` is a protected path in `_output_directory`, so the SDK copy cannot collide with the output directory.

Edge cases:

| Case | Behavior |
| --- | --- |
| `sync_wheel_client` returns `None` | `sdk_client` is `None`; the export resolves no SDK aliases, as today |
| SDK package upgraded during a dev session | The copy is refreshed on the next dev start, not per rebuild |
| Production `build_static` | Passes no `sdk_client`; copies into scratch per build, as today |
| Rebuild fails | The previous output stays published and the loop logs, as today |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types, JSON through `vertebra.utils.serializers`.

## Test Matrix

| Behavior | Test file and name | Expectation |
| --- | --- | --- |
| SDK copied once per session | `test_orchestrator.py::test_isolated_dev_reuses_one_sdk_client_copy` (add) | Wrap `ImportMapGenerator.sync_wheel_client` with a counting wrapper that calls the real one; start isolated dev, touch a source file twice, wait for two rebuilds; the count is 1 |
| Dev output is not minified | `test_spa_export.py::test_development_export_skips_minification_and_precompression` (add) | A local named `veryLongLocalIdentifierName` appears in the development entry and not in the production entry |
| Dev output has no siblings | Same test | No `.zst`, `.br`, or `.gz` file in the development output |
| Dev output still reloads | `test_spa_export.py` existing HMR assertions | `vertebra-hmr.js` is written and referenced |
| `sdk_client` honored | `test_spa_export.py::test_static_export_uses_supplied_sdk_client` (add) | With a supplied directory, an import of `@vertebra/client` resolves and `sync_wheel_client` is not called |
| Existing dev loop | `test_orchestrator.py::test_native_dev_retains_watcher_and_rebuilds_on_change` | Passes unchanged |

## Verification

Each command finishes in under 60 seconds. No Rust changes, so `make dev` is not needed beyond the t08 build.

```bash
uv run --no-sync ruff check --fix src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/spa.py src/py/tests/unit/framework/test_orchestrator.py src/py/tests/unit/build/test_spa_export.py
uv run --no-sync ruff format src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/spa.py src/py/tests/unit/framework/test_orchestrator.py src/py/tests/unit/build/test_spa_export.py
uv run --no-sync mypy src/py/vertebra/build/_orchestrator.py src/py/vertebra/build/spa.py
uv run --no-sync pytest src/py/tests/unit/framework/test_orchestrator.py -q
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py -q -k "not firefox"
```

## Acceptance Criteria

- Step one's numbers are recorded below before any production edit.
- The listed tests pass.
- The development export median on the fixture, called with `sdk_client` set, is at or below 40 ms on an Apple M-series host, or at or below 0.65 times the step-one median elsewhere.

| Measure | Planner (M1 Max) | Before (executor) | After (executor) |
| --- | --- | --- | --- |
| Development export, median of six | 64 ms | 58.7 ms | 30.9 ms |
| `sync_wheel_client` per rebuild | 28 ms | 22.1 ms | 0 ms after the first build |
| Bun subprocess per rebuild | 23 ms | 24.7 ms | 27.9 ms |

## Notes & Discoveries

- Step one ran after the production edits were on disk, so the "before" numbers come from the `dd43135e` `spa.py` loaded from `git show` as a separate module against the same fixture. The before and after runs share the host, the fixture, and the Bun binary.
- Two runs at load average 5.7 gave 58.7 and 58.9 ms before, and 30.9 and 31.5 ms after. `cProfile` put `sync_wheel_client` at 22.1 to 24.0 ms per export before and absent after; the Bun subprocess stayed at 23 to 28 ms. The after median meets the 40 ms target.
- `test_isolated_dev_reuses_one_sdk_client_copy` wraps `sync_wheel_client` and the orchestrator's `export_static_spa` with pass-through counters. It waits for the initial export and two rebuilds, then asserts one copy into `.vertebra/dev-sdk` and one `sdk_client` value across all exports.

[^chapter-spec]: [Chapter spec](../spec.md) — measured dev rebuild cost and the lighter path.
