---
type: Task
id: "spa-build-config:ch03:t02"
chapter_id: ch03-worker-entries
title: Tag staged bundles and map .js worker specifiers
description: Set ManifestEntry.target for staged worker and service-worker bundles, and let the browser URL rewrite map .js, .mjs, and .jsx specifiers to TypeScript worker sources, with static and Tauri tests.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["spa-build-config:ch03:t01"]
read_set:
  - .agents/bundles/specs/spa-build-config/chapters/ch03-worker-entries/spec.md
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/_assets.py
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/build/test_tauri_target_and_executor.py
files:
  - src/py/vertebra/build/spa.py
tests:
  - src/py/tests/unit/build/test_spa_export.py
  - src/py/tests/unit/build/test_tauri_target_and_executor.py
estimated_loc: 160
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: 9317786ec554abe9b057851ad500af579e10312e
last_verified_at: "2026-12-11T04:27:42Z"
last_verified_commit: 6ce178ef6005c6dba66c751575ea8a5bd22624b9
verification_evidence: "ruff check/format + mypy + pyright clean; pytest test_assets.py test_spa_export.py test_tauri_target_and_executor.py test_doctor_cli.py 153 passed, 2 skipped, including .js/.mjs/.jsx swaps and exact-match precedence; 4 SDK-client tests need the gitignored server/_js/bundle, absent in this worktree"
sources:
  - id: stage-worker
    resource: repo:src/py/vertebra/build/spa.py::_stage_worker
    title: "Worker staging and manifest entry"
  - id: bundle-sw
    resource: repo:src/py/vertebra/build/spa.py::_bundle_service_worker
    title: "Service worker bundle and manifest entry"
  - id: bun-driver
    resource: repo:src/py/vertebra/build/spa.py::_BUN_DRIVER
    title: "Browser Bun driver with worker URL rewrite plugin"
  - id: worker-test
    resource: repo:src/py/tests/unit/build/test_spa_export.py::test_static_export_worker_explicit_output_aligns_with_cross_origin_isolation_and_skips_hmr
    title: "Existing worker isolation test"
  - id: warn-test
    resource: repo:src/py/tests/unit/build/test_spa_export.py::test_static_export_warns_only_for_unreferenced_hashed_workers
    title: "Existing unreferenced-worker warning test"
tags: [build, workers, bundler, tauri]
---

## Objective & Scope Boundary

Tag staged bundles with `target` in `_stage_worker`[^stage-worker] and `_bundle_service_worker`[^bundle-sw].
Extend the `_BUN_DRIVER`[^bun-driver] `vertebra-worker-urls` plugin with TypeScript extension swaps.
Out of scope: the `_WORKER_BUN_DRIVER` and `_SW_BUN_DRIVER` scripts, nested workers, and `_assets.py`, which t01 owns.

## Bounded Read Manifest

- `src/py/vertebra/build/spa.py`: `_BUN_DRIVER`, `_stage_worker`, `_bundle_service_worker`, and the hashed-worker warning loop in `export_static_spa`.
- `src/py/tests/unit/build/test_spa_export.py`: the worker tests[^worker-test][^warn-test].
- `src/py/tests/unit/build/test_tauri_target_and_executor.py`: `_write_tauri_project` and the frontend_root export test.

## Contracts & Edge Cases

- `_stage_worker` builds `ManifestEntry(..., target="worker")`, and `_bundle_service_worker` builds `ManifestEntry(..., target="service-worker")`.
- In `_BUN_DRIVER`, define `const tsSwaps = { ".js": [".ts", ".tsx"], ".mjs": [".mts"], ".jsx": [".tsx"] };`.
- Define `candidatesFor(spec)` returning `workerExts.map((ext) => spec + ext)` followed by the swap candidates for the matching suffix.
- The replace callback iterates `candidatesFor(spec)` and resolves each candidate against `baseDir`.
- Exact candidates stay first, so a configured `w.js` wins over `w.ts`.
- A specifier with no configured match stays unchanged, and `rewrittenWorkers` gains no entry for it.
- The Python raw string keeps single backslashes for regex escapes, because `_BUN_DRIVER` is an `r"""..."""` literal.

## Test Matrix

| Test (file) | Setup | Assertions |
| --- | --- | --- |
| `test_static_export_maps_js_worker_specifier_to_typescript_entry` (`test_spa_export.py`, skip without Bun) | Hashed worker entry `src/calc.worker.ts`. `main.ts` uses `new Worker(new URL("./calc.worker.js", import.meta.url), { type: "module" })`. Capture logging with `caplog`. | The main bundle contains `new URL("./calc.worker-<8 hex>.js", import.meta.url)`, and that file exists. There is no `was not referenced` warning. |
| `test_static_export_manifest_tags_worker_targets_for_isolation_policy` (`test_spa_export.py`, skip without Bun) | `asset_base_url = "/lab/"` with a browser entry, a hashed worker, and a service worker `sw.js` | `manifest.json` has the worker `"target": "worker"`, `sw.js` `"target": "service-worker"`, and the main entry `"target": null`. `AssetManifest.from_file(out / "manifest.json").worker_paths("/lab/")` equals `("/lab/calc.worker-<hash>.js",)`, and `CrossOriginIsolationPolicy(mode="require-corp", frontend_prefix="/lab", worker_paths=...)` constructs. |
| `test_export_tauri_spa_emits_worker_bundle_with_manifest_target` (`test_tauri_target_and_executor.py`, skip without Bun) | Tauri project with a worker entry `src/geo.worker.ts` and `output = "workers/geo.js"`. `main.ts` references `./geo.worker.ts`. | `native-dist/workers/geo.js` exists. Its manifest entry has `target == "worker"` and `integrity` starting with `sha384-`. `index.html` does not mention `geo`. The main bundle contains `new URL("./workers/geo.js", import.meta.url)`. |

Existing worker tests stay green. Update any assertion that compares a full manifest entry dictionary so it includes the `target` key.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py
uv run --no-sync ruff format --check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py
uv run --no-sync mypy src/py/vertebra/build/spa.py
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py -q --tb=short
```

## Acceptance Criteria

- The `.js` specifier test fails on the current code because the URL is not rewritten and the warning fires. It passes after the change.
- Every staged worker and service-worker manifest entry has a non-null `target`, and browser graph entries keep `null`.

[^stage-worker]: repo:src/py/vertebra/build/spa.py::_stage_worker
[^bundle-sw]: repo:src/py/vertebra/build/spa.py::_bundle_service_worker
[^bun-driver]: repo:src/py/vertebra/build/spa.py::_BUN_DRIVER
[^worker-test]: repo:src/py/tests/unit/build/test_spa_export.py::test_static_export_worker_explicit_output_aligns_with_cross_origin_isolation_and_skips_hmr
[^warn-test]: repo:src/py/tests/unit/build/test_spa_export.py::test_static_export_warns_only_for_unreferenced_hashed_workers
