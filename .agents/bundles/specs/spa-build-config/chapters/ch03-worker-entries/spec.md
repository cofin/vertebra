---
type: Spec
flow_id: spa-build-config
title: Worker Entries
description: Worker and service-worker bundles carry target in manifest.json, AssetManifest.worker_paths feeds CrossOriginIsolationPolicy, and .js worker specifiers map to TypeScript worker sources.
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
parent_flow: spa-build-config
chapter_id: ch03-worker-entries
planning_status: complete
depends_on_chapters: [ch02-html-shell]
replan_trigger: null
current_task: null
plan_revision: 2
plan_commit: 06acb8fb6
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.39.0, at: 2026-12-11T00:00:00Z }
verified: [{ by: agent:code-reviewer, at: "2026-12-11T01:17:52Z", commit: 06acb8fb6 }]
sources:
  - id: issue-313
    resource: https://github.com/cofin/vertebra/issues/313
    title: "Dedicated Web Worker entry target and module worker bundling"
  - id: manifest-entry
    resource: repo:src/py/vertebra/build/_assets.py::ManifestEntry
    title: "Single manifest.json entry"
  - id: manifest
    resource: repo:src/py/vertebra/build/_assets.py::AssetManifest
    title: "Asset manifest parser"
  - id: stage-worker
    resource: repo:src/py/vertebra/build/spa.py::_stage_worker
    title: "Worker staging and manifest entry"
  - id: bundle-sw
    resource: repo:src/py/vertebra/build/spa.py::_bundle_service_worker
    title: "Service worker bundle and manifest entry"
  - id: bun-driver
    resource: repo:src/py/vertebra/build/spa.py::_BUN_DRIVER
    title: "Browser Bun driver with worker URL rewrite plugin"
  - id: entry-target
    resource: repo:src/py/vertebra/build/_config.py::EntryTarget
    title: "Entry target literal, not imported by _assets.py"
  - id: isolation-py
    resource: repo:src/py/vertebra/framework/_config.py::CrossOriginIsolationPolicy
    title: "Python cross-origin isolation policy"
  - id: isolation-rs
    resource: repo:src/rs/vertebra-http/src/assets.rs::CrossOriginIsolationPolicy
    title: "Rust isolation header application"
tags: [build, workers, spa, manifest, isolation]
---

<!-- truth: start -->
- `target = "worker"` already builds standalone ESM bundles with a `.wasm` file loader, SRI, precompression, ownership coverage, and no `index.html` tag.
- Bun 1.4.5 leaves `new Worker(new URL("./w.ts", import.meta.url))` unbundled. The existing `vertebra-worker-urls` plugin rewrites the URL for declared worker entries.
- Declared entries stay the design. This chapter adds no auto-discovery.
- Gap: `manifest.json` worker and service-worker entries look identical (`isEntry: false` plus `src`). Code cannot list worker URLs.
- Fix: `ManifestEntry.target: ManifestTarget | None = None`, with `type ManifestTarget = Literal["worker", "service-worker"]` declared in `_assets.py`. `_stage_worker` sets `"worker"`, `_bundle_service_worker` sets `"service-worker"`, and browser graph chunks keep `None`.
- `AssetManifest.worker_paths(prefix)` returns the sorted served paths of `target == "worker"` entries for `CrossOriginIsolationPolicy.worker_paths`.
- Rust already sends COEP to any script fetched with `Sec-Fetch-Dest: worker`. `worker_paths` covers explicit configuration and clients without that header.
- Gap: `new URL("./calc.worker.js", import.meta.url)` for a `calc.worker.ts` entry is not rewritten. The worker then 404s and the unreferenced-worker warning fires.
- Fix: the rewrite also tries `.js` to `.ts` and `.tsx`, `.mjs` to `.mts`, and `.jsx` to `.tsx`, after the exact candidates.
- `manifest.json` gains a `target` key on every entry. It is `null` for browser graph entries.
- Check: Ruff and Mypy on `_assets.py` and `spa.py`, plus `test_assets.py`, `test_spa_export.py`, and `test_tauri_target_and_executor.py`. It runs in under 5 seconds.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Issue 313[^issue-313] asks for worker bundles that pair cleanly with `CrossOriginIsolationPolicy.worker_paths`[^isolation-py].
Fixed `output` names already pair cleanly. Hashed names, the default when `output` is unset, cannot be listed without parsing build output by hand.
TypeScript projects often write `.js` specifiers for `.ts` sources, and the rewrite misses them.

### 1.2 Upstream Execution Baseline

- `_stage_worker`[^stage-worker] and `_bundle_service_worker`[^bundle-sw] build `ManifestEntry(file, src, is_entry=False, integrity=...)` with no target marker.
- `ManifestEntry`[^manifest-entry] has no target field. `AssetManifest`[^manifest] has no worker query.
- The `_BUN_DRIVER`[^bun-driver] rewrite tries `spec + ext` for `ext` in `["", ".ts", ".tsx", ".mts", ".js", ".jsx", ".mjs"]` only.
- Rust `CrossOriginIsolationPolicy.apply`[^isolation-rs] treats explicit `worker_paths` and `Sec-Fetch-Dest: worker | sharedworker | serviceworker` as workers.

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Interface & Dependency Category | Affected Docs |
| --- | --- | --- | --- |
| Manifest | `src/py/vertebra/build/_assets.py::ManifestEntry`, `::AssetManifest` | Public value objects exported from `vertebra.build` | `docs/usage/frontend-and-ssr.md`, `bundler-and-client-sdk.md` |
| Staging | `src/py/vertebra/build/spa.py::_stage_worker`, `::_bundle_service_worker` | Private | none |
| Rewrite plugin | `src/py/vertebra/build/spa.py::_BUN_DRIVER` | Embedded Bun script (external boundary) | `docs/usage/frontend-and-ssr.md` |
| Target literal | `src/py/vertebra/build/_config.py::EntryTarget`[^entry-target] | Public type alias, unchanged. `_assets.py` does not import it. | none |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`.
- `.agents/bundles/knowledge/domains/framework/routing-and-app.md` (`CrossOriginIsolationPolicy` row, read only).
- `.agents/skills/python-framework/SKILL.md` and `.agents/skills/typescript-client/SKILL.md`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R8**: Standalone bundles carry `target` in `manifest.json`. `AssetManifest.worker_paths(prefix)` returns worker URL paths.
- **R9**: `.js`, `.mjs`, and `.jsx` worker specifiers map to configured TypeScript worker sources.

### 2.2 Contracts

`ManifestEntry.target` and `AssetManifest.worker_paths` use the signatures in the root spec section 2.4.

- `_assets.py` declares `type ManifestTarget = Literal["worker", "service-worker"]` and does not import `vertebra.build._config`. Runtime modules that import `_assets.py` (`framework/static.py`, `vite.py`, `fragments.py`, `openapi.py`, Inertia, and SSR) therefore do not load build configuration code. The literal also rules out a never-emitted `"browser"` value.
- Add `ManifestTarget` to `_assets.py` `__all__`. Do not add it to the `vertebra.build` facade.
- `worker_paths` raises `ValueError` when `prefix` does not start with `/` or contains `?`, `#`, or `\`.
- It appends `/` when missing and returns `tuple(sorted(f"{base}{entry.file}" for entry in self.entries.values() if entry.target == "worker"))`.
- `_stage_worker` passes `target="worker"`. `_bundle_service_worker` passes `target="service-worker"`.
- In `_BUN_DRIVER`, a `candidatesFor(spec)` helper returns the exact `spec + ext` candidates first. Then come TypeScript swaps: `.js` to `.ts`, `.tsx`; `.mjs` to `.mts`; `.jsx` to `.tsx`. The first candidate that is a configured worker key wins.

### 2.3 Caller -> Interface -> Collaborator Map

| Caller | Interface | Collaborator |
| --- | --- | --- |
| `export_static_spa` | `_stage_worker`, `_bundle_service_worker` | `ManifestEntry(target=...)` -> `manifest.json` |
| Application startup | `AssetManifest.from_file(path).worker_paths(prefix)` | `CrossOriginIsolationPolicy(worker_paths=...)` -> Rust `apply` |
| Bun browser build | `vertebra-worker-urls` plugin `candidatesFor` | Declared worker map from `export_static_spa` |

### 2.4 Edge-Case & Failure-Mode Matrix

| Case | Behavior |
| --- | --- |
| Hashed worker `src/calc.worker.ts`, served at `/lab/` | `worker_paths("/lab/")` returns `("/lab/calc.worker-<hash>.js",)`. |
| `worker_paths("/lab")` | Same result as `"/lab/"` |
| `worker_paths("lab/")`, `"/lab?x"`, `"/lab#a"`, `"\\lab"`, or `""` | `ValueError` |
| Service-worker entry | `target == "service-worker"`, excluded from `worker_paths` |
| Vite or Rolldown manifest with no `target` | Decodes with `target=None`, and `worker_paths` returns `()`. |
| `new URL("./calc.worker.js", ...)` with only `calc.worker.ts` configured | Rewritten. No unreferenced-worker warning. |
| Both `w.js` and `w.ts` configured as workers | `./w.js` maps to `w.js` (exact match first). |
| `new URL("./data.js", ...)` with no matching worker | Unchanged |
| Tauri export with worker `output = "workers/geo.js"` | `native-dist/workers/geo.js` exists, the manifest marks it `"worker"`, and the main bundle URL is `./workers/geo.js`. |

### 2.5 Acceptance Scenarios

1. A browser entry plus a hashed worker plus a service worker at `asset_base_url = "/lab/"`. `manifest.json` shows `"target": "worker"`, `"target": "service-worker"`, and `null` for browser chunks. `CrossOriginIsolationPolicy(mode="require-corp", frontend_prefix="/lab", worker_paths=manifest.worker_paths("/lab/"))` constructs without error.
2. `main.ts` uses `new URL("./calc.worker.js", import.meta.url)`. The bundle references the emitted hashed worker and logs no warning.
3. `export_tauri_spa` emits the worker bundle, records it in `manifest.json` with SRI and `target`, and keeps it out of `index.html`.

### 2.6 Alternatives Considered

- Auto-discovering workers from `new Worker(new URL(...))` was rejected. Bun 1.4.5 does not bundle the pattern natively, and a discovery pass would need a second full graph walk.
- Runtime auto-registration in `SPAPlugin` was rejected because it couples the server to build metadata. The explicit `worker_paths(prefix)` call keeps the policy visible in application code.
- A separate `workers.json` file was rejected because `manifest.json` already holds every emitted file with SRI.
- `omit_defaults=True` on `ManifestEntry` was rejected because it changes every existing key's encoding and could break manifest consumers.

### 2.7 Non-Goals / Out-of-Scope

- URL rewriting inside worker bundles (nested workers).
- Worker builds in the native Rust bundler (`--target assets`).
- Wiring or removing `[[tool.vertebra.entries]].hmr`.

### 2.8 Failure Modes / Invariants

- Worker bundles stay out of `index.html`, and precompression and ownership still cover them.
- `worker_paths` is a pure function of the manifest. It runs once at application startup, never per request.
- Decoding manifests from earlier builds keeps working.

## 3. Documentation & OKF Knowledge Plan

`[4/4 files documented]`, owned by `spa-build-config:ch03:t03`:

- [x] `docs/usage/frontend-and-ssr.md`: the `worker_paths` lookup example and `.js` specifier mapping.
- [x] `docs/changelog/index.md`: `ManifestEntry.target` and `AssetManifest.worker_paths` under Added, and the specifier fix under Fixed.
- [x] `CHANGELOG.md`: the same bullets with identical text.
- [x] `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`: a new `vertebra.build` table row for `AssetManifest` and `ManifestEntry` linking `build/_assets.py`, with a matching `sources` entry and footnote, plus the Static SPA export paragraph.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task |
| --- | --- |
| R8 | `spa-build-config:ch03:t01` (type and method), `spa-build-config:ch03:t02` (staging tags) |
| R9 | `spa-build-config:ch03:t02` |
| Docs | `spa-build-config:ch03:t03` |

## 5. Implementation Plan

- [x] [c3de1a844] spa-build-config:ch03:t01 — `ManifestEntry.target` and `AssetManifest.worker_paths` (tasks/t01-manifest-worker-target.md)
- [x] [9317786ec] spa-build-config:ch03:t02 — Tag staged bundles and map `.js` worker specifiers (tasks/t02-worker-url-and-target-tags.md)
- [x] [62616f14d] spa-build-config:ch03:t03 — Worker docs and knowledge (tasks/t03-docs-worker-entries.md)

**Chapter Recovery Checkpoint** (`< 60s`):

```bash
uv run --no-sync ruff check src/py/vertebra/build/_assets.py src/py/vertebra/build/spa.py src/py/tests/unit/build/test_assets.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py
uv run --no-sync ruff format --check src/py/vertebra/build/_assets.py src/py/vertebra/build/spa.py src/py/tests/unit/build/test_assets.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py
uv run --no-sync mypy src/py/vertebra/build/_assets.py src/py/vertebra/build/spa.py
uv run --no-sync pytest src/py/tests/unit/build/test_assets.py src/py/tests/unit/build/test_spa_export.py src/py/tests/unit/build/test_tauri_target_and_executor.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- State: completed. All 3 tasks are implemented and verified; the chapter awaits independent review.
- Remaining: none.

[^issue-313]: https://github.com/cofin/vertebra/issues/313
[^manifest-entry]: repo:src/py/vertebra/build/_assets.py::ManifestEntry
[^manifest]: repo:src/py/vertebra/build/_assets.py::AssetManifest
[^stage-worker]: repo:src/py/vertebra/build/spa.py::_stage_worker
[^bundle-sw]: repo:src/py/vertebra/build/spa.py::_bundle_service_worker
[^bun-driver]: repo:src/py/vertebra/build/spa.py::_BUN_DRIVER
[^entry-target]: repo:src/py/vertebra/build/_config.py::EntryTarget
[^isolation-py]: repo:src/py/vertebra/framework/_config.py::CrossOriginIsolationPolicy
[^isolation-rs]: repo:src/rs/vertebra-http/src/assets.rs::CrossOriginIsolationPolicy
