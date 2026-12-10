---
type: Task
id: "ch04-build-pipeline-and-webmcp:t04"
chapter_id: ch04-build-pipeline-and-webmcp
title: "Bundle dedicated ESM Web Workers with WASM, URL rewriting, and manifest SRI in spa.py"
description: "Bundle configured 'worker' entries in export_static_spa with ESM output, .wasm file loading, new Worker(new URL(..., import.meta.url)) rewriting, manifest SRI, precompression, and CrossOriginIsolationPolicy alignment."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch04-build-pipeline-and-webmcp:t03"
read_set:
  - "src/py/vertebra/build/spa.py:46-163"
  - "src/py/vertebra/build/spa.py:204-445"
  - "src/py/vertebra/framework/_config.py:39-66"
  - "src/py/tests/unit/build/test_spa_export.py:683-754"
files:
  - src/py/vertebra/build/spa.py
tests:
  - src/py/tests/unit/build/test_spa_export.py
estimated_loc: 210
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-build-spa
    resource: src/py/vertebra/build/spa.py
    title: "Static SPA export pipeline"
  - id: src-framework-config
    resource: src/py/vertebra/framework/_config.py
    title: "CrossOriginIsolationPolicy worker_paths contract"
  - id: src-test-spa
    resource: src/py/tests/unit/build/test_spa_export.py
    title: "Static SPA export unit test suite"
tags:
  - frontend
  - spa
  - worker
  - wasm
---

# Task t04: Bundle Dedicated ESM Web Workers with WASM, URL Rewriting, and Manifest SRI in `spa.py`

## Objective & Scope Boundary

Deliver issue `#313` in the static SPA exporter (`src/py/vertebra/build/spa.py` [^src-build-spa]). Bundle configured `target = "worker"` entries as dedicated ESM workers with `.wasm` loader support and rewrite `new Worker(new URL(..., import.meta.url))` references in browser bundles. Record hashes and SRI in `manifest.json`, include precompression and ownership metadata, and verify alignment with `CrossOriginIsolationPolicy.worker_paths` [^src-framework-config].

## Bounded Read Manifest

- `src/py/vertebra/build/spa.py:46-163`: Inspect `_BUN_DRIVER`, `_SW_BUN_DRIVER`, and `export_static_spa` staging flow.
- `src/py/vertebra/build/spa.py:204-445`: Inspect `_select_entries`, `_bundle`, `_bundle_service_worker`, `_copy_public`, and `_precompress`.
- `src/py/vertebra/framework/_config.py:39-66`: Inspect `CrossOriginIsolationPolicy` path normalization and `worker_paths` validation.
- `src/py/tests/unit/build/test_spa_export.py:683-754`: Inspect service-worker static export tests and assertions.

## Symbol & Signature Contracts

Update `src/py/vertebra/build/spa.py` [^src-build-spa]:

- Extend `_select_entries(...)` return value to `tuple[Path, list[tuple[BuildEntryConfig, Path]], list[tuple[BuildEntryConfig, Path]]]` returning `(source, sw_entries, worker_entries)`.
  - Validate every `target == "worker"` source via `config.resolve_frontend_path`, ensuring it is an existing JS/TS file within `project`, and pass all worker source paths to `_output_directory`.
- Add `_WORKER_BUN_DRIVER`:
  - Invokes `Bun.build` with `target: "browser"`, `format: "esm"`, `splitting: false`, `minify`, `env: "disable"`, `metafile: true`, `publicPath`, `naming: { entry: "[name].[ext]", chunk: "[name]-[hash].[ext]", asset: "[name]-[hash].[ext]" }`, `loader: { ".wasm": "file" }`, and the `@vertebra/client` alias plugin.
  - Emits JSON `{ entry: [...], paths: [...] }` relative to `outdir`.
- Add frozen internal `_CompiledWorker(msgspec.Struct, frozen=True, gc=False)` holding `cfg: BuildEntryConfig`, `rel_path: str`, `worker_stage: Path`, `entry_file: str`, and `asset_files: tuple[str, ...]`.
- Add Phase 1 helper `_compile_worker(bun, frontend_root, worker_cfg, worker_source, scratch, asset_base, sdk, *, minify, index) -> _CompiledWorker`:
  - Determine `use_hash = worker_cfg.hash if worker_cfg.hash is not None else (worker_cfg.output is None)`.
  - Compute `base_rel = PurePosixPath(_relative_artifact(worker_cfg.resolved_output))` and `depth = len(base_rel.parent.parts)`.
  - Set `worker_public_path = ("../" * depth) if asset_base == "./" and depth > 0 else asset_base` so nested workers resolve root-level `.wasm` assets under relative `./` deployments.
  - Run `_WORKER_BUN_DRIVER` with `cwd=frontend_root` into `worker_stage = scratch / f"worker-{index}"`, without writing anything to `stage` yet.
  - Validate that Bun emits one entry file (`entry_file`) in `worker_stage`, and collect sorted relative non-entry asset paths (`asset_files`, such as `.wasm`).
  - When `use_hash` is `True`, compute the 8-char SHA-256 hex digest of `(worker_stage / entry_file).read_bytes()` and format `<parent>/<stem>-<8-hex><ext>` (matching `is_fingerprinted_asset`); otherwise use `base_rel.as_posix()`.
  - Reject collisions against `_RESERVED` or `_HMR_FILE` immediately, then return `_CompiledWorker`.
- Update `export_static_spa`, `_BUN_DRIVER`, and `_bundle(...)`:
  - Before `_bundle(...)`, compile all `worker_entries` via `_compile_worker(...)` into `scratch / f"worker-{index}"`, reject duplicate `rel_path` across workers, and build `worker_urls: dict[str, str]` mapping each `str(worker_source.resolve())` to `f"{asset_base}{compiled.rel_path}"`.
  - Pass `workers: worker_urls` into `_BUN_DRIVER`. When `workers` is non-empty, add an `onLoad` plugin that rewrites `new URL("<spec>", import.meta.url)` (matching relative paths with exact or `.ts`/`.tsx`/`.mts`/`.js`/`.jsx`/`.mjs` extensions) to `new URL("<mapped_url>", import.meta.url)`.
  - Run `_bundle(...)` into `stage` so all browser entries, chunks, CSS, and browser `.wasm` assets are emitted first.
- Add Phase 2 helper `_stage_worker(compiled: _CompiledWorker, stage: Path) -> tuple[str, ManifestEntry]` (invoked after `_bundle(...)`, matching `_bundle_service_worker`):
  - Reject collisions with `_RESERVED`, `_HMR_FILE`, or any existing `stage / compiled.rel_path` (catching browser entries, chunks, CSS, or earlier worker outputs).
  - Copy `compiled.worker_stage / compiled.entry_file` into `destination = stage / compiled.rel_path`.
  - Copy each `asset_rel` in `compiled.asset_files` from `compiled.worker_stage` into `stage`: reject `_RESERVED`/`_HMR_FILE`, deduplicate identical existing bytes, and raise `ValueError` on byte mismatch.
  - Return `(compiled.rel_path, ManifestEntry(file=compiled.rel_path, src=compiled.cfg.src, is_entry=False, assets=compiled.asset_files, integrity=_integrity(destination)))`.
- Merge staged worker `ManifestEntry` items into `manifest.entries` (`is_entry=False`), keeping `index.html` free of worker script tags while keeping worker outputs and `.wasm` assets inside `stage` for `_precompress(stage)` and `_output_ownership(stage)`.

## Edge Cases & Error Semantics

- Workers never receive HMR client code, even when `development=True`.
- `output = "worker.js"` with omitted `hash` emits unhashed `worker.js` so `CrossOriginIsolationPolicy(mode="require-corp", frontend_prefix="/lab", worker_paths=("/lab/worker.js",))` matches exact path equality.
- Omitted `output` with omitted `hash` emits content-hashed `<stem>-<8-hex>.js` matching `is_fingerprinted_asset` for immutable caching.
- Explicit `hash = true` with `output = "workers/calc.js"` emits `workers/calc-<8-hex>.js`; explicit `hash = false` with omitted `output` emits `<stem>.js`.
- Worker `.wasm` imports emit hashed `.wasm` files in `stage`, list them in `manifest.json[worker_key]["assets"]`, and precompress them alongside the worker JS in production builds.
- Public files colliding with a worker output raise `ValueError` via `_copy_public`.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/build/test_spa_export.py` [^src-test-spa]:

- Add a test bundling a browser entry importing `new Worker(new URL("./calc.worker.ts", import.meta.url), { type: "module" })` alongside a `target = "worker"` entry importing a `.wasm` file and `@vertebra/client`:
  - Verify hashed default worker output (`calc.worker-<8-hex>.js`), rewritten `new URL(...)` in `main-*.js`, emitted `.wasm` asset, absence from `index.html`, SRI `integrity` and `assets` in `manifest.json`, `.zst`/`.br`/`.gz` siblings in production, and entries in `.vertebra/spa/manifest.json`.
- Add a test with `asset_base_url = "/lab/"`, `target = "worker"`, `output = "worker.js"` paired with `CrossOriginIsolationPolicy(mode="require-corp", frontend_prefix="/lab", worker_paths=("/lab/worker.js",))`, verifying unhashed `worker.js` output, rewritten `/lab/worker.js` URL, and no HMR code in dev mode.
- Add negative tests verifying worker collision with an emitted browser artifact, a mismatched `.wasm` asset, `public/worker.js`, or reserved files (`index.html`) raises `ValueError`, while identical `.wasm` bytes deduplicate.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/build/test_spa_export.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py
uv run --no-sync mypy src/py/vertebra/build/spa.py src/py/tests/unit/build/test_spa_export.py
uv run --no-sync pyright src/py/vertebra/build/spa.py
```

## Acceptance Criteria

- [ ] Dedicated `"worker"` entries bundle as ESM modules with `.wasm` loading and `new Worker(new URL(..., import.meta.url))` rewriting.
- [ ] Worker outputs stay absent from `index.html`, record SRI and `.wasm` assets in `manifest.json`, precompress in production, and appear in `.vertebra/spa/manifest.json`.
- [ ] Explicit `output = "worker.js"` emits unhashed `worker.js` aligned with `CrossOriginIsolationPolicy.worker_paths`, while `hash = true` or omitted `output` emits fingerprinted filenames.
- [ ] All `test_spa_export.py` tests plus Ruff, Mypy, and Pyright pass cleanly.

## Notes & Discoveries

Bun does not bundle `new Worker(new URL("./worker.ts", import.meta.url))` automatically, and `Bun.build` silently overwrites pre-existing files in `outdir`. Compiling workers into `scratch / f"worker-{index}"` before `_bundle(...)` and staging them into `stage` after `_bundle(...)` keeps worker URLs accurate and rejects collisions against every browser artifact.

[^src-build-spa]: `src/py/vertebra/build/spa.py` — Static SPA export pipeline.
[^src-framework-config]: `src/py/vertebra/framework/_config.py` — CrossOriginIsolationPolicy worker_paths contract.
[^src-test-spa]: `src/py/tests/unit/build/test_spa_export.py` — Static SPA export unit test suite.
