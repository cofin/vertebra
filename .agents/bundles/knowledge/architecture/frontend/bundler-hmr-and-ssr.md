---
type: Guide
title: "Oxc Bundler, HMR Watcher & QuickJS SSR Pool"
description: "How the vertebra-bundler PyO3 extension transforms TypeScript, watches files, and renders SSR in pooled QuickJS slots, and how BuildOrchestrator drives it."
status: stable
tags:
  - architecture
  - frontend
  - bundler
  - hmr
  - ssr
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 6be10342
  - by: agent:flow-executor
    at: "2026-11-29T22:00:00Z"
    commit: d45b88de
  - by: agent:flow-executor
    at: "2026-11-29T03:36:55Z"
    commit: dd43135e
  - by: agent:codex
    at: '2026-11-29T02:53:38.051053+00:00'
    commit: 4a66a64f
  - by: agent:flow-executor
    at: "2026-11-17T08:02:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: dev-cli
    resource: repo:src/py/vertebra/cli/dev.py::hmr_base_url
    title: Dev listener selection
  - id: dev-loop
    resource: repo:src/py/vertebra/build/_orchestrator.py::BuildOrchestrator
    title: Watcher and notification loop
  - id: map-client
    resource: repo:src/py/vertebra/build/import_map.py::ImportMapGenerator
    title: Explicit import targets
  - id: src-vertebra-bundler-src-lib-rs
    resource: repo:src/rs/vertebra-bundler/src/lib.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/lib.rs)"
  - id: src-vertebra-bundler-src-bundler-rs
    resource: repo:src/rs/vertebra-bundler/src/bundler.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/bundler.rs)"
  - id: src-vertebra-bundler-src-config-rs
    resource: repo:src/rs/vertebra-bundler/src/config.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/config.rs)"
  - id: src-vertebra-bundler-src-css-rs
    resource: repo:src/rs/vertebra-bundler/src/css.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/css.rs)"
  - id: src-vertebra-bundler-src-hmr-rs
    resource: repo:src/rs/vertebra-bundler/src/hmr.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/hmr.rs)"
  - id: src-vertebra-bundler-src-linker-rs
    resource: repo:src/rs/vertebra-bundler/src/linker/mod.rs
    title: "Single-pass Oxc linker with oxc_ast_visit and incremental line offsets"
  - id: src-vertebra-bundler-src-ssr-rs
    resource: repo:src/rs/vertebra-bundler/src/ssr.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/ssr.rs)"
  - id: src-vertebra-bundler-src-declarations-rs
    resource: repo:src/rs/vertebra-bundler/src/declarations.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/declarations.rs)"
  - id: src-vertebra-bundler-src-errors-rs
    resource: repo:src/rs/vertebra-bundler/src/errors.rs
    title: "Rust implementation module (src/rs/vertebra-bundler/src/errors.rs)"
  - id: src-bundler-pyi
    resource: repo:src/py/vertebra/build/_native.pyi
    title: "Python implementation module (src/py/vertebra/build/_native.pyi)"
  - id: src-build-orchestrator-py
    resource: repo:src/py/vertebra/build/_orchestrator.py
    title: "Python implementation module (src/py/vertebra/build/_orchestrator.py)"
  - id: src-build-config-py
    resource: repo:src/py/vertebra/build/config.py
    title: "Python implementation module (src/py/vertebra/build/config.py)"
  - id: src-build-vite-py
    resource: repo:src/py/vertebra/build/_orchestrator.py::DevServerProcess
    title: "Vite dev server fallback and one-shot build (src/py/vertebra/build/_orchestrator.py)"
  - id: src-build-import-map-py
    resource: repo:src/py/vertebra/build/import_map.py
    title: "Python implementation module (src/py/vertebra/build/import_map.py)"
  - id: src-framework-ssr-init-py
    resource: repo:src/py/vertebra/framework/frontend/ssr/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/frontend/ssr/__init__.py)"
  - id: src-framework-vite-py
    resource: repo:src/py/vertebra/framework/frontend/vite.py
    title: "Framework-neutral Vite asset manifest, HMR tags, and @vertebra/client alias helpers"
  - id: src-litestar-vite-plugin-py
    resource: repo:src/py/vertebra/extensions/litestar/vite.py
    title: "Litestar BundlerVitePlugin integration exposing client_aliases"
  - id: src-ts-vite-index-ts
    resource: repo:src/ts/vertebra-client/src/vite/index.ts
    title: "Vite plugin fetching /__vertebra/manifest.json and polling /__vertebra/types/version"
---

# Oxc Bundler, HMR Watcher & QuickJS SSR Pool

<!-- truth: start -->
- `vertebra.build._native` (`#[pymodule(gil_used = false)]`) detaches the GIL (`py.detach`) across `Bundler.build`, `SSRPool.render`, and `TypeDeclarationGenerator`.
- `Bundler.build` performs Oxc TypeScript/JSX transforms and single-pass linking via `oxc_ast_visit` with incremental line offsets and cached config; `BuildOrchestrator` coordinates codegen, `ImportMapGenerator.sync_wheel_client`, and native `_bundler` builds loaded via `ensure_module("vertebra.build._native")`, falling back to Vite on `ImportError` [^src-vertebra-bundler-src-linker-rs].
- `vitePlugin` (`@vertebra/client/vite`) materializes runtime `routes` (`{ method, path }`) and `websocketRoutes` (`{ method: "WS", path }`) from `/__vertebra/manifest.json`, while `get_vertebra_client_vite_aliases()` and `BundlerVitePlugin.client_aliases` (`include_client_alias=True`) resolve every `@vertebra/client*` subpath.
- `SSRPool` pools QuickJS contexts with generation-tagged reloads and an `RwLock`-guarded render cache with exact key equality, returning `PoolExhausted` immediately when all slots are busy.
- `vtb dev` passes the HTTP listener’s `hmr_base_url` to `BuildOrchestrator`. After generation, `HmrNotifier` signals that listener and the connected browser receives the update [^dev-cli][^dev-loop].
<!-- truth: end -->

[`vertebra-bundler`](../../../../../src/rs/vertebra-bundler/src/lib.rs)[^src-vertebra-bundler-src-lib-rs] builds the `_bundler` PyO3 module (`crate-type = ["cdylib", "rlib"]`, `#[pymodule(gil_used = false)]`, module constant `GIL_USED = False`), re-exported publicly through the lazy [`vertebra.build`](../../../../../src/py/vertebra/build/_bundler.py) facade (`Bundler`, `BundleConfig`, `BundleDevConfig`, `BundleResult`, `BundleOutput`, `SourceWatcher`, `TypeDeclarationGenerator`, `minify_css`). The module also exports `precompress_assets`. [`vertebra/build/_native.pyi`](../../../../../src/py/vertebra/build/_native.pyi)[^src-bundler-pyi] declares the matching stub types alongside `SSRPool`, `SSRResult`, and `GIL_USED`. When `vertebra.build._native` is unavailable, `BuildOrchestrator._run_bundler` catches `ImportError` (`MissingDependencyError` from `ensure_module`) and delegates to Vite.

## Single-pass Oxc transform & linking (`bundler.rs`, `linker/mod.rs`, `config.rs`)

`Bundler(config=None, *, dev_config=None)` (or `Bundler.from_config(config, *, dev_config=None)`) caches normalized build configurations at construction time, exposes `.config`/`.dev_config` getters and context-manager teardown (`__enter__`/`__exit__` calling `stop_dev()`), and runs `build(config=None)` with the GIL released (`py.detach`):

1. Parse with `oxc_parser` in a single pass, collect imports/exports through `oxc_ast_visit` (`resolver/scanner.rs`), and track source positions with incremental line offsets in [`linker/mod.rs`](../../../../../src/rs/vertebra-bundler/src/linker/mod.rs)[^src-vertebra-bundler-src-linker-rs].
2. Build scoping with `oxc_semantic::SemanticBuilder`, strip TypeScript/JSX with `oxc_transformer`, and emit with `oxc_codegen` (`CodegenOptions { minify, .. }`).
3. Write `<outdir>/<entry_stem>.js` and return `BundleResult { outputs: [BundleOutput], duration_ms, warnings }`.

There is no source map output, content hashing, asset manifest, or `oxc_minifier`. `BundleConfig` defaults: `outdir="dist"`, `minify=True`, `sourcemap=False`, `target="es2022"`; `build_internal` reads `entry`, `outdir`, and `minify`.

Other `Bundler` methods: `transform_file(path, source)` (GIL released), `check_file(path, source)` (parse errors), `start_dev(config=None)` / `stop_dev()`, `poll_events(timeout_ms=None)`, `notify_type_change(version=None)`, `notify_reload()`, `hmr_url()` (`ws://localhost:{port}/hmr`), and `is_dev_mode()`. `BundleDevConfig` defaults: `watch_dirs=["src"]`, `hmr_port=5173`, `extensions=["ts","tsx","js","jsx"]`, `debounce_ms=100`. Errors map to `BundlerError` (`Io`, `Parse`, `Transform`, `Watcher`, `Ssr`, `PoolExhausted`) and surface in Python as `RuntimeError`.

## File watcher (`hmr.rs`)

`SourceWatcher` wraps a `rolldown-notify-debouncer-mini` debouncer over `RecommendedWatcher`. It filters events by extension and sends `HmrEvent::Update { path, timestamp }` on a tokio broadcast channel of capacity 100. `HmrEvent` serializes with `#[serde(tag = "type", rename_all = "lowercase")]` as `update`, `types`, `reload`, or `connected`.

The Python class (`SourceWatcherHandle`, exported as `SourceWatcher`) takes `(watch_dirs, extensions=None, debounce_ms=100)` and exposes `start()`, `stop()`, `poll_events(timeout_ms=None)` (drain of updated paths with optional blocking timeout in milliseconds), `notify_type_change(version)`, and `notify_reload()`. `HmrEvent` values stay in-process; the browser HMR socket is served by `vertebra-http` (see [Bundler & Client SDK](../../domains/frontend/bundler-and-client-sdk.md)).

## SSR pool (`ssr.rs`)

`SSRPool(bundle_path, pool_size=4, timeout_ms=1000)` builds `pool_size.max(1)` slots. Each slot is a `Mutex<Option<SlotEngine>>` holding its own `rquickjs::Runtime` + `Context::full`, a `console.log` shim, and the evaluated bundle.

- **Slot leasing**: `available: ArrayQueue<usize>` holds free slot indices. `render` pops one and returns `BundlerError::PoolExhausted` immediately when none is free; it does not wait.
- **Render contract**: the bundle must set `globalThis.__ssr_render(component, props)` returning `{ head: string[], body: string }`. The component name is a call argument; props are parsed in-engine with `JSON.parse(page_json)`.
- **Cache**: always on, guarded by `std::sync::RwLock` for concurrent read hits across free-threaded callers. Entries compare full `(component, page_json)` key equality alongside the pool `generation` and fixed 60 s TTL (`cache_len` exposes the entry count).
- **Reload**: `invalidate()` re-reads the bundle with the GIL detached, increments `generation`, and clears the cache; stale slots rebuild on next checkout. `shutdown()` clears slots and cache.

`SSRPool.render(component, page_json)` releases the GIL and returns `SSRResult(head, body)`. [`SyncEmbeddedSSRClient` and `AsyncEmbeddedSSRClient`](../../../../../src/py/vertebra/framework/frontend/ssr/__init__.py)[^src-framework-ssr-init-py] wrap `SSRPool` directly, while `SSRFrame.encode` and `SSRFrame.decode` handle 4-byte big-endian length-prefixed JSON framing for sidecar IPC.

## Declarations and CSS minification (`declarations.rs`, `css.rs`)

- `TypeDeclarationGenerator(strip_internal=True).emit_dts(filename, source_text)` emits `.d.ts` text from an Oxc parse (`declarations.rs`[^src-vertebra-bundler-src-declarations-rs]).
- `minify_css(css_source)` strips comments and collapses whitespace outside quoted strings (`css.rs`[^src-vertebra-bundler-src-css-rs]).

## Static asset precompression (`precompress.rs`)

`precompress_assets(root, paths, *, min_size=1024, threads=None)` writes zstd (level 19), brotli (quality 11, window 22), and gzip (level 9, zero mtime, no file name) siblings for the listed relative paths with the GIL released, on scoped worker threads, largest file first. It returns the sorted relative paths it wrote. Each sibling is the source file name with `.zst`, `.br`, or `.gz` appended, the name `resolve_precompressed_sidecar` in `vertebra-http/src/assets/mod.rs` builds for `Accept-Encoding`. Files that are not regular, smaller than `min_size`, or outside the compressible extensions (`js`, `mjs`, `cjs`, `css`, `html`, `htm`, `json`, `map`, `svg`, `txt`, `xml`, `wasm`, `webmanifest`, `ttf`, `otf`, `eot`) are skipped; an existing sibling is never overwritten, and an output that is not smaller than its source is not written. Unsafe paths fail before any write.

[`export_static_spa`](../../../../../src/py/vertebra/build/spa.py) calls it after copying `public/` and before writing the ownership manifest, for every staged file except `manifest.json`, when `BuildConfig.precompress` (`precompress` under `[tool.vertebra]`, default `true`) is set and the export is not a development export. The siblings are listed in the ownership manifest like any other output.

## Build orchestration (`build/_orchestrator.py`, `build/import_map.py`)

[`BuildOrchestrator(project_dir, config=None, *, app_path=None, hmr_base_url=None)`](../../../../../src/py/vertebra/build/_orchestrator.py)[^src-build-orchestrator-py] loads [`BuildConfig`](../../../../../src/py/vertebra/build/config.py)[^src-build-config-py] from `[tool.vertebra]` (or `[tool.vtb]`) in `pyproject.toml`: `entry`, `outdir="dist"`, `bundler="native"`, `dev-port`, `codegen=False`, `codegen-output=".vertebra/generated"`, `codegen-targets=("zod",)` (accepting `zod`, `valibot`, `openapi`, `protobuf`, or `[]`), `app`, `precompress=True`, and `js.{dependencies,dev-dependencies}`.

| Method | Callers | Stages |
| --- | --- | --- |
| `build()` | `vtb build` (`--target frontend\|all`) | Returns `False` without `entry`; otherwise codegen (if `codegen`), import map + wheel SDK sync, bundler. |
| `dev()` | `vtb dev` | Watches frontend changes and starts `CodegenWatcher` when code generation is enabled. Python changes regenerate artifacts in a fresh interpreter [^dev-loop]. |
| `codegen_only(output_dir=None, targets=None)` | `vtb js generate-types` | Codegen only, optionally overriding configured `codegen_targets` with `targets`. |

1. **Codegen**: `import_app(app)`, `RouteCollector().collect(app)`, then delegate artifact emission to `CodegenPlugin(CodegenConfig.from_targets(resolved_targets, output_dir=out)).emit_all(routes, output_dir=out)` (writing `types.d.ts`, `routes.ts`, `manifest.json`, and each enabled schema target among `schemas.zod.ts`, `schemas.valibot.ts`, `openapi.json`, and `service.proto`) plus `litestar-vite.json` / `asyncapi.json` when an app plugin or state value exposes `export_vite_metadata` / `export_asyncapi_schema`. Skipped with a warning when `app` is unset. See [Codegen & Inertia](codegen-and-inertia.md).
2. `ImportMapGenerator` maps each subpath to its entry file. `@vertebra/client/react` resolves to `/__vertebra/client/react/index.js`, so relative imports such as `../chunk-*.js` resolve beside the other shared chunks at `/__vertebra/client/` [^map-client].
3. **Bundler**: `BuildOrchestrator._run_native` resolves the extension via `ensure_module("vertebra.build._native", package="vertebra-core[bundler]", extra="bundler")` (`ImportError` triggers `_run_vite`). Production passes `BundleConfig(entry, outdir, minify=True, sourcemap=True)`; dev uses `BundleDevConfig(entry, watch_dirs=[<project>/src], hmr_port=<port>)` and `start_dev`. Isolated frontend dev (`frontend_prefix` set) copies the SDK client once per session into `.vertebra/dev-sdk/client` and runs `export_static_spa(..., development=True, sdk_client=...)` on each change, which bundles without minification, skips precompression, and reuses that copy. When `bundler != "native"` or `_bundler` is unavailable, it falls back to Vite: [`DevServerProcess`](../../../../../src/py/vertebra/build/_orchestrator.py)[^src-build-vite-py] (`vite --port` or `npx vite --port`, sets `VERTEBRA_VITE_PROXY`) in dev, `run_vite_build` (`vite build`) in production.

## Vite Virtual Module & Full `@vertebra/client/*` Aliases

- **Virtual route manifest (`vite/index.ts`)**: [`vitePlugin`](../../../../../src/ts/vertebra-client/src/vite/index.ts)[^src-ts-vite-index-ts] resolves `virtual:vertebra-types` (configurable via `virtualModuleName`), fetches `${serverUrl}/__vertebra/manifest.json` during `load`, normalizes `manifest.routes` entries to `{ method, path }` (defaulting `method` to `"GET"` and mapping `entry.route` to `path`) and `manifest.websocketRoutes` entries to `{ method: "WS", path }`, and emits frozen runtime JS exports (`export const routes = Object.freeze(...); export const websocketRoutes = Object.freeze(...);`, or `EMPTY_MANIFEST_MODULE` on fetch failure). In `configureServer` with `hmr=true`, it polls `/__vertebra/types/version` every second (and immediately in `handleHotUpdate` on `.py` changes) to invalidate the virtual module and send custom HMR event `"vertebra:types-update"`.
- **Vite `@vertebra/client/*` aliases (`framework/frontend/vite.py`, `extensions/litestar/vite.py`)**: [`get_vertebra_client_vite_aliases()`](../../../../../src/py/vertebra/framework/frontend/vite.py)[^src-framework-vite-py] maps `@vertebra/client` and every `@vertebra/client/<subpath>` entry from `load_client_subpaths()` to its compiled `dist/` file (or `src/` entry in source checkouts without `dist/`). [`create_vite_plugin(..., include_client_alias=True)`](../../../../../src/py/vertebra/extensions/litestar/vite.py)[^src-litestar-vite-plugin-py] instantiates the slotted `BundlerVitePlugin(VitePlugin)` subclass (`__slots__ = ("client_aliases",)`), attaching those full alias mappings to `plugin.client_aliases` when `include_client_alias` is `True` (or `{}` when `False`).

Provenance sources: [^src-vertebra-bundler-src-bundler-rs], [^src-vertebra-bundler-src-config-rs], [^src-vertebra-bundler-src-hmr-rs], [^src-vertebra-bundler-src-ssr-rs], [^src-vertebra-bundler-src-errors-rs].

## Scoped frontend delivery

`CrossOriginIsolationPolicy` scopes HTML and worker headers, private assets and shared prefixes. The Vite development proxy accepts a configured loopback upstream and applies the same policy after registered API routes. Native development and release deliver hashed WASM and match compressed variants to their original MIME. [Frontend guide](../../../../../docs/usage/frontend-and-ssr.md)

[^src-vertebra-bundler-src-lib-rs]: `src/rs/vertebra-bundler/src/lib.rs` — Rust implementation module (src/rs/vertebra-bundler/src/lib.rs).
[^src-vertebra-bundler-src-bundler-rs]: `src/rs/vertebra-bundler/src/bundler.rs` — Rust implementation module (src/rs/vertebra-bundler/src/bundler.rs).
[^src-vertebra-bundler-src-config-rs]: `src/rs/vertebra-bundler/src/config.rs` — Rust implementation module (src/rs/vertebra-bundler/src/config.rs).
[^src-vertebra-bundler-src-css-rs]: `src/rs/vertebra-bundler/src/css.rs` — Rust implementation module (src/rs/vertebra-bundler/src/css.rs).
[^src-vertebra-bundler-src-hmr-rs]: `src/rs/vertebra-bundler/src/hmr.rs` — Rust implementation module (src/rs/vertebra-bundler/src/hmr.rs).
[^src-vertebra-bundler-src-linker-rs]: `src/rs/vertebra-bundler/src/linker/mod.rs` — Single-pass Oxc linker with `oxc_ast_visit` and incremental line offsets.
[^src-vertebra-bundler-src-ssr-rs]: `src/rs/vertebra-bundler/src/ssr.rs` — Rust implementation module (src/rs/vertebra-bundler/src/ssr.rs).
[^src-vertebra-bundler-src-declarations-rs]: `src/rs/vertebra-bundler/src/declarations.rs` — Rust implementation module (src/rs/vertebra-bundler/src/declarations.rs).
[^src-vertebra-bundler-src-errors-rs]: `src/rs/vertebra-bundler/src/errors.rs` — Rust implementation module (src/rs/vertebra-bundler/src/errors.rs).
[^src-bundler-pyi]: `src/py/vertebra/build/_native.pyi` — Python implementation module (src/py/vertebra/build/_native.pyi).
[^src-build-orchestrator-py]: `src/py/vertebra/build/_orchestrator.py` — Python implementation module (src/py/vertebra/build/_orchestrator.py).
[^src-build-config-py]: `src/py/vertebra/build/config.py` — Python implementation module (src/py/vertebra/build/config.py).
[^src-build-vite-py]: `src/py/vertebra/build/_orchestrator.py::DevServerProcess` — Vite dev server fallback and `run_vite_build`.
[^src-build-import-map-py]: `src/py/vertebra/build/import_map.py` — Python implementation module (src/py/vertebra/build/import_map.py).
[^src-framework-ssr-init-py]: `src/py/vertebra/framework/frontend/ssr/__init__.py` — Python implementation module (src/py/vertebra/framework/frontend/ssr/__init__.py).
[^src-framework-vite-py]: `src/py/vertebra/framework/frontend/vite.py` — Framework-neutral Vite asset manifest, HMR tags, and `@vertebra/client` alias helpers.
[^src-litestar-vite-plugin-py]: `src/py/vertebra/extensions/litestar/vite.py` — Litestar `BundlerVitePlugin` integration exposing `client_aliases`.
[^src-ts-vite-index-ts]: `src/ts/vertebra-client/src/vite/index.ts` — Vite plugin fetching `/__vertebra/manifest.json` and polling `/__vertebra/types/version`.
[^dev-cli]: `src/py/vertebra/cli/dev.py::hmr_base_url` — Dev listener selection.
[^dev-loop]: `src/py/vertebra/build/_orchestrator.py::BuildOrchestrator` — Watcher and notification loop.
[^map-client]: `src/py/vertebra/build/import_map.py::ImportMapGenerator` — Explicit import targets.
