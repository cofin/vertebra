---
type: Task
id: "ch01:t02"
chapter_id: ch01-bundler-and-wasi
title: "Issue #397 (part 2): Extend BundleConfig, link multi-file graphs, merge source maps, and emit manifest"
description: "Add oxc_sourcemap to Cargo.toml, extend BundleConfig with project_root/aliases/external/manifest, build the ESM/CJS module-closure linker and ConcatSourceMapBuilder merger in linker.rs, and wire multi-file bundling and manifest.json output in bundler.rs."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t01"
read_set:
  - "src/rs/vertebra-bundler/Cargo.toml:20-35"
  - "src/rs/vertebra-bundler/src/lib.rs:1-32"
  - "src/rs/vertebra-bundler/src/config.rs:106-177"
  - "src/rs/vertebra-bundler/src/config.rs:322-347"
  - "src/rs/vertebra-bundler/src/bundler.rs:210-436"
  - "src/rs/vertebra-bundler/src/bundler.rs:475-550"
  - "src/rs/vertebra-bundler/src/bundler.rs:610-635"
  - "src/rs/vertebra-bundler/src/bundler.rs:765-875"
files:
  - src/rs/vertebra-bundler/Cargo.toml
  - src/rs/vertebra-bundler/src/config.rs
  - src/rs/vertebra-bundler/src/lib.rs
  - src/rs/vertebra-bundler/src/linker.rs
  - src/rs/vertebra-bundler/src/bundler.rs
tests:
  - src/rs/vertebra-bundler/src/config.rs
  - src/rs/vertebra-bundler/src/linker.rs
  - src/rs/vertebra-bundler/src/bundler.rs
estimated_loc: 285
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b606452c4
sources:
  - id: bundler-rs
    resource: "repo:src/rs/vertebra-bundler/src/bundler.rs::Bundler::build_internal"
    title: "Native bundler build loop and output emission"
  - id: bundler-config
    resource: "repo:src/rs/vertebra-bundler/src/config.rs::BundleConfig"
    title: "Native bundler configuration struct"
  - id: bundler-cargo
    resource: "repo:src/rs/vertebra-bundler/Cargo.toml"
    title: "vertebra-bundler Oxc dependencies"
  - id: bundler-lib
    resource: "repo:src/rs/vertebra-bundler/src/lib.rs::_bundler"
    title: "Module exports for vertebra-bundler"
  - id: asset-manifest
    resource: "repo:src/py/vertebra/framework/frontend/assets.py::ManifestEntry"
    title: "AssetManifest JSON entry format"
tags:
  - bundler
  - sourcemap
  - rust
completed_at: 2026-12-17T15:13:02Z
blocked_reason: null
---

## Objective & Scope Boundary

Add `oxc_sourcemap = "9.0"` to `src/rs/vertebra-bundler/Cargo.toml`, add optional resolution and manifest fields to `BundleConfig` in `src/rs/vertebra-bundler/src/config.rs`, and declare `pub(crate) mod linker;` in `src/rs/vertebra-bundler/src/lib.rs`. Implement module transformation, ESM/CJS scope isolation, and source-map concatenation in `src/rs/vertebra-bundler/src/linker.rs`. Update `Bundler::build_internal` and all existing `BundleConfig` test constructions in `src/rs/vertebra-bundler/src/bundler.rs` to bundle full `ModuleGraph` entries, emit combined `.js.map` files, and write `AssetManifest`-compatible `manifest.json` when `config.manifest` is `true`.

## Bounded Read Manifest

- `src/rs/vertebra-bundler/Cargo.toml:20-35` — `oxc_*` dependency declarations (`oxc_sourcemap` v9.0.0 is already in `Cargo.lock`).
- `src/rs/vertebra-bundler/src/lib.rs:1-32` — crate module declarations (`pub(crate) mod linker;` goes here alongside `pub mod resolver;`).
- `src/rs/vertebra-bundler/src/config.rs:106-177` — `BundleConfig` struct, `#[new]` signature, and `Default` impl.
- `src/rs/vertebra-bundler/src/config.rs:322-347` — existing `BundleConfig` default unit tests.
- `src/rs/vertebra-bundler/src/bundler.rs:210-436` — `PlannedOutput`, `compute_output_rel_path`, `Bundler::build_internal`, and `transform_internal`.
- `src/rs/vertebra-bundler/src/bundler.rs:475-550`, `610-635`, `765-875` — existing struct literal at line 482 and seven 6-argument `BundleConfig::new(...)` calls at lines 535, 617, 769, 788, 806, 831, and 856.

## Symbol & Signature Contracts

- **`src/rs/vertebra-bundler/Cargo.toml`**:
  - Add `oxc_sourcemap = "9.0"` under `[dependencies]`.
- **`src/rs/vertebra-bundler/src/config.rs::BundleConfig`**:
  - Add fields:
    - `#[pyo3(get, set)] pub project_root: Option<String>` (default `None`)
    - `#[pyo3(get, set)] pub aliases: BTreeMap<String, String>` (default empty)
    - `#[pyo3(get, set)] pub external: Vec<String>` (default empty)
    - `#[pyo3(get, set)] pub manifest: bool` (default `false`)
  - Extend `#[pyo3(signature = (entry="".to_string(), outdir="dist".to_string(), minify=true, sourcemap=false, target="es2022".to_string(), entries=vec![], project_root=None, aliases=None, external=vec![], manifest=false))]` on `BundleConfig::new` (`aliases.unwrap_or_default()`), and update `Default for BundleConfig`.
- **`src/rs/vertebra-bundler/src/lib.rs`**:
  - Declare `pub(crate) mod linker;` so `src/rs/vertebra-bundler/src/linker.rs` resolves natively under Rust 2024 edition and is imported as `crate::linker` from `bundler.rs`.
- **`src/rs/vertebra-bundler/src/linker.rs`**:
  - `pub(crate) struct LinkedBundle { pub code: String, pub sourcemap: Option<String>, pub bundled_paths: Vec<PathBuf> }`
  - `pub(crate) fn link_module_graph(graph: &ModuleGraph, minify: bool, target: &str, sourcemap: bool, root_dir: &Path) -> Result<LinkedBundle>`
  - Lowers each `ModuleNode` (`Esm`, `Cjs`, `Json`):
    - `Json`: wraps parsed/validated JSON literal into `module.exports = <json>;`.
    - `Esm` / `Cjs`: parse with `oxc_parser`, run `SemanticBuilder` + `Transformer` (stripping TS/JSX), and collect `SourceMap` when `sourcemap == true` with `source_map_path` set to the POSIX path relative to `root_dir`. Lower ESM `import` / `export` statements (default, named, `* as ns`, `export ... from`, `export * from`) and `require(...)` calls to `__vtb_require(dep_id)` against a per-bundle `__vtb_modules` registry (`var __vtb_modules = {}; var __vtb_cache = {}; function __vtb_require(id) { ... }`).
    - Any `external` edges (`edge.target == None`) emit top-level `import` statements (or pass-through `import * as __ext_N from "<specifier>";`) before the runtime block so external specifiers remain valid ESM imports.
    - When the entry module has ESM exports, emit `export const <name> = __vtb_entry.<name>;` / `export default __vtb_entry.default;` (or `export { ... }` after binding locals) so importing the bundle preserves entry exports while running directly without unresolved internal imports.
    - Terminate the runtime header and every emitted module wrapper with a `\n` newline separator (even when `minify == true`) so each module body begins at column 0 of its own exact `u32` line offset when merging per-module `oxc_sourcemap::SourceMap` instances via `oxc_sourcemap::ConcatSourceMapBuilder::from_owned_sourcemaps(...)`.
- **`src/rs/vertebra-bundler/src/bundler.rs`**:
  - Update `Bundler::build_internal`:
    - Resolve `project_root_opt = config.project_root.as_deref().map(str::trim).filter(|p| !p.is_empty()).map(Path::new)`.
    - Build `ModuleResolver::new(project_root_opt, &config.aliases, &config.external)`.
    - For each `spec` in `effective_entries`, compute `root_dir: PathBuf = project_root_opt.map(Path::to_path_buf).unwrap_or_else(|| entry_path.parent().map(Path::to_path_buf).unwrap_or_else(|| PathBuf::from(".")))`, call `resolver.build_graph(&entry_path)` and `crate::linker::link_module_graph(&graph, config.minify, &config.target, config.sourcemap, &root_dir)`.
    - Preserve existing `compute_output_rel_path`, `sourcemap` `.js.map` output, and `//# sourceMappingURL=...` footer behavior.
    - When `config.manifest` is `true`, emit `manifest.json` (`is_entry: false`) keyed by normalized POSIX entry key (relative to `root_dir` when under it, else file name), containing `file`, `src`, `isEntry` (`true` for `"browser"`, `false` for `"worker"`/`"service-worker"`), `target` (`Some("worker" | "service-worker")` when non-browser), `imports: []`, `assets: []`, and `integrity` (`sha256-<base64>` SRI digest of the emitted JS bytes).
    - Update the struct literal at `src/rs/vertebra-bundler/src/bundler.rs:482` (`..BundleConfig::default()`) and the seven Rust `BundleConfig::new(...)` test calls at lines 535, 617, 769, 788, 806, 831, and 856 to pass the four new arguments (`None, None, vec![], false`).

## Edge Cases & Error Semantics

- **Per-module minification vs combined source map**: Run `oxc_codegen` with `minify: config.minify` on each lowered module body individually before computing its `u32` line offset in the concatenated bundle. Always emit `\n` between module wrappers so `ConcatSourceMapBuilder` line-only offsets match the exact emitted lines even when `minify` is `true`.
- **Re-exports & Live Bindings**: Handle `export { a, b as c } from "./mod"`, `export * from "./mod"`, `export * as ns from "./mod"`, `export default expr`, `export function f() {}`, and `export const x = 1`, mapping `export *` with `__vtb_export_star(__vtb_require(id), exports)` (omitting `"default"`).
- **Duplicate `manifest.json` collision**: If an entry explicitly sets `output_name: Some("manifest.json")` and `config.manifest` is `true`, `seen_paths` rejects the duplicate path with `BundlerError::Transform`.
- **Single-file backward compatibility**: Existing single-file entries with zero imports still produce valid runnable JS containing the transformed statements and identical export behavior, keeping all existing `bundler.rs` tests passing.

## Public-Seam Test Blueprint

- In `src/rs/vertebra-bundler/src/config.rs` (`mod tests`): assert new `BundleConfig` defaults (`project_root == None`, `aliases.is_empty()`, `external.is_empty()`, `!manifest`) and constructor overrides.
- In `src/rs/vertebra-bundler/src/linker.rs` (`mod tests`):
  - Multi-file ESM graph with relative imports, named + default + `export *` re-exports, and duplicate local variable names across modules (`const helper = ...` in two files) executing in `rquickjs` with zero unresolved `import` statements.
  - Mixed ESM importing a CJS package (`module.exports = ...`) and a `.json` import.
  - External specifier pass-through preserving top-level ESM `import` for configured `external` packages while bundling internal modules.
  - Combined source map verification under both `minify: false` and `minify: true`: parse the emitted `.js.map` JSON and assert `sources` includes all original `.ts`/`.js` paths (not just the entry). Verify mappings resolve tokens back to the imported helper file on the exact generated line.
- In `src/rs/vertebra-bundler/src/bundler.rs` (`mod tests`):
  - `test_build_bundles_multifile_graph_aliases_and_node_modules`: builds an entry importing a relative `.ts` helper, a `tsconfig.json` `@utils/*` alias, and an installed `node_modules/pkg-esm` package, with `sourcemap: true` and `manifest: true`; verifies `manifest.json`, `.js.map` `sources`, zero raw `import` statements in output, and hashed output filename.
  - `test_build_missing_module_fails_loudly`: asserts missing import fails with `BundlerError::Transform` naming the missing specifier before writing outputs.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-bundler --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler && make dev-ext EXT=bundler
```

## Acceptance Criteria

- [x] `BundleConfig` exposes `project_root`, `aliases`, `external`, and `manifest` with updated Rust test calls across `config.rs` and `bundler.rs`.
- [x] `Bundler.build` resolves and bundles multi-file ES/CJS/JSON import graphs, `tsconfig.json` aliases, `external` pass-throughs, and `node_modules` packages into one runnable output per entry.
- [x] Combined `.js.map` files map generated positions back to all original source files via `oxc_sourcemap::ConcatSourceMapBuilder` under both `minify: false` and `minify: true`.
- [x] `config.manifest = true` writes an `AssetManifest`-compatible `manifest.json` with `file`, `src`, `isEntry`, `target`, and `integrity`.
- [x] Missing modules fail loudly without partial writes, and all `vertebra-bundler` Rust tests + `make dev-ext EXT=bundler` pass with zero warnings.

## Notes & Discoveries

- `oxc_sourcemap = "9.0"` matches `oxc_codegen = "0.155"` in `src/rs/Cargo.lock`, and `rquickjs = "0.14"` is already a `[dependencies]` entry in `src/rs/vertebra-bundler/Cargo.toml` for evaluating linked bundle output directly inside Rust unit tests.
- `src/py/vertebra/_bundler.pyi` is intentionally left untouched (owned by `ch01:t03`), so full `make lint` stubtest for `_bundler.BundleConfig` awaits `ch01:t03`.
- In sandboxed/proxied shells, `cargo test -p vertebra-bundler` requires `NO_PROXY=127.0.0.1,localhost` for `npm::tests` loopback registry checks, and `make dev-ext EXT=bundler` requires `UV_CACHE_DIR=/tmp/uv-cache` when `$HOME/.cache` is read-only.
