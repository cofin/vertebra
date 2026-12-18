---
type: Spec
flow_id: backlog-large-features
parent_flow: backlog-large-features
chapter_id: ch01-bundler-and-wasi
title: "Native Bundler Import Resolution and WASI 0.2 Linking"
description: "Resolve multi-file ESM/CJS and tsconfig alias import graphs with combined source maps and asset manifests in vertebra-bundler (#397), and support WASI 0.2 Component Model guests under WASMSandboxPolicy (#398)."
status: draft
state: planned
planning_status: complete
depends_on_chapters: []
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch01-bundler-and-wasi
current_task: "ch01:t01"
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-16T01:10:36Z"
tags:
  - bundler
  - resolver
  - sourcemap
  - wasm
  - wasi-preview2
sources:
  - id: root-spec
    resource: "repo:.agents/bundles/specs/backlog-large-features/spec.md"
    title: "Backlog Large Features Stacked PR Suite Root Specification"
  - id: workflow
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Project Workflow, Verification Commands, and Polyglot Rules"
  - id: bundler-rs
    resource: "repo:src/rs/vertebra-bundler/src/bundler.rs::Bundler"
    title: "Oxc bundler build entrypoint and output planner"
  - id: bundler-config
    resource: "repo:src/rs/vertebra-bundler/src/config.rs::BundleConfig"
    title: "BundleConfig and BundleEntrySpec PyO3 structs"
  - id: bundler-lib
    resource: "repo:src/rs/vertebra-bundler/src/lib.rs::_bundler"
    title: "vertebra._bundler PyO3 module registration"
  - id: bundler-cargo
    resource: "repo:src/rs/vertebra-bundler/Cargo.toml"
    title: "vertebra-bundler Rust crate manifest"
  - id: test-runner-resolver
    resource: "repo:src/rs/vertebra-bundler/src/test_runner.rs::TestModuleResolver"
    title: "Existing QuickJS test runner module resolver reference"
  - id: bundler-pyi
    resource: "repo:src/py/vertebra/_bundler.pyi::BundleConfig"
    title: "Type stubs for vertebra._bundler"
  - id: build-orchestrator
    resource: "repo:src/py/vertebra/build/_orchestrator.py::BuildOrchestrator._run_native"
    title: "Native build orchestration and dev watcher setup"
  - id: asset-manifest
    resource: "repo:src/py/vertebra/framework/frontend/assets.py::AssetManifest"
    title: "Vite/Rolldown asset manifest schema and reader"
  - id: wasm-host
    resource: "repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost"
    title: "Capability-scoped WASI plugin host and sandbox policy enforcement"
  - id: wasm-tests
    resource: "repo:src/py/tests/unit/wasm/test_wasm.py"
    title: "Canonical WASM host and sandbox policy unit test suite"
---

# Chapter 01: Native Bundler Import Resolution and WASI 0.2 Linking

<!-- truth: start -->
- Resolves issues `#397` and `#398` across four task worksheets (`ch01:t01`–`ch01:t04`) as an independent root PR atop `backlog-fixes` [^root-spec].
- `vertebra-bundler` adds `ModuleResolver` (`resolver.rs`) and `ModuleLinker` (`linker.rs`) using `oxc_parser`, `oxc_transformer`, `oxc_codegen`, and `oxc_sourcemap` (`ConcatSourceMapBuilder`) to resolve relative, `tsconfig.json` `paths`/`baseUrl`, explicit `aliases`, and `node_modules` ESM/CJS graphs into scoped single-file entry bundles with combined `.js.map` files and optional `AssetManifest`-compatible `manifest.json` output [^bundler-rs] [^bundler-config] [^asset-manifest].
- `BundleConfig` gains `project_root`, `aliases`, `external`, and `manifest` with backward-compatible defaults across Rust, `_bundler.pyi`, and `BuildOrchestrator._run_native` [^bundler-config] [^bundler-pyi] [^build-orchestrator].
- `WASMModuleConfig.validate_binary` accepts both core Wasm modules (`\x00asm\x01\x00\x00\x00`) and WASI 0.2 Component Model binaries (`\x00asm\x0d\x00\x01\x00`), and `WASMPluginHost` links Component Model guests via `wasmtime.component` (`add_wasip2`, `add_wasi_http`, `Store.set_wasi`, `Store.set_wasi_http`) while enforcing `WASMSandboxPolicy` allowlists fail-closed [^wasm-host].
- Shared OKF knowledge and limitation chapters remain untouched until `ch07-live-cloud-and-db-tests` [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

`ch01-bundler-and-wasi` implements the two frontend and sandbox runtime issues assigned to Chapter 01 [^root-spec]:

- **`#397` (`ch01:t01`–`ch01:t03`)**: `Bundler.build` currently transforms each configured entry file in isolation without following `import` statements, resolving `tsconfig.json` path aliases or `node_modules` packages, merging module source maps, or emitting `manifest.json` [^bundler-rs]. Adding native import resolution and linking inside `vertebra-bundler` lets `BuildOrchestrator` bundle multi-file TypeScript/JavaScript projects without falling back to Vite [^build-orchestrator].
- **`#398` (`ch01:t04`)**: `WASMPluginHost` currently accepts only the `b"\x00asm\x01\x00\x00\x00"` core module header and links only `wasi_snapshot_preview1` imports via `wasmtime.Linker` [^wasm-host]. Supporting `b"\x00asm\x0d\x00\x01\x00"` Component Model artifacts through `wasmtime.component` enables WASI 0.2 plugins under the existing `WASMSandboxPolicy` capability ceiling and fuel/memory/epoch limits [^wasm-host].

### 1.2 Baseline Invariants

- Python modules omit `from __future__ import annotations`, use PEP 585/604/695 annotations and Google docstrings, keep zero inline `#` comments, and pass Ruff, Mypy, and `mypy.stubtest` [^workflow].
- Rust modules obey `[workspace.lints]` (`unsafe_op_in_unsafe_fn = "deny"`, zero Clippy warnings under `-D warnings`) and rebuild `vertebra._bundler` via `make dev-ext EXT=bundler` before running Python tests [^workflow].
- Existing `wasi_snapshot_preview1` module behavior, `exports`-mode sandbox checks, and `BuildOrchestrator` isolated dev mode (`dev-sdk` copy tracking) remain intact [^wasm-host] [^build-orchestrator].

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`C1.R1`..`C1.R5`)

- **`C1.R1` (`#397` -> `ch01:t01`)**: Add `ModuleResolver` and `ModuleGraph` in `src/rs/vertebra-bundler/src/resolver.rs` and declare `pub mod resolver;` in `src/rs/vertebra-bundler/src/lib.rs`. Resolve relative paths (`.ts`, `.tsx`, `.mts`, `.js`, `.jsx`, `.mjs`, `.cjs`, `.json`, `.js` -> `.ts`/`.tsx`/`.mts`, `index.*`), `tsconfig.json` (`baseUrl`, `paths` exact and `*` wildcards with JSONC comment/trailing-comma tolerance), explicit `aliases`, `external` pass-throughs, and `node_modules` ESM/CJS `package.json` (`exports`, `module`, `browser`, `main`).
- **`C1.R2` (`#397` -> `ch01:t02`)**: Add `oxc_sourcemap = "9.0"` (already pinned in `src/rs/Cargo.lock`) to `src/rs/vertebra-bundler/Cargo.toml`, extend `BundleConfig` (`src/rs/vertebra-bundler/src/config.rs`) with `project_root`, `aliases`, `external`, and `manifest`, and register `pub(crate) mod linker;` in `src/rs/vertebra-bundler/src/lib.rs`. Implement AST import/export lowering and module-closure linking in `src/rs/vertebra-bundler/src/linker.rs` covering ESM bindings, CJS `module.exports`/`require`, JSON modules, cycle-safe caching, and `external` pass-throughs. Merge per-module source maps via `oxc_sourcemap::ConcatSourceMapBuilder` with newline-separated module wrappers, and wire graph bundling plus `AssetManifest`-compatible `manifest.json` emission into `Bundler::build_internal` [^bundler-rs] [^asset-manifest].
- **`C1.R3` (`#397` -> `ch01:t03`)**: Sync `BundleConfig` annotations in `src/py/vertebra/_bundler.pyi` [^bundler-pyi]. Pass `project_root`, SDK wheel `aliases` (non-isolated builds when `node_modules/@vertebra/client` is absent, guarding `sync_wheel_client(...) is not None` and mapping `@vertebra/client` specifiers), and `manifest=True` from `BuildOrchestrator._run_native` without adding `frontend_root` to recursive `watch_dirs` [^build-orchestrator]. Verify multi-file imports, re-exports, npm packages, combined source maps, QuickJS execution, and missing-module errors in `src/py/tests/unit/build/test_orchestrator.py`.
- **`C1.R4` (`#398` -> `ch01:t04`)**: Add `WASM_COMPONENT_MAGIC_HEADER` and `WASMModuleConfig.is_component` in `src/py/vertebra/wasm/__init__.py` [^wasm-host]. Require `wasmtime.component` runtime availability fail-closed (`ImproperConfigurationError`) for every Component Model binary (`\x00asm\x0d\x00\x01\x00`), link `wasi:cli/*`, `wasi:filesystem/*`, `wasi:clocks/*`, `wasi:random/*` via `wasmtime.component.Linker.add_wasip2()` and `Store.set_wasi(wasi_cfg)` with only policy-granted `env_vars` and verified `allowed_preopen_dirs`, and restrict `wasi:http/*` (`add_wasi_http()` + `Store.set_wasi_http()`) and `wasi:sockets/*` fail-closed on `policy.allow_network`.
- **`C1.R5` (`#398` -> `ch01:t04`)**: Preserve `wasi_snapshot_preview1` linking, `exports`-mode rejection of widening fields, host-ceiling checks (`_widened_fields`), fuel/memory/epoch enforcement on component invocations, and top-level plus `iface#func` component export resolution, backed by unit tests in `src/py/tests/unit/wasm/test_wasm.py` [^wasm-tests].

### Non-Goals

- Do not add code splitting across multiple entries (`shared` vendor chunks) in this chapter; each configured entry bundles its own resolved module graph into one output file plus optional `.map`.
- Do not modify `src/rs/vertebra-bundler/src/test_runner.rs` [^test-runner-resolver] or `src/py/vertebra/build/spa.py` (already handled by `backlog-fixes`).
- Do not edit `.agents/bundles/knowledge/domains/frontend/*.md`; `ch07-live-cloud-and-db-tests` updates those chapters once all code PRs settle [^root-spec].

### Failure Modes

- **Installed `wasmtime==51.0.0` `WasiConfig` Network Hook Gap**: `wasmtime.WasiConfig` in `wasmtime==51.0.0` exposes `env` and `preopen_dir` but omits `inherit_network`, while `wasmtime.component.Linker` exposes `add_wasip2()` (which binds `wasi:sockets/*`) and `add_wasi_http()`. Leaving `allow_network=False` components unchecked at registration would let `wasi:http/*` fail only at call time or `wasi:sockets/*` bind against default-deny sockets. `WASMPluginHost.register_module` must reject missing `wasmtime.component` support up front with `ImproperConfigurationError`, inspect `component.type.imports(engine)` to reject `wasi:http/` or `wasi:sockets/` imports when `allow_network=False`, and reject `wasi:sockets/` when `WasiConfig.inherit_network` is absent.
- **Unresolved `exports` Conditions or Path Aliases**: NPM packages using nested `package.json` `exports` condition objects (`{ ".": { "import": { "default": "./dist/index.mjs" } } }`) or `tsconfig.json` JSONC comments fail naive parsers; `resolver.rs` must strip JSONC comments/trailing commas and recurse conditional `exports` objects.
- **Isolated Dev Watcher Interference & Recursive Watch Loops**: Calling `ImportMapGenerator.sync_wheel_client` unconditionally inside `BuildOrchestrator._run_native` would alter `.vertebra/dev-sdk` copy counts tested by `test_isolated_dev_reuses_one_sdk_client_copy`; wheel-client sync for native aliases must only run when `self._frontend_base is None`. Similarly, `SourceWatcher::start` watches every entry in `watch_dirs` recursively without ignoring `dist/` or `.vertebra/`, so `frontend_root` itself must never be added to `watch_dirs`.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Native Bundler Graph Resolution & Linking (`#397`) | Add `resolver.rs` and `linker.rs` inside `vertebra-bundler` using existing `oxc_parser`, `oxc_transformer`, `oxc_codegen`, and `oxc_sourcemap` (`ConcatSourceMapBuilder`) [^bundler-rs] [^bundler-cargo] | (B) Embed Rolldown or esbuild subprocess; (C) Regex import string splicing in `bundler.rs` | **Depth:** high (AST-accurate lowering and combined Source Map v3 without external runtimes); **Locality:** confined to `vertebra-bundler` + `_orchestrator.py`; **Adapters:** `0` subprocess wrappers, avoiding Rolldown crate churn and regex breakage on re-exports/CJS. |
| WASI 0.2 Component Linking (`#398`) | Branch inside `WASMPluginHost` on `WASMModuleConfig.is_component(raw)` using `wasmtime.component.{Component,Linker}` alongside existing `Module`/`Linker` [^wasm-host] | (B) Split a separate `WASMComponentHost` class; (C) Shell out to `wasmtime` CLI | **Depth:** high (`1` unified `WASMPluginHost` and `WASMSandboxPolicy` surface); **Locality:** isolated to `src/py/vertebra/wasm/__init__.py`; **Adapters:** `0` duplicate host classes or CLI bridges. |
| BundleConfig Extension (`#397`) | Optional trailing fields (`project_root`, `aliases`, `external`, `manifest`) on `BundleConfig` with existing defaults, updated alongside `bundler.rs` in `ch01:t02` [^bundler-config] [^bundler-pyi] | (B) New `MultiFileBundleConfig` class; (C) Hardcode `tsconfig.json` discovery inside Python only | **Depth:** high (all existing callers keep working without signature changes); **Locality:** 1 Rust config struct + 1 `.pyi` stub; **Adapters:** `0` config translation shims. |

## 3. Documentation & OKF Knowledge Plan

No shared OKF knowledge or limitation chapters are edited in `ch01`. Once `ch01` lands, `ch07-live-cloud-and-db-tests` updates `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md`, `.agents/bundles/knowledge/domains/frontend/wasm.md`, and `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md` to document multi-file native bundling (`#397`) and WASI 0.2 Component Model linking (`#398`) [^root-spec].

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Owning Files | Canonical Test File |
| --- | --- | --- | --- | --- |
| `C1.R1` Module resolver & graph builder | `#397` | `"ch01:t01"` | `src/rs/vertebra-bundler/src/resolver.rs`, `src/rs/vertebra-bundler/src/lib.rs` | `resolver.rs` (`#[cfg(test)]`) |
| `C1.R2` `BundleConfig` options, module linker, combined source map & manifest | `#397` | `"ch01:t02"` | `src/rs/vertebra-bundler/Cargo.toml`, `src/rs/vertebra-bundler/src/config.rs`, `src/rs/vertebra-bundler/src/lib.rs`, `src/rs/vertebra-bundler/src/linker.rs`, `src/rs/vertebra-bundler/src/bundler.rs` | `config.rs`, `linker.rs`, & `bundler.rs` (`#[cfg(test)]`) |
| `C1.R3` Python stubs, `BuildOrchestrator` & integration tests | `#397` | `"ch01:t03"` | `src/py/vertebra/_bundler.pyi`, `src/py/vertebra/build/_orchestrator.py` | `src/py/tests/unit/build/test_orchestrator.py` |
| `C1.R4` & `C1.R5` WASI 0.2 component linking & sandbox enforcement | `#398` | `"ch01:t04"` | `src/py/vertebra/wasm/__init__.py` | `src/py/tests/unit/wasm/test_wasm.py` |

## 5. Implementation Plan

- [ ] `"ch01:t01"` — Issue `#397` (part 1): Add `ModuleResolver` and `ModuleGraph` (`resolver.rs`, `lib.rs`) (tasks/t01-bundler-module-resolver-and-config.md)
- [ ] `"ch01:t02"` — Issue `#397` (part 2): Extend `BundleConfig`, link multi-file graphs, merge source maps, and emit manifest (`Cargo.toml`, `config.rs`, `lib.rs`, `linker.rs`, `bundler.rs`) (`depends_on: ["ch01:t01"]`) (tasks/t02-bundler-graph-linker-sourcemap-manifest.md)
- [ ] `"ch01:t03"` — Issue `#397` (part 3): Sync `_bundler.pyi`, wire `BuildOrchestrator._run_native`, rebuild `_bundler`, and test multi-file builds (`depends_on: ["ch01:t02"]`) (tasks/t03-bundler-py-stubs-and-orchestrator.md)
- [ ] `"ch01:t04"` — Issue `#398`: Link WASI 0.2 Component Model guests under `WASMSandboxPolicy` (`wasm/__init__.py`, `test_wasm.py`) (tasks/t04-wasi-02-component-linking-and-sandbox.md)

### Chapter Verification Checkpoint

After completing `ch01:t01`–`ch01:t04`, run the chapter-scoped check covering `vertebra-bundler` (fmt, Clippy, Rust tests, `make dev-ext EXT=bundler`, `mypy.stubtest vertebra._bundler`) and the touched Python files (`ruff check`, `ruff format --check`, `mypy`, and targeted `pytest -q --tb=short` over `test_orchestrator.py` and `test_wasm.py`) before creating the signed chapter PR commit.

## 6. Current State & Remaining Plan Snapshot

Chapter `ch01-bundler-and-wasi` is planned (`plan_revision: 2`, `status: draft`, `state: planned`, `planning_status: complete`, `planning_quality: standard`) with four task worksheets (`ch01:t01`–`ch01:t04`). Step 1 runs `ch01:t01` and `ch01:t04` in parallel; Step 2 runs `ch01:t02`; Step 3 runs `ch01:t03`.
