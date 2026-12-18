---
type: Task
id: "ch07:t06"
chapter_id: ch07-live-cloud-and-db-tests
title: "Sync frontend bundler and WASI 0.2 OKF knowledge and limitation chapters (#397, #398)"
description: "Update client-and-packaging-limitations.md, bundler-and-client-sdk.md, and wasm.md to document native bundler multi-file import resolution, source maps, asset manifests, and WASI 0.2 Component Model linking."
worksheet_format: compact
status: complete
state: completed
priority: medium
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md:78-133"
  - ".agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:130-166"
  - ".agents/bundles/knowledge/domains/frontend/wasm.md:40-97"
files:
  - .agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md
  - .agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md
  - .agents/bundles/knowledge/domains/frontend/wasm.md
tests: []
estimated_loc: 120
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7d76117f3
sources:
  - id: frontend-limits
    resource: "repo:.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md"
    title: "Client, Bundler, WASM, and Packaging Limitations chapter"
  - id: frontend-domain
    resource: "repo:.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md"
    title: "Frontend Bundler, Codegen, and Client SDK chapter"
  - id: wasm-domain
    resource: "repo:.agents/bundles/knowledge/domains/frontend/wasm.md"
    title: "WASM Plugin Host and Browser Bridge chapter"
  - id: bundler-rs
    resource: "repo:src/rs/vertebra-bundler/src/bundler.rs::Bundler"
    title: "Oxc multi-file bundler entrypoint"
  - id: wasm-host
    resource: "repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost"
    title: "Capability-scoped WASI 0.1 and 0.2 plugin host"
tags:
  - okf-docs
  - frontend
  - bundler
  - wasm
  - wasi-preview2
---

## Objective & Scope Boundary

Sync `client-and-packaging-limitations.md` [^frontend-limits], `bundler-and-client-sdk.md` [^frontend-domain], and `wasm.md` [^wasm-domain] with the `ch01` changes for multi-file native bundler import resolution (`#397`) [^bundler-rs] and WASI 0.2 Component Model linking (`#398`) [^wasm-host].

Scope boundaries:
- Edit only those three frontend OKF markdown files.
- Verify exact `ModuleResolver`, `ModuleLinker`, `BundleConfig`, and `WASMPluginHost` symbols against live source after `ch01` lands before editing.
- Keep `<!-- truth: start --> ... <!-- truth: end -->` blocks at `<= 40` lines with valid `repo:` sources and inline `[^id]` citations.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/frontend/client-and-packaging-limitations.md:78-133` — single-entry bundler and preview1-only WASI limitation text [^frontend-limits]
- `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md:130-166` — `_bundler` and `BuildOrchestrator` table [^frontend-domain]
- `.agents/bundles/knowledge/domains/frontend/wasm.md:40-97` — `WASMPluginHost` capability table and magic header rules [^wasm-domain]

## Contracts & Edge Cases

1. **Multi-File Bundler (`#397`)**:
   - Replace stale "single-entry Oxc transforms without resolving or bundling imports" claims in `client-and-packaging-limitations.md` and `bundler-and-client-sdk.md` with accurate coverage: `ModuleResolver` (`resolver.rs`) and `ModuleLinker` (`linker.rs`) resolve relative, `tsconfig.json` `paths`/`baseUrl`, explicit `aliases`, and `node_modules` ESM/CJS graphs, emit combined `.js.map` source maps, and write `AssetManifest`-compatible `manifest.json`.
   - Record remaining genuine limits: each configured entry produces a standalone entry bundle (no cross-entry shared vendor chunks), and `BuildDevConfig.watch_dirs` remains scoped to `project_dir/src`.
2. **WASI 0.2 Component Model (`#398`)**:
   - Replace stale "WASI Preview1 Only" / "WASI 0.2 component guests ... are not linked" claims in `client-and-packaging-limitations.md` and `wasm.md` with `WASM_COMPONENT_MAGIC_HEADER` (`\x00asm\x0d\x00\x01\x00`) and `wasmtime.component` (`add_wasip2`, `add_wasi_http`) behavior.
   - Retain accurate `wasmtime` `WasiConfig.inherit_network` gap for `wasi:sockets/*` when `allow_network=True` is requested on preview1 or sockets-importing components, `wasi_unstable` rejection, and `exports`-mode non-preemptive deadline limits.

## Test Matrix

- Run `bb validate --okf --strict --json` and `make review-check` after updating frontmatter `sources:` and `<!-- truth -->` blocks.

## Verification

- `bb validate --okf --strict --json`
- `make review-check`

## Acceptance Criteria

- Zero stale single-entry bundler or preview1-only WASI claims remain across the three frontend OKF files.
- Truth blocks remain `<= 40` lines, every `repo:` URI resolves, and `make review-check` passes cleanly.
