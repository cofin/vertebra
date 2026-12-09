---
type: Spec
flow_id: v011-issues-naming-cleanup-perf
parent_flow: v011-issues-naming-cleanup-perf
chapter_id: ch04-build-pipeline-and-webmcp
title: "Build Pipeline and WebMCP"
description: "Deliver unified frontend_root resolution (#314), customizable HTML shell templates (#312), dedicated Web Worker entry bundling (#313), and the WebMCP server confirmation loop with synced SDK bundles (#310)."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-naming-sweep
replan_trigger: null
has_chapters: false
chapters: []
current_chapter: ch04-build-pipeline-and-webmcp
current_task: ch04-build-pipeline-and-webmcp:t01
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-09T15:27:00Z"
tags:
  - frontend
  - bundler
  - spa
  - webmcp
  - typescript
  - cli
sources:
  - id: src-root-spec
    resource: .agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md
    title: "Root specification for v0.11 issues, naming sweep, cleanup, and performance"
  - id: src-research
    resource: .agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md
    title: "Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier"
  - id: src-build-config
    resource: src/py/vertebra/build/_config.py
    title: "BuildConfig and BuildEntryConfig"
  - id: src-build-spa
    resource: src/py/vertebra/build/spa.py
    title: "Static SPA export pipeline"
  - id: src-bundler-rs
    resource: src/rs/vertebra-bundler/src/bundler.rs
    title: "Rust Oxc bundler multi-entry build pipeline"
  - id: src-bundler-config-rs
    resource: src/rs/vertebra-bundler/src/config.rs
    title: "Rust bundler entry target and output validation"
  - id: src-orchestrator
    resource: src/py/vertebra/build/_orchestrator.py
    title: "BuildOrchestrator native and Vite coordination"
  - id: src-tauri
    resource: src/py/vertebra/build/tauri.py
    title: "Tauri target resolution and static SPA export"
  - id: src-webmcp
    resource: src/ts/vertebra-client/src/webmcp.ts
    title: "TypeScript WebMCP registration and tool dispatch"
  - id: src-mcp-tools
    resource: src/py/vertebra/agent/mcp/_core/tools.py
    title: "Server MCP confirmation challenge and token verification"
  - id: src-agent-controller
    resource: src/py/vertebra/agent/controller.py
    title: "AgentChatController confirmation decision endpoint"
  - id: src-import-map
    resource: src/py/vertebra/build/_import_map.py
    title: "Import map generator and fallback client subpaths"
---

# Chapter 04: Build Pipeline and WebMCP

<!-- truth: start -->
- This chapter delivers open GitHub issues `#314` (`frontend_root`), `#312` (HTML shell template), `#313` (dedicated Web Worker target), and `#310` (WebMCP server confirmation loop and bundle sync).
- It executes in Step 2 after `ch01-naming-sweep` (parallel with `ch02` and `ch03` on separate files), targeting post-rename TypeScript symbols (`MCPClient`, `MCPClientError`, `MCPCallOptions`, `MCPClientOptions`).
- `ch05-dead-code-deslop-and-hygiene` (Step 3) and `ch06-performance-optimizations` (Step 4) both depend on `ch04-build-pipeline-and-webmcp`, serializing `src/ts/vertebra-client/src/index.ts` and `make ts-build` across chapters.
- `BuildConfig` adds `frontend_root`, `title`, `root_id`, `html_template`, shared path-resolution helpers, and `EntryTarget` including `"worker"`.
- Frontend workspace files (`package.json`, `node_modules/`, lockfiles, default `public/`, default `tsconfig.json`, JS tests) anchor at `frontend_root`, while `outdir`, `.vertebra/`, and `tauri.*` stay anchored at `project_dir`.
- Dedicated `"worker"` entries compile into `scratch/worker-{index}` before browser bundling and stage after browser bundling, rejecting collisions while supporting `.wasm` loading, URL rewriting, and `CrossOriginIsolationPolicy.worker_paths`.
- `registerWebMCPTools` handles JSON-RPC `-32003` challenges via `onConfirm`, CSRF-protected `POST` decisions, and a single retry with `_meta["vertebra/confirmationToken"]`, plus cross-realm `AbortSignal` and `Request` fixes and synced `_js/bundle/` artifacts.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Frontend teams can place their JavaScript workspace in a dedicated subdirectory such as `frontend/` without breaking `vtb js`, `vtb dev`, `vtb doctor`, or Tauri exports (`#314`). They can customize the exported HTML shell title, mount root element, or complete HTML template (`#312`) and bundle dedicated Web Workers alongside WebAssembly modules (`#313`). Browser agents using WebMCP can approve confirmation-required tool calls automatically with CSRF protection and a single token-authenticated retry (`#310`).

This chapter implements `REQ-09` through `REQ-12` from the root specification [^src-root-spec] and verified code seams from the research dossier [^src-research]. It depends on `ch01-naming-sweep` so all TypeScript MCP symbols use their final uppercase acronym names (`MCPClient`, `MCPClientError`, `MCPCallOptions`, `MCPClientOptions`).

In the cross-chapter DAG, `ch04-build-pipeline-and-webmcp` runs in Step 2 alongside `ch02-auth-security-sqlspec` and `ch03-testing-static-live-wasm` on separate file sets. Both `ch05-dead-code-deslop-and-hygiene` (Step 3, where `ch05:t11` drops edits to `src/ts/vertebra-client/src/index.ts`) and `ch06-performance-optimizations` (Step 4) depend on `ch04-build-pipeline-and-webmcp`. This orders `src/ts/vertebra-client/src/index.ts` and `make ts-build` (`dist/` and `src/py/vertebra/server/_js/bundle/`) cleanly across `ch01` -> `ch04` -> `ch05` -> `ch06`.

## 2. Requirements, Concrete Contracts & Architecture

### Functional & Quality Requirements

- **REQ-09 (Issue `#314` — Unified `frontend_root` in Build Pipeline)**:
  - Add `frontend_root: str = "."` to `BuildConfig` [^src-build-config] accepting TOML keys `frontend_root`, `frontend-root`, `js_dir`, and `js-dir` under `[tool.vertebra]` / `[tool.vtb]` with conflict checks and zero Python compatibility aliases.
  - Add `BuildConfig.resolve_frontend_root(project_dir)` and `BuildConfig.resolve_frontend_path(project_dir, relative_path, *, field_name)` with POSIX normalization, symlink rejection, and project-boundary escape checks.
  - Anchor `package.json`, `node_modules/`, lockfiles, default `public/`, default `tsconfig.json`, Bun/Vite working directories, and JS test discovery at `frontend_root`.
  - Keep `outdir`, `.vertebra/`, `pyproject.toml`, and `tauri.*` anchored at `project_dir` across `spa.py` [^src-build-spa], `tauri.py` [^src-tauri], `_orchestrator.py` [^src-orchestrator], `_npm.py`, `_typecheck.py`, `_test_runner.py`, `_executor.py`, `cli/js.py`, and `cli/doctor.py`.
- **REQ-10 (Issue `#312` — Customizable HTML Shell Template)**:
  - Add `title: str = "Vertebra"`, `root_id: str = "app"`, and `html_template: str | None = None` to `BuildConfig` [^src-build-config], validating `root_id` against `^[A-Za-z][A-Za-z0-9:._-]*$` and normalizing `html_template` as a relative POSIX path.
  - Render the default shell in `spa.py` [^src-build-spa] with HTML-escaped `title` and validated `root_id`.
  - Render custom `html_template` files by injecting `vertebra-config.js`, SRI-tagged entry assets, and optional dev `vertebra-hmr.js` immediately before the first case-insensitive `</head>` tag, raising `ValueError` when absent.
- **REQ-11 (Issue `#313` — Dedicated Web Worker Entry Target)**:
  - Extend `EntryTarget` to `Literal["browser", "service-worker", "worker"]` in `src/py/vertebra/build/_config.py` [^src-build-config] and `validate_entry_target` in `src/rs/vertebra-bundler/src/config.rs` [^src-bundler-config-rs].
  - Honor `BundleEntrySpec.hash` for `"worker"` entries in `src/rs/vertebra-bundler/src/bundler.rs` [^src-bundler-rs] while keeping `"service-worker"` entries unhashed.
  - Compile dedicated ESM workers into `scratch/worker-{index}` before `_bundle(...)` in `spa.py` [^src-build-spa] with `.wasm` loader support and `new Worker(new URL(..., import.meta.url))` URL rewriting. Stage worker outputs after `_bundle(...)` to reject collisions, keep workers out of `index.html`, record SRI and assets in `manifest.json`, precompress, track ownership, and align with `CrossOriginIsolationPolicy.worker_paths`.
- **REQ-12 (Issue `#310` — WebMCP Server Confirmation Loop & Bundle Sync)**:
  - Add `meta?: JsonObject` to `MCPCallOptions` and support forwarding `options.meta` into JSON-RPC `_meta` in both stateless and session modes (`src/ts/vertebra-client/src/agent/mcp_protocol.ts`, `mcp.ts`).
  - Add `confirmationEndpoint` (default `"/agent/confirmations/{token}"`), `confirmationMode: "auto" | "client" | "server"` (default `"auto"`), `csrf?: CsrfFetchOptions | false`, and `approveConfirmation` to `RegisterWebMCPOptions` (`src/ts/vertebra-client/src/webmcp.ts` [^src-webmcp]).
  - Intercept JSON-RPC `-32003` challenges [^src-mcp-tools], run `onConfirm` once without double-prompting when `requiresConfirmation` already prompted, send CSRF-protected `POST` decisions matching `ConfirmationDecisionRequest` [^src-agent-controller], and retry once with `_meta["vertebra/confirmationToken"]`.
  - Replace cross-realm `instanceof Request`, `instanceof URL`, and incompatible `AbortSignal` / `.throwIfAborted()` assumptions across `csrf.ts`, `mcp_protocol.ts`, `mcp.ts`, `internal/sse_events.ts`, and `webmcp.ts` so both `node` and `jsdom` realms work cleanly.
  - Add `("./csrf", "./csrf.js", "./csrf.d.ts")` to `_FALLBACK_CLIENT_SUBPATHS` in `src/py/vertebra/build/_import_map.py` [^src-import-map] and run `make ts-build` to sync `src/py/vertebra/server/_js/bundle/`.

### Concrete Architecture & Path-Anchoring Contract

| Artifact or Setting | Anchor Root | Notes |
| :--- | :--- | :--- |
| `package.json`, `node_modules/`, lockfiles | `frontend_root` | Read and installed under `frontend_root` across `_npm.py`, `_executor.py`, `_orchestrator.py`, and `cli/doctor.py`. |
| Default `public/`, default `tsconfig.json`, JS tests | `frontend_root` | Explicit relative `entry`, `html_template`, `tsconfig`, and JS test paths check `frontend_root` first and fall back to `project_dir` when present inside `project_dir`. |
| `outdir`, `.vertebra/`, `pyproject.toml`, `tauri.*` | `project_dir` | Static output ownership, codegen output, `.vertebra/client`, and Tauri `conf_path`/`frontend_dist` stay rooted at `project_dir`. |
| Dedicated `"worker"` output naming in `spa.py` | `outdir` | Explicit `hash=True` emits `<stem>-<8-hex>.js`; explicit `hash=False` emits `resolved_output`; `hash=None` hashes when `output` is omitted and keeps `resolved_output` unhashed when `output` is set so `CrossOriginIsolationPolicy.worker_paths` matches. |

### Non-Goals / Out-of-Scope

- Do not add Python attribute aliases such as `BuildConfig.js_dir` alongside `BuildConfig.frontend_root`.
- Do not modify `src/py/vertebra/build/_assets.py` (owned by `ch03-testing-static-live-wasm`).
- Do not add `service-worker` hashing or inject HMR scripts into `"service-worker"` or `"worker"` outputs.
- Do not alter server-side `MCPCore._raise_confirmation_required` or `AgentChatController.decide_confirmation` wire contracts.
- Do not introduce new runtime npm or Python dependencies.

### Failure Modes / Invariants

- **Path escape and symlink rejection**: `frontend_root`, `html_template`, entry `src`, and entry `output` reject absolute paths, backslashes, `..` traversal, symlinks, and escapes outside `project_dir`.
- **HTML template safety**: Default `title` is HTML-escaped, `root_id` matches `^[A-Za-z][A-Za-z0-9:._-]*$`, and custom `html_template` without a case-insensitive `</head>` raises `ValueError` before publishing.
- **Worker output isolation**: Workers compile into `scratch/worker-{index}` before `_bundle(...)` and stage into `stage` after `_bundle(...)`. Worker outputs never appear in `index.html`, reject collisions with browser outputs, `_RESERVED`, `_HMR_FILE`, or `public/`, and reject colliding `.wasm` assets with mismatched bytes.
- **Confirmation fail-closed & loop bound**: WebMCP confirmation rejects calls when `onConfirm` and `globalThis.confirm` are absent. It strips trailing slashes on `confirmationEndpoint`, forwards `reason` to `approveConfirmation`, sends only `{"decision": "approve" | "reject"}`, avoids double prompts in `"auto"` mode, and retries at most once.
- **Cross-realm safety**: Cross-realm `AbortSignal`, `Request`, and `URL` objects never throw `TypeError` during `Request` construction, SSE streaming, or CSRF checks in `node` or `jsdom`. Incompatible signals are stripped only when targeting native `globalThis.fetch`, and abort listeners detach in `finally` blocks.
- **Polyglot rebuild discipline**: Rebuilding `vertebra._bundler` via `make dev-ext EXT=bundler` runs before Python `pytest` and `make stubtest` checks, and `make ts-build` syncs `src/py/vertebra/server/_js/bundle/`.

## 3. Documentation & OKF Knowledge Plan

- Update `docs/usage/frontend-and-ssr.md` with `frontend_root`, `title`/`root_id`/`html_template`, and dedicated `target = "worker"` configuration paired with `CrossOriginIsolationPolicy.worker_paths`.
- Update `docs/reference/typescript-client.md` with `MCPCallOptions.meta`, `RegisterWebMCPOptions` confirmation options (`confirmationEndpoint`, `confirmationMode`, `csrf`, `approveConfirmation`), `WebMCPConfirmationHandler`, and `WebMCPConfirmationMode` using post-`ch01` `MCP*` names.
- Refresh `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` to reflect `frontend_root`, HTML shell customization, `"worker"` target bundling, `./csrf` subpath parity, and WebMCP confirmation handling.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Task(s) | Primary Seam(s) | Verification Strategy |
| :--- | :--- | :--- | :--- |
| `REQ-09` (`#314`) | `t01`, `t03`, `t05`, `t06`, `t07`, `t10` | `build/{_config,spa,_npm,_typecheck,_test_runner,_orchestrator,tauri,_executor}.py`, `cli/{js,doctor}.py` | `behavior_tdd`, `documentation_validation` |
| `REQ-10` (`#312`) | `t01`, `t03`, `t10` | `build/{_config,spa}.py` | `behavior_tdd`, `documentation_validation` |
| `REQ-11` (`#313`) | `t01`, `t02`, `t04`, `t06`, `t10` | `build/{_config,spa,_orchestrator}.py`, `src/rs/vertebra-bundler/src/{config,bundler}.rs` | `behavior_tdd`, `integration_acceptance` |
| `REQ-12` (`#310`) | `t08`, `t09`, `t10` | `src/ts/vertebra-client/src/{agent/mcp_protocol,agent/mcp,internal/sse_events,csrf,webmcp,index}.ts`, `build/_import_map.py` | `behavior_tdd`, `integration_acceptance` |

## 5. Implementation Plan

### Execution Steps & Parallelism

1. **Step 1 (Parallel roots)**: Run `t01` (`BuildConfig` schema and path helpers), `t02` (Rust `vertebra-bundler` `"worker"` target), and `t08` (`MCPCallOptions.meta` and cross-realm `csrf.ts`/`mcp.ts`/`sse_events.ts`) concurrently on separate files.
2. **Step 2 (Parallel after Step 1)**: Run `t03` (`spa.py` `frontend_root` and HTML shell), `t05` (`_npm.py`, `_typecheck.py`, `_test_runner.py`), and `t09` (`webmcp.ts` confirmation loop, `index.ts`, `_import_map.py`, `make ts-build`) concurrently on separate files.
3. **Step 3 (After `t03`)**: Run `t04` (`spa.py` dedicated Web Worker bundling, `.wasm` loader, and `new Worker(new URL(..., import.meta.url))` rewriting).
4. **Step 4 (After `t02`, `t04`, `t05`)**: Run `t06` (`_orchestrator.py`, `tauri.py`, `_executor.py` `frontend_root` and multi-entry wiring).
5. **Step 5 (After `t06`)**: Run `t07` (`cli/js.py` and `cli/doctor.py` `frontend_root` wiring).
6. **Step 6 (After `t04`, `t07`, `t09`)**: Run `t10` (user docs and OKF frontend knowledge sync).

### Task Checklist

- [ ] `ch04-build-pipeline-and-webmcp:t01` — Add `frontend_root`, HTML shell fields, `"worker"` target, and path helpers to `BuildConfig` (tasks/t01-build-config-schema-and-paths.md)
- [ ] `ch04-build-pipeline-and-webmcp:t02` — Accept `"worker"` entry target and hashing in Rust `vertebra-bundler` (tasks/t02-rust-bundler-worker-target.md)
- [ ] `ch04-build-pipeline-and-webmcp:t03` — Support `frontend_root` and customizable HTML shell rendering in `spa.py` (tasks/t03-spa-frontend-root-and-html-shell.md)
- [ ] `ch04-build-pipeline-and-webmcp:t04` — Bundle dedicated ESM Web Workers with `.wasm`, URL rewriting, and manifest SRI in `spa.py` (tasks/t04-spa-web-worker-bundling.md)
- [ ] `ch04-build-pipeline-and-webmcp:t05` — Anchor npm install, `tsgo` typecheck, and JS test runner at `frontend_root` (tasks/t05-frontend-root-npm-typecheck-tests.md)
- [ ] `ch04-build-pipeline-and-webmcp:t06` — Anchor `BuildOrchestrator`, `tauri.py`, and `_executor.py` at `frontend_root` (tasks/t06-frontend-root-orchestrator-tauri-executor.md)
- [ ] `ch04-build-pipeline-and-webmcp:t07` — Wire `frontend_root` into `vtb js` and `vtb doctor` CLI commands (tasks/t07-frontend-root-cli-js-and-doctor.md)
- [ ] `ch04-build-pipeline-and-webmcp:t08` — Add `MCPCallOptions.meta` and fix cross-realm `Request`/`AbortSignal` handling in `mcp.ts` and `csrf.ts` (tasks/t08-ts-mcp-meta-and-cross-realm-csrf.md)
- [ ] `ch04-build-pipeline-and-webmcp:t09` — Implement WebMCP `-32003` confirmation loop, `./csrf` fallback subpath, and bundle sync (tasks/t09-webmcp-confirmation-loop-and-bundle-sync.md)
- [ ] `ch04-build-pipeline-and-webmcp:t10` — Update frontend guides, TypeScript SDK reference, and OKF bundler knowledge chapter (tasks/t10-frontend-and-webmcp-docs-sync.md)

### Chapter Verification Commands

Rebuild the Rust bundler extension after Rust edits and run Rust unit tests:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler -q
make dev-ext EXT=bundler
```

Build and test the TypeScript SDK and sync the Python wheel bundle:

```bash
make ts-build && make lint-ts && make ts-test
```

Run Python lint, stub verification, and targeted build and CLI unit suites:

```bash
make lint-py && make stubtest
uv run --no-sync pytest src/py/tests/unit/build/ src/py/tests/unit/cli/test_cli_js.py src/py/tests/unit/cli/test_doctor_cli.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter state**: `status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: 13bb251`.
- **Completed tasks**: `0` of `10`.
- **Remaining tasks**: `t01` through `t10`.
- **Next step**: Complete `ch01-naming-sweep`, then start Step 1 tasks (`t01`, `t02`, `t08`) in parallel.

[^src-root-spec]: `.agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md` — Root specification for v0.11 issues, naming sweep, cleanup, and performance.
[^src-research]: `.agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md` — Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier.
[^src-build-config]: `src/py/vertebra/build/_config.py` — BuildConfig and BuildEntryConfig.
[^src-build-spa]: `src/py/vertebra/build/spa.py` — Static SPA export pipeline.
[^src-bundler-rs]: `src/rs/vertebra-bundler/src/bundler.rs` — Rust Oxc bundler multi-entry build pipeline.
[^src-bundler-config-rs]: `src/rs/vertebra-bundler/src/config.rs` — Rust bundler entry target and output validation.
[^src-orchestrator]: `src/py/vertebra/build/_orchestrator.py` — BuildOrchestrator native and Vite coordination.
[^src-tauri]: `src/py/vertebra/build/tauri.py` — Tauri target resolution and static SPA export.
[^src-webmcp]: `src/ts/vertebra-client/src/webmcp.ts` — TypeScript WebMCP registration and tool dispatch.
[^src-mcp-tools]: `src/py/vertebra/agent/mcp/_core/tools.py` — Server MCP confirmation challenge and token verification.
[^src-agent-controller]: `src/py/vertebra/agent/controller.py` — AgentChatController confirmation decision endpoint.
[^src-import-map]: `src/py/vertebra/build/_import_map.py` — Import map generator and fallback client subpaths.
