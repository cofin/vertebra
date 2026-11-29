---
type: Spec
flow_id: native-webview-platform
title: Static SPA export and Tauri desktop sidecars
description: Static SPA export and Tauri desktop sidecars.
status: stable
state: completed
planning_quality: standard
plan_revision: 1
plan_commit: f0075cc4
planning_status: complete
has_chapters: false
chapter_id: ch03-static-tauri
parent_flow: native-webview-platform
depends_on_chapters: []
current_task: null
generated: {by: flow/0.35.0, at: "2026-11-29T00:07:20.489060+00:00"}
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/169
    title: Vertebra issue 169
tags: [native-webview, platform]
last_reviewed_commit: 4a66a64f
---
# Static SPA export and Tauri desktop sidecars

<!-- truth: start -->
A frontend build produces a directory Tauri can use as `frontendDist` or a static host can serve under a base path. A separate Tauri packaging option produces a native executable compatible with `externalBin` and the same application entrypoint contract as standalone Vertebra.

#### Implementation

1. Add `vtb js build --target static`. Build into a dedicated output directory, resolve the configured frontend entry and emitted assets with the existing orchestrator and manifest, and emit `index.html` with module, CSS, preload and integrity attributes where emitted. Include hashed lazy chunks, WASM, bundled SDK imports and public files. Make the asset base a separate `asset_base_url` setting, defaulting to `./` and allowing a normalized root path such as `/portal/`. Add `api_base_url` via `[tool.vertebra]`, `API_BASE_URL` and `--api-base-url`, with CLI, environment and project configuration precedence in that order. Serialize the chosen value safely into the generated runtime config. Allow an explicit trusted app bootstrap override before the HTTP client is initialized so an existing Tauri bundle can switch API targets and a desktop shell can supply a loopback sidecar address. Serve the same HTML and assets regardless of API endpoint. Require a selected entry when multiple entries are configured. Document Tauri `frontendDist`, relative assets, hash-route reload behavior and static-host path-route fallback. Ship a minimal Tauri configuration example first. Treat `vtb init --template spa` as a separate opt-in scaffolding task if it is needed. [Tauri build configuration](https://v2.tauri.app/reference/config/#buildconfig)
2. Add the boolean `vtb build --standalone --onefile --tauri-sidecar` mode. Derive `<name>` from the project name and validate it as a single basename. Use the resolved `BuildTarget.rust_triple` and generate `<name>-<triple>` or `<name>-<triple>.exe` in the configured build output directory, defaulting to `<project>/src-tauri/binaries/`. Tauri declares `binaries/<name>` in `bundle.externalBin`, with an explicit shell plugin capability for that logical binary and allowed arguments. Validate flag combinations at entry and preserve legacy `--output` file-path behavior in the existing build mode. [Tauri sidecar files and capability configuration](https://v2.tauri.app/develop/sidecar/)
3. Produce a native executable and stage an offline runtime using the target Python build, lock-resolved compatible wheels, application files and matching `vertebra-server`, with integrity checks on fetched artifacts. This work exceeds filename mapping because the released launcher invokes host `python3` and standalone staging does not install target Python or wheels. Keep the host-dependent artifact under the existing onefile mode. Require a reproducible runtime input selection, allow explicit local runtime and wheelhouse inputs for offline/release builds, and fail clearly for missing platform wheels or mismatched server/Python ABI. Reuse the existing standalone source/bootstrap/manifest paths and payload normalization where compatible. Bundle the compressed payload as linked Rust data so code signing can operate on a regular executable. Extract verified payload to an OS user-private directory, reject unsafe archive members, and use a content-keyed cache with atomic publication across concurrent launches. Run the staged interpreter/server with arguments, exit status and process termination propagated to the Tauri caller. Validate executable permissions on Unix and Windows suffix and process behavior when Windows is supported.
4. Start the platform matrix with native `aarch64-apple-darwin` and `x86_64-unknown-linux-gnu` CI smoke. Add native `x86_64-apple-darwin` and `x86_64-pc-windows-msvc` as distinct tasks with the same gate. Publish support as each target passes; reject unvalidated target triples in this mode. A Windows build requires a staged server and wheel set that runs on Windows. Exclude mobile from the sidecar contract. Reuse the same SPA export for mobile frontend packaging where its runtime supports it.

#### Acceptance

- The exported directory loads without a Vertebra backend at both the relative Tauri base and a configured HTTP subpath. A browser verifies SPA navigation, reload, CSS, images/fonts, a lazy chunk and a WASM import. Tests cover config/CLI/env precedence, HTML/runtime-config injection escaping and switching API URLs without changing asset paths. Existing `vtb js build` output remains stable in regression tests.
- A native smoke job builds the sidecar, configures Tauri `externalBin` and shell capability, spawns the artifact with host Python absent from `PATH` and outbound networking disabled, and probes the loopback health endpoint. It confirms exit/kill cleanup, restart, resource availability, and concurrent extraction. A macOS smoke verifies a signed artifact can launch and locate its embedded payload.
- Alias and canonical target spellings produce the same path. Invalid names, incompatible runtime/server triples, malformed archive, and unavailable platform dependencies fail with clear errors and leave prior good outputs usable. Filename resolution tests cover macOS, Linux and Windows independently of native runtime validation. Existing standalone/legacy onefile build tests still pass.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Follow the existing tracked scope. [^upstream-issue]

## 2. Requirements, Concrete Contracts & Architecture

A frontend build produces a directory Tauri can use as `frontendDist` or a static host can serve under a base path. A separate Tauri packaging option produces a native executable compatible with `externalBin` and the same application entrypoint contract as standalone Vertebra.

#### Implementation

1. Add `vtb js build --target static`. Build into a dedicated output directory, resolve the configured frontend entry and emitted assets with the existing orchestrator and manifest, and emit `index.html` with module, CSS, preload and integrity attributes where emitted. Include hashed lazy chunks, WASM, bundled SDK imports and public files. Make the asset base a separate `asset_base_url` setting, defaulting to `./` and allowing a normalized root path such as `/portal/`. Add `api_base_url` via `[tool.vertebra]`, `API_BASE_URL` and `--api-base-url`, with CLI, environment and project configuration precedence in that order. Serialize the chosen value safely into the generated runtime config. Allow an explicit trusted app bootstrap override before the HTTP client is initialized so an existing Tauri bundle can switch API targets and a desktop shell can supply a loopback sidecar address. Serve the same HTML and assets regardless of API endpoint. Require a selected entry when multiple entries are configured. Document Tauri `frontendDist`, relative assets, hash-route reload behavior and static-host path-route fallback. Ship a minimal Tauri configuration example first. Treat `vtb init --template spa` as a separate opt-in scaffolding task if it is needed. [Tauri build configuration](https://v2.tauri.app/reference/config/#buildconfig)
2. Add the boolean `vtb build --standalone --onefile --tauri-sidecar` mode. Derive `<name>` from the project name and validate it as a single basename. Use the resolved `BuildTarget.rust_triple` and generate `<name>-<triple>` or `<name>-<triple>.exe` in the configured build output directory, defaulting to `<project>/src-tauri/binaries/`. Tauri declares `binaries/<name>` in `bundle.externalBin`, with an explicit shell plugin capability for that logical binary and allowed arguments. Validate flag combinations at entry and preserve legacy `--output` file-path behavior in the existing build mode. [Tauri sidecar files and capability configuration](https://v2.tauri.app/develop/sidecar/)
3. Produce a native executable and stage an offline runtime using the target Python build, lock-resolved compatible wheels, application files and matching `vertebra-server`, with integrity checks on fetched artifacts. This work exceeds filename mapping because the released launcher invokes host `python3` and standalone staging does not install target Python or wheels. Keep the host-dependent artifact under the existing onefile mode. Require a reproducible runtime input selection, allow explicit local runtime and wheelhouse inputs for offline/release builds, and fail clearly for missing platform wheels or mismatched server/Python ABI. Reuse the existing standalone source/bootstrap/manifest paths and payload normalization where compatible. Bundle the compressed payload as linked Rust data so code signing can operate on a regular executable. Extract verified payload to an OS user-private directory, reject unsafe archive members, and use a content-keyed cache with atomic publication across concurrent launches. Run the staged interpreter/server with arguments, exit status and process termination propagated to the Tauri caller. Validate executable permissions on Unix and Windows suffix and process behavior when Windows is supported.
4. Start the platform matrix with native `aarch64-apple-darwin` and `x86_64-unknown-linux-gnu` CI smoke. Add native `x86_64-apple-darwin` and `x86_64-pc-windows-msvc` as distinct tasks with the same gate. Publish support as each target passes; reject unvalidated target triples in this mode. A Windows build requires a staged server and wheel set that runs on Windows. Exclude mobile from the sidecar contract. Reuse the same SPA export for mobile frontend packaging where its runtime supports it.

#### Acceptance

- The exported directory loads without a Vertebra backend at both the relative Tauri base and a configured HTTP subpath. A browser verifies SPA navigation, reload, CSS, images/fonts, a lazy chunk and a WASM import. Tests cover config/CLI/env precedence, HTML/runtime-config injection escaping and switching API URLs without changing asset paths. Existing `vtb js build` output remains stable in regression tests.
- A native smoke job builds the sidecar, configures Tauri `externalBin` and shell capability, spawns the artifact with host Python absent from `PATH` and outbound networking disabled, and probes the loopback health endpoint. It confirms exit/kill cleanup, restart, resource availability, and concurrent extraction. A macOS smoke verifies a signed artifact can launch and locate its embedded payload.
- Alias and canonical target spellings produce the same path. Invalid names, incompatible runtime/server triples, malformed archive, and unavailable platform dependencies fail with clear errors and leave prior good outputs usable. Filename resolution tests cover macOS, Linux and Windows independently of native runtime validation. Existing standalone/legacy onefile build tests still pass.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

The native webview guide, packaging domain chapter and frontend architecture chapter describe static export and macOS arm64 sidecar staging.

## 4. Requirement-to-Task Traceability Matrix

- native-webview-platform:ch03-static-tauri:t01 implements Export a static SPA with independent asset and API bases.
- native-webview-platform:ch03-static-tauri:t02 implements Stage an offline runtime for the target Python ABI.
- native-webview-platform:ch03-static-tauri:t03 implements Emit a native target-triple executable for Tauri.
- native-webview-platform:ch03-static-tauri:t04 implements Verify offline native executable and SPA packaging.

## 5. Implementation Plan

- [x] [164849b9] native-webview-platform:ch03-static-tauri:t01 — Export a static SPA with independent asset and API bases (tasks/t01-spa-export.md)
- [x] [a35a5ecb] native-webview-platform:ch03-static-tauri:t02 — Stage an offline runtime for the target Python ABI (tasks/t02-target-runtime-staging.md)
- [x] [dd5e0ab3] native-webview-platform:ch03-static-tauri:t03 — Emit a native target-triple executable for Tauri (tasks/t03-native-sidecar-launcher.md)
- [x] [20f04e21] native-webview-platform:ch03-static-tauri:t04 — Verify offline native executable and SPA packaging (tasks/t04-tauri-platform-smoke.md)

### Chapter Recovery Checkpoint

Run the affected entrypoint tests and lint in the fast gate. Record native platform and browser evidence before closeout.

## 6. Current State & Remaining Plan Snapshot

Use the worksheet state and its declared verification to track the active work.

[^upstream-issue]: [Vertebra #169](https://github.com/cofin/vertebra/issues/169).
