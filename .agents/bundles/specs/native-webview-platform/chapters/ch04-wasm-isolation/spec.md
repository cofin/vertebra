---
type: Spec
flow_id: native-webview-platform
title: WASM delivery and scoped cross-origin isolation
description: WASM delivery and scoped cross-origin isolation.
status: stable
state: completed
planning_quality: standard
plan_revision: 1
plan_commit: f0075cc4
planning_status: complete
has_chapters: false
chapter_id: ch04-wasm-isolation
parent_flow: native-webview-platform
depends_on_chapters: []
current_task: null
generated: {by: flow/0.35.0, at: "2026-11-29T00:07:20.489060+00:00"}
sources:
  - id: upstream-issue
    resource: https://github.com/cofin/vertebra/issues/170
    title: Vertebra issue 170
tags: [native-webview, platform]
last_reviewed_commit: 4a66a64f
---
# WASM delivery and scoped cross-origin isolation

<!-- truth: start -->
A project serving threaded WASM can opt in to cross-origin isolation on the controlled frontend mount. Vertebra already serves `application/wasm`. Existing MIME behavior is part of the regression suite and the default deployment keeps its current headers.

#### Implementation

1. Add a shared `cross_origin_isolation: Literal["off", "require-corp", "credentialless"] = "off"` config on `App` and wire it through `vtb dev`, `vtb run`, and static serving. In the scoped frontend, emit `Cross-Origin-Opener-Policy: same-origin` on documents and `Cross-Origin-Embedder-Policy` matching the selected mode on documents and worker scripts. Apply `Cross-Origin-Resource-Policy: same-origin` to private assets covered by the opt-in mount and document explicitly shared asset mounts. Describe `credentialless` credential stripping, and use `require-corp` in the broadly portable example. Apply the policy on the app's HTML fallback, direct static HTML and intended worker paths, including conditional responses. Validate the configured scope and apply a single policy source at the serving boundary. Define conflict handling for proxied dev headers so duplicates cannot silently break isolation. Keep unrelated APIs, auth callbacks and mounts outside the default opted-in scope. [HTML cross-origin policies](https://html.spec.whatwg.org/multipage/browsers.html#cross-origin-opener-policies), [embedder policy](https://html.spec.whatwg.org/multipage/browsers.html#cross-origin-embedder-policies)
2. Verify or correct `.wasm` MIME in native Rust static delivery, Python routes, and the development middleware/proxy. Preserve the original asset suffix for compressed variants. Emit referenced `.wasm` assets through normal dev and production manifest/hash handling so imports, workers and public files resolve deterministically. Add `WASMClient.instantiateStreaming(response)` using `WebAssembly.instantiateStreaming` for an eligible successful response and `instantiateBytes` when streaming is unavailable or the MIME makes it ineligible. Reuse the existing imported/exported memory size checks and preserve network, compilation, linking and execution errors. Ensure fallback uses the response body once without a second request. Document CORS/CORP requirements for embedded third-party resources, HMR checks, and deployment examples. For assets served by a Tauri webview, document equivalent `app.security.headers` and verify results per WebView platform. Treat the measured `crossOriginIsolated` capability as the criterion for a threaded WASM example. Treat `isSecureContext` and adapter/device availability as separate WebGPU conditions. [WASM streaming API](https://www.w3.org/TR/wasm-web-api-2/), [Tauri response headers](https://v2.tauri.app/reference/config/#headers-1), [WebGPU](https://www.w3.org/TR/webgpu/)

#### Acceptance

- With opt-in enabled, a browser fixture loads through dev and native static-serving entrypoints, asserts `crossOriginIsolated`, shares a `SharedArrayBuffer` with a worker and instantiates a hashed WASM asset through `WASMClient.instantiateStreaming`. SDK tests cover unsupported streaming, fallback MIME, existing memory checks, and failed fetch, compile and link behavior. Both isolation modes have exact header unit tests, with browser acceptance for each advertised runtime. Response tests cover `HEAD`, a conditional `304`, and uncompressed plus whichever precompressed WASM variants the current route supports.
- Without opt-in, default headers and normal behavior are preserved. Conflicting proxy configuration is diagnosed and unrelated app routes remain outside the scope. The fixture exercises a permitted CORS/CORP subresource and an unpermitted cross-origin subresource.
- Documentation explains how to enable Tauri-owned headers and how to check capability at runtime. A WebGPU example handles secure contexts with no graphics adapter and runs a basic compute task on CI hardware where available.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Follow the existing tracked scope. [^upstream-issue]

## 2. Requirements, Concrete Contracts & Architecture

A project serving threaded WASM can opt in to cross-origin isolation on the controlled frontend mount. Vertebra already serves `application/wasm`. Existing MIME behavior is part of the regression suite and the default deployment keeps its current headers.

#### Implementation

1. Add a shared `cross_origin_isolation: Literal["off", "require-corp", "credentialless"] = "off"` config on `App` and wire it through `vtb dev`, `vtb run`, and static serving. In the scoped frontend, emit `Cross-Origin-Opener-Policy: same-origin` on documents and `Cross-Origin-Embedder-Policy` matching the selected mode on documents and worker scripts. Apply `Cross-Origin-Resource-Policy: same-origin` to private assets covered by the opt-in mount and document explicitly shared asset mounts. Describe `credentialless` credential stripping, and use `require-corp` in the broadly portable example. Apply the policy on the app's HTML fallback, direct static HTML and intended worker paths, including conditional responses. Validate the configured scope and apply a single policy source at the serving boundary. Define conflict handling for proxied dev headers so duplicates cannot silently break isolation. Keep unrelated APIs, auth callbacks and mounts outside the default opted-in scope. [HTML cross-origin policies](https://html.spec.whatwg.org/multipage/browsers.html#cross-origin-opener-policies), [embedder policy](https://html.spec.whatwg.org/multipage/browsers.html#cross-origin-embedder-policies)
2. Verify or correct `.wasm` MIME in native Rust static delivery, Python routes, and the development middleware/proxy. Preserve the original asset suffix for compressed variants. Emit referenced `.wasm` assets through normal dev and production manifest/hash handling so imports, workers and public files resolve deterministically. Add `WASMClient.instantiateStreaming(response)` using `WebAssembly.instantiateStreaming` for an eligible successful response and `instantiateBytes` when streaming is unavailable or the MIME makes it ineligible. Reuse the existing imported/exported memory size checks and preserve network, compilation, linking and execution errors. Ensure fallback uses the response body once without a second request. Document CORS/CORP requirements for embedded third-party resources, HMR checks, and deployment examples. For assets served by a Tauri webview, document equivalent `app.security.headers` and verify results per WebView platform. Treat the measured `crossOriginIsolated` capability as the criterion for a threaded WASM example. Treat `isSecureContext` and adapter/device availability as separate WebGPU conditions. [WASM streaming API](https://www.w3.org/TR/wasm-web-api-2/), [Tauri response headers](https://v2.tauri.app/reference/config/#headers-1), [WebGPU](https://www.w3.org/TR/webgpu/)

#### Acceptance

- With opt-in enabled, a browser fixture loads through dev and native static-serving entrypoints, asserts `crossOriginIsolated`, shares a `SharedArrayBuffer` with a worker and instantiates a hashed WASM asset through `WASMClient.instantiateStreaming`. SDK tests cover unsupported streaming, fallback MIME, existing memory checks, and failed fetch, compile and link behavior. Both isolation modes have exact header unit tests, with browser acceptance for each advertised runtime. Response tests cover `HEAD`, a conditional `304`, and uncompressed plus whichever precompressed WASM variants the current route supports.
- Without opt-in, default headers and normal behavior are preserved. Conflicting proxy configuration is diagnosed and unrelated app routes remain outside the scope. The fixture exercises a permitted CORS/CORP subresource and an unpermitted cross-origin subresource.
- Documentation explains how to enable Tauri-owned headers and how to check capability at runtime. A WebGPU example handles secure contexts with no graphics adapter and runs a basic compute task on CI hardware where available.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

The frontend guide, WASM domain chapter and test matrix describe isolation headers, streaming Wasm, Chromium worker tests and independent WebGPU capability checks.

## 4. Requirement-to-Task Traceability Matrix

- native-webview-platform:ch04-wasm-isolation:t01 implements Apply scoped COOP, COEP and CORP for threaded WASM.
- native-webview-platform:ch04-wasm-isolation:t02 implements Preserve WASM asset delivery through development and static builds.
- native-webview-platform:ch04-wasm-isolation:t03 implements Instantiate WebAssembly through the client streaming API.
- native-webview-platform:ch04-wasm-isolation:t04 implements Verify cross-origin isolation and a threaded worker.

## 5. Implementation Plan

- [x] [0333f76a] native-webview-platform:ch04-wasm-isolation:t01 — Apply scoped COOP, COEP and CORP for threaded WASM (tasks/t01-isolation-policy.md)
- [x] [3e0f9ec3] native-webview-platform:ch04-wasm-isolation:t02 — Preserve WASM asset delivery through development and static builds (tasks/t02-dev-static-wasm-assets.md)
- [x] [8e36913a] native-webview-platform:ch04-wasm-isolation:t03 — Instantiate WebAssembly through the client streaming API (tasks/t03-streaming-sdk.md)
- [x] [4a66a64f] native-webview-platform:ch04-wasm-isolation:t04 — Verify cross-origin isolation and a threaded worker (tasks/t04-browser-conformance.md)

### Chapter Recovery Checkpoint

Run the affected entrypoint tests and lint in the fast gate. Record native platform and browser evidence before closeout.

## 6. Current State & Remaining Plan Snapshot

Use the worksheet state and its declared verification to track the active work.

[^upstream-issue]: [Vertebra #170](https://github.com/cofin/vertebra/issues/170).
