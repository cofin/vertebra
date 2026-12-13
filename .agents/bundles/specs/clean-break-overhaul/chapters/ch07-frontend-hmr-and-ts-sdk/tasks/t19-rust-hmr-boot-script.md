---
type: Task
id: "ch07:t19"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Serve GET and HEAD /__vertebra/hmr-boot.js from Rust hmr.rs in dev mode"
description: "Add the CSP-safe external boot module /__vertebra/hmr-boot.js to the Rust HMR control plane: GET and HEAD return the script that imports initHotReload from /__vertebra/client/hmr/index.js with Cache-Control: no-store and an exact Content-Length, and other methods return 405 with Allow: GET, HEAD."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch07:t18"
read_set:
  - "src/rs/vertebra-http/src/hmr.rs::handle"
  - "src/rs/vertebra-http/src/hmr.rs::handles_path"
  - "src/rs/vertebra-http/src/hmr.rs::method_not_allowed"
  - "src/rs/vertebra-http/src/hmr.rs::status_response"
  - "src/rs/vertebra-http/src/response.rs::handle_with_peer_inner"
  - "src/rs/vertebra-http/tests/it/hmr.rs::spawn_hmr_server"
  - "src/ts/vertebra-client/src/hmr/index.ts::initHotReload"
files:
  - src/rs/vertebra-http/src/hmr.rs
tests:
  - src/rs/vertebra-http/tests/it/hmr.rs
estimated_loc: 125
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6be10342
sources:
  - id: http-hmr
    resource: "repo:src/rs/vertebra-http/src/hmr.rs::handle"
    title: "Rust ingress HMR request router"
  - id: http-response
    resource: "repo:src/rs/vertebra-http/src/response.rs::handle_with_peer_inner"
    title: "Dev-mode branch that hands HMR paths to hmr::handle"
  - id: ts-hmr
    resource: "repo:src/ts/vertebra-client/src/hmr/index.ts::initHotReload"
    title: "Explicit HMR connect entry point"
tags:
  - rust
  - hmr
  - http-ingress
  - csp
---

# Task ch07:t19 — Serve `GET` and `HEAD` `/__vertebra/hmr-boot.js` from Rust `hmr.rs` in dev mode

## Objective & Scope Boundary

`src/ts/vertebra-client/src/hmr/index.ts` has no import side effect: a page connects to HMR only when it calls `initHotReload()`[^ts-hmr]. The Rust HMR control plane in `src/rs/vertebra-http/src/hmr.rs`[^http-hmr] serves `/__vertebra/hmr` and `/__vertebra/hmr/signal` and has no script a page can load to make that call.

This task adds `GET|HEAD /__vertebra/hmr-boot.js`. The body is an external ES module that imports `initHotReload` from `/__vertebra/client/hmr/index.js` and calls it, so a page under `script-src 'self'` needs no inline script. The Python `DevMiddleware` serves the same path with the same headers (`ch07:t03`); the Rust handler answers first whenever the Rust server runs with `dev_mode`, because `handle_with_peer_inner` checks `hmr::is_hmr_path` before any other routing[^http-response].

Out of scope: `src/rs/vertebra-http/src/response.rs` (no edit needed) and serving `/__vertebra/client/*` assets.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/hmr.rs::handle` — the `(method, path)` match to extend.
- `src/rs/vertebra-http/src/hmr.rs::handles_path` — the path predicate behind `is_hmr_path`.
- `src/rs/vertebra-http/src/hmr.rs::method_not_allowed` — `fn method_not_allowed(allow: &'static str) -> HyperResponse`.
- `src/rs/vertebra-http/src/hmr.rs::status_response` — the header-building pattern (`build_response`, `headers_mut().insert`).
- `src/rs/vertebra-http/src/response.rs::handle_with_peer_inner` — the `state.config.dev_mode && hmr::is_hmr_path(...)` branch.
- `src/rs/vertebra-http/tests/it/hmr.rs::spawn_hmr_server` — `spawn_hmr_server(dev_mode)` and `http_client()`.
- `src/ts/vertebra-client/src/hmr/index.ts::initHotReload` — the exported function the boot module calls.

## Contracts & Edge Cases

Edits in `src/rs/vertebra-http/src/hmr.rs`:

- Add constants below `HMR_SIGNAL_PATH`:
  ```rust
  pub const HMR_BOOT_PATH: &str = "/__vertebra/hmr-boot.js";
  const HMR_BOOT_SCRIPT: &[u8] =
      b"import { initHotReload } from \"/__vertebra/client/hmr/index.js\";\ninitHotReload();\n";
  ```
- `handles_path` matches `HMR_PATH | HMR_SIGNAL_PATH | HMR_BOOT_PATH`.
- `handle` adds three arms before the `_ => not_found()` arm:
  ```rust
  (&Method::GET, HMR_BOOT_PATH) => boot_script_response(false),
  (&Method::HEAD, HMR_BOOT_PATH) => boot_script_response(true),
  (_, HMR_BOOT_PATH) => method_not_allowed("GET, HEAD"),
  ```
- Add `fn boot_script_response(head_only: bool) -> HyperResponse`:
  - Status `200 OK`.
  - `Content-Type: application/javascript; charset=utf-8`.
  - `Cache-Control: no-store`.
  - `Content-Length: HMR_BOOT_SCRIPT.len()` set with `HeaderValue::from(HMR_BOOT_SCRIPT.len())`.
  - Body `Bytes::new()` when `head_only` is `true`, else `Bytes::from_static(HMR_BOOT_SCRIPT)`.

Edge cases:

- Outside dev mode the path falls through to normal routing and returns `404`.
- `HEAD` returns the same headers as `GET`, including the full `Content-Length`, with an empty body.
- `POST`, `PUT`, and `DELETE` return `405` with `Allow: GET, HEAD` and the body `Method Not Allowed`.
- The script bytes are identical to `_HMR_BOOT_SCRIPT` in `src/py/vertebra/framework/dev.py` after `ch07:t03`.

## Test Matrix

| Case | Location | Expected Outcome |
| --- | --- | --- |
| `boot_script_response_serves_module_with_no_store` | `tests` module in `hmr.rs` | `boot_script_response(false)`: status `200`, `Content-Type: application/javascript; charset=utf-8`, `Cache-Control: no-store`, `Content-Length` equal to the body length, body equal to `import { initHotReload } from "/__vertebra/client/hmr/index.js";\ninitHotReload();\n` |
| `boot_script_response_head_keeps_length_with_empty_body` | `tests` module in `hmr.rs` | `boot_script_response(true)`: same status and headers, empty body |
| `method_not_allowed_sets_status_allow_header_and_body` (existing) | `tests` module in `hmr.rs` | The `allow` list in the loop becomes `["GET", "POST", "GET, HEAD"]` |
| `test_hmr_boot_script_get_returns_module` | `tests/it/hmr.rs` | Dev mode `GET /__vertebra/hmr-boot.js`: `200`, JS content type, `cache-control: no-store`, body contains `initHotReload();` and `/__vertebra/client/hmr/index.js` |
| `test_hmr_boot_script_head_returns_headers_only` | `tests/it/hmr.rs` | Dev mode `HEAD`: `200`, `content-length` equal to the `GET` body length, empty body |
| `test_hmr_boot_script_rejects_other_methods` | `tests/it/hmr.rs` | Dev mode `POST`: `405` with `allow: GET, HEAD` |
| `test_hmr_boot_script_is_disabled_outside_dev_mode` | `tests/it/hmr.rs` | `spawn_hmr_server(false)` then `GET`: `404` |

The integration tests use `http_client().get(...)`, `.head(...)`, and `.post(...)` against `format!("http://{addr}/__vertebra/hmr-boot.js")`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http hmr -q
```

## Acceptance Criteria

- With `dev_mode` set, `GET /__vertebra/hmr-boot.js` returns the boot module with `Cache-Control: no-store` and an exact `Content-Length`, and `HEAD` returns the same headers with an empty body.
- Other methods on the path return `405` with `Allow: GET, HEAD`, and the path returns `404` outside dev mode.
- `cargo fmt --check`, `cargo clippy -p vertebra-http --all-targets -- -D warnings`, and `cargo test -p vertebra-http hmr` pass.

The boot module imports the wheel SDK. Rust dev mode serves JS files from the explicit VERTEBRA_DEV_CLIENT_DIR set by the CLI. Validate path containment, method and metadata. Verify the entry and its imported chunks.
