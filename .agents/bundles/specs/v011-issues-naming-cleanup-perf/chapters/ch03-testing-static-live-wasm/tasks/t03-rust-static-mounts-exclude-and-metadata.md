---
type: Task
id: "ch03-testing-static-live-wasm:t03"
chapter_id: ch03-testing-static-live-wasm
title: "Rust static mount exclude_prefixes, cache/compression options, SPA fallback parity, and protected metadata blocking in vertebra-http"
description: "Wire exclude_prefixes, precompressed, and max-age fields onto StaticMountConfig and StaticAssetMount, align non-html_mode root and SPA fallback routing with Python, and block tauri.conf.json and .vertebra subpaths."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/config.rs:25-36"
  - "src/rs/vertebra-http/src/config.rs:1172-1213"
  - "src/rs/vertebra-http/src/server.rs:59-125"
  - "src/rs/vertebra-http/src/assets.rs:209-248"
  - "src/rs/vertebra-http/src/assets.rs:950-975"
  - "src/rs/vertebra-http/src/assets.rs:1178-1200"
  - "src/rs/vertebra-http/src/assets.rs:1376-1410"
  - "src/rs/vertebra-http/src/assets.rs:1460-1522"
  - "src/rs/vertebra-http/src/assets.rs:1622-1640"
  - "src/rs/vertebra-http/src/response.rs:267-298"
  - "src/rs/vertebra-http/src/response.rs:640-686"
  - "src/rs/vertebra-http/src/response.rs:1200-1235"
  - "src/rs/vertebra-http/src/response.rs:2467-2510"
  - "src/rs/vertebra-http/tests/it/server.rs:520-536"
files:
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/response.rs
tests:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/server.rs
estimated_loc: 220
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-http-config
    resource: src/rs/vertebra-http/src/config.rs
    title: "Rust StaticMountConfig schema"
  - id: src-http-server
    resource: src/rs/vertebra-http/src/server.rs
    title: "Rust StaticAssetMount compilation and path matching"
  - id: src-http-assets
    resource: src/rs/vertebra-http/src/assets.rs
    title: "Rust is_protected_build_metadata and asset serving"
  - id: src-http-response
    resource: src/rs/vertebra-http/src/response.rs
    title: "Rust try_intercept_static_mounts and handle_buffered tests"
  - id: src-http-it-server
    resource: src/rs/vertebra-http/tests/it/server.rs
    title: "Rust integration server static mount test harness"
tags:
  - rust
  - http
  - static-files
  - security
completed_at: 2026-12-09T22:16:38Z
blocked_reason: null
---

# Task t03 — Rust Static Mount `exclude_prefixes` and Protected Metadata Blocking

## Objective & Scope Boundary

Add segment-boundary `exclude_prefixes`, `precompressed`, `immutable_max_age_secs`, and `default_max_age_secs` to `StaticMountConfig` [^src-http-config] and `StaticAssetMount` [^src-http-server]. Align `try_intercept_static_mounts` [^src-http-response] and `assets.rs` [^src-http-assets] so non-`html_mode` mounts never serve disk `index.html` on root, all `html_mode` mounts check `resolve_route` and `accepts_spa_fallback`, and trailing-slash routes match Python normalization. Extend `is_protected_build_metadata` to block `tauri.conf.json` and any `.vertebra` path segment, and keep the integration test harness [^src-http-it-server] compiling.

Out of scope for this task: Python static plugins (`t04`–`t06`) and `assets.rs` `PathBuf` caching optimizations (`ch06`).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/config.rs:25-36` — `StaticMountConfig` struct definition.
- `src/rs/vertebra-http/src/config.rs:1172-1213` — offload JSON deserialization test for `static_mounts`.
- `src/rs/vertebra-http/src/server.rs:59-125` — `StaticAssetMount`, `from_config`, and `match_relative_path`.
- `src/rs/vertebra-http/src/assets.rs:209-248` — `StaticAssetServeConfig` fields and defaults.
- `src/rs/vertebra-http/src/assets.rs:950-975` — `serve_static_representation` leading-slash trimming and metadata check.
- `src/rs/vertebra-http/src/assets.rs:1178-1200` — `select_indexed` root-to-`index.html` resolution.
- `src/rs/vertebra-http/src/assets.rs:1376-1410` — `resolve_live` root-to-`index.html` resolution.
- `src/rs/vertebra-http/src/assets.rs:1460-1522` — `strip_compression_suffixes` and `is_protected_build_metadata`.
- `src/rs/vertebra-http/src/assets.rs:1622-1640` — `mime_for_path` verifying `.wasm` -> `application/wasm`.
- `src/rs/vertebra-http/src/response.rs:267-298` — `accepts_spa_fallback` extension, `Sec-Fetch-Dest`, and `Accept` rules.
- `src/rs/vertebra-http/src/response.rs:640-686` — `try_intercept_static_mounts` and `allow_spa_fallback`.
- `src/rs/vertebra-http/src/response.rs:1200-1235` — `handle_request` ordering of static mounts and `resolve_route`.
- `src/rs/vertebra-http/src/response.rs:2467-2510` — `handle_buffered` static mount integration test harness.
- `src/rs/vertebra-http/tests/it/server.rs:520-536` — explicit `StaticMountConfig` struct literal.

## Symbol & Signature Contracts

### `src/rs/vertebra-http/src/config.rs`

- Add fields to `StaticMountConfig` (keeping `#[serde(default)]`):
  - `pub exclude_prefixes: Vec<String>`
  - `pub precompressed: bool`
  - `pub immutable_max_age_secs: u64`
  - `pub default_max_age_secs: u64`
- Replace `#[derive(Default)]` on `StaticMountConfig` with an explicit `impl Default for StaticMountConfig` setting `precompressed: true`, `immutable_max_age_secs: 31_536_000`, `default_max_age_secs: 0`, empty `exclude_prefixes`, and empty or `false` defaults for existing fields. This ensures omitted JSON fields and struct update syntax preserve the expected defaults.

### `src/rs/vertebra-http/src/server.rs`

- Add `pub html_mode: bool` and `pub exclude_prefixes: Vec<String>` to `StaticAssetMount`.
- In `StaticAssetMount.from_config(cfg, dev_mode)`:
  - Normalize each entry in `cfg.exclude_prefixes`: trim whitespace, ignore empty entries, keep `"/"` as `"/"`, and otherwise trim leading/trailing `'/'` into `"/{trimmed}"`.
  - Wire `spa_fallback: cfg.html_mode`, `follow_symlinks: cfg.follow_symlinks`, `precompressed: cfg.precompressed`, `immutable_max_age_secs: cfg.immutable_max_age_secs`, and `default_max_age_secs: cfg.default_max_age_secs` into `StaticAssetServeConfig`.
  - Store `html_mode: cfg.html_mode` and the normalized `exclude_prefixes` on `Self`.
- Add method on `StaticAssetMount`:
  - `#[inline] pub fn is_excluded(&self, req_path: &str) -> bool`: return `true` when any normalized prefix equals `"/"`, equals `req_path`, or is followed by `'/'` via `req_path.strip_prefix(prefix.as_str()).is_some_and(|rest| rest.starts_with('/'))`.
- In `StaticAssetMount.match_relative_path`:
  - Check `if self.is_excluded(req_path) { return None; }` before prefix matching so `try_intercept_static_mounts` skips excluded paths automatically.

### `src/rs/vertebra-http/src/assets.rs`

- In `serve_static_representation` (`src/rs/vertebra-http/src/assets.rs:958`):
  - Replace `path.trim_start_matches('/')` with `path.trim_matches('/')` so trailing-slash routes like `/dashboard/` do not produce empty trailing segments and match Python `path.strip("/")`.
- In `select_indexed` (`src/rs/vertebra-http/src/assets.rs:1186-1195`) and `resolve_live` (`src/rs/vertebra-http/src/assets.rs:1390-1405`):
  - When `clean.is_empty()`: resolve `"index.html"` only when `self.config.spa_fallback && allow_spa_fallback` (`allow_spa_fallback` in `resolve_live`, which already incorporates `self.config.spa_fallback`). Otherwise return `None` so non-`html_mode` mounts never serve disk `index.html` on root and registered `@get("/")` routes always win.
- In `is_protected_build_metadata(clean_path: &str) -> bool`:
  - Trim leading and trailing `'/'` (`let clean_path = clean_path.trim_matches('/');`) before checking `clean_path.is_empty()` and splitting on `'/'`. Internal double slashes like `"a//b"` still yield an empty segment and return `true`.
  - Add `"tauri.conf.json"` to `const PROTECTED: &[&str]`.
  - Inside the `clean_path.split('/')` loop, return `true` immediately when `segment.eq_ignore_ascii_case(".vertebra")` (blocking `.vertebra`, `.vertebra/anything`, `nested/.vertebra/state.json`, and `.vertebra/importmap.json.gz`).
  - Keep existing checks for NUL bytes, backslashes, Windows drive letters, `.` / `..` segments, colons, Windows reserved device names, and compression suffix stripping (`.zst`, `.br`, `.gz`).

### `src/rs/vertebra-http/src/response.rs`

- In `try_intercept_static_mounts` (`src/rs/vertebra-http/src/response.rs:647-663`):
  - Check `resolve_route` for every `html_mode` mount (not only `mount.path_prefix == "/"`) and require `accepts_spa_fallback(rel_path, &parts.headers)`:
    ```rust
    let allow_spa_fallback = mount.html_mode
        && accepts_spa_fallback(rel_path, &parts.headers)
        && matches!(
            cached_route.get_or_insert_with(|| resolve_route(
                state,
                &parts.method,
                req_path
            )),
            RouteResolution::NotFound
        );
    ```
- Update existing test `static_mount_conflicts_use_one_scoped_policy_and_leave_default_headers_unchanged` (`src/rs/vertebra-http/src/response.rs:2471-2476`) to set `html_mode: true` explicitly since it verifies `index.html` serving on `/site`.

### `src/rs/vertebra-http/tests/it/server.rs`

- Update the `StaticMountConfig` literal at `src/rs/vertebra-http/tests/it/server.rs:525-532` to add the struct update default tail (`StaticMountConfig.default`) so integration tests compile with the new fields.

## Edge Cases & Error Semantics

- **Segment boundary on `exclude_prefixes`**: `exclude_prefixes: ["/api"]` excludes `"/api"`, `"/api/"`, and `"/api/users"`, while allowing `"/apiv2"`, `"/apiv2/dashboard"`, and `"/api-docs"`.
- **Non-root SPA route precedence**: A registered route `@get("/app/api/ping")` wins over an `html_mode: true` mount at `"/app"` because `try_intercept_static_mounts` checks `resolve_route` for every `html_mode` mount.
- **SPA Accept and extension filtering**: Missing extensioned assets (`/assets/missing.js`) and requests with `Accept: application/json` or `Accept: */*` return `404` instead of `index.html`.
- **Trailing-slash parity**: `/dashboard/` with `Accept: text/html` trims trailing `'/'`, passes `is_protected_build_metadata`, and triggers SPA fallback cleanly.
- **Non-`html_mode` root bypass**: When `html_mode` is `false` (static files or dynamic manifest shells), `GET /` never serves disk `index.html` and passes through to route resolution.
- **Metadata case and compression**: `"TAURI.CONF.JSON"`, `"sub/tauri.conf.json.br"`, `".VERTEBRA/ownership.json"`, and `".vertebra/foo.zst"` all return `true` from `is_protected_build_metadata` and never trigger SPA fallback.
- **Backward JSON compatibility**: Offload payloads omitting `exclude_prefixes`, `precompressed`, `immutable_max_age_secs`, or `default_max_age_secs` deserialize with defaults `[]`, `true`, `31_536_000`, and `0`.
- **Clippy compliance**: No `.unwrap()` or `.expect()` in non-test production code; keep `cargo clippy -- -D warnings` clean.

## Public-Seam Test Blueprint

1. In `src/rs/vertebra-http/src/config.rs` (`#[cfg(test)]`): verify `ServerConfig.apply_offload_json` parses `exclude_prefixes`, `precompressed: false`, `immutable_max_age_secs`, and `default_max_age_secs`, and applies defaults (`[]`, `true`, `31_536_000`, `0`) when omitted.
2. In `src/rs/vertebra-http/src/server.rs` (`#[cfg(test)]`): verify `StaticAssetMount.match_relative_path` excludes `/api` and `/api/v1`, allows `/apiv2`, and normalizes `/api/` and `api`.
3. In `src/rs/vertebra-http/src/assets.rs` (`#[cfg(test)]`): verify `is_protected_build_metadata` blocks `tauri.conf.json`, `sub/tauri.conf.json.gz`, `.vertebra/foo.json`, `nested/.vertebra/bar`, and `.VERTEBRA/x`, allows `assets/app-12345678.wasm` and `/dashboard/`, and verify a `spa_fallback: false` manager returns `None` for `/` even when `index.html` exists on disk.
4. In `src/rs/vertebra-http/src/response.rs` (`#[cfg(test)]`): add async Tokio tests via `handle_buffered` covering both disk-SPA and dynamic-shell offload contracts:
   - **Disk SPA (`html_mode: true`)** at `/` and `/app` with `exclude_prefixes: ["/api"]` and registered route `GET /app/api/ping`:
     - serves `index.html` on `/`, `/dashboard`, `/dashboard/`, and `/apiv2/page` (with `Accept: text/html`),
     - returns `404` for `/api/missing`, `/assets/missing.js`, `/dashboard` with `Accept: application/json`, `/dashboard` with `Accept: */*`, `/tauri.conf.json`, and `/.vertebra/secret.json`,
     - lets `GET /app/api/ping` bypass SPA fallback and reach the registered route,
     - serves `/module.wasm` with `content-type: application/wasm` and honors non-default `precompressed: false`, `immutable_max_age_secs`, and `default_max_age_secs`.
   - **Dynamic-shell offload (`html_mode: false`, `exclude_prefixes: ["/index.html", "/api"]`)** with `index.html` and `assets/app-12345678.js` on disk plus registered fallback routes `GET /` and `GET /*spa_path`:
     - serves `/assets/app-12345678.js` directly in Rust without dispatching to the worker,
     - skips disk `index.html` on `GET /`, `GET /index.html`, and `GET /dashboard` and dispatches them through `resolve_route` to the registered fallback route.
5. In `src/rs/vertebra-http/tests/it/server.rs`: verify the existing `test_server_executes_rust_cors_compression_and_static_mounts` compiles and passes with the updated `StaticMountConfig` initializer.

## Verification

Run targeted `vertebra-http` tests and clippy without touching `/dev/shm/*vertebra*`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
```

## Acceptance Criteria

- [ ] `StaticMountConfig` deserializes `exclude_prefixes`, `precompressed`, `immutable_max_age_secs`, and `default_max_age_secs` with explicit defaults, and `StaticAssetMount` wires all four into `StaticAssetServeConfig`.
- [ ] `is_protected_build_metadata` blocks `tauri.conf.json` and all `.vertebra/` subpaths regardless of case or compression suffix while matching Python trailing-slash normalization on `/dashboard/`.
- [ ] `try_intercept_static_mounts` checks `resolve_route` and `accepts_spa_fallback` for every `html_mode` mount, and non-`html_mode` mounts never serve disk `index.html` on root.
- [ ] Both disk-SPA and dynamic-shell `response.rs` tests and `tests/it/server.rs` pass under `cargo test -p vertebra-http` and `cargo clippy --all-targets`.

## Notes & Discoveries

- `response.rs` calls `mount.match_relative_path(req_path)` inside `try_intercept_static_mounts`, so enforcing `self.is_excluded(req_path)` inside `match_relative_path` covers both production interception and unit callers uniformly.
- Using explicit `impl Default for StaticMountConfig` avoids deriving `precompressed: false` and `immutable_max_age_secs: 0` when JSON omits those keys.

[^src-http-config]: `src/rs/vertebra-http/src/config.rs` — Rust StaticMountConfig schema.
[^src-http-server]: `src/rs/vertebra-http/src/server.rs` — Rust StaticAssetMount compilation and path matching.
[^src-http-assets]: `src/rs/vertebra-http/src/assets.rs` — Rust is_protected_build_metadata and asset serving.
[^src-http-response]: `src/rs/vertebra-http/src/response.rs` — Rust try_intercept_static_mounts and handle_buffered tests.
[^src-http-it-server]: `src/rs/vertebra-http/tests/it/server.rs` — Rust integration server static mount test harness.
