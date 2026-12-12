---
type: Task
id: "ch01:t11"
chapter_id: ch01-wire-routing-discovery
title: "Expose PyO3 Router and SHM discovery publish/withdraw bindings in vertebra-py"
description: "Create vertebra-py/src/router.rs wrapping vertebra_core::router::Router, upgrade vertebra-py/src/discovery.rs off encode_shm_discovery_frame onto SHM inline/overflow publish and discovery_withdraw (#347, #348), and register all new bindings in vertebra-py/src/lib.rs."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t08"
read_set:
  - "src/rs/vertebra-py/src/discovery.rs:1-74"
  - "src/rs/vertebra-py/src/lib.rs:1-210"
  - "src/rs/vertebra-core/src/router.rs:1-134"
  - "src/rs/vertebra-core/src/bridge.rs:180-260"
files:
  - src/rs/vertebra-py/src/router.rs
  - src/rs/vertebra-py/src/discovery.rs
  - src/rs/vertebra-py/src/lib.rs
tests:
  - src/rs/vertebra-py/src/router.rs
  - src/rs/vertebra-py/src/discovery.rs
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: core-router
    resource: "repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path"
    title: "Shared Rust matchit Router"
  - id: py-discovery
    resource: "repo:src/rs/vertebra-py/src/discovery.rs::discovery_publish"
    title: "PyO3 discovery publish and withdraw bindings"
tags:
  - pyo3
  - router
  - matchit
  - discovery
  - rust
completed_at: 2026-12-12T22:29:56Z
blocked_reason: null
---

# Task ch01:t11 — Expose PyO3 Router and SHM discovery publish/withdraw bindings in vertebra-py

## Objective & Scope Boundary

Expose the shared `vertebra_core::router::Router` and complete discovery publish/withdraw bindings to Python inside `vertebra._vertebra`:

1. Create `src/rs/vertebra-py/src/router.rs` exposing `Router`, `RouteMatchResult`, `normalize_request_path`, and `DISCOVERY_HANDLER_ID` so Python (`TestClient`, `MountedAppRunner`) uses the exact same `matchit` radix router, Litestar path normalization (`#356`), and parameterized mount logic (`#349`) as Rust ingress[^core-router].
2. Upgrade `src/rs/vertebra-py/src/discovery.rs` (removing its `encode_shm_discovery_frame` import so `ch01:t09` can delete the legacy codec) so `discovery_publish` sends full SHM publish frames (inline `0x02` when within `CHAN_MAX_PAYLOAD_BYTES`, else `"ds"` SHM overflow `0x03`), and add `discovery_withdraw(path, etag="") -> bool` working across both embedded `BatchBridge` and SHM broker channels (`#347`, `#348`)[^py-discovery].
3. Register `router::PyRouter`, `router::PyRouteMatchResult`, `router::normalize_request_path_py`, `DISCOVERY_HANDLER_ID`, `MOUNT_HANDLER_BASE`, and `discovery::discovery_withdraw` in `src/rs/vertebra-py/src/lib.rs` (keeping legacy submit functions intact until `ch01:t19`).

Verify via `cargo check` / `cargo clippy` here; the serialized `_vertebra` build runs in `ch01:t13`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/discovery.rs:1-74` — current `discovery_publish` implementation for embedded and SHM (currently importing `encode_shm_discovery_frame` at line 7).
- `src/rs/vertebra-py/src/lib.rs:1-210` — module declarations, `#[pymodule]` registration, exported constants.
- `src/rs/vertebra-core/src/router.rs:1-134` — `Router`, `RouteMatch`, `RouteResolution::{Matched, NotFound, MethodNotAllowed}`, `normalize_request_path`, `DISCOVERY_HANDLER_ID`, `MOUNT_HANDLER_BASE` (expanded by `ch01:t02`).
- `src/rs/vertebra-core/src/bridge.rs:180-260` — `DiscoveryEvent`, `encode_shm_discovery_publish`, `encode_shm_discovery_publish_overflow`, `encode_shm_discovery_withdraw`.

## Symbol & Signature Contracts

### `src/rs/vertebra-py/src/router.rs` (new file)

- `#[pyclass(frozen, name = "RouteMatchResult")] pub struct PyRouteMatchResult`:
  - `#[pyo3(get)] pub kind: &'static str` — `"found"`, `"method_not_allowed"`, or `"not_found"`.
  - `#[pyo3(get)] pub handler_id: Option<u64>` — matched route ID or `MOUNT_HANDLER_BASE | mount_idx` when `kind == "found"`.
  - `#[pyo3(get)] pub is_mount: bool` — `true` when `handler_id >= MOUNT_HANDLER_BASE`.
  - `#[pyo3(get)] pub mount_index: Option<usize>` — `(handler_id - MOUNT_HANDLER_BASE) as usize` when `is_mount`.
  - `#[pyo3(get)] pub matched_prefix_len: Option<usize>` — concrete normalized prefix byte length when `is_mount`.
  - `#[pyo3(get)] pub params: Vec<(String, String)>` — extracted route or parameterized-mount `(name, value)` pairs.
  - `#[pyo3(get)] pub allowed_methods: Vec<String>` — populated when `kind == "method_not_allowed"`.
- `#[pyclass(name = "Router")] pub struct PyRouter` (thread-safe / free-threaded safe via `std::sync::RwLock<vertebra_core::router::Router>` so Python callers can register routes/mounts incrementally before serving, taking read lock on resolve):
  - `#[new] fn new() -> Self`
  - `fn add_route(&self, method: &str, path: &str, handler_id: u64) -> PyResult<()>` (raises `PyValueError` on invalid route conflict or `PathSyntaxError`)
  - `fn add_mount(&self, prefix: &str, mount_index: usize) -> PyResult<()>` (supports static and parameterized mount prefixes like `/tenants/{id:int}`; raises `PyValueError` on malformed prefix)
  - `fn resolve(&self, method: &str, path: &str) -> PyRouteMatchResult` (calls `CoreRouter::resolve_str` and maps `RouteResolution::{Matched, MethodNotAllowed, NotFound}` cleanly)
  - `fn allowed_methods(&self, path: &str) -> Vec<String>`
  - `#[getter] fn route_count(&self) -> usize`
  - `#[getter] fn mount_count(&self) -> usize`
- `#[pyfunction] #[pyo3(name = "normalize_request_path")] pub fn normalize_request_path_py(path: &str) -> String` (delegates to `vertebra_core::router::normalize_request_path(path).into_owned()`).

### `src/rs/vertebra-py/src/discovery.rs`

- Remove `encode_shm_discovery_frame` import and use `encode_shm_discovery_publish`, `encode_shm_discovery_publish_overflow`, and `encode_shm_discovery_withdraw`.
- Update `#[pyo3(signature = (path, body, content_type, etag="", headers=None, preflight_headers=None))] pub fn discovery_publish(py, path, body, content_type, etag, headers, preflight_headers) -> PyResult<bool>`:
  - Keep existing path validation (`!path.starts_with('/')` and `path.len() > SHM_DISCOVERY_MAX_PATH_BYTES`, raising `PyValueError` with a message containing `"discovery"`). Long ETags are accepted because publish now uses inline or `"ds"` overflow SHM framing rather than `encode_shm_discovery_frame`.
  - Compute SHA-256 ETag (`format!("\"{}\"", vertebra_core::util::sha256_hex(&body))`) when `etag.is_empty()`.
  - Build `DiscoveryUpdate`.
  - In SHM mode:
    - Try `encode_shm_discovery_publish(&update)`.
    - If `Ok(frame)` (fits inline in `CHAN_MAX_PAYLOAD_BYTES`): publish `frame` on `SHM_DISCOVERY_CHANNEL`.
    - If `Err(_total_len)`: encode full publish payload bytes into a named SHM overflow region `ShmRegion::create_overflow_region("ds", payload.len())`, encode `encode_shm_discovery_publish_overflow(&name, payload.len())`, and publish on `SHM_DISCOVERY_CHANNEL` (unlinking `&name` if broker publish fails).
  - In embedded mode (`BatchBridge`): call `bridge.publish_discovery(update)`.
- Add `#[pyfunction] #[pyo3(name = "discovery_withdraw", signature = (path, etag=""))] pub fn discovery_withdraw(py: Python<'_>, path: &str, etag: &str) -> PyResult<bool>`:
  - Validate `!path.starts_with('/')`, `path.len() > SHM_DISCOVERY_MAX_PATH_BYTES`, and `encode_shm_discovery_withdraw(path, etag)` length `<= CHAN_MAX_PAYLOAD_BYTES` (raising `PyValueError` whose message contains `"discovery"` on any validation failure, including when `path` + `etag` overflows the inline withdraw frame).
  - In SHM mode: publish the encoded withdraw frame on `SHM_DISCOVERY_CHANNEL`.
  - In embedded mode: call `bridge.withdraw_discovery(path.to_owned(), etag.to_owned())`.
  - When neither SHM nor `BatchBridge` is initialized: return `Ok(false)`.

### `src/rs/vertebra-py/src/lib.rs`

- Add `mod router;`
- Export on `_vertebra` module:
  - `m.add_class::<router::PyRouter>()?;`
  - `m.add_class::<router::PyRouteMatchResult>()?;`
  - `m.add_function(wrap_pyfunction!(router::normalize_request_path_py, m)?)?;`
  - `m.add_function(wrap_pyfunction!(discovery::discovery_withdraw, m)?)?;`
  - `m.add("DISCOVERY_HANDLER_ID", vertebra_core::router::DISCOVERY_HANDLER_ID)?;`
  - `m.add("MOUNT_HANDLER_BASE", vertebra_core::router::MOUNT_HANDLER_BASE)?;`

## Edge Cases & Error Semantics

- `PyRouter` uses `std::sync::RwLock` so it is `Sync` under free-threaded Python 3.14t/3.15t without relying on the GIL.
- Adding a duplicate or conflicting route in `PyRouter::add_route` raises `PyValueError` with the underlying `matchit` error message rather than panicking.
- `discovery_publish` with a body > 512 bytes over SHM writes the `"ds"` overflow region and unlinks it on broker send error so no `/dev/shm` files leak.
- `discovery_withdraw` when transport is not initialized returns `False` (matching `discovery_publish` behavior during unit tests without a running server).

## Public-Seam Test Blueprint

- Add inline `#[cfg(test)]` tests in `src/rs/vertebra-py/src/router.rs` and `src/rs/vertebra-py/src/discovery.rs` verifying `PyRouter` route/mount resolution, parameterized mount `matched_prefix_len`, `normalize_request_path_py`, and SHM publish/withdraw frame encoding. Python tests run after `ch01:t13` rebuilds `_vertebra` (and in `ch01:t16` / `ch01:t18`).

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --tests
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
```

## Acceptance Criteria

- `Router`, `RouteMatchResult`, `normalize_request_path`, `DISCOVERY_HANDLER_ID`, `MOUNT_HANDLER_BASE`, and `discovery_withdraw` are exported on `vertebra._vertebra`.
- `discovery_publish` sends complete publish updates (inline and `"ds"` overflow) over SHM as well as embedded `BatchBridge`, with zero references to `encode_shm_discovery_frame` remaining in `vertebra-py`.
- `vertebra-py` passes `cargo check --tests` and `cargo clippy --all-targets -- -D warnings` cleanly.

## Notes & Discoveries

- `_vertebra.pyi` type stubs for `Router`, `RouteMatchResult`, `normalize_request_path`, `DISCOVERY_HANDLER_ID`, `MOUNT_HANDLER_BASE`, and `discovery_withdraw` are finalized alongside submit cleanup in `ch01:t19` so `mypy.stubtest` passes in one clean pass.
