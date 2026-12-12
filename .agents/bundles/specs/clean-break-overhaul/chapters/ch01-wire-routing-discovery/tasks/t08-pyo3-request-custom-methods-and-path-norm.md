---
type: Task
id: "ch01:t08"
chapter_id: ch01-wire-routing-discovery
title: "Update vertebra-py Request, synthetic builders, WSGI, and RSGI readers for 64B TransportNode, custom methods, and Litestar path normalization"
description: "Update all TransportNode literals in vertebra-py (request.rs, synthetic.rs, rsgi/http.rs), migrate all Request, WSGI, and RSGI method_name() sites to BatchSnapshot::method() (#346), and normalize Request.path per Litestar rules while leaving raw_path untouched (#356)."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t01"
read_set:
  - "src/rs/vertebra-py/src/request.rs:175-255"
  - "src/rs/vertebra-py/src/request.rs:315-355"
  - "src/rs/vertebra-py/src/request.rs:660-677"
  - "src/rs/vertebra-py/src/synthetic.rs:1-125"
  - "src/rs/vertebra-py/src/rsgi/http.rs:280-296"
  - "src/rs/vertebra-py/src/rsgi/http.rs:1140-1208"
  - "src/rs/vertebra-py/src/rsgi/http.rs:1415-1449"
  - "src/rs/vertebra-py/src/wsgi/environ.rs:300-325"
  - "src/rs/vertebra-py/src/wsgi/environ.rs:995-1006"
  - "src/rs/vertebra-py/src/wsgi/runner.rs:968-1002"
  - "src/rs/vertebra-py/src/rsgi/scope.rs:275-346"
files:
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/synthetic.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/wsgi/environ.rs
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-py/src/rsgi/scope.rs
tests:
  - src/rs/vertebra-py/src/request.rs
  - src/rs/vertebra-py/src/synthetic.rs
  - src/rs/vertebra-py/src/wsgi/environ.rs
  - src/rs/vertebra-py/src/rsgi/scope.rs
estimated_loc: 180
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: transport-node
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::TransportNode"
    title: "64-byte TransportNode and BatchSnapshot::method"
  - id: core-router
    resource: "repo:src/rs/vertebra-core/src/router.rs::normalize_typed_path"
    title: "Litestar path normalization"
tags:
  - pyo3
  - request
  - wsgi
  - rsgi
  - custom-methods
  - normalization
  - rust
completed_at: 2026-12-12T22:21:01Z
blocked_reason: null
---

# Task ch01:t08 — Update vertebra-py Request, synthetic builders, WSGI, and RSGI readers for 64B TransportNode, custom methods, and Litestar path normalization

## Objective & Scope Boundary

Restore `vertebra-py` compilation against 64-byte `TransportNode` (`ch01:t01`), consolidate all Request, WSGI, and RSGI custom-method readers (including the scope previously split into deferred `ch01:t12`) onto `BatchSnapshot::method()` (`#346`)[^transport-node], and implement Litestar path normalization on `Request.path` (`#356`)[^core-router]:

1. Update every `TransportNode` struct literal in `src/rs/vertebra-py/src/request.rs:207`, `src/rs/vertebra-py/src/synthetic.rs:105`, and `src/rs/vertebra-py/src/rsgi/http.rs:1421` with `custom_method_len` and `_reserved: [0; 7]`.
2. Update `Request::from_parts` and `SyntheticRequest` to encode custom HTTP method bytes via `method_tag_from_str` (`7 => TRACE`, `8 => CONNECT`, `255 => custom`, rejecting lengths `> MAX_CUSTOM_METHOD_LEN` with `PyValueError`).
3. Migrate all 11 Request, WSGI, and RSGI `node.method_name()` sites (`request.rs:329,670`, `rsgi/http.rs:287,1150,1196`, `rsgi/scope.rs:281,342`, `wsgi/environ.rs:305,1001`, `wsgi/runner.rs:975,988`) to `batch.method(index)`, widening `RsgiHttpProtocol::error_context(&self)` from `(Option<&'static str>, Option<&str>, u64)` to `(Option<&str>, Option<&str>, u64)`.
4. Update `Request::path` getter to return `normalize_request_path(raw_path_str)` (`//` collapsed and trailing `/` stripped except `"/"`) while leaving `Request::raw_path` verbatim wire bytes.

Verify via `cargo check` / `cargo clippy` in this task; do NOT run `maturin develop` here (the serialized `_vertebra` rebuild and Python FFI test suite run in `ch01:t13`).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/request.rs:175-255` — `build_synthetic_snapshot_with_peer` slab builder, `TransportNode` literal at line 207, `Request::from_parts`.
- `src/rs/vertebra-py/src/request.rs:315-355`, `660-677` — `Request::method` (line 329), `Request::path` (line 334), `Request::raw_path` (line 340), `Request::__repr__` (line 670).
- `src/rs/vertebra-py/src/synthetic.rs:1-125` — `SyntheticRequest::method_tag`, `build_with_path_params`, `TransportNode` literal at line 105.
- `src/rs/vertebra-py/src/rsgi/http.rs:280-296`, `1140-1208`, `1415-1449` — `RsgiHttpProtocol::error_context` (lines 284–293), `snap.node(idx).method_name()` (lines 1150, 1196), test `TransportNode` literal (line 1421).
- `src/rs/vertebra-py/src/wsgi/environ.rs:300-325`, `995-1006` — `REQUEST_METHOD` (line 305) and `__repr__` (line 1001).
- `src/rs/vertebra-py/src/wsgi/runner.rs:968-1002` — error logging `error_snapshot.node(index).method_name()` (lines 975, 988).
- `src/rs/vertebra-py/src/rsgi/scope.rs:275-346` — `RsgiScope::method` (line 281), `path` (line 285), `__repr__` (line 342).

## Contracts & Edge Cases

- **Custom HTTP Methods (`#346`)**:
  - In `src/rs/vertebra-py/src/request.rs::Request::from_parts` / `build_synthetic_snapshot_with_peer` and `src/rs/vertebra-py/src/synthetic.rs::SyntheticRequest`:
    - Map `method` via `vertebra_core::transport::method_tag_from_str(method)` (preserving `7 => "TRACE"`, `8 => "CONNECT"`).
    - When `tag == METHOD_TAG_CUSTOM`: validate `method.len() <= MAX_CUSTOM_METHOD_LEN` in `Request::from_parts` (raising `PyValueError` when exceeded), append `method.as_bytes()` to the slab directly after `peer_addr`, and set `custom_method_len: method.len() as u8`, `_reserved: [0; 7]`.
  - Switch every `node.method_name()` site in these 6 files to `batch.method(index)`:
    - `src/rs/vertebra-py/src/request.rs:329` (`Request::method`) and `src/rs/vertebra-py/src/request.rs:670` (`Request::__repr__`).
    - `src/rs/vertebra-py/src/rsgi/http.rs:284-293` (`RsgiHttpProtocol::error_context` -> `(Option<&str>, Option<&str>, u64)` returning `Some(batch.method(*index))`), plus `src/rs/vertebra-py/src/rsgi/http.rs` lines 1150 and 1196 (`Some(snap.method(idx))`), plus `src/rs/vertebra-py/src/rsgi/http.rs:1421` (`custom_method_len: 0, _reserved: [0; 7]`).
    - `src/rs/vertebra-py/src/rsgi/scope.rs:281` (`RsgiScope::method`) and `src/rs/vertebra-py/src/rsgi/scope.rs:342` (`RsgiScope::__repr__`).
    - `src/rs/vertebra-py/src/wsgi/environ.rs:305` (`REQUEST_METHOD`) and `src/rs/vertebra-py/src/wsgi/environ.rs:1001` (`WsgiEnviron::__repr__`).
    - `src/rs/vertebra-py/src/wsgi/runner.rs` lines 975 and 988 (`Some(error_snapshot.method(index))`).
- **Litestar Path Normalization (`#356`)**:
  - In `Request::path(&self, py: Python<'py>) -> Bound<'py, PyString>`: pass `self.batch.path(self.index)` through `vertebra_core::router::normalize_request_path`:
    - `"/users//42/"` -> `Request.path == "/users/42"`, `Request.raw_path == b"/users//42/"`.
    - `"///"` -> `Request.path == "/"`, `Request.raw_path == b"///"`.
    - `"/users/42"` -> `Cow::Borrowed("/users/42")` with zero intermediate `String` allocation.
  - Keep `Request::raw_path` completely unchanged (returning raw wire bytes untouched).
  - Note: remaining ASGI `method_name()` sites (`src/rs/vertebra-py/src/asgi/scope.rs:366`, `src/rs/vertebra-py/src/asgi/batch.rs` lines 314, 342, 463, and 588) migrate in `ch01:t10` and `src/rs/vertebra-py/src/asgi/protocol.rs:326` migrates in `ch01:t13`.

## Test Matrix

Add or update Rust `#[cfg(test)]` unit tests inside `src/rs/vertebra-py/src/request.rs`, `synthetic.rs`, `wsgi/environ.rs`, and `rsgi/scope.rs` (checked with `cargo check --tests` here and executed via Python pytest after rebuild in `ch01:t13`):

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Custom method via `from_parts` / synthetic | `method = "PROPFIND"`, `path = "/dav/doc"` | `batch.method(0) == "PROPFIND"`, `node.method_tag == 255`, `node.custom_method_len == 8` |
| Standard `TRACE` and `CONNECT` tags | `method = "TRACE"` / `"CONNECT"` | `method_tag == 7` / `8`, `custom_method_len == 0` |
| Overlong custom method | 65-byte method string | Returns `PyValueError` without writing out-of-bounds slab memory |
| WSGI `REQUEST_METHOD` and RSGI `scope.method` | Custom `"PROPFIND"` snapshot | Returns `"PROPFIND"` (not `"UNKNOWN"`) in both `WsgiEnviron` and `RsgiScope` |
| Repeated slashes and trailing slash | `raw_path = b"/users//42/"` | `Request.path == "/users/42"`, `Request.raw_path == b"/users//42/"` |
| Root slashes | `raw_path = b"///"` | `Request.path == "/"`, `Request.raw_path == b"///"` |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --tests
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
```

## Acceptance Criteria

- `vertebra-py` compiles cleanly against 64-byte `TransportNode` with zero Clippy warnings.
- Zero `node.method_name()` calls remain in `request.rs`, `rsgi/http.rs`, `rsgi/scope.rs`, `wsgi/environ.rs`, or `wsgi/runner.rs`.
- `RsgiHttpProtocol::error_context` returns `(Option<&str>, Option<&str>, u64)`.
- `Request::path` returns Litestar-normalized paths while `Request::raw_path` stays verbatim.
- `Request::from_parts` and `synthetic.rs` support custom HTTP methods up to `MAX_CUSTOM_METHOD_LEN` (64 bytes).
