---
type: Task
id: "ch06-performance-optimizations:t12"
chapter_id: ch06-performance-optimizations
title: "Rewrite AsgiScope and WsgiEnviron materialization as single-pass loops with Option get"
description: "Eliminate Vec<String> key cloning and redundant map lookups in AsgiScope and WsgiEnviron items/values/copy, and replace PyKeyError control flow in get/pop/setdefault with Option-returning helpers."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/asgi/scope.rs:314-345"
  - "src/rs/vertebra-py/src/asgi/scope.rs:523-765"
  - "src/rs/vertebra-py/src/asgi/scope.rs:804-825"
  - "src/rs/vertebra-py/src/wsgi/environ.rs:271-305"
  - "src/rs/vertebra-py/src/wsgi/environ.rs:550-605"
  - "src/rs/vertebra-py/src/wsgi/environ.rs:646-880"
  - "src/py/tests/unit/server/test_asgi_scope_and_extensions.py:1-120"
  - "src/py/tests/unit/server/test_wsgi.py:1-120"
files:
  - src/rs/vertebra-py/src/asgi/scope.rs
  - src/rs/vertebra-py/src/wsgi/environ.rs
tests:
  - src/py/tests/unit/server/test_asgi_scope_and_extensions.py
  - src/py/tests/unit/server/test_wsgi.py
estimated_loc: 215
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-py-scope
    resource: src/rs/vertebra-py/src/asgi/scope.rs
    title: "PyO3 lazy AsgiScope mapping"
  - id: src-py-environ
    resource: src/rs/vertebra-py/src/wsgi/environ.rs
    title: "PyO3 lazy WsgiEnviron mapping"
tags:
  - performance
  - pyo3
  - asgi
  - wsgi
  - rust
completed_at: 2026-12-10T00:55:23Z
blocked_reason: null
---

# Task t12: Rewrite `AsgiScope` and `WsgiEnviron` Materialization as Single-Pass Loops with `Option` `get`

## Objective & Scope Boundary

Eliminate `Vec<String>` key allocations, repeated string matching, hash-map re-probing, and `PyKeyError` exception-driven control flow (`perf-05`, `REQ-18`) in `src/rs/vertebra-py/src/asgi/scope.rs` [^src-py-scope] and `src/rs/vertebra-py/src/wsgi/environ.rs` [^src-py-environ]. Keep all Python mapping semantics, lifespan state sharing, and `_vertebra.pyi` signatures unchanged.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/scope.rs:314-345`: Inspect `is_known_deleted` and `collect_keys`.
- `src/rs/vertebra-py/src/asgi/scope.rs:523-765`, `804-825`: Inspect `__getitem__`, `__len__`, `get`, `pop`, `setdefault`, `values`, `items`, and `copy`.
- `src/rs/vertebra-py/src/wsgi/environ.rs:271-305`: Inspect `is_deleted` and `ensure_headers`.
- `src/rs/vertebra-py/src/wsgi/environ.rs:550-605`, `646-880`: Inspect `collect_keys`, `__getitem__`, `get`, `pop`, `setdefault`, `values`, `items`, and `copy`.
- `src/py/tests/unit/server/test_asgi_scope_and_extensions.py:1-120` and `src/py/tests/unit/server/test_wsgi.py:1-120`: Inspect existing mapping semantics tests.

## Symbol & Signature Contracts

Update `src/rs/vertebra-py/src/asgi/scope.rs` [^src-py-scope]:

- Add private helper `fn get_known_value(&mut self, py: Python<'_>, idx: usize) -> PyResult<Py<PyAny>>` resolving cached or freshly built known-key index `idx` (handling `IDX_STATE` and `lifespan_state` exactly like `__getitem__`).
- Add private helper `fn get_item_opt(&mut self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyAny>>>` returning `Ok(None)` when a known key is deleted or an extra key is missing, with zero `PyKeyError` allocation.
- Update `AsgiScope` `#[pymethods]`:
  - `__getitem__`: call `self.get_item_opt(py, key)?` and return `Err(PyKeyError)` only on `None`.
  - `get`: call `self.get_item_opt(py, key)?` and return `default.unwrap_or_else(|| py.None())` on `None` with zero `PyKeyError` creation.
  - `pop`: call `self.get_item_opt(py, key)?`; on `Some(v)`, delete key and return `Ok(v)`; on `None`, return `Ok(d)` when `default` is `Some(d)` or `Err(PyKeyError)` when `None`.
  - `setdefault`: use `self.get_item_opt(py, &key)?` after the `"state"` fast path instead of catching `PyKeyError`.
  - `__len__`: compute live known keys in O(1) via `KNOWN_KEYS.len() - (self.deleted_known & ((1u32 << KNOWN_KEYS.len()) - 1)).count_ones() as usize + extra_len`.
  - `values`, `items`, and `copy`: iterate `idx in 0..KNOWN_KEYS.len()` directly (skipping deleted indices, resolving via `self.get_known_value(py, idx)?` and `intern_known_key(py, idx)`), then iterate `self.extras` directly (yielding `(PyString, v.clone_ref(py))`). Remove `collect_keys` completely if no callers remain.

Update `src/rs/vertebra-py/src/wsgi/environ.rs` [^src-py-environ]:

- Add private helper `fn get_item_opt(&mut self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyAny>>>` checking `is_deleted`, `extras`, `build_static_key`, `cached`, and `build_header_key`, returning `Ok(None)` on miss with zero `PyKeyError` allocation.
- Update `WsgiEnviron` `#[pymethods]`:
  - `__getitem__`, `get`, `pop`, and `setdefault`: delegate to `self.get_item_opt(py, key)?` instead of matching `PyKeyError`.
  - Add a single-pass helper `fn for_each_live_entry<'py, F>(&mut self, py: Python<'py>, mut emit: F) -> PyResult<()>` where `F: FnMut(Bound<'py, PyString>, Py<PyAny>) -> PyResult<()>`:
    1. Ensure `self.ensure_headers()` once.
    2. Iterate `STATIC_KEYS`: skip deleted keys; if `extras` overrides `k`, emit `(intern_static_wsgi_key(py, k), v.clone_ref(py))`; otherwise resolve via `build_static_key` and emit.
    3. Emit `CONTENT_TYPE` (if present in `header_cache` and not deleted) and `CONTENT_LENGTH` (if in `header_cache` or body non-empty and not deleted), preferring `extras` overrides when present and reading directly from `header_cache` or `cached` without re-lowercasing.
    4. Iterate remaining entries in `header_cache`, skipping `content-type` and `content-length`, and format each CGI key in a reused scratch `String` buffer. Skip deleted keys, prefer `extras` or `cached` values, or build a `PyString` directly from `val` and emit `(intern_static_wsgi_key(py, &cgi_buf), val_py)`.
    5. Iterate `self.extras` directly and skip `k` when `self.is_deleted(k)` is true, `STATIC_KEYS.contains(&k.as_str())`, or Step 3 already emitted `CONTENT_TYPE`/`CONTENT_LENGTH` (`header_cache.contains_key("content-type")` or `header_cache.contains_key("content-length") || has_body`). Also skip `k` starting with `"HTTP_"` only when `k[5..]` has no lowercase ASCII bytes and no `'-'` and its lowercased underscore-to-hyphen header name (excluding `"content-type"` and `"content-length"`) exists in `header_cache`. Emit every other extra as `(intern_static_wsgi_key(py, k), v.clone_ref(py))`.
  - Implement `values`, `items`, and `copy` directly on top of `for_each_live_entry` without allocating `Vec<String>` or re-calling `__getitem__`.

## Edge Cases & Error Semantics

- **Deleted known/static keys and re-inserted keys**: Deleting `"path"` or `"PATH_INFO"` and later assigning `scope["path"] = "/new"` or `environ["PATH_INFO"] = "/new"` must appear once in `items()`, `values()`, and `copy()` with the updated value and zero duplicates.
- **`extras` shadowing static or header WSGI keys**: Setting `environ["HTTP_HOST"] = "override"` or `environ["REQUEST_METHOD"] = "HEAD"` must emit the `extras` value once in `items()`, `values()`, and `copy()`, never twice.
- **`AsgiScope["state"]` lifespan copy**: Calling `scope.copy()` or `dict(scope)` when `lifespan_state` is set must still materialize and cache the per-request shallow copy of `lifespan_state` and clear `self.lifespan_state`.
- **`pop(missing)` without default**: Must still raise `KeyError(missing)` identically to Python `dict.pop`.
- **Non-canonical `HTTP_*` extras in `WsgiEnviron`**: Setting `environ["HTTP_host"] = "custom"`, `environ["HTTP_X-FOO"] = "custom"`, or `environ["HTTP_CONTENT_TYPE"] = "custom"` alongside real `host`/`x-foo`/`content-type` headers must NOT be treated as already emitted and must appear in `items()`, `values()`, and `copy()`.
- **Borrow checker in `WsgiEnviron.for_each_live_entry`**: Read `self.header_cache` without holding an immutable borrow across `self.build_static_key` (`&mut self`). Materialize static keys first or `take()` and restore `header_cache` unconditionally before propagating any `?` error.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/server/test_asgi_scope_and_extensions.py`:

- Test `get`, `pop`, and `setdefault` on missing known keys (`app`, `route_handler`), deleted standard keys (`path`), and missing extra keys.
- Test `items()`, `values()`, `keys()`, `copy()`, and `dict(scope)` with deleted keys, re-inserted keys, `extras`, and `lifespan_state`, asserting exact key-value parity and length consistency (`len(scope) == len(scope.items()) == len(scope.copy())`).

Update `src/py/tests/unit/server/test_wsgi.py`:

- Test `get`, `pop`, and `setdefault` on missing headers (`HTTP_X_MISSING`), deleted static keys, and extra keys.
- Test `items()`, `values()`, `copy()`, and `dict(environ)` with multiple HTTP headers, `CONTENT_TYPE`, non-empty body `CONTENT_LENGTH`, `extras` shadowing `REQUEST_METHOD` and `HTTP_HOST`, non-canonical extras (`HTTP_host`, `HTTP_X-FOO`, `HTTP_CONTENT_TYPE`), and deleted keys. Assert zero duplicate or dropped keys and exact values.

## Verification

Rebuild the core extension, run Rust and Python unit tests, stubtest, and ASGI/WSGI microbenchmarks:

```bash
make dev-ext EXT=core
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --lib -q
uv run --no-sync pytest src/py/tests/unit/server/test_asgi_scope_and_extensions.py src/py/tests/unit/server/test_wsgi.py -q --tb=short
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync python -c "from tools.benchmarks.micro import benchmark_asgi_scope_build_and_copy, benchmark_wsgi_environ_items; print(benchmark_asgi_scope_build_and_copy(iterations=500)); print(benchmark_wsgi_environ_items(iterations=500))"
```

## Acceptance Criteria

- [ ] `AsgiScope` and `WsgiEnviron` `get`, `pop`, and `setdefault` avoid `PyKeyError` construction on missing keys.
- [ ] `AsgiScope` and `WsgiEnviron` `items`, `values`, and `copy` run in a single pass with zero `Vec<String>` key cloning or `__getitem__` re-hashing.
- [ ] Shadowed `extras`, deleted keys, and `lifespan_state` behave identically with zero duplicate entries.
- [ ] `make dev-ext EXT=core`, Rust unit tests, Python ASGI/WSGI tests, and `mypy.stubtest` pass cleanly.

## Notes & Discoveries

- Remember not to return early with `?` while `self.header_cache` is temporarily taken out of `WsgiEnviron`; run the single-pass emission via a helper closure and always put `self.header_cache = Some(cache)` back before propagating any `Err`.
- Materialized `STATIC_KEYS` before borrowing `self.header_cache` immutably inside `WsgiEnviron::for_each_live_entry`, avoiding any `Option::take` or early-return restore hazard.
- During `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py --lib -q`, 75/76 tests passed; 1 unrelated test (`transport::tests::submit_batch_raw_shm_extracts_before_locking_and_handles_errors` in `src/rs/vertebra-py/src/transport.rs`, outside t12's owned files and modified concurrently in the working tree) failed with `NameError("name 'probe_lock' is not defined")`. All 9 `wsgi::` Rust tests, all 60 ASGI/WSGI Python tests, `mypy.stubtest vertebra._vertebra`, `cargo clippy`, `rustfmt`, `ruff`, `mypy`, `pyright`, and ASGI/WSGI microbenchmarks passed.

[^src-py-scope]: `src/rs/vertebra-py/src/asgi/scope.rs` — PyO3 lazy AsgiScope mapping.
[^src-py-environ]: `src/rs/vertebra-py/src/wsgi/environ.rs` — PyO3 lazy WsgiEnviron mapping.
