---
type: Task
id: "ch01:t19"
chapter_id: ch01-wire-routing-discovery
title: "Remove legacy PyO3 submit functions and init_transport sizing params, update _vertebra.pyi, rebuild, and verify stubtest"
description: "Delete submit_results, submit_response, submit_response_raw, and submit_raw_response plus init_transport sizing parameters from vertebra-py transport.rs and lib.rs, update transport.rs Rust unit tests, synchronize src/py/vertebra/_vertebra.pyi for all Chapter 01 PyO3 symbols, rebuild _vertebra, update affected FFI/buffer/pubsub tests, and pass mypy.stubtest."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: static_validation
depends_on:
  - "ch01:t18"
read_set:
  - "src/rs/vertebra-py/src/transport.rs:93-150"
  - "src/rs/vertebra-py/src/transport.rs:908-1020"
  - "src/rs/vertebra-py/src/transport.rs:1209-1370"
  - "src/rs/vertebra-py/src/transport.rs:1505-1525"
  - "src/rs/vertebra-py/src/transport.rs:1920-1985"
  - "src/rs/vertebra-py/src/transport.rs:2250-2285"
  - "src/rs/vertebra-py/src/lib.rs:141-170"
  - "src/py/vertebra/_vertebra.pyi:780-835"
  - "src/py/vertebra/_vertebra.pyi:910-935"
  - "src/py/vertebra/_vertebra.pyi:2145-2170"
  - "src/py/tests/unit/ffi/test_ffi.py:35-55"
  - "src/py/tests/unit/ffi/test_ffi.py:280-300"
  - "src/py/tests/unit/ffi/test_ffi.py:390-435"
  - "src/py/tests/unit/server/test_zero_copy_buffer.py:15-268"
  - "src/py/tests/unit/server/test_zero_copy_buffer.py:370-408"
  - "src/py/tests/unit/server/test_pubsub_bridge.py:110-130"
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/server/test_zero_copy_buffer.py
  - src/py/tests/unit/server/test_pubsub_bridge.py
estimated_loc: 185
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::init_transport"
    title: "PyO3 transport initialization and submit surface"
  - id: py-stubs
    resource: "repo:src/py/vertebra/_vertebra.pyi"
    title: "Native _vertebra type stubs"
tags:
  - pyo3
  - stubs
  - cleanup
  - transport
  - rust
  - python
completed_at: 2026-12-12T23:37:54Z
blocked_reason: null
---

# Task ch01:t19 — Remove legacy PyO3 submit functions and init_transport sizing params, update _vertebra.pyi, rebuild, and verify stubtest

## Objective & Scope Boundary

Finalize the clean-break PyO3 transport surface and synchronize `src/py/vertebra/_vertebra.pyi` so `mypy.stubtest vertebra._vertebra` passes with zero errors:

1. Delete the four legacy PyO3 submission exports (`submit_results`, `submit_response`, `submit_response_raw`, `submit_raw_response`) and dead helper constants (`RAW_RESPONSE_SLOT_HEADER_LEN`, `RAW_RESPONSE_FRAME_OVERHEAD`, `RAW_RESPONSE_MIN_SLOT_CAPACITY`) from `src/rs/vertebra-py/src/transport.rs` and `src/rs/vertebra-py/src/lib.rs`, leaving exactly two submission exports: `submit_batch_raw` and `submit_stream_frame`[^py-transport].
2. Migrate the Rust unit tests inside `src/rs/vertebra-py/src/transport.rs` (`:1922-1980` and `:2261`) off `submit_results`, `submit_response`, and `submit_response_raw` onto `submit_batch_raw`.
3. Simplify `init_transport(mode: &str = "inprocess") -> PyResult<()>` by removing `slot_size`, `slots`, and `batch_size` parameters and updating `lock_test_bridge()` in `transport.rs` plus `init_transport("inprocess", 4096, 16, 16)` in `test_pubsub_bridge.py`.
4. Update `src/py/vertebra/_vertebra.pyi` to match every Chapter 01 native symbol (`init_transport`, `submit_batch_raw`, `submit_stream_frame`, `drive_native_batch`, `discovery_publish` with default `etag: str = ""`, `Router`, `RouteMatchResult`, `normalize_request_path`, `discovery_withdraw`, `DISCOVERY_HANDLER_ID`, `MOUNT_HANDLER_BASE`), removing the four deleted submit signatures[^py-stubs].
5. Update `test_ffi.py` and ALL call sites in `test_zero_copy_buffer.py` (including lines `172-235` and `380-408`) to exercise `submit_batch_raw` and `submit_stream_frame` directly, rebuild both `_vertebra` (`make dev-ext EXT=core`) and `vertebra-server` (`cargo build -p vertebra-http --bin vertebra-server --features tls,http3,compression`), and pass the full Chapter 01 verification suite.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport.rs:93-150` — `init_transport` signature and internal `BatchBridge::init` capacities.
- `src/rs/vertebra-py/src/transport.rs:908-1020` — `submit_results`, `submit_response`, `submit_response_raw`.
- `src/rs/vertebra-py/src/transport.rs:1209-1370` — `submit_raw_response`.
- `src/rs/vertebra-py/src/transport.rs:1505-1525` — `lock_test_bridge` calling `init_transport("inprocess", 4096, 64, 64)`.
- `src/rs/vertebra-py/src/transport.rs:1920-1985`, `2250-2285` — Rust unit tests calling `submit_results`, `submit_response`, and `submit_response_raw`.
- `src/rs/vertebra-py/src/lib.rs:141-170` — `wrap_pyfunction!` registrations for legacy submit functions.
- `src/py/vertebra/_vertebra.pyi:780-835`, `910-935`, `2145-2170` — `init_transport`, submit functions, `drive_native_batch`, `discovery_publish`, and `Router` stubs.
- `src/py/tests/unit/ffi/test_ffi.py:35-55`, `280-300`, `390-435` — `submit_raw_response` tests.
- `src/py/tests/unit/server/test_zero_copy_buffer.py:15-268`, `370-408` — all `submit_raw_response` (`:86-140`, `:386`, `:393`) and `submit_response_raw` (`:172`, `:177`, `:178`, `:226`) tests.
- `src/py/tests/unit/server/test_pubsub_bridge.py:110-130` — `init_transport("inprocess", 4096, 16, 16)`.

## Symbol & Signature Contracts

### `src/rs/vertebra-py/src/transport.rs` & `src/rs/vertebra-py/src/lib.rs`

- Change `init_transport` signature to:
  - `#[pyfunction]`
  - `#[pyo3(name = "init_transport", signature = (mode="inprocess"))]`
  - `pub fn init_transport(mode: &str) -> PyResult<()>`
  - Use module constants `const DEFAULT_INPROCESS_SLAB_CAPACITY: usize = 4096 * 64;`, `const DEFAULT_INPROCESS_ARENA_CAPACITY: usize = 64;`, and `const DEFAULT_INPROCESS_CHANNEL_DEPTH: usize = 4;`.
- Delete `pub fn submit_results`, `pub fn submit_response`, `pub fn submit_response_raw`, `pub fn submit_raw_response`, and their `wrap_pyfunction!` registrations in `lib.rs` (retain internal `ResponseSubmitter` helpers only if used by Rust `asgi/`/`wsgi/`/`rsgi/`/`sse.rs`; remove any unused private helpers so Clippy has zero dead-code warnings).
- Update `transport.rs` Rust unit tests:
  - `submit_results_and_submit_response_preserve_zero_copy_bodies_on_bridge` (`:1922-1980`): build Python lists/tuples containing `Response` objects and call `submit_batch_raw` instead of `submit_results` / `submit_response`.
  - Reentrant submission test (`:2261`): pass `((1199, 200, body),)` to `submit_batch_raw` instead of `submit_response_raw`.
- Verify `lib.rs` exports ONLY `submit_batch_raw` and `submit_stream_frame` as response submission functions.

### `src/py/vertebra/_vertebra.pyi`

- Update:
  - `def init_transport(mode: str = "inprocess") -> None: ...`
  - `def submit_batch_raw(items: Sequence[Response | tuple[int, int, Buffer] | tuple[int, int, Buffer, Buffer | None]]) -> None: ...`
  - Keep `def submit_stream_frame(request_id: int, status: int, flags: int, headers: Sequence[tuple[bytes | str, bytes | str]] | None, body: Buffer) -> None: ...`
  - Remove `submit_results`, `submit_response`, `submit_response_raw`, `submit_raw_response`.
- Add stubs matching `router.rs`, `discovery.rs`, `asgi/batch.rs`, and `lib.rs`:
  - `DISCOVERY_HANDLER_ID: Final[int]`
  - `MOUNT_HANDLER_BASE: Final[int]`
  - `@final class RouteMatchResult` (`kind: str`, `handler_id: int | None`, `is_mount: bool`, `mount_index: int | None`, `matched_prefix_len: int | None`, `params: list[tuple[str, str]]`, `allowed_methods: list[str]`)
  - `@final class Router` (`__new__`, `add_route`, `add_mount`, `resolve`, `allowed_methods`, `route_count`, `mount_count`)
  - `def normalize_request_path(path: str) -> str: ...`
  - Update `discovery_publish` at `src/py/vertebra/_vertebra.pyi:2147-2154` to add default `etag: str = ""` (`def discovery_publish(path: str, body: Buffer, content_type: str, etag: str = "", headers: Sequence[tuple[str, str]] | None = None, preflight_headers: Sequence[tuple[str, str]] | None = None) -> bool: ...`, matching `ch01:t11`).
  - `def discovery_withdraw(path: str, etag: str = "") -> bool: ...`
  - Update `drive_native_batch` item type annotation (`src/py/vertebra/_vertebra.pyi:912`) to accept 2..=6 element tuples including optional `bytes | None` (`raw_header`) and `Any | None` (`content_type`).

## Edge Cases & Error Semantics

- Calling `init_transport("inprocess", 4096)` now raises `TypeError` (clean break confirming dead sizing arguments are gone).
- `hasattr(vertebra._vertebra, name)` is `False` for `submit_results`, `submit_response`, `submit_response_raw`, and `submit_raw_response`, and `True` for `submit_batch_raw`, `submit_stream_frame`, `Router`, `RouteMatchResult`, `normalize_request_path`, `discovery_withdraw`, `DISCOVERY_HANDLER_ID`, and `MOUNT_HANDLER_BASE`.
- Writable `bytearray` / `memoryview` mutation-isolation test previously on `submit_raw_response` (`src/py/tests/unit/ffi/test_ffi.py:393`) migrates onto `submit_stream_frame` (and `submit_batch_raw`) so zero coverage is lost.
- Auto-chunking stream test previously on `submit_raw_response` (`src/py/tests/unit/server/test_zero_copy_buffer.py:86`) and disconnected-sink / error tests (`:386`, `:393`) migrate onto `submit_stream_frame` with a body larger than `max_stream_frame_payload()`, verifying multi-chunk `STREAM_FLAG_STREAMING` / `STREAM_FLAG_HEADERS_SENT` / `STREAM_FLAG_FINAL` delivery and `RuntimeError` propagation when `BatchBridge` stream sink is disconnected.
- Buffer-acceptance and reentrant tests (`src/py/tests/unit/server/test_zero_copy_buffer.py:172-235`) migrate from `submit_response_raw` to `submit_batch_raw`.

## Public-Seam Test Blueprint

- Update `src/py/tests/unit/ffi/test_ffi.py`:
  - Assert the four deleted submit functions are absent from `vertebra._vertebra` and `init_transport` rejects extra positional sizing arguments.
  - Migrate the writable-buffer copy test to `submit_stream_frame` and `submit_batch_raw`.
  - Add `Router` and `RouteMatchResult` to the native class sanity list.
- Update `src/py/tests/unit/server/test_zero_copy_buffer.py`:
  - Replace all `submit_raw_response` (`:22`, `:86-140`, `:386`, `:393`) and `submit_response_raw` (`:23`, `:172-178`, `:226`) calls with `submit_batch_raw` and `submit_stream_frame`, asserting writable-buffer safety, reentrant submission, multi-chunk `submit_stream_frame` splitting above `max_stream_frame_payload()`, and `RuntimeError` propagation when `BatchBridge` stream sink is disconnected.
- Update `src/py/tests/unit/server/test_pubsub_bridge.py`:
  - Replace `init_transport("inprocess", 4096, 16, 16)` with `init_transport("inprocess")`.

## Verification

```bash
make dev-ext EXT=core
rm -f src/rs/target/release/vertebra-server
cargo build --manifest-path src/rs/Cargo.toml -p vertebra-http --bin vertebra-server --features tls,http3,compression
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http --features tls,http3,compression -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --features tls,http3,compression -- -D warnings
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/server/test_zero_copy_buffer.py src/py/tests/unit/server/test_pubsub_bridge.py
uv run --no-sync pytest src/py/tests/unit/ffi/ src/py/tests/unit/server/ src/py/tests/unit/testing/ src/py/tests/unit/framework/test_response_content_type.py src/py/tests/integration/server/test_server_trailing_slash.py src/py/tests/integration/server/test_server_nested_vertebra.py -q --tb=short
```

## Acceptance Criteria

- `vertebra._vertebra` exports exactly two submission functions (`submit_batch_raw`, `submit_stream_frame`) and `init_transport(mode="inprocess")`.
- `uv run --no-sync python -m mypy.stubtest vertebra._vertebra` passes with zero mismatches.
- Zero Clippy warnings across `vertebra-core`, `vertebra-http`, and `vertebra-py` (including Rust unit tests in `transport.rs`).
- All Rust and Python unit and integration test suites for Chapter 01 pass with zero failures.

## Notes & Discoveries

- Note: `ch05` deletes additional dead `_vertebra` functions outside the submit group (such as `batch_submit_responses` or test-only helpers if any remain); keep this task scoped to the 5->2 submit collapse and `init_transport` sizing removal.
- Removed unused `ResponseSubmitter::submit_batch_raw_inner` (only previously called by deleted `submit_results`) to keep `vertebra-py` Clippy-clean under `-D warnings`.
- Upstream Chapter 01 verification gaps observed outside `ch01:t19` owned files:
  - `src/py/tests/unit/server/test_dispatch_handler_spec.py:77` still imports `vertebra.server._route_matcher`, which `ch01:t18` deleted, causing a pytest collection error for that file.
  - `src/py/tests/integration/server/test_server_nested_vertebra.py::test_mount_and_parent_routes_share_a_prefix` fails after rebuilding `vertebra-server` because registering parent `GET /{slug}` alongside child `GET /{rest:path}` errors with `Conflict { with: "/{slug}" }` in the router.
  - `test_nested_vertebra_http[embedded|shm]` requires clearing `HTTP_PROXY`/`HTTPS_PROXY` (`NO_PROXY=127.0.0.1,localhost`) when running inside sandboxed proxy environments so `curl` connects directly to `127.0.0.1`.
