---
type: Task
id: "ch01:t10"
chapter_id: ch01-wire-routing-discovery
title: "Wire AsgiScope normalization and mount path_params, drive_native_batch raw_header/ResponseContentType, custom methods in asgi/batch.rs, and TopicSubscription finalize"
description: "Normalize AsgiScope path before strip_root_path while keeping raw_path untouched (#356), clear deleted_known bit 16 and decode mount path_params via path_params_dict (#349), migrate asgi/batch.rs method_name sites and widen ProtocolFinalizer::Native::error_meta, extend drive_native_batch for raw_header and ResponseContentType (#354), and recognize TopicSubscription in asgi/finalize.rs."
worksheet_format: full
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01:t08"
read_set:
  - "src/rs/vertebra-py/src/asgi/scope.rs:1-85"
  - "src/rs/vertebra-py/src/asgi/scope.rs:242-455"
  - "src/rs/vertebra-py/src/asgi/batch.rs:305-355"
  - "src/rs/vertebra-py/src/asgi/batch.rs:455-651"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:95-215"
  - "src/rs/vertebra-py/src/asgi/finalize.rs:309-650"
files:
  - src/rs/vertebra-py/src/asgi/scope.rs
  - src/rs/vertebra-py/src/asgi/batch.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
tests:
  - src/rs/vertebra-py/src/asgi/scope.rs
  - src/rs/vertebra-py/src/asgi/finalize.rs
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: ea60b4a6
sources:
  - id: py-asgi-scope
    resource: "repo:src/rs/vertebra-py/src/asgi/scope.rs::AsgiScope"
    title: "Lazy ASGI scope view over request batches"
  - id: py-asgi-batch
    resource: "repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_native_batch"
    title: "Native async batch driver"
  - id: py-asgi-finalize
    resource: "repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked"
    title: "Native response finalizer and direct-submit dispatch"
tags:
  - pyo3
  - asgi
  - normalization
  - batch-dispatch
  - rust
completed_at: 2026-12-12T22:28:24Z
blocked_reason: null
---

# Task ch01:t10 — Wire AsgiScope normalization and mount path_params, drive_native_batch raw_header/ResponseContentType, custom methods in asgi/batch.rs, and TopicSubscription finalize

## Objective & Scope Boundary

Implement four PyO3 ASGI runtime upgrades across `src/rs/vertebra-py/src/asgi/{scope.rs, batch.rs, finalize.rs}`:

1. **Custom Method, Path Normalization (`#356`), and Mount `path_params` (`#349`) in `AsgiScope`**: Read HTTP method via `batch.method(index)`, normalize `full_path` before `strip_root_path` and `percent_decode_utf8` (leaving `raw_path` untouched), clear bit 16 of `deleted_known` when `batch.path_params_raw(index)` is non-empty, and decode `KNOWN_KEYS[16]` (`"path_params"`) via `crate::headers::path_params_dict` (`[name_len: u8][name][value_len: u16 LE][value]`)[^py-asgi-scope].
2. **Custom Method Propagation in `asgi/batch.rs` & `ProtocolFinalizer::Native` (`#346`)**: Migrate all four `method_name()` sites in `src/rs/vertebra-py/src/asgi/batch.rs` (lines 314, 342, 463, 588) to `batch.method(...)` / `batch.method_cow(...)` and widen `ProtocolFinalizer::Native::error_meta` at `src/rs/vertebra-py/src/asgi/finalize.rs:471` from `Option<(&'static str, String)>` to `Option<(Cow<'static, str>, String)>`.
3. **Native `raw_header` and optional `ResponseContentType` in `drive_native_batch` (`#354`)**: Extend item tuples in `batch.rs` to `(request_id, coro[, status_code[, request[, raw_header[, content_type]]]])` (carrying `raw_header` and `content_type` into both inline `prepare_native_flushed_response` and yielded `ProtocolFinalizer::Native`) so `finalize.rs` applies `raw_header` directly in Rust for `str`/`bytes`/`bytearray`/`memoryview` and reads `ct.getattr(intern!(py, "encode"))` + `ct.getattr(intern!(py, "encoded_header"))` for non-raw objects (including `None` / falsy values on `text/*` routes)[^py-asgi-batch][^py-asgi-finalize].
4. **`TopicSubscription` Direct Submit Recognition**: Explicitly recognize `crate::sse::TopicSubscription` in `try_submit_native_special_checked` before the `MSGSPEC_STRUCT_TYPE`/`hasattr` fast reject so `drive_native_batch` routes it to `_dispatch_special_return` cleanly.

Verify via `cargo check` / `cargo clippy` here; the serialized `_vertebra` build and Python test suite run in `ch01:t13`.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/asgi/scope.rs:1-85` — `KNOWN_KEYS` (index 16 is `"path_params"`), `INITIAL_UNSET_MASK = 0b11_1111_1111 << 14` (line 52), `known_key_index`.
- `src/rs/vertebra-py/src/asgi/scope.rs:242-455` — `AsgiScope::new_with_shared_root` (lines 250–266), `get_item_opt` (lines 343–356), `build_known` (lines 358–453).
- `src/rs/vertebra-py/src/asgi/batch.rs:305-355` — `drive_asgi_targets_inline` `snap.node(idx).method_name()` sites (lines 314, 342).
- `src/rs/vertebra-py/src/asgi/batch.rs:455-651` — `handle_inline_native_error` (line 463), `drive_native_items_inline` (lines 480–621, line 588), `drive_native_batch` (lines 626–651).
- `src/rs/vertebra-py/src/asgi/finalize.rs:95-215` — `try_submit_native_special_checked` (GrpcResponseStream check at line 121, candidate probes at lines 140–165).
- `src/rs/vertebra-py/src/asgi/finalize.rs:309-650` — `prepare_native_flushed_response` (lines 309–383), `ProtocolFinalizer` (lines 465–650, `error_meta` at line 471).

## Symbol & Signature Contracts

### `src/rs/vertebra-py/src/asgi/scope.rs`

- In `AsgiScope::new_with_shared_root(batch, index, root_path)` (lines 250–266):
  - Compute `let mut deleted_known = INITIAL_UNSET_MASK;`.
  - When `!batch.path_params_raw(index).is_empty()`, clear bit 16: `deleted_known &= !(1u32 << 16);` so `get_item_opt(py, "path_params")` reaches `build_known(py, 16)` (while keeping index 16 unset when `path_params_raw` is empty, preserving existing `test_asgi_scope_and_extensions.py` semantics).
- In `AsgiScope::build_known(&self, py, idx)` (lines 358–453):
  - `3` (`"method"`): `crate::request::intern_http_method(py, self.batch.method(self.index)).into_any().unbind()` (`#346`).
  - `5` (`"path"`): normalize BEFORE `strip_root_path` and BEFORE `percent_decode_utf8` (`#356`):
    - `let full_path = self.batch.path(self.index);`
    - `let normalized = vertebra_core::router::normalize_request_path(full_path);`
    - `let stripped = strip_root_path(normalized.as_ref(), self.root_path.as_ref());`
    - `let decoded = percent_decode_utf8(stripped);`
    - `PyString::new(py, decoded.as_ref()).into_any().unbind()`
    - This guarantees `//api//items/` with `root_path="/api"` strips cleanly to `"/items"` while preserving `%2F` escapes intact.
  - `6` (`"raw_path"`): keep existing raw wire bytes untouched (`strip_root_path(self.batch.path(self.index), self.root_path.as_ref()).as_bytes()`).
  - `16` (`"path_params"`): `crate::headers::path_params_dict(py, self.batch.path_params_raw(self.index))?.into_any().unbind()` (decoding canonical `[name_len: u8][name][value_len: u16 LE][value]` via `iter_raw_headers`).

### `src/rs/vertebra-py/src/asgi/batch.rs`

- Replace all four `node(...).method_name()` calls with `batch.method(...)` or `batch.method_cow(...)`:
  - Lines 314 and 342 (`drive_asgi_targets_inline`): `method: Some(snap.method(idx))`.
  - Line 463 (`handle_inline_native_error`): `let method = req.batch.method(req.index);`.
  - Line 588 (`drive_native_items_inline` yielded branch): call `r.batch.method_cow(r.index)` (added to `BatchSnapshot` in `ch01:t01`, returning `Cow::Borrowed` with zero allocation on standard HTTP verbs and `Cow::Owned` for custom methods so zero `method_name()` calls remain in `vertebra-py`).
- Extend `drive_native_items_inline` tuple extraction (lines 496–517) to accept tuple lengths `2`, `3`, `4`, `5`, or `6` (preserving `PyTypeError` on `tup.len() < 2 || tup.len() > 6` matching live line 498, with message `"drive_native_batch items must be (request_id, coro[, status_code[, request[, raw_header[, content_type]]]]) tuples"`):
  - Element 0: `request_id: u64`
  - Element 1: `coro: Bound<'_, PyAny>`
  - Element 2 (optional, default `200`): `default_status: u16`
  - Element 3 (optional, default `None`): `request: Option<Bound<'_, Request>>`
  - Element 4 (optional, default `None`): `raw_header: Option<Bound<'_, PyBytes>>` (`None` allowed; any non-`bytes`/non-`None` raises `PyTypeError`; holds compact `[name_len: u8][name][value_len: u16 LE][value]` bytes from `ResponseContentType.raw_header`)
  - Element 5 (optional, default `None`): `content_type: Option<Bound<'_, PyAny>>` (`ResponseContentType` instance)
- Pass `raw_header.as_ref()` and `content_type.as_ref()` into `prepare_native_flushed_response` on `CoroStep::Return`, and store `raw_header: raw_header.map(|b| b.unbind())` and `content_type: content_type.map(|c| c.unbind())` on `ProtocolFinalizer::Native` on `CoroStep::Yielded`.

### `src/rs/vertebra-py/src/asgi/finalize.rs`

- Update `ProtocolFinalizer::Native` (lines 468–472):
  - Widen `error_meta` to `Option<(std::borrow::Cow<'static, str>, String)>` (using `method.as_ref()` at lines 507, 526, 559, 636).
  - Add `raw_header: Option<Py<PyBytes>>` and `content_type: Option<Py<PyAny>>` and forward `raw_header.as_ref().map(|h| h.bind(py))` and `content_type.as_ref().map(|c| c.bind(py))` into `prepare_native_flushed_response` in `ProtocolFinalizer::on_return` (lines 546–551).
- Update `prepare_native_flushed_response(py, request_id, default_status, raw, raw_header: Option<&Bound<'_, PyBytes>>, content_type: Option<&Bound<'_, PyAny>>)` (lines 309–383):
  - Keep `Response` cast untouched (lines 331–345): returning a `Response` instance MUST NOT have its headers overwritten by `raw_header`.
  - When `raw` is `PyBytes`, `PyString`, `PyByteArray`, or `PyMemoryView`:
    - Set `headers_raw = raw_header.map_or_else(Vec::new, |h| h.as_bytes().to_vec())` (submitting directly in Rust without invoking Python `ResponseContentType.encode`, `#354`).
  - When `raw` is any other value (including `None`, `0`, `False`, `[]`, `{}`, `dict`, `list`, `int`, `Struct` — do NOT bypass `content_type` for `None`):
    - If `let Some(ct) = content_type`:
      - Read `let encode_attr = ct.getattr(pyo3::intern!(py, "encode"))?;` (never `ct.call_method1("encode", ...)` — `ResponseContentType.encode` is a `BodyEncoder | None` data attribute holding a 2-arg callable `(raw, type_encoders) -> bytes`).
      - Read `let encoded_header = ct.getattr(pyo3::intern!(py, "encoded_header"))?.cast::<PyBytes>()?.as_bytes().to_vec();`.
      - If `encode_attr.is_none()`: run the existing `ENCODE_JSON_BYTES_FN` fast path and submit with `encoded_header` (encoding `None` as `b"null"` on JSON routes).
      - Else: invoke `let encoded_any = encode_attr.call1((raw, py.None()))?;` (passing `(raw, None)` — routes with non-empty `type_encoders` continue using `_await_async_item`; on `text/*` routes `_encode_text_body` returns `b""` for falsy values including `None` and raises `_UnrenderableMediaTypeError` for truthy non-raw objects; on MsgPack routes `_encode_msgpack_body` returns MessagePack bytes) and submit the returned bytes (`PyBytes` zero-copy or `with_buffer_slice`) with `encoded_header`.
    - If `content_type` is `None`: keep existing `ENCODE_JSON_BYTES_FN` + `JSON_CONTENT_TYPE_COMPACT` fast path.
- In `try_submit_native_special_checked` (lines 101–165):
  - Right after the `GrpcResponseStream` check (line 127) and BEFORE the `MSGSPEC_STRUCT_TYPE` / `hasattr` probes, check `let is_topic_sub = raw.is_instance_of::<crate::sse::TopicSubscription>();` so `TopicSubscription` always enters `_dispatch_special_return` with `default_status` (or invokes `crate::sse::submit_topic_subscription` directly when `is_topic_sub`) and never falls into JSON serialization.

## Edge Cases & Error Semantics

- Tuples of length `< 2` or `> 6` in `drive_native_batch` raise `PyTypeError` (preserving live `src/rs/vertebra-py/src/asgi/batch.rs:498` error semantics).
- Element 4 (`raw_header`) being `None` is valid (treats as absent); passing a non-`bytes`/non-`None` object raises `PyTypeError`.
- Returning `Response(...)`, `TopicSubscription(...)`, `GrpcResponseStream(...)`, or `StreamingResponse(...)` from a route with `raw_header` set takes the special/direct-submit path and does NOT have its headers clobbered by `raw_header`.
- Returning `None` from a `text/plain` route (`content_type.encode = partial(_encode_text_body, ...)`) calls `encode(None, None)` -> returns `b""` with `text/plain; charset=utf-8`; returning `None` from a JSON route (`content_type.encode is None`) returns `b"null"` with `application/json`.
- Exceptions raised by `encode_attr.call1((raw, py.None()))` (including `_UnrenderableMediaTypeError`) route through `handle_inline_native_error` / `ProtocolFinalizer::on_return` -> `prepare_native_error_response_logged` -> `_format_default_native_error` so `500` responses carry `exc.response_content_type` (`#351`).
- `AsgiScope` mutation of `scope["path_params"]` reflects in subsequent lookups (`scope["path_params"]["x"] = "1"` stays cached at index 16).
- `AsgiScope` on `full_path = "//api//a%2Fb/"` with `root_path = "/api"` normalizes to `"/api/a%2Fb"`, strips `"/api"` to `"/a%2Fb"`, then percent-decodes to `"/a/b"`, leaving `raw_path` untouched.

## Public-Seam Test Blueprint

- Add Rust `#[cfg(test)]` unit tests in `src/rs/vertebra-py/src/asgi/scope.rs` and `src/rs/vertebra-py/src/asgi/finalize.rs` (checked with `cargo check --tests` here; full Python pytest verification runs after rebuild in `ch01:t13`, `ch01:t15`, and `ch01:t17`):
  - `AsgiScope` path normalization before `strip_root_path` (`"//api//items/"` with `root_path="/api"` -> `path == "/items"`, `"/a//b/"` -> `path == "/a/b"`, `raw_path` untouched), custom method (`PROPFIND`), and bit-16 `path_params` decoded from canonical `[name_len: u8][name][value_len: u16 LE][value]` wire bytes.
  - `drive_native_batch` tuple lengths `2..=6` validation, `ResponseContentType` attribute-based `encode` dispatch (including `None` on JSON vs `text/*` and `encoded_header` attachment), and `TopicSubscription` check precedence.

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --tests
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
```

## Acceptance Criteria

- `AsgiScope` reads custom methods from `batch.method()`, normalizes `full_path` before `strip_root_path` and `percent_decode_utf8` while leaving `raw_path` untouched, clears bit 16 of `deleted_known` when `path_params_raw` is non-empty, and decodes `path_params` via `path_params_dict`.
- Zero `method_name()` calls remain in `asgi/scope.rs` or `asgi/batch.rs`, and `ProtocolFinalizer::Native::error_meta` stores `Cow<'static, str>`.
- `drive_native_batch` accepts 2..=6 element tuples carrying `raw_header` and optional `ResponseContentType`, applying `raw_header` in Rust for raw string/bytes results and reading `ct.getattr("encode")` / `ct.getattr("encoded_header")` for non-raw results (including `None`) on both inline and yielded paths.
- `try_submit_native_special_checked` explicitly catches `crate::sse::TopicSubscription` before attribute probes.
- `vertebra-py` passes `cargo check --tests` and `cargo clippy --all-targets -- -D warnings`.

## Notes & Discoveries

- `ch01:t17` deletes the `_with_route_content_type` async wrapper in `_handler_spec.py` and passes `(req_id, coro, status, req, ct.raw_header, ct)` from both `_dispatch.py` and `src/py/vertebra/server/worker.py::_process_native_batch` into `drive_native_batch`.
