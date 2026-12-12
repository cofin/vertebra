---
type: Task
id: "perf-headroom:ch07:t06"
chapter_id: ch07-bridge-submit-path
title: ASGI and RSGI build flushed responses through one constructor
description: Add FlushedProtocolResponse::new with a headers_raw parameter of type impl Into<Vec<u8>>, and build every flushed response in asgi/finalize.rs, asgi/protocol.rs, and rsgi/http.rs through it, so t08 can change the header type without touching these files.
status: stable
state: pending
priority: P2
verification_strategy: refactor_existing_tests
worksheet_format: compact
depends_on: ["perf-headroom:ch07:t05"]
read_set:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
files:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/asgi/protocol.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
tests:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
estimated_loc: 130
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: flushed
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::FlushedProtocolResponse
    title: "Flushed response struct and header constants"
  - id: protocol
    resource: repo:src/rs/vertebra-py/src/asgi/protocol.rs
    title: "ASGI flushed response construction"
  - id: rsgi
    resource: repo:src/rs/vertebra-py/src/rsgi/http.rs
    title: "RSGI flushed response construction"
tags: [refactor, worker-bridge]
---

# ch07:t06 — ASGI and RSGI Build Flushed Responses Through One Constructor

## Objective & Scope Boundary

`FlushedProtocolResponse` is built with struct literals in four files, and two more read `headers_raw` as a `Vec`.[^flushed] Changing `headers_raw` to `Cow<'static, [u8]>` (t08) would touch six source files at once. This task and t07 move every construction site onto one constructor whose header parameter accepts both a `Vec<u8>` and a `&'static [u8]` today and after t08, so t08 edits only `finalize.rs` and `transport.rs`. Requirement R7.4, preparation; no behaviour changes and no keep rule applies.

In scope: the struct literals in `asgi/finalize.rs`, `asgi/protocol.rs`, and `rsgi/http.rs`.[^protocol][^rsgi] Out of scope: `wsgi/runner.rs` and `wsgi/pool.rs` (t07), `transport.rs` and its test literals (t08), and `PendingStreamFlush` and the other state structs that also have a `headers_raw` field.

## Bounded Read Manifest

- `finalize.rs`: `FlushedProtocolResponse`, `prepare_native_flushed_response`, `prepare_native_error_response`, the literal at the `Response` branch of the error path, header constants.
- Construction sites: `grep -n "FlushedProtocolResponse {" src/rs/vertebra-py/src/asgi/finalize.rs src/rs/vertebra-py/src/asgi/protocol.rs src/rs/vertebra-py/src/rsgi/http.rs` lists nine literals in `finalize.rs`, seven in `protocol.rs`, and five in `rsgi/http.rs`, plus function signatures that return the type.

## Contracts & Edge Cases

```rust
impl FlushedProtocolResponse {
    /// Build a flushed response from its status, compact headers, and prepared body.
    #[inline]
    pub(crate) fn new(
        request_id: u64,
        status: u16,
        headers_raw: impl Into<Vec<u8>>,
        body: PreparedRawBody,
    ) -> Self;
}
```

- Every struct literal of `FlushedProtocolResponse` in the three files becomes a `FlushedProtocolResponse::new(..)` call with the same four values.
- Header arguments:
  - A header constant is passed as itself: `ERROR_500_HEADERS_RAW`, `ERROR_413_HEADERS_RAW`, `JSON_CONTENT_TYPE_COMPACT`, with no `.to_vec()`. `From<&[u8]> for Vec<u8>` copies it, exactly as `.to_vec()` does today.
  - An encoded or taken header is passed as its `Vec<u8>`: `encode_headers_compact(..)`, `std::mem::take(&mut st.headers_raw)`, a local `headers_raw`.
  - An empty header is `Vec::new()`; type inference resolves it through the `Into<Vec<u8>>` bound.
- Bodies keep their `PreparedRawBody` values unchanged.
- Read sites that pass `&flushed.headers_raw` to a `&[u8]` parameter stay as they are; they also compile once the field is a `Cow`.
- The struct definition and its fields stay as they are; `transport.rs` tests keep their literals until t08.
- Clippy stays clean: no call site uses `.into()` on a value of the target type.

## Test Matrix

| Test | Change |
| --- | --- |
| `plain_struct_and_enc_hook_serialization_fastpath`, `prepare_native_error_response_logged_falls_back_for_base_exception`, and the rest of `asgi::finalize::tests` | Pass unchanged |
| `asgi::` and `rsgi::` unit tests in `vertebra-py` | Pass unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- asgi:: rsgi::)
grep -n "FlushedProtocolResponse {" src/rs/vertebra-py/src/asgi/finalize.rs src/rs/vertebra-py/src/asgi/protocol.rs src/rs/vertebra-py/src/rsgi/http.rs
```

The `grep` prints only the struct definition, its `impl` block, and function signatures that return the type.

## Acceptance Criteria

- No struct literal of `FlushedProtocolResponse` remains in the three files.
- No `.to_vec()` call on `ERROR_500_HEADERS_RAW`, `ERROR_413_HEADERS_RAW`, or `JSON_CONTENT_TYPE_COMPACT` remains in the three files outside tests.
- All listed tests pass; Clippy is clean.

[^flushed]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::FlushedProtocolResponse
[^protocol]: repo:src/rs/vertebra-py/src/asgi/protocol.rs
[^rsgi]: repo:src/rs/vertebra-py/src/rsgi/http.rs
