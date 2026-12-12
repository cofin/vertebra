---
type: Task
id: "perf-headroom:ch07:t08"
chapter_id: ch07-bridge-submit-path
title: Flushed responses borrow constant headers
description: FlushedProtocolResponse.headers_raw becomes Cow<'static, [u8]> and the header constants become statics, so the JSON, 500, and 413 headers are borrowed instead of copied; only finalize.rs and transport.rs change.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch07:t07"]
read_set:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/transport.rs
files:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/transport.rs
tests:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/transport.rs
estimated_loc: 100
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: flushed
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::FlushedProtocolResponse
    title: "Flushed response struct, constructor, and constant headers"
  - id: prepare
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_flushed_response
    title: "JSON header on native returns"
  - id: submit-flushed
    resource: repo:src/rs/vertebra-py/src/transport.rs::ResponseSubmitter
    title: "submit_batch_flushed"
  - id: flushed-test
    resource: repo:src/rs/vertebra-py/src/transport.rs::submit_batch_flushed_preserves_owned_pointers_and_handles_variants
    title: "Existing flushed pointer test"
tags: [zero-copy, worker-bridge]
---

# ch07:t08 — Flushed Responses Borrow Constant Headers

## Objective & Scope Boundary

`prepare_native_flushed_response` copies `JSON_CONTENT_TYPE_COMPACT` into a `Vec` for every JSON native return, in both topologies, and error paths copy `ERROR_500_HEADERS_RAW` and `ERROR_413_HEADERS_RAW` the same way.[^prepare][^flushed] After t06 and t07 every site builds the struct through `FlushedProtocolResponse::new`. This task changes the field and the constructor bound, so constants are borrowed. Requirement R7.4, flushed half.

`Cow` is chosen over `Bytes`. `Bytes::from(Vec<u8>)` allocates a shared header when the vector's length differs from its capacity, which would add an allocation on the shared-memory path.

The saving is one 31-byte allocation per JSON native return, which is likely below the spread of `drive_native_struct_return`. A revert under the keep rule is the likely outcome; the task still lands its measurement in a commit body.

## Bounded Read Manifest

- `finalize.rs`: `FlushedProtocolResponse`, `FlushedProtocolResponse::new`, the three header constants, `prepare_native_flushed_response`, `tests`.
- `transport.rs`: `ResponseSubmitter::submit_batch_flushed`[^submit-flushed], `submit_batch_flushed_preserves_owned_pointers_and_handles_variants`.[^flushed-test]

## Contracts & Edge Cases

- `pub(crate) headers_raw: Cow<'static, [u8]>` on `FlushedProtocolResponse`.
- `FlushedProtocolResponse::new` takes `headers_raw: impl Into<Cow<'static, [u8]>>`. Call sites do not change: a `&'static [u8]` constant becomes `Cow::Borrowed`, a `Vec<u8>` becomes `Cow::Owned`, and `Vec::new()` becomes an empty `Cow::Owned` without allocating.
- `ERROR_500_HEADERS_RAW` and `ERROR_413_HEADERS_RAW` become `static` items of type `&[u8]`, keeping their visibility. `JSON_CONTENT_TYPE_COMPACT` is `static` already when t05 was kept; otherwise this task makes it `static` too.
- `submit_batch_flushed` shared-memory branch passes `&item.headers_raw` where it passed `item.headers_raw.as_slice()`.
- `submit_batch_flushed` embedded branch: `Cow::Borrowed(s)` gives `Bytes::from_static(s)`, `Cow::Owned(v)` gives `Bytes::from(v)`, and an empty header gives `Bytes::new()`.
- Bytes handed to the server and written into the ring are unchanged.
- If `cargo check -p vertebra-py` reports a site outside these two files, stop and report it; t06 and t07 cover every construction and `as_slice()` read found at planning time.

## Test Matrix

| Test | Change |
| --- | --- |
| `plain_struct_and_enc_hook_serialization_fastpath` (`finalize.rs`) | Also assert `matches!(flushed_order.headers_raw, Cow::Borrowed(_))`; the existing byte equality stays |
| `prepare_native_error_response_logged_falls_back_for_base_exception` (`finalize.rs`) | Also assert `matches!(base_resp.headers_raw, Cow::Borrowed(_))` |
| `submit_batch_flushed_preserves_owned_pointers_and_handles_variants` (`transport.rs`) | Build its items with `FlushedProtocolResponse::new`. Add an item with `JSON_CONTENT_TYPE_COMPACT` and assert the delivered `headers_raw.as_ptr()` equals `JSON_CONTENT_TYPE_COMPACT.as_ptr()`, which holds because the constant is a `static`. The existing owned-pointer assertion still holds. |
| ASGI, RSGI, and WSGI suites in `vertebra-py` | Pass unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- asgi:: rsgi:: wsgi:: transport::)
```

Benchmark with the chapter's Measurement Procedure, five interleaved rounds per side:

```bash
"$PYO3_PYTHON" -c "from tools.benchmarks.micro import benchmark_drive_native_struct_return as b; print(b(iterations=20000))"
```

Record `median_ns` and `p99_ns` per side. Keep rule: the change stays only if the median improves by more than the spread, where spread is the larger of the two sides' maximum minus minimum. Otherwise restore both files from the parent commit; t06 and t07 stay, because they change no behaviour. The numbers then go in the body of an empty commit (`git commit --allow-empty`).

## Acceptance Criteria

- No `.to_vec()` remains on `JSON_CONTENT_TYPE_COMPACT`, `ERROR_500_HEADERS_RAW`, or `ERROR_413_HEADERS_RAW` in `vertebra-py/src` outside tests.
- Before the keep decision, all listed tests pass.
- The commit body holds the micro table and whether the change was kept.

[^flushed]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::FlushedProtocolResponse
[^prepare]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::prepare_native_flushed_response
[^submit-flushed]: repo:src/rs/vertebra-py/src/transport.rs::ResponseSubmitter — `submit_batch_flushed`
[^flushed-test]: repo:src/rs/vertebra-py/src/transport.rs::submit_batch_flushed_preserves_owned_pointers_and_handles_variants
