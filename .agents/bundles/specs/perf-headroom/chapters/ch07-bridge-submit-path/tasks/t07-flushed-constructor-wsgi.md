---
type: Task
id: "perf-headroom:ch07:t07"
chapter_id: ch07-bridge-submit-path
title: WSGI builds flushed responses through the constructor
description: Build every flushed response in wsgi/runner.rs through FlushedProtocolResponse::new, and read headers_raw in wsgi/pool.rs as a slice, so t08 can change the header type without touching either file.
status: stable
state: pending
priority: P2
verification_strategy: refactor_existing_tests
worksheet_format: compact
depends_on: ["perf-headroom:ch07:t06"]
read_set:
  - src/rs/vertebra-py/src/asgi/finalize.rs
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-py/src/wsgi/pool.rs
files:
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-py/src/wsgi/pool.rs
tests:
  - src/rs/vertebra-py/src/wsgi/runner.rs
  - src/rs/vertebra-py/src/wsgi/pool.rs
estimated_loc: 70
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: flushed
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::FlushedProtocolResponse
    title: "Flushed response constructor from t06"
  - id: runner
    resource: repo:src/rs/vertebra-py/src/wsgi/runner.rs
    title: "WSGI flushed response construction"
  - id: pool
    resource: repo:src/rs/vertebra-py/src/wsgi/pool.rs
    title: "WSGI pool flushed response submit"
tags: [refactor, worker-bridge]
---

# ch07:t07 — WSGI Builds Flushed Responses Through the Constructor

## Objective & Scope Boundary

t06 added `FlushedProtocolResponse::new` and moved the ASGI and RSGI sites onto it.[^flushed] This task moves the WSGI sites, so t08 changes the header type in `finalize.rs` and `transport.rs` only. Requirement R7.4, preparation; no behaviour changes and no keep rule applies.

In scope: the struct literals in `wsgi/runner.rs`[^runner] and the one `headers_raw.as_slice()` read in `wsgi/pool.rs`.[^pool] Out of scope: the WSGI state struct's own `headers_raw: Vec<u8>` field.

## Bounded Read Manifest

- `finalize.rs`: `FlushedProtocolResponse::new` (signature only).
- `wsgi/runner.rs`: `grep -n "FlushedProtocolResponse {" src/rs/vertebra-py/src/wsgi/runner.rs` lists seven literals, all before the `tests` module.
- `wsgi/pool.rs`: the `ResponseSubmitter::submit_raw_inner(.., flushed.headers_raw.as_slice(), ..)` call.

## Contracts & Edge Cases

- Every `FlushedProtocolResponse` struct literal in `wsgi/runner.rs` becomes `FlushedProtocolResponse::new(request_id, status, headers_raw, body)` with the same values, following t06's header argument rules: `std::mem::take(&mut st.headers_raw)` passes its `Vec<u8>`, and `ERROR_500_HEADERS_RAW` passes the constant itself with no `.to_vec()`.
- `wsgi/pool.rs` passes `&flushed.headers_raw[..]` in place of `flushed.headers_raw.as_slice()`. It is the same slice for a `Vec<u8>` and for a `Cow<'static, [u8]>`.
- `decode_headers_raw(&flushed.headers_raw)` in `runner.rs` takes `&[u8]` and stays as it is.
- Behaviour, bytes, and errors are unchanged.

## Test Matrix

| Test | Change |
| --- | --- |
| `wsgi::` unit tests in `vertebra-py` | Pass unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
rm -rf /dev/shm/test-* 2>/dev/null || true
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)
(cd src/rs && cargo test -p vertebra-py --lib -q -- wsgi::)
grep -rn "FlushedProtocolResponse {" src/rs/vertebra-py/src --include=*.rs
grep -rn "headers_raw.as_slice()" src/rs/vertebra-py/src/wsgi
```

The first `grep` prints only the struct definition, its `impl` block, function signatures that return the type, and the literals inside the `transport.rs` tests module. The second prints nothing.

## Acceptance Criteria

- No struct literal of `FlushedProtocolResponse` remains outside `transport.rs` tests.
- All `wsgi::` tests pass; Clippy is clean.

[^flushed]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::FlushedProtocolResponse
[^runner]: repo:src/rs/vertebra-py/src/wsgi/runner.rs
[^pool]: repo:src/rs/vertebra-py/src/wsgi/pool.rs
