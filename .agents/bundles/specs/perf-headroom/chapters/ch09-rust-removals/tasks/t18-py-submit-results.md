---
type: Task
id: "perf-headroom:ch09:t18"
chapter_id: ch09-rust-removals
title: Remove submit_results
description: Delete _vertebra.submit_results with its registration and stub entry, delete ResponseSubmitter::submit_batch_raw_inner, which only submit_results calls, and reduce the shared bridge test to its submit_response half.
status: stable
state: pending
priority: P3
verification_strategy: static_check
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t04", "perf-headroom:ch09:t17"]
read_set:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
files:
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-py/src/transport.rs
estimated_loc: 80
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::submit_results
    title: "Unused batch response submission function"
  - id: py-lib
    resource: repo:src/rs/vertebra-py/src/lib.rs
    title: "_vertebra function registrations"
  - id: py-stub
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "_vertebra type stub"
tags: [cleanup, pyo3, stubs]
---

# ch09:t18 — Remove submit_results

## Objective & Scope Boundary

`_vertebra.submit_results` has no Python, tool, or document reference (R9.4).[^py-stub] It duplicates the batch path that Python reaches through `submit_batch_raw` and `ResponseSubmitter`.[^py-transport] `ResponseSubmitter::submit_batch_raw_inner` has one caller, the shared-memory branch of `submit_results`, so it goes in the same edit. ch07 keeps `submit_batch_raw_inner` unchanged and lists it as reached only through `submit_results`.

This task runs after ch09:t04, which edits `vertebra-py/src/transport.rs`, and after ch09:t17, which edits `_vertebra.pyi`. `_vertebra.pyi` has no `from __future__ import annotations` line.

## Bounded Read Manifest

- `transport.rs`: `ResponseSubmitter::submit_batch_raw_inner`, `submit_results`, and test `submit_results_and_submit_response_preserve_zero_copy_bodies_on_bridge`.
- `lib.rs`: the `transport::submit_results` registration.[^py-lib]
- `_vertebra.pyi`: the `"submit_results"` entry in `__all__` and its stub.

## Contracts & Edge Cases

Removal search before the edit:

```bash
grep -rnw --exclude-dir=target -e submit_results -e submit_batch_raw_inner \
  src/rs src/py tools docs .agents/bundles/knowledge .agents/bundles/product
```

Expected hits, from the plan commit:

- `vertebra-py/src/transport.rs`: the `submit_batch_raw_inner` definition, `submit_results` with its `#[pyo3(name = ...)]` line, its call to `submit_batch_raw_inner`, and the bridge test.
- `vertebra-py/src/lib.rs`: the registration.
- `_vertebra.pyi`: the `__all__` entry and the stub.
- `knowledge/domains/ipc/transport-and-rings.md` and `knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md`, rewritten in ch09:t19.
- Unrelated: `src/rs/vertebra-redis/src/py_client.rs` and `src/py/vertebra/_redis.pyi`, the Redis pipeline method `submit_results`, which stays.

Any other hit in `src/py`, or `"submit_results"` as a quoted string in `src/rs` outside `vertebra-redis`, stops the task.

| File | Change |
| --- | --- |
| `transport.rs` | Delete `submit_results` and `ResponseSubmitter::submit_batch_raw_inner`. Rename the test to `submit_response_preserves_zero_copy_body_on_bridge` and keep only the `submit_response` half. |
| `lib.rs` | Delete the `transport::submit_results` registration. |
| `_vertebra.pyi` | Delete the `__all__` entry and the stub. |

Assertions dropped with the `submit_results` half: request id, status, body pointer, and headers on the batch sink. `submit_batch_flushed_preserves_owned_pointers_and_handles_variants` in the same file asserts the same batch-sink properties through the production `ResponseSubmitter` path.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `transport::tests::submit_response_preserves_zero_copy_body_on_bridge` | One response reaches the single sink with id 42, status 202, the original body pointer, and compact `x-mode: single` headers. |
| `transport::tests::submit_batch_flushed_preserves_owned_pointers_and_handles_variants` | Unchanged. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-py --all-targets -- -D warnings)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo test -q -p vertebra-py --lib -- transport::
)
uv run --no-sync maturin develop --uv -r
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/_vertebra.pyi
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

## Acceptance Criteria

- Every Verification command passes.
- The removal search after the edit finds only the two knowledge lines and the two `vertebra-redis` hits.

[^py-transport]: repo:src/rs/vertebra-py/src/transport.rs::submit_results
[^py-lib]: repo:src/rs/vertebra-py/src/lib.rs
[^py-stub]: repo:src/py/vertebra/_vertebra.pyi
