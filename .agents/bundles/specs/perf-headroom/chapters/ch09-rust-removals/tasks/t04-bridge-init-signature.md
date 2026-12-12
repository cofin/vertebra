---
type: Task
id: "perf-headroom:ch09:t04"
chapter_id: ch09-rust-removals
title: BatchBridge::init takes only max_workers
description: Change BatchBridge::init to init(max_workers) at all eleven call sites, keep init_transport's Python signature with inert sizing arguments, and add a Python test that calls init_transport with all four keywords.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t03"]
read_set:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/py/vertebra/server/worker.py
  - src/py/tests/unit/ffi/test_ffi.py
files:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
  - src/rs/vertebra-http/tests/it/collector.rs
  - src/rs/vertebra-http/tests/it/streaming_body.rs
  - src/rs/vertebra-http/tests/it/http3_quic.rs
  - src/rs/vertebra-http/benches/server_throughput.rs
  - src/py/tests/unit/ffi/test_ffi.py
tests:
  - src/py/tests/unit/ffi/test_ffi.py
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
estimated_loc: 75
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-bridge
    resource: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
    title: "BatchBridge::init"
  - id: http-main
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Three startup init calls"
  - id: py-transport
    resource: repo:src/rs/vertebra-py/src/transport.rs::init_transport
    title: "Worker-side bridge init and its sizing arguments"
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py
    title: "Reads the three VERTEBRA_* sizing variables and passes them by keyword"
  - id: ffi-test
    resource: repo:src/py/tests/unit/ffi/test_ffi.py
    title: "Python tests of native transport functions"
tags: [cleanup, ipc, bridge, pyo3]
---

# ch09:t04 — BatchBridge::init Takes Only max_workers

## Objective & Scope Boundary

After ch09:t03, `init` ignores its first three parameters. This task removes them, changing every call site to `BatchBridge::init(max_workers)` (R9.1).[^core-bridge][^http-main] `init_transport` keeps its Python signature; its sizing arguments stay accepted and size nothing (R9.8).[^py-transport] A new Python test calls it with all four keywords.[^ffi-test]

Source files edited: `vertebra-core/src/bridge.rs`, `vertebra-http/src/main.rs`, and `vertebra-py/src/transport.rs`. Every other file under `files` is a test, a test module, or a benchmark with a one-line call change.

## Bounded Read Manifest

- `bridge.rs`: `init`.
- The `BatchBridge::init(` line in each Rust file under `files`.
- `vertebra-py/src/transport.rs`: `init_transport`, its doc, and its `#[pyo3(...)]` attribute.
- `worker.py`: the block that reads `VERTEBRA_SLOT_SIZE`, `VERTEBRA_SLOTS`, `VERTEBRA_BATCH_SIZE` and calls `init_transport`.[^worker]
- `test_ffi.py`: the `from vertebra._vertebra import (...)` block and `test_dekker_request_sleep_helpers_roundtrip`.

## Contracts & Edge Cases

```rust
pub fn init(max_workers: usize) -> Result<(), &'static str>
```

The `let _ = (arena_capacity, slab_capacity, channel_depth);` line from ch09:t03 goes.

| File | Today | After |
| --- | --- | --- |
| `vertebra-http/src/main.rs` (three calls, one in `#[cfg(not(unix))]`, one in `#[cfg(not(feature = "python"))]`) | `BatchBridge::init(256, 1_048_576, 16, config.thread_count.max(1))` | `BatchBridge::init(config.thread_count.max(1))` |
| `vertebra-http/src/dispatcher/bridge.rs` test helper `lock_test_bridge` | `BatchBridge::init(64, 65_536, 16, 1)` | `BatchBridge::init(1)` |
| `tests/it/{server,dispatcher,collector,streaming_body,http3_quic}.rs` | `BatchBridge::init(256, 1_048_576, 4, 1)` | `BatchBridge::init(1)` |
| `benches/server_throughput.rs` | `BatchBridge::init(512, 1_048_576, 4, 1)` | `BatchBridge::init(1)` |
| `vertebra-py/src/transport.rs::init_transport` in-process arm | computes `slab_capacity`, `arena_capacity`, `channel_depth` | `BatchBridge::init(1)`; the three locals go |

`init_transport`:

- Keeps `#[pyo3(name = "init_transport", signature = (mode="inprocess", slot_size=4096, slots=64, batch_size=64))]` and its parameter names, because PyO3 takes the Python keyword names from them.
- Its first statement is `let _ = (slot_size, slots, batch_size);`.
- Its doc gains one line under the mode list: "`slot_size`, `slots`, and `batch_size` are accepted for compatibility and size nothing."
- `"bridge already initialized"` still maps to `Ok(())`.

`worker.py` and `vertebra-py`'s `lock_test_bridge`, which passes the sizes by position, stay unchanged.

In `benches/server_throughput.rs`, the inline comment "Direct dispatch: no bridge, no arena" drops ", no arena" if ch01 left it. ch01 owns the header bullets.

Add to `src/py/tests/unit/ffi/test_ffi.py`, which already imports `init_transport`, `prepare_request_sleep`, and `cancel_request_sleep`, and has no `from __future__ import annotations` line, so the annotation rule needs no edit:

```python
def test_init_transport_accepts_sizing_keywords() -> None:
    """Sizing keywords stay accepted and leave the in-process bridge usable."""
    init_transport(mode="inprocess", slot_size=1, slots=1, batch_size=1)
    init_transport(mode="inprocess", slot_size=1 << 20, slots=1024, batch_size=4096)
    assert prepare_request_sleep() is True
    cancel_request_sleep()
```

Edge cases:

- The `#[cfg(not(unix))]` call cannot build on this host. The acceptance search checks it.
- A second `init_transport` call in the same process returns without error, so test order does not matter.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `test_ffi.py::test_init_transport_accepts_sizing_keywords` | Both keyword calls return without error; the bridge answers `prepare_request_sleep` with `True`. |
| `test_ffi.py::test_dekker_request_sleep_helpers_roundtrip` | Unchanged. |
| `vertebra-py` `transport::` tests through `lock_test_bridge` | Pass unchanged. |
| `vertebra-http` `dispatcher::bridge` tests | Pass unchanged. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo check -q -p vertebra-http --no-default-features --features tls,compression --bins)
```

Run that check once before editing. If it already fails at the base commit, record that in the commit body and rely on the default build for that call site. After the edit:

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --features compression -- -D warnings \
  && cargo check -q -p vertebra-http --no-default-features --features tls,compression --bins)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo test -q -p vertebra-py --lib -- transport:: \
    && cargo test -q -p vertebra-http --features tls,compression --lib -- dispatcher::bridge \
    && cargo test -q -p vertebra-http --features tls,http3,compression --test it --no-run \
    && cargo bench -p vertebra-http --bench server_throughput -- --test
)
uv run --no-sync maturin develop --uv -r
uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py -q --tb=short -k "init_transport or dekker"
uv run --no-sync ruff check src/py/tests/unit/ffi/test_ffi.py
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

## Acceptance Criteria

- Every Verification command passes.
- `grep -rn 'BatchBridge::init(' src/rs` shows only one-argument calls, including the `#[cfg(not(unix))]` call.
- `git diff --stat -- src/py/vertebra` is empty.

[^core-bridge]: repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge
[^http-main]: repo:src/rs/vertebra-http/src/main.rs
[^py-transport]: repo:src/rs/vertebra-py/src/transport.rs::init_transport
[^worker]: repo:src/py/vertebra/server/worker.py
[^ffi-test]: repo:src/py/tests/unit/ffi/test_ffi.py
