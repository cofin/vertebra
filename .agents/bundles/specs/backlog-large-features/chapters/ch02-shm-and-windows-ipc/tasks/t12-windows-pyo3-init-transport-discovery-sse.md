---
type: Task
id: "ch02:t12"
chapter_id: ch02-shm-and-windows-ipc
title: "Enable PyO3 init_transport(mode='shm'), SHM discovery, and SHM sse_drain_detached on Windows (#418)"
description: "Lift Unix-only guards on init_transport(mode='shm') in transport/mod.rs, SHM discovery publishing in discovery.rs, and drain_shm_detached in sse.rs while keeping get_request_notify_fd returning -1 on Windows."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t07"
  - "ch02:t11"
read_set:
  - "src/rs/vertebra-py/src/transport/mod.rs:118-202"
  - "src/rs/vertebra-py/src/discovery.rs:59-188"
  - "src/rs/vertebra-py/src/sse.rs:168-196"
  - "src/py/tests/unit/server/test_pubsub_bridge.py:44-105"
files:
  - src/rs/vertebra-py/src/transport/mod.rs
  - src/rs/vertebra-py/src/discovery.rs
  - src/rs/vertebra-py/src/sse.rs
tests:
  - src/py/tests/unit/server/test_pubsub_bridge.py
estimated_loc: 95
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: pyo3-transport
    resource: "repo:src/rs/vertebra-py/src/transport/mod.rs::init_transport"
    title: "PyO3 init_transport(mode='shm') worker setup"
  - id: pyo3-discovery
    resource: "repo:src/rs/vertebra-py/src/discovery.rs::discovery_publish"
    title: "PyO3 SHM discovery publish and withdraw"
  - id: pyo3-sse
    resource: "repo:src/rs/vertebra-py/src/sse.rs::sse_drain_detached"
    title: "PyO3 SHM SSE detach channel drain"
tags:
  - windows
  - shm
  - transport
  - pyo3
  - issue-418
completed_at: 2026-12-17T16:19:12Z
blocked_reason: null
---

## Objective & Scope Boundary

Enable `init_transport(mode="shm")`, SHM discovery publishing (`discovery_publish`, `discovery_withdraw`), and SHM `sse_drain_detached` on Windows in `vertebra-py` for GitHub issue `#418`, completing the PyO3 worker transport surface after `ch02:t07` and `ch02:t11` [^pyo3-transport] [^pyo3-discovery] [^pyo3-sse].

Scope boundaries:
- Keep `get_request_notify_fd()` returning `-1` on Windows because `asyncio` `loop.add_reader` only supports sockets on Windows (workers poll `get_batch` via `WaitForSingleObject` Event handles).

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport/mod.rs:118-202` — `init_transport` and `get_request_notify_fd` [^pyo3-transport]
- `src/rs/vertebra-py/src/discovery.rs:59-188` — `publish_discovery_shm_with`, `discovery_publish`, `discovery_withdraw` [^pyo3-discovery]
- `src/rs/vertebra-py/src/sse.rs:168-196` — `sse_drain_detached` and `drain_shm_detached` [^pyo3-sse]
- `src/py/tests/unit/server/test_pubsub_bridge.py:44-105` — SHM pubsub bridge tests

## Contracts & Edge Cases

1. **`src/rs/vertebra-py/src/transport/mod.rs`**:
   - Change `#[cfg(unix)]` on `init_transport("shm")` (line 123) to `#[cfg(any(unix, windows))]` so Windows workers call `RingPair::from_env(config)`, install `Transport::new_shared_memory`, and start `closed_streams::start_shm_control_watcher(ring_pair)`.
   - Keep `get_request_notify_fd()` guarded by `#[cfg(unix)]` (returning `-1` on Windows).
2. **`src/rs/vertebra-py/src/discovery.rs`**:
   - Change `#[cfg(unix)]` to `#[cfg(any(unix, windows))]` on `publish_discovery_shm_with`, `publish_discovery_shm`, and SHM branches in `discovery_publish` / `discovery_withdraw` plus the `#[cfg(test)]` `shm_publish_inline_overflow_unlink_and_withdraw_roundtrip` test.
3. **`src/rs/vertebra-py/src/sse.rs`**:
   - Change `#[cfg(unix)]` on `drain_shm_detached` (line 178) to `#[cfg(any(unix, windows))]`.
4. **`src/py/tests/unit/server/test_pubsub_bridge.py`**:
   - Add a unit test verifying `init_transport("shm")` rejects missing env vars with `RuntimeError` mentioning `"failed to init SHM transport"` (not `"SHM transport is not supported on this platform"`), plus verifying SHM `discovery_publish` and `sse_drain_detached` in SHM mode with `LeaseBroker.shm_fd`.

## Test Matrix

- `src/py/tests/unit/server/test_pubsub_bridge.py`: Verify SHM `pubsub_publish`, `init_transport("shm")` error surface, and SHM discovery/SSE detach paths.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-py --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py discovery`
- `make dev-ext EXT=core`
- `uv run --no-sync ruff check src/py/tests/unit/server/test_pubsub_bridge.py`
- `uv run --no-sync pytest src/py/tests/unit/server/test_pubsub_bridge.py -q --tb=short`

## Acceptance Criteria

- `init_transport(mode="shm")`, SHM `discovery_*`, and SHM `sse_drain_detached` are enabled on Windows and pass `cargo test` and `test_pubsub_bridge.py`.
- Clippy, Ruff, and `make dev-ext EXT=core` pass.

## Notes & Discoveries

- Guarded `_POSIXSHMEM` import and `_decode_shm_pubsub_channel_frame` in `src/py/tests/unit/server/test_pubsub_bridge.py` behind `sys.platform != "win32"` so the suite collects and reads temp-backed overflow regions on Windows CI (`ch02:t15`).
- Cross-checking `vertebra-py` for `x86_64-pc-windows-msvc` from Linux fails in `ring`/`aws-lc-sys` build scripts due to missing MSVC `lib.exe`; full Windows compilation and runtime execution of `init_transport(mode="shm")`, `discovery_*`, and `sse_drain_detached` are deferred to the `windows-latest` CI job in `ch02:t15` (and `ch07` knowledge closeout).
- In `test_pubsub_bridge.py`, `sse_drain_detached()` is verified without crashing in SHM mode with `LeaseBroker.shm_fd`, while `drain_shm_detached` requires `SHM_TRANSPORT` (`init_transport("shm")` with `RingPair` env handles, exercised end-to-end by `vtb run` in `test_vertebra_server.py`).
