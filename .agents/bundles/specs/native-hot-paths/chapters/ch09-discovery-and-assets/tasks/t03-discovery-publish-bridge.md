---
type: Task
id: native-hot-paths:ch09:t03
chapter_id: ch09-discovery-and-assets
title: Discovery publish bridge and binding
description: Add the BatchBridge discovery sink, the shared-memory withdraw frame, and the _vertebra.discovery_publish function with its stub.
status: draft
state: pending
priority: high
verification_strategy: unit-test
worksheet_format: full
depends_on: []
read_set:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/broker.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/unit/server/test_pubsub_bridge.py
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
files:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-py/src/discovery.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-core/src/bridge.rs
  - src/py/tests/unit/server/test_discovery_documents.py
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: topologies
    resource: .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
    title: Runtime topologies and Python embedding
tags: [discovery, pyo3, ffi, topologies]
---
# t03 — Discovery publish bridge and binding

## Objective & Scope Boundary

Python needs one call that tells the ingress a discovery document changed, in both topologies. [^topologies] This task adds that call and the two transports beneath it. It follows the existing `pubsub_publish` design: a `BatchBridge` sink when embedded, a lease-table channel frame under shared memory. It does not install the sink or drain the channel (t04).

## Bounded Read Manifest

- `bridge.rs`: `PubSubSink`, `set_pubsub_sink`, `publish_pubsub`, `SHM_PUBSUB_CHANNEL`, `encode_shm_pubsub_frame`, `decode_shm_pubsub_frame`, and the three `BatchBridge` constructors.
- `vertebra-py/src/broker.rs`: `pubsub_publish_bytes`, `pubsub_publish`, `resolve_env_lease_table`.
- `vertebra-py/src/transport.rs::with_buffer_slice`.
- `_vertebra.pyi`: the `__all__` list and the `pubsub_publish` stub.

## Symbol & Signature Contracts

`vertebra-core/src/bridge.rs`: add the items in chapter spec section 2.3 (`DiscoveryUpdate`, `DiscoverySink`, `SHM_DISCOVERY_CHANNEL`, `SHM_DISCOVERY_MAX_PATH_BYTES`, the frame codec, and three `BatchBridge` methods).

`BatchBridge` gains two fields, set in all three constructors:

```rust
discovery_sink: RwLock<Option<DiscoverySink>>,
discovery_pending: Mutex<Vec<DiscoveryUpdate>>,
```

Behavior:

- `publish_discovery`: with a sink, clone it out of the lock, call it, and return its result. Without a sink, replace any pending update for the same path or push a new one, and return true. Return false when 64 distinct paths are already pending.
- `set_discovery_sink`: store the sink, take the pending list, and deliver each update in insertion order.
- `clear_discovery_sink`: drop the sink and leave pending empty.

Frame layout: byte 0 is the path length, then the path bytes, then the ETag bytes. `encode_shm_discovery_frame` returns `Err(total_len)` when the path exceeds `SHM_DISCOVERY_MAX_PATH_BYTES` or the frame exceeds `CHAN_MAX_PAYLOAD_BYTES`. `decode_shm_discovery_frame` returns `None` for a short frame or invalid UTF-8.

New file `vertebra-py/src/discovery.rs`:

```rust
#[pyfunction]
#[pyo3(signature = (path, body, content_type, etag, headers=None, preflight_headers=None))]
pub fn discovery_publish(
    py: Python<'_>,
    path: &str,
    body: &Bound<'_, PyAny>,
    content_type: &str,
    etag: &str,
    headers: Option<Vec<(String, String)>>,
    preflight_headers: Option<Vec<(String, String)>>,
) -> PyResult<bool>;
```

Routing, in this order:

1. `VERTEBRA_TRANSPORT_MODE == "shm"`: encode the frame, publish it on `SHM_DISCOVERY_CHANNEL` through `resolve_env_lease_table()`, and return `Ok(false)`.
2. `BatchBridge::get()` is `Some`: copy the body with `with_buffer_slice` into `Bytes`, call `publish_discovery`, and return its result.
3. Otherwise return `Ok(false)`.

`broker.rs`: `resolve_env_lease_table` becomes `pub(crate)`.

`lib.rs`: `pub mod discovery;` and `m.add_function(wrap_pyfunction!(discovery::discovery_publish, m)?)?;`.

`_vertebra.pyi`: add `"discovery_publish"` to `__all__` in sorted position and the stub from chapter spec section 2.3.

GIL discipline: every step is a bounded copy, a `DashMap` insert, or a lock-free slot claim. The function holds the GIL and does not call `py.detach`.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| `path` not starting with `/` or longer than 180 bytes | `ValueError` |
| `etag` that pushes the frame past 256 bytes | `ValueError` |
| `body` not a buffer | `TypeError` from `with_buffer_slice` |
| Shared-memory mode with no lease table in the environment | `Ok(false)` |
| No bridge and not shared memory (tests, other ASGI servers) | `Ok(false)` |
| Sink returns false (document rejected by the cache) | `Ok(false)` |
| Windows | Step 1 is compiled out as in `pubsub_publish_bytes`; steps 2 and 3 apply |

## Public-Seam Test Blueprint

Rust unit tests in `bridge.rs`, using the test constructor already used by `pubsub_sink_roundtrips_and_handles_suppression_and_clear`:

- `discovery_sink_delivers_pending_then_live`: two updates for one path and one for another before the sink; the sink receives two updates in order, then a live one.
- `discovery_pending_is_bounded`: the 65th distinct path returns false.
- `shm_discovery_frame_roundtrips_and_rejects_oversize`.

Python test, new file `src/py/tests/unit/server/test_discovery_documents.py`:

- `test_discovery_publish_without_server_returns_false`: `_vertebra.discovery_publish("/.well-known/x.json", b"{}", "application/json", '"e"')` returns `False`.
- `test_discovery_publish_rejects_invalid_path`: a relative path raises `ValueError`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib -- discovery
make dev-ext EXT=core
uv run --no-sync pytest src/py/tests/unit/server/test_discovery_documents.py -q
make stubtest
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core -p vertebra-py --all-targets -- -D warnings)
```

`make dev-ext EXT=core` must run before the Python test because the binding lives in the `_vertebra` extension.

## Acceptance Criteria

- The three Rust tests and two Python tests pass.
- `make stubtest` reports no drift for `_vertebra`.
- A timing loop of 10,000 calls to `discovery_publish` with a 2 KiB body and no server reports a mean under 2 µs per call on a debug build. Record the number here at sync time.

```bash
uv run --no-sync python -m timeit -s "from vertebra._vertebra import discovery_publish as p; b=b'x'*2048" "p('/.well-known/x.json', b, 'application/json', '\"e\"')"
```

## Notes & Discoveries

- `bridge.rs`, `lib.rs`, and `_vertebra.pyi` are also edited by ch06, ch07, and ch08. This task adds one module line, one `add_function` line, one `__all__` entry, and one stub.
- The lease-table channel carries at most 256 bytes per frame, so it cannot carry document bodies. The frame carries the path and ETag only.
- Timing on a debug `_vertebra` build (macOS arm64, CPython 3.12, 2 KiB body): 1.51 µs per call with no server (`200000 loops, best of 5`), and 1.37 µs per call with an initialized bridge and no sink (`10000 loops, best of 5`, pending-list replace path).
- `discovery_publish` validates the path and the frame length before routing, so the `ValueError` cases are the same in every topology. A path of 180 bytes leaves 75 bytes for the ETag.
- `test_discovery_publish_without_server_returns_false` runs the call in a fresh interpreter. Other unit tests call `init_transport()`, which sets the process-wide `BatchBridge`; from then on a publish with no sink is held as pending and returns `True`.
- `resolve_env_lease_table` caches the lease table by `(fd, size, st_dev, st_ino)`. On macOS `fstat` reports `st_dev == 0` and `st_ino == 0` for a shared-memory descriptor, so a second `LeaseBroker` that reuses the descriptor number resolves to the first broker's table. `test_pubsub_bridge.py::test_pubsub_publish_shm_mode_frames_and_delivers_payloads` fails for every parameter after the first on macOS for this reason, and a shared-memory discovery frame test in the same process would too. The cache key is unchanged by this task.

[^topologies]: [Runtime topologies and Python embedding](../../../../../knowledge/architecture/runtime/topologies-and-embedding.md).
