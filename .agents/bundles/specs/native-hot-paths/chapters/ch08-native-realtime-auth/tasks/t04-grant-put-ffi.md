---
type: Task
id: native-hot-paths:ch08:t04
chapter_id: ch08-native-realtime-auth
title: realtime_grant_put FFI and stubs
description: Expose _vertebra.realtime_grant_put, routed to the embedded bridge sink or the shared grant region, with its stub and stubtest coverage.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: ["native-hot-paths:ch08:t02"]
read_set:
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-py/src/broker.rs
  - src/rs/vertebra-py/src/transport.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
files:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-py/src/realtime.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
tests:
  - src/rs/vertebra-core/src/bridge.rs
  - src/py/tests/unit/server/test_realtime_grants.py
estimated_loc: 230
plan_revision: 1
plan_commit: null
commit: 3dac329b
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch08-native-realtime-auth/spec.md
    title: Chapter spec, section 2.5
tags: [realtime, ffi, pyo3, authorization]
---
# realtime_grant_put FFI and stubs

## Objective & Scope Boundary

Python inserts a ticket grant into the ingress store with one call that works in the embedded and SHM topologies. [^chapter-spec]

In scope: the grant sink on `BatchBridge`, `vertebra-py/src/realtime.rs`, module registration, and the stub. Out of scope: registering the sink and creating the region (t05), calling the function from the mount (t07).

## Bounded Read Manifest

- `bridge.rs`: `PubSubSink`, `set_pubsub_sink`, `clear_pubsub_sink`, `publish_pubsub`, and the three struct literals that initialize `pubsub_sink`.
- `vertebra-py/src/broker.rs`: `pubsub_publish_bytes`, for the `VERTEBRA_TRANSPORT_MODE` check and the `BatchBridge::get()` order.
- `transport.rs`: `with_buffer_slice`.
- `lib.rs`: where `broker::pubsub_publish` is added to the module.
- `_vertebra.pyi`: `__all__` ordering and the `pubsub_publish` entry.

## Symbol & Signature Contracts

`vertebra-core/src/bridge.rs`:

```rust
pub type RealtimeGrantSink = Arc<dyn Fn(GrantRecord) -> GrantPut + Send + Sync>;
impl BatchBridge {
    pub fn set_realtime_grant_sink(&self, sink: RealtimeGrantSink);
    pub fn clear_realtime_grant_sink(&self);
    pub fn put_realtime_grant(&self, record: GrantRecord) -> Option<GrantPut>;
}
```

`put_realtime_grant` clones the sink out of the `RwLock` and calls it without holding the lock. It returns `None` when no sink is registered.

`vertebra-py/src/realtime.rs`:

```rust
#[pyfunction]
#[pyo3(signature = (digest, mount, audience, origin, topic, session, expires_at_ms, session_expires_at_ms))]
pub fn realtime_grant_put(
    py: Python<'_>,
    digest: &[u8],
    mount: &str,
    audience: &str,
    origin: &str,
    topic: &str,
    session: &Bound<'_, PyAny>,
    expires_at_ms: u64,
    session_expires_at_ms: u64,
) -> PyResult<bool>;

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>;
```

The stub entry is the Python signature in chapter spec section 2.5, placed after `pubsub_publish`, with `"realtime_grant_put"` added to `__all__` in sorted position.

Resolution inside the function:

1. Build `GrantRecord`; `session` is read with `with_buffer_slice`. `GrantRecord::validate` errors map to `ValueError`. A digest that is not 32 bytes raises `ValueError`.
2. When `VERTEBRA_TRANSPORT_MODE` is not `shm` and `BatchBridge::get()` returns a bridge whose `put_realtime_grant` returns `Some`, use that outcome.
3. Otherwise read `REALTIME_GRANTS_ENV`. Open the region once through a `static SHARED_GRANTS: OnceLock<Option<SharedGrantTable>>` and call `put(&record, unix_now_ms())`.
4. Otherwise raise `RuntimeError("no Vertebra ingress grant store is reachable")`.

`Stored` returns `true`. `Full` and `Duplicate` return `false`. The function does not call `py.detach`; the work is a short mutex section or a lock-free probe.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Digest of 31 bytes | `ValueError` |
| Topic of 129 bytes | `ValueError` |
| Session of 4097 bytes | `ValueError` |
| No bridge sink and no env var | `RuntimeError` |
| Env var names a missing region | `RuntimeError`, raised on each call (the `OnceLock` caches the failure) |
| Same digest twice | First `True`, second `False` |
| Called from several free-threaded Python threads | Safe: the sink and the shared table are `Send + Sync` |

## Public-Seam Test Blueprint

`bridge.rs` unit test `realtime_grant_sink_roundtrips_and_clears`, modeled on `pubsub_sink_roundtrips_and_handles_suppression_and_clear`.

`src/py/tests/unit/server/test_realtime_grants.py` (new), run in a subprocess per case so the env var and the `OnceLock` start clean:

- `test_put_without_store_raises_runtime_error`
- `test_put_validates_digest_and_limits`
- `test_put_with_missing_region_raises_runtime_error` — the env var names a region that does not exist.

The stored-and-consumed round trip has no Python-only seam, because the consuming side lives in the `vertebra-server` binary. t02 covers the shared table across two handles, and t10 covers worker put and ingress consume through a real server in both topologies.

## Verification

```bash
make dev
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core realtime_grant_sink
uv run --no-sync pytest src/py/tests/unit/server/test_realtime_grants.py -q
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
```

## Acceptance Criteria

- Every blueprint test passes and `stubtest` reports no difference for `vertebra._vertebra`.
- The per-call cost of `realtime_grant_put` is measured in t10 against a live store and recorded there.
- No symbol carries a `Native` or `Vertebra` prefix.

## Notes & Discoveries

`pubsub_publish_bytes` checks `VERTEBRA_TRANSPORT_MODE` before `BatchBridge::get()`. This function uses the same order so an SHM worker never reaches a bridge that another code path initialized.

- `BatchBridge::put_realtime_grant` takes the record by value and returns `None` without a sink, so `realtime_grant_put` passes a clone to the bridge and keeps the original for the shared region. The embedded path therefore copies the session twice (at most 4,096 bytes each).
- The grant sink has no pending list. Unlike `publish_discovery`, a grant put before `set_realtime_grant_sink` returns `None` and the function moves on to the shared region or raises `RuntimeError`.
- `SHARED_GRANTS` caches `None` for an absent variable, an unparsable value, and a region that does not exist. A worker must have `VERTEBRA_REALTIME_GRANTS` set and the region created before its first `realtime_grant_put` call; t05 creates the region before workers spawn.
- `realtime_grant_put` carries `#[allow(clippy::too_many_arguments)]`: the signature in chapter spec section 2.5 has eight Python arguments plus `py`.
- The stub entry sits after `discovery_publish`, which ch09 placed directly after `pubsub_publish`.
- `make dev-ext EXT=core` rebuilds only `_vertebra` and is enough for this task's Python and stubtest checks.

- `BatchBridge::put_realtime_grant` returns `Result<GrantPut, Box<GrantRecord>>`; without a sink the record comes back and `realtime_grant_put` writes it to the shared region, so the session is copied once. The box keeps `clippy::result_large_err` clean and allocates only on the no-sink path.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.5.
