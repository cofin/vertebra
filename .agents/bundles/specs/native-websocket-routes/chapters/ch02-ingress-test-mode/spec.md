---
type: Spec
flow_id: native-websocket-routes
title: Ingress Test Mode
description: Let the test clients drive LiveState sockets through the ingress realtime path in process, with a Python admission port pinned by shared vectors that the extracted Rust admit_upgrade also runs.
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
parent_flow: native-websocket-routes
chapter_id: ch02-ingress-test-mode
planning_status: complete
depends_on_chapters: [ch01-native-routes]
replan_trigger: null
current_task: null
plan_revision: 3
plan_commit: fca54f3a7
last_verified_checkpoint: null
last_reviewed_commit: 8b93458db
generated: { by: flow/0.40.0, at: 2026-12-11T00:00:00Z }
verified: []
sources:
  - id: realtime-ingress
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "handle_realtime_upgrade, parse_offer, GrantStore, RealtimeOp::encode, run_realtime_connection"
  - id: grant-record
    resource: repo:src/rs/vertebra-core/src/realtime.rs::GrantRecord
    title: "Grant field limits and validation"
  - id: grant-put
    resource: repo:src/rs/vertebra-py/src/realtime.rs::realtime_grant_put
    title: "Python grant put errors and results"
  - id: mount-config
    resource: repo:src/rs/vertebra-http/src/config.rs::RealtimeMountConfig
    title: "Deserializable realtime mount config"
  - id: pubsub
    resource: repo:src/rs/vertebra-http/src/pubsub.rs
    title: "DEFAULT_BROADCAST_CAPACITY"
  - id: live-mount
    resource: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
    title: "ingress_config, attach_ingress, _put_ingress_grant, publish"
  - id: realtime-worker
    resource: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
    title: "handle, encode_reply, collect_realtime_mounts, ingress_eligible_mounts"
  - id: test-client
    resource: repo:src/py/vertebra/testing/_client.py
    title: "Client lifecycle and websocket target resolution"
tags: [testing, live-state, realtime, ingress]
---

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

This chapter delivers root R12, R13, and the ingress half of R14. It ships as the second stacked PR, on top of ch01.

### 1.2 Upstream Execution Baseline

| Fact | Evidence |
| --- | --- |
| `handle_realtime_upgrade` runs upgrade checks, then transport, origin, offer, and grant or credential checks inline | `realtime.rs` [^realtime-ingress] |
| `RealtimeMountConfig` derives `Deserialize`, and `ingress_config` emits the same keys | `config.rs` [^mount-config], `LiveStateTicketMount.ingress_config` [^live-mount] |
| `LocalGrantTable::put` drops expired grants, refuses expired or invalid records and duplicates, and caps at the summed `max_pending` | `realtime.rs` |
| `GrantStore::consume` removes the grant before comparing mount, audience, origin, and topic | `realtime.rs` |
| Grant digests are 32 bytes; mount, audience, origin, and topic hold at most 128 bytes; sessions at most 4096 | `GrantRecord::validate` [^grant-record] |
| `realtime_grant_put` raises `ValueError` for a bad digest or an invalid record, returns `False` for expired, duplicate, or full, and raises `RuntimeError` with no store | `realtime_grant_put` [^grant-put] |
| A socket's send queue holds 64 frames; while it is full the connection stops reading its room, which buffers 1024 messages before the subscriber lags and closes `1013` | `SOCKET_QUEUE_DEPTH` and `run_realtime_connection` in `realtime.rs`, `DEFAULT_BROADCAST_CAPACITY` [^pubsub] |
| `RealtimeConnections` takes an injectable clock | `RealtimeConnections.__init__` [^realtime-worker] |
| The test client resolves WebSocket targets from mounts and, after ch01, native routes | `_prepare_websocket_target` [^test-client] |

### 1.3 Code Analysis & Interface Summary

| Area | Files | Tasks |
| --- | --- | --- |
| Rust extraction and vector test | `src/rs/vertebra-http/src/realtime.rs` | t01, t05 |
| Sink seam | `framework/realtime_auth.py` | t02 |
| Grant table and op codec | new `testing/_ingress_ops.py` | t03 |
| Admission port and vectors | new `testing/_ingress_admission.py`, `src/rs/vertebra-http/tests/fixtures/realtime_admission.json` | t04 |
| Connection driver and harness | new `testing/_ingress.py` | t06, t07 |
| Client mode | `testing/_client.py` | t08 |
| Docs and knowledge | `docs/usage/testing.md`, `docs/usage/queues-and-realtime.md`, two knowledge chapters | t09, t10 |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- `.agents/bundles/knowledge/domains/framework/live-state.md`.
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`.
- `.agents/skills/review-tests/SKILL.md`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

Root R12, R13, and R14 (ingress half).

### 2.2 Rust Extraction Contract

```rust
pub(crate) struct AdmittedUpgrade<'a> {
    pub origin: Option<&'a str>,
    pub selected: Option<&'a str>,
    pub session: Option<Vec<u8>>,
}

pub(crate) fn admit_upgrade<'a>(
    config: &'a RealtimeMountConfig,
    headers: &'a HeaderMap,
    topic: &str,
    secure: bool,
    bind_is_loopback: bool,
    grants: &GrantStore,
    now_ms: u64,
) -> Result<AdmittedUpgrade<'a>, StatusCode>;
```

- `admit_upgrade` covers transport, origin, ticket offer, grant consume, and the socket-credential rule, in the existing order.
- `handle_realtime_upgrade` keeps the earlier checks (realtime state, upgrade shape, `Sec-WebSocket-Key`, `OnUpgrade`) and calls `admit_upgrade` with `realtime.grants` and `unix_now_ms()`. Everything after admission is unchanged.
- The extraction is behaviour-preserving: same statuses, same order, same consumed grants.

### 2.3 Python Harness Contracts

- `testing/_ingress_ops.py`: `IngressGrantTable` and the op codec (t03).
- `testing/_ingress_admission.py`: `IngressMountConfig`, `Admission`, `match_ingress_mount`, `admit_upgrade` (t04), mirroring section 2.2 with `bind_is_loopback=True`.
- `testing/_ingress.py`: `IngressRealtimeHarness` and `IngressRealtimeApp` (t06, t07).
- `LiveStateTicketMount` gains `IngressSink`, `_bind_ingress_sink`, and `_detach_ingress` (t02).
- `IngressRealtimeHarness.open()` is all or nothing: when a mount fails to attach, every mount is detached and gets its native sink back (t08).
- Ingress sessions hold at most `SOCKET_QUEUE_DEPTH` (64) unread frames through `AsyncWebSocketTestSession(max_unread_frames=...)`; room publications buffer up to `ROOM_BROADCAST_CAPACITY` (1024) behind a full queue (t07).

Grant table rules, mirroring Rust and the Python binding:

| Input | Result |
| --- | --- |
| Digest not 32 bytes | `ValueError` |
| Field above 128 bytes or session above 4096 bytes | `ValueError` |
| `expires_at_ms <= now_ms` | `False` |
| Duplicate digest | `False` |
| Table holds the summed `max_pending` | `False` |
| Otherwise | Stored, `True` |
| `consume` after expiry or on a binding mismatch | `None`; the grant is gone either way |

The harness takes `now_ms` from the mount's injected clock, where Rust reads the wall clock.

### 2.4 Edge-Case & Failure-Mode Matrix

| Case | Expected behavior | Task |
| --- | --- | --- |
| Plain `http://` base URL and `allow_insecure_loopback=False` | `WebSocketDenialError(403)` | t04, t08 |
| Ticket reused | `WebSocketDenialError(401)` | t04, t08 |
| Binding mismatch | 401, and a retry with the right binding also fails | t04 |
| Text frame | close `1003` | t06 |
| Malformed binary frame | close `1007` | t06 |
| Session expired at open | close op `1008` to Python, then `WebSocketDenialError(401)` | t06 |
| Session expires while open | close `1008` at the next event or recheck | t07 |
| Recheck denies | close `1008` | t07 |
| Test stops reading: 64 unread frames, then 1025 buffered room messages | The test reads the queued frames, then close `1013` | t07 |
| Test keeps reading while the room publishes | Every message arrives; no lag | t07 |
| Recheck or client exit while a socket's queue is full | Returns without waiting; the socket closes after the test reads its queued frames | t07 |
| `extensions={}` | `ValueError` with `raise_server_exceptions=True`; otherwise close `1011` | t06, t08 |
| Ingress `websocket_connect()` outside the client context | `RuntimeError` | t08 |
| One mount at two prefixes | Ingress entry raises `ValueError`; the mount stays usable over ASGI | t08 |
| Client exit with open sockets | close op `1001` for each; mounts detached | t07, t08 |
| Code calls `pubsub_publish` directly | Not delivered in ingress mode; documented | t09 |
| Root-prefixed LiveState mount | Keeps the ASGI path, as on the server | t08 |

### 2.5 Alternatives Considered

Root section 2.8 options B1 to B3 apply; B1 is adopted.

### 2.6 Non-Goals / Out-of-Scope

- Rust behaviour changes.
- Ingress mode for non-LiveState WebSocket targets.
- Delivery from direct `pubsub_publish` callers in ingress mode.

### 2.7 Failure Modes / Invariants

- The harness never imports Rust internals. It calls `RealtimeConnections.handle` with the bytes `RealtimeOp::encode` produces.
- The harness never calls `LiveStateTicketMount.open_socket` or `socket_frame` directly.
- The default sink keeps production grant and publish calls identical.
- `realtime_transport="asgi"` behaviour is unchanged for every existing test.

## 3. Documentation & OKF Knowledge Plan

[4/4 files documented]

- [x] `docs/usage/testing.md` ingress section (t09)
- [x] `docs/usage/queues-and-realtime.md` link (t09)
- [x] `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` (t10)
- [x] `.agents/bundles/knowledge/domains/framework/live-state.md` (t10)

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task |
| --- | --- |
| R12 | `native-websocket-routes:ch02:t02`, `native-websocket-routes:ch02:t03`, `native-websocket-routes:ch02:t04`, `native-websocket-routes:ch02:t06`, `native-websocket-routes:ch02:t07`, `native-websocket-routes:ch02:t08` |
| R13 | `native-websocket-routes:ch02:t01`, `native-websocket-routes:ch02:t04`, `native-websocket-routes:ch02:t05` |
| R14 | `native-websocket-routes:ch02:t09`, `native-websocket-routes:ch02:t10` |

## 5. Implementation Plan

Order: t01 and t02 are independent. t03 follows t02, t04 follows t03, and t05 follows t01 and t04. t06, t07, and t08 run in sequence after t04. t09 follows t08, and t10 follows t05 and t09.

- [x] [a7a539df3] native-websocket-routes:ch02:t01 — Extract Rust `admit_upgrade` (tasks/t01-rust-admit-upgrade.md)
- [x] [be638aa6c] native-websocket-routes:ch02:t02 — LiveState ingress sink seam (tasks/t02-ingress-sink-seam.md)
- [x] [27c89ae56] native-websocket-routes:ch02:t03 — Grant table and operation codec (tasks/t03-grant-table-and-ops.md)
- [x] [c7ad9da38] native-websocket-routes:ch02:t04 — Admission port and shared vectors (tasks/t04-admission-port.md)
- [x] [e97686c14] native-websocket-routes:ch02:t05 — Rust test for shared vectors (tasks/t05-rust-vector-test.md)
- [x] [4dc45635e] native-websocket-routes:ch02:t06 — Ingress connection driver (tasks/t06-connection-driver.md)
- [x] [4dc45635e] native-websocket-routes:ch02:t07 — Fan-out, recheck, expiry, and lag (tasks/t07-fanout-recheck.md)
- [x] [814909c3c] native-websocket-routes:ch02:t08 — Test client ingress mode (tasks/t08-client-ingress-mode.md)
- [x] [8165d410c] native-websocket-routes:ch02:t09 — Usage docs for ingress mode (tasks/t09-ingress-docs.md)
- [x] [2081c51f7] native-websocket-routes:ch02:t10 — Testing and LiveState knowledge (tasks/t10-testing-knowledge.md)

**Chapter Recovery Checkpoint** (`< 60s` once warm). Warm the Rust test build first; the warm-up is not timed:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --lib --no-run -q
```

Timed check:

```bash
uv run --no-sync ruff check src/py/vertebra/framework/realtime_auth.py src/py/vertebra/testing/_ingress_ops.py src/py/vertebra/testing/_ingress_admission.py src/py/vertebra/testing/_ingress.py src/py/vertebra/testing/_client.py
uv run --no-sync mypy src/py/vertebra/testing/_ingress_ops.py src/py/vertebra/testing/_ingress_admission.py src/py/vertebra/testing/_ingress.py
uv run --no-sync pytest src/py/tests/unit/framework/test_realtime_auth.py src/py/tests/unit/testing/test_ingress_ops.py src/py/tests/unit/testing/test_ingress_admission.py src/py/tests/unit/testing/test_ingress_connection.py src/py/tests/unit/testing/test_ingress_fanout.py src/py/tests/unit/testing/test_client_realtime_ingress.py -q --tb=short
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --lib realtime::tests -q
```

Planning measured the Rust commands at the plan commit: the warm-up builds cold in about 40 s, and the timed `realtime::tests` run takes 0.23 s.

## 6. Current State & Remaining Plan Snapshot

- State: completed. `SyncTestClient(app, realtime_transport="ingress")` and the async client serve LiveState sockets through `IngressRealtimeHarness`: ingress grant rules, the Python `admit_upgrade` port, real `RealtimeConnections` operations, ingress close codes, room fan-out with the ingress backpressure (64 unread frames, 1024 buffered room messages, then the `1013` lag close), and `recheck_realtime_sockets()`.
- `handle_realtime_upgrade` calls the extracted `admit_upgrade`, and `realtime::tests::admission_vectors` runs the shared vectors that the Python port also passes.
- The testing and realtime guides and the test-matrix and LiveState knowledge chapters describe the mode.
- Remaining: none.

[^realtime-ingress]: repo:src/rs/vertebra-http/src/realtime.rs
[^grant-record]: repo:src/rs/vertebra-core/src/realtime.rs::GrantRecord
[^grant-put]: repo:src/rs/vertebra-py/src/realtime.rs::realtime_grant_put
[^mount-config]: repo:src/rs/vertebra-http/src/config.rs::RealtimeMountConfig
[^pubsub]: repo:src/rs/vertebra-http/src/pubsub.rs
[^live-mount]: repo:src/py/vertebra/framework/realtime_auth.py::LiveStateTicketMount
[^realtime-worker]: repo:src/py/vertebra/server/_realtime.py::RealtimeConnections
[^test-client]: repo:src/py/vertebra/testing/_client.py
