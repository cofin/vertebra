---
type: Task
id: "ch03:t03"
chapter_id: ch03-broker-and-change-streams
title: "Expose proto_version and streaming on ReplicationSupervisor, py_bridge.rs, and open_replication (#400)"
description: "Propagate ReplicationProtocolOptions across supervisor reconnects, serialize StreamStart/StreamStop/StreamCommit/StreamAbort to Python, and add proto_version and streaming kwargs on AsyncPostgresClient.open_replication."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t02"
read_set:
  - "src/rs/vertebra-postgres/src/replication/supervisor.rs:124-210"
  - "src/rs/vertebra-postgres/src/replication/supervisor.rs:589-720"
  - "src/rs/vertebra-postgres/src/replication/py_bridge.rs:137-295"
  - "src/rs/vertebra-postgres/src/replication/py_bridge.rs:1004-1044"
  - "src/rs/vertebra-postgres/src/async_client.rs:2668-2691"
files:
  - src/rs/vertebra-postgres/src/replication/supervisor.rs
  - src/rs/vertebra-postgres/src/replication/py_bridge.rs
  - src/rs/vertebra-postgres/src/async_client.rs
tests:
  - src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs
estimated_loc: 180
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: pg-supervisor
    resource: "repo:src/rs/vertebra-postgres/src/replication/supervisor.rs::ReplicationSupervisor"
    title: "Multi-generation replication supervisor"
  - id: pg-py-bridge
    resource: "repo:src/rs/vertebra-postgres/src/replication/py_bridge.rs::replication_stream_event_to_python"
    title: "PyO3 replication record serializer"
  - id: pg-async-client
    resource: "repo:src/rs/vertebra-postgres/src/async_client.rs::AsyncPostgresClient.open_replication"
    title: "AsyncPostgresClient.open_replication PyO3 entrypoint"
tags:
  - postgres
  - pgoutput
  - pyo3
  - issue-400
completed_at: 2026-12-17T19:34:31Z
blocked_reason: null
---

# Task ch03:t03 — Expose proto_version and streaming on ReplicationSupervisor, py_bridge.rs, and open_replication (#400)

## Objective & Scope Boundary

Wire `ReplicationProtocolOptions` through `ReplicationSupervisor` [^pg-supervisor], `py_bridge.rs` [^pg-py-bridge], and `AsyncPostgresClient.open_replication` [^pg-async-client] for GitHub issue `#400`.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/replication/supervisor.rs:124-210` (`ReplicationSupervisor::open`)
- `src/rs/vertebra-postgres/src/replication/supervisor.rs:589-720` (`run_supervisor_worker` reconnect loop)
- `src/rs/vertebra-postgres/src/replication/py_bridge.rs:137-295` (`replication_stream_event_to_python`)
- `src/rs/vertebra-postgres/src/replication/py_bridge.rs:1004-1044` (`spawn_open_replication`)
- `src/rs/vertebra-postgres/src/async_client.rs:2668-2691` (`AsyncPostgresClient::open_replication`)

## Symbol & Signature Contracts

1. **`src/rs/vertebra-postgres/src/replication/supervisor.rs`**:
   - Add `pub async fn open_with_options(config: PostgresConfig, slot: String, publication: String, start_lsn: Option<u64>, queue_capacity: usize, reconnect: bool, options: ReplicationProtocolOptions) -> Result<Self, PostgresError>` (validating `options.validate()?` before connecting).
   - Keep `ReplicationSupervisor::open` delegating with `ReplicationProtocolOptions::default()`.
   - Thread `options: ReplicationProtocolOptions` into `run_supervisor_worker` so every reconnect generation dials `PostgresReplicationConnection::connect_logical_verified_outcome_with_options(..., options)`.
2. **`src/rs/vertebra-postgres/src/replication/py_bridge.rs`**:
   - Add `extract_proto_version(obj: &Bound<'_, PyAny>) -> PyResult<u8>` (rejecting `PyBool` with `PyTypeError` and values outside `1..=2` with `PyValueError`).
   - Update `replication_stream_event_to_python` to map:
     - `ReplicationRecord::StreamStart { xid, first_segment }` -> `("stream_start", {"xid": xid, "first_segment": first_segment}, None)`
     - `ReplicationRecord::StreamStop { xid }` -> `("stream_stop", {"xid": xid}, None)`
     - `ReplicationRecord::StreamCommit { dedup, xid, flags, commit_lsn, commit_end_lsn, commit_time_pg_us, origin_name, origin_lsn }` -> `("stream_commit", {...}, Some(*commit_end_lsn))`
     - `ReplicationRecord::StreamAbort { xid, subxact_xid }` -> `("stream_abort", {"xid": xid, "subxact_xid": subxact_xid}, None)`
   - Update `spawn_open_replication` to accept `proto_version: u8` and `streaming: bool`, construct `ReplicationProtocolOptions { proto_version, streaming }.validate()`, and call `ReplicationSupervisor::open_with_options`.
3. **`src/rs/vertebra-postgres/src/async_client.rs`**:
   - Extend `#[pyo3(signature = (slot, publication, *, start_lsn = None, queue_capacity = 1024, reconnect = true, proto_version = 1, streaming = false))]` on `AsyncPostgresClient::open_replication` using `extract_proto_version` and `extract_strict_bool`.

## Edge Cases & Error Semantics

- **Strict Argument Extraction**: Passing `proto_version=True` raises `TypeError`; passing `proto_version=3` raises `ValueError`; passing `proto_version=1, streaming=True` raises `InterfaceError` before any socket is opened.
- **Reconnect Preservation**: If a `proto_version=2, streaming=True` session disconnects mid-stream, `run_supervisor_worker` reconnects with the same `ReplicationProtocolOptions`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs`**:
  - Verify `replication_stream_event_to_python` converts `StreamStart`, `StreamStop`, `StreamCommit` (with non-None `commit_end_lsn`), and `StreamAbort` into `PostgresReplicationRecord` instances.
  - Verify `AsyncPostgresClient.open_replication` rejects invalid `proto_version` and `proto_version=1, streaming=True` pre-dial.

## Verification

```bash
make dev-ext EXT=postgres && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_pgoutput_tests
```

## Acceptance Criteria

- `ReplicationSupervisor` preserves `ReplicationProtocolOptions` across reconnects and `AsyncPostgresClient.open_replication` exposes `proto_version` and `streaming`.
- `make dev-ext EXT=postgres` and `postgres_pgoutput_tests` pass with zero errors.

## Notes & Discoveries

- Passing `proto_version` and `streaming` into `run_supervisor_worker` guarantees reconnect generations re-negotiate v2 streaming identically to the initial connection.
