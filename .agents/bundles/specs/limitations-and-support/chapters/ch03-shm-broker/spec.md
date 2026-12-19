---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch03-shm-broker
title: "Upgrade the shared-memory broker and engine capsules"
description: "Return complete results and preserve transaction, lease and partition boundaries across DBRPC v2."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: "fe81a128"
created_at: 2026-12-19T01:59:39Z
tags: [broker, databases, compatibility]
sources:
  - id: wire
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest"
    title: "Python positional request"
  - id: native
    resource: "repo:src/rs/vertebra-db/src/broker_capsule.rs::decode_dbrpc_request_frame"
    title: "Native frame validation"
  - id: stream
    resource: "repo:src/py/vertebra/extensions/broker/_stream.py::_BaseBrokerStream"
    title: "Stream completion and cancellation"
  - id: recovery
    resource: "repo:src/py/vertebra/extensions/broker/host.py::BrokerHost"
    title: "Lease recovery"
  - id: ops
    resource: "repo:src/rs/vertebra-core/src/dbrpc/mod.rs::DbRpcOp"
    title: "Native operations"
---
# Upgrade the shared-memory broker and engine capsules

## 1. Specification, Context & Provenance

<!-- truth: start -->
A query returns every row even when a short page or Arrow handle comes first. Only the producer knows whether more data remains.[^stream]

Python and Rust repeat routing metadata in the binary header and request array. Validate both before dispatch.[^wire][^native] A recovered lease counts as rolled back only after an actual successful rollback.[^recovery]
<!-- truth: end -->

The [parent requirement R3](../../spec.md) covers all eight engines in one breaking release.

## 2. Requirements, Concrete Contracts & Architecture

Keep the 23-byte little-endian header `<HBQIQ`. Use version 2 only. Preserve operations 1 through 9 including SAVEPOINT=6. Assign RELEASE_SAVEPOINT=10 and ROLLBACK_TO_SAVEPOINT=11.[^ops]

Encode MessagePack arrays in this order:

- Request: version, op, request_id, lease_slot, lease_generation, sql, params, savepoint, chunk_rows, named_params. Only one bind field may be non-null. SQLite accepts named execution. Other capsules reject it before SQL.
- Response: request_id, status, rowcount, columns, rows, arrow_shm, lastrowid, error_class, error_message, version, has_more, sqlstate. Verify version and ID before reading status or exposing data. Use a boolean continuation and nullable five-character SQLSTATE.

A cursor keeps one ID for its lifetime. PostgreSQL supplies row pages and SQLite supplies Arrow pages. Other engines may return complete results in one frame. An open transaction stays pinned across savepoint controls. Both transports use local bookkeeping only when routing is absent.

### Alternatives Considered

Scores run from 1 to 5. Higher depth hides more wire details. Higher locality means fewer places to change. Count one adapter per engine or per engine and language pair.

| Shape | Depth | Locality | Adapters | Outcome |
| --- | --- | --- | --- | --- |
| Shared native codec at `repo:src/rs/vertebra-db/src/broker_capsule.rs::decode_dbrpc_request_frame` plus one Python contract | 5 | 5 | 8 | Choose. One metadata check protects every engine. |
| Paired engine-specific codecs around `repo:src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest` | 2 | 1 | 16 | Reject. Each pair needs separate schema and error tests. |

### Non-Goals

No version negotiation, new engines, remote attachment protocol, SQL parser for table eviction or implicit transaction retries. Dialect tags alone do not imply installed capsules.

### Failure Modes

Reject malformed frames before engine calls. Quarantine leases after failed cancellation or rollback. Reject partial routes before acquisition. Timed-out hosts publish no endpoint. Preserve newer lease generations during recovery.

## 3. Documentation & OKF Knowledge Plan

Pass the t25 evidence to chapter 7 for `docs/changelog/index.md` and `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md`. Record the array order, supported binds, engine-specific controls, page ownership, and restart procedure. Retain unsupported capabilities.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Worksheet | Observable result |
| --- | --- | --- |
| R3.1 | [t01](tasks/t01-header.md) | Reject incompatible native headers |
| R3.2 | [t02](tasks/t02-native-codec.md) | Validate native request arrays and encode complete responses |
| R3.3 | [t03](tasks/t03-python-codec.md) | Validate positional Python frames and correlate replies |
| R3.4 | [t04](tasks/t04-postgres.md) | PostgreSQL capsule transaction controls |
| R3.5 | [t05](tasks/t05-mysql.md) | MySQL capsule transaction controls |
| R3.6 | [t06](tasks/t06-sqlite.md) | SQLite capsule transaction controls |
| R3.7 | [t07](tasks/t07-duckdb.md) | DuckDB capsule transaction controls |
| R3.8 | [t08](tasks/t08-mssql.md) | SQL Server capsule transaction controls |
| R3.9 | [t09](tasks/t09-oracle.md) | Oracle capsule transaction controls |
| R3.10 | [t10](tasks/t10-db2.md) | Db2 capsule transaction controls |
| R3.11 | [t11](tasks/t11-sybase.md) | Sybase capsule transaction controls |
| R3.12 | [t12](tasks/t12-row-pages.md) | Page native row results without replaying SQL |
| R3.13 | [t13](tasks/t13-arrow-pages.md) | Keep Arrow pages alive until the next fetch |
| R3.14 | [t14](tasks/t14-dispatch.md) | Preserve named parameters and typed database failures |
| R3.15 | [t15](tasks/t15-streams.md) | Consume every row and Arrow response in order |
| R3.16 | [t16](tasks/t16-transactions.md) | Align local and routed session lifecycles |
| R3.17 | [t17](tasks/t17-attachment.md) | Honor explicit attachment settings and pool limits |
| R3.18 | [t18](tasks/t18-renewal.md) | Renew only active lease generations |
| R3.19 | [t19](tasks/t19-waiters.md) | Wake only eligible partition waiters |
| R3.20 | [t20](tasks/t20-native-cache.md) | Evict a dialect or an exact native plan |
| R3.21 | [t21](tasks/t21-cache-binding.md) | Expose selective eviction through the native binding |
| R3.22 | [t22](tasks/t22-statement-cache.md) | Keep unrelated compiled statements warm |
| R3.23 | [t23](tasks/t23-startup.md) | Fail host startup before advertising readiness |
| R3.24 | [t24](tasks/t24-recovery.md) | Count only completed rollback and disposal actions |
| R3.25 | [t25](tasks/t25-metrics.md) | Isolate partition snapshots and verify broker interoperability |

## 5. Implementation Plan

Start after chapter 2 passes. Follow worksheet dependencies. Engine tasks own separate crates. Core Rust unit tests live beside their implementations. Keep partial builds out of service until every engine passes.

Before deployment, drain queries and stop workers and broker. Install the broker, Python workers, native runtime and all eight capsules together. Restart together with fresh regions. If interoperability fails, drain and stop again, restore the entire prior set and restart. Never mix versions.

Run native checks in an isolated environment before rebuilding Python. Compare shared byte fixtures, check zero dispatch for bad frames, consume both page formats and verify failed recovery does not increase the success count.

```sh
make rs-test
make dev
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker
uv run --no-sync ruff check src/py/vertebra/extensions/broker src/py/tests/unit/extensions/broker
```

- [x] [d503bf43] [t01: Reject incompatible native headers](tasks/t01-header.md)
- [x] [d503bf43] [t02: Validate native request arrays and encode complete responses](tasks/t02-native-codec.md)
- [x] [e08ebde4] [t03: Validate positional Python frames and correlate replies](tasks/t03-python-codec.md)
- [x] [f5f4aec0] [t04: PostgreSQL capsule transaction controls](tasks/t04-postgres.md)
- [x] [f5f4aec0] [t05: MySQL capsule transaction controls](tasks/t05-mysql.md)
- [x] [f5f4aec0] [t06: SQLite capsule transaction controls](tasks/t06-sqlite.md)
- [x] [f5f4aec0] [t07: DuckDB capsule transaction controls](tasks/t07-duckdb.md)
- [x] [f5f4aec0] [t08: SQL Server capsule transaction controls](tasks/t08-mssql.md)
- [x] [f5f4aec0] [t09: Oracle capsule transaction controls](tasks/t09-oracle.md)
- [x] [f5f4aec0] [t10: Db2 capsule transaction controls](tasks/t10-db2.md)
- [x] [f5f4aec0] [t11: Sybase capsule transaction controls](tasks/t11-sybase.md)
- [x] [f5f4aec0] [t12: Page native row results without replaying SQL](tasks/t12-row-pages.md)
- [x] [f5f4aec0] [t13: Keep Arrow pages alive until the next fetch](tasks/t13-arrow-pages.md)
- [x] [e08ebde4] [t14: Preserve named parameters and typed database failures](tasks/t14-dispatch.md)
- [x] [e08ebde4] [t15: Consume every row and Arrow response in order](tasks/t15-streams.md)
- [x] [e08ebde4] [t16: Align local and routed session lifecycles](tasks/t16-transactions.md)
- [x] [e08ebde4] [t17: Honor explicit attachment settings and pool limits](tasks/t17-attachment.md)
- [x] [e08ebde4] [t18: Renew only active lease generations](tasks/t18-renewal.md)
- [x] [e08ebde4] [t19: Wake only eligible partition waiters](tasks/t19-waiters.md)
- [x] [d503bf43] [t20: Evict a dialect or an exact native plan](tasks/t20-native-cache.md)
- [x] [d503bf43] [t21: Expose selective eviction through the native binding](tasks/t21-cache-binding.md)
- [x] [e08ebde4] [t22: Keep unrelated compiled statements warm](tasks/t22-statement-cache.md)
- [x] [e08ebde4] [t23: Fail host startup before advertising readiness](tasks/t23-startup.md)
- [x] [e08ebde4] [t24: Count only completed rollback and disposal actions](tasks/t24-recovery.md)
- [x] [e08ebde4] [t25: Isolate partition snapshots and verify broker interoperability](tasks/t25-metrics.md)

## 6. Current State & Remaining Plan Snapshot

All 25 tasks are completed and reviewed at `fe81a128`.
