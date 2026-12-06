---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch03-data-plane
parent_flow: release-debt-cleanup
title: "Broker, Drivers, Dialers, Cache, and Storage"
description: "Remove internal over-checking, dead lease shapes, native fallbacks, and copies from the Python data plane, and split its oversize modules."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
state_revision: 1
current_task: null
last_verified_checkpoint: c889d0b1
last_reviewed_commit: c889d0b1
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:42:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T02:10:00Z" }
verified:
  - by: agent:flow-executor
    at: "2026-12-06T16:42:00Z"
    commit: c889d0b1
tags:
  - cleanup
  - broker
  - drivers
  - cache
  - storage
  - python
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
  - id: product-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
  - id: transport
    resource: src/py/vertebra/extensions/broker/transport.py
    title: "SHM broker transport, leases, and lease-source protocols"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py
    title: "Driver lease plan and release helpers"
  - id: dbapi-sync
    resource: src/py/vertebra/db/dbapi/_sync.py
    title: "Sync PEP 249 connection and driver protocol"
  - id: vertebra-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native core stub: LeaseBroker, ArrowCursor, CloudSQLDialer"
  - id: knowledge-broker
    resource: .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
    title: "Broker and SHM lease knowledge chapter"
---

# Broker, Drivers, Dialers, Cache, and Storage (`ch03-data-plane`)

<!-- truth: start -->
- Scope: `src/py/vertebra/{cache,storage}/`, `db/{driver,dialer,dbapi}/`, `db/*.py`, and `extensions/{broker,sqlalchemy,alchemy}/`, about 30,000 lines in 65 files [^scout].
- `db/adapters/**` belongs to chapter 4. Chapter 4 and chapter 5 depend on this chapter typing the lease seam first [^root-spec].
- The lease seam runs driver -> `db/driver/_common.py` lease plan -> `SyncSHMBrokerTransport`/`AsyncSHMBrokerTransport` -> native `LeaseBroker` [^driver-common] [^transport].
- `_vertebra.pyi` declares every `LeaseBroker` and `ArrowCursor` member the Python code probes today [^vertebra-stub].
- PA-09 (`t26`) and PA-10 (`t27`) are implemented and verified; all `28` tasks are `completed` (`0` blocked, `0` deferred) [^root-spec].
- `t05` decides with regression tests whether a DBAPI connection closes a caller-supplied driver; it does not assume [^dbapi-sync].
- Splits are pure moves in their own tasks, after the logic cuts for the same file (except `t13`, which also hoists msgpack imports and removes a double `bytes(...)` copy in `_keys.py`).
- Lease acquire and release, broker transport acquire, and cache get/set are hot paths. Record the `ch01-server-runtime:t20` baseline (`cache_memory_get_set` and `broker_lease_checkout`) before executing this chapter, and run `make bench-micro` before and after each hot-path task [^product-guidelines].
- Run `make dev` before the first task so native extensions match the working tree.
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter cleans the Python data plane: the SHM broker, driver base classes, dialers, PEP 249 layer, cache, storage, and the SQLAlchemy and Advanced Alchemy extensions [^scout]. Readers get typed lease code, one implementation per behavior, and modules under about 1,500 lines.

Tasks `t16` to `t21` carry concrete, audited `file:line` targets across the 18 files in those six areas that hold R1 to R5 debt; clean files in those areas are excluded from write scopes.

### 1.1 Scout Findings to Tasks

| Finding | Pattern | Tasks |
| --- | --- | --- |
| 1 | Broker and lease typed `Any` and probed | `t26` (PA-09) |
| 2 | Dead lease and broker shapes | `t01`; `quarantine_sync` in `t26` |
| 3 | Native-symbol probes and Python fallbacks | `t02` (transport), `t27` (PA-10) |
| 4 | `hasattr` on native `ArrowCursor` | `t07` |
| 5 | Re-validation and narrowing asserts | `t03`, `t10`, `t11`, `t14`, `t15` |
| 6 | DBAPI `hasattr` and casts on driver protocol | `t04` |
| 7 | `__cause__` probes, doubled `except` | `t06` |
| 8 | Single-caller helpers and repeated blocks | `t01`, `t03`, `t06`, `t09` |
| 9 | `_BrokerLeasePlan.lease_releases_itself` | `t01` |
| 10 | `cast()` on own helpers, `_native: Any` | `t08`, `t09` |
| 11 | Private helpers before public API | `t22`, `t24`, `t25` |
| Section 3 | File splits | `t10`, `t12`, `t13`, `t14`, `t15`, `t22`, `t23` |
| Risk list | `_owns_driver` closes caller drivers | `t05` |
| Audited target groups | Concrete `file:line` cuts across 18 files | `t16` to `t21` |

### 1.2 Oversize Files

| File | Lines | Split task |
| --- | --- | --- |
| `storage/_store.py` | 2,545 | `t10` |
| `extensions/broker/transport.py` | 2,141 | `t22` |
| `db/driver/_cloud_auth.py` | 1,771 | `t12` |
| `db/driver/_resp_queue.py` | 1,560 | `t23` |
| `cache/_sync.py` | 1,407 | `t13`, `t14` |

## 2. Requirements, Concrete Contracts & Architecture

Root requirements R1 to R6 and R9 apply [^root-spec]. Every cut carries one class from the root Classification Contract.

### 2.1 Chapter Contracts

- The native `LeaseBroker` and the two SHM transports are the only internal broker types. After PA-09, any other lease source must satisfy `SyncBrokerLeaseSource` or `AsyncBrokerLeaseSource`.
- `vertebra._vertebra` stays imported unconditionally where it is today. After PA-10, `db/arrow.py` and the dialers import it at module top too.
- `vertebra._storage`, `vertebra._redis`, and `vertebra._valkey` stay optional companion modules.
- Public names in `vertebra.cache`, `vertebra.storage`, `vertebra.db.driver`, `vertebra.extensions.broker`, and `vertebra.extensions.broker.transport` keep resolving. New modules from splits carry a `_` prefix.

### 2.2 Keep List

| Site | Reason |
| --- | --- |
| `extensions/broker/plugin.py` `app_config` handling | Duck-typed host-framework object |
| `db/_staging.py` `hasattr(store, "write_*_sync")` | Upstream SQLSpec `ObjectStoreBackend` protocol |
| `_cloud_auth.py::_invoke_custom_signer`, signer and fetcher result checks, config range checks | User callables and config |
| `sqlalchemy/pool.py::_validate_pool_bounds`, `SyncBrokerPool.__init__` config errors | User input |
| `dialects/oracle.py::_oracle_returning`, SQLAlchemy internals, `_CommonDialectMixin.do_terminate` | Third-party objects |
| `except BaseException` rollback blocks in `storage/_files.py`, `db/dialer/*`, `transport.py` | Cancellation-safe cleanup |
| `broker/host.py` `except Exception` blocks | Operational callbacks |
| `alchemy/plugin.py` and `alchemy/cache.py` guarded imports and casts | Optional third-party types |
| `_BaseObjectStore.__init__` `target is None` check | Public argument |
| `SyncObjectStore.put`/`get` `type(data) is bytes` fast paths | Hot-path invariant |
| `ArrowCursor.to_pyarrow` and `num_rows` | 16 and 106 call sites |
| `hasattr(self._shm_cursor, ...)` and entry probes in `ArrowCursor.__init__` and `read_arrow_shm` | Caller-supplied SHM regions |
| DBAPI `cursor` and `build_sync_driver` `InterfaceError` checks, `hasattr` on `self._driver` | Public `driver=` argument and connect boundary |
| Sync and async twin classes | Product naming rule |
| `SyncBrokerLeaseSource`, `AsyncBrokerLeaseSource` | Public seam |
| `db/driver/_common.py` lease acquire and release inline form | Per-checkout hot path |

### Non-Goals / Out-of-Scope

- `db/adapters/**` codec and driver fallbacks: chapter 4 owns them under PA-10.
- Tombstone tests such as `test_async_shm_broker_transport_removes_sync_methods` and test-file layout mirroring: chapters 10 and 11.
- New lint rules that stop these patterns returning: chapter 12.
- `extensions/broker/errors.py`: it holds four exception classes and needs no change.
- Package `__init__.py` export modules change only where a move updates an import path.

### Failure Modes / Invariants

| Case | Required handling |
| --- | --- |
| A removed guard breaks a test double | Rewrite the test onto the real type or a real `LeaseBroker` with a unique segment name. |
| A dead shape appears in `docs/**` or knowledge | Stop; treat it as public and report a new register row. |
| A split creates an import cycle | Use `TYPE_CHECKING` imports; add no function-local imports. |
| A hot-path task regresses past the `make bench-check` threshold | Revert that commit and mark the task `blocked` with the measurement. |
| `t05` finds callers keep their driver after `close()` | Mark `t05` blocked on a new register row; do not change `close()`. |

## 3. Documentation & OKF Knowledge Plan

`[5/5 targets documented]`

| Target | Task | Change |
| --- | --- | --- |
| `CHANGELOG.md`, `docs/changelog/index.md` | `t28`, `t26`, `t27` | Ownership rule from `t05`, module splits, PA-09 and PA-10 entries. |
| `docs/reference/extensions.md` | `t28` | Broker and SQLAlchemy entries after the transport split. |
| [Broker and SHM leases](../../../../knowledge/domains/data/broker-and-shm-leases.md)[^knowledge-broker] | `t28` | Lease seam and transport module paths. |
| `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` | `t28` | Cloud auth module split and dialer fallbacks. |
| `.agents/bundles/knowledge/domains/storage/object-storage.md` | `t28` | Signing module path. |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1 Boundary-only checks | `t02`, `t04`, `t06`, `t07`, `t11`, `t16` to `t21`, `t26`, `t27` |
| R2 No swallowed errors | `t06`, `t16` to `t21`, `t27` |
| R3 One implementation | `t01`, `t03`, `t09`, `t11`, `t14`, `t15` |
| R4 Dead code removal | `t01`, `t02`, `t27` |
| R5 Readable files | `t22`, `t24`, `t25` |
| R6 File size | `t10`, `t12`, `t13`, `t14`, `t15`, `t22`, `t23` |
| R9 Docs in step | `t28`, `t26`, `t27` |
| `_owns_driver` intent | `t05` |

## 5. Implementation Plan

Tasks on disjoint files run in parallel. Same-file tasks chain through `depends_on`. `t26` (PA-09) and `t27` (PA-10) run after the layout tasks and serialize `CHANGELOG.md` edits into `t28`.

- [x] [0d5abf2a] t01 — Remove dead lease and broker shapes (tasks/t01-remove-dead-lease-shapes.md)
- [x] [5077d3ba] t02 — Drop native and transport probes in broker (tasks/t02-drop-transport-native-probes.md)
- [x] [86b53a0d] t03 — Dedupe the begin quarantine check and pass-throughs in transport (tasks/t03-dedupe-transport-guards.md)
- [x] [25484349] t04 — Type DBAPI drivers by their protocol (tasks/t04-type-dbapi-driver-protocol.md)
- [x] [739afedd] t05 — Pin DBAPI caller-driver ownership with regression tests (tasks/t05-pin-dbapi-driver-ownership.md)
- [x] [7c777fa8] t06 — Simplify shared SQLAlchemy dialect base (tasks/t06-simplify-dialect-base.md)
- [x] [2567f132] t07 — Remove hasattr probes from ArrowCursor (tasks/t07-deguard-arrow-cursor.md)
- [x] [401593c2] t08 — Make registry shared-driver cache generic (tasks/t08-type-registry-shared-cache.md)
- [x] [75ec31d0] t09 — Dedupe object store put results and native typing (tasks/t09-dedupe-object-store-results.md)
- [x] [475e64ec] t10 — Move object store signing into a signer (tasks/t10-split-storage-signing.md)
- [x] [00e9f21a] t11 — Validate cloud tokens in one layer (tasks/t11-single-cloud-auth-validation.md)
- [x] [1caacbf4] t12 — Split cloud auth into HTTP, AWS, and Entra modules (tasks/t12-split-cloud-auth-module.md)
- [x] [a30b04b3] t13 — Move cache key and memory helpers out (tasks/t13-move-cache-helpers.md)
- [x] [23a8e5ea] t14 — Replace sync cache backend chains with classes (tasks/t14-split-sync-cache-backends.md)
- [x] [a83adbf4] t15 — Replace async cache backend chains with classes (tasks/t15-split-async-cache-backends.md)
- [x] [d1a5a1ea] t16 — Cut over-checks and duplication in SQLAlchemy extension (tasks/t16-audit-sqlalchemy-extension.md)
- [x] [c97463d5] t17 — Cut over-checks and duplication in Advanced Alchemy extension (tasks/t17-audit-alchemy-extension.md)
- [x] [d77b0832] t18 — Type storage file and arrow native handles (tasks/t18-audit-storage-modules.md)
- [x] [9777c8e9] t19 — Cut duplicate dialer methods and Arrow cursor probe (tasks/t19-audit-dialers-and-driver-base.md)
- [x] [df381edf] t20 — Type RLS tenant drivers and drop scheme probe in staging (tasks/t20-audit-db-root-modules.md)
- [x] [732a9cdb] t21 — Cut swallowed publish errors and untyped fields in RESP queue and broker host (tasks/t21-audit-resp-queue-and-broker-host.md)
- [x] [29c831dc] t22 — Split broker transport into private modules (tasks/t22-split-broker-transport.md)
- [x] [6d4f3029] t23 — Move RESP queue Lua scripts to their own module (tasks/t23-move-resp-queue-scripts.md)
- [x] [81aa1081] t24 — Reorder db module layout (tasks/t24-reorder-db-modules.md)
- [x] [ac7a9790] t25 — Reorder extension and cache module layout (tasks/t25-reorder-extension-and-cache-modules.md)
- [x] [1ec9c838] t26 — Type the lease seam to broker protocols, PA-09 (tasks/t26-type-lease-seam-pa09.md)
- [x] [1ea217b1] t27 — Require vertebra._vertebra in db and dialers, PA-10 (tasks/t27-require-native-core-pa10.md)
- [x] [45ca0f6b] t28 — Sync data-plane docs, changelog, and knowledge (tasks/t28-sync-data-plane-docs.md)

### Dependency Chains

| Chain | Shared file |
| --- | --- |
| `t02` -> `t03` -> `t22` -> `t25` -> `t26` | `extensions/broker/transport.py` |
| `t01` -> `t26` | `db/driver/_common.py`, `extensions/alchemy/broker.py` |
| `t04` -> `t05` -> `t24` | `db/dbapi/_sync.py` |
| `t07` -> `t24` -> `t27` | `db/arrow.py` |
| `t09` -> `t10`; `t09` -> `t18` | `storage/_store.py`, `storage/_files.py` |
| `t11` -> `t12` | `db/driver/_cloud_auth.py` |
| `t13` -> `t14` -> `t15` -> `t25` | `cache/_sync.py`, `cache/_async.py` |
| `t21` -> `t23` -> `t24` | `db/driver/_resp_queue.py` |
| `t26` -> `t27` -> `t28` | `CHANGELOG.md` |

### Fast Chapter Gate

Run `make dev` once first. The test set below took 17 seconds at planning time.

```bash
uv run --no-sync ruff check src/py/vertebra/cache src/py/vertebra/storage src/py/vertebra/db src/py/vertebra/extensions/broker src/py/vertebra/extensions/sqlalchemy src/py/vertebra/extensions/alchemy
uv run --no-sync pytest src/py/tests/unit/extensions/test_shm_lease_broker.py src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/db/test_dbapi_standalone.py src/py/tests/unit/framework/test_cache_store.py src/py/tests/unit/storage/test_signing.py src/py/tests/unit/db/test_cloud_dialers.py src/py/tests/unit/db/test_redis_valkey_resp3.py src/py/tests/unit/db/test_registry_shared_broker.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

All 28 tasks in `ch03-data-plane` are `completed` and reviewed at `c889d0b1`. `ruff`, `mypy` (74 files), `pyright`, data-plane and purity-gate pytest suites (`694 + 132` passed), micro-benchmarks (`cache_memory_get_set` 931.8k ops/s, `broker_lease_checkout` 465.6k ops/s), and dual independent reviews pass.

Provenance: [^layout-pattern].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
[^product-guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^transport]: `src/py/vertebra/extensions/broker/transport.py` — SHM broker transport, leases, and lease-source protocols.
[^driver-common]: `src/py/vertebra/db/driver/_common.py` — Driver lease plan and release helpers.
[^dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py` — Sync PEP 249 connection and driver protocol.
[^vertebra-stub]: `src/py/vertebra/_vertebra.pyi` — Native core stub: LeaseBroker, ArrowCursor, CloudSQLDialer.
[^knowledge-broker]: `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` — Broker and SHM lease knowledge chapter.
