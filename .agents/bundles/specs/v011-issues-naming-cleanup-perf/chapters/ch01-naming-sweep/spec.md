---
type: Spec
flow_id: v011-issues-naming-cleanup-perf
parent_flow: v011-issues-naming-cleanup-perf
chapter_id: ch01-naming-sweep
title: "Clean-Break Domain Naming Sweep & PY-07 Validator"
description: "Rename all 161 registered symbols across Python, Rust, TypeScript, stubs, tests, and docs with zero aliases, and extend PY-07 structural validation."
status: stable
state: completed
has_chapters: false
chapters: []
current_chapter: ch01-naming-sweep
current_task: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
last_reviewed_commit: null
created_at: "2026-12-09T15:35:00Z"
tags:
  - naming
  - pyo3
  - python
  - rust
  - typescript
  - validator
sources:
  - id: src-root-spec
    resource: .agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md
    title: "Parent v0.11 specification and PY-14 rename register"
  - id: src-research
    resource: .agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md
    title: "Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier"
  - id: src-guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Vertebra Product and Engineering Guidelines"
  - id: src-validator
    resource: tools/scripts/review_setup/validator.py
    title: "PY-07 naming and bundle structural validator"
  - id: src-vertebra-pyi
    resource: src/py/vertebra/_vertebra.pyi
    title: "Core extension type stub"
  - id: src-storage-pyi
    resource: src/py/vertebra/_storage.pyi
    title: "Storage extension type stub"
  - id: src-db2-pyi
    resource: src/py/vertebra/_db2.pyi
    title: "DB2 extension type stub"
  - id: src-ts-index
    resource: src/ts/vertebra-client/src/index.ts
    title: "TypeScript client root entrypoint"
---

# Chapter 1 — Clean-Break Domain Naming Sweep & PY-07 Validator

<!-- truth: start -->
- This chapter executes the complete clean-break domain naming sweep (`REQ-01`) across Python, Rust, TypeScript, `.pyi` stubs, tests, docs, and knowledge chapters with zero `X = Y` compatibility aliases.
- This chapter runs first (Step 1, `depends_on_chapters: []`) so Step 2 (`ch02`, `ch03`, `ch04`), Step 3 (`ch05`), and Step 4 (`ch06`) target final domain names from day one.
- All 161 registered symbol renames land across 24 ordered tasks (`t01` through `t24`), updating unguarded top-level runtime importers atomically alongside `t01`, `t13`, and `t15`.
- Extension rebuilds (`make dev-ext EXT=...`) and `mypy.stubtest` verify Rust-to-Python FFI parity immediately after each native crate task (`t01` through `t05` and `t10`).
- `tools/scripts/review_setup/validator.py` extends `PY-07` to block public `Shm*`/`SHM*` classes, `ZeroCopy*` classes, `*_vtb` classes, `AsyncAdapt_vertebra_*` classes, `py_*` stub functions, and forbidden top-level aliases.
- `SHMAllocationPolicy` (`vertebra.server.platform`) and `ZeroCopySendResponse` (`vertebra.server._asgi._wire`) stay allowlisted in `PY-07` because they describe kernel `/dev/shm` and ASGI `http.response.zerocopysend` domain concepts.
- Upstream `litestar.testing.TestClient` and `starlette.testclient.TestClient` imports in extension tests stay unchanged, and historical release notes in `docs/changelog/index.md` remain intact.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Developers across Python, Rust, and TypeScript gain consistent domain-role class and function names with no implementation leaks, mixed acronym casing, or `Sync`/`Async` asymmetry. Maintainers gain automated `PY-07` enforcement that prevents legacy prefixes and compatibility aliases from returning.

This chapter fulfills `REQ-01` from the parent specification [^src-root-spec] using verified symbol audits from commit `13bb251` [^src-research] and naming rules from the product guidelines [^src-guidelines]. Core FFI, stub, client, and validator seams are anchored in `_vertebra.pyi` [^src-vertebra-pyi], `_storage.pyi` [^src-storage-pyi], `_db2.pyi` [^src-db2-pyi], TypeScript exports [^src-ts-index], and `validator.py` [^src-validator].

## 2. Requirements, Concrete Contracts & Architecture

### Scope Contracts by Rename Domain

1. **Core Rust & PyO3 Bindings (`t01`–`t05`, `t10`)**:
   - Rename `ShmCache` -> `SharedCache`, `ShmCacheStats` -> `SharedCacheStats`, `ShmQueueRing` -> `SharedQueue`, `SpanRing` -> `SpanBuffer`, `StaticEmbedderCore` -> `StaticTextEmbedder`, and `ProviderHTTPError` -> `ProviderHttpError` across Rust crates and `_vertebra.pyi`.
   - Update the four unguarded top-level `_vertebra` runtime importers (`telemetry/otel.py`, `utils/http_client.py`, `cache/_sync.py`, and `db/dialer/aws.py`) atomically in `t01` so every downstream test run imports cleanly.
   - Set Python-visible names `AWSRDSDialer`, `AWSAuroraDSQLDialer`, and `AWSSigV4` via `pyclass(name = ...)` in `vertebra-py`, keeping idiomatic Rust wrapper structs where Clippy checks uppercase acronyms.
   - Rename internal PyO3 helpers `_RustTaskCanceller` -> `_TaskCanceller`, `_RustCustomTaskCanceller` -> `_CustomTaskCanceller`, `_RustCompletionDrainer` -> `_CompletionDrainer`, `_RespTokenDoneCallback` -> `_TokenDoneCallback`, and `PgLoopDetachSignal` -> `_PgLoopDetachSignal`.
   - Rename `IsolatedDeclarationsGenerator` -> `TypeDeclarationGenerator` and `PySourceWatcher` -> `SourceWatcherHandle` (preserving Python `SourceWatcher`) in `vertebra-bundler` and `vertebra.build`.
   - Drop the `py_` prefix from all 13 signing and chunking functions in `vertebra-storage` and `_storage.pyi`, qualifying internal Rust `signing` and `oci` module calls to prevent shadowing.
   - Rename `NativeOracleConfig` -> `OracleClientConfig` across `vertebra-oracle`, and rename all 10 `SyncDb2*`/`AsyncDb2*` classes to `SyncDB2*`/`AsyncDB2*` across `vertebra-db2`, `_db2.pyi`, `verify_wheels.py`, and `.github/workflows/release.yaml`.
2. **TypeScript SDK Parity (`t06`)**:
   - Rename all 14 `Mcp*` and `A2a*` exported types and classes to `MCP*` and `A2A*` across `src/ts/vertebra-client/src/`, update tests, and run `make ts-build` to refresh `dist/` and `src/py/vertebra/server/_js/bundle/`.
3. **Python Core, Cache, Queues & Database Adapters (`t07`–`t12`)**:
   - Update remaining Python callers of renamed `_vertebra` and `_db2` types, rename `PushdownEmbedder` -> `DatabaseEmbedder`, `AwsCredentials` -> `AWSCredentials`, and make `BaseModelStub` private as `_FallbackBaseModel` (removing it from `vertebra.typing.__all__`).
   - Rename shared cache, queue, and RESP stream backends (`_BaseSharedBackend`, `_SyncSharedBackend`, `_AsyncSharedBackend`, `SharedQueueBackend`, `SharedQueueBackendConfig`, `SharedExecutionBackend`, `_SharedQueueBackendImpl`, `_SharedExecutionBackendImpl`, `_BaseAsyncRESPStreamAdapter`, `_AsyncRedisStreamAdapter`, `_AsyncValkeyStreamAdapter`).
   - Normalize DB2, AWS dialer, PostgreSQL, Google Cloud Arrow view, Valkey RESP3, Oracle, Databricks, and MongoDB adapter names, including updating Rust `get_ty(&pg_types, "PgJSON")` in `vertebra-postgres`.
4. **Broker, Data Extensions, Framework, Agent & Testing (`t13`–`t19`)**:
   - Rename broker transports (`SyncBrokerTransport`, `AsyncBrokerTransport`, `_BaseBrokerTransport`) and Python `DBRPC*` structs, updating all unguarded top-level importers (`sqlalchemy/pool.py`, `alchemy/{__init__,broker,plugin}.py`, `sqlspec/{_leases,plugin}.py`) atomically in `t13`.
   - Rename SQLAlchemy dialects, adapters, and types (`MSSQLExecutionContext`, `OracleExecutionContext` with aliased upstream base import, `SQLAlchemyAsyncCursor`, `SQLAlchemyAsyncStreamingCursor`, `SQLAlchemyAsyncConnection`, `AsyncSQLAlchemyDBAPI`, `StructuredJSON` including Alembic codegen strings).
   - Rename `TypeCodecRegistry`/`TypeCodecPlan` (updating top-level importers `alchemy/cache.py` and `sqlspec/_driver/base.py` atomically in `t15`), `SyncTestClient` (with `vtb convert`), `MemoryPasskeyStore`, `KVRateLimitStore`, agent `KVSessionStore`, `SyncMCPContinuationStore`, `SyncSkillSource`, `_ResponseByteStream`, and `_FallbackSchemaDigestCache`.
   - Rename Alchemy (`SyncSessionBroker`, `AsyncSessionBroker`, `_BaseSessionBroker`, `AsyncAlchemyConfig`, `SyncAlchemyConfig`, `SchemaServiceMixin`), APEX (`ORDSEndpointSpec`, `ORDSTransportProtocol`, `ORDSMCPSynthesizer`, `DualityViewMCPHandler`), and SQLSpec (`BigQueryConnection`, `SpannerConnection`, `_Driver*`, `BrokerRPC*`, `ChangeFeed*EventsBackend`). Rename shadowing local union aliases in `alchemy/plugin.py` and `sqlspec/plugin.py`.
5. **Web Extensions & Direct Route Dispatchers (`t20`–`t21`)**:
   - Remove `Msgspec*` prefixes across Django, FastAPI, Starlette, and Flask (`JSONRenderer`, `JSONParser`, `NinjaJSONRenderer`, `NinjaJSONParser`, `StructuredView`, `JSONResponse`, `_JSONResponseImpl`, `JSONProvider`, `_JSONProviderMixin`), updating `HostBindingSpec` keys, DRF/Ninja import paths, and `server/_fastpath_core.py`.
   - Rename `JSONRPCFrameClassifier`, `ObjectKVStore`, and `_ObjectKVStoreImpl` in Litestar, then execute the atomic `FastPath` -> `DirectRouteDispatcher` sweep (`AsgiDirectRouteBase`, `WsgiDirectRouteBase`, `RouteDispatchProvider`, `_LazyRouteDispatchProvider`, `CompiledHandlerPlan`, `mod.DirectRouteDispatcher.from_app`) and update `test_exports.py`.
6. **PY-07 Validator Extension & Documentation Sync (`t22`–`t24`)**:
   - Extend `tools/scripts/review_setup/validator.py::_check_python_imports` to reject public `Shm*`/`SHM*` classes, `ZeroCopy*` classes, `*_vtb` classes, `AsyncAdapt_vertebra_*` classes, `py_*` stub functions on `*.pyi`, and matching top-level `X = Y` aliases, while allowlisting `SHMAllocationPolicy` and `ZeroCopySendResponse`.
   - Update all 19 active `docs/` pages, `test_examples.py`, all 35 affected `.agents/bundles/knowledge/` chapters, and the 3 affected `.agents/skills/` files.

### Non-Goals / Out-of-Scope

- Do not add `X = Y` compatibility aliases or deprecation wrappers for any renamed symbol.
- Do not rename `SHMAllocationPolicy` (`server/platform.py`) or `ZeroCopySendResponse` (`server/_asgi/_wire.py`).
- Do not rename upstream `litestar.testing.TestClient` or `starlette.testclient.TestClient` imports in host-framework tests.
- Do not rename internal Rust library PascalCase types `DbRpcOp`/`DbRpcHeader` in `vertebra-core` or `AwsRdsDialer`/`AwsAuroraDsqlDialer` in `vertebra-db`.
- Do not rewrite historical release notes in `docs/changelog/index.md`.
- Do not rename Python module filenames (`fastpath.py`, `_zero_copy.py`, `shm_backend.py`) in this chapter.

### Failure Modes / Invariants

- **Extension rebuild before stubtest or pytest**: Every task modifying `.rs` files must rebuild its extension via `make dev-ext EXT=<name>` before running `mypy.stubtest` or `pytest`.
- **String-based reflection parity**: Dynamic lookups (`mod.DirectRouteDispatcher.from_app`, `get_ty(&pg_types, "PgJSON")`, `HostBindingSpec` keys, `"vertebra.framework.queues.backends.SharedQueueBackend"`, `drf.py`/`ninja.py` import strings, `alembic/hooks.py` strings, `verify_wheels.py`, and `.github/workflows/release.yaml`) must update with class definitions.
- **Atomic top-level runtime imports**: Tasks `t01`, `t13`, and `t15` update every unguarded top-level runtime importer alongside the zero-alias rename so every intermediate `pytest` run imports cleanly.
- **Name-shadowing prevention**: Alias upstream SQLAlchemy `OracleExecutionContext` as `_BaseOracleExecutionContext`, rename local union aliases in `alchemy/plugin.py` (`AnyAsyncAlchemyConfig`, `AnySyncAlchemyConfig`) and `sqlspec/plugin.py` (`SyncBrokerInput`, `AsyncBrokerInput`), and qualify `signing` / `oci` calls in `vertebra-storage/src/lib.rs`.
- **Clippy compliance**: Any Rust struct retaining uppercase acronyms that triggers Clippy must either use `pyclass(name = "...")` on a PascalCase Rust struct or carry an explicit `reason = "..."` attribute.
- **Separate files across concurrent tasks**: Tasks without a dependency edge edit completely separate `files` and `tests` sets.

## 3. Documentation & OKF Knowledge Plan

- **`t23-docs-rename-sync`**: Refresh all 19 active user and reference documentation pages under `docs/` (including `docs/reference/native-stubs/{bundler,core,data,http}.md`, `docs/reference/typescript-client.md`, and usage guides) plus `src/py/tests/unit/docs/test_examples.py`, then verify with `make docs`.
- **`t24-knowledge-bundle-rename-sync`**: Update the 35 `.agents/bundles/knowledge/**/*.md` chapters and 3 `.agents/skills/**` files referencing renamed symbols so bundle knowledge and skills stay synchronized, then verify with `make review-check`.
- Leave historical changelog entries in `docs/changelog/index.md` untouched.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Deliverable Scope | Verification Strategy |
| :--- | :--- | :--- | :--- |
| `REQ-01` (Rust core, bundler, storage, oracle, resp, DB2) | `t01`–`t05` | Native crate and `.pyi` renames, `py_*` removal, `DB2*` PyO3 acronyms | `static_validation`, `characterization` |
| `REQ-01` (TypeScript SDK acronym parity) | `t06` | All 14 `MCP*`/`A2A*` TS symbols, tests, and synced JS bundle | `static_validation`, `characterization` |
| `REQ-01` (Core Python, cache, queues, DB adapters) | `t07`–`t12` | Embeddings, providers, typing, shared cache/queues, DB2, AWS, Postgres, Google Cloud, Valkey, Oracle/Databricks/MongoDB | `static_validation`, `characterization` |
| `REQ-01` (Broker, SQLAlchemy, serializers, framework, testing) | `t13`–`t16` | Broker transports, Python `DBRPC*`, SQLAlchemy dialects/types, codecs, auth/agent symmetry, `SyncTestClient` | `static_validation`, `characterization` |
| `REQ-01` (Alchemy, APEX, SQLSpec) | `t17`–`t19` | Session brokers, `AsyncAlchemyConfig`/`SyncAlchemyConfig`, `SchemaServiceMixin`, APEX `ORDS*`/`*MCP*`, SQLSpec adapters/providers/events | `static_validation`, `characterization` |
| `REQ-01` (Web extensions & direct route dispatchers) | `t20`–`t21` | `Msgspec*` removal across 5 frameworks, Litestar extras, `DirectRouteDispatcher` sweep, `test_exports.py` | `static_validation`, `characterization` |
| `REQ-01` (PY-07 validator & docs/knowledge sync) | `t22`–`t24` | Expanded `PY-07` AST rules and unit tests, 19 active `docs/` pages, 35 OKF knowledge chapters, 3 skill files | `behavior_tdd`, `documentation_validation` |

## 5. Implementation Plan

### Execution Steps

1. **Step 1 (Parallel Native & TS Foundations)**: `t01`, `t02`, `t04`, `t05`, and `t06` run concurrently on separate crates and SDK files.
2. **Step 2 (Serializers & Framework/Agent Symmetry)**: `t15` runs after `t01`, updating `TypeCodecRegistry` across all seven top-level runtime importers atomically.
3. **Step 3 (Core Python, Cache/Queues, DB2 & AWS Dialers)**: `t07`, `t08`, and `t11` start after `t01` and `t15`; `t09` starts after `t01`, `t05`, and `t15`.
4. **Step 4 (Storage, PostgreSQL & SyncTestClient)**: `t03` runs after `t01`, `t08`, and `t15`; `t10` runs after `t01`, `t09`, and `t11`; `t16` runs after `t08` and `t15`.
5. **Step 5 (Misc DB Adapters & Broker Transports)**: `t12` runs after `t04`, `t09`, `t10`, and `t11`; `t13` runs after `t10` and `t16`.
6. **Step 6 (SQLAlchemy Dialects, Async Adapters & Types)**: `t14` runs after `t13`.
7. **Step 7 (Alchemy/APEX & SQLSpec Adapters)**: `t17` runs after `t14` and `t16`; `t18` runs after `t12` and `t14`.
8. **Step 8 (SQLSpec Providers/Events & Web Msgspec/Litestar Extras)**: `t19` runs after `t17` and `t18`; `t20` runs after `t08` and `t17`.
9. **Step 9 (Direct Route Dispatchers & Exports)**: `t21` runs after `t19` and `t20`.
10. **Step 10 (Parallel Validator, Docs & Knowledge Closeout)**: `t22`, `t23`, and `t24` run concurrently after all code rename leaves (`t02`, `t03`, `t06`, `t07`, `t21`) finish.

### Task Checklist

- [x] ch01-naming-sweep:t01 — Rename Rust vertebra-core, vertebra-py, _vertebra.pyi, and four top-level Python runtime importers (tasks/t01-rust-core-and-py-bindings.md)
- [x] ch01-naming-sweep:t02 — Rename IsolatedDeclarationsGenerator and PySourceWatcher across vertebra-bundler, _bundler.pyi, and vertebra.build (tasks/t02-rust-bundler-renames.md)
- [x] ch01-naming-sweep:t03 — Drop py_ prefix from 13 _storage functions and rename Litestar email _Native* helpers (tasks/t03-rust-storage-py-prefix-removal.md)
- [x] ch01-naming-sweep:t04 — Rename NativeOracleConfig to OracleClientConfig in vertebra-oracle and _RespTokenDoneCallback to _TokenDoneCallback in vertebra-resp (tasks/t04-rust-oracle-and-resp-renames.md)
- [x] ch01-naming-sweep:t05 — Rename all 10 SyncDb2*/AsyncDb2* PyO3 classes to SyncDB2*/AsyncDB2* in vertebra-db2, _db2.pyi, and release.yaml (tasks/t05-rust-db2-extension-acronyms.md)
- [x] ch01-naming-sweep:t06 — Rename all 14 TypeScript Mcp*/A2a* SDK symbols to MCP*/A2A* and rebuild bundled JS assets (tasks/t06-typescript-sdk-acronyms.md)
- [x] ch01-naming-sweep:t07 — Update Python callers for StaticTextEmbedder, DatabaseEmbedder, ProviderHttpError, AWSSigV4, AWSCredentials, and _FallbackBaseModel (tasks/t07-core-py-telemetry-embeddings-http-typing.md)
- [x] ch01-naming-sweep:t08 — Rename SharedCache backends, SharedQueue/SharedExecution backends, and Async RESP stream adapters across cache, queues, and extensions (tasks/t08-cache-and-queues-shared-backends.md)
- [x] ch01-naming-sweep:t09 — Rename Python DB2 adapter classes (DB2Config, DB2Core, SyncDB2Driver, AsyncDB2Driver, SyncDB2Pool, AsyncDB2Pool, _DB2*) and tests (tasks/t09-py-db2-adapter-acronyms.md)
- [x] ch01-naming-sweep:t10 — Rename Rust and Python PostgreSQL bindings (_PgLoopDetachSignal, PgJSON, ParsedPostgresDSN, SQLPostgresCheckpointStore, AsyncPostgresChangeStreamSource, pipeline protocols/leases) (tasks/t10-postgres-rust-and-py-renames.md)
- [x] ch01-naming-sweep:t11 — Rename Python AWS RDS and Aurora DSQL dialers and IAM token providers to uppercase AWS/RDS/DSQL/IAM acronyms (tasks/t11-db-aws-dialers-and-iam-acronyms.md)
- [x] ch01-naming-sweep:t12 — Rename Google Cloud Arrow views, DelegatedAsyncDatabaseDriver, OracleDRCPConfig, Valkey RESP3 classes, and internal adapter module shapes (tasks/t12-db-gcp-valkey-oracle-and-misc-adapters.md)
- [x] ch01-naming-sweep:t13 — Rename SyncBrokerTransport, AsyncBrokerTransport, _BaseBrokerTransport, and Python DBRPC* classes across broker and all top-level importers (tasks/t13-broker-transport-and-dbrpc-renames.md)
- [x] ch01-naming-sweep:t14 — Rename SQLAlchemy execution contexts, async adapter classes, AsyncSQLAlchemyDBAPI, StructuredJSON, and Alembic hooks (tasks/t14-sqlalchemy-dialects-async-and-types.md)
- [x] ch01-naming-sweep:t15 — Rename TypeCodecRegistry, TypeCodecPlan, MemoryPasskeyStore, KVRateLimitStore, agent KVSessionStore, SyncMCPContinuationStore, SyncSkillSource, and agent internals (tasks/t15-serializers-framework-and-agent-symmetry.md)
- [x] ch01-naming-sweep:t16 — Rename vertebra.testing.TestClient to SyncTestClient across testing, vtb convert, and Vertebra unit tests (tasks/t16-sync-test-client-rename.md)
- [x] ch01-naming-sweep:t17 — Rename Alchemy session brokers, AsyncAlchemyConfig/SyncAlchemyConfig, SchemaServiceMixin, and Oracle APEX ORDS*/MCP* classes (tasks/t17-alchemy-and-apex-renames.md)
- [x] ch01-naming-sweep:t18 — Rename SQLSpec BigQueryConnection, SpannerConnection, and _Driver* cursor and row-source internals (tasks/t18-sqlspec-adapters-and-driver-internals.md)
- [x] ch01-naming-sweep:t19 — Rename SQLSpec BrokerRPC*, ChangeFeed*EventsBackend, and finalize SQLSpec broker tests (tasks/t19-sqlspec-provider-events-and-broker-sync.md)
- [x] ch01-naming-sweep:t20 — Remove Msgspec* prefixes across Django, FastAPI, Starlette, and Flask, and rename Litestar JSONRPCFrameClassifier and ObjectKVStore (tasks/t20-web-msgspec-and-litestar-extras.md)
- [x] ch01-naming-sweep:t21 — Execute atomic FastPath to DirectRouteDispatcher sweep across all 5 web frameworks, _fastpath_core, microbenchmarks, and test_exports (tasks/t21-web-direct-route-dispatchers-and-exports.md)
- [x] ch01-naming-sweep:t22 — Extend PY-07 validator rules in tools/scripts/review_setup/validator.py with unit tests covering new prohibitions and allowlisted exceptions (tasks/t22-py07-validator-extension.md)
- [x] ch01-naming-sweep:t23 — Synchronize all 19 active docs/ reference and usage pages plus test_examples.py with clean-break names (tasks/t23-docs-rename-sync.md)
- [x] ch01-naming-sweep:t24 — Synchronize all 35 affected .agents/bundles/knowledge/ chapters and 3 .agents/skills/ files with clean-break domain names (tasks/t24-knowledge-bundle-rename-sync.md)

### Chapter Verification Commands

Run after completing all tasks in `ch01-naming-sweep`:

```bash
make dev
make lint-all && make review-check
make ts-test
make docs
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter state**: `status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: 13bb251`.
- **Completed tasks**: `0` of `24`.
- **Next task**: `ch01-naming-sweep:t01` (parallel Step 1 with `t02`, `t04`, `t05`, and `t06`).

[^src-root-spec]: `.agents/bundles/specs/v011-issues-naming-cleanup-perf/spec.md` — Parent v0.11 specification and PY-14 rename register.
[^src-research]: `.agents/bundles/research/v011-issues-naming-cleanup-perf_20261209.md` — Vertebra v0.11 Issues, Domain Naming Audit, Dead Code, Deslop & Performance Dossier.
[^src-guidelines]: `.agents/bundles/product/product-guidelines.md` — Vertebra Product and Engineering Guidelines.
[^src-validator]: `tools/scripts/review_setup/validator.py` — PY-07 naming and bundle structural validator.
[^src-vertebra-pyi]: `src/py/vertebra/_vertebra.pyi` — Core extension type stub.
[^src-storage-pyi]: `src/py/vertebra/_storage.pyi` — Storage extension type stub.
[^src-db2-pyi]: `src/py/vertebra/_db2.pyi` — DB2 extension type stub.
[^src-ts-index]: `src/ts/vertebra-client/src/index.ts` — TypeScript client root entrypoint.
