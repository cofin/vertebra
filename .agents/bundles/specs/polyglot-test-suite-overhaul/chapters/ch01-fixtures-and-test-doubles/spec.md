---
type: Spec
parent_flow: polyglot-test-suite-overhaul
chapter_id: ch01-fixtures-and-test-doubles
title: "Chapter 1: Fixture Isolation and Unified Test Doubles"
description: "Isolate 22 pytest_databases plugins to integration runs, extract Resp3FakeServer into opt-in _support/resp_server.py, and unify 20 *_doubles.py modules plus inline SQLSpec fakes into protocol-verified src/py/tests/_support/."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
plan_revision: 3
plan_commit: f9db7db3
current_task: null
last_verified_checkpoint: 4f674f8e
last_reviewed_commit: 4f674f8e
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
  - by: agent:chapter-reviewer
    at: "2026-12-20T01:00:00Z"
    commit: 4f674f8e
sources:
  - id: test-audit
    resource: ../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: root-conftest
    resource: repo:src/py/tests/conftest.py
    title: "Root pytest configuration eagerly loading 22 pytest_databases plugins"
  - id: unit-conftest
    resource: repo:src/py/tests/unit/conftest.py
    title: "Unit conftest embedding 601-LOC Resp3FakeServer"
  - id: int-conftest
    resource: repo:src/py/tests/integration/conftest.py
    title: "Integration conftest managing Docker service harnesses and ConformanceGate"
  - id: db-doubles
    resource: repo:src/py/tests/unit/db/_doubles.py
    title: "Shared database broker, stream, and settling doubles"
  - id: sqlspec-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/_doubles.py
    title: "Core SQLSpec unit-test doubles (995 LOC)"
  - id: sqlspec-adapter-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py
    title: "SQLSpec adapter unit-test doubles (891 LOC)"
  - id: queue-doubles
    resource: repo:src/py/tests/unit/framework/_queue_doubles.py
    title: "Framework queue and RESP stream doubles facade"
  - id: server-doubles
    resource: repo:src/py/tests/unit/server/_server_doubles.py
    title: "Server dispatch and ASGI WebSocket test doubles"
  - id: storage-doubles
    resource: repo:src/py/tests/unit/storage/_doubles.py
    title: "Cloud OAuth2, IAM, metadata, and GCS mock HTTP server"
  - id: wasm-tests
    resource: repo:src/py/tests/unit/wasm/test_wasm.py
    title: "WASM unit suite with 5 duplicated inline Wasmtime fake stacks"
tags:
  - testing
  - pytest
  - fixtures
  - test-doubles
  - sqlspec
  - maintainability
---

# Chapter 1: Fixture Isolation and Unified Test Doubles

<!-- truth: start -->
- **Chapter**: `ch01-fixtures-and-test-doubles` of `polyglot-test-suite-overhaul` (`depends_on_chapters: []`, 11 compact tasks across 4 parallel steps).
- **Plugin isolation**: Move all 22 `pytest_databases` plugins out of root `src/py/tests/conftest.py::_CANDIDATE_DB_PLUGINS` into `src/py/tests/integration/conftest.py::pytest_configure` via `config.pluginmanager.import_plugin` so unit runs load 0 Docker plugins and full-tree `pytest src/py/tests` never hits pytest 9's non-top-level `pytest_plugins` error.
- **RESP3 extraction**: Move 601-LOC `Resp3FakeServer` out of `src/py/tests/unit/conftest.py` (deleting `unit/conftest.py`) into opt-in `src/py/tests/_support/resp_server.py` and migrate all 7 callers.
- **Unified `_support/` package**: Consolidate all 20 `*_doubles.py` modules (8,961 LOC), 119+ inline SQLSpec fake classes, and 5 duplicated WASM fake stacks into protocol-verified `src/py/tests/_support/{__init__,resp_server,sql,broker,http,storage,wasm}.py` and `sql_adapters/`.
- **Concurrency & verification**: Pairwise-disjoint `files:` and `tests:` across `ch01:t01`–`ch01:t11`; zero weakened assertions; `< 60s` fast chapter gate.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Every unit test invocation currently pays startup cost for 22 Docker and embedded database plugins registered in `src/py/tests/conftest.py::_CANDIDATE_DB_PLUGINS` and `pytest_plugins`[^root-conftest], even though zero unit tests request them[^test-audit]. Every unit run also parses the 601-LOC `Resp3FakeServer` inside `src/py/tests/unit/conftest.py`[^unit-conftest], even though only 7 test modules use it. Across `src/py/tests/unit/`, 20 separate `*_doubles.py` files (8,961 LOC) and hundreds of inline fake classes duplicate cursors, connections, brokers, HTTP dispatch helpers, storage servers, and Wasmtime stacks[^test-audit][^db-doubles][^sqlspec-doubles][^sqlspec-adapter-doubles][^queue-doubles][^server-doubles][^storage-doubles][^wasm-tests].

This chapter delivers three concrete outcomes for Python test maintainability and startup speed:
1. Unit test invocations load zero `pytest_databases` plugins while integration and full-tree `pytest src/py/tests` runs register all available database fixtures seamlessly[^int-conftest].
2. `Resp3FakeServer` becomes an opt-in helper in `src/py/tests/_support/resp_server.py`, allowing deletion of `src/py/tests/unit/conftest.py`[^unit-conftest].
3. All 20 `*_doubles.py` modules and duplicated inline fakes consolidate into protocol-verified `src/py/tests/_support/` modules with zero assertion regressions[^test-audit].

### 1.2 Upstream Baseline & Dependency Context

- **Base commit**: `f9db7db3`.
- **Chapter dependencies**: None (`depends_on_chapters: []`).
- **Downstream consumers**: `ch02-xdist-isolation-and-runners` builds on `src/py/tests/integration/conftest.py` and `src/py/tests/_support/`; `ch04-contracts-monoliths-and-coverage` builds on `src/py/tests/_support/sql.py` for sync/async parametrization and SQLSpec contract matrices.

### 1.3 Code Analysis & Scope Map

| Domain | Legacy Sources Replaced | Unified `_support/` Target | Caller Footprint |
|---|---|---|---|
| Plugin & Package Root | `src/py/tests/conftest.py::_CANDIDATE_DB_PLUGINS`[^root-conftest] | `src/py/tests/integration/conftest.py`, `src/py/tests/_support/__init__.py` | All unit and integration runs |
| Loopback RESP3 | `src/py/tests/unit/conftest.py`[^unit-conftest] | `src/py/tests/_support/resp_server.py` | 7 unit test modules |
| Broker & Queue | `unit/framework/_queue_{doubles,resp_doubles,store_doubles}.py`[^queue-doubles], broker half of `unit/db/_doubles.py`[^db-doubles], inline broker fakes | `src/py/tests/_support/broker.py` | 8 queue/broker modules plus DB and SQLSpec callers |
| HTTP, Server, Agent, Security | `server/_server_doubles.py`[^server-doubles], 6 `unit/agent/**/_doubles.py`, `framework/security/_security_doubles.py` | `src/py/tests/_support/http.py` | 50 server, agent, and security test modules |
| Storage & Cloud Auth | `unit/storage/_doubles.py`[^storage-doubles], inline upload/IAM fakes | `src/py/tests/_support/storage.py` | 7 storage and DuckDB GCS auth modules |
| WASM / Wasmtime | 5 duplicated fake Wasmtime stacks in `unit/wasm/test_wasm.py`[^wasm-tests] | `src/py/tests/_support/wasm.py` | `unit/wasm/test_wasm.py` |
| SQL, DB & SQLSpec | SQL half of `unit/db/_doubles.py`[^db-doubles], `sqlspec/_doubles.py`[^sqlspec-doubles], `sqlspec/adapters/_doubles.py`[^sqlspec-adapter-doubles], 5 `unit/db/adapters/*/_doubles.py`, 119+ inline SQLSpec fakes | `src/py/tests/_support/sql.py`, `src/py/tests/_support/sql_adapters/{bigquery,mssql,mysql,oracle,spanner}.py` | 62 DB/SQLAlchemy/channel modules, 9 SQLSpec core modules, 19 SQLSpec adapter modules |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **CH01-R1 — Integration-Only Database Plugin Registration**: Remove `_CANDIDATE_DB_PLUGINS`, `pytest_plugins`, and unused `importlib.util` from `src/py/tests/conftest.py`[^root-conftest]. Register available `pytest_databases` plugins inside `src/py/tests/integration/conftest.py::pytest_configure(config)` via `config.pluginmanager.import_plugin(plugin)` so `pytest src/py/tests/unit` loads 0 database plugins while `pytest src/py/tests/integration` and `pytest src/py/tests` register every installed database fixture[^int-conftest].
- **CH01-R2 — Opt-In `Resp3FakeServer` Extraction**: Move `WireParseError`, `_parse_wire_frame`, `Resp3FakeServer`, and `resp3_server` from `src/py/tests/unit/conftest.py`[^unit-conftest] into `src/py/tests/_support/resp_server.py`, add a `running_resp3_server()` context manager, delete `src/py/tests/unit/conftest.py`, and migrate all 7 callers.
- **CH01-R3 — Protocol-Verified `_support/` Doubles Package**: Implement `src/py/tests/_support/{__init__,broker,http,storage,wasm,sql}.py` and `src/py/tests/_support/sql_adapters/{__init__,bigquery,mssql,mysql,oracle,spanner}.py` with explicit protocol conformance assertions against public Vertebra interfaces.
- **CH01-R4 — Complete `*_doubles.py` Retirement and Inline Fake Consolidation**: Migrate all callers off the 20 legacy `*_doubles.py` modules, collapse 119+ duplicated inline SQLSpec fake classes plus the 5 repeated Wasmtime fake stacks and duplicated storage/broker inline fakes, delete all 20 legacy `*_doubles.py` files, and add a static hygiene test blocking regression.

### Shared Contracts & Interfaces

#### `src/py/tests/_support/__init__.py`
- `async def settle[T](mode: Literal["sync", "async"], value: T | Awaitable[T]) -> T`: Canonical sync/async resolver (strict `(mode, value)` parameter order). Asserts `inspect.isawaitable(value)` matches `mode == "async"` before awaiting or returning, raising `AssertionError` on contract drift[^db-doubles].
- `def enter_context[T](mode: Literal["sync", "async"], cm: AbstractContextManager[T] | AbstractAsyncContextManager[T]) -> AbstractAsyncContextManager[T]`: Canonical async context manager wrapper (strict `(mode, cm)` parameter order). Asserts `__enter__`/`__exit__` for `"sync"` and `__aenter__`/`__aexit__` for `"async"`, raising `AssertionError` on protocol mismatch and propagating body/cleanup exceptions without swallowing `__notes__`[^sqlspec-doubles].
- `def assert_conforms_protocol(instance: object, protocol: type[Any], *, required_attrs: Sequence[str] = ()) -> None`: Verify runtime protocol conformance (checking `isinstance` for runtime-checkable protocols and verifying every public method/property signature on `protocol` exists with matching coroutine vs sync kind).

#### `src/py/tests/_support/resp_server.py`
- Exports `WireParseError`, `Resp3FakeServer`, `running_resp3_server() -> Iterator[Resp3FakeServer]`, and `@pytest.fixture def resp3_server() -> Iterator[Resp3FakeServer]`[^unit-conftest].
- Callers opt in via `from tests._support.resp_server import Resp3FakeServer, resp3_server as resp3_server`.

#### `src/py/tests/_support/broker.py`
- Exports `RecordingLease`, `RecordingLeaseGrant`, `RecordingBroker`, `AsyncRecordingBroker` (migrated from `unit/db/_doubles.py`[^db-doubles]), `NoQuarantineBroker`, `CancelBrokerDouble`, `EventLoopAsyncBroker`, `BlockingSyncLeaseSource`, plus `FakeRedisStreamClient`, `InMemoryAsyncNotificationSource`, `InMemoryRESPQueueStoreDriver`, `InMemoryAsyncRESPQueueStoreDriver`, `StatefulAsyncQueueStore`, and `create_backend_by_url` (migrated from `unit/framework/_queue_*.py`[^queue-doubles]).
- Protocol targets: `SyncBrokerLeaseSource`, `AsyncBrokerLeaseSource`, `SyncRESPStreamClient`, `AsyncRESPStreamClient`, `AsyncNotificationSource`, `AsyncQueueStore`.

#### `src/py/tests/_support/http.py`
- Exports public helpers unifying 8 modules:
  - Server/ASGI/WS (`server/_server_doubles.py`[^server-doubles]): `make_request`, `dispatch_collect`, `AsgiWebSocketPeer`.
  - Agent & MCP (`agent/_doubles.py`, `agent/_cache_doubles.py`, `agent/a2a/_doubles.py`, `agent/core/_sse_doubles.py`, `agent/mcp/_doubles.py`, `agent/mcp/_native_doubles.py`): `DummyMockModel`, `YieldingCacheStore`, `CountingCacheStore`, `a2a_caller`, `a2a_message`, `sample_a2a_card`, `take_stream`, `run_threads`, `drain_stream`, `stateless_mcp_request`, `post_mcp`, `rpc_payload`, `registry_tool`, `forbid_signature_calls`, `init_mcp_session`, `NativeRoutes`, `stateless_mcp_json`.
  - Security (`framework/security/_security_doubles.py`): `JWT_SECRET`, `JWT_FORGING_SECRET`, `JWT_ISSUER`, `JWT_CLAIMS`, `CSRF_SECRET`, `hs256_token`, `cleared_cookie_names`, `status_route`, `rsa_key_pair`.
- Avoid private production symbol imports such as `_make_handler_id`; resolve handlers through public `Vertebra.handler_index` or public dispatch entrypoints.

#### `src/py/tests/_support/storage.py`
- Exports `MockTokenServer`, `b64url_encode`, `make_mock_jwt`, `@pytest.fixture def token_server() -> Iterator[MockTokenServer]` (migrated from `unit/storage/_doubles.py`[^storage-doubles]), plus reusable `RecordingUpload`, `FailingUpload`, `RecordingNativeStore`, `FailingNativeStore`, and `MockIamHandler` helpers replacing inline storage test fakes.

#### `src/py/tests/_support/wasm.py`
- Exports configurable Wasmtime and Component Model doubles (`FakeWasmConfig`, `FakeWasmEngine`, `FakeWasmModule`, `FakeWasiConfig`, `FakeWasmStore`, `FakeWasmInstance`, `FakeWasmLinker`, `FakeComponentType`, `FakeComponent`, `FakeComponentInstance`, `FakeComponentLinker`, `build_fake_wasmtime_module(...)`) supporting fuel, memory limits, epoch deadlines, WASI, WASI-HTTP, and component export lookups without duplicating 5 separate class stacks[^wasm-tests].

#### `src/py/tests/_support/sql.py` and `src/py/tests/_support/sql_adapters/`
- `sql.py` merges shared SQL/DB/SQLSpec doubles from `unit/db/_doubles.py`[^db-doubles], `unit/extensions/sqlspec/_doubles.py`[^sqlspec-doubles], and `unit/extensions/sqlspec/adapters/_doubles.py`[^sqlspec-adapter-doubles]:
  - Core utilities: re-exports `settle`, `enter_context`, plus `CountingAwaitable`, `CountingClient`, `FakeReader`, `FakeWriter`, `ConformingNotificationSource`, `ConformingAsyncChangeSource`, `is_row_returning_sql`.
  - Shared PEP 249 cursor/pool/stream/driver hierarchy: `TrackingStream`, `RecordingSyncCursor`, `RecordingAsyncCursor`, `DelegatingSyncCursor`, `DelegatingAsyncCursor`, `CountingSyncCursor`, `CountingAsyncCursor`, `FakeCursorWithRowId`, `FakeSyncPool`, `FakeAsyncPool`, `NativeBindConnection`, `RecordingSyncNativeDriver`, `RecordingAsyncNativeDriver`, `RecordingSyncConn`, `RecordingAsyncConn`, `SampleSyncAdapter`, `SampleAsyncAdapter`, `CountingDriver`, `EMBEDDED_NATIVE_DRIVERS`, `make_sync_items_config`, `make_async_items_config`, `LazySyncStreamDriver`, `LazyAsyncStreamDriver`, `InMemoryBigQueryEngine`, `SimulatedSyncCursor`, `SimulatedAsyncCursor`, `SimulatedSyncCoreDriver`, `SimulatedAsyncCoreDriver`, `StoreFakeSpannerClient`.
  - Shared configurable SQLSpec bases replacing 119+ inline fake classes: `TxRecordingSyncNative`, `TxRecordingAsyncNative`, `ResettableSyncNative`, `ResettableAsyncNative`, `RollbackOnlySyncConn`, `RollbackOnlyAsyncConn`, `ExecuteOnlySyncConn`, `ExecuteOnlyAsyncConn`, `FailingRollbackSyncConn`, `FailingRollbackAsyncConn`, `SavepointSyncConn`, `SavepointAsyncConn`, `ScriptedResult`, `ScriptedSyncDriver`, `ScriptedAsyncDriver`, `ScriptedSyncConfig`, `ScriptedAsyncConfig`, `RecordingSession`, `RecordingConfigMixin`, `RecordingSyncConfig`, `RecordingAsyncConfig`, `FailingSyncSession`, `FailingAsyncSession`, `FailingSyncConfig`, `FailingAsyncConfig`, `LifecycleSyncPoolConfig`, `LifecycleAsyncPoolConfig`, `NoTransactionSyncConfig`, `NoPoolAsyncTestConfig`, `FakeDataDictionaryDriver`, `ToggleRollbackSyncDriver`, `ToggleRollbackAsyncDriver`.
- `sql_adapters/{bigquery,mssql,mysql,oracle,spanner}.py` houses the 5 vendor wire/client simulators migrated verbatim in behavior from `unit/db/adapters/{bigquery,mssql,mysql,oracle,spanner}/_doubles.py`, with cross-suite classes re-exported from `tests._support.sql`.

### Non-Goals / Out-of-Scope

- Do not relocate the 4-file directory `src/py/tests/unit/db/adapters/postgres/_doubles/` (4,764 LOC of PostgreSQL binary wire harnesses); only update its import of `CountingAwaitable` in `ports.py`.
- Do not modify `ConformanceGate` xdist aggregation, integration table isolation, `Makefile` targets, or CI workflows (owned by `ch02-xdist-isolation-and-runners`).
- Do not collapse sync/async test twins or fold `test_*_events.py` into `AdapterContractCase` (owned by `ch04-contracts-monoliths-and-coverage`).
- Do not weaken, skip, or delete behavioral assertions while migrating callers.

### Failure Modes / Invariants

- **Pytest 9 non-top-level `pytest_plugins` crash**: Defining module-level `pytest_plugins` inside `src/py/tests/integration/conftest.py` fails whenever pytest runs at root (`pytest src/py/tests`, bare `pytest`, `make py-test`, `make coverage`) because `integration/conftest.py` loads after `_do_configure`. Register plugins inside `pytest_configure(config)` using `config.pluginmanager.import_plugin(plugin)` instead; `pytest_databases._service` already registers CLI options via its `pytest11` entrypoint, `docker/spanner.py::pytest_configure` executes via pytest historic hook replay, and `FixtureManager.pytest_plugin_registered` immediately parses fixtures for late-registered plugins.
- **Unit test importing `tests.integration.conftest`**: `src/py/tests/unit/db/test_postgres_zero_skip_gate.py` imports helpers directly from `tests.integration.conftest`. Keeping plugin registration inside `pytest_configure(config)` guarantees a plain Python import never loads any `pytest_databases` plugin.
- **Packaging isolation**: `src/py/tests/_support/` must remain strictly under `src/py/tests/` and excluded from published wheels (`pyproject.toml` already omits `src/py/tests/**`).
- **Concurrency safety during migration**: Legacy SQL `*_doubles.py` files stay on disk until all 3 parallel caller-migration tasks (`ch01:t08`, `ch01:t09`, `ch01:t10`) complete; `ch01:t11` deletes them atomically afterward.

## 3. Documentation & OKF Knowledge Plan

Chapter 1 introduces the `src/py/tests/_support/` test-double package and integration-only database plugin loading. Root `spec.md` tracks final OKF updates in `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` once implementation lands; no documentation files are modified by `ch01` tasks directly.

## 4. Requirement-to-Task Traceability Matrix

| Req | Tasks | Verification Strategy |
|---|---|---|
| CH01-R1 | `ch01:t01` | `behavior_tdd` + `pytest src/py/tests/unit/test_fixture_isolation.py src/py/tests/unit/test_conftest_shm_cleanup.py -q` |
| CH01-R2 | `ch01:t06` | `characterization` + `pytest` across all 7 `resp3_server` unit suites |
| CH01-R3 | `ch01:t01`, `ch01:t02`, `ch01:t03`, `ch01:t04`, `ch01:t05`, `ch01:t07` | `behavior_tdd` + `test_support_sql_contracts.py` + domain unit suites |
| CH01-R4 | `ch01:t02`, `ch01:t03`, `ch01:t04`, `ch01:t05`, `ch01:t08`, `ch01:t09`, `ch01:t10`, `ch01:t11` | `characterization` + `static_validation` (`test_support_hygiene.py`) |

## 5. Implementation Plan

Execution spans 4 parallel steps with strictly disjoint `files:` and `tests:` across all 11 tasks:
- Step 1: `ch01:t01`
- Step 2 (5 parallel tasks): `ch01:t02`, `ch01:t03`, `ch01:t04`, `ch01:t05`, `ch01:t07`
- Step 3 (4 parallel tasks): `ch01:t06`, `ch01:t08`, `ch01:t09`, `ch01:t10`
- Step 4: `ch01:t11`

- [x] [736d7997] `ch01:t01` — Isolate 22 `pytest_databases` plugins in `integration/conftest.py` and scaffold `tests/_support/__init__.py` (`tasks/t01-plugin-isolation-and-support-root.md`)
- [x] [faac39d0] `ch01:t02` — Build protocol-verified `tests/_support/broker.py` and migrate queue and broker suites (`tasks/t02-support-broker-and-queue-doubles.md`)
- [x] [9cf1c0a4] `ch01:t03` — Build `tests/_support/http.py` and migrate server, agent, MCP, A2A, SSE, and security suites (`tasks/t03-support-http-and-agent-doubles.md`)
- [x] [6061fbe0] `ch01:t04` — Build `tests/_support/storage.py` and migrate storage and GCS auth suites (`tasks/t04-support-storage-doubles.md`)
- [x] [df0ec91a] `ch01:t05` — Build `tests/_support/wasm.py` and collapse duplicated inline Wasmtime fake stacks (`tasks/t05-support-wasm-doubles.md`)
- [x] [2fd0e9f4] `ch01:t06` — Extract `Resp3FakeServer` to `tests/_support/resp_server.py`, delete `unit/conftest.py`, and migrate 7 callers (`tasks/t06-extract-resp3-server.md`)
- [x] [9768fa9a] `ch01:t07` — Build protocol-verified `tests/_support/sql.py` and `sql_adapters/` consolidating SQL and SQLSpec doubles (`tasks/t07-support-sql-and-adapters.md`)
- [x] [95be5aa1] `ch01:t08` — Migrate DB adapter, dialer, channel, and SQLAlchemy callers onto `tests._support` (`tasks/t08-migrate-db-and-sqlalchemy-callers.md`)
- [x] [6435f98d] `ch01:t09` — Migrate SQLSpec core suites and collapse inline SQLSpec core fakes (`tasks/t09-migrate-sqlspec-core-and-fakes.md`)
- [x] [12c128c2] `ch01:t10` — Migrate SQLSpec adapter suites and collapse inline adapter fakes (`tasks/t10-migrate-sqlspec-adapters-and-fakes.md`)
- [x] [571af80a] `ch01:t11` — Delete retired SQL `*_doubles.py` modules and enforce `_support` hygiene gate (`tasks/t11-retire-sql-doubles-and-hygiene-gate.md`)

### Fast Chapter Gate (`< 60s`)

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/_support && uv run --no-sync mypy src/py/tests/_support && uv run --no-sync pytest src/py/tests/unit/test_fixture_isolation.py src/py/tests/unit/test_support_sql_contracts.py src/py/tests/unit/test_support_hygiene.py src/py/tests/unit/extensions/sqlspec -n auto -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 3`, `plan_commit: f9db7db3`, `last_reviewed_commit: 4f674f8e`).
- **Completed tasks**: `11/11` completed and independently reviewed (`ch01:t01` through `ch01:t11`).
- **Next step**: Proceed to `ch02-xdist-isolation-and-runners` and `ch03-rust-binary-consolidation`.

[^test-audit]: `../../research/polyglot-test-suite-overhaul_20261219.md`
[^root-conftest]: `src/py/tests/conftest.py`
[^unit-conftest]: `src/py/tests/unit/conftest.py`
[^int-conftest]: `src/py/tests/integration/conftest.py`
[^db-doubles]: `src/py/tests/unit/db/_doubles.py`
[^sqlspec-doubles]: `src/py/tests/unit/extensions/sqlspec/_doubles.py`
[^sqlspec-adapter-doubles]: `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py`
[^queue-doubles]: `src/py/tests/unit/framework/_queue_doubles.py`
[^server-doubles]: `src/py/tests/unit/server/_server_doubles.py`
[^storage-doubles]: `src/py/tests/unit/storage/_doubles.py`
[^wasm-tests]: `src/py/tests/unit/wasm/test_wasm.py`
