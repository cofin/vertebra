---
type: Task
id: "ch02-mongodb:t24"
chapter_id: ch02-mongodb
title: "Register pytest_databases.docker.mongodb fixture and add DocumentConformanceSpec"
description: "Enable pytest_databases.docker.mongodb in conftest.py, add vtb_mongodb_config fixture, and implement DocumentConformanceSpec and round-trip tests in test_driver_conformance.py."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch02-mongodb:t23"
read_set:
  - "src/py/tests/conftest.py:20-38"
  - "src/py/tests/integration/conftest.py:459-482"
  - "src/py/tests/integration/db/test_driver_conformance.py:364-384"
  - "src/py/tests/integration/db/test_driver_conformance.py:622-645"
  - "src/py/tests/integration/db/test_driver_conformance.py:1495-1620"
  - "src/py/tests/integration/db/test_driver_conformance.py:1854-1882"
  - "src/py/tests/integration/conformance_gate.py:22-35"
  - "src/py/tests/unit/db/test_conformance_gate.py:125-140"
files:
  - src/py/tests/conftest.py
  - src/py/tests/integration/conftest.py
  - src/py/tests/integration/conformance_gate.py
tests:
  - src/py/tests/integration/db/test_driver_conformance.py
  - src/py/tests/unit/db/test_conformance_gate.py
estimated_loc: 195
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: conftest
    resource: src/py/tests/conftest.py
    title: "Candidate pytest-databases Docker fixture plugin list"
  - id: integration-conftest
    resource: src/py/tests/integration/conftest.py
    title: "vtb_redis_config and vtb_valkey_config fixtures"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec
    title: "Non-SQL conformance specification and resolution helpers"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-24 DocumentConformanceSpec and Docker MongoDB fixture"
tags:
  - testing
  - conformance
  - mongodb
  - docker
---

# t24 — Register `pytest_databases.docker.mongodb` fixture and add `DocumentConformanceSpec`

## Objective & Scope Boundary

Register `pytest_databases.docker.mongodb` in `src/py/tests/conftest.py`, add `vtb_mongodb_config` and `vtb_mongodb_driver` fixtures in `src/py/tests/integration/conftest.py`, and add `DocumentConformanceSpec` modeled on `CacheConformanceSpec` in `src/py/tests/integration/db/test_driver_conformance.py` [^conftest] [^integration-conftest] [^conformance] [^root-spec]. Do not alter existing SQL or cache conformance suites.

## Bounded Read Manifest

- `src/py/tests/conftest.py:20-38` — `_CANDIDATE_DB_PLUGINS` tuple.
- `src/py/tests/integration/conftest.py:459-482` — `vtb_redis_config` and `vtb_valkey_config` fixtures.
- `src/py/tests/integration/db/test_driver_conformance.py:364-384` — `CacheConformanceSpec` struct fields.
- `src/py/tests/integration/db/test_driver_conformance.py:622-645` — `CACHE_ENGINE_SPECS` tuple.
- `src/py/tests/integration/db/test_driver_conformance.py:1495-1620` — Offline config test, `_resolve_cache_config`, and live sync/async round-trip tests.
- `src/py/tests/integration/db/test_driver_conformance.py:1854-1882` — `VERTEBRA_CONFORMANCE_ENGINES` filter unit test.

## Symbol & Signature Contracts

In `src/py/tests/conftest.py`:

- Add `"pytest_databases.docker.mongodb"` to `_CANDIDATE_DB_PLUGINS`.

In `src/py/tests/integration/conformance_gate.py` and `src/py/tests/unit/db/test_conformance_gate.py`:

- Add `"mongodb"` to `ConformanceGate.SUPPORTED_ENGINES` so `make db-conformance ENGINE=mongodb` succeeds instead of raising `pytest.UsageError`.
- Update the exact `Allowed engines: ...` regex assertion in `src/py/tests/unit/db/test_conformance_gate.py` (inserting `mongodb` alphabetically between `mariadb` and `mssql`).

In `src/py/tests/integration/conftest.py`:

```python
@pytest.fixture
def vtb_mongodb_config(mongodb_service: MongoDBService) -> MongoDBConfig:
    """Return a MongoDBConfig wired to the pytest-databases MongoDBService container."""
    return MongoDBConfig.from_url(mongodb_service.uri, database=mongodb_service.database)


@pytest.fixture
def vtb_mongodb_driver(vtb_mongodb_config: MongoDBConfig) -> SyncMongoDBDriver:
    """Return a native SyncMongoDBDriver wired to the pytest-databases MongoDBService container."""
    return SyncMongoDBDriver(vtb_mongodb_config)
```

Import `MongoDBService` under `TYPE_CHECKING` from `pytest_databases.docker.mongodb`, and `MongoDBConfig` / `SyncMongoDBDriver` from `vertebra.db.adapters.mongodb`.

In `src/py/tests/integration/db/test_driver_conformance.py`:

```python
class DocumentConformanceSpec(FrozenBaseStruct, frozen=True, gc=False):
    """Declarative specification for a non-SQL document database adapter pair."""

    engine: str
    config_cls: type[Any]
    sync_driver_cls: type[Any]
    async_driver_cls: type[Any]
    tcp_url: str
    srv_url: str
    env_dsn_vars: tuple[str, ...] = ()
    container_fixture: str | None = None
    native_extension_module: str | None = None
```

- `DOCUMENT_ENGINE_SPECS`: contains the `mongodb` entry with `tcp_url="mongodb://127.0.0.1:27017/vtb_conformance"`, `srv_url="mongodb+srv://cluster.example.net/vtb_conformance?retryWrites=false"`, `env_dsn_vars=("VERTEBRA_CONFORMANCE_MONGODB_DSN",)`, `container_fixture="vtb_mongodb_config"`, and `native_extension_module="vertebra._mongodb"`.
- `_resolve_document_config(doc_spec: DocumentConformanceSpec, request: pytest.FixtureRequest) -> BaseDatabaseConfig` mirroring `_resolve_cache_config` (checks `VERTEBRA_CONFORMANCE_ENGINES` BEFORE resolving Docker fixtures; fails loud if `VERTEBRA_CONFORMANCE_DOCKER=1` and `vertebra._mongodb` is missing).

## Edge Cases & Error Semantics

- Offline tests (`test_document_config_url_pool_key_and_provide_driver`, `test_resolve_document_config_honors_engine_env_filter`) never launch Docker containers and run inside `make mongodb-test`.
- Live tests (`test_sync_document_roundtrip_and_arrow`, `test_async_document_roundtrip_and_arrow`) use unique collection names (or drop the collection in `finally:`) so repeated runs stay isolated.
- When `VERTEBRA_CONFORMANCE_ENGINES` selects another engine (e.g. `"postgres"`), `_resolve_document_config` skips before calling `request.getfixturevalue("vtb_mongodb_config")` so Docker never starts MongoDB unnecessarily.
- Live conformance checks skip cleanly when neither `VERTEBRA_CONFORMANCE_MONGODB_DSN` nor `VERTEBRA_CONFORMANCE_DOCKER=1` is set.
- Zero inline `#` comments in Python files.

## Public-Seam Test Blueprint

In `src/py/tests/integration/db/test_driver_conformance.py`:

1. `test_document_config_url_pool_key_and_provide_driver` (`@pytest.mark.anyio`) — parse both `tcp_url` and `srv_url` via `DatabaseRegistry.parse_url`, compare to `from_url`, check repeatable `pool_key()` starting with `"mongodb"`, check `resolve_driver_classes()`, and verify `provide_driver` reuses sync instances and closes cleanly.
2. `test_resolve_document_config_honors_engine_env_filter` — parametrize `"postgres"` (skip), `"mongodb"` (resolve), and `"postgres,mongodb"` (resolve).
3. `test_sync_document_roundtrip_and_arrow` — exercise `ping()`, `run_command({"insert": ...})`, `run_raw_command(encode_bson({"ping": 1}))`, and `run_cursor_command`. Verify `find` with `projection`, `sort`, and `limit`, plus `find(..., raw=True)` returning raw BSON bytes. Verify `aggregate` with `max_time_ms` and `allow_disk_use`, `list_databases`, `list_collections`, and `list_collection_names`. Assert round-trips for `ObjectId`, `Decimal128`, `Int64`, UTC `datetime`, `UUID`, and `bson_size`. Assert `find_arrow` with an explicit schema and zero-row `find_arrow` both preserve exact column metadata.
4. `test_async_document_roundtrip_and_arrow` (`@pytest.mark.anyio`) — async mirror of `test_sync_document_roundtrip_and_arrow` using `async for` cursor iteration, `aggregate_arrow`, and `await driver.aclose()`.

## Verification

```bash
# Run offline MongoDB conformance tests and engine filter tests
uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py src/py/tests/integration/db/test_driver_conformance.py -k "mongodb or document_config or allowed" -q --tb=short

# Run scoped make mongodb-test suite
make mongodb-test

# Lint and type-check touched test files
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/integration/db/test_driver_conformance.py
uv run --no-sync mypy src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/integration/db/test_driver_conformance.py
```

When Docker is available, also run:

```bash
make db-conformance ENGINE=mongodb
```

## Acceptance Criteria

- [ ] `pytest_databases.docker.mongodb` registers conditionally in `_CANDIDATE_DB_PLUGINS`.
- [ ] `vtb_mongodb_config` and `vtb_mongodb_driver` fixtures exist in `src/py/tests/integration/conftest.py`.
- [ ] Offline `DocumentConformanceSpec` tests pass without Docker and `VERTEBRA_CONFORMANCE_ENGINES` skips unselected runs before container startup.
- [ ] Live sync and async tests exercise command, raw command, cursor command, find, raw cursor, aggregate (`max_time_ms`, `allow_disk_use`), list APIs, typed BSON, `bson_size`, and zero-row Arrow export.

## Notes & Discoveries

`pytest_databases.docker.mongodb.MongoDBService.uri` returns an authenticated `mongodb://mongo_user:mongo_password@host:port/pytest_db?authSource=admin` URI out of the box.

[^conftest]: `src/py/tests/conftest.py` — Candidate database fixture plugin list.
[^integration-conftest]: `src/py/tests/integration/conftest.py` — Integration fixture factories.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec` — Non-SQL conformance pattern.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-24 requirement.
