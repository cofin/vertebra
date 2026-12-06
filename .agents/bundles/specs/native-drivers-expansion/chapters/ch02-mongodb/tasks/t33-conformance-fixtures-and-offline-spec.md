---
type: Task
id: "ch02-mongodb:t33"
chapter_id: ch02-mongodb
title: "Register MongoDB fixtures, conformance gate engine, and offline DocumentConformanceSpec"
description: "Enable pytest_databases.docker.mongodb, add vtb_mongodb_config and vtb_mongodb_driver, allow ENGINE=mongodb in ConformanceGate, and add DocumentConformanceSpec with offline tests."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch02-mongodb:t31"
read_set:
  - "src/py/tests/conftest.py:20-38"
  - "src/py/tests/integration/conftest.py:459-482"
  - "src/py/tests/integration/conformance_gate.py:22-35"
  - "src/py/tests/unit/db/test_conformance_gate.py:125-140"
  - "src/py/tests/integration/db/test_driver_conformance.py:364-384"
  - "src/py/tests/integration/db/test_driver_conformance.py:622-645"
  - "src/py/tests/integration/db/test_driver_conformance.py:1495-1550"
files:
  - src/py/tests/conftest.py
  - src/py/tests/integration/conftest.py
  - src/py/tests/integration/conformance_gate.py
tests:
  - src/py/tests/integration/db/test_driver_conformance.py
  - src/py/tests/unit/db/test_conformance_gate.py
estimated_loc: 200
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
sources:
  - id: conftest
    resource: src/py/tests/conftest.py
    title: "Candidate pytest-databases Docker fixture plugin list"
  - id: integration-conftest
    resource: src/py/tests/integration/conftest.py
    title: "vtb_redis_config and vtb_valkey_config fixtures"
  - id: conformance-gate
    resource: src/py/tests/integration/conformance_gate.py
    title: "ConformanceGate.SUPPORTED_ENGINES"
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

# t33 — Register MongoDB fixtures, conformance gate engine, and offline `DocumentConformanceSpec`

## Objective & Scope Boundary

Register the MongoDB Docker plugin and fixtures, allow `ENGINE=mongodb`, and add `DocumentConformanceSpec` with offline tests [^conftest] [^integration-conftest] [^conformance-gate] [^conformance] [^root-spec]. Live round-trip tests live in `t34`. Existing SQL and cache suites stay unchanged.

## Bounded Read Manifest

- `src/py/tests/conftest.py:20-38` — `_CANDIDATE_DB_PLUGINS`.
- `src/py/tests/integration/conftest.py:459-482` — `vtb_redis_config` and `vtb_valkey_config`.
- `src/py/tests/integration/conformance_gate.py:22-35` — `SUPPORTED_ENGINES`.
- `src/py/tests/unit/db/test_conformance_gate.py:125-140` — `Allowed engines:` regex.
- `src/py/tests/integration/db/test_driver_conformance.py:364-384` — `CacheConformanceSpec`.
- `src/py/tests/integration/db/test_driver_conformance.py:622-645` — `CACHE_ENGINE_SPECS`.
- `src/py/tests/integration/db/test_driver_conformance.py:1495-1550` — Offline cache test and `_resolve_cache_config`.

## Symbol & Signature Contracts

- `src/py/tests/conftest.py`: add `"pytest_databases.docker.mongodb"` to `_CANDIDATE_DB_PLUGINS`.
- `conformance_gate.py`: add `"mongodb"` to `SUPPORTED_ENGINES`; update the `Allowed engines:` regex in `test_conformance_gate.py` (`mongodb` between `mariadb` and `mssql`).
- `src/py/tests/integration/conftest.py`:

```python
@pytest.fixture
def vtb_mongodb_config(mongodb_service: MongoDBService) -> MongoDBConfig:
    """Return a MongoDBConfig wired to the pytest-databases MongoDBService container."""
    return MongoDBConfig.from_url(mongodb_service.uri, database=mongodb_service.database)


@pytest.fixture
def vtb_mongodb_driver(vtb_mongodb_config: MongoDBConfig) -> SyncMongoDBDriver:
    """Return a SyncMongoDBDriver wired to the pytest-databases MongoDBService container."""
    return SyncMongoDBDriver(vtb_mongodb_config)
```

`MongoDBService` imports under `TYPE_CHECKING` from `pytest_databases.docker.mongodb`.

- `test_driver_conformance.py`:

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

- `DOCUMENT_ENGINE_SPECS` holds the `mongodb` entry: `tcp_url="mongodb://127.0.0.1:27017/vtb_conformance"`, `srv_url="mongodb+srv://cluster.example.net/vtb_conformance?retryWrites=false"`, `env_dsn_vars=("VERTEBRA_CONFORMANCE_MONGODB_DSN",)`, `container_fixture="vtb_mongodb_config"`, `native_extension_module="vertebra._mongodb"`.
- `_resolve_document_config(doc_spec, request) -> BaseDatabaseConfig` mirrors `_resolve_cache_config`: it checks `VERTEBRA_CONFORMANCE_ENGINES` before resolving fixtures and fails loud when `VERTEBRA_CONFORMANCE_DOCKER=1` and `vertebra._mongodb` is missing.

## Edge Cases & Error Semantics

- Offline tests never start containers and run inside `make mongodb-test`.
- When `VERTEBRA_CONFORMANCE_ENGINES` selects another engine, `_resolve_document_config` skips before `request.getfixturevalue`.
- Without `VERTEBRA_CONFORMANCE_MONGODB_DSN` or `VERTEBRA_CONFORMANCE_DOCKER=1`, live resolution skips.
- No inline `#` comments.

## Public-Seam Test Blueprint

1. `test_document_config_url_pool_key_and_provide_driver` (`anyio`) — both URLs parse through `DatabaseRegistry.parse_url` and match `from_url`; `pool_key()` starts with `"mongodb"`; `resolve_driver_classes()` works; `provide_driver` reuses sync instances and closes.
2. `test_resolve_document_config_honors_engine_env_filter` — `"postgres"` skips, `"mongodb"` and `"postgres,mongodb"` resolve.
3. `test_conformance_gate_allows_mongodb` — updated regex in `test_conformance_gate.py` passes.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py src/py/tests/integration/db/test_driver_conformance.py -k "document or allowed" -q --tb=short
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/integration/conformance_gate.py src/py/tests/integration/db/test_driver_conformance.py
uv run --no-sync mypy src/py/tests/integration/conftest.py src/py/tests/integration/db/test_driver_conformance.py
```

## Acceptance Criteria

- [ ] `pytest_databases.docker.mongodb` registers conditionally.
- [ ] `vtb_mongodb_config` and `vtb_mongodb_driver` exist.
- [ ] `ENGINE=mongodb` passes the gate; offline document tests pass without Docker.

## Notes & Discoveries

`MongoDBService.uri` returns an authenticated `mongodb://mongo_user:mongo_password@host:port/pytest_db?authSource=admin` URI.

[^conftest]: `src/py/tests/conftest.py` — Candidate database fixture plugin list.
[^integration-conftest]: `src/py/tests/integration/conftest.py` — Integration fixture factories.
[^conformance-gate]: `src/py/tests/integration/conformance_gate.py` — Supported conformance engines.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec` — Non-SQL conformance pattern.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-24 requirement.
