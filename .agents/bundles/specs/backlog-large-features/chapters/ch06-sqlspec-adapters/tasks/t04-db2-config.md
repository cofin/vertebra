---
type: Task
id: "ch06:t04"
chapter_id: ch06-sqlspec-adapters
title: "Issue #409 (part 4): Implement DB2SyncConfig and DB2AsyncConfig"
description: "Create adapters/db2/config.py implementing _DB2ConfigMixin, DB2SyncConfig, and DB2AsyncConfig over SyncAdapterConfig/AsyncAdapterConfig with LazyStoreAttr stores, derive_pool, and Kerberos/TLS option preservation."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t03"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py:33-399"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:72-310"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:258-320"
  - "src/py/vertebra/db/adapters/db2/config.py:27-93"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/db2/config.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: mssql-config
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py::MSSQLSyncConfig"
    title: "Reference SQLSpec network adapter config"
  - id: adapter-lifecycle
    resource: "repo:src/py/vertebra/extensions/sqlspec/driver/config.py::_AdapterLifecycleMixin"
    title: "Shared adapter lifecycle and pool derivation"
tags:
  - sqlspec
  - db2
  - config
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/db2/config.py` implementing `_DB2ConfigMixin`, `DB2SyncConfig`, and `DB2AsyncConfig`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py` for `#409`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py:33-399` — `_MSSQLConfigMixin`, `LazyStoreAttr` descriptors, `_prepare_setup`, and `SyncAdapterConfig`/`AsyncAdapterConfig` wiring.
- `src/py/vertebra/extensions/sqlspec/driver/config.py:72-310` — `_AdapterLifecycleMixin` setup, `_resolve_engine_config`, broker resolution, and replica derivation.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:258-320` — `_prepare_setup` calling `cls._resolve_engine_config(...)` (Db2 has no connector retry features, so it does not use `_resolve_retry_engine_config`).
- `src/py/vertebra/db/adapters/db2/config.py:27-93` — `DB2Config` fields and defaults.

## Symbol & Signature Contracts

- **`_DB2ConfigMixin(_AdapterLifecycleMixin)`**:
  - `adapter_name: ClassVar[str | None] = "vertebra_db2"`, `dialect: ClassVar[str] = "db2"`, `_config_cls: ClassVar[type[DB2Config]] = DB2Config`.
  - `events_store_class = LazyStoreAttr("vertebra.extensions.sqlspec.adapters.db2.events", "DB2EventQueueStore")`.
  - `litestar_store_class = LazyStoreAttr("vertebra.extensions.sqlspec.adapters.db2.litestar", "DB2LitestarStore", package="litestar")`.
  - `_SIGNATURE_NAMESPACE_TYPES` mapping `DB2ConnectionParams`, `DB2DriverFeatures`, and `DB2PoolParams`.
  - `_POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})`. Define no `_DEFAULT_DSN`; only `_resolve_retry_engine_config` reads one.
  - `_ENDPOINT_KEYS` holds `host`, `hostname`, `port`, `database`, `connection_string`, and the URL aliases. `_INHERITED_ENDPOINT_FIELDS` holds `user`, `password`, `application_name`, `current_schema`, `security`, `secmec`, `tls_enabled`, `tls_profile`, `trust_server_certificate`, `ca_pem`, `server_name`, `krb_token`, `krb_principal`, and `token_provider`.
  - `__init__` takes the same parameters as `_MSSQLConfigMixin.__init__` with `DB2*` types, creates `InitializedConnections`, and keeps the user `on_connection_create` hook.
  - `_prepare_setup(cls, config, *, share_pool, broker, connection_config, driver_features, reset_session_on_release, kwargs) -> tuple[DB2Config, Any, bool, dict[str, Any], dict[str, Any]]` accepts `DB2Config`, `DB2ConnectionParams`, URL strings (`db2://` / `db2s://`), and ODBC strings (`DATABASE=...;HOSTNAME=...;`). It maps `min_size` / `max_size` to `pool_min_size` / `pool_max_size`, then calls `cls._resolve_engine_config(cls, explicit_cfg, build_fn=build_connection_config, share_pool=..., broker=..., connection_config=build_conn, driver_features=features, kwargs=build_overrides)`.
  - `derive_pool(self, **overrides: Any) -> Self` follows `_MSSQLConfigMixin.derive_pool` without the retry-key step, so an endpoint override keeps the `_INHERITED_ENDPOINT_FIELDS` values of the parent.
  - `_build_replica_spec_overrides` delegates to `_build_endpoint_replica_overrides` with `_parse_replica_endpoint`, which accepts `db2://`, `db2s://`, bare `host:port/database`, and ODBC strings.
  - `get_signature_namespace` adds `_SIGNATURE_NAMESPACE_TYPES` through `_update_signature_namespace`.
- **`DB2SyncConfig(_DB2ConfigMixin, SyncAdapterConfig[DB2Config, SyncDB2Driver, SyncDB2Driver, DB2SyncDriver])`** and **`DB2AsyncConfig(_DB2ConfigMixin, AsyncAdapterConfig[DB2Config, AsyncDB2Driver, AsyncDB2Driver, DB2AsyncDriver])`**:
  - Wire `connection_type`, `_driver_cls`, `driver_type`, `_connection_context_class`, `_session_context_class`, and lazy `adk_store_class`, `adk_memory_store_class`, `adk_artifact_store_class` (`package="google-adk"`).

## Edge Cases & Error Semantics

- Reject bool-typed replica specifications (`replicas=True`) with `ImproperConfigurationError` (raised by `_build_endpoint_replica_overrides`).
- Reject an empty replica endpoint and any scheme other than `db2://` or `db2s://` with `ImproperConfigurationError`.
- Preserve `on_connection_create` hooks and `reset_session_on_release` across `derive_pool` without mutating the parent `driver_features` dict.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py` verifying:
  - `DB2SyncConfig` and `DB2AsyncConfig` construction from `db2://` URLs, ODBC strings, `DB2ConnectionParams` dicts, and `DB2Config` instances.
  - `derive_pool` / replica endpoint overrides preserving `ca_pem`, `security`, and `token_provider`.
  - `provide_session()` and `provide_connection()` lifecycle using `connection_instance` / pool doubles, including `signature_namespace` type resolution.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/db2/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/db2/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/db2/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py -q --tb=short
```

## Acceptance Criteria

- [x] `DB2SyncConfig` and `DB2AsyncConfig` resolve DSN/ODBC inputs, share pools cleanly, preserve TLS/Kerberos settings on `derive_pool`, and expose lazy store descriptors.
- [x] `ruff`, `mypy`, and `test_db2.py` pass with zero errors.

## Notes & Discoveries

None yet.
