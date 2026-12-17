---
type: Task
id: "ch06:t12"
chapter_id: ch06-sqlspec-adapters
title: "Issue #411 (part 4): Implement SybaseSyncConfig and SybaseAsyncConfig"
description: "Create adapters/sybase/config.py implementing _SybaseConfigMixin, SybaseSyncConfig, and SybaseAsyncConfig over SyncAdapterConfig/AsyncAdapterConfig with LazyStoreAttr stores and TLS/mTLS replica inheritance."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t11"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py:33-399"
  - "src/py/vertebra/extensions/sqlspec/driver/config.py:72-310"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:258-320"
  - "src/py/vertebra/db/adapters/sybase/config.py:21-73"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/config.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
estimated_loc: 240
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
  - id: sybase-config
    resource: "repo:src/py/vertebra/db/adapters/sybase/config.py::SybaseConfig"
    title: "Sybase ASE configuration and TLS validation"
tags:
  - sqlspec
  - sybase
  - config
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/sybase/config.py` implementing `_SybaseConfigMixin`, `SybaseSyncConfig`, and `SybaseAsyncConfig`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py` for `#411`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py:33-399` — `_MSSQLConfigMixin` and `SyncAdapterConfig`/`AsyncAdapterConfig` wiring.
- `src/py/vertebra/extensions/sqlspec/driver/config.py:72-310` — `_AdapterLifecycleMixin` setup, `_resolve_engine_config`, and replica derivation.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py:258-320` — `_prepare_setup` calling `cls._resolve_engine_config(...)` (Sybase has no connector retry features, so it does not use `_resolve_retry_engine_config`).
- `src/py/vertebra/db/adapters/sybase/config.py:21-73` — `SybaseConfig` fields and TLS/mTLS defaults.

## Symbol & Signature Contracts

- **`_SybaseConfigMixin(_AdapterLifecycleMixin)`**:
  - `adapter_name: ClassVar[str | None] = "vertebra_sybase"`, `dialect: ClassVar[str] = "sybase"`, `_config_cls: ClassVar[type[SybaseConfig]] = SybaseConfig`.
  - `events_store_class = LazyStoreAttr("vertebra.extensions.sqlspec.adapters.sybase.events", "SybaseEventQueueStore")`.
  - `litestar_store_class = LazyStoreAttr("vertebra.extensions.sqlspec.adapters.sybase.litestar", "SybaseLitestarStore", package="litestar")`.
  - `_SIGNATURE_NAMESPACE_TYPES` mapping `SybaseConnectionParams`, `SybaseDriverFeatures`, and `SybasePoolParams`.
  - `_POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})`. Define no `_DEFAULT_DSN`; only `_resolve_retry_engine_config` reads one.
  - `_ENDPOINT_KEYS` holds `host`, `server`, `address`, `port`, `database`, `db`, and the URL aliases. `_INHERITED_ENDPOINT_FIELDS` holds `user`, `password`, `application_name`, `charset`, `packet_size`, `tls_mode`, `tls_profile`, `password_encryption`, `ca_pem`, `client_cert_pem`, `client_key_pem`, and `server_name`.
  - `__init__` takes the same parameters as `_MSSQLConfigMixin.__init__` with `Sybase*` types, creates `InitializedConnections`, and keeps the user `on_connection_create` hook.
  - `_prepare_setup(cls, config, *, share_pool, broker, connection_config, driver_features, reset_session_on_release, kwargs) -> tuple[SybaseConfig, Any, bool, dict[str, Any], dict[str, Any]]` accepts `SybaseConfig`, `SybaseConnectionParams`, and URL strings (`sybase://` / `sybases://`). It strips `_POOL_ONLY_KEYS` (`SybaseConfig` has no pool-size fields), then calls `cls._resolve_engine_config(cls, explicit_cfg, build_fn=build_connection_config, share_pool=..., broker=..., connection_config=build_conn, driver_features=features, kwargs=build_overrides)`.
  - `derive_pool(self, **overrides: Any) -> Self` follows `_MSSQLConfigMixin.derive_pool` without the retry-key step, so an endpoint override keeps the `_INHERITED_ENDPOINT_FIELDS` values of the parent.
  - `_build_replica_spec_overrides` delegates to `_build_endpoint_replica_overrides` with `_parse_replica_endpoint`, which accepts `sybase://`, `sybases://`, and bare `host:port/database`.
  - `get_signature_namespace` adds `_SIGNATURE_NAMESPACE_TYPES` through `_update_signature_namespace`.
- **`SybaseSyncConfig(_SybaseConfigMixin, SyncAdapterConfig[SybaseConfig, SyncSybaseDriver, SyncSybaseDriver, SybaseSyncDriver])`** and **`SybaseAsyncConfig(_SybaseConfigMixin, AsyncAdapterConfig[SybaseConfig, AsyncSybaseDriver, AsyncSybaseDriver, SybaseAsyncDriver])`**:
  - Wire `connection_type`, `_driver_cls`, `driver_type`, `_connection_context_class`, `_session_context_class`, and lazy `adk_*` descriptors (`package="google-adk"`).

## Edge Cases & Error Semantics

- Reject `replicas=True` with `ImproperConfigurationError` (raised by `_build_endpoint_replica_overrides`).
- Reject an empty replica endpoint and any scheme other than `sybase://` or `sybases://` with `ImproperConfigurationError`.
- Preserve `driver_features` isolation across `derive_pool` and reject invalid TLS/mTLS combinations via `SybaseConfig`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py` verifying `SybaseSyncConfig` / `SybaseAsyncConfig` initialization from `sybase://` and `sybases://` URLs, `SybaseConnectionParams`, `derive_pool` TLS preservation, and `provide_session()` / `provide_connection()` lifecycle. `provide_connection()` yields the native driver, so a health check is `connection.ping()`; assert that call reaches the connection double and that the session is cleaned up on exit.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sybase/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/sybase/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sybase/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py -q --tb=short
```

## Acceptance Criteria

- [x] `SybaseSyncConfig` and `SybaseAsyncConfig` construct cleanly, share pools, derive replicas with TLS/mTLS settings preserved, and expose lazy store descriptors.
- [x] `ruff`, `mypy`, and `test_sybase.py` pass with zero errors.

## Notes & Discoveries

None yet.
