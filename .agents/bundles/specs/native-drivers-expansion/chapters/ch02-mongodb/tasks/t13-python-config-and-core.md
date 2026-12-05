---
type: Task
id: "ch02-mongodb:t13"
chapter_id: ch02-mongodb
title: "Implement MongoDBConfig and adapters/mongodb/core.py with unit tests"
description: "Create MongoDBConfig and core.py helpers for URL parsing, pool keys, DocumentDB AWS RDS CA injection, OIDC callbacks, and Arrow schema normalization."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t11"
  - "ch02-mongodb:t12"
read_set:
  - "src/py/vertebra/db/adapters/redis/config.py:1-43"
  - "src/py/vertebra/db/adapters/redis/core.py:86-134"
  - "src/py/vertebra/db/adapters/mysql/config.py:12-20"
  - "src/py/vertebra/db/driver/_cloud_auth.py:83-98"
files:
  - src/py/vertebra/db/adapters/mongodb/config.py
  - src/py/vertebra/db/adapters/mongodb/core.py
tests:
  - src/py/tests/unit/db/test_mongodb_config.py
estimated_loc: 245
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: redis-config
    resource: src/py/vertebra/db/adapters/redis/config.py
    title: "Frozen BaseDatabaseConfig subclass precedent"
  - id: redis-core
    resource: src/py/vertebra/db/adapters/redis/core.py
    title: "Client kwargs builder and auth error predicate precedent"
  - id: cloud-auth
    resource: src/py/vertebra/db/driver/_cloud_auth.py::DatabaseTokenProvider
    title: "Shared cloud authentication token provider protocol"
  - id: mysql-config
    resource: src/py/vertebra/db/adapters/mysql/config.py
    title: "aws_rds_root_ca_pem import and auto-injection precedent"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-04 and REQ-23 config, TLS, OIDC, and DocumentDB contracts"
tags:
  - python
  - mongodb
  - config
  - tls
---

# t13 — Implement `MongoDBConfig` and `adapters/mongodb/core.py` with unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/config.py` and `src/py/vertebra/db/adapters/mongodb/core.py`, paired with `src/py/tests/unit/db/test_mongodb_config.py`. Implement URL parsing (`mongodb://` and `mongodb+srv://`), redacted `__repr__`, repeatable `pool_key()`, DocumentDB RDS CA auto-injection, OIDC adaptation, native module loading, and Arrow schema normalization [^redis-config] [^redis-core] [^mysql-config] [^cloud-auth]. Do not implement sync or async drivers (`t14`, `t15`) or touch `registry.py` (`t16`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/config.py:1-43` — `ClassVar` declarations (`dialect`, `dialect_tag`, `url_schemes`, `driver_module`, `sync_driver_name`, `async_driver_name`) and redacted `__repr__`.
- `src/py/vertebra/db/adapters/redis/core.py:86-134` — `build_*_client_kwargs` and auth rejection helper patterns.
- `src/py/vertebra/db/adapters/mysql/config.py:12-20` — `from vertebra.db.dialer import aws_rds_root_ca_pem`.
- `src/py/vertebra/db/driver/_cloud_auth.py:83-98` — `DatabaseTokenProvider` protocol.

## Symbol & Signature Contracts

In `src/py/vertebra/db/adapters/mongodb/config.py`:

```python
class MongoDBConfig(BaseDatabaseConfig, frozen=True, gc=False, kw_only=True):
    dialect: ClassVar[str] = "mongodb"
    dialect_tag: ClassVar[int] = MONGODB_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("mongodb", "mongodb+srv")
    driver_module: ClassVar[str] = "vertebra.db.adapters.mongodb.driver"
    sync_driver_name: ClassVar[str] = "SyncMongoDBDriver"
    async_driver_name: ClassVar[str] = "AsyncMongoDBDriver"

    url: str = "mongodb://localhost:27017"
    database: str | None = None
    app_name: str = "vertebra-mongodb"
    username: str | None = None
    password: str | None = None
    auth_source: str | None = None
    auth_mechanism: str | None = None
    oidc_callback: Any = None
    token_provider: Any = None
    server_selection_timeout_ms: int = 5000
    connect_timeout_ms: int = 10_000
    socket_timeout_ms: int | None = None
    max_pool_size: int | None = None
    min_pool_size: int | None = None
    max_idle_time_ms: int | None = None
    retry_writes: bool | None = None
    retry_reads: bool | None = None
    direct_connection: bool | None = None
    load_balanced: bool | None = None
    tls: bool | None = None
    tls_profile: str = "compatible"
    tls_ca_file: str | None = None
    tls_ca_pem: str | None = None
    tls_cert_key_file: str | None = None
    tls_allow_invalid_certificates: bool = False
    tls_allow_invalid_hostnames: bool = False
    use_aws_rds_ca: bool | None = None
    preserve_int_types: bool = False
    preserve_binary: bool = False
    uuid_representation: Literal["standard", "unspecified"] = "standard"
    broker: Any = None
```

Required methods and helpers in `config.py`:

- `is_documentdb_host(url: str) -> bool`
- `redact_mongodb_url(url: str) -> str`
- `MongoDBConfig.from_url(cls, url: str, **overrides: Any) -> Self`
- `MongoDBConfig.pool_key(self) -> tuple[Any, ...] | None`
- `MongoDBConfig.uses_tls` property (`bool`)
- `MongoDBConfig.__repr__(self) -> str`

In `src/py/vertebra/db/adapters/mongodb/core.py`:

- `normalize_tls_profile(value: object) -> str` (accepts `"compatible"`, rejects `"strict"` and unknown names with `ImproperConfigurationError` matching `MySQLCore` and `OracleCore`)
- `load_native_mongodb() -> Any` (calls `ensure_module("vertebra._mongodb", package="vertebra-core[mongodb]", extra="mongodb")`)
- `adapt_oidc_callback(config: MongoDBConfig) -> Callable[[dict[str, Any]], Any] | None`
- `build_mongodb_client_kwargs(config: MongoDBConfig) -> dict[str, Any]`
- `normalize_arrow_schema(schema: Mapping[str, str] | Sequence[tuple[str, str]] | None) -> list[tuple[str, str]] | None`
- `is_mongodb_auth_error(exc: BaseException) -> bool`
- Lazy native wrappers: `encode_bson`, `decode_bson`, `bson_size`, `bson_type_name`.

## Edge Cases & Error Semantics

- Validate `url` begins with `mongodb://` or `mongodb+srv://`; otherwise raise `ImproperConfigurationError`.
- Reject non-positive `server_selection_timeout_ms`, `connect_timeout_ms`, or `socket_timeout_ms` with `ImproperConfigurationError`.
- Reject setting both `tls_ca_file` and `tls_ca_pem`, or setting both `oidc_callback` and `token_provider`, with `ImproperConfigurationError`.
- Reject `auth_mechanism="GSSAPI"` (case-insensitive) and `tls_profile="strict"` with `ImproperConfigurationError`. Reject `tls_allow_invalid_hostnames=True` with `NotSupportedError` (`rustls-tls-aws-lc` does not expose `allow_invalid_hostnames`).
- When `use_aws_rds_ca is True`, or `use_aws_rds_ca is None` and `is_documentdb_host(self.url)` is `True`, and neither `tls_ca_file` nor `tls_ca_pem` is supplied, inject `tls_ca_pem = aws_rds_root_ca_pem()` and `tls = True` via `msgspec.structs.force_setattr` [^mysql-config].
- `from_url` extracts standard MongoDB URI query keys for auth, retry, topology, TLS, timeouts, pooling, and `appName`. It maps `authSource`, `authMechanism`, `retryWrites`, `retryReads`, `directConnection`, `loadBalanced`, `tls`, `ssl`, `tlsCAFile`, `tlsCertificateKeyFile`, `tlsAllowInvalidCertificates`, and `tlsAllowInvalidHostnames`. It also maps `serverSelectionTimeoutMS`, `connectTimeoutMS`, `socketTimeoutMS`, `maxPoolSize`, `minPoolSize`, `maxIdleTimeMS`, and the URL path database. Explicit `overrides` win, while `url` is preserved verbatim.
- `pool_key()` returns `None` when `oidc_callback` or `token_provider` is configured (callables are non-shareable); otherwise returns a hashable tuple starting with `"mongodb"`.
- `adapt_oidc_callback` wraps a `DatabaseTokenProvider` into a 1-arg callable returning `provider.resolve_sync()`, and accepts 0-arg or 1-arg user callables cleanly.
- If `token_provider` or `oidc_callback` is set and `auth_mechanism` is `None`, set `auth_mechanism = "MONGODB-OIDC"` in `build_mongodb_client_kwargs` [^root-spec].
- Zero inline `#` comments in all Python files; use Google-style docstrings.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/test_mongodb_config.py` (top-level functions with `@pytest.mark.parametrize`):

1. `test_mongodb_config_defaults_and_classvars` — verify `dialect == "mongodb"`, `dialect_tag == 14`, `url_schemes == ("mongodb", "mongodb+srv")`, and `server_selection_timeout_ms == 5000`.
2. `test_mongodb_config_from_url_query_params_and_overrides` — test Cosmos DB (`retryWrites=false`), ORDS (`authMechanism=PLAIN&authSource=$external&tls=true&retryWrites=false&loadBalanced=true`), `mongodb+srv://`, and keyword overrides.
3. `test_mongodb_config_documentdb_auto_injects_aws_rds_ca` — verify `.docdb.amazonaws.com`, `.docdb.amazonaws.com.cn`, and `.docdb-elastic.amazonaws.com` populate `tls_ca_pem` and `tls=True`; verify `use_aws_rds_ca=False` skips injection.
4. `test_mongodb_config_validation_errors` — parametrize bad scheme, zero timeout, `GSSAPI`, `tls_profile="strict"`, `tls_allow_invalid_hostnames=True`, dual CA options, and dual OIDC/token provider raising the expected error.
5. `test_mongodb_config_repr_redacts_secrets_and_pem` — assert embedded password, `password`, and `BEGIN CERTIFICATE` text do not appear in `repr(cfg)`.
6. `test_mongodb_config_pool_key_stability_and_callable_unshareable` — assert equal configs share `pool_key()`, distinct `retry_writes` or `database` differ, and `oidc_callback` yields `None`.
7. `test_adapt_oidc_callback_and_normalize_arrow_schema` — verify `DatabaseTokenProvider` stub, 1-arg callable, mapping schema, and sequence schema normalization.

## Verification

```bash
# Run MongoDB config and core unit tests
uv run --no-sync pytest src/py/tests/unit/db/test_mongodb_config.py -q --tb=short

# Lint and type-check touched files
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/config.py src/py/vertebra/db/adapters/mongodb/core.py src/py/tests/unit/db/test_mongodb_config.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/config.py src/py/vertebra/db/adapters/mongodb/core.py src/py/tests/unit/db/test_mongodb_config.py
```

## Acceptance Criteria

- [ ] `MongoDBConfig` uses `MONGODB_DIALECT_TAG = 14`, `url_schemes = ("mongodb", "mongodb+srv")`, and default `server_selection_timeout_ms = 5000`.
- [ ] DocumentDB hosts automatically load `aws_rds_root_ca_pem()` unless `use_aws_rds_ca=False` or an explicit CA is provided.
- [ ] `__repr__` masks passwords and PEM certificates.
- [ ] All tests in `test_mongodb_config.py`, `ruff check`, and `mypy` pass with zero inline `#` comments.

## Notes & Discoveries

Use `ensure_module("vertebra._mongodb", package="vertebra-core[mongodb]", extra="mongodb")` so `tools/scripts/check_extras.py` validates the `mongodb` extra cleanly once `t21` updates `pyproject.toml`.

[^redis-config]: `src/py/vertebra/db/adapters/redis/config.py` — Frozen config subclass template.
[^redis-core]: `src/py/vertebra/db/adapters/redis/core.py` — Core helpers template.
[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py::DatabaseTokenProvider` — Cloud token provider protocol.
[^mysql-config]: `src/py/vertebra/db/adapters/mysql/config.py` — Bundled AWS RDS root CA helper import.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-04 and REQ-23 contracts.
