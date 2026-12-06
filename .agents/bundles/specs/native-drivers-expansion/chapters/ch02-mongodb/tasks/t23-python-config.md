---
type: Task
id: "ch02-mongodb:t23"
chapter_id: ch02-mongodb
title: "Implement MongoDBConfig with URL parsing, DocumentDB defaults, and validation"
description: "Create src/py/vertebra/db/adapters/mongodb/config.py with MongoDBConfig, from_url, redacted repr, pool_key, DocumentDB CA and retry_writes defaults, and validation tests."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t22"
read_set:
  - "src/py/vertebra/db/adapters/redis/config.py:1-43"
  - "src/py/vertebra/db/adapters/mysql/config.py:12-20"
files:
  - src/py/vertebra/db/adapters/mongodb/config.py
tests:
  - src/py/tests/unit/db/test_mongodb_config.py
estimated_loc: 300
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
  - id: redis-config
    resource: src/py/vertebra/db/adapters/redis/config.py
    title: "Frozen BaseDatabaseConfig subclass precedent"
  - id: mysql-config
    resource: src/py/vertebra/db/adapters/mysql/config.py
    title: "aws_rds_root_ca_pem import and auto-injection precedent"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-04 and REQ-23 config, TLS, and DocumentDB contracts"
tags:
  - python
  - mongodb
  - config
  - tls
---

# t23 — Implement `MongoDBConfig` with URL parsing, DocumentDB defaults, and validation

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/config.py` with `src/py/tests/unit/db/test_mongodb_config.py` [^redis-config] [^mysql-config]. The module never imports `vertebra._mongodb`, so this task runs beside the Rust chain. `core.py` lives in `t24`; drivers in `t25`–`t28`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/config.py:1-43` — `ClassVar` declarations and redacted `__repr__`.
- `src/py/vertebra/db/adapters/mysql/config.py:12-20` — `from vertebra.db.dialer import aws_rds_root_ca_pem`.

## Symbol & Signature Contracts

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

Module helpers and methods:

- `is_documentdb_host(url: str) -> bool` — host ends in `.docdb.amazonaws.com` or `.docdb.amazonaws.com.cn`.
- `redact_mongodb_url(url: str) -> str`
- `MongoDBConfig.from_url(cls, url: str, **overrides: Any) -> Self`
- `MongoDBConfig.pool_key(self) -> tuple[Any, ...] | None`
- `MongoDBConfig.uses_tls` property
- `MongoDBConfig.__repr__(self) -> str`

## Edge Cases & Error Semantics

- `url` must start with `mongodb://` or `mongodb+srv://`, else `ImproperConfigurationError`.
- Non-positive timeouts raise `ImproperConfigurationError`.
- Both `tls_ca_file` and `tls_ca_pem`, or both `oidc_callback` and `token_provider`, raise `ImproperConfigurationError`.
- `tls_profile="strict"` and unknown profiles raise `ImproperConfigurationError`.
- `auth_mechanism="GSSAPI"` (any case) raises `NotSupportedError`, matching the Rust error table.
- `tls_allow_invalid_hostnames=True` raises `NotSupportedError`.
- DocumentDB CA: when `use_aws_rds_ca is True`, or `use_aws_rds_ca is None` and `is_documentdb_host(url)`, and no CA is set, set `tls_ca_pem = aws_rds_root_ca_pem()` and `tls = True` via `msgspec.structs.force_setattr` [^mysql-config].
- DocumentDB retries: when `is_documentdb_host(url)` and `retry_writes is None`, set `retry_writes = False`. A `retryWrites` URL value or an explicit field wins.
- Elastic clusters (`.docdb-elastic.amazonaws.com`) get no automatic CA or retry default; callers pass `tls_ca_file` when needed.
- `from_url` maps `authSource`, `authMechanism`, `retryWrites`, `retryReads`, `directConnection`, `loadBalanced`, `tls`, `ssl`, `tlsCAFile`, `tlsCertificateKeyFile`, `tlsAllowInvalidCertificates`, `tlsAllowInvalidHostnames`, `serverSelectionTimeoutMS`, `connectTimeoutMS`, `socketTimeoutMS`, `maxPoolSize`, `minPoolSize`, `maxIdleTimeMS`, `appName`, and the path database. Keyword overrides win; `url` stays verbatim.
- `pool_key()` returns `None` when `oidc_callback` or `token_provider` is set; otherwise a hashable tuple starting with `"mongodb"`.
- Google-style docstrings; no inline `#` comments.

## Public-Seam Test Blueprint

In `test_mongodb_config.py` (top-level functions, `@pytest.mark.parametrize`):

1. `test_mongodb_config_defaults_and_classvars` — dialect, tag `14`, schemes, `5000` ms timeout.
2. `test_mongodb_config_from_url_query_params_and_overrides` — Cosmos DB (`retryWrites=false`), ORDS (`authMechanism=PLAIN&authSource=$external&tls=true&retryWrites=false&loadBalanced=true`), `mongodb+srv://`, keyword overrides.
3. `test_mongodb_config_documentdb_injects_ca_and_disables_retry_writes` — `.docdb.amazonaws.com` and `.docdb.amazonaws.com.cn` set `tls_ca_pem`, `tls=True`, `retry_writes=False`; `use_aws_rds_ca=False` skips the CA; `retryWrites=true` in the URL keeps `True`.
4. `test_mongodb_config_documentdb_elastic_has_no_automatic_defaults` — `.docdb-elastic.amazonaws.com` leaves `tls_ca_pem` and `retry_writes` as `None`.
5. `test_mongodb_config_validation_errors` — bad scheme, zero timeout, `tls_profile="strict"`, dual CA, dual OIDC raise `ImproperConfigurationError`; `GSSAPI` and `tls_allow_invalid_hostnames=True` raise `NotSupportedError`.
6. `test_mongodb_config_repr_redacts_secrets_and_pem` — password and `BEGIN CERTIFICATE` absent from `repr`.
7. `test_mongodb_config_pool_key_stability_and_callable_unshareable` — equal configs share keys; `retry_writes` or `database` changes differ; `oidc_callback` yields `None`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mongodb_config.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/config.py src/py/tests/unit/db/test_mongodb_config.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/config.py src/py/tests/unit/db/test_mongodb_config.py
```

## Acceptance Criteria

- [ ] `MongoDBConfig` uses tag `14`, both schemes, and a `5000` ms timeout.
- [ ] DocumentDB hosts get the bundled CA and `retry_writes=False` unless set explicitly; Elastic hosts do not.
- [ ] `GSSAPI` raises `NotSupportedError`.
- [ ] Tests, `ruff check`, and `mypy` pass.

## Notes & Discoveries

None.

[^redis-config]: `src/py/vertebra/db/adapters/redis/config.py` — Frozen config subclass template.
[^mysql-config]: `src/py/vertebra/db/adapters/mysql/config.py` — Bundled AWS RDS root CA helper import.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-04 and REQ-23 contracts.
