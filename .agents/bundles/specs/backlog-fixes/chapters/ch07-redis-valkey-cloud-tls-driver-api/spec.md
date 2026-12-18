---
type: Spec
parent_flow: backlog-fixes
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Redis, Valkey, Cloud Credentials, TLS, and Driver API Backlog Fixes"
description: "Resolve 10 backlog issues (#450, #476, #477, #484-#487, #538-#540) across Google Cloud/AWS/Azure credentials, TlsProfile and gRPC ca_pem propagation, native cursor context managers, cross-crate error transience, and RESP pooling, Sentinel auth, and pub/sub tracking."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch04-postgres-and-oracle
  - ch05-duckdb-sqlite-bigquery-spanner-databricks
  - ch06-mssql-db2-sybase-mongodb-datafusion
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: ca739c62e
created_at: "2026-12-15T22:35:00Z"
tags:
  - redis
  - valkey
  - cloud-auth
  - tls
  - drivers
  - resp
sources:
  - id: gcp-source-rs
    resource: repo:src/rs/vertebra-core/src/gcp_auth/source.rs::parse_external_account_json
    title: "GCP external_account WIF source parser"
  - id: gcp-http-rs
    resource: repo:src/rs/vertebra-core/src/gcp_auth/http.rs::fetch_external_subject_token
    title: "GCP STS token exchange and AWS subject token fetcher"
  - id: cloud-aws-py
    resource: repo:src/py/vertebra/db/cloud/aws.py::_resolve_aws_credentials
    title: "Python AWS RDS and Aurora DSQL IAM credential resolver"
  - id: cloud-common-py
    resource: repo:src/py/vertebra/db/cloud/_common.py::_read_credential_response
    title: "Shared cloud credential HTTP, retry, and dialer helpers"
  - id: cloud-azure-py
    resource: repo:src/py/vertebra/db/cloud/azure.py::AzureEntraTokenProvider
    title: "Azure Entra ID token provider and dialers"
  - id: cloud-gcp-py
    resource: repo:src/py/vertebra/db/cloud/gcp.py::AsyncCloudSQLDialer
    title: "Zero-sidecar Cloud SQL and AlloyDB dialers"
  - id: core-tls-rs
    resource: repo:src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "Shared TLS profile protocol versions and key exchange groups"
  - id: core-outbound-rs
    resource: repo:src/rs/vertebra-core/src/outbound/client.rs::OutboundClientConfig
    title: "Outbound HTTP client configuration and rustls builder"
  - id: storage-config-rs
    resource: repo:src/rs/vertebra-storage/src/store/config.rs::build_http_client_options
    title: "Object storage HTTP client options and proxy rules"
  - id: bq-client-rs
    resource: repo:src/rs/vertebra-bigquery/src/client.rs::BigQueryClient
    title: "BigQuery REST and gRPC Storage Read/Write client"
  - id: spanner-client-rs
    resource: repo:src/rs/vertebra-spanner/src/client.rs::SpannerClient
    title: "Spanner gRPC data-plane and DatabaseAdmin client"
  - id: pg-tls-rs
    resource: repo:src/rs/vertebra-postgres/src/tls.rs::extract_tls_server_end_point
    title: "PostgreSQL SSLRequest upgrade and channel binding extraction"
  - id: pg-errors-rs
    resource: repo:src/rs/vertebra-postgres/src/errors.rs::postgres_error_to_py
    title: "PostgreSQL Rust-to-Python error and transience mapping"
  - id: mongo-config-rs
    resource: repo:src/rs/vertebra-mongodb/src/config.rs::MongoClientConfig.build_client_options
    title: "MongoDB ClientOptions builder and timeout configuration"
  - id: resp-client-rs
    resource: repo:src/rs/vertebra-resp/src/client.rs::RespEngine
    title: "RESP connection pool, Sentinel discovery, and L1 tracking engine"
  - id: resp-config-rs
    resource: repo:src/rs/vertebra-resp/src/config.rs::RespConfig.build_redis
    title: "RESP configuration builder, TLS verifier, and Redis options"
  - id: resp-pubsub-rs
    resource: repo:src/rs/vertebra-resp/src/pubsub.rs::RespListenerCore
    title: "RESP pub/sub listener engine and Sentinel auth"
  - id: resp-driver-py
    resource: repo:src/py/vertebra/db/driver/resp.py::BaseRESPConfig
    title: "Shared Python RESP configuration base for Redis and Valkey"
---

# Chapter 7: Redis, Valkey, Cloud Credentials, TLS, and Driver API

<!-- truth: start -->
- Addresses 10 backlog issues (`Closes #450`, `#476`, `#477`, `#484`, `#485`, `#487`, `#539`, `#540`; `Refs #486`, `#538`) across 29 worksheets (`ch07:t01`–`ch07:t29`) targeting one stacked PR after `ch04`, `ch05`, and `ch06`.
- Issues spanning multiple crates or subsystems (`#476`, `#477`, `#486`, `#487`, `#538`, `#539`) are split by engine or layer so every task edits at most 5 `files:` and stays within ~230 LOC.
- Shared files (`test_cloud_auth.py`, `tls.rs`, `vertebra-spanner/Cargo.toml`, `spanner/client.rs`, `bigquery/client.rs`, `_bigquery.pyi`, `_spanner.pyi`, `test_errors.py`, `resp/client.rs`, `resp/config.rs`, `resp.py`, `redis_client.rs`, `valkey_client.rs`, `test_driver.py`, `test_resp3.py`) are ordered via `depends_on` edges so ready tasks always edit separate files.
- Custom CA/TLS for Spanner and BigQuery is wired only where pinned crates expose a seam (`reqwest` REST paths with `TlsProfile` and `webpki-root-certs`); official gRPC builder gaps (`google-cloud-bigquery = "=0.19.0"` Storage Read/Write `ca_pem`/`tls_profile`, `google-cloud-spanner = "=0.34.8-preview"` / `tonic 0.14` `TlsProfile::Strict`) are recorded for `ch12-packaging-and-docs` (`gcp-bigquery-and-spanner-drivers.md` and `rust-driver-crate-limitations.md`), leaving `#486` and `#538` as `Refs` rather than `Closes`.
- Rust edits rebuild touched PyO3 extensions (`make dev-ext EXT=<name>` or `make dev`) before running `pytest` or `stubtest`.
- Shared OKF limitation chapters (`.agents/bundles/knowledge/domains/data/{database-driver-limitations,rust-driver-crate-limitations,redis-limitations,valkey-limitations,gcp-bigquery-and-spanner-drivers}.md`) are updated in `ch12-packaging-and-docs` (`#529`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

- **Google Cloud Workload Identity Federation (`#450`)**: `parse_external_account_json` currently accepts only `file`, `url`, and `aws1*` `environment_id` sources, rejecting X.509 certificate sources and non-`aws1` AWS federation environments[^gcp-source-rs][^gcp-http-rs].
- **AWS & Cloud Credentials (`#484`, `#485`)**: `_resolve_aws_credentials` skips `role_arn` + `source_profile` profiles and lacks AWS SSO cached token resolution and opt-in `credential_process` execution[^cloud-aws-py]. Across cloud dialers, `AsyncCloudSQLDialer.connect` and `AsyncAlloyDBDialer.connect` omit the `timeout` parameter present on their sync counterparts, `_read_credential_response` lacks transient HTTP/network retries, and `AzureEntraTokenProvider` does not cap refresh margin against short token TTLs[^cloud-common-py][^cloud-azure-py][^cloud-gcp-py].
- **TLS & Channel Binding (`#486`, `#538`)**: `TlsProfile::Strict` omits `SECP384R1MLKEM1024` and `vertebra-resp` carries a stale `ring` doc comment[^core-tls-rs]. Spanner `DatabaseAdmin` and BigQuery Storage Read/Write gRPC clients ignore `ca_pem`[^spanner-client-rs][^bq-client-rs]. PostgreSQL `extract_tls_server_end_point` masks `UnsupportedAuth` into `Ok(None)` even under `channel_binding="require"`[^pg-tls-rs]. `OutboundClientConfig`, `vertebra-storage`, BigQuery, and Spanner do not yet accept and apply `tls_profile`[^core-outbound-rs][^storage-config-rs].
- **Cross-Crate Error Transience & Defaults (`#539`)**: `PostgresError::Config` maps to `PyValueError` instead of `ImproperConfigurationError`, `PostgresError::Protocol` hardcodes `is_transient=true` in Python despite `false` in Rust, `parse_postgres_broker_dsn` defaults `sslmode` to `"prefer"`, MongoDB drops `socket_timeout_ms`, and `QueryCancelled` sets `is_transient=true` in MongoDB and Sybase vs `false` elsewhere[^pg-errors-rs][^mongo-config-rs].
- **Native Cursor Context Managers (`#487`)**: `SyncSQLiteCursor`/`AsyncSQLiteCursor`, `SyncDuckDBCursor`/`AsyncDuckDBCursor`, `SyncPostgresCursor`/`AsyncPostgresCursor`, and the async cursors for MySQL, MSSQL, BigQuery, Spanner, and Oracle omit `__enter__`/`__exit__` or `__aenter__`/`__aexit__`.
- **RESP Pooling, Sentinel, Pub/Sub & Tracking (`#540`, `#476`, `#477`)**: `RespEngine` caps idle pool retention on return rather than active checkouts, `RespConfig::build_redis` hardcodes timeouts and drops TLS/Sentinel options, and `RespError` omits `sqlstate`/`vendor_code`[^resp-client-rs][^resp-config-rs]. Python `BaseRESPConfig` and `_redis` do not expose or forward `sentinel_username` and `sentinel_password`[^resp-driver-py]. Pub/sub always opens a dedicated connection even under RESP3, and client tracking lacks RESP2 `CLIENT TRACKING ON REDIRECT`[^resp-pubsub-rs].

### 1.2 Live-Service Caveats

Google Cloud Workload Identity STS/certificate exchange, AWS STS `AssumeRole` / SSO, Azure Entra IMDS, and remote Spanner Omni / BigQuery / Redis Sentinel endpoints are tested offline via loopback HTTP/TLS harnesses, fake subprocesses, and scripted wire servers. Any remaining live-service verification limits are logged in `ch12-packaging-and-docs`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`R7.1`–`R7.10`)

- **`R7.1` (`#450`)**: Extend `ExternalAccountCredentialSourceFile`, `ExternalSubjectTokenSource`, and `fetch_external_subject_token` to support X.509 `certificate` mTLS subject-token sources and non-`aws1` AWS environment identifiers (`aws2`, etc.)[^gcp-source-rs][^gcp-http-rs].
- **`R7.2` (`#484`)**: Support `source_profile` + `role_arn` STS `AssumeRole` chains, AWS SSO cached token exchange, and opt-in `credential_process` execution with bounded timeout and strict JSON validation in `aws.py`[^cloud-aws-py].
- **`R7.3` (`#485`)**: Add transient HTTP/network retry backoff to `_read_credential_response`, align short-TTL refresh clamping in `AzureEntraTokenProvider`, and align `timeout: float = 10.0` on `AsyncCloudSQLDialer.connect` and `AsyncAlloyDBDialer.connect`[^cloud-common-py][^cloud-azure-py][^cloud-gcp-py].
- **`R7.4` (`Refs #538`)**: Add `SECP384R1MLKEM1024` to `TlsProfile::Strict` (updating `vertebra-core`, `vertebra-resp`, and `vertebra-sybase` strict-group assertions) and update `vertebra-resp` provider comment[^core-tls-rs]; propagate `ca_pem` into Spanner `DatabaseAdmin` DDL REST requests via `reqwest`[^spanner-client-rs] and record the pinned `google-cloud-bigquery = "=0.19.0"` Storage gRPC `ca_pem` gap for `ch12`[^bq-client-rs]; reject `UnsupportedAuth` immediately in Postgres `tls::connect` when `channel_binding == Require`[^pg-tls-rs].
- **`R7.5` (`Refs #486`)**: Wire `tls_profile` (`"compatible"` | `"strict"`) through `OutboundClientConfig`/`HttpClient`, `vertebra-storage`, BigQuery REST v2, and Spanner `DatabaseAdmin` REST configs and Rust clients using `TlsProfile` and `webpki-root-certs`[^core-outbound-rs][^storage-config-rs], recording pinned BigQuery/Spanner gRPC builder `TlsProfile::Strict` gaps for `ch12`.
- **`R7.6` (`#539`)**: Map `PostgresError::Config` to `ImproperConfigurationError`, pass `err.is_transient()` for `PostgresError::Protocol`, default `parse_postgres_broker_dsn` `sslmode` to `"verify-full"`, forward `socket_timeout_ms` to MongoDB `ClientOptions`, and unify `QueryCancelled` `is_transient = false` across MongoDB and Sybase[^pg-errors-rs][^mongo-config-rs].
- **`R7.7` (`#487`)**: Implement `__enter__`/`__exit__` and `__aenter__`/`__aexit__` (and matching `.pyi` annotations) on all missing native sync and async cursor classes (`sqlite`, `duckdb`, `postgres`, `mysql`, `mssql`, `bigquery`, `spanner`, `oracle`) so exit closes the cursor reliably even on exception.
- **`R7.8` (`#540`)**: Bound active checkouts in `RespEngine` with `tokio::sync::Semaphore` sized to `pool_max_size`, forward TLS/mTLS/timeout/Sentinel fields in `RespConfig::build_redis`, verify handshake signatures properly, and expose `sqlstate`/`vendor_code` on `RespError`[^resp-client-rs][^resp-config-rs].
- **`R7.9` (`#476`)**: Expose `sentinel_username` and `sentinel_password` on `BaseRESPConfig` and forward both through `build_redis_client_kwargs`, `_build_valkey_client_config`, and `vertebra._redis` into `RespConfig`[^resp-driver-py].
- **`R7.10` (`#477`)**: Add RESP2 `CLIENT TRACKING ON REDIRECT <client_id>` support and multiplexed RESP3 shared-socket pub/sub push handling across `vertebra-resp` and Python RESP configs[^resp-pubsub-rs][^resp-client-rs].

### Non-Goals

- Do not edit OKF limitation chapters, `CHANGELOG.md`, or `AGENTS.md` in `ch07`; those belong to `ch12-packaging-and-docs` (`#529`).
- Do not change SQLSpec or framework-level store adapters (`ch08`–`ch10`).
- Do not remove `tls_insecure` from `RespConfig`; keep it explicit, opt-in, and documented for loopback/test setups.

### Failure Modes

- **TLS profile rejection**: Combining `tls_profile="strict"` with `http://`, `allow_http=True`, or non-TLS endpoints must fail at config construction with `ImproperConfigurationError` / `InvalidArgument` / `ValueError`, never silently downgrading to TLS 1.2.
- **Unbounded active pool checkouts**: Returning a pooled connection permit on `RespConnection` drop (via an owned permit guard) prevents permit leaks when an async task cancels mid-command.
- **Subprocess and federation abuse**: `credential_process` must stay opt-in (`allow_credential_process=False` by default or explicit profile enablement with no shell interpolation) and reject non-HTTPS STS/SSO endpoints unless loopback.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Depth, Locality, Adapters) |
| --- | --- | --- | --- |
| Cloud TLS profile wiring (`Refs #486`, `Refs #538`) | Build `rustls::ClientConfig` from shared `TlsProfile`[^core-tls-rs] + `webpki-root-certs` and attach via `reqwest::ClientBuilder::tls_backend_preconfigured` and `object_store::ClientOptions` where pinned crates expose a seam; document official gRPC builder gaps for `ch12` | (B) Duplicate raw `rustls` group lists per crate; (C) Hand-write custom gRPC transport clients around pinned `google-cloud-*` crates | **Depth:** high (one `TlsProfile` truth source); **Locality:** localized to 4 `reqwest`/storage builders plus `tls.rs`; **Adapters:** `0` hand-written gRPC transports or shims, whereas (B) risks drift and (C) adds fragile transport maintenance. |
| Native cursor context managers (`#487`) | Implement `__enter__`/`__exit__` and `__aenter__`/`__aexit__` directly on each PyO3 cursor class and `.pyi` stub | (B) Wrap every native cursor in a Python proxy class; (C) Add a generic Python `contextlib` helper | **Depth:** high (zero Python wrapper allocation on hot cursor paths); **Locality:** contained to each crate's `cursor.rs` and `.pyi`; **Adapters:** `0` runtime proxy wrappers, preserving `isinstance` checks against native cursor types. |
| RESP pooling & Sentinel auth (`#476`, `#540`) | Store `sentinel_username`/`sentinel_password` once on `BaseRESPConfig`[^resp-driver-py] and enforce active checkouts in `RespEngine` via owned `Semaphore` permits[^resp-client-rs] | (B) Add Sentinel auth separately on `RedisConfig` and `ValkeyConfig`; (C) Track active connections with an ad-hoc `AtomicUsize` spin loop | **Depth:** high (`1` config base and `1` permit guard covering standalone, Sentinel, and Cluster); **Locality:** isolated to `resp.py`, `py_client.rs`, and `vertebra-resp`; **Adapters:** `0` duplicated config logic or lock-busy polling loops. |

## 3. Documentation & OKF Knowledge Plan

- No shared documentation files are edited in `ch07`.
- Completion handoff notes for `ch12-packaging-and-docs` (`#529`) will record resolved limitations in `database-driver-limitations.md`, `rust-driver-crate-limitations.md`, `redis-limitations.md`, `valkey-limitations.md`, and `gcp-bigquery-and-spanner-drivers.md` (alongside offline-mock test bounds for cloud federation, AWS SSO/`credential_process`, and custom gRPC endpoints).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task IDs | Verification Target |
| --- | --- | --- | --- |
| `R7.1` Google Cloud cert & non-`aws1` WIF | `#450` | `ch07:t01` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it gcp_auth` |
| `R7.2` AWS `source_profile`, SSO, `credential_process` | `#484` | `ch07:t02` | `uv run --no-sync pytest src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/dialer/test_aws.py -q --tb=short` |
| `R7.3` Cloud refresh/retry/timeout parity | `#485` | `ch07:t03` | `uv run --no-sync pytest src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/dialer/ -q --tb=short` |
| `R7.4` `SECP384R1MLKEM1024`, `ca_pem`, channel binding | `Refs #538` | `ch07:t04`–`ch07:t06` | `cargo test` on `vertebra-core`, `vertebra-resp`, `vertebra-sybase`, `vertebra-spanner`, `vertebra-postgres` |
| `R7.5` `tls_profile` across HTTP, storage, BQ, Spanner | `Refs #486` | `ch07:t07`–`ch07:t12` | `make dev`, `cargo test`, `test_http_client.py`, `test_multicloud_storage.py`, BQ/Spanner `test_config.py` |
| `R7.6` Error transience, `sslmode`, `socket_timeout_ms` | `#539` | `ch07:t13`–`ch07:t14` | `cargo test` on `vertebra-postgres`, `vertebra-mongodb`, `vertebra-sybase`; `test_errors.py`, `mongodb/test_config.py` |
| `R7.7` Native cursor context managers | `#487` | `ch07:t15`–`ch07:t22` | `make dev` + `test_cursor.py` across `sqlite`, `duckdb`, `postgres`, `mysql`, `mssql`, `bigquery`, `spanner`, `oracle` |
| `R7.8` RESP active pool limit & option forwarding | `#540` | `ch07:t23` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-redis -p vertebra-valkey` |
| `R7.9` Python Sentinel credentials | `#476` | `ch07:t24`–`ch07:t25` | `make dev-ext EXT=redis` + `pytest src/py/tests/unit/db/adapters/redis_valkey/test_driver.py -q --tb=short` |
| `R7.10` Shared RESP3 pub/sub & RESP2 tracking | `#477` | `ch07:t26`–`ch07:t29` | `make redis-test && make valkey-test` |

## 5. Implementation Plan

### Tasks

- [x] [376eb7e] `ch07:t01` — Add Google Cloud federation certificate source and non-`aws1` environments (`#450`)
- [x] [376eb7e] `ch07:t02` — Implement AWS `source_profile` chains, SSO cache, and `credential_process` (`#484`)
- [x] [376eb7e] `ch07:t03` — Align cloud token refresh, metadata retries, and dialer timeouts (`#485`)
- [x] [376eb7e] `ch07:t04` — Expose `SECP384R1MLKEM1024` in `TlsProfile` and update resp TLS comment (`Refs #538`)
- [x] [376eb7e] `ch07:t05` — Propagate `ca_pem` to Spanner `DatabaseAdmin` REST client (`Refs #538`)
- [x] [376eb7e] `ch07:t06` — Fail fast on Postgres `channel_binding=require` with unsupported cert OID (`Refs #538`)
- [x] [376eb7e] `ch07:t07` — Wire `tls_profile` into `OutboundClient` and Python `HttpClient` (`Refs #486`)
- [x] [376eb7e] `ch07:t08` — Wire `tls_profile` into `vertebra-storage` configs and HTTP connector (`Refs #486`)
- [x] [376eb7e] `ch07:t09` — Wire `tls_profile` into BigQuery Rust REST client and `_bigquery.pyi` (`Refs #486`)
- [x] [376eb7e] `ch07:t10` — Wire `tls_profile` into Python `BigQueryConfig` and `BigQueryCore` (`Refs #486`)
- [x] [376eb7e] `ch07:t11` — Wire `tls_profile` into Spanner Rust `DatabaseAdmin` REST client and `_spanner.pyi` (`Refs #486`)
- [x] [376eb7e] `ch07:t12` — Wire `tls_profile` into Python `SpannerConfig` and `SpannerCore` (`Refs #486`)
- [x] [376eb7e] `ch07:t13` — Align Postgres `Protocol` transience, `Config` error type, and broker `sslmode` (`#539`)
- [x] [376eb7e] `ch07:t14` — Align `QueryCancelled` transience and forward MongoDB `socket_timeout_ms` (`#539`)
- [x] [376eb7e] `ch07:t15` — Add sync and async context managers to native SQLite cursors (`#487`)
- [x] [376eb7e] `ch07:t16` — Add sync and async context managers to native DuckDB cursors (`#487`)
- [x] [376eb7e] `ch07:t17` — Add sync and async context managers to native Postgres cursors (`#487`)
- [x] [376eb7e] `ch07:t18` — Add async context manager to `AsyncMySQLCursor` (`#487`)
- [x] [376eb7e] `ch07:t19` — Add async context manager to `AsyncMSSQLCursor` (`#487`)
- [x] [376eb7e] `ch07:t20` — Add async context manager to `AsyncBigQueryCursor` (`#487`)
- [x] [376eb7e] `ch07:t21` — Add async context manager to `AsyncSpannerCursor` (`#487`)
- [x] [376eb7e] `ch07:t22` — Add async context manager to `AsyncOracleCursor` (`#487`)
- [x] [376eb7e] `ch07:t23` — Enforce active checkout pool limit and forward Redis options in `RespConfig` (`#540`)
- [x] [376eb7e] `ch07:t24` — Expose `sentinel_username` and `sentinel_password` in `BaseRESPConfig` and `_redis` (`#476`)
- [x] [376eb7e] `ch07:t25` — Forward `sentinel_username` and `sentinel_password` from Redis and Valkey configs (`#476`)
- [x] [376eb7e] `ch07:t26` — Add RESP2 `CLIENT TRACKING REDIRECT` support in `vertebra-resp` (`#477`)
- [x] [376eb7e] `ch07:t27` — Add multiplexed RESP3 shared pub/sub socket in `vertebra-resp` (`#477`)
- [x] [376eb7e] `ch07:t28` — Forward `shared_pubsub_socket` across `BaseRESPConfig` and Redis PyO3/adapter (`#477`)
- [x] [376eb7e] `ch07:t29` — Forward `shared_pubsub_socket` across Valkey PyO3/adapter (`#477`)

### Fast Chapter Check

Run scoped Rust tests/Clippy (`vertebra-core`, `vertebra-storage`, `vertebra-bigquery`, `vertebra-spanner`, `vertebra-postgres`, `vertebra-mongodb`, `vertebra-sybase`, `vertebra-resp`, `vertebra-redis`, `vertebra-valkey`), rebuild touched PyO3 extensions (`make dev`), run Ruff, Mypy, and targeted `stubtest`, and run the chapter's Python unit tests (`test_cloud_auth.py`, `dialer/`, `storage/`, `test_http_client.py`, `test_errors.py`, `redis_valkey/`, and touched `test_cursor.py` / `test_config.py` files).

## 6. Current State & Remaining Plan Snapshot

Chapter 7 specification and all 29 task worksheets (`ch07:t01`–`ch07:t29`) are planned (`status: draft`, `state: planned`, `planning_status: complete`, `plan_revision: 1`, `plan_commit: "468b320"`). Execution begins after `ch04`, `ch05`, and `ch06` close.
