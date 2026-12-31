---
type: Concept
title: Rust Driver Crate Limitations
description: Verified wire-protocol, pooling, TLS, codec, Arrow, and error-mapping limits across Rust database driver crates and pinned rustls 0.23.49 behavior.
status: stable
tags:
  - rust
  - database
  - drivers
  - tls
  - pooling
  - arrow
  - limitations
generated:
  by: agent:executor
  at: "2026-12-15T14:50:00Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-23T17:12:00Z"
    commit: "8bfee76b0"
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:executor
    at: "2026-12-19T18:45:00Z"
    commit: "48cc1425"
  - by: agent:executor
    at: "2026-12-17T01:45:00Z"
    commit: "5adf4c459"
  - by: agent:executor
    at: "2026-12-15T14:50:00Z"
    commit: "0e7787446"
sources:
  - id: cargo-toml
    resource: repo:src/rs/Cargo.toml
    title: Workspace rustls aws_lc_rs feature and pinned dependency manifests
  - id: cargo-lock
    resource: repo:src/rs/Cargo.lock
    title: Pinned rustls 0.23.49, aws-lc-rs 1.20.0, mongodb 3.11.0, and justybase-db2 versions
  - id: core-tls
    resource: repo:src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: TlsProfile protocol versions and Strict key exchange group selection
  - id: spanner-client
    resource: repo:src/rs/vertebra-spanner/src/client.rs::validate_spanner_config
    title: Spanner channel pool, admin endpoint derivation, DDL polling, and ca_pem scoping
  - id: spanner-rw-tx
    resource: repo:src/rs/vertebra-spanner/src/rw_tx.rs::SpannerReadWriteTx
    title: Spanner read-write transaction channel, precommit retries, and PartialResultDecoder
  - id: spanner-cursor
    resource: repo:src/rs/vertebra-spanner/src/cursor.rs::classify_statement_uncached
    title: Spanner statement classification and DML-only executemany check
  - id: spanner-arrow
    resource: repo:src/rs/vertebra-spanner/src/arrow_ipc.rs::SpannerColumnEncoder
    title: Spanner Arrow batch cell limit and unsupported Arrow types
  - id: spanner-codec
    resource: repo:src/rs/vertebra-spanner/src/codec.rs::SpannerTypeCode
    title: Spanner type decoding, Spangres placeholder rewriting, and value widening
  - id: spanner-errors
    resource: repo:src/rs/vertebra-spanner/src/errors.rs::SpannerError
    title: Spanner gRPC code and transient error classification
  - id: bq-client
    resource: repo:src/rs/vertebra-bigquery/src/client.rs::collect_query_response_pages
    title: BigQuery REST pool, gRPC caching, polling loop, ca_pem scope, and append retry limits
  - id: bq-cursor
    resource: repo:src/rs/vertebra-bigquery/src/cursor.rs::run_executemany_jobs
    title: BigQuery sequential executemany job execution
  - id: bq-arrow
    resource: repo:src/rs/vertebra-bigquery/src/arrow_ipc.rs::ArrowAppendPlan
    title: BigQuery 9 MiB append chunking, dictionary check, and zero-row batch skipping
  - id: bq-codec
    resource: repo:src/rs/vertebra-bigquery/src/codec.rs::requires_jobs_insert_sql
    title: BigQuery strict cell decoding, script promotion, compression validation, and nested parameter handling
  - id: bq-errors
    resource: repo:src/rs/vertebra-bigquery/src/errors.rs::BigQueryError
    title: BigQuery canonical status, row error, and transient mapping
  - id: dbx-client
    resource: repo:src/rs/vertebra-databricks/src/client.rs::WorkspaceTls
    title: Databricks dual REST and Thrift transport selection, workspace mTLS, and TLS profile enforcement
  - id: dbx-rest-client
    resource: repo:src/rs/vertebra-databricks/src/rest_client.rs
    title: Databricks REST redirect policy, backoff, compression, and inline fallback
  - id: dbx-rest-models
    resource: repo:src/rs/vertebra-databricks/src/rest_models.rs::MAX_INLINE_BYTES
    title: Databricks REST inline payload cap, wait_timeout bounds, and row decoding
  - id: dbx-rest-results
    resource: repo:src/rs/vertebra-databricks/src/rest_results.rs::get_chunk
    title: Databricks REST expired presigned URL refresh path
  - id: dbx-download
    resource: repo:src/rs/vertebra-databricks/src/download.rs::PresignedDownloader
    title: Databricks presigned download prefetch, redirect cap, and header stripping
  - id: dbx-thrift-client
    resource: repo:src/rs/vertebra-databricks/src/thrift_client.rs::ThriftHttpClient
    title: Databricks Thrift polling, fetch size, and cancel timeout
  - id: dbx-thrift-fetch
    resource: repo:src/rs/vertebra-databricks/src/thrift_fetch.rs
    title: Databricks Thrift Cloud Fetch presigned link refresh and download handling
  - id: dbx-thrift-proto
    resource: repo:src/rs/vertebra-databricks/src/thrift_proto.rs::MAX_THRIFT_FRAME_BYTES
    title: Databricks TBinaryProtocol depth, frame cap, and checked i32 length bounds
  - id: dbx-token
    resource: repo:src/rs/vertebra-databricks/src/token.rs::DEFAULT_CALLBACK_CACHE_TTL
    title: Databricks token callback cache TTL and expiry margin
  - id: dbx-arrow
    resource: repo:src/rs/vertebra-databricks/src/arrow_ipc.rs::arrow_schema_from_columns
    title: Databricks Arrow SHM limits, LZ4_FRAME compression, and schema mapping
  - id: dbx-arrow-rows
    resource: repo:src/rs/vertebra-databricks/src/arrow_rows.rs::arrow_cell_to_value
    title: Databricks Arrow cell conversion limits and UInt64 stringification
  - id: dbx-codec
    resource: repo:src/rs/vertebra-databricks/src/codec.rs::rewrite_positional_params_for_rest
    title: Databricks positional and named parameter rewriting checks
  - id: dbx-errors
    resource: repo:src/rs/vertebra-databricks/src/errors.rs::DatabricksError
    title: Databricks secret redaction, SQLSTATE precedence, and Thrift fallback mapping
  - id: resp-lib
    resource: repo:src/rs/vertebra-resp/src/lib.rs::ensure_rustls_provider
    title: Shared RESP aws-lc-rs provider installer and Cluster redirect parser
  - id: resp-config
    resource: repo:src/rs/vertebra-resp/src/config.rs::InsecureServerCertVerifier
    title: Shared RESP TLS profile validation, RedisBuildOptions, and URL checks
  - id: resp-transport
    resource: repo:src/rs/vertebra-resp/src/transport.rs::effective_read_timeout
    title: RESP blocking command read timeout handling
  - id: resp-codec
    resource: repo:src/rs/vertebra-resp/src/codec.rs::MAX_RESP_DEPTH
    title: RESP nesting depth cap
  - id: resp-client
    resource: repo:src/rs/vertebra-resp/src/client/engine.rs::checkout_connection
    title: RESP semaphore-bounded pool_max_size checkout and cluster redirection retry loop
  - id: resp-cluster
    resource: repo:src/rs/vertebra-resp/src/cluster.rs::CLUSTER_SLOTS_COUNT
    title: RESP 16,384 cluster hash slots
  - id: resp-pubsub
    resource: repo:src/rs/vertebra-resp/src/pubsub.rs::MAX_PUBSUB_MESSAGES
    title: RESP pub/sub queue caps and subscribe confirmation timeout
  - id: resp-tracking
    resource: repo:src/rs/vertebra-resp/src/tracking.rs::MAX_INVALIDATION_EVENTS
    title: RESP client-side tracking invalidation buffer cap
  - id: resp-error
    resource: repo:src/rs/vertebra-resp/src/error.rs::RespError
    title: RESP error classification and optional sqlstate/vendor_code metadata
  - id: redis-py-client
    resource: repo:src/rs/vertebra-resp/src/py_commands.rs::validate_set_options
    title: Shared RESP SET option mutual-exclusion check
  - id: valkey-config
    resource: repo:src/rs/vertebra-valkey/src/config.rs::ValkeyClientConfig
    title: Valkey client defaults and mTLS configuration surface
  - id: valkey-pubsub
    resource: repo:src/rs/vertebra-resp/src/pubsub.rs::drain_messages
    title: Shared RESP pub/sub drain_messages default batch size
  - id: db2-config
    resource: repo:src/rs/vertebra-db2/src/config.rs::parse_tls_profile
    title: Db2 defaults, port 50000 TLS rejection, strict profile rejection, and GSSAPI pool cap
  - id: db2-transport
    resource: repo:src/rs/vertebra-db2/src/transport.rs::Db2CancelHandle
    title: Db2 cancel handle and rustls provider installation
  - id: db2-secrets
    resource: repo:src/rs/vertebra-db2/src/secrets.rs::TempSecretFile
    title: Db2 zeroized temporary secret files and empty token rejection
  - id: db2-pool
    resource: repo:src/rs/vertebra-db2/src/pool.rs::Db2PoolCore
    title: Db2 pool sizing and acquire timeout
  - id: db2-broker
    resource: repo:src/rs/vertebra-db2/src/broker.rs::Db2BrokerBackend
    title: Db2 broker cancel registry and LOB/scalar RPC mapping
  - id: db2-streaming
    resource: repo:src/rs/vertebra-db2/src/streaming.rs::open_arrow_batch_stream
    title: Db2 bounded Arrow and LOB channels and early-drop poisoning
  - id: db2-arrow
    resource: repo:src/rs/vertebra-db2/src/arrow_export.rs::sql_type_to_arrow
    title: Db2 Arrow SHM defaults, Decimal128 mapping, Utf8 widening, and rejected LOB export
  - id: db2-codecs
    resource: repo:src/rs/vertebra-db2/src/codecs.rs::cell_from_upstream
    title: Db2 ProgressiveLobReference rejection and timestamp truncation
  - id: db2-conn
    resource: repo:src/rs/vertebra-db2/src/connection.rs::validate_identifier
    title: Db2 ASCII identifier validation
  - id: db2-runner
    resource: repo:src/rs/vertebra-db2/src/runner.rs::Db2StatementRunner
    title: Db2 statement runner and progressive LOB materialization
  - id: db2-errors
    resource: repo:src/rs/vertebra-db2/src/errors.rs::classify_sqlstate
    title: Db2 SQLCODE, SQLSTATE, and pool error mapping
  - id: sybase-config
    resource: repo:src/rs/vertebra-sybase/src/config.rs::SybasePasswordEncryption
    title: Sybase defaults and password encryption modes
  - id: sybase-tls
    resource: repo:src/rs/vertebra-sybase/src/tls.rs::EncryptOnlyVerifier
    title: Sybase TLS verifiers and mTLS requirements
  - id: sybase-broker
    resource: repo:src/rs/vertebra-sybase/src/broker.rs::SybaseBrokerBackend
    title: Sybase bounded SybaseBrokerPool and broker RPC backend
  - id: sybase-session
    resource: repo:src/rs/vertebra-sybase/src/session.rs::RetryPlain
    title: Sybase bootstrap SQL, opt-in allow_plaintext_login Auto retry, and database name validation
  - id: sybase-exec
    resource: repo:src/rs/vertebra-sybase/src/exec.rs::send_attention_and_drain
    title: Sybase attention cancel flow for timeouts and explicit cancels
  - id: sybase-stmt-cache
    resource: repo:src/rs/vertebra-sybase/src/stmt_cache.rs
    title: Sybase dynamic statement cache naming and disable switch
  - id: sybase-packet
    resource: repo:src/rs/vertebra-sybase/src/tds/packet.rs::DEFAULT_MAX_MESSAGE_BYTES
    title: Sybase TDS packet clamping and message size cap
  - id: sybase-login
    resource: repo:src/rs/vertebra-sybase/src/tds/login.rs::TDS_LOGIN_RECORD_LEN
    title: Sybase fixed TDS 5.0 login record field lengths
  - id: sybase-auth
    resource: repo:src/rs/vertebra-sybase/src/tds/auth.rs
    title: Sybase ENCRYPT3/ENCRYPT4 RSA-OAEP-SHA1 authentication limits
  - id: sybase-arrow
    resource: repo:src/rs/vertebra-sybase/src/arrow_export.rs::rescale_decimal
    title: Sybase Arrow SHM defaults and checked exact decimal rescale
  - id: sybase-numeric
    resource: repo:src/rs/vertebra-sybase/src/codecs/numeric.rs::MAX_SYBASE_NUMERIC_PRECISION
    title: Sybase numeric precision cap
  - id: sybase-temporal
    resource: repo:src/rs/vertebra-sybase/src/codecs/temporal.rs
    title: Sybase BIGDATETIME bounds
  - id: sybase-errors
    resource: repo:src/rs/vertebra-sybase/src/errors.rs::is_fatal_severity
    title: Sybase severity, msgno, and transient QueryCancelled mapping
  - id: mongo-config
    resource: repo:src/rs/vertebra-mongodb/src/config.rs::build_client_options
    title: MongoDB config validation, GSSAPI feature gating, DocumentDB defaults, and TLS limits
  - id: mongo-tls-ca
    resource: repo:src/rs/vertebra-mongodb/src/tls_ca.rs::TempCaFile
    title: MongoDB zeroized temporary CA PEM file
  - id: mongo-engine
    resource: repo:src/rs/vertebra-mongodb/src/engine.rs::MongoEngine
    title: MongoDB socket_timeout_ms enforcement and immediate shutdown behavior
  - id: mongo-cursor
    resource: repo:src/rs/vertebra-mongodb/src/cursor.rs::DEFAULT_CURSOR_BATCH_DOCS
    title: MongoDB cursor batching and Arrow schema inference buffering
  - id: mongo-oidc
    resource: repo:src/rs/vertebra-mongodb/src/oidc.rs
    title: MongoDB machine-only OIDC callback execution
  - id: mongo-arrow
    resource: repo:src/rs/vertebra-mongodb/src/arrow_export.rs::DEFAULT_ARROW_BATCH_ROWS
    title: MongoDB Arrow SHM defaults and exact Int64-to-Float64 range check
  - id: mongo-arrow-schema
    resource: repo:src/rs/vertebra-mongodb/src/arrow_schema.rs
    title: MongoDB eight-type Arrow export surface and dotted field traversal
  - id: mongo-bson-decode
    resource: repo:src/rs/vertebra-mongodb/src/bson_decode.rs
    title: MongoDB DbPointer rejection and UUID representation limits
  - id: mongo-bson-encode
    resource: repo:src/rs/vertebra-mongodb/src/bson_encode.rs::MAX_BSON_NESTING_DEPTH
    title: MongoDB 16 MiB size cap, 128 depth cap, and Python type coercion limits
  - id: mongo-py-args
    resource: repo:src/rs/vertebra-mongodb/src/py_client_args.rs
    title: MongoDB runtime AWS RDS CA PEM lookup
  - id: mongo-py-async
    resource: repo:src/rs/vertebra-mongodb/src/py_async_client.rs::AsyncMongoDBClient
    title: MongoDB async client exposed method surface
  - id: mongo-py-sync
    resource: repo:src/rs/vertebra-mongodb/src/py_sync_client.rs::SyncMongoDBClient
    title: MongoDB sync client exposed method surface
  - id: mongo-error
    resource: repo:src/rs/vertebra-mongodb/src/error.rs
    title: MongoDB URI redaction, code mapping, aggregated bulk write errors, and sqlstate=None
  - id: pg-lib
    resource: repo:src/rs/vertebra-postgres/src/lib.rs::parse_postgres_broker_dsn
    title: PostgreSQL broker DSN verify-full sslmode default and savepoint identifier check
  - id: pg-config
    resource: repo:src/rs/vertebra-postgres/src/config.rs::RawPostgresOptions
    title: PostgreSQL option defaults, strict TLS rejection, and unix socket constraints
  - id: pg-tls
    resource: repo:src/rs/vertebra-postgres/src/tls.rs
    title: PostgreSQL TLS profile forwarding, ca_pem gating, and strict channel binding enforcement
  - id: pg-protocol
    resource: repo:src/rs/vertebra-postgres/src/protocol.rs::MAX_BACKEND_FRAME_LENGTH
    title: PostgreSQL 16 MiB backend frame limit
  - id: pg-auth
    resource: repo:src/rs/vertebra-postgres/src/auth.rs::MAX_SCRAM_ITERATIONS
    title: PostgreSQL SCRAM iteration cap and rejected legacy auth mechanisms
  - id: pg-binding
    resource: repo:src/rs/vertebra-postgres/src/binding.rs::UnsupportedAuth
    title: PostgreSQL tls_server_end_point Ed25519/Ed448 rejection
  - id: pg-cancel
    resource: repo:src/rs/vertebra-postgres/src/cancel.rs::MAX_VARIABLE_CANCEL_SECRET_BYTES
    title: PostgreSQL variable cancel secret size limit
  - id: pg-pool
    resource: repo:src/rs/vertebra-postgres/src/pool.rs::PostgresPoolOptions
    title: PostgreSQL pool sizing and timeout defaults
  - id: pg-pipeline
    resource: repo:src/rs/vertebra-postgres/src/pipeline.rs::PipelineLimits
    title: PostgreSQL pipeline operation and byte limits
  - id: pg-pipeline-guard
    resource: repo:src/rs/vertebra-postgres/src/pipeline_guard.rs
    title: PostgreSQL pipeline transaction and COPY statement blocklist
  - id: pg-statements
    resource: repo:src/rs/vertebra-postgres/src/statements.rs::PoolerMode
    title: PostgreSQL statement cache behavior across pooler modes
  - id: pg-notify
    resource: repo:src/rs/vertebra-postgres/src/notifications.rs::PostgresListener
    title: PostgreSQL listener queue caps, channel length, and pooler restrictions
  - id: pg-alloydb
    resource: repo:src/rs/vertebra-postgres/src/cloud/alloydb.rs::ALLOYDB_SERVER_PORT
    title: PostgreSQL AlloyDB v1beta/v1alpha fallback and certificate duration
  - id: pg-keys
    resource: repo:src/rs/vertebra-postgres/src/cloud/keys.rs
    title: PostgreSQL cloud ephemeral 2048-bit RSA keypair generation
  - id: pg-material
    resource: repo:src/rs/vertebra-postgres/src/cloud/material.rs::MATERIAL_REFRESH_LEAD_MS
    title: PostgreSQL cloud material refresh lead and admin endpoint limits
  - id: pg-copy-binary
    resource: repo:src/rs/vertebra-postgres/src/copy/binary.rs::DEFAULT_MAX_COPY_ROW_BYTES
    title: PostgreSQL binary COPY row, field, extension, and flag restrictions
  - id: pg-copy-in
    resource: repo:src/rs/vertebra-postgres/src/copy/copy_in.rs::write_arrow_input
    title: PostgreSQL Arrow COPY import channel bound
  - id: pg-codecs-mod
    resource: repo:src/rs/vertebra-postgres/src/codecs/mod.rs::DEFAULT_MAX_FIELD_BYTES
    title: PostgreSQL codec field byte and nesting depth caps
  - id: pg-codecs-array
    resource: repo:src/rs/vertebra-postgres/src/codecs/array.rs::MAX_ARRAY_DIMS
    title: PostgreSQL 6-dimension array cap
  - id: pg-codecs-json
    resource: repo:src/rs/vertebra-postgres/src/codecs/json.rs
    title: PostgreSQL JSONB null escape rejection
  - id: pg-codecs-numeric
    resource: repo:src/rs/vertebra-postgres/src/codecs/numeric.rs::MAX_NUMERIC_DIGITS
    title: PostgreSQL numeric scale and digit caps
  - id: pg-codecs-temporal
    resource: repo:src/rs/vertebra-postgres/src/codecs/temporal.rs
    title: PostgreSQL temporal wire bounds
  - id: pg-types
    resource: repo:src/rs/vertebra-postgres/src/types.rs::MAX_DOMAIN_DEPTH
    title: PostgreSQL domain depth and type discovery bounds
  - id: pg-arrow-schema
    resource: repo:src/rs/vertebra-postgres/src/arrow/schema.rs::MAX_PGVECTOR_ARROW_DIM
    title: PostgreSQL Arrow export batch limits, pgvector cap, and binary rejections
  - id: pg-arrow-writer
    resource: repo:src/rs/vertebra-postgres/src/arrow/ipc_writer.rs
    title: PostgreSQL Arrow SHM prefix
  - id: pg-arrow-import
    resource: repo:src/rs/vertebra-postgres/src/arrow/import/plan.rs::MAX_ARROW_COPY_CALL_BYTES
    title: PostgreSQL Arrow COPY call and batch byte caps
  - id: pg-deadline
    resource: repo:src/rs/vertebra-postgres/src/session/deadline.rs::CommandBudget
    title: PostgreSQL command deadline validation
  - id: pg-errors
    resource: repo:src/rs/vertebra-postgres/src/errors.rs::postgres_error_to_py
    title: PostgreSQL Rust-to-Python exception mapping and transient propagation
  - id: duckdb-inner
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner
    title: DuckDB pool execution, ColumnHint UUID/TimestampTz hints, and httpfs bootstrap
  - id: duckdb-values
    resource: repo:src/rs/vertebra-duckdb/src/values.rs::duck_value_to_py_with_types
    title: DuckDB Timestamp and nested Python value conversion
  - id: sqlite-config
    resource: repo:src/rs/vertebra-sqlite/src/config.rs::SqliteClientConfig
    title: SQLite shared and isolated in-memory URI classification
  - id: sqlite-worker
    resource: repo:src/rs/vertebra-sqlite/src/worker.rs::SqlitePool
    title: SQLite worker pool, shared-memory readers, and clear_bindings on interrupt
  - id: mssql-client
    resource: repo:src/rs/vertebra-mssql/src/client.rs::MssqlClient
    title: MSSQL client reset_session and session lifecycle
  - id: mssql-config
    resource: repo:src/rs/vertebra-mssql/src/config.rs::MssqlClientConfig
    title: MSSQL ca_pem and server_ca_pem TLS configuration
  - id: mssql-cursor
    resource: repo:src/rs/vertebra-mssql/src/cursor.rs
    title: MSSQL cursor nextset multi-result-set stepping
  - id: mssql-transport
    resource: repo:src/rs/vertebra-mssql/src/transport.rs::ResettableTdsStream
    title: MSSQL TDS RESETCONNECTION packet flag wrapper
  - id: db-py-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs::block_on_db
    title: Sync future bridge via block_on_db and EPERM ShmRegion::create_in_process fallback
  - id: db-py-cursor
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan
    title: ABA-safe cached StructHydrationPlan and opt-in PyList column names
  - id: db-wire-encode
    resource: repo:src/rs/vertebra-db/src/wire_encode.rs::WireQuery
    title: Monomorphized WireQuery shared across Rust SQL crates and DataFusion
  - id: gcp-live-tests
    resource: repo:src/py/tests/integration/db/test_gcp_cloud_db_live.py
    title: Opt-in live GCP Spangres SEARCH/CYCLE xfail and emulator lazy_begin tests
---

# Rust Driver Crate Limitations

<!-- truth: start -->
- **Scope**: Audits nine Rust database driver crates (`vertebra-spanner`, `vertebra-bigquery`, `vertebra-databricks`, `vertebra-redis`, `vertebra-valkey` over shared `vertebra-resp`, `vertebra-db2`, `vertebra-sybase`, `vertebra-mongodb`, and `vertebra-postgres` outside `replication/`) plus runtime updates in `vertebra-duckdb`, `vertebra-sqlite`, and `vertebra-mssql`.
- **Pinned `rustls 0.23.49` PQ Support**: `Cargo.lock` pins `rustls 0.23.49` and `aws-lc-rs 1.20.0`. `TlsProfile::Strict` now configures `[X25519MLKEM768, SECP384R1MLKEM1024, SECP384R1]`, while upstream `DEFAULT_KX_GROUPS` and `NamedGroup::post_quantum_secure()` still omit `SECP384R1MLKEM1024` [^cargo-lock] [^core-tls].
- **BigQuery Polling & `ca_pem` Scope**: `collect_query_response_pages` polls `jobComplete=false` with exponential backoff (`50 ms..2 s`, `DEFAULT_MAX_POLL_ITERATIONS = 600`), while `ca_pem` and `tls_profile` apply only to the REST `reqwest::Client`, not Storage Read/Write gRPC clients [^bq-client].
- **Spanner `ca_pem` & `TlsProfile` Scope**: `UpdateDatabaseDdl` applies `ca_pem` and `tls_profile="strict"` via `admin_http_client`, while `get_admin_client()` (`DatabaseAdmin::builder()`) and `Spanner` gRPC channels under `googleapis.com` do not use custom `ca_pem`, and gRPC channels lack a `TlsProfile::Strict` hook [^spanner-client] [^spanner-rw-tx].
- **Cross-Crate `QueryCancelled` Parity**: `QueryCancelled` now reports `is_transient = false` uniformly across `vertebra-sybase`, `vertebra-mongodb`, `vertebra-db2`, `vertebra-databricks`, `vertebra-postgres`, and `vertebra-resp` [^sybase-errors] [^mongo-error] [^db2-errors] [^dbx-errors] [^pg-errors] [^resp-error].
- **Sybase Plaintext Opt-In & Broker Pool**: `SybasePasswordEncryption::Auto` rejects `TDS_LOG_FAIL` unless `allow_plaintext_login = true` (default `false`), and `SybaseBrokerPool` bounds concurrent clients to `max_size`; `SybaseClient` has no native Rust `pipeline()` (Python `SyncSybasePipeline`/`AsyncSybasePipeline` executes in a transaction) [^sybase-config] [^sybase-session] [^sybase-broker].
- **Db2 Port 50000 TLS, Cancel & LOB**: `vertebra-db2` rejects explicit port `50000` with TLS (`justybase-db2` rewrites it to `50001`). `Db2BrokerBackend` tracks per-pool `active_cancels` (`Db2BrokerPool`) for `DbRpcOp::Cancel`, and `Db2StatementRunner::run_statement_materializing_lobs` materializes progressive LOBs (Python `SyncDB2Pipeline`/`AsyncDB2Pipeline` batches transactions) [^db2-config] [^db2-broker] [^db2-runner].
- **Databricks, MongoDB & RESP Updates**: Databricks enforces workspace mTLS (`client_cert_pem`/`client_key_pem`, accepting RFC 7468 comments and `EC PARAMETERS`) and `tls_profile="strict"` (TLS 1.3 + HTTPS) on REST/Thrift clients while isolating `PresignedDownloader` and `TokenSource`, rejects missing/invalid `DECIMAL` metadata, classifies non-SQLSTATE Thrift disconnects/timeouts, refreshes expired Cloud Fetch URLs (`refresh_result_link`), and checks Thrift `i32` bounds (`checked_i32_len`) [^dbx-client] [^dbx-arrow] [^dbx-errors] [^dbx-thrift-fetch] [^dbx-thrift-proto]; MongoDB enforces `socket_timeout_ms`, rejects lossy `Int64`-to-`Float64` casts (`|n| > 2^53`), aggregates all `InsertMany`/`BulkWrite` write and write-concern errors, gates `GSSAPI` behind `gssapi-auth`, and runs `pipeline()` sequentially in Python [^mongo-engine] [^mongo-arrow] [^mongo-error] [^mongo-config]; `vertebra-resp` bounds checkouts via `pool_permits` and forwards Redis `read_from_replicas`/`enable_capa_redirect` via `RedisBuildOptions` [^resp-client] [^resp-config].
- **DuckDB, SQLite & MSSQL Updates**: DuckDB preserves top-level and nested (`List`/`Array`/`Struct`/`Map`) `TimestampTZ` UTC `datetime`, `UUID`, process-local weak-seed `:memory:<name>` sharing (`NAMED_MEMORY_REGISTRY`), and `httpfs` bootstrap settings (`inner.rs`) [^duckdb-inner] [^duckdb-values]; SQLite spawns concurrent readers on shared-cache memory URIs and calls `stmt.clear_bindings()` on interrupt/cancel [^sqlite-config] [^sqlite-worker]; MSSQL supports TDS `RESETCONNECTION` (`ResettableTdsStream`), `nextset()`, and `ca_pem` [^mssql-transport] [^mssql-cursor] [^mssql-config].
- **Shared `vertebra-db` Infrastructure**: Synchronous Rust futures execute via `py.detach(|| block_on_db(fut))` (re-exporting `vertebra_core::py_async::block_on_runtime`, which propagates panics with `std::panic::resume_unwind` across current-thread and multi-thread Tokio runtimes), Arrow SHM export falls back to `ShmRegion::create_in_process` on `EPERM`/`EACCES` across all 12 Arrow-emitting crates (`VERTEBRA_SHM_FORCE_EPERM` cached once per process in `OnceLock<bool>`), `WireQuery` drives monomorphized JSON/MsgPack wire encoding across 10 SQL crates, `StructHydrationPlan` caches weakref-guarded type plans with exact column-slice equality, and Oracle pools cache persistent dialer sessions [^db-py-async] [^db-py-cursor] [^db-wire-encode].
<!-- truth: end -->

## Verified Bugs and Missing Code Gaps

### TLS and Post-Quantum Key Exchange (`rustls 0.23.49`)

- **Upstream `rustls 0.23.49` PQ omissions**: `src/rs/Cargo.lock` pins `rustls 0.23.49` and `aws-lc-rs 1.20.0`, with `aws_lc_rs` enabled in `src/rs/Cargo.toml` (`ring 0.17.14` is also present in the lockfile) [^cargo-toml] [^cargo-lock]. `TlsProfile::crypto_provider` now configures `[kx_group::X25519MLKEM768, kx_group::SECP384R1MLKEM1024, kx_group::SECP384R1]` for `TlsProfile::Strict` [^core-tls], whereas upstream `DEFAULT_KX_GROUPS` and `NamedGroup::post_quantum_secure()` in `rustls-0.23.49` still omit `secp384r1MLKEM1024`.
- **Remaining `TlsProfile::Strict` gaps**: `vertebra-bigquery` REST (`build_rest_http_client`) and `vertebra-spanner` `UpdateDatabaseDdl` REST (`admin_http_client`) enforce `TlsProfile::Strict` (`rustls` TLS 1.3 + PQ groups), and `vertebra-databricks` `WorkspaceTls` enforces minimum TLS 1.3 and `https://` on workspace REST/Thrift `reqwest` clients (`tls_profile="compatible"` default vs `"strict"`, without custom PQ key-exchange group hooks and leaving external `PresignedDownloader`/`TokenSource` clients origin-isolated) [^bq-client] [^spanner-client] [^dbx-client]. `vertebra-spanner` gRPC channels and `vertebra-bigquery` Storage Read/Write gRPC clients have no `TlsProfile::Strict` hook [^spanner-client] [^bq-client], and `vertebra-db2` and `vertebra-mongodb` reject `tls_profile="strict"` [^db2-config] [^mongo-config].
- **Incomplete `ca_pem` propagation**: In `vertebra-spanner`, `ca_pem` configures `Spanner::builder().with_omni_tls(...)`, `SpannerReadWriteTx`'s `tonic::transport::ClientTlsConfig`, and `UpdateDatabaseDdl`'s `admin_http_client`, but `get_admin_client()` (`DatabaseAdmin::builder()`) does not accept `ca_pem` [^spanner-client] [^spanner-rw-tx]. In `vertebra-bigquery`, `ca_pem` applies only to the REST `reqwest::Client`; Storage Read/Write gRPC clients ignore `ca_pem` and use system plus bundled roots [^bq-client].

### Per-Crate Residual Limits and Code Gaps

- **`vertebra-spanner`**:
  - `classify_statement_uncached` walks `WITH` CTE prefixes (including `RECURSIVE`, `MATERIALIZED` / `NOT MATERIALIZED`, Spangres `SEARCH` and `CYCLE` post-CTE clauses, hints, comments, quoted identifiers, dollar-quoted strings, and parenthesized CTE bodies) to route top-level `INSERT`/`UPDATE`/`DELETE` to `StatementKind::Dml`; local `SEARCH`/`CYCLE` classification is verified offline, while hosted Spangres vendor acceptance remains opt-in/xfail in `test_gcp_cloud_db_live.py` [^spanner-cursor] [^gcp-live-tests].
  - Arrow FFI streaming (`load_from_arrow`) awaits `producer.await` via `finish_arrow_stream_producer` and maps `JoinError` panics/cancellations to `SpannerError::Protocol` (code `13`); `FFI_ArrowArrayStream` wraps an `extern "C"` boundary where Rust unwinds cannot cross, so panic propagation is covered via `spawn_arrow_stream_producer` and `finish_arrow_stream_producer` unit tests [^spanner-client].
  - `effective_admin_endpoint` derives a non-googleapis admin REST endpoint only for `http://...:9010` to `:9020` [^spanner-client].
  - `SpannerReadWriteTx` caches one `tonic::transport::Channel` (`OnceCell`) and one multiplexed session, and buffers all `PartialResultSet` rows into a `Vec` instead of streaming batches. `PartialResultDecoder::push` rejects values arriving before `row_type` metadata and incompatible chunk merges [^spanner-rw-tx] [^spanner-client].
  - `SpannerReadWriteTx::new_lazy` defers `BeginTransaction` using `TransactionSelector::Begin` on the first statement and transitions `Pending -> Committed` / `RolledBack` with zero RPCs when no statements run (`commit` with non-empty mutations while `Pending` sends `CommitRequest.single_use_transaction`); emulator `lazy_begin` live checks in `test_gcp_cloud_db_live.py` skip when `VERTEBRA_LIVE_SPANNER=1` and `SPANNER_EMULATOR_HOST` are unset [^spanner-rw-tx] [^gcp-live-tests].
  - `SpannerTypeCode::from_type_str` rejects unknown or unsupported parameter type names with `SpannerError::InvalidArgument` [^spanner-codec].
- **`vertebra-bigquery`**:
  - `collect_query_response_pages` polls `jobComplete=false` with exponential backoff (`DEFAULT_POLL_INITIAL_DELAY = 50 ms` to `DEFAULT_POLL_MAX_DELAY = 2 s`, capped at `DEFAULT_MAX_POLL_ITERATIONS = 600`), and drains all `pageToken` pages into memory [^bq-client].
  - Under `google-cloud-bigquery 0.19.0`, `WriterBuilder::with_retry_policy` is only exposed for `DefaultStream` (`append_arrow_plan` sets `WriteRetryableErrors.with_attempt_limit(3)` on `_default` mode); `Committed`, `Pending`, and `Buffered` stream builders do not expose `with_retry_policy` upstream (`googleapis/google-cloud-rust#6851`) [^bq-client] [^cargo-lock].
  - `Storage Read/Write` gRPC clients are lazily cached `Arc<Read>` / `Arc<Write>` instances without an explicit `pool_size` setting [^bq-client].
  - `reqwest::Client` disables proxies (`no_proxy()`) when either endpoint starts with `http://` or targets loopback [^bq-client].
  - `decode_cell_value` and `BigQueryArrowCompression::from_str_opt` reject invalid base64 `BYTES`, unparseable `BOOL`/`INT64`/`FLOAT64`, non-finite or out-of-range (`< i64::MIN` or `>= 2^63`) `TIMESTAMP` values, and unknown Arrow compression codecs with `BigQueryError::InvalidArgument`; `parse_query_parameters_json` preserves nested `ARRAY`, `STRUCT`, and `RANGE` REST descriptors [^bq-codec].
  - `requires_jobs_insert_sql` promotes `EXPORT DATA`, `LOAD DATA`, `DECLARE `, `CREATE TEMP `, `CREATE TEMPORARY `, and `BEGIN...END` scripts, but not `BEGIN TRANSACTION` [^bq-codec].
  - `run_executemany_jobs` runs statements sequentially one job per item and saturating-adds `num_dml_affected_rows` [^bq-cursor].
  - `map_writer_builder_error` maps builder errors to `AppendVerification` (code `13`); `CommitError::FailedTransaction` joins all `stream_errors` (`entity: error_message` per line) into `AppendVerification` instead of truncating to the first error [^bq-client].
  - BigQuery raw wire `fetch_*` methods omit `create_session` because raw wire responses cannot return a created `session_id` [^db-wire-encode]. Both BigQuery and Spanner also keep a small local MsgPack writer for nested `Array` and `Struct` rows, and delegate `Json` cells through `encode_rows_to_msgpack`, because `vertebra-db` `WireCell` has no `RawMsgPack`, `Array`, or `Struct` variant.
- **`vertebra-databricks`**:
  - `DatabricksError` classifies SQLSTATE `42`/`22`/`23` (non-transient), `08*` (`ConnectionFailure`, `is_transient=true`), and `57014`/`HYT00`/`HYT01` (`Operational`, `is_transient=true`), and inspects non-SQLSTATE Thrift messages for disconnects (`connection reset`/`broken pipe`/`unexpected eof` -> `ConnectionFailure(true)`) and timeouts (`timeout`/`timed out` -> `Operational(true)`), falling back to `Database(is_transient=false)` only for unclassified Thrift messages [^dbx-errors].
  - `arrow_schema_from_columns` maps `ARRAY`, `MAP`, `STRUCT`, and unknown types to `DataType::Utf8`, while `DECIMAL` requires valid precision/scale (`parse_decimal_precision_scale`) and returns `DatabricksError::Codec` when missing or invalid [^dbx-arrow].
  - `WorkspaceTls` supports workspace mTLS (`client_cert_pem` + `client_key_pem`, accepting RFC 7468 comments and `EC PARAMETERS` blocks) and `tls_profile` (`"compatible"` default vs `"strict"` requiring TLS 1.3 and `https://`) on REST/Thrift workspace clients; `PresignedDownloader` and `TokenSource` stay origin-isolated without inheriting workspace mTLS identity or `strict` requirements [^dbx-client] [^dbx-rest-client] [^dbx-thrift-client] [^dbx-download].
- **`vertebra-resp`, `vertebra-redis`, and `vertebra-valkey`**:
  - `RespError` carries optional `sqlstate` and `vendor_code` fields via `with_db_metadata`, though standard RESP protocol error parsers leave both as `None` [^resp-error].
  - `RespConfig::build_redis` delegates to `RespConfig::build_redis_with_options` with `RedisBuildOptions::default()`; `vertebra-redis` forwards `connect_timeout_ms`, `command_timeout_ms`, `tls_*`, `sentinel_username`/`sentinel_password`, `verify_sentinel_role`, `shared_pubsub_socket`, `read_from_replicas` (default `false`), and `enable_capa_redirect` (default `false`) into `RedisBuildOptions` [^resp-config] [^redis-py-client].
  - When `tls_insecure = true`, `InsecureServerCertVerifier` skips certificate chain and hostname checks while verifying TLS 1.2/1.3 handshake signatures against the presented certificate's public key [^resp-config].
  - `tracking.rs` provides `handle_resp2_invalidation_frame` and `build_client_tracking_redirect_cmd` (automatically appending `BCAST` when non-empty prefixes are configured), and `client/engine.rs` bounds active pool checkouts with `pool_permits` (`Semaphore::new(pool_max_size.max(1))`), isolates Sentinel handshake auth via `sentinel_handshake_config()`, and requires `protocol=3` when `shared_pubsub_socket = true` [^resp-tracking] [^resp-client].
  - `CLIENT TRACKING ON` enables `NOLOOP` on both RESP3 and RESP2 `REDIRECT` connections, and `TrackingCache` shards revisions across 64 cache-line-padded `AtomicU64` slots (FNV-1a) plus a `global_revision` epoch [^resp-tracking] [^resp-client]. Direct Rust callers of `RespEngine::execute_command_routed` do not auto-evict L1. Running `SELECT` on a pooled connection silently flushes L1 once because `TrackingCache` is not scoped by database index.
- **`vertebra-db2`**:
  - `Db2BrokerBackend` tracks active queries via `CancelRegistry` for `DbRpcOp::Cancel` (returning `ok_count(0)` only when idle), `db2_cell_to_scalar` rejects `Db2CellValue::Lob` with `NotSupported` (`0A000`), and `Db2StatementRunner::run_statement_materializing_lobs` materializes progressive LOBs within `lob_chunk_size`; `pipeline()` runs via Python `SyncDB2Pipeline`/`AsyncDB2Pipeline` transactional batching rather than native DRDA pipelining [^db2-broker] [^db2-runner]. During pool shutdown, `begin_close_pool` snapshots and interrupts active handles on `Db2BrokerPool` after pool removal. A request that cloned `Arc<Db2BrokerPool>` before removal and registers after that snapshot is not retroactively interrupted, so cleanup `Rollback` is not aborted.
  - `Db2CancelHandle` returns `NotSupported` (`0A000`) when no RDB interrupt token exists, and sends cancels on a detached task [^db2-transport].
  - `sql_type_to_arrow` exports `Db2SqlType::Decimal { precision, scale }` as `DataType::Decimal128(precision, scale)` when `1 <= precision <= 38` and `0 <= scale <= precision`; unsupported `Decimal` precision/scale metadata, `DecFloat`, `Char`, `VarChar`, `Graphic`, `VarGraphic`, `Clob`, `DbClob`, `Time`, `Xml`, and `Unknown` remain `DataType::Utf8` [^db2-arrow].
  - `append_upstream_value` rejects `Lob` and `ProgressiveLobReference` with `NotSupported`, and `cell_from_upstream` rejects `ProgressiveLobReference` [^db2-arrow] [^db2-codecs].
  - `sql_returns_rows` matches only leading `SELECT`, `WITH`, `VALUES`, `TABLE`, `EXPLAIN`, or `SHOW` [^db2-runner].
  - `config.rs` rejects `server_name` SNI overrides, `trust_server_certificate=True`, and `tls_profile="strict"` (`parse_tls_profile` parses `"compatible"` and `"strict"`, rejecting unknown values with `"expected compatible or strict"`) [^db2-config].
- **`vertebra-sybase`**:
  - `SybaseBrokerBackend` runs a bounded `SybaseBrokerPool` (`Semaphore` + idle queue honoring `max_size >= 1` under `DIALECT_TAG_SYBASE = 16`), while standalone `SybaseClient` has no built-in Rust pool or native TDS `pipeline()` (Python `SyncSybasePipeline`/`AsyncSybasePipeline` executes queued operations inside a transaction or savepoint) [^sybase-broker].
  - `SybasePasswordEncryption::Auto` rejects `TDS_LOG_FAIL` unless `allow_plaintext_login = true` (default `false`) [^sybase-config] [^sybase-session].
  - `validate_database_name` must reject `]` because `USE [{database}]` does not escape closing brackets [^sybase-session].
  - Both query timeout and bootstrap timeout return `SybaseError::cancelled` (`is_transient = false`) via `send_attention_and_drain()` [^sybase-exec] [^sybase-session] [^sybase-errors].
  - `rescale_decimal` performs checked exact scaling and rejects lossy narrowing (`mantissa % factor != 0`) or overflow with `SybaseError::data` [^sybase-arrow].
  - `Prefer` and `Require` TLS modes use `EncryptOnlyVerifier` (skipping certificate chain and hostname checks while verifying TLS 1.2/1.3 handshake signatures); `VerifyCa` uses `CaOnlyVerifier` (ignoring `NotValidForName*`) [^sybase-tls].
- **`vertebra-mongodb`**:
  - `AsyncMongoDBClient` and `SyncMongoDBClient` expose only `ping`, `run_command`, `run_raw_command`, `run_cursor_command`, `aggregate`, `aggregate_arrow`, `find`, `find_arrow`, `list_databases`, `list_collections`, `list_collection_names`, and `close`. There are no dedicated CRUD, bulk write, change stream (`watch`), transaction, or session methods; Python `SyncMongoDBPipeline`/`AsyncMongoDBPipeline` execute queued commands/aggregations sequentially [^mongo-py-async] [^mongo-py-sync].
  - `MongoEngine::with_socket_timeout` enforces `socket_timeout_ms` via `tokio::time::timeout` across async operations [^mongo-engine].
  - `InsertMany` and `BulkWrite` error mapping sorts write errors by index and aggregates every write error and write concern error via `format_multi_write_errors`, classifying by the primary error code [^mongo-error].
  - `sqlstate` is always `None` [^mongo-error].
  - `lookup_dotted_raw_field` traverses `Document` maps only, not arrays [^mongo-arrow-schema].
  - `i64_to_exact_f64` rejects `Int64` values outside the exact IEEE 754 `f64` integer range (`|n| > 2^53`) with `MongoError::data` instead of silently losing precision when writing `Float64` Arrow columns [^mongo-arrow].
  - `to_shm_arrow` buffers only the first `4,096` raw documents for schema inference; zero-row inference fails without `schema` or an inclusion `projection` [^mongo-cursor] [^mongo-arrow-schema].
  - OIDC supports `Callback::machine` only (no human or browser flow), executing Python callbacks on `spawn_blocking` [^mongo-oidc].
  - Auth rejects `GSSAPI` unless built with the `gssapi-auth` Cargo feature (supporting `gssapi_service_name`, `gssapi_service_realm`, and `gssapi_canonicalize_host_name`), and rejects `MONGODB-AWS` unless built with `aws-auth` [^mongo-config].
- **`vertebra-postgres` (outside `replication/`)**:
  - `Auth` errors always map to `GoogleCloudAuthError`, and `StreamProducer` maps to `OSError` [^pg-errors].
  - Ephemeral cloud RSA keypairs remain 2048-bit PKCS#1 [^pg-keys].
  - `PostgresListener` supports only one concurrent `next()` waiter [^pg-notify].
  - `arrow/schema.rs` rejects `Format::Binary` on anonymous `record`, `box`, `range`, and unknown OIDs for Arrow export [^pg-arrow-schema].
- **`vertebra-duckdb`**:
  - `ColumnHint::TimestampTz`, `ColumnHint::Nested(Arc<DataType>)`, and `ColumnHint::Uuid` preserve UTC timezone-aware `datetime` (top-level and nested inside `List`, `Array`, `Struct`, and `Map`) and `uuid.UUID` values across `inner.rs`, `values.rs`, and `cursor.rs`; nested `Union` values still decode without child timezone metadata and `wire_encode.rs` emits `UUID` as canonical text [^duckdb-inner] [^duckdb-values].
  - Named `:memory:<name>` sharing uses a process-local `NAMED_MEMORY_REGISTRY` (`Weak<NamedMemorySeed>` handles) that rejects conflicting `read_only` or custom engine settings and does not share state across OS processes; anonymous `:memory:` pools remain private [^duckdb-inner].
  - `DuckDBInner` forwards `httpfs_connection_caching` and `enable_http_metadata_cache` into DuckDB bootstrap `SET` statements and probes loaded `parquet`/`httpfs` extensions in `broker.rs` [^duckdb-inner].
- **`vertebra-sqlite`**:
  - `SqliteClientConfig` supports shared-cache in-memory URIs (`mode=memory&cache=shared`, `file::memory:?cache=shared`, `?mode=memory&cache=shared`) for concurrent reader workers in `SqlitePool::open`, omitting `PRAGMA journal_mode` for all in-memory targets [^sqlite-config] [^sqlite-worker].
  - Cancelled/interrupted parameterized executions in `worker.rs` and `arrow_bridge.rs` always invoke `stmt.clear_bindings()` so subsequent cached-statement runs start clean, while `AsyncSQLiteCursor` `ReadyAwaitable` fetch calls drain buffered rows synchronously when invoked [^sqlite-worker].
- **`vertebra-mssql`**:
  - `MssqlClient::reset_session` arms `ResettableTdsStream` (`TDS_STATUS_RESETCONNECTION = 0x08`) on the next outgoing `SQLBatch`/`RPCRequest`, `MssqlQueryResult.extra_sets` / `nextset()` steps across multi-result sets, and `MssqlClientConfig.ca_pem` configures custom PEM trust roots (falling back to `server_ca_pem` on Cloud SQL mTLS) [^mssql-client] [^mssql-transport] [^mssql-cursor] [^mssql-config].
- **`vertebra-oracle` wire vectors and shared `vertebra-db` bounds**:
  - `OracleCellValue::Vector` rejects `NaN` and `Infinity` in both `JsonBytes` and `MsgPackBytes` because vectors encode through `WireCell::RawJson` (`serde_json::to_vec`) [^db-wire-encode].
  - In `src/rs/vertebra-oracle/src/dialer.rs`, bare `access_token` or `bearer_token` paired with `impersonate_service_account` still returns the bare token through `extract_static_token`. Prefixed (`google_*` and `gcs_*`) and ambient static tokens go through `GcpTokenCache::from_options` and bypass `ORACLE_TOKEN_CACHES` when `is_static()` returns `true`.
  - Pinned `trigger_cancel` on PostgreSQL, Oracle, MSSQL, MySQL, Sybase, and DuckDB stays lease-scoped rather than matching an exact `request_id`. For unpinned `DbRpcOp::Cancel`, only PostgreSQL, Oracle, and SQLite match an exact `request_id` (PostgreSQL and Oracle match generation 0 or the same slot up to `lease_generation`, and SQLite keys both pool and dedicated operations by `(lease_slot, lease_generation, request_id)`). MSSQL, Sybase, Db2, MySQL, and DuckDB ignore `request_id` and cancel all active queries in the matching scope: unleased queries when `lease_generation` is 0 (regardless of `lease_slot`, without cancelling leased or pinned queries), or the exact `(lease_slot, lease_generation)` when `lease_generation` is greater than 0. DuckDB interrupts matching unpinned queries through `DuckDBInner::interrupt_matching`, and `begin_close_pool` sets all flags and calls `interrupt_all()`. MySQL tracks active unpinned connection IDs in `MySqlBrokerPool` and sends `KILL QUERY` only for matching active queries (never idle connections), and `MySQLBrokerDialect` defines no `begin_close_pool`. In `GenericBrokerEngine`, `cancel_cursors` runs its scope-wide fallback only when `request_id` is 0, so a missing non-zero `request_id` preserves sibling cursors.
  - `AsyncSQLiteCursor` keeps synchronous call-time state errors, while `AsyncSpannerCursor` returns `ready_err` on `await` to match `impl_async_buffered_cursor_methods!`.

## Intentional Design Choices

- **TLS and secret staging**:
  - `TlsProfile::Strict` restricts connections to TLS 1.3 and configures `[X25519MLKEM768, SECP384R1MLKEM1024, SECP384R1]` while keeping `aws-lc-rs` default cipher suites and signature algorithms [^core-tls].
  - `vertebra-databricks` disables HTTP redirects (`Policy::none()`) on REST, Thrift, and `PresignedDownloader`, strips `Authorization` headers on presigned requests and redirects, and redacts `Bearer` tokens and signed URL query keys (`x-amz-signature`, `x-amz-security-token`, `x-amz-credential`, `x-goog-signature`, `sig`, `se`) from error strings [^dbx-rest-client] [^dbx-thrift-client] [^dbx-download] [^dbx-errors].
  - `vertebra-db2` stages CA PEM and GSSAPI tokens in `0o600` zeroized `TempSecretFile` instances and rejects empty tokens before network I/O [^db2-secrets] [^db2-config]. `vertebra-mongodb` stages `tls_ca_pem` in a `0o600` zeroized `TempCaFile`, rejects setting both `tls_ca_file` and `tls_ca_pem`, and redacts passwords from `mongodb://` and `mongodb+srv://` URIs [^mongo-tls-ca] [^mongo-config] [^mongo-error].
  - `vertebra-resp` prevents relaxing `tls_profile="strict"` between URL query parameters and explicit arguments, rejects `strict` on non-TLS connections, rejects `valkey://`/`valkeys://`/`memory://` URLs in Redis, and rejects `unix://` with cluster or sentinel topologies in Redis and `cluster_enabled` with `unix://` in Valkey [^resp-config].
  - `vertebra-postgres` rejects `tls_profile="strict"` with `sslmode="disable"` or `"prefer"` unless using Cloud SQL or AlloyDB connectors, enforces `sslmode="disable"` and no TLS options on Unix sockets, defaults `parse_postgres_broker_dsn` `sslmode` to `"verify-full"`, enforces `channel_binding='require'` against unbindable certificates, passes `ca_pem` only for `VerifyCa`/`VerifyFull`, requires `client_encoding="UTF8"`, and restricts cloud admin endpoints to `https://` or loopback `http://` [^pg-config] [^pg-lib] [^pg-tls] [^pg-material].
  - `vertebra-sybase` requires both `client_cert_pem` and `client_key_pem` for mTLS, rejects `Disable` and `Prefer` under `TlsProfile::Strict`, and keeps `allow_plaintext_login = false` by default [^sybase-tls] [^sybase-config].
- **Default pools, timeouts, and backpressure**:
  - `vertebra-spanner`: `pool_size = 4` HTTP/2 gRPC channels, `DEFAULT_DDL_TIMEOUT = 600 s`, DDL poll backoff `100 ms` to `5 s`, `MAX_PRECOMMIT_RETRY_ATTEMPTS = 3`, `DEFAULT_SPANNER_ARROW_MAX_CELLS_PER_COMMIT = 20_000`, DML-only `executemany`, and `ca_pem` rejected on `googleapis.com` and `http://` endpoints [^spanner-client] [^spanner-rw-tx] [^spanner-cursor] [^spanner-arrow].
  - `vertebra-bigquery`: REST `pool_size = 4`, `connect_timeout = 10 s`, `timeout = 120 s`, initial SHM capacity `64 KiB`, zero-row batches skipped, and sequential `run_executemany_jobs` [^bq-client] [^bq-arrow] [^bq-cursor].
  - `vertebra-databricks`: `DEFAULT_WAIT_TIMEOUT_SECS = 30`, poll backoff `100 ms` to `2000 ms`, `CANCEL_TIMEOUT = 5 s`, `PRESIGNED_PREFETCH_CONCURRENCY = 4`, `MAX_PRESIGNED_REDIRECTS = 5`, `DEFAULT_THRIFT_FETCH_ROWS = 10_000`, `DEFAULT_CALLBACK_CACHE_TTL = 60 s`, `DEFAULT_CALLBACK_EXPIRY_MARGIN = 10 s` (single `401` retry when refreshable), `DEFAULT_SHM_INITIAL_CAPACITY = 64 KiB`, `DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES = 512 MiB` (`/vtb-dbx-`), expired presigned chunk refresh (`rest_results.rs::get_chunk`), and one-shot fallback disabling `LZ4_FRAME` or falling back from `EXTERNAL_LINKS` to `INLINE` when `byte_limit <= MAX_INLINE_BYTES` [^dbx-rest-models] [^dbx-rest-client] [^dbx-rest-results] [^dbx-download] [^dbx-thrift-client] [^dbx-token] [^dbx-arrow].
  - `vertebra-valkey`: defaults `host = "127.0.0.1"`, `port = 6379`, `db = 0`, `tls_profile = "compatible"`, `pool_min_size = 1`, `pool_max_size = 16`, `connect_timeout_ms = 5000`, `command_timeout_ms = 5000`, `max_redirections = 8`, `client_tracking_capacity = 4096`, `protocol_resp3 = true`, `enable_capa_redirect = true`, `verify_sentinel_role = true`, and `drain_messages` default `max_messages = 1024` [^valkey-config] [^valkey-pubsub].
  - `vertebra-resp`: oldest-drop backpressure caps `MAX_PUBSUB_MESSAGES = 4096`, `MAX_PUBSUB_COMPLETIONS = 1024`, `MAX_INVALIDATION_EVENTS = 4096`, and `SUBSCRIBE_CONFIRM_TIMEOUT = 5 s`; blocking commands (`XREAD`/`XREADGROUP BLOCK 0`, `BLPOP`, `BRPOP`, `BRPOPLPUSH`, `BLMOVE`, `BZPOPMIN`, `BZPOPMAX`) treat timeout `0` as untimed (`None`) [^resp-pubsub] [^resp-tracking] [^resp-transport].
  - `vertebra-redis`: `validate_set_options` rejects passing both `ex` and `px` or both `nx` and `xx` with `PyValueError` [^redis-py-client].
  - `vertebra-db2`: defaults port `50000` (TLS `50001`), `connect_timeout_ms = 10_000`, `query_timeout_ms = 30_000`, `fetch_batch_size = 1_024`, `lob_chunk_size = 65_536`, `pool_min_size = 1`, `pool_max_size = 10`, rejects `:memory:`/`memory://`/NUL bytes, forces `pool_max_size = 1` for static GSSAPI tokens (`SECMEC 11`), uses `mpsc::channel(1)` for Arrow streams and `mpsc::channel(4)` for LOB streams (marking connections broken on early drop), and uses `DEFAULT_DB2_ARROW_SHM_CAPACITY = 64 KiB` (`/vtb-db2`) [^db2-config] [^db2-pool] [^db2-streaming] [^db2-arrow].
  - `vertebra-sybase`: defaults port `5000`, `packet_size = 2048` (clamped `512..=u16::MAX` in increments of `512`), `connect_timeout = 10_000 ms`, `query_timeout = 30_000 ms`, `statement_cache_capacity = 128` (`vtb_d<n>`, `0` disables), `DEFAULT_MAX_MESSAGE_BYTES = 64 MiB`, `DEFAULT_ATTENTION_DRAIN_TIMEOUT = 5 s`, bootstrap SQL (`SET CHAINED OFF`, `QUOTED_IDENTIFIER ON`, `ANSINULL ON`, `TEXTSIZE 2147483647`), `wide = sql.len() > 60_000`, `DEFAULT_SYBASE_ARROW_SHM_CAPACITY = 64 KiB` (`/vtb-sy`), and `DEFAULT_SELECT_TO_ARROW_BATCH_SIZE = 4096` [^sybase-config] [^sybase-packet] [^sybase-stmt-cache] [^sybase-session] [^sybase-arrow].
  - `vertebra-mongodb`: defaults `server_selection_timeout_ms = 5_000`, `connect_timeout_ms = 10_000`, `DEFAULT_CURSOR_BATCH_DOCS = 1_024`, `DEFAULT_ARROW_BATCH_ROWS = 4_096`, `MONGODB_SHM_PREFIX = "/vtb-mg"`, `DEFAULT_SHM_INITIAL_CAPACITY = 64 KiB`, `retry_writes = Some(false)` when unset on `.docdb.amazonaws.com` and `.docdb.amazonaws.com.cn` (excluding `.docdb-elastic.amazonaws.com`), immediate shutdown via `shutdown().immediate(true)`, and runtime AWS RDS CA resolution from `vertebra._vertebra.aws_rds_root_ca_pem` [^mongo-config] [^mongo-cursor] [^mongo-arrow] [^mongo-engine] [^mongo-py-args].
  - `vertebra-postgres`: `PostgresPoolOptions` defaults `pooler_mode = Direct`, `protocol_level_pooler_cache = false`, `statement_cache_size = 256`, `min_size = 1`, `max_size = 10`, `acquire_timeout = 30 s`, `reset_timeout = 10 s`, `close_timeout = 30 s`; `PoolerMode::Statement` disables statement caching (`0`) and scoped state, while `Transaction`/`Auto` disable caching unless `pgbouncer.max_prepared_statements` or `protocol_level_pooler_cache` is set; `PipelineLimits` defaults `max_operations = 4096`, `max_sql_bytes = 16 MiB`, `max_parameter_bytes = 64 MiB`, `max_result_bytes = 256 MiB`, `OUTBOUND_WRITE_CHUNK_BYTES = 64 KiB`; `pipeline_guard.rs` blocks transaction-control commands and `COPY`; `PostgresListener` caps notifications at `1024` / `8 MiB` (`CONTROL_CHANNEL_CAPACITY = 32`), reconnects up to `8` times (`100 ms` to `5_000 ms`), and requires `Direct`/`Session`; `CommandBudget` rejects `<= 0`, `NaN`, `inf`, sub-ns rounding to `0`, and overflow; keepalives are bounded to `1..=i32::MAX`; cloud material refresh lead is `240 s` with `1 MiB` admin responses; AlloyDB falls back from `v1beta` to `v1alpha` on HTTP `404`/`501` with port `5433` and `cert_duration = "3600s"` [^pg-pool] [^pg-statements] [^pg-pipeline] [^pg-pipeline-guard] [^pg-notify] [^pg-deadline] [^pg-config] [^pg-material] [^pg-alloydb].
- **Explicit codec and Arrow surface caps**:
  - `vertebra-spanner`: `SpannerColumnEncoder::bind` rejects `Struct`, `Map`, `Duration`, `Time*`, `Decimal256`, `FixedSizeList`, and `Union`; `UInt64 > i64::MAX` returns `InvalidArgument`; `Float32` widens to `Float64`; `Enum` maps to `Int64`, `Proto` to `Bytes`, `Interval` to `String`; `protobuf_value` rejects `Struct` and unknown `Kind`; `rewrite_spangres_placeholders` skips `$0` and rewrites `$1..$N` to `@p1..@pN`; `commit_result` requires `commit_timestamp` [^spanner-arrow] [^spanner-codec].
  - `vertebra-bigquery`: `ArrowAppendPlan::build_bytes` rejects dictionary-encoded IPC message type `2` when `columns` is `None`; `build_from_ffi` halves oversized batches until `step == 1` and errors if one row exceeds `9 MiB` [^bq-arrow].
  - `vertebra-databricks`: `arrow_cell_to_value` stringifies `UInt64 > i64::MAX`, JSON-encodes nested `List`/`LargeList`/`FixedSizeList`/`Struct`/`Map`, and rejects other Arrow types; `decode_inline_rows` maps `ARRAY`/`MAP`/`STRUCT` to `Json`; only `LZ4_FRAME` compression is supported; `rewrite_positional_params_for_rest` rejects mixed `?` and named params and count mismatches [^dbx-arrow-rows] [^dbx-rest-models] [^dbx-arrow] [^dbx-codec].
  - `vertebra-db2`: `truncate_timestamp_fraction` truncates fractional seconds beyond 9 digits; `validate_identifier` enforces ASCII `^[A-Za-z_][A-Za-z0-9_]{0,127}$` [^db2-codecs] [^db2-conn].
  - `vertebra-mongodb`: `bson_encode.rs` rejects Python `int` outside signed `i64` and `bytes` `re.Pattern` (mapping only `i`/`l`/`m`/`s`/`u`/`x` flags); `bson_decode.rs` rejects deprecated `DbPointer` and accepts only `"standard"` and `"unspecified"` UUID representations; Arrow export supports eight types (`Utf8`, `Int32`, `Int64`, `Float64`, `Bool`, `Binary`, `TimestampUsUtc`, `Json`) and widens mixed types via `Int32`+`Int64` to `Int64`, else `Utf8` [^mongo-bson-encode] [^mongo-bson-decode] [^mongo-arrow-schema].
  - `vertebra-postgres`: `DEFAULT_MAX_FIELD_BYTES = 16 MiB`, `DEFAULT_MAX_NESTING_DEPTH = 32`, `MAX_ARRAY_DIMS = 6`, `MAX_DSCALE = 16_383`, `MAX_NUMERIC_DIGITS = 32_768`, `MAX_DOMAIN_DEPTH = 16`, `MAX_DISCOVERY_ROUNDS = 8`, `MAX_DISCOVERY_ROWS = 1024`, `JSONB` rejects `\u0000`, `COPY` caps row/field at `16 MiB`, extension bytes at `64 KiB`, and fail reasons at `256` bytes (rejecting critical/OID flags and `expected_columns > i16::MAX`), Arrow import caps calls at `16 MiB` and batches at `8 MiB` over `mpsc::channel(2)`, Arrow export defaults to `65_536` rows / `8 MiB` batches / `256 MiB` total / depth `32` / `MAX_PGVECTOR_ARROW_DIM = 16_000` (`/vtb-pg-`) [^pg-codecs-mod] [^pg-codecs-array] [^pg-codecs-numeric] [^pg-types] [^pg-codecs-json] [^pg-copy-binary] [^pg-copy-in] [^pg-arrow-import] [^pg-arrow-schema] [^pg-arrow-writer].
- **Error-mapping tables**:
  - `vertebra-spanner`: gRPC code `10` maps to `SpannerAbortedError` (`sqlstate="40001"`), code `16` to `GoogleCloudAuthError`, and all other codes to `SpannerError`; `is_transient` is true for codes `4`, `8`, `10`, and `14`; `InvalidArgument` maps to `3`, `Protocol` to `13`, and `DdlTimeout` to `4` [^spanner-errors].
  - `vertebra-bigquery`: `Api` errors prefer `canonical_status` (except `"UNKNOWN"` -> `2`) and fall back to `http_code(status)`; code `16` maps to `GoogleCloudAuthError`, `RowErrors` to `BigQueryRowError` (code `3`, `row_errors` list), `Http` to `14`, `Shm`/`AppendVerification` to `13`, and `InvalidArgument` to `3`; `is_transient` is true for codes `4`, `8`, `10`, and `14`, with `sqlstate = "40001"` for code `10` [^bq-errors].
  - `vertebra-databricks`: SQLSTATE prefixes win (`42` -> `Programming`, `22` -> `Data`, `23` -> `Integrity`, non-transient; `08*` -> `ConnectionFailure`, transient; `57014`/`HYT00`/`HYT01` -> `Operational`, transient); otherwise HTTP `401|403` -> `Operational(false)`, `408|429|500|502|503|504` -> `Operational(true)`, `400|404` -> `Programming(false)`, and other codes -> `Database(false)`, while non-SQLSTATE Thrift messages classify disconnects (`connection reset`/`broken pipe`/`unexpected eof`) as `ConnectionFailure(true)` and timeouts (`timeout`/`timed out`) as `Operational(true)` before falling back to `Database(false)`. `Auth` -> `Operational(false)`, `Http` -> `ConnectionFailure(true)`, `Cancelled` -> `QueryCancelled(57014, false)`, `Timeout` -> `Operational(57014, true)`, `Closed`/`InvalidArgument` -> `Interface(false)`, `Codec` -> `Data(false)`, and `Shm` -> `Database(false)` [^dbx-errors].
  - `vertebra-resp`: `WRONGPASS`/`NOAUTH`/`NOPERM`/`UNAUTH`/`EXECABORT`/`MISCONF`/`OOM` -> `Operational(false)`; `READONLY`/`MASTERDOWN`/`CLUSTERDOWN`/`LOADING`/`TRYAGAIN`/`BUSY`/`MOVED`/`ASK` -> `Operational(true)`; `WRONGTYPE`/`BUSYKEY`/`BUSYGROUP`/`CROSSSLOT`/`NOSCRIPT`/`NOGROUP` -> `Programming(false)`; `ERR` messages classify by substring into `Programming`, `Data`, or `Operational(false)`; `QueryCancelled` is non-transient and `ConnectionFailure` (including all `std::io::Error`) is transient [^resp-error].
  - `vertebra-db2`: SQLCODE overrides map `-952` -> `QueryCancelled(false)`, `-911` -> `SerializationFailure(true)`, `-913` -> `Operational(true)`, and `-30082` -> `Interface(false)`. SQLSTATE maps `40001|40003` -> `SerializationFailure(true)`, `53300` -> `PoolExhausted(true)` (matching `PoolTimeout`/`PoolExhausted` default SQLSTATE `53300`), `57014` -> `QueryCancelled(false)`, and `57011|57019|57033` -> `Operational(true)`. `ResourceLimit`, `Protocol`, and `Other` map to `Internal(58004, false)`, and `std::io::Error` is transient only for `TimedOut`, `ConnectionReset`, `ConnectionAborted`, `BrokenPipe`, and `Interrupted`. `Db2PoolCore` clamps `max_size` to `config.pool_max_size` and uses `connect_timeout_ms` as `acquire_timeout` [^db2-errors] [^db2-pool].
  - `vertebra-sybase`: `is_fatal_severity` treats severity `>= 11` as fatal; msgno overrides map `4002` -> `Operational(28000, false)`, `2601|2627` -> `Integrity(23505, false)`, `515` -> `Integrity(23502, false)`, `546|547` -> `Integrity(23503, false)`, `1205` -> `SerializationFailure(40001, true)`, `2762` -> `Operational(25000, false)` (with `SET CHAINED OFF` hint), `102|156|207|208|2812` -> `Programming(42000, false)`, and `220|241|242|245|247|257|8115` -> `Data(22000, false)`. SQLSTATE `57014` and `SybaseError::cancelled` map to `QueryCancelled(57014, false)`, severity `>= 20` and all `io::Error` values map to `ConnectionFailure(08006, true)`, and fallback errors map to `Operational(HY000, false)` [^sybase-errors].
  - `vertebra-mongodb`: codes `13|18` -> `AuthFailure(false)`, `11000|11001|12582` -> `DuplicateKey(false)`, `50|11601|11602` -> `Cancelled(false)`, `112` -> `WriteConflict(true)`, `26` -> `NotFound(false)`, `115|303` -> `NotSupported(false)`, `2|9|14|59` -> `Programming(false)`, `TransientTransactionError` label -> `WriteConflict(true)`, and remaining errors -> `Operational(false)` [^mongo-error].
  - `vertebra-postgres`: `PostgresError::server` requires an exact 5-byte ASCII alphanumeric SQLSTATE. SQLSTATE maps `40001|40P01` -> `SerializationFailure`, `57014` -> `QueryCancelled(false)`, `28000|28P01` -> `Database`, `08P01|26000` -> `Programming`, `0A*` -> `NotSupported`, `08*` -> `ConnectionFailure`, `22*` -> `Data`, `23*` -> `Integrity`, `42*` -> `Programming`, `53*|57P*` -> `Operational`, and others -> `Database`; `is_transient` is true for `Transport`, `PoolExhausted`, `40001`, `40P01`, `08*` (excluding `08P01`), `53300`, and `57P*` (`Protocol` propagates `false`) [^pg-errors].

## External Runtime, Protocol, and Vendor Constraints

- **Upstream `rustls 0.23.49` PQ bugs and FIPS rule**:
  - `DEFAULT_KX_GROUPS` in `rustls-0.23.49/src/crypto/aws_lc_rs/mod.rs` is `[X25519MLKEM768, SECP384R1, X25519, SECP256R1]` and excludes `SECP384R1MLKEM1024` [^cargo-lock].
  - Upstream `NamedGroup::post_quantum_secure(&self)` in `rustls-0.23.49/src/msgs/enums.rs` omits `Self::secp384r1MLKEM1024`, even though `NamedGroup::rank()` in the same file ranks `secp384r1MLKEM1024` at `0` alongside the other post-quantum groups.
  - `SECP384R1MLKEM1024` pairs `SECP384R1` with `MLKEM1024` using `post_quantum_first: false` (`rustls-0.23.49/src/crypto/aws_lc_rs/pq/mod.rs`). Under `Hybrid::fips()` (`rustls-0.23.49/src/crypto/aws_lc_rs/pq/hybrid.rs`), FIPS status checks `classical.fips()` whenever `post_quantum_first` is `false`.
- **Upstream `mongodb 3.11.0` and `bson 3.1.0`**: `Cargo.lock` pins `mongodb = "=3.11.0"` (`rustls-tls-aws-lc`, `dns-resolver`, `compat-3-3-0`, `bson-3`) and `bson = "=3.1.0"` [^cargo-lock]. `mongodb 3.11.0` constructs `rustls::ClientConfig` internally without protocol or key-exchange hooks, so `tls_profile="strict"` is rejected, and `tls_allow_invalid_hostnames=True` is unsupported under `rustls` [^mongo-config]. BSON limits objects to `16 MiB` and nesting depth to `128`, and BSON `DateTime` truncates Python `datetime` microseconds to milliseconds [^mongo-bson-encode].
- **Upstream `justybase-db2 = "=0.1.0-alpha.3"`**: `vertebra-db2` rejects explicit port `50000` with TLS because upstream `justybase-db2` rewrites `50000` to `50001` under `use_ssl`, and `justybase-db2` remains the sole transitive source of `ring 0.17.14` in `src/rs/Cargo.lock` [^cargo-lock] [^db2-config].
- **Spanner service limits**: `MAX_MUTATION_CELLS_PER_BATCH = 80_000`, and `SpannerReadWriteTx` sets `max_decoding_message_size(usize::MAX)` on `tonic` [^spanner-client] [^spanner-rw-tx].
- **BigQuery Storage Write limit**: `MAX_APPEND_ROWS_CHUNK_BYTES = 9 MiB` with `APPEND_ROWS_FRAME_HEADROOM_BYTES = 64 KiB` [^bq-arrow].
- **Databricks API and Thrift limits**: Statement Execution REST v2.0 limits `INLINE` payloads to `25 MiB` (`26_214_400` bytes) and `wait_timeout` to `0` or `5..=50` seconds [^dbx-rest-models]. Thrift `TBinaryProtocol` uses `VERSION_1 = 0x8001_0000`, `MAX_THRIFT_DEPTH = 64`, and `MAX_THRIFT_FRAME_BYTES = 256 MiB` [^dbx-thrift-proto].
- **RESP protocol limits**: `CLUSTER_SLOTS_COUNT = 16_384` (slots `< 16384` on `MOVED`/`ASK`) and `MAX_RESP_DEPTH = 128` [^resp-cluster] [^resp-lib] [^resp-codec].
- **Sybase TDS 5.0 wire limits**: Fixed login record length is `568` bytes (`write_padded` rejects fields exceeding fixed widths); authentication supports `ENCRYPT3` (`30`) and `ENCRYPT4` (`35`) with cipher suite `1` (`RSA-OAEP-SHA1`) and PKCS#1 RSA PEM only (`PKCS#8`, `ENCRYPT` `1`, and `ENCRYPT2` `14` are rejected); `MAX_SYBASE_NUMERIC_PRECISION = 38`; `BIGDATETIME` spans `31_622_400_000_000..=315_569_519_999_999_999` [^sybase-login] [^sybase-auth] [^sybase-numeric] [^sybase-temporal].
- **PostgreSQL wire and auth limits**: `MAX_BACKEND_FRAME_LENGTH = 16 MiB`, `MAX_SCRAM_ITERATIONS = 100_000` (KerberosV5/SCM/GSS/SSPI rejected), `MAX_VARIABLE_CANCEL_SECRET_BYTES = 256`, `MAX_CHANNEL_BYTES = 63`, ASCII savepoint identifiers `^[A-Za-z_][A-Za-z0-9_]{0,62}$`, `DATE` `-2_451_545..=2_147_483_493` days, `TIME` `0..=86_400_000_000` us, `TIMESTAMP` `-211_813_488_000_000_000..=9_223_371_331_200_000_000` us, and `tls_server_end_point` lacks hash definitions for Ed25519/Ed448 certificate signature OIDs [^pg-protocol] [^pg-auth] [^pg-cancel] [^pg-notify] [^pg-lib] [^pg-codecs-temporal] [^pg-binding].

## Audit Scope and Open Questions

- **Skipped subtrees**: `src/rs/vertebra-postgres/src/replication/`, `tests/`, `benches/`, `mysql`, `oracle`, and non-inherited `vertebra-resp` command handlers (`py_commands.rs` and `streams.rs`) remain outside the full crate-wide audit (`duckdb`, `sqlite`, and `mssql` entries above cover recent driver fixes only). PyO3 glue files sampled rather than read line by line are omitted from findings above.
- **Open questions**:
  - Should `vertebra-spanner` (`get_admin_client()` and gRPC channels) and `vertebra-bigquery` (Storage Read/Write gRPC clients) wire `ca_pem` and `TlsProfile::Strict` beyond the REST paths?

## Related Context

- [Database Driver Limitations](database-driver-limitations.md)
- [PostgreSQL Native Driver Limitations](postgres-limitations.md)
- [Redis Native Driver Limitations](redis-limitations.md)
- [Valkey Native Driver Limitations](valkey-limitations.md)
- [GCP BigQuery and Spanner Drivers](gcp-bigquery-and-spanner-drivers.md)

[^cargo-toml]: `src/rs/Cargo.toml`: Workspace `rustls` `aws_lc_rs` feature and dependency pins.
[^cargo-lock]: `src/rs/Cargo.lock`: Pinned `rustls 0.23.49`, `aws-lc-rs 1.20.0`, `mongodb 3.11.0`, `bson 3.1.0`, and `justybase-db2 0.1.0-alpha.3`.
[^core-tls]: `src/rs/vertebra-core/src/tls.rs::TlsProfile`: `TlsProfile` protocol versions and `Strict` key exchange groups.
[^spanner-client]: `src/rs/vertebra-spanner/src/client.rs::validate_spanner_config`: Spanner channel pool, admin endpoint derivation, DDL polling, and `ca_pem` scoping.
[^spanner-rw-tx]: `src/rs/vertebra-spanner/src/rw_tx.rs::SpannerReadWriteTx`: Spanner read-write transaction channel, precommit retries, and `PartialResultDecoder`.
[^spanner-cursor]: `src/rs/vertebra-spanner/src/cursor.rs::classify_statement_uncached`: Spanner statement classification and DML-only `executemany`.
[^spanner-arrow]: `src/rs/vertebra-spanner/src/arrow_ipc.rs::SpannerColumnEncoder`: Spanner Arrow cell cap and rejected types.
[^spanner-codec]: `src/rs/vertebra-spanner/src/codec.rs::SpannerTypeCode`: Spanner type decoding, Spangres placeholder rewriting, and value widening.
[^spanner-errors]: `src/rs/vertebra-spanner/src/errors.rs::SpannerError`: Spanner gRPC code and transient error classification.
[^bq-client]: `src/rs/vertebra-bigquery/src/client.rs::collect_query_response_pages`: BigQuery REST pool, gRPC caching, polling loop, `ca_pem` scope, and append retry limits.
[^bq-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs::run_executemany_jobs`: BigQuery sequential `executemany` job execution.
[^bq-arrow]: `src/rs/vertebra-bigquery/src/arrow_ipc.rs::ArrowAppendPlan`: BigQuery `9 MiB` append chunking, dictionary check, and zero-row batch skipping.
[^bq-codec]: `src/rs/vertebra-bigquery/src/codec.rs::requires_jobs_insert_sql`: BigQuery strict cell decoding, script promotion, compression validation, and nested parameter handling.
[^bq-errors]: `src/rs/vertebra-bigquery/src/errors.rs::BigQueryError`: BigQuery canonical status, row error, and transient mapping.
[^dbx-client]: `src/rs/vertebra-databricks/src/client.rs::WorkspaceTls`: Databricks dual REST and Thrift transport selection, workspace mTLS, and TLS profile enforcement.
[^dbx-rest-client]: `src/rs/vertebra-databricks/src/rest_client.rs`: Databricks REST redirect policy, backoff, compression, and inline fallback.
[^dbx-rest-models]: `src/rs/vertebra-databricks/src/rest_models.rs::MAX_INLINE_BYTES`: Databricks REST inline payload cap, `wait_timeout` bounds, and row decoding.
[^dbx-rest-results]: `src/rs/vertebra-databricks/src/rest_results.rs::get_chunk`: Databricks REST expired presigned URL refresh path.
[^dbx-download]: `src/rs/vertebra-databricks/src/download.rs::PresignedDownloader`: Databricks presigned download prefetch, redirect cap, and header stripping.
[^dbx-thrift-client]: `src/rs/vertebra-databricks/src/thrift_client.rs::ThriftHttpClient`: Databricks Thrift polling, fetch size, and cancel timeout.
[^dbx-thrift-fetch]: `src/rs/vertebra-databricks/src/thrift_fetch.rs`: Databricks Thrift Cloud Fetch presigned link refresh and download handling.
[^dbx-thrift-proto]: `src/rs/vertebra-databricks/src/thrift_proto.rs::MAX_THRIFT_FRAME_BYTES`: Databricks `TBinaryProtocol` depth, frame cap, and checked `i32` length bounds.
[^dbx-token]: `src/rs/vertebra-databricks/src/token.rs::DEFAULT_CALLBACK_CACHE_TTL`: Databricks token callback cache TTL and expiry margin.
[^dbx-arrow]: `src/rs/vertebra-databricks/src/arrow_ipc.rs::arrow_schema_from_columns`: Databricks Arrow SHM limits, `LZ4_FRAME` compression, and schema mapping.
[^dbx-arrow-rows]: `src/rs/vertebra-databricks/src/arrow_rows.rs::arrow_cell_to_value`: Databricks Arrow cell conversion limits and `UInt64` stringification.
[^dbx-codec]: `src/rs/vertebra-databricks/src/codec.rs::rewrite_positional_params_for_rest`: Databricks positional and named parameter rewriting checks.
[^dbx-errors]: `src/rs/vertebra-databricks/src/errors.rs::DatabricksError`: Databricks secret redaction, SQLSTATE precedence, and Thrift fallback mapping.
[^resp-lib]: `src/rs/vertebra-resp/src/lib.rs::ensure_rustls_provider`: Shared RESP `aws-lc-rs` provider installer and Cluster redirect parser.
[^resp-config]: `src/rs/vertebra-resp/src/config.rs::InsecureServerCertVerifier`: Shared RESP TLS profile validation, `RedisBuildOptions`, and URL checks.
[^resp-transport]: `src/rs/vertebra-resp/src/transport.rs::effective_read_timeout`: RESP blocking command read timeout handling.
[^resp-codec]: `src/rs/vertebra-resp/src/codec.rs::MAX_RESP_DEPTH`: RESP nesting depth cap.
[^resp-client]: `src/rs/vertebra-resp/src/client/engine.rs::checkout_connection`: RESP semaphore-bounded `pool_max_size` checkout and cluster redirection retry loop.
[^resp-cluster]: `src/rs/vertebra-resp/src/cluster.rs::CLUSTER_SLOTS_COUNT`: RESP `16,384` cluster hash slots.
[^resp-pubsub]: `src/rs/vertebra-resp/src/pubsub.rs::MAX_PUBSUB_MESSAGES`: RESP pub/sub queue caps and subscribe confirmation timeout.
[^resp-tracking]: `src/rs/vertebra-resp/src/tracking.rs::MAX_INVALIDATION_EVENTS`: RESP client-side tracking invalidation buffer cap.
[^resp-error]: `src/rs/vertebra-resp/src/error.rs::RespError`: RESP error classification and optional `sqlstate`/`vendor_code` metadata.
[^redis-py-client]: `src/rs/vertebra-resp/src/py_commands.rs::validate_set_options`: Shared RESP `SET` option mutual-exclusion check.
[^valkey-config]: `src/rs/vertebra-valkey/src/config.rs::ValkeyClientConfig`: Valkey client defaults and mTLS configuration surface.
[^valkey-pubsub]: `src/rs/vertebra-resp/src/pubsub.rs::drain_messages`: Shared RESP pub/sub `drain_messages` default batch size.
[^db2-config]: `src/rs/vertebra-db2/src/config.rs::parse_tls_profile`: Db2 defaults, port `50000` TLS rejection, strict profile rejection, and GSSAPI pool cap.
[^db2-transport]: `src/rs/vertebra-db2/src/transport.rs::Db2CancelHandle`: Db2 cancel handle and `rustls` provider installation.
[^db2-secrets]: `src/rs/vertebra-db2/src/secrets.rs::TempSecretFile`: Db2 zeroized temporary secret files and empty token rejection.
[^db2-pool]: `src/rs/vertebra-db2/src/pool.rs::Db2PoolCore`: Db2 pool sizing and acquire timeout.
[^db2-broker]: `src/rs/vertebra-db2/src/broker.rs::Db2BrokerBackend`: Db2 broker cancel registry and LOB/scalar RPC mapping.
[^db2-streaming]: `src/rs/vertebra-db2/src/streaming.rs::open_arrow_batch_stream`: Db2 bounded Arrow and LOB channels and early-drop poisoning.
[^db2-arrow]: `src/rs/vertebra-db2/src/arrow_export.rs::sql_type_to_arrow`: Db2 Arrow SHM defaults, `Decimal128` mapping, `Utf8` widening, and rejected LOB export.
[^db2-codecs]: `src/rs/vertebra-db2/src/codecs.rs::cell_from_upstream`: Db2 `ProgressiveLobReference` rejection and timestamp truncation.
[^db2-conn]: `src/rs/vertebra-db2/src/connection.rs::validate_identifier`: Db2 ASCII identifier validation.
[^db2-runner]: `src/rs/vertebra-db2/src/runner.rs::Db2StatementRunner`: Db2 statement runner and progressive LOB materialization.
[^db2-errors]: `src/rs/vertebra-db2/src/errors.rs::classify_sqlstate`: Db2 SQLCODE, SQLSTATE, and pool error mapping.
[^sybase-config]: `src/rs/vertebra-sybase/src/config.rs::SybasePasswordEncryption`: Sybase defaults and password encryption modes.
[^sybase-tls]: `src/rs/vertebra-sybase/src/tls.rs::EncryptOnlyVerifier`: Sybase TLS verifiers and mTLS requirements.
[^sybase-broker]: `src/rs/vertebra-sybase/src/broker.rs::SybaseBrokerBackend`: Sybase bounded `SybaseBrokerPool` and broker RPC backend.
[^sybase-session]: `src/rs/vertebra-sybase/src/session.rs::RetryPlain`: Sybase bootstrap SQL, opt-in `allow_plaintext_login` `Auto` retry, and database name validation.
[^sybase-exec]: `src/rs/vertebra-sybase/src/exec.rs::send_attention_and_drain`: Sybase attention cancel flow for timeouts and explicit cancels.
[^sybase-stmt-cache]: `src/rs/vertebra-sybase/src/stmt_cache.rs`: Sybase dynamic statement cache naming and disable switch.
[^sybase-packet]: `src/rs/vertebra-sybase/src/tds/packet.rs::DEFAULT_MAX_MESSAGE_BYTES`: Sybase TDS packet clamping and message size cap.
[^sybase-login]: `src/rs/vertebra-sybase/src/tds/login.rs::TDS_LOGIN_RECORD_LEN`: Sybase fixed TDS 5.0 login record field lengths.
[^sybase-auth]: `src/rs/vertebra-sybase/src/tds/auth.rs`: Sybase `ENCRYPT3`/`ENCRYPT4` RSA-OAEP-SHA1 authentication limits.
[^sybase-arrow]: `src/rs/vertebra-sybase/src/arrow_export.rs::rescale_decimal`: Sybase Arrow SHM defaults and checked exact decimal rescale.
[^sybase-numeric]: `src/rs/vertebra-sybase/src/codecs/numeric.rs::MAX_SYBASE_NUMERIC_PRECISION`: Sybase numeric precision cap.
[^sybase-temporal]: `src/rs/vertebra-sybase/src/codecs/temporal.rs`: Sybase `BIGDATETIME` bounds.
[^sybase-errors]: `src/rs/vertebra-sybase/src/errors.rs::is_fatal_severity`: Sybase severity, msgno, and transient `QueryCancelled` mapping.
[^mongo-config]: `src/rs/vertebra-mongodb/src/config.rs::build_client_options`: MongoDB config validation, GSSAPI feature gating, DocumentDB defaults, and TLS limits.
[^mongo-tls-ca]: `src/rs/vertebra-mongodb/src/tls_ca.rs::TempCaFile`: MongoDB zeroized temporary CA PEM file.
[^mongo-engine]: `src/rs/vertebra-mongodb/src/engine.rs::MongoEngine`: MongoDB `socket_timeout_ms` enforcement and immediate shutdown behavior.
[^mongo-cursor]: `src/rs/vertebra-mongodb/src/cursor.rs::DEFAULT_CURSOR_BATCH_DOCS`: MongoDB cursor batching and Arrow schema inference buffering.
[^mongo-oidc]: `src/rs/vertebra-mongodb/src/oidc.rs`: MongoDB machine-only OIDC callback execution.
[^mongo-arrow]: `src/rs/vertebra-mongodb/src/arrow_export.rs::DEFAULT_ARROW_BATCH_ROWS`: MongoDB Arrow SHM defaults and exact `Int64`-to-`Float64` range check.
[^mongo-arrow-schema]: `src/rs/vertebra-mongodb/src/arrow_schema.rs`: MongoDB eight-type Arrow export surface and dotted field traversal.
[^mongo-bson-decode]: `src/rs/vertebra-mongodb/src/bson_decode.rs`: MongoDB `DbPointer` rejection and UUID representation limits.
[^mongo-bson-encode]: `src/rs/vertebra-mongodb/src/bson_encode.rs::MAX_BSON_NESTING_DEPTH`: MongoDB `16 MiB` size cap, `128` depth cap, and Python type coercion limits.
[^mongo-py-args]: `src/rs/vertebra-mongodb/src/py_client_args.rs`: MongoDB runtime AWS RDS CA PEM lookup.
[^mongo-py-async]: `src/rs/vertebra-mongodb/src/py_async_client.rs::AsyncMongoDBClient`: MongoDB async client exposed method surface.
[^mongo-py-sync]: `src/rs/vertebra-mongodb/src/py_sync_client.rs::SyncMongoDBClient`: MongoDB sync client exposed method surface.
[^mongo-error]: `src/rs/vertebra-mongodb/src/error.rs`: MongoDB URI redaction, code mapping, aggregated bulk write errors, and `sqlstate=None`.
[^pg-lib]: `src/rs/vertebra-postgres/src/lib.rs::parse_postgres_broker_dsn`: PostgreSQL broker DSN `verify-full` `sslmode` default and savepoint identifier check.
[^pg-config]: `src/rs/vertebra-postgres/src/config.rs::RawPostgresOptions`: PostgreSQL option defaults, strict TLS rejection, and unix socket constraints.
[^pg-tls]: `src/rs/vertebra-postgres/src/tls.rs`: PostgreSQL TLS profile forwarding, `ca_pem` gating, and strict channel binding enforcement.
[^pg-protocol]: `src/rs/vertebra-postgres/src/protocol.rs::MAX_BACKEND_FRAME_LENGTH`: PostgreSQL `16 MiB` backend frame limit.
[^pg-auth]: `src/rs/vertebra-postgres/src/auth.rs::MAX_SCRAM_ITERATIONS`: PostgreSQL SCRAM iteration cap and rejected legacy auth mechanisms.
[^pg-binding]: `src/rs/vertebra-postgres/src/binding.rs::UnsupportedAuth`: PostgreSQL `tls_server_end_point` Ed25519/Ed448 rejection.
[^pg-cancel]: `src/rs/vertebra-postgres/src/cancel.rs::MAX_VARIABLE_CANCEL_SECRET_BYTES`: PostgreSQL variable cancel secret size limit.
[^pg-pool]: `src/rs/vertebra-postgres/src/pool.rs::PostgresPoolOptions`: PostgreSQL pool sizing and timeout defaults.
[^pg-pipeline]: `src/rs/vertebra-postgres/src/pipeline.rs::PipelineLimits`: PostgreSQL pipeline operation and byte limits.
[^pg-pipeline-guard]: `src/rs/vertebra-postgres/src/pipeline_guard.rs`: PostgreSQL pipeline transaction and `COPY` statement blocklist.
[^pg-statements]: `src/rs/vertebra-postgres/src/statements.rs::PoolerMode`: PostgreSQL statement cache behavior across pooler modes.
[^pg-notify]: `src/rs/vertebra-postgres/src/notifications.rs::PostgresListener`: PostgreSQL listener queue caps, channel length, and pooler restrictions.
[^pg-alloydb]: `src/rs/vertebra-postgres/src/cloud/alloydb.rs::ALLOYDB_SERVER_PORT`: PostgreSQL AlloyDB `v1beta`/`v1alpha` fallback and certificate duration.
[^pg-keys]: `src/rs/vertebra-postgres/src/cloud/keys.rs`: PostgreSQL cloud ephemeral 2048-bit RSA keypair generation.
[^pg-material]: `src/rs/vertebra-postgres/src/cloud/material.rs::MATERIAL_REFRESH_LEAD_MS`: PostgreSQL cloud material refresh lead and admin endpoint limits.
[^pg-copy-binary]: `src/rs/vertebra-postgres/src/copy/binary.rs::DEFAULT_MAX_COPY_ROW_BYTES`: PostgreSQL binary `COPY` row, field, extension, and flag restrictions.
[^pg-copy-in]: `src/rs/vertebra-postgres/src/copy/copy_in.rs::write_arrow_input`: PostgreSQL Arrow `COPY` import channel bound.
[^pg-codecs-mod]: `src/rs/vertebra-postgres/src/codecs/mod.rs::DEFAULT_MAX_FIELD_BYTES`: PostgreSQL codec field byte and nesting depth caps.
[^pg-codecs-array]: `src/rs/vertebra-postgres/src/codecs/array.rs::MAX_ARRAY_DIMS`: PostgreSQL 6-dimension array cap.
[^pg-codecs-json]: `src/rs/vertebra-postgres/src/codecs/json.rs`: PostgreSQL JSONB null escape rejection.
[^pg-codecs-numeric]: `src/rs/vertebra-postgres/src/codecs/numeric.rs::MAX_NUMERIC_DIGITS`: PostgreSQL numeric scale and digit caps.
[^pg-codecs-temporal]: `src/rs/vertebra-postgres/src/codecs/temporal.rs`: PostgreSQL temporal wire bounds.
[^pg-types]: `src/rs/vertebra-postgres/src/types.rs::MAX_DOMAIN_DEPTH`: PostgreSQL domain depth and type discovery bounds.
[^pg-arrow-schema]: `src/rs/vertebra-postgres/src/arrow/schema.rs::MAX_PGVECTOR_ARROW_DIM`: PostgreSQL Arrow export batch limits, pgvector cap, and binary rejections.
[^pg-arrow-writer]: `src/rs/vertebra-postgres/src/arrow/ipc_writer.rs`: PostgreSQL Arrow SHM prefix.
[^pg-arrow-import]: `src/rs/vertebra-postgres/src/arrow/import/plan.rs::MAX_ARROW_COPY_CALL_BYTES`: PostgreSQL Arrow `COPY` call and batch byte caps.
[^pg-deadline]: `src/rs/vertebra-postgres/src/session/deadline.rs::CommandBudget`: PostgreSQL command deadline validation.
[^pg-errors]: `src/rs/vertebra-postgres/src/errors.rs::postgres_error_to_py`: PostgreSQL Rust-to-Python exception mapping and transient propagation.
[^duckdb-inner]: `src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner`: DuckDB pool execution, `ColumnHint` `Uuid`/`TimestampTz` hints, and `httpfs` bootstrap.
[^duckdb-values]: `src/rs/vertebra-duckdb/src/values.rs::duck_value_to_py_with_types`: DuckDB `Timestamp` and nested Python value conversion.
[^sqlite-config]: `src/rs/vertebra-sqlite/src/config.rs::SqliteClientConfig`: SQLite shared and isolated in-memory URI classification.
[^sqlite-worker]: `src/rs/vertebra-sqlite/src/worker.rs::SqlitePool`: SQLite worker pool, shared-memory readers, and `clear_bindings` on interrupt.
[^mssql-client]: `src/rs/vertebra-mssql/src/client.rs::MssqlClient`: MSSQL client `reset_session` and session lifecycle.
[^mssql-config]: `src/rs/vertebra-mssql/src/config.rs::MssqlClientConfig`: MSSQL `ca_pem` and `server_ca_pem` TLS configuration.
[^mssql-cursor]: `src/rs/vertebra-mssql/src/cursor.rs`: MSSQL cursor `nextset` multi-result-set stepping.
[^mssql-transport]: `src/rs/vertebra-mssql/src/transport.rs::ResettableTdsStream`: MSSQL TDS `RESETCONNECTION` packet flag wrapper.
[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs::block_on_db`: Sync future bridge via `block_on_db` and `EPERM` `ShmRegion::create_in_process` fallback.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan`: ABA-safe cached `StructHydrationPlan` and opt-in `PyList` column names.
[^db-wire-encode]: `src/rs/vertebra-db/src/wire_encode.rs::WireQuery`: Monomorphized `WireQuery` shared across Rust SQL crates and DataFusion.
[^gcp-live-tests]: `src/py/tests/integration/db/test_gcp_cloud_db_live.py`: Opt-in live GCP Spangres `SEARCH`/`CYCLE` xfail and emulator `lazy_begin` tests.
