---
type: Guide
title: GCP BigQuery & Spanner Native Drivers
description: Standalone free-threaded PyO3 BigQuery and Spanner driver crates, zero-copy VTBARROW and AppendRows framing, Google Cloud Workload Identity Federation, FarmHash shard hashing, shared multicloud ObjectStoreStaging, and adapter ToolProvider contracts.
status: stable
tags:
  - domains
  - database
  - bigquery
  - spanner
  - gcp
  - arrow
  - shm
generated:
  by: flow/0.26.0
  at: "2026-11-07T03:55:00Z"
verified:
  - by: agent:bb-executor
    at: "2026-12-23T17:12:00Z"
    commit: "8bfee76b0"
  - by: agent:flow-executor
    at: "2026-12-06T19:35:00Z"
    commit: 5f5ca22b
  - by: agent:flow-executor
    at: "2026-11-17T01:22:00Z"
    commit: 5a833832
  - by: agent:flow-completion
    at: "2026-11-14T21:38:00Z"
    commit: c526639f
  - by: agent:flow-executor
    at: "2026-11-13T05:25:00Z"
    commit: 93d7fb1f
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: src-vertebra-core-src-gcp-auth-rs
    resource: repo:crates/vertebra-core/src/gcp_auth/mod.rs
    title: Shared GcpTokenCache, ProxyPolicy, ExternalAccount WIF, and GcloudCli ADC provider
  - id: src-vertebra-db-src-gcp-rs
    resource: repo:crates/vertebra-db/src/gcp.rs
    title: Optional gcp feature credential adapter and error classification
  - id: src-vertebra-db-src-py-async-rs
    resource: repo:crates/vertebra-db/src/py_async.rs
    title: 5-argument spawn_rust_db_task_with_attr and ShmCapsule bridge
  - id: src-vertebra-py-src-errors-rs
    resource: repo:crates/vertebra-py/src/errors.rs
    title: Multi-base BigQueryError and SpannerError exception definitions
  - id: src-vertebra-bigquery-src-lib-rs
    resource: repo:crates/vertebra-bigquery/src/lib.rs
    title: gil_used = false PyO3 vertebra.db.adapters.bigquery._native extension entrypoint
  - id: src-vertebra-bigquery-src-client-rs
    resource: repo:crates/vertebra-bigquery/src/client.rs
    title: BigQuery REST v2 and Storage Read/Write v1 client
  - id: src-vertebra-bigquery-src-errors-rs
    resource: repo:crates/vertebra-bigquery/src/errors.rs
    title: PyOnceLock BigQueryError and BigQueryRowError exception bridge
  - id: src-vertebra-bigquery-src-arrow-ipc-rs
    resource: repo:crates/vertebra-bigquery/src/arrow_ipc.rs
    title: Unregistered VTBARROW writers and zero-copy ArrowAppendPlan framing
  - id: src-vertebra-bigquery-src-codec-rs
    resource: repo:crates/vertebra-bigquery/src/codec.rs
    title: BigQueryWriteMode, GoogleSQL parameters, and REST error checks
  - id: src-vertebra-spanner-src-lib-rs
    resource: repo:crates/vertebra-spanner/src/lib.rs
    title: gil_used = false PyO3 vertebra.db.adapters.spanner._native extension entrypoint
  - id: src-vertebra-spanner-src-py-client-rs
    resource: repo:crates/vertebra-spanner/src/py_client.rs
    title: PyO3 SyncSpannerClient, AsyncSpannerClient, and read-write transaction bindings
  - id: src-vertebra-spanner-src-client-rs
    resource: repo:crates/vertebra-spanner/src/client.rs
    title: Multiplexed Spanner gRPC client and REST DatabaseAdmin DDL LROs
  - id: src-vertebra-spanner-src-rw-tx-rs
    resource: repo:crates/vertebra-spanner/src/rw_tx.rs
    title: Stateful interactive SpannerReadWriteTx session handle
  - id: src-vertebra-spanner-src-errors-rs
    resource: repo:crates/vertebra-spanner/src/errors.rs
    title: PyOnceLock SpannerError and SpannerAbortedError exception bridge
  - id: src-vertebra-spanner-src-arrow-ipc-rs
    resource: repo:crates/vertebra-spanner/src/arrow_ipc.rs
    title: VTBARROW and Arrow IPC decoding and Arrow-to-Mutation columnar encoders
  - id: src-vertebra-spanner-src-codec-rs
    resource: repo:crates/vertebra-spanner/src/codec.rs
    title: SpannerDialect, mutations, staleness bounds, and Spangres placeholders
  - id: src-db-staging-py
    resource: repo:python/vertebra/db/staging.py
    title: Shared multicloud ObjectStoreStaging cursor serialization and URI resolution
  - id: src-db-driver-common-py
    resource: repo:python/vertebra/db/driver/_common.py::hydrate_query_rows
    title: Shared row hydration, MUTATING_VERBS, and leading_verb SQL tool helpers
  - id: src-db-driver-async-py
    resource: repo:python/vertebra/db/driver/_async.py::select_rows
    title: Shared async and threaded sync select_rows helper
  - id: src-db-arrow-py
    resource: repo:python/vertebra/db/arrow.py::ArrowStreamView
    title: ArrowStreamView and ArrowArrayView capsule proxies
  - id: src-db-bigquery-embeddings-py
    resource: repo:python/vertebra/db/driver/vector_pushdown.py::extract_vector
    title: BigQuery VERTEX_TASK_TYPES and extract_vector embedding helpers
  - id: src-db-spanner-embeddings-py
    resource: repo:python/vertebra/db/driver/vector_pushdown.py::extract_vector
    title: Spanner VERTEX_TASK_TYPES and extract_vector embedding helpers
  - id: src-db-bigquery-base-py
    resource: repo:python/vertebra/db/adapters/bigquery/driver.py::_BigQueryDriverBase
    title: Shared no-I/O base class for SyncBigQueryDriver and AsyncBigQueryDriver
  - id: src-db-bigquery-init-py
    resource: repo:python/vertebra/db/adapters/bigquery/__init__.py
    title: BigQueryConfig, BigQueryCore, and Sync/AsyncBigQueryDriver exports
  - id: src-db-bigquery-object-tables-py
    resource: repo:python/vertebra/db/adapters/bigquery/object_tables.py
    title: ObjectRef, ObjectTableConfig, and presigned reference hydration helpers
  - id: src-db-bigquery-tools-py
    resource: repo:python/vertebra/db/adapters/bigquery/tools.py
    title: BigQueryToolProvider operations and billing-cap enforcement
  - id: src-db-spanner-base-py
    resource: repo:python/vertebra/db/adapters/spanner/driver.py::_SpannerDriverBase
    title: Shared no-I/O base class for SyncSpannerDriver and AsyncSpannerDriver
  - id: src-db-spanner-init-py
    resource: repo:python/vertebra/db/adapters/spanner/__init__.py
    title: SpannerConfig, SpannerCore, and Sync/AsyncSpannerDriver exports
  - id: src-db-spanner-mutations-py
    resource: repo:python/vertebra/db/adapters/spanner/mutations.py
    title: Mutation, MutationGroup, and StalenessBound structs
  - id: src-db-spanner-transactions-py
    resource: repo:python/vertebra/db/adapters/spanner/transactions.py
    title: Sync/AsyncSpannerSnapshot and interactive Sync/AsyncSpannerTransaction contexts
  - id: src-db-spanner-farmhash-py
    resource: repo:python/vertebra/db/adapters/spanner/farmhash.py::farm_fingerprint64
    title: Single pure-Python Google FarmHash Fingerprint64 implementation
  - id: src-db-spanner-queue-schema-py
    resource: repo:python/vertebra/db/adapters/spanner/_queue_schema.py::SPANNER_QUEUE_STORE_DDL_GOOGLESQL
    title: Spanner queue DDL statements for GoogleSQL and Spangres dialects
  - id: src-db-spanner-queue-sql-py
    resource: repo:python/vertebra/db/adapters/spanner/_queue_sql.py::render_spanner_sql
    title: Spanner queue SQL builders, dialect template compilation, and row/payload codecs
  - id: src-db-spanner-queue-py
    resource: repo:python/vertebra/db/adapters/spanner/queue.py
    title: SyncSpannerQueueStore, AsyncSpannerQueueStore, and FarmHash compute_spanner_shard_id
  - id: src-db-spanner-tools-py
    resource: repo:python/vertebra/db/adapters/spanner/tools.py
    title: SpannerToolProvider operations and staleness snapshot policies
  - id: src-typing-public-py
    resource: repo:python/vertebra/typing.py
    title: Neutral ToolProvider protocol and ToolPolicyError exception
  - id: src-rs-cargo-toml
    resource: repo:Cargo.toml
    title: Pinned workspace crate versions for google-cloud-bigquery, google-cloud-spanner, and tonic
  - id: src-db-bigquery-pipeline-py
    resource: repo:python/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryPipeline
    title: SyncBigQueryPipeline and AsyncBigQueryPipeline FIFO operation batching
  - id: src-db-spanner-pipeline-py
    resource: repo:python/vertebra/db/adapters/spanner/pipeline.py::SyncSpannerPipeline
    title: SyncSpannerPipeline and AsyncSpannerPipeline with contiguous DML coalescing
  - id: src-vertebra-spanner-src-cursor-rs
    resource: repo:crates/vertebra-spanner/src/cursor.rs::statement_kind
    title: Spanner statement classification including CTE DML and lazy_begin cursors
  - id: src-sqlspec-bigquery-driver-py
    resource: repo:python/vertebra/extensions/sqlspec/adapters/bigquery/driver.py::BigQuerySyncDriver
    title: SQLSpec BigQuery sync/async drivers and session-scoped tenant_id settings
  - id: src-sqlspec-spanner-events-py
    resource: repo:python/vertebra/extensions/sqlspec/adapters/spanner/events.py::SpannerEventQueueStore
    title: Spanner event queue DDL and Spangres GoogleSQL OPTIONS rejection
---

# GCP BigQuery & Spanner Native Drivers

<!-- truth: start -->
- **Standalone `gil_used = false` Optional Wheels (`vertebra-bigquery`, `vertebra-spanner`, `vertebra-db/src/gcp.rs`)**: `vertebra-bigquery` (`vertebra.db.adapters.bigquery._native`, `[bigquery]`, `google-cloud-bigquery = "=0.21.0"`, optional `pyo3` feature) and `vertebra-spanner` (`vertebra.db.adapters.spanner._native`, `[spanner]`, `google-cloud-spanner = "=0.36.0"`, `tonic 0.14`) compile as optional PyO3 wheels over `vertebra_db::gcp` (`feature = "gcp"`), keeping `vertebra-py` and default `vertebra-db` free of `google-cloud-*` and `tonic`.
- **Per-Engine Driver Bases, Streaming Storage Read, Jobs/Cancel & Crate Decomposition**: Both `vertebra-bigquery` and `vertebra-spanner` split module registration (`lib.rs`), gRPC/REST transport (`client.rs`), lazy `PyOnceLock` exception resolution (`errors.rs`), Arrow IPC support (`arrow_ipc.rs`, covering validated `LZ4_FRAME`/`ZSTD` per-frame Storage Read decoding, unregistered `VTBARROW` / `AppendRows` framing in BigQuery, and `VTBARROW` / Arrow IPC decoding plus Arrow-to-Mutation encoders in Spanner), and SQL/mutation codecs (`codec.rs`), with `vertebra-spanner/src/py_client.rs` housing PyO3 bindings, `rw_tx.rs` managing interactive `ReadWrite` transactions, and `cursor.rs::statement_kind` classifying `WITH ... INSERT/UPDATE/DELETE` CTE DML as `StatementKind::Dml`. `BigQueryClient` exposes backpressured `read_table_stream` (`BigQueryReadStream` implementing `ArrowStreamSource` over bounded `tokio::sync::mpsc` with `BigQueryReadCancelHandle`, `TableModifiers.snapshot_time`, and per-stream `offset` resume on transient gRPC errors), non-draining `submit_query_job_and_wait -> DestinationTableRef` (polling `jobs.get` without calling `jobs.getQueryResults`), and `cancel_job` (`POST .../jobs/{jobId}/cancel`). On the Python side, `_BigQueryDriverBase` (`bigquery/driver.py`) and `_SpannerDriverBase` (`spanner/driver.py`) hold shared no-I/O members inherited first by `Sync*` and `Async*` drivers; BigQuery exposes `cursor(create_session=...)`, `pipeline(transaction=...)`, `submit_query_job_and_wait(...)`, `cancel_job(...)`, `select_to_arrow(..., snapshot_time_unix_micros=...)` (forwarding to Storage Read and emitting `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` on validated table REST fallback while failing closed on arbitrary SQL), and SQLSpec session-scoped `tenant_id` (`session_enabled=True`); Spanner exposes `cursor(lazy_begin=...)`, `transaction(lazy_begin=...)`, and `pipeline(...)` (`spanner/pipeline.py`) coalescing contiguous DML via `execute_batch_dml`, while SQLSpec Spanner stores reject GoogleSQL `OPTIONS` under `spangres`; and `close()` rolls back active transactions/sessions, calls `client.close()`, and clears `_client`.
- **gRPC TLS Support & Upstream Fail-Closed Gaps (`Refs #538`, `Refs #486`, `Refs #721`)**: Under `google-cloud-bigquery = "=0.21.0"` and `google-cloud-gax 1.16` / `google-cloud-gax-internal 0.7.23`, BigQuery `ca_pem` is wired into both REST v2 (`reqwest::Client`) and Storage Read gRPC (`Read::builder().with_extension(tonic::transport::ClientTlsConfig)` on HTTPS endpoints); however, `google_cloud_bigquery::write::client_builder::ClientBuilder` (`Write::builder()`) omits `with_extension`, and neither `google-cloud-gax-internal` nor `tonic 0.14` accepts a custom `rustls::ClientConfig`, so `storage_write()` fails closed on HTTPS endpoints when `ca_pem` is set and both `storage_read()` and `storage_write()` fail closed under `tls_profile="strict"` with `BigQueryError::InvalidArgument` (preserving REST v2 `tls_profile="strict"`). Similarly, `google-cloud-spanner` (`Spanner::builder()` / `omni::TlsConfig`) and `tonic 0.14` (`ClientTlsConfig`) expose no custom `rustls::ClientConfig` hook, so Spanner `ca_pem` works on non-`googleapis.com` endpoints (`with_omni_tls` / `ClientTlsConfig::ca_certificate` / `DatabaseAdmin` REST) and `TlsProfile::Strict` applies to `DatabaseAdmin` REST fallback while gRPC channels validate HTTPS endpoints and use pinned upstream TLS (`Refs #486`).
- **Workload Identity Federation (`external_account` in `gcp_auth/`), Shared Driver & Embedding Helpers, & Split Spanner Queue Modules**: `GcpTokenCache` (`gcp_auth/cache.rs`) supports `GcpAuthSource::ExternalAccount` (`parse_external_account_json` in `gcp_auth/source.rs`) across file, URL/OIDC, mTLS certificate (`ExternalSubjectTokenSource::Certificate`), and AWS SigV4 (`aws<positive-int>` environments, including `aws1`, `aws2`, etc.) subject token sources with RFC 8693 STS exchange and optional `service_account_impersonation_url`, while rejecting `executable` sources. `db/driver/_common.py` centralizes `hydrate_query_rows`, `MUTATING_VERBS`, and `leading_verb`; `db/driver/_async.py` provides `select_rows`; `db/arrow.py` provides `ArrowStreamView`/`ArrowArrayView`; `bigquery/embeddings.py` and `spanner/embeddings.py` own `extract_vector` and `VERTEX_TASK_TYPES`; and `spanner/farmhash.py::farm_fingerprint64`, `spanner/_queue_schema.py`, and `spanner/_queue_sql.py` own FarmHash and queue DDL/SQL templates.
- **Zero-Copy `ArrowAppendPlan` Framing, Spanner Native Arrow Mutations & 5-Argument Async Drainer**: `ArrowAppendPlan::build` / `ArrowAppendPlan::build_bytes(stream: Bytes, mode: BigQueryWriteMode)` slices schema and record-batch frames zero-copy via `Bytes::slice`, while `ArrowAppendPlan::build_from_ffi` accepts Arrow C Data Interface producers directly (`append_arrow(..., columns=None)`), projects columns, unpacks dictionary columns, and splits batches above `MAX_APPEND_ROWS_CHUNK_BYTES` (`9 MiB`). `SpannerClient::load_from_arrow` encodes Arrow C Data Interface batches directly via `SpannerColumnEncoder` into chunked 20,000-cell write-only `Mutation` commits with zero Python dict/JSON intermediates. Both pair with `spawn_rust_db_task_with_attr` (`_vertebra_bigquery_completion_drainer` / `_vertebra_spanner_completion_drainer`) and `ShmCapsule` (`c"vertebra.ShmCapsule"`).
- **Shared Multicloud `ObjectStoreStaging` (`python/vertebra/db/staging.py`)**: `ObjectStoreStaging` validates targets (`validate_staging_target`, `validate_gcs_uri`, rejecting implicit `memory://` URIs) and streams `ArrowCursor` exports/loads (`write_cursor_sync`/`write_cursor_async`, `read_cursor_sync`/`read_cursor_async`) across `SyncObjectStore`, `AsyncObjectStore`, and `SQLSpecObjectStoreBackend` (`parquet`, `arrow-ipc`, `csv`, `jsonl`), passing native SHM cursors through without extra buffer copies.
<!-- truth: end -->

`vertebra-bigquery` and `vertebra-spanner` implement Vertebra's standalone Rust-native Google Cloud analytical and distributed SQL drivers, integrating with the base contracts in [Database Drivers & Cloud Dialers](database-drivers-and-dialers.md), multicloud [Object Storage](../storage/object-storage.md), and the wheel ownership boundaries recorded in [ADR-004](../../decisions/adr-004-optional-driver-wheels-and-shm-ownership.md).

## Shared GCP Auth (`external_account` WIF), Async Drainer & Exception Bridge

- **Scoped ADC, Workload Identity Federation & Transport Classification (`gcp_auth/`, `gcp.rs`)**: [`GcpTokenCache::from_options(raw_opts, default_scopes)`](../../../../../crates/vertebra-core/src/gcp_auth/cache.rs)[^src-vertebra-core-src-gcp-auth-rs] requires explicit OAuth scopes, evaluates canonical ADC precedence (`explicit options -> ambient ADC file -> ambient env bearer tokens -> GCE metadata server`, ending ambient discovery at `MetadataServer`), applies `ProxyPolicy` to token/IAM endpoints while keeping metadata-server requests direct, and supports `GcpAuthSource::GcloudCli` when explicitly selected (`kill_on_drop(true)`, `GCLOUD_CLI_TIMEOUT = 30s`). For Workload Identity Federation (`"type": "external_account"` or `external_account_json`), `parse_external_account_json` ([`gcp_auth/source.rs`](../../../../../crates/vertebra-core/src/gcp_auth/source.rs)) validates `audience`, `subject_token_type`, `token_url`, `universe_domain`, and optional `service_account_impersonation_url`; retrieves subject tokens from local files, HTTP/HTTPS URLs (`url` + headers, optional `json` `subject_token_field_name`), mTLS certificate configs (`ExternalSubjectTokenSource::Certificate` via `certificate_config_location` or `use_default_certificate_config=true` loading `cert_path`/`key_path`/`trust_chain_path` against an `https://` `token_url`), or AWS IMDS/SigV4 (`is_supported_aws_environment_id` accepting `aws<positive-int>` environments such as `aws1` and `aws2` in [`gcp_auth/aws_subject_token.rs`](../../../../../crates/vertebra-core/src/gcp_auth/aws_subject_token.rs) using [`vertebra-core/src/sigv4.rs`](../../../../../crates/vertebra-core/src/sigv4.rs), rejecting `executable` sources for security reasons); exchanges the subject token via RFC 8693 STS (`ExternalAccountStsRequest` in [`gcp_auth/http.rs`](../../../../../crates/vertebra-core/src/gcp_auth/http.rs)); and optionally mints an impersonated Google access token via IAMCredentials. [`vertebra_db::gcp`](../../../../../crates/vertebra-db/src/gcp.rs)[^src-vertebra-db-src-gcp-rs] adapts `GcpTokenCache` to `google-cloud-auth` `CredentialsProvider` and normalizes HTTP status codes before generic transport fallbacks.
- **5-Argument Completion Drainer & `ShmCapsule` (`py_async.rs`)**: [`spawn_rust_db_task_with_attr(py, fut, map_ok, map_err, attr_name)`](../../../../../crates/vertebra-db/src/py_async.rs)[^src-vertebra-db-src-py-async-rs] registers per-extension `AsyncCompletionQueue` drainers (`_vertebra_bigquery_completion_drainer` and `_vertebra_spanner_completion_drainer`), binds Python `Future.cancel()` to Tokio `AbortHandle`, and pairs with `construct_py_arrow_cursor` (`c"vertebra.ShmCapsule"`) so optional `.so` crates never retain leaked `ShmRegion` entries.
- **Multi-Base Exceptions (`vertebra-py/src/errors.rs`)**: [`vertebra_py::errors`](../../../../../crates/vertebra-py/src/errors.rs)[^src-vertebra-py-src-errors-rs] defines `BigQueryError(GoogleCloudError, DatabaseError)`, `BigQueryRowError(BigQueryError, DataError)`, `SpannerError(GoogleCloudError, DatabaseError)`, and `SpannerAbortedError(SpannerError, SerializationFailure)` (`sqlstate = "40001"`), resolved lazily via `PyOnceLock` in each wheel's `errors.rs` (falling back to standalone types in Rust-only unit tests).

## `vertebra-bigquery` Submodules & Wire Pipeline (`vertebra.db.adapters.bigquery._native`)

[`adapters/bigquery/`](../../../../../python/vertebra/db/adapters/bigquery/__init__.py)[^src-db-bigquery-init-py] (`BigQueryConfig`, `BigQueryCore` delegating row hydration to [`db/driver/_common.py::hydrate_query_rows`](../../../../../python/vertebra/db/driver/_common.py)[^src-db-driver-common-py], [`object_tables.py`](../../../../../python/vertebra/db/adapters/bigquery/object_tables.py)[^src-db-bigquery-object-tables-py] validating `limit > 0`, single-pass `_split_uri_bucket_and_key`, and `(DatabaseError, OSError)` fallback, [`SyncBigQueryPipeline`/`AsyncBigQueryPipeline`](../../../../../python/vertebra/db/adapters/bigquery/driver.py)[^src-db-bigquery-pipeline-py] providing FIFO batching via `driver.pipeline(transaction=...)`, plus [`_BigQueryDriverBase`](../../../../../python/vertebra/db/adapters/bigquery/driver.py)[^src-db-bigquery-base-py] inherited by `SyncBigQueryDriver` / `AsyncBigQueryDriver` in `driver.py` supporting `cursor(..., create_session=False)` to initiate BigQuery sessions cleanly without passing `session_id` alongside `create_session=True`, and `close()` rolling back active sessions and calling `client.close()` before clearing `_client`; in SQLSpec, [`BigQuerySyncDriver` / `BigQueryAsyncDriver`](../../../../../python/vertebra/extensions/sqlspec/adapters/bigquery/driver.py)[^src-sqlspec-bigquery-driver-py] preserve `session_enabled` and `tenant_session_key` and apply session-scoped `DECLARE <key> STRING DEFAULT @tenant_id` / `SET <key> = @tenant_id` when `session_enabled=True`, while keeping `tenant_id` rejected under stateless mode or `dry_run`) wraps the five-module `vertebra-bigquery` crate:

| Module | Key Types & Responsibilities |
|---|---|
| [`lib.rs`](../../../../../crates/vertebra-bigquery/src/lib.rs)[^src-vertebra-bigquery-src-lib-rs] | `#[pymodule(gil_used = false)]` `vertebra.db.adapters.bigquery._native` (optional `pyo3` feature) exposing `SyncBigQueryClient` and `AsyncBigQueryClient` (`query`, `dry_run`, `submit_query_job_and_wait`, `cancel_job`, `read_table_arrow` with optional `snapshot_time_unix_micros`, `append_arrow`, `tls_profile`, `close`, cursor `create_session`) with GIL detachment and `Bytes` buffer extraction. |
| [`client.rs`](../../../../../crates/vertebra-bigquery/src/client.rs)[^src-vertebra-bigquery-src-client-rs] | REST v2 (`jobs.query`, `jobs.getQueryResults`, non-draining `submit_query_job_and_wait` polling `jobs.get`, `cancel_job` via `POST .../jobs/{jobId}/cancel`, URL-encoded via `url::Url`, `jobs.insert` dry-run, `ca_pem` + `tls_profile` on `reqwest::Client`) + Storage Read/Write v1 (`read_table_stream` -> backpressured `BigQueryReadStream` implementing `ArrowStreamSource` with `BigQueryReadCancelHandle`, `TableModifiers.snapshot_time`, and bounded `offset` resume on transient gRPC errors; `read_table_to_shm_arrow_with_options`; `client::Write` `AppendRows` across `Default`, `Committed`, `Pending`, and `Buffered` streams). `BigQueryCore.is_storage_api_fallback_error` falls back to `jobs.query` on `BigQueryError.code in {7, 9, 12, 14}` (emitting `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` for validated table references when `snapshot_time_unix_micros` is set, and failing closed on arbitrary SQL). gRPC TLS (`Refs #538`, `Refs #486`, `Refs #721`): [`google-cloud-bigquery = "=0.21.0"`](../../../../../Cargo.toml)[^src-rs-cargo-toml] wires `ca_pem` into `Read::builder().with_extension(tonic::transport::ClientTlsConfig)` on HTTPS endpoints, while `Write::builder()` omits `with_extension` (failing closed on HTTPS `ca_pem`) and both Storage Read/Write fail closed under `tls_profile="strict"` because `google-cloud-gax`/`tonic` omit custom `rustls::ClientConfig` hooks. |
| [`arrow_ipc.rs`](../../../../../crates/vertebra-bigquery/src/arrow_ipc.rs)[^src-vertebra-bigquery-src-arrow-ipc-rs] | Per-frame Storage Read decoding (`decode_storage_read_schema`, `decode_storage_read_record_batch` validating `LZ4_FRAME`/`ZSTD` `BodyCompression` via `vertebra_db::arrow_ffi::validate_ipc_record_batch` with `arrow-ipc/lz4` and `arrow-ipc/zstd` enabled), streams `ReadRows` batches into unregistered `/vtb-bq-*` `ShmRegion` segments (`write_read_rows_batches_to_shm` -> `ShmArrowStreamWriter::finish_unregistered`). `ArrowAppendPlan::build` delegates to `ArrowAppendPlan::build_bytes(stream: Bytes, mode: BigQueryWriteMode)`, slicing schema and record-batch frames zero-copy via `stream.slice(pos..frame_end)` (`Bytes::slice`), rejecting dictionary batches (`header_type == 2`) and batches above `MAX_APPEND_ROWS_CHUNK_BYTES` (`9 MiB`), and verifying response counts and offsets in `verify_responses`. |
| [`codec.rs`](../../../../../crates/vertebra-bigquery/src/codec.rs)[^src-vertebra-bigquery-src-codec-rs] | `BigQueryWriteMode`, `BigQueryReadResumePolicy`, `BigQueryReadStreamOptions`, `DestinationTableRef`, `BigQueryCancelJobResult`, `extract_destination_table_ref`, typed GoogleSQL parameter encoding (`BigQueryParamValue`), row decoding, and `check_rest_error` (failing only on `error` or `status.errorResult` so `errors[]` warnings succeed). |
| [`errors.rs`](../../../../../crates/vertebra-bigquery/src/errors.rs)[^src-vertebra-bigquery-src-errors-rs] | `PyOnceLock` lookup of `GoogleCloudAuthError`, `BigQueryError`, and `BigQueryRowError`, attaching `code`, `code_name`, `http_status`, `retry_delay_ms`, `reason`, `vendor_code`, `sqlstate`, and `is_transient`. |

## `vertebra-spanner` Submodules & Wire Pipeline (`vertebra.db.adapters.spanner._native`)

[`adapters/spanner/`](../../../../../python/vertebra/db/adapters/spanner/__init__.py)[^src-db-spanner-init-py] (`SpannerConfig`, `SpannerCore` with dialect-aware `_encode_parameters_payload` and row hydration via [`db/driver/_common.py::hydrate_query_rows`](../../../../../python/vertebra/db/driver/_common.py)[^src-db-driver-common-py], [`mutations.py`](../../../../../python/vertebra/db/adapters/spanner/mutations.py)[^src-db-spanner-mutations-py], [`transactions.py`](../../../../../python/vertebra/db/adapters/spanner/transactions.py)[^src-db-spanner-transactions-py] supporting `lazy_begin`, [`pipeline.py`](../../../../../python/vertebra/db/adapters/spanner/pipeline.py)[^src-db-spanner-pipeline-py] providing `SyncSpannerPipeline` / `AsyncSpannerPipeline` with deferred `begin()` and contiguous DML `execute_batch_dml` coalescing, [`farmhash.py::farm_fingerprint64`](../../../../../python/vertebra/db/adapters/spanner/farmhash.py)[^src-db-spanner-farmhash-py], [`_queue_schema.py`](../../../../../python/vertebra/db/adapters/spanner/_queue_schema.py)[^src-db-spanner-queue-schema-py], [`_queue_sql.py`](../../../../../python/vertebra/db/adapters/spanner/_queue_sql.py)[^src-db-spanner-queue-sql-py], [`queue.py`](../../../../../python/vertebra/db/adapters/spanner/queue.py)[^src-db-spanner-queue-py] implementing `SyncSpannerQueueStore` / `AsyncSpannerQueueStore` via atomic `SELECT ... FOR UPDATE` -> `UPDATE ... THEN RETURN *` / `RETURNING *` inside generic `run_in_transaction[T]` and `compute_spanner_shard_id` matching `MOD(ABS(FARM_FINGERPRINT(task_id)), shard_count)`, SQLSpec [`events.py`](../../../../../python/vertebra/extensions/sqlspec/adapters/spanner/events.py)[^src-sqlspec-spanner-events-py] rejecting GoogleSQL `OPTIONS` under `spangres`, and [`_SpannerDriverBase`](../../../../../python/vertebra/db/adapters/spanner/driver.py)[^src-db-spanner-base-py] inherited by `SyncSpannerDriver` / `AsyncSpannerDriver` in `driver.py` supporting `cursor(..., lazy_begin=False)` and `transaction(..., lazy_begin=False)` while rejecting `lazy_begin=True` with non-`strong` staleness, with `close()` rolling back active transactions and calling `client.close()` before clearing `_client`) wraps `vertebra-spanner` across GoogleSQL and Spangres dialects:

| Module | Key Types & Responsibilities |
|---|---|
| [`lib.rs`](../../../../../crates/vertebra-spanner/src/lib.rs)[^src-vertebra-spanner-src-lib-rs] / [`py_client.rs`](../../../../../crates/vertebra-spanner/src/py_client.rs)[^src-vertebra-spanner-src-py-client-rs] | `#[pymodule(gil_used = false)]` `vertebra.db.adapters.spanner._native` registering `SyncSpannerClient`, `AsyncSpannerClient`, `SyncSpannerReadWriteTransaction`, and `AsyncSpannerReadWriteTransaction` (`begin_read_write_transaction` with `lazy_begin`, `query`, `execute_dml`, `execute_batch_dml`, `commit`, `rollback`, `transaction_id`, `tls_profile`, `close`) defined in `py_client.rs`. |
| [`rw_tx.rs`](../../../../../crates/vertebra-spanner/src/rw_tx.rs)[^src-vertebra-spanner-src-rw-tx-rs] | `SpannerReadWriteTx` managing `BeginTransaction` (`multiplexed_session_previous_transaction_id`, `transaction_tag`), `TransactionSelector::Id` + monotonic 1-based `seqno`, leader routing, highest-`seq_num` `MultiplexedSessionPrecommitToken` tracking, `Commit` (`MultiplexedSessionRetry` replay), `Rollback`, and lazy `Begin` deferral until first statement. `driver.run_in_transaction(fn)` retries `SpannerAbortedError` honoring server `retry_delay_ms` and `previous_transaction_id`, while `with driver.transaction():` / `async with driver.transaction():` runs a single-attempt interactive scope. `grpc_channel()` honors `ca_pem` via `tonic::transport::ClientTlsConfig::ca_certificate`. |
| [`client.rs`](../../../../../crates/vertebra-spanner/src/client.rs)[^src-vertebra-spanner-src-client-rs] | Multiplexed sessions (`CreateSession`), `ExecuteStreamingSql`, `ExecuteBatchDml`, inline-`BeginTransaction` single-shot `Commit`, `BatchWrite` (`MAX_MUTATION_CELLS_PER_BATCH = 80_000`), `PartitionQuery` (`SpannerCore.is_partitioned_query_fallback_error` on `code in {3, 7, 9, 12, 14}`), REST `DatabaseAdmin` `update_database_ddl` (`admin_endpoint`, `DEFAULT_DDL_TIMEOUT = 600s`, applying `ca_pem` and `TlsProfile::Strict` on `admin_http_client`), and `ca_pem` Omni TLS for non-`*.googleapis.com` HTTPS endpoints. Upstream gap (`Refs #486`): pinned [`google-cloud-spanner = "=0.36.0"`](../../../../../Cargo.toml)[^src-rs-cargo-toml] (`Spanner::builder()` / `omni::TlsConfig`) and `tonic 0.14` (`ClientTlsConfig`) expose no custom `rustls::ClientConfig` hook, so strict PQ/TLS 1.3 profile wiring applies to REST `DatabaseAdmin` fallback while gRPC channels validate HTTPS endpoints and use pinned upstream TLS defaults. |
| [`cursor.rs`](../../../../../crates/vertebra-spanner/src/cursor.rs)[^src-vertebra-spanner-src-cursor-rs] | Cursor state, `lazy_begin` routing, and `statement_kind` (`skip_cte_prefix`) classifying `WITH ... INSERT/UPDATE/DELETE` CTE DML as `StatementKind::Dml`. |
| [`arrow_ipc.rs`](../../../../../crates/vertebra-spanner/src/arrow_ipc.rs)[^src-vertebra-spanner-src-arrow-ipc-rs] | Decodes Arrow IPC and `VTBARROW` slices (`decode_arrow_ipc_to_ffi_input`), defines `SpannerMutationMode` and `DEFAULT_SPANNER_ARROW_MAX_CELLS_PER_COMMIT = 20_000`, and encodes Arrow batches directly into Spanner mutations (`SpannerColumnEncoder`, `bind_spanner_batch_encoders`, `build_spanner_mutation_row`). |
| [`codec.rs`](../../../../../crates/vertebra-spanner/src/codec.rs)[^src-vertebra-spanner-src-codec-rs] | `SpannerDialect` (`GoogleSql`, `Spangres`), `SpannerMutation` / `SpannerMutationGroup`, `SpannerStaleness` timestamp bounds, and char-aware `rewrite_spangres_placeholders`. |
| [`errors.rs`](../../../../../crates/vertebra-spanner/src/errors.rs)[^src-vertebra-spanner-src-errors-rs] | `PyOnceLock` lookup of `GoogleCloudAuthError`, `SpannerError`, and `SpannerAbortedError` (`code == 10` -> `sqlstate = "40001"`, `is_transient = True`). |

## Multicloud Staging & Adapter Tool Providers

- **Shared Multicloud Staging (`staging.py`)**: [`ObjectStoreStaging`](../../../../../python/vertebra/db/staging.py)[^src-db-staging-py] backs driver `export_to_object_store` and `load_from_object_store` pipelines across GCS (`gs://`), S3 (`s3://`), R2 (`r2://`), Azure (`az://`/`abfss://`), OCI (`oci://`), HTTP(S), and local `file://` targets. `validate_staging_target` and `validate_gcs_uri` validate destinations upfront and reject implicit `memory://` URIs without an explicit store instance; `resolve_sync_store` / `resolve_async_store`, `write_cursor_sync` / `write_cursor_async`, and `read_cursor_sync` / `read_cursor_async` bridge `SyncObjectStore`, `AsyncObjectStore`, and `SQLSpecObjectStoreBackend` across `parquet` (`ZSTD` default), `arrow-ipc`, `csv`, and `jsonl`. Reading or writing `parquet` needs `pyarrow` and raises `MissingDependencyError` without it.
- **Shared Row Hydration, Embeddings & Tool Helpers**: [`db/driver/_common.py`](../../../../../python/vertebra/db/driver/_common.py)[^src-db-driver-common-py] centralizes `hydrate_query_rows` (using C-API `hydrate_rows_vectorcall` or `to_schema` and propagating schema/decode errors without fallback), `MUTATING_VERBS`, and `leading_verb`; [`db/driver/_async.py`](../../../../../python/vertebra/db/driver/_async.py)[^src-db-driver-async-py] provides `select_rows`; [`db/arrow.py`](../../../../../python/vertebra/db/arrow.py)[^src-db-arrow-py] provides `ArrowStreamView` and `ArrowArrayView`; and [`bigquery/embeddings.py`](../../../../../python/vertebra/db/adapters/bigquery/embeddings.py)[^src-db-bigquery-embeddings-py] and [`spanner/embeddings.py`](../../../../../python/vertebra/db/adapters/spanner/embeddings.py)[^src-db-spanner-embeddings-py] own `extract_vector` and `VERTEX_TASK_TYPES`.
- **Neutral Adapter `ToolProvider` Implementations (`typing.py`, `tools.py`)**: [`BigQueryToolProvider`](../../../../../python/vertebra/db/adapters/bigquery/tools.py)[^src-db-bigquery-tools-py] and [`SpannerToolProvider`](../../../../../python/vertebra/db/adapters/spanner/tools.py)[^src-db-spanner-tools-py] implement the neutral [`ToolProvider`](../../../../../python/vertebra/typing.py)[^src-typing-public-py] protocol without importing agent or HTTP framework layers. Simple `SELECT` reads stay ungated while DML and unclassified `WITH` statements require consumer approval; `BigQueryToolProvider` enforces the minimum provider, per-call, and driver `maximum_bytes_billed` cap (plus optional dry-run budget checks), `SpannerToolProvider` preserves strong or bounded-staleness snapshots and binds `information_schema` inspection parameters, and policy denials raise `ToolPolicyError`.

[^src-vertebra-core-src-gcp-auth-rs]: `crates/vertebra-core/src/gcp_auth/mod.rs` — Shared GcpTokenCache, ProxyPolicy, ExternalAccount WIF, and GcloudCli ADC provider.
[^src-vertebra-db-src-gcp-rs]: `crates/vertebra-db/src/gcp.rs` — Optional gcp feature credential adapter and error classification.
[^src-vertebra-db-src-py-async-rs]: `crates/vertebra-db/src/py_async.rs` — 5-argument spawn_rust_db_task_with_attr and ShmCapsule bridge.
[^src-vertebra-py-src-errors-rs]: `crates/vertebra-py/src/errors.rs` — Multi-base BigQueryError and SpannerError exception definitions.
[^src-vertebra-bigquery-src-lib-rs]: `crates/vertebra-bigquery/src/lib.rs` — gil_used = false PyO3 vertebra.db.adapters.bigquery._native extension entrypoint.
[^src-vertebra-bigquery-src-client-rs]: `crates/vertebra-bigquery/src/client.rs` — BigQuery REST v2 and Storage Read/Write v1 client.
[^src-vertebra-bigquery-src-errors-rs]: `crates/vertebra-bigquery/src/errors.rs` — PyOnceLock BigQueryError and BigQueryRowError exception bridge.
[^src-vertebra-bigquery-src-arrow-ipc-rs]: `crates/vertebra-bigquery/src/arrow_ipc.rs` — Unregistered VTBARROW writers and zero-copy ArrowAppendPlan framing.
[^src-vertebra-bigquery-src-codec-rs]: `crates/vertebra-bigquery/src/codec.rs` — BigQueryWriteMode, GoogleSQL parameters, and REST error checks.
[^src-vertebra-spanner-src-lib-rs]: `crates/vertebra-spanner/src/lib.rs` — gil_used = false PyO3 vertebra.db.adapters.spanner._native extension entrypoint.
[^src-vertebra-spanner-src-py-client-rs]: `crates/vertebra-spanner/src/py_client.rs` — PyO3 `SyncSpannerClient`, `AsyncSpannerClient`, and read-write transaction bindings.
[^src-vertebra-spanner-src-client-rs]: `crates/vertebra-spanner/src/client.rs` — Multiplexed Spanner gRPC client and REST DatabaseAdmin DDL LROs.
[^src-vertebra-spanner-src-rw-tx-rs]: `crates/vertebra-spanner/src/rw_tx.rs` — Stateful interactive SpannerReadWriteTx session handle.
[^src-vertebra-spanner-src-errors-rs]: `crates/vertebra-spanner/src/errors.rs` — PyOnceLock SpannerError and SpannerAbortedError exception bridge.
[^src-vertebra-spanner-src-arrow-ipc-rs]: `crates/vertebra-spanner/src/arrow_ipc.rs` — VTBARROW and Arrow IPC decoding and Arrow-to-Mutation columnar encoders.
[^src-vertebra-spanner-src-codec-rs]: `crates/vertebra-spanner/src/codec.rs` — SpannerDialect, mutations, staleness bounds, and Spangres placeholders.
[^src-db-staging-py]: `python/vertebra/db/staging.py` — Shared multicloud ObjectStoreStaging cursor serialization and URI resolution.
[^src-db-driver-common-py]: `python/vertebra/db/driver/_common.py::hydrate_query_rows` — Shared row hydration, `MUTATING_VERBS`, and `leading_verb` SQL tool helpers.
[^src-db-driver-async-py]: `python/vertebra/db/driver/_async.py::select_rows` — Shared async and threaded sync `select_rows` helper.
[^src-db-arrow-py]: `python/vertebra/db/arrow.py::ArrowStreamView` — `ArrowStreamView` and `ArrowArrayView` capsule proxies.
[^src-db-bigquery-embeddings-py]: `python/vertebra/db/adapters/bigquery/embeddings.py::extract_vector` — BigQuery `VERTEX_TASK_TYPES` and `extract_vector` embedding helpers.
[^src-db-spanner-embeddings-py]: `python/vertebra/db/adapters/spanner/embeddings.py::extract_vector` — Spanner `VERTEX_TASK_TYPES` and `extract_vector` embedding helpers.
[^src-db-bigquery-base-py]: `python/vertebra/db/adapters/bigquery/driver.py::_BigQueryDriverBase` — Shared no-I/O base class for SyncBigQueryDriver and AsyncBigQueryDriver.
[^src-db-bigquery-init-py]: `python/vertebra/db/adapters/bigquery/__init__.py` — BigQueryConfig, BigQueryCore, and Sync/AsyncBigQueryDriver exports.
[^src-db-bigquery-object-tables-py]: `python/vertebra/db/adapters/bigquery/object_tables.py` — ObjectRef, ObjectTableConfig, and presigned reference hydration helpers.
[^src-db-bigquery-tools-py]: `python/vertebra/db/adapters/bigquery/tools.py` — BigQueryToolProvider operations and billing-cap enforcement.
[^src-db-spanner-base-py]: `python/vertebra/db/adapters/spanner/driver.py::_SpannerDriverBase` — Shared no-I/O base class for SyncSpannerDriver and AsyncSpannerDriver.
[^src-db-spanner-init-py]: `python/vertebra/db/adapters/spanner/__init__.py` — SpannerConfig, SpannerCore, and Sync/AsyncSpannerDriver exports.
[^src-db-spanner-mutations-py]: `python/vertebra/db/adapters/spanner/mutations.py` — Mutation, MutationGroup, and StalenessBound structs.
[^src-db-spanner-transactions-py]: `python/vertebra/db/adapters/spanner/transactions.py` — Sync/AsyncSpannerSnapshot and interactive Sync/AsyncSpannerTransaction contexts.
[^src-db-spanner-farmhash-py]: `python/vertebra/db/adapters/spanner/farmhash.py::farm_fingerprint64` — Single pure-Python Google FarmHash Fingerprint64 implementation.
[^src-db-spanner-queue-schema-py]: `python/vertebra/db/adapters/spanner/_queue_schema.py::SPANNER_QUEUE_STORE_DDL_GOOGLESQL` — Spanner queue DDL statements for GoogleSQL and Spangres dialects.
[^src-db-spanner-queue-sql-py]: `python/vertebra/db/adapters/spanner/_queue_sql.py::render_spanner_sql` — Spanner queue SQL builders, dialect template compilation, and row/payload codecs.
[^src-db-spanner-queue-py]: `python/vertebra/db/adapters/spanner/queue.py` — SyncSpannerQueueStore, AsyncSpannerQueueStore, and FarmHash compute_spanner_shard_id.
[^src-db-spanner-tools-py]: `python/vertebra/db/adapters/spanner/tools.py` — SpannerToolProvider operations and staleness snapshot policies.
[^src-typing-public-py]: `python/vertebra/typing.py` — Neutral ToolProvider protocol and ToolPolicyError exception.
[^src-rs-cargo-toml]: `Cargo.toml` — Pinned workspace crate versions for `google-cloud-bigquery`, `google-cloud-spanner`, and `tonic`.
[^src-db-bigquery-pipeline-py]: `python/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryPipeline` — SyncBigQueryPipeline and AsyncBigQueryPipeline FIFO operation batching.
[^src-db-spanner-pipeline-py]: `python/vertebra/db/adapters/spanner/pipeline.py::SyncSpannerPipeline` — SyncSpannerPipeline and AsyncSpannerPipeline with contiguous DML coalescing.
[^src-vertebra-spanner-src-cursor-rs]: `crates/vertebra-spanner/src/cursor.rs::statement_kind` — Spanner statement classification including CTE DML and `lazy_begin` cursors.
[^src-sqlspec-bigquery-driver-py]: `python/vertebra/extensions/sqlspec/adapters/bigquery/driver.py::BigQuerySyncDriver` — SQLSpec BigQuery sync/async drivers and session-scoped `tenant_id` settings.
[^src-sqlspec-spanner-events-py]: `python/vertebra/extensions/sqlspec/adapters/spanner/events.py::SpannerEventQueueStore` — Spanner event queue DDL and Spangres GoogleSQL `OPTIONS` rejection.
