# Planner Notes — `ch10-bigquery-streaming-jobs-cancel`

## Files Written

- `chapters/ch10-bigquery-streaming-jobs-cancel/spec.md`
- `chapters/ch10-bigquery-streaming-jobs-cancel/tasks/t01-arrow-ipc-lz4-zstd-validation.md`
- `chapters/ch10-bigquery-streaming-jobs-cancel/tasks/t02-bigquery-streaming-read-and-grpc-tls.md`
- `chapters/ch10-bigquery-streaming-jobs-cancel/tasks/t03-bigquery-destination-table-and-cancel.md`
- `chapters/ch10-bigquery-streaming-jobs-cancel/planner-notes.md`

## Task Summaries

- `ch10:t01` (`P0`): Enable `arrow-ipc` `lz4` and `zstd` features on `vertebra-db` (`arrow-ffi`) and `vertebra-bigquery`, and update `validate_ipc_record_batch` to validate `BodyCompressionMethod::BUFFER` + `LZ4_FRAME`/`ZSTD` while preserving bounds and memory guards.
- `ch10:t02` (`P0`): Implement backpressured `BigQueryClient::read_table_stream` (`ArrowStreamSource` + `CancelHandle` from `crates/vertebra-db/src/cancel.rs`) over bounded `tokio::sync::mpsc` using per-frame IPC decoding (`read_ipc_meta_header` / `arrow_ipc::root_as_message` -> `validate_ipc_record_batch` -> `arrow_ipc::reader::read_record_batch` or persistent `StreamDecoder`), wire `TableModifiers.snapshot_time`, add per-stream `offset` resume on transient gRPC errors, and wire gRPC `ca_pem` via `with_extension(ClientTlsConfig)` plus `tls_profile="strict"` probe/fail-closed guards.
- `ch10:t03` (`P0`): Add `DestinationTableRef`, non-draining `submit_query_job_and_wait`, `cancel_job`, and `snapshot_time_unix_micros` on `Sync/AsyncBigQueryClientProtocol.read_table_arrow` and `Sync/AsyncBigQueryDriver.select_to_arrow` (with fail-closed or `FOR SYSTEM_TIME AS OF TIMESTAMP_MICROS(...)` REST fallback) across pure Rust (`--no-default-features`), PyO3, Python drivers/stubs, mock HTTP and Python unit tests, and OKF `gcp-bigquery-and-spanner-drivers.md`.

## Root Spec Issues

- None.

## Open Questions

- Empirical post-`ch01:t01` check required during `ch10:t02`: confirm whether upgraded `google-cloud-gax` / `tonic` exposes a working `ClientTlsConfig` hook for `ca_pem` and a custom `rustls::ClientConfig` hook for `tls_profile="strict"` on Storage Read/Write gRPC clients; for either capability absent upstream, fail closed with `Err(BigQueryError::InvalidArgument(...))` in `storage_read()`/`storage_write()` and record an explicit Upstream Blocker Review Note in `database-driver-limitations.md`.
