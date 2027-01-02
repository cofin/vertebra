//! `vertebra-db` — Database wire codecs, Cloud SQL and AlloyDB mTLS dialers, shared transport, and
//! shared-memory Arrow framing.
//!
//! Provides:
//! - Zero-sidecar Google Cloud SQL (`:3307`) and AlloyDB (`:5433`) mTLS dialers, ephemeral keypair
//!   generation (`rcgen`), and `MetadataExchangeRequest` / `MetadataExchangeResponse` framing (`dialer`).
//! - Shared async transport stream (TCP, `tokio-rustls`, Unix socket) and the `Connection` /
//!   `CancelHandle` traits (`connection`).
//! - Shared-memory `VTBARROW` Arrow IPC framing and multi-batch stream writer (`arrow_shm`).
//! - PostgreSQL v3 frontend frame encoders, pooler topology rules (`Direct`, `PgBouncerTransaction`,
//!   `PgCat`, `Supavisor`), binary `JSONB` header stripping, `PGCOPY` binary codec, and pgvector codecs (`postgres`).
//! - Oracle `tnsnames.ora` parser and alias resolver (`oracle::tns`), TTC piggybacked session
//!   attributes, and 26ai `VECTOR` (`FLOAT32`, `FLOAT64`, `INT8`, `BINARY`) and `OSON` codecs (`oracle`).
//! - SQL Server single-pass `@P1` placeholder rewriter (`mssql`).
//! - DuckDB 2.0-safe `SET` bootstrap statements and `ShmRegion` Arrow IPC frame re-exports (`duckdb`).
//! - Shared credential and TLS wiring for the official Google Cloud Rust clients (`gcp`).
//! - Restricted-permission zeroizing temporary secret files (`temp_secret`).
//! - Direct JSON and MessagePack result encoding (`wire_encode`).

#[cfg(feature = "arrow-ffi")]
pub mod arrow_c_abi;
#[cfg(feature = "arrow-ffi")]
pub mod arrow_ffi;
#[cfg(feature = "arrow-shm")]
pub mod arrow_shm;
#[cfg(feature = "arrow-ffi")]
pub mod arrow_stream;
#[cfg(feature = "arrow-ffi")]
pub mod arrow_wire;
#[cfg(feature = "broker")]
pub mod broker_capsule;
#[cfg(feature = "broker")]
pub mod broker_state;
pub mod cancel;
pub mod civil;
#[cfg(feature = "transport")]
pub mod connection;
#[cfg(feature = "dialer")]
pub mod dialer;
#[cfg(feature = "codecs-duckdb")]
pub mod duckdb;
pub mod errors;
#[cfg(feature = "gcp")]
pub mod gcp;
#[cfg(feature = "pyo3")]
pub mod lease_guard;
#[cfg(feature = "codecs-mssql")]
pub mod mssql;
#[cfg(feature = "codecs-oracle")]
pub mod oracle;
pub mod plan_cache;
#[cfg(feature = "codecs-pg")]
pub mod postgres;
#[cfg(feature = "pyo3")]
pub mod py_async;
#[cfg(feature = "pyo3")]
pub mod py_broker;
#[cfg(feature = "pyo3")]
pub mod py_bytes;
#[cfg(feature = "pyo3")]
pub mod py_cursor;
#[cfg(feature = "pyo3")]
pub mod py_errors;
#[cfg(feature = "runtime")]
pub mod runtime;
pub mod sql_text;
pub mod sync_util;
pub mod temp_secret;
pub mod wire_encode;

/// Install `rustls`' `aws-lc-rs` `CryptoProvider` as the process default if none is installed yet.
#[cfg(feature = "rustls-provider")]
pub fn install_rustls_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[cfg(feature = "arrow-ffi")]
pub use arrow_c_abi::{
    FFI_ArrowArray, FFI_ArrowArrayStream, FFI_ArrowSchema, collect_stream_to_ipc_bytes,
    decode_ipc_bytes_to_stream, encode_batches_to_ipc_bytes, export_record_batch_ffi,
    export_stream_ffi, import_record_batch_ffi, import_stream_ffi,
};
#[cfg(all(feature = "arrow-ffi", feature = "arrow-shm"))]
pub use arrow_ffi::decode_arrow_ipc_or_vtbarrow;
#[cfg(feature = "arrow-ffi")]
pub use arrow_ffi::{
    ARROW_ARRAY_CAPSULE_NAME, ARROW_ARRAY_STREAM_CAPSULE_NAME, ARROW_SCHEMA_CAPSULE_NAME,
    ArrowFfiInput, ArrowInputPayload, decode_arrow_ipc, decode_arrow_ipc_stream_guarded,
    project_record_batch, record_batch_logical_memory_size, resolve_column_indices,
    scan_arrow_ipc_stream, unpack_dictionary_batch, validate_arrow_ipc_file,
};
#[cfg(all(feature = "arrow-ffi", feature = "pyo3"))]
pub use arrow_ffi::{try_extract_arrow_ffi, try_extract_arrow_payload};
#[cfg(feature = "arrow-shm")]
pub use arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, ARROW_IPC_EOS_MARKER, ArrowIpcDelivery, SHM_ARROW_MAGIC,
    ShmArrowFrameHeader, ShmArrowStreamWriter, normalize_shm_name, open_shm_arrow_region,
    read_shm_arrow_frame, read_shm_arrow_frame_with, release_shm_arrow_frame,
    write_shm_arrow_frame, write_shm_arrow_region, write_shm_arrow_region_unregistered,
};
#[cfg(all(feature = "arrow-shm", feature = "arrow-ffi"))]
pub use arrow_shm::{
    ARROW_SLAB_MAGIC, ARROW_SLAB_VERSION, ArrowSlabConsumer, ArrowSlabProducer, ArrowSlabRing,
    ArrowSlabRingConfig, IpcDataFrameKind, MAX_INLINE_ARROW_IPC_BYTES, ParsedIpcDataFrame,
    ParsedIpcStream, ShmArrowBatchWriter, ThresholdArrowBatchWriter, parse_ipc_stream_frames,
    write_batches_to_shm_ipc, write_batches_to_shm_unregistered,
};
#[cfg(feature = "arrow-ffi")]
pub use arrow_stream::{
    ArrowStreamBlockingReader, ArrowStreamSource, ArrowStreamSourceExt, BlockingBatchQueue,
    BlockingProducerCloseGuard, ChannelArrowStreamSource, NextBatchFuture, VecArrowStreamSource,
    poll_channel_with_cancel,
};
#[cfg(feature = "arrow-ffi")]
pub use arrow_wire::{
    ArrowWireFormat, ArrowWireTranscoder, DEFAULT_WIRE_CHUNK_BYTES, JsonEnvelope,
    encode_reader_to_wire, parse_fixed_offset_secs,
};
#[cfg(all(feature = "broker", feature = "pyo3"))]
pub use broker_capsule::new_broker_engine_pycapsule;
#[cfg(feature = "broker")]
pub use broker_capsule::{
    BROKER_ENGINE_ABI_VERSION, BROKER_ENGINE_CAPSULE_NAME, BrokerBytesVisitFn, BrokerDbrpcHandler,
    BrokerEngineBackend, BrokerEngineCapsule, BrokerPoolBackend, DbRpcDecodedRequest,
    DbRpcEncodedResponse, DbRpcScalar, ForeignEngineCapsule, MAX_BROKER_SAVEPOINT_NAME_LEN,
    PlaceholderStyle, decode_dbrpc_request_frame, dispatch_dbrpc_request,
    encode_dbrpc_response_frame, encode_stale_generation_err, is_valid_sqlstate,
    new_broker_engine_capsule, normalize_placeholders, validate_broker_savepoint_name,
    validate_dbrpc_request_frame,
};
#[cfg(all(feature = "broker", feature = "arrow-ffi"))]
pub use broker_state::split_ipc_into_pages;
#[cfg(feature = "broker")]
pub use broker_state::{
    BrokerArrowPage, BrokerArrowResult, BrokerDialect, BrokerExecOutcome, BrokerPinnedOp,
    BrokerUnpinnedOp, GenericBrokerEngine,
};
pub use cancel::{
    BoxFuture, CancelHandle, CancelSignal, FlaggedCancelHandle, TransportError,
    wrap_cancel_with_signal,
};
#[cfg(feature = "transport")]
pub use connection::{
    ConnectOptions, Connection, EndpointTarget, TlsMode, TlsProfile, TransportStream,
    validate_tls_profile_mode,
};
#[cfg(feature = "dialer")]
pub use dialer::{
    AlloyDbClusterUri, AlloyDbDialer, AuthType, CloudSqlDialer, CloudSqlInstanceUri, IpType,
    decode_alloydb_metadata_response, encode_alloydb_metadata_exchange,
    encode_alloydb_metadata_response, exchange_alloydb_metadata_over_stream,
    generate_ephemeral_keypair_pem,
};
#[cfg(feature = "codecs-duckdb")]
pub use duckdb::DuckdbConfig;
#[cfg(feature = "gcp")]
pub use gcp::{
    GcpErrorInfo, GcpTokenCredentials, code_name, code_number, gax_error_info, http_code,
    official_credentials,
};
#[cfg(feature = "pyo3")]
pub use lease_guard::{LeaseGuard, LeaseSlot};
#[cfg(feature = "codecs-mssql")]
pub use mssql::rewrite_mssql_placeholders;
#[cfg(feature = "codecs-oracle")]
pub use oracle::{
    OSON_MAGIC, OracleSessionAttrs, OracleVectorFormat, decode_oracle_vector_binary,
    decode_oracle_vector_f32, decode_oracle_vector_f64, decode_oracle_vector_i8,
    decode_oson_payload, encode_oracle_vector_binary, encode_oracle_vector_f32,
    encode_oracle_vector_f64, encode_oracle_vector_i8, encode_oson_payload,
};
#[cfg(all(feature = "codecs-pg", feature = "arrow-ffi"))]
pub use postgres::{
    BoundBatchEncoder, BoundTextBatchEncoder, PgDataRowEncoder, PgTypeDescriptor,
    arrow_field_to_pg_type,
};
#[cfg(feature = "codecs-pg")]
pub use postgres::{
    CodecContext, CompositeField, Format, PGCOPY_SIGNATURE, PgCodecError, PgNumeric, PoolerMode,
    TemporalKind, TypeCatalog, TypeInfo, TypeKind, VectorKind, compute_worker_pool_budget,
    decode_pgcopy_binary_rows, encode_pg_jsonb, encode_pgcopy_binary_rows, strip_pg_jsonb_header,
};
pub use temp_secret::TempSecretFile;
