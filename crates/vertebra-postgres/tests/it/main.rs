//! Consolidated integration test binary for `vertebra-postgres`.

mod common;
mod support;

mod array_codecs;
mod array_text;
mod broker_pinning;
mod cancellation_protocol;
mod command_deadlines;
mod composite_codecs;
mod datetime_text;
mod extended_protocol;
mod interval_text;
mod json_codecs;
mod metadata_normalization;
mod numeric_codecs;
mod physical_pool;
mod pipeline_outcomes;
mod pipeline_scope;
mod pipeline_wire;
mod pool_reset;
mod portal_protocol;
mod postgres_arrow;
mod postgres_arrow_import;
mod postgres_auth_wire;
mod postgres_cloud_wire;
mod postgres_copy_codec;
mod postgres_copy_wire;
mod postgres_notification_wire;
mod postgres_pgoutput;
mod postgres_replication_wire;
mod postgres_tls_wire;
mod postgres_wire;
#[cfg(feature = "pyo3")]
mod python_value_contract;
mod query_protocol;
mod result_contract;
mod scalar_codecs;
mod statement_cache;
mod temporal_codecs;
mod timezone_text;
mod transaction_state;
mod type_catalog;
mod vector_codecs;
