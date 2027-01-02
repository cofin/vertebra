//! High-level pure-Rust [`SnowflakeClient`] combining SQL REST API v2, origin-isolated
//! [`PresignedDownloader`], bounded-concurrency partition prefetching, `ArrowStreamSource`, and
//! `VTBARROW` SHM delivery.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt as _};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
use tokio::sync::{Notify, mpsc};
use vertebra_db::arrow_ffi::decode_arrow_ipc_stream_guarded;
use vertebra_db::{
    ArrowIpcDelivery, ArrowStreamSource as _, ArrowStreamSourceExt as _, CancelHandle,
    CancelSignal, TransportError,
};
#[cfg(feature = "pyo3")]
use vertebra_db::{LeaseGuard, LeaseSlot};

use crate::arrow_ipc::{
    ChunkCompression, SnowflakeArrowShmStream, decompress_arrow_chunk, deliver_record_batches,
    json_rows_to_cells, json_rows_to_record_batch, record_batches_to_rows, schemas_compatible,
    snowflake_schema_to_arrow,
};
use crate::arrow_stream::{
    SnowflakeArrowStream, SnowflakeCancelHandle, snowflake_error_to_transport,
};
use crate::codec::{
    SnowflakeCellValue, SnowflakeQueryOptions, SnowflakeQueryResult,
    rewrite_params_for_snowflake_rest,
};
use crate::config::{SnowflakeClientConfig, SnowflakeSessionContext};
use crate::download::PresignedDownloader;
use crate::errors::SnowflakeError;
use crate::rest_client::SnowflakeRestClient;
use crate::rest_models::{SnowflakePartitionInfo, SnowflakeStatementResponse};
use crate::token::SnowflakeTokenSource;

/// Default row threshold above which `select_to_arrow` spills from inline IPC to `VTBARROW` SHM.
pub const DEFAULT_ARROW_SHM_THRESHOLD_ROWS: usize = 1000;

/// Per-request cancellation state isolating concurrent async operations on a shared client.
#[derive(Clone, Debug)]
pub struct RequestCancelContext {
    pub handle_slot: Arc<Mutex<Option<String>>>,
    pub signal: Arc<CancelSignal>,
    pub notify: Arc<Notify>,
}

impl RequestCancelContext {
    /// Create a fresh uncancelled per-request cancellation context.
    #[must_use]
    pub fn new() -> Self {
        Self {
            handle_slot: Arc::new(Mutex::new(None)),
            signal: Arc::new(CancelSignal::new()),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Create a per-request context bound to an externally provided [`CancelSignal`].
    #[must_use]
    pub fn with_signal(signal: Arc<CancelSignal>) -> Self {
        Self {
            handle_slot: Arc::new(Mutex::new(None)),
            signal,
            notify: Arc::new(Notify::new()),
        }
    }

    /// Mark this request cancelled and wake any parked poll sleep or stream consumer immediately.
    pub fn trigger(&self) {
        self.signal.mark_cancelled();
        self.notify.notify_waiters();
    }

    /// Read the server-assigned statement handle recorded for this request, if any.
    #[must_use]
    pub fn statement_handle(&self) -> Option<String> {
        self.handle_slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .filter(|h| !h.is_empty())
    }
}

impl Default for RequestCancelContext {
    fn default() -> Self {
        Self::new()
    }
}

enum PartitionPayload {
    ArrowBytes {
        bytes: Bytes,
        compression_hint: Option<String>,
    },
    JsonRows(Vec<serde_json::Value>),
}

enum PartitionSource {
    InlineArrow(String),
    InlineJson(Vec<serde_json::Value>),
    ExternalUrl {
        url: String,
        headers: Option<HashMap<String, String>>,
        compression: Option<String>,
    },
    RestPartition {
        statement_handle: String,
        partition_index: usize,
    },
}

fn collect_partition_sources(
    statement_handle: &str,
    resp: &SnowflakeStatementResponse,
) -> Vec<PartitionSource> {
    let mut sources = Vec::new();
    let has_inline_arrow = resp.inline_arrow_base64().is_some();
    let has_inline_json = resp.inline_json_rows().is_some();

    if let Some(b64) = resp.inline_arrow_base64() {
        sources.push(PartitionSource::InlineArrow(b64.to_string()));
    } else if let Some(rows) = resp.inline_json_rows() {
        sources.push(PartitionSource::InlineJson(rows.to_vec()));
    }

    if !resp.chunks.is_empty() {
        for chunk in &resp.chunks {
            if let Some(ref url) = chunk.url {
                let headers = chunk.headers.clone().or_else(|| resp.chunk_headers.clone());
                sources.push(PartitionSource::ExternalUrl {
                    url: url.clone(),
                    headers,
                    compression: chunk.compression.clone(),
                });
            }
        }
        return sources;
    }

    if let Some(ref meta) = resp.result_set_meta_data
        && !meta.partition_info.is_empty()
    {
        for (idx, part) in meta.partition_info.iter().enumerate() {
            if idx == 0 && (has_inline_arrow || has_inline_json) {
                continue;
            }
            if let Some(ref url) = part.url {
                let headers = part.headers.clone().or_else(|| resp.chunk_headers.clone());
                sources.push(PartitionSource::ExternalUrl {
                    url: url.clone(),
                    headers,
                    compression: part.compression.clone(),
                });
            } else if !statement_handle.is_empty() {
                sources.push(PartitionSource::RestPartition {
                    statement_handle: statement_handle.to_string(),
                    partition_index: idx,
                });
            }
        }
    }

    sources
}

async fn fetch_partition_payload(
    rest: &SnowflakeRestClient,
    downloader: &PresignedDownloader,
    source: PartitionSource,
) -> Result<Option<PartitionPayload>, SnowflakeError> {
    match source {
        PartitionSource::InlineArrow(b64) => {
            let decoded = BASE64_STD.decode(b64.trim()).map_err(|err| {
                SnowflakeError::Codec(format!("invalid base64 Arrow partition payload: {err}"))
            })?;
            Ok(Some(PartitionPayload::ArrowBytes {
                bytes: Bytes::from(decoded),
                compression_hint: None,
            }))
        }
        PartitionSource::InlineJson(rows) => Ok(Some(PartitionPayload::JsonRows(rows))),
        PartitionSource::ExternalUrl {
            url,
            headers,
            compression,
        } => {
            let bytes = downloader
                .download(&url, headers.as_ref())
                .await
                .map_err(|e| e.into_snowflake_error())?;
            Ok(Some(PartitionPayload::ArrowBytes {
                bytes,
                compression_hint: compression,
            }))
        }
        PartitionSource::RestPartition {
            statement_handle,
            partition_index,
        } => {
            let part_resp = rest
                .fetch_partition(&statement_handle, partition_index)
                .await?;
            if let Some(b64) = part_resp.inline_arrow_base64() {
                let decoded = BASE64_STD.decode(b64.trim()).map_err(|err| {
                    SnowflakeError::Codec(format!(
                        "invalid base64 Arrow payload in partition {partition_index}: {err}"
                    ))
                })?;
                return Ok(Some(PartitionPayload::ArrowBytes {
                    bytes: Bytes::from(decoded),
                    compression_hint: None,
                }));
            }
            if let Some(first_chunk) = part_resp
                .chunks
                .first()
                .or_else(|| {
                    part_resp.result_set_meta_data.as_ref().and_then(|m| {
                        m.partition_info
                            .get(partition_index)
                            .or_else(|| m.partition_info.first())
                    })
                })
                .and_then(|info: &SnowflakePartitionInfo| {
                    info.url.as_ref().map(|u| {
                        (
                            u.clone(),
                            info.headers
                                .clone()
                                .or_else(|| part_resp.chunk_headers.clone()),
                            info.compression.clone(),
                        )
                    })
                })
            {
                let (url, headers, compression) = first_chunk;
                let bytes = downloader
                    .download(&url, headers.as_ref())
                    .await
                    .map_err(|e| e.into_snowflake_error())?;
                return Ok(Some(PartitionPayload::ArrowBytes {
                    bytes,
                    compression_hint: compression,
                }));
            }
            if let Some(rows) = part_resp.inline_json_rows() {
                return Ok(Some(PartitionPayload::JsonRows(rows.to_vec())));
            }
            Ok(None)
        }
    }
}

fn decode_partition_to_batches(
    expected_schema: &SchemaRef,
    payload: PartitionPayload,
    max_decompressed_chunk_bytes: usize,
) -> Result<Vec<RecordBatch>, SnowflakeError> {
    match payload {
        PartitionPayload::JsonRows(rows) => {
            if rows.is_empty() {
                return Ok(Vec::new());
            }
            Ok(vec![json_rows_to_record_batch(expected_schema, &rows)?])
        }
        PartitionPayload::ArrowBytes {
            bytes,
            compression_hint,
        } => {
            if bytes.is_empty() {
                return Ok(Vec::new());
            }
            let compression = ChunkCompression::detect(compression_hint.as_deref(), &bytes);
            let decompressed;
            let ipc_bytes: &[u8] = if compression == ChunkCompression::None {
                if bytes.len() > max_decompressed_chunk_bytes {
                    return Err(SnowflakeError::Codec(format!(
                        "Arrow IPC chunk exceeded limit of {max_decompressed_chunk_bytes} bytes"
                    )));
                }
                &bytes
            } else {
                decompressed =
                    decompress_arrow_chunk(&bytes, compression, max_decompressed_chunk_bytes)?;
                &decompressed
            };
            let (chunk_schema, batches, _) =
                decode_arrow_ipc_stream_guarded(ipc_bytes, Some(max_decompressed_chunk_bytes))
                    .map_err(SnowflakeError::Codec)?;
            if !expected_schema.fields().is_empty()
                && !schemas_compatible(expected_schema.as_ref(), chunk_schema.as_ref())
            {
                return Err(SnowflakeError::Codec(format!(
                    "Snowflake Arrow IPC partition schema mismatch: expected {} field(s), got {} field(s)",
                    expected_schema.fields().len(),
                    chunk_schema.fields().len()
                )));
            }
            Ok(batches)
        }
    }
}

fn decode_arrow_ipc_payload(
    bytes: &[u8],
    compression_hint: Option<&str>,
    max_bytes: usize,
) -> Result<(SchemaRef, Vec<RecordBatch>), SnowflakeError> {
    let compression = ChunkCompression::detect(compression_hint, bytes);
    let decompressed;
    let ipc_bytes: &[u8] = if compression == ChunkCompression::None {
        if bytes.len() > max_bytes {
            return Err(SnowflakeError::Codec(format!(
                "Arrow IPC chunk exceeded limit of {max_bytes} bytes"
            )));
        }
        bytes
    } else {
        decompressed = decompress_arrow_chunk(bytes, compression, max_bytes)?;
        &decompressed
    };
    let (chunk_schema, batches, _) = decode_arrow_ipc_stream_guarded(ipc_bytes, Some(max_bytes))
        .map_err(SnowflakeError::Codec)?;
    Ok((chunk_schema, batches))
}

/// Pure-Rust async Snowflake client executing SQL REST API v2 statements and streaming Arrow IPC.
pub struct SnowflakeClient {
    rest: Arc<SnowflakeRestClient>,
    downloader: PresignedDownloader,
    closed: AtomicBool,
    active_handle: Arc<Mutex<Option<String>>>,
    #[cfg(feature = "pyo3")]
    lease: LeaseSlot,
}

impl SnowflakeClient {
    /// Construct a [`SnowflakeClient`] deriving auth from `config.auth`.
    pub fn new(config: SnowflakeClientConfig) -> Result<Self, SnowflakeError> {
        let is_cleartext = config.base_url.scheme() == "http";
        let downloader = PresignedDownloader::new_for_endpoint(
            config.ca_pem.as_deref(),
            &config.user_agent,
            config.tls_profile,
            is_cleartext,
            config.max_decompressed_chunk_bytes,
        )?;
        let rest = Arc::new(SnowflakeRestClient::new(config)?);
        Ok(Self {
            rest,
            downloader,
            closed: AtomicBool::new(false),
            active_handle: Arc::new(Mutex::new(None)),
            #[cfg(feature = "pyo3")]
            lease: LeaseSlot::new(),
        })
    }

    /// Construct a [`SnowflakeClient`] with an explicit [`SnowflakeTokenSource`].
    pub fn with_token_source(
        config: SnowflakeClientConfig,
        token_source: SnowflakeTokenSource,
    ) -> Result<Self, SnowflakeError> {
        let is_cleartext = config.base_url.scheme() == "http";
        let downloader = PresignedDownloader::new_for_endpoint(
            config.ca_pem.as_deref(),
            &config.user_agent,
            config.tls_profile,
            is_cleartext,
            config.max_decompressed_chunk_bytes,
        )?;
        let rest = Arc::new(SnowflakeRestClient::with_token_source(
            config,
            token_source,
        )?);
        Ok(Self {
            rest,
            downloader,
            closed: AtomicBool::new(false),
            active_handle: Arc::new(Mutex::new(None)),
            #[cfg(feature = "pyo3")]
            lease: LeaseSlot::new(),
        })
    }

    /// Return the configured Snowflake account identifier.
    #[must_use]
    pub fn account(&self) -> &str {
        &self.rest.config().account
    }

    /// Return the normalized Snowflake endpoint base URL.
    #[must_use]
    pub fn base_url(&self) -> &str {
        self.rest.config().base_url.as_str()
    }

    /// Return a snapshot of the active session context (`warehouse`, `role`, `database`, `schema`).
    #[must_use]
    pub fn session_context(&self) -> SnowflakeSessionContext {
        self.rest.session_context()
    }

    /// Return whether this client has been closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return `Err(SnowflakeError::Closed)` if this client has been closed.
    pub fn ensure_open(&self) -> Result<(), SnowflakeError> {
        if self.is_closed() {
            Err(SnowflakeError::Closed)
        } else {
            Ok(())
        }
    }

    /// Borrow the underlying [`SnowflakeRestClient`].
    #[must_use]
    pub fn rest_client(&self) -> &Arc<SnowflakeRestClient> {
        &self.rest
    }

    /// Borrow the origin-isolated [`PresignedDownloader`].
    #[must_use]
    pub fn downloader(&self) -> &PresignedDownloader {
        &self.downloader
    }

    /// Create an out-of-band [`SnowflakeCancelHandle`] targeting this client's active statement.
    #[must_use]
    pub fn active_cancel_handle(&self) -> Arc<dyn CancelHandle> {
        Arc::new(SnowflakeCancelHandle::for_slot(
            Arc::clone(&self.rest),
            Arc::clone(&self.active_handle),
        ))
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn attach_lease(&self, py: Python<'_>, guard: LeaseGuard) {
        self.lease.attach(py, guard);
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn release_lease(&self, py: Python<'_>) {
        self.lease.release(py);
    }

    fn resolve_query_timeout(opts: &SnowflakeQueryOptions) -> Option<Duration> {
        opts.query_timeout_ms.map(Duration::from_millis)
    }

    /// Submit a SQL statement and return a pure-Rust [`SnowflakeArrowStream`] implementing
    /// [`vertebra_db::ArrowStreamSource`].
    pub async fn query_arrow_stream(
        &self,
        sql: &str,
        opts: &SnowflakeQueryOptions,
    ) -> Result<SnowflakeArrowStream, SnowflakeError> {
        self.query_arrow_stream_with_cancel(sql, opts, None).await
    }

    /// Submit a SQL statement with an optional pre-bound [`CancelSignal`] and stream Arrow batches.
    pub async fn query_arrow_stream_with_cancel(
        &self,
        sql: &str,
        opts: &SnowflakeQueryOptions,
        external_cancel: Option<Arc<CancelSignal>>,
    ) -> Result<SnowflakeArrowStream, SnowflakeError> {
        self.ensure_open()?;
        let (rewritten_sql, bindings) = rewrite_params_for_snowflake_rest(sql, &opts.parameters)?;
        let cancel_ctx = match external_cancel {
            Some(sig) => RequestCancelContext::with_signal(sig),
            None => RequestCancelContext::new(),
        };

        let outcome = self
            .rest
            .submit_statement(
                &rewritten_sql,
                bindings,
                Some(&opts.context),
                opts.wait_timeout_secs,
                Self::resolve_query_timeout(opts),
                Some(&cancel_ctx.handle_slot),
                Some(&self.active_handle),
                Some(&cancel_ctx.signal),
                Some(&cancel_ctx.notify),
            )
            .await?;

        let col_meta = outcome.response.column_meta();
        let fallback_schema = Arc::new(snowflake_schema_to_arrow(&col_meta)?);
        let sources = collect_partition_sources(&outcome.statement_handle, &outcome.response);
        let max_bytes = self.rest.config().max_decompressed_chunk_bytes;
        let concurrency = self.rest.config().prefetch_concurrency.max(1);

        let cancel_handle: Option<Arc<dyn CancelHandle>> = if outcome.statement_handle.is_empty() {
            None
        } else {
            Some(Arc::new(SnowflakeCancelHandle::for_handle(
                Arc::clone(&self.rest),
                outcome.statement_handle.clone(),
            )))
        };

        let mut sources_iter = sources.into_iter();
        let mut initial_batches: Vec<RecordBatch> = Vec::new();
        let mut resolved_schema: SchemaRef = fallback_schema;

        if let Some(first_src) = sources_iter.next()
            && let Some(first_payload) =
                fetch_partition_payload(&self.rest, &self.downloader, first_src).await?
        {
            match first_payload {
                PartitionPayload::ArrowBytes {
                    bytes,
                    compression_hint,
                } if !bytes.is_empty() => {
                    let (chunk_schema, batches) =
                        decode_arrow_ipc_payload(&bytes, compression_hint.as_deref(), max_bytes)?;
                    if !col_meta.is_empty() && chunk_schema.fields().len() != col_meta.len() {
                        return Err(SnowflakeError::Codec(format!(
                            "Snowflake Arrow IPC partition 0 column count mismatch: expected {} field(s), got {} field(s)",
                            col_meta.len(),
                            chunk_schema.fields().len()
                        )));
                    }
                    resolved_schema = chunk_schema;
                    initial_batches = batches;
                }
                PartitionPayload::JsonRows(rows) if !rows.is_empty() => {
                    initial_batches = vec![json_rows_to_record_batch(&resolved_schema, &rows)?];
                }
                _ => {}
            }
        }

        let remaining: Vec<PartitionSource> = sources_iter.collect();
        let channel_cap = concurrency.saturating_mul(2).max(4);
        let (tx, rx) = mpsc::channel::<Result<RecordBatch, TransportError>>(channel_cap);

        let producer_schema = Arc::clone(&resolved_schema);
        let producer_rest = Arc::clone(&self.rest);
        let producer_dl = self.downloader.clone();
        let producer_cancel = Arc::clone(&cancel_ctx.signal);

        let producer_task = tokio::spawn(async move {
            for batch in initial_batches {
                if producer_cancel.is_cancelled() {
                    let _ = tx.send(Err(TransportError::Cancelled)).await;
                    return;
                }
                if tx.send(Ok(batch)).await.is_err() {
                    return;
                }
            }

            if remaining.is_empty() {
                return;
            }

            let mut prefetched = stream::iter(remaining)
                .map(|src| {
                    let rest = Arc::clone(&producer_rest);
                    let dl = producer_dl.clone();
                    async move { fetch_partition_payload(&rest, &dl, src).await }
                })
                .buffered(concurrency);

            while let Some(fetched) = prefetched.next().await {
                if producer_cancel.is_cancelled() {
                    let _ = tx.send(Err(TransportError::Cancelled)).await;
                    return;
                }
                match fetched {
                    Ok(Some(payload)) => {
                        match decode_partition_to_batches(&producer_schema, payload, max_bytes) {
                            Ok(batches) => {
                                for batch in batches {
                                    if producer_cancel.is_cancelled() {
                                        let _ = tx.send(Err(TransportError::Cancelled)).await;
                                        return;
                                    }
                                    if tx.send(Ok(batch)).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Err(err) => {
                                let _ = tx.send(Err(snowflake_error_to_transport(err))).await;
                                return;
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        let _ = tx.send(Err(snowflake_error_to_transport(err))).await;
                        return;
                    }
                }
            }
        });

        Ok(SnowflakeArrowStream::new(
            resolved_schema,
            rx,
            cancel_ctx.signal,
            cancel_handle,
            Some(producer_task),
        ))
    }

    /// Execute a SQL query and deliver Arrow IPC either inline (below `threshold_rows` and `64 KiB`)
    /// or inside a `/vtb-sf-*` `VTBARROW` shared-memory region.
    pub async fn select_to_arrow(
        &self,
        sql: &str,
        opts: &SnowflakeQueryOptions,
        threshold_rows: usize,
    ) -> Result<ArrowIpcDelivery, SnowflakeError> {
        self.select_to_arrow_with_cancel(sql, opts, threshold_rows, None)
            .await
    }

    /// Execute a SQL query with an explicit per-request cancellation context and deliver Arrow IPC.
    pub async fn select_to_arrow_with_cancel(
        &self,
        sql: &str,
        opts: &SnowflakeQueryOptions,
        threshold_rows: usize,
        cancel_ctx: Option<Arc<RequestCancelContext>>,
    ) -> Result<ArrowIpcDelivery, SnowflakeError> {
        self.ensure_open()?;
        let (rewritten_sql, bindings) = rewrite_params_for_snowflake_rest(sql, &opts.parameters)?;
        let req_cancel = cancel_ctx.unwrap_or_else(|| Arc::new(RequestCancelContext::new()));
        let outcome = self
            .rest
            .submit_statement(
                &rewritten_sql,
                bindings,
                Some(&opts.context),
                opts.wait_timeout_secs,
                Self::resolve_query_timeout(opts),
                Some(&req_cancel.handle_slot),
                Some(&self.active_handle),
                Some(&req_cancel.signal),
                Some(&req_cancel.notify),
            )
            .await?;

        let col_meta = outcome.response.column_meta();
        let sources = collect_partition_sources(&outcome.statement_handle, &outcome.response);
        let max_bytes = self.rest.config().max_decompressed_chunk_bytes;
        let concurrency = self.rest.config().prefetch_concurrency.max(1);

        let is_arrow_format = outcome.response.effective_format() == "arrow"
            || sources.iter().any(|s| {
                matches!(
                    s,
                    PartitionSource::InlineArrow(_) | PartitionSource::ExternalUrl { .. }
                )
            });

        if is_arrow_format && !sources.is_empty() {
            let mut shm_stream = SnowflakeArrowShmStream::new(&col_meta, threshold_rows, max_bytes);
            let mut prefetched = stream::iter(sources)
                .map(|src| {
                    let rest = Arc::clone(&self.rest);
                    let dl = self.downloader.clone();
                    async move { fetch_partition_payload(&rest, &dl, src).await }
                })
                .buffered(concurrency);

            let fallback_schema = Arc::new(snowflake_schema_to_arrow(&col_meta)?);

            while let Some(fetched) = prefetched.next().await {
                if req_cancel.signal.is_cancelled() {
                    return Err(SnowflakeError::Cancelled(
                        "Snowflake Arrow fetch was cancelled".to_string(),
                    ));
                }
                if let Some(payload) = fetched? {
                    match payload {
                        PartitionPayload::ArrowBytes {
                            bytes,
                            compression_hint,
                        } => {
                            shm_stream.append_chunk(&bytes, compression_hint.as_deref())?;
                        }
                        PartitionPayload::JsonRows(rows) => {
                            if !rows.is_empty() {
                                let target_schema = shm_stream
                                    .canonical_schema()
                                    .map(|s| Arc::new(s.clone()))
                                    .unwrap_or_else(|| Arc::clone(&fallback_schema));
                                let batch = json_rows_to_record_batch(&target_schema, &rows)?;
                                shm_stream.append_record_batch(&batch)?;
                            }
                        }
                    }
                }
            }
            return shm_stream.finish();
        }

        let fallback_schema = Arc::new(snowflake_schema_to_arrow(&col_meta)?);
        let mut canonical_schema: Option<SchemaRef> = None;
        let mut batches = Vec::new();
        let mut prefetched = stream::iter(sources)
            .map(|src| {
                let rest = Arc::clone(&self.rest);
                let dl = self.downloader.clone();
                async move { fetch_partition_payload(&rest, &dl, src).await }
            })
            .buffered(concurrency);
        while let Some(fetched) = prefetched.next().await {
            if req_cancel.signal.is_cancelled() {
                return Err(SnowflakeError::Cancelled(
                    "Snowflake Arrow fetch was cancelled".to_string(),
                ));
            }
            if let Some(payload) = fetched? {
                match payload {
                    PartitionPayload::ArrowBytes {
                        bytes,
                        compression_hint,
                    } if !bytes.is_empty() => {
                        let (chunk_schema, part_batches) = decode_arrow_ipc_payload(
                            &bytes,
                            compression_hint.as_deref(),
                            max_bytes,
                        )?;
                        if let Some(ref expected) = canonical_schema {
                            if !schemas_compatible(expected.as_ref(), chunk_schema.as_ref()) {
                                return Err(SnowflakeError::Codec(format!(
                                    "Snowflake Arrow IPC partition schema mismatch: expected {} field(s), got {} field(s)",
                                    expected.fields().len(),
                                    chunk_schema.fields().len()
                                )));
                            }
                        } else {
                            if !col_meta.is_empty() && chunk_schema.fields().len() != col_meta.len()
                            {
                                return Err(SnowflakeError::Codec(format!(
                                    "Snowflake Arrow IPC partition 0 column count mismatch: expected {} field(s), got {} field(s)",
                                    col_meta.len(),
                                    chunk_schema.fields().len()
                                )));
                            }
                            canonical_schema = Some(chunk_schema);
                        }
                        batches.extend(part_batches);
                    }
                    PartitionPayload::ArrowBytes { .. } => {}
                    PartitionPayload::JsonRows(rows) if !rows.is_empty() => {
                        let target = canonical_schema
                            .as_ref()
                            .map(Arc::clone)
                            .unwrap_or_else(|| Arc::clone(&fallback_schema));
                        batches.push(json_rows_to_record_batch(&target, &rows)?);
                    }
                    PartitionPayload::JsonRows(_) => {}
                }
            }
        }
        let delivery_schema = canonical_schema.unwrap_or(fallback_schema);
        deliver_record_batches(&delivery_schema, &batches, threshold_rows)
    }

    /// Execute a SQL query and collect all Arrow [`RecordBatch`] values via [`SnowflakeArrowStream`].
    pub async fn stream_arrow_batches(
        &self,
        sql: &str,
        opts: &SnowflakeQueryOptions,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), SnowflakeError> {
        let mut stream = self.query_arrow_stream(sql, opts).await?;
        let schema = stream.schema();
        let mut batches = Vec::new();
        while let Some(item) = stream.next_batch().await {
            let batch = item.map_err(|err| match err {
                TransportError::Cancelled => SnowflakeError::Cancelled(err.to_string()),
                TransportError::Closed => SnowflakeError::Closed,
                TransportError::Timeout(_) => SnowflakeError::Timeout(err.to_string()),
                TransportError::InvalidConfig(msg) => SnowflakeError::Codec(msg),
                other => SnowflakeError::Http(other.to_string()),
            })?;
            batches.push(batch);
        }
        Ok((schema, batches))
    }

    /// Execute a SQL statement and materialize tabular rows, column metadata, and execution stats.
    pub async fn execute_statement(
        &self,
        sql: &str,
        opts: &SnowflakeQueryOptions,
    ) -> Result<SnowflakeQueryResult, SnowflakeError> {
        self.execute_statement_with_cancel(sql, opts, None).await
    }

    /// Execute a SQL statement with an explicit per-request cancellation context.
    pub async fn execute_statement_with_cancel(
        &self,
        sql: &str,
        opts: &SnowflakeQueryOptions,
        cancel_ctx: Option<Arc<RequestCancelContext>>,
    ) -> Result<SnowflakeQueryResult, SnowflakeError> {
        self.ensure_open()?;
        let (rewritten_sql, bindings) = rewrite_params_for_snowflake_rest(sql, &opts.parameters)?;
        let req_cancel = cancel_ctx.unwrap_or_else(|| Arc::new(RequestCancelContext::new()));
        let outcome = self
            .rest
            .submit_statement(
                &rewritten_sql,
                bindings,
                Some(&opts.context),
                opts.wait_timeout_secs,
                Self::resolve_query_timeout(opts),
                Some(&req_cancel.handle_slot),
                Some(&self.active_handle),
                Some(&req_cancel.signal),
                Some(&req_cancel.notify),
            )
            .await?;

        let schema_meta = outcome.response.column_meta();
        let columns: Vec<String> = schema_meta.iter().map(|c| c.name.clone()).collect();
        let format = outcome.response.effective_format();
        let partition_count = outcome.response.partition_count();
        let dml_rows = outcome
            .response
            .stats
            .as_ref()
            .and_then(|s| s.dml_affected_rows());
        let sql_state = outcome.response.sql_state.clone();
        let sources = collect_partition_sources(&outcome.statement_handle, &outcome.response);
        let max_bytes = self.rest.config().max_decompressed_chunk_bytes;
        let concurrency = self.rest.config().prefetch_concurrency.max(1);
        let mut canonical_arrow_schema: Option<SchemaRef> = None;

        let mut rows: Vec<Vec<SnowflakeCellValue>> = Vec::new();
        let mut prefetched = stream::iter(sources)
            .map(|src| {
                let rest = Arc::clone(&self.rest);
                let dl = self.downloader.clone();
                async move { fetch_partition_payload(&rest, &dl, src).await }
            })
            .buffered(concurrency);

        while let Some(fetched) = prefetched.next().await {
            if req_cancel.signal.is_cancelled() {
                return Err(SnowflakeError::Cancelled(
                    "Snowflake statement fetch was cancelled".to_string(),
                ));
            }
            if let Some(payload) = fetched? {
                match payload {
                    PartitionPayload::JsonRows(raw_rows) => {
                        rows.extend(json_rows_to_cells(&schema_meta, &raw_rows)?);
                    }
                    PartitionPayload::ArrowBytes {
                        bytes,
                        compression_hint,
                    } if !bytes.is_empty() => {
                        let (chunk_schema, batches) = decode_arrow_ipc_payload(
                            &bytes,
                            compression_hint.as_deref(),
                            max_bytes,
                        )?;
                        if let Some(ref expected) = canonical_arrow_schema {
                            if !schemas_compatible(expected.as_ref(), chunk_schema.as_ref()) {
                                return Err(SnowflakeError::Codec(format!(
                                    "Snowflake Arrow IPC partition schema mismatch: expected {} field(s), got {} field(s)",
                                    expected.fields().len(),
                                    chunk_schema.fields().len()
                                )));
                            }
                        } else {
                            if !schema_meta.is_empty()
                                && chunk_schema.fields().len() != schema_meta.len()
                            {
                                return Err(SnowflakeError::Codec(format!(
                                    "Snowflake Arrow IPC partition 0 column count mismatch: expected {} field(s), got {} field(s)",
                                    schema_meta.len(),
                                    chunk_schema.fields().len()
                                )));
                            }
                            canonical_arrow_schema = Some(chunk_schema);
                        }
                        rows.extend(record_batches_to_rows(&batches)?);
                    }
                    PartitionPayload::ArrowBytes { .. } => {}
                }
            }
        }

        let total_rows = outcome
            .response
            .result_set_meta_data
            .as_ref()
            .and_then(|m| m.num_rows)
            .unwrap_or(rows.len() as u64);

        Ok(SnowflakeQueryResult {
            columns,
            schema: schema_meta,
            rows,
            total_rows,
            statement_handle: if outcome.statement_handle.is_empty() {
                None
            } else {
                Some(outcome.statement_handle)
            },
            num_dml_affected_rows: dml_rows,
            format,
            partition_count,
            sql_state,
        })
    }

    /// Execute a SQL query and return only decoded tabular rows.
    pub async fn query_rows(
        &self,
        sql: &str,
        opts: &SnowflakeQueryOptions,
    ) -> Result<Vec<Vec<SnowflakeCellValue>>, SnowflakeError> {
        Ok(self.execute_statement(sql, opts).await?.rows)
    }

    /// Cancel either an explicitly provided `statement_handle` or the currently active handle.
    pub async fn cancel_statement(
        &self,
        statement_handle: Option<&str>,
    ) -> Result<(), SnowflakeError> {
        self.ensure_open()?;
        let target = statement_handle
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                self.active_handle
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone()
                    .filter(|s| !s.is_empty())
            });
        if let Some(handle) = target {
            self.rest.cancel_statement(&handle).await?;
        }
        Ok(())
    }

    /// Execute a lightweight `SELECT 1` health probe.
    pub async fn ping(&self) -> Result<bool, SnowflakeError> {
        self.ping_with_cancel(None).await
    }

    /// Execute a lightweight `SELECT 1` health probe with an explicit per-request cancel context.
    pub async fn ping_with_cancel(
        &self,
        cancel_ctx: Option<Arc<RequestCancelContext>>,
    ) -> Result<bool, SnowflakeError> {
        self.ensure_open()?;
        let _ = self
            .execute_statement_with_cancel(
                "SELECT 1",
                &SnowflakeQueryOptions::default(),
                cancel_ctx,
            )
            .await?;
        Ok(true)
    }

    /// Close this client idempotently, releasing any password/MFA remote session.
    pub async fn close(&self) -> Result<(), SnowflakeError> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.rest.close().await;
        Ok(())
    }

    /// Parse optional `session_parameters_json` into a `BTreeMap<String, String>`.
    pub fn parse_session_parameters_json(
        raw: Option<&str>,
    ) -> Result<BTreeMap<String, String>, SnowflakeError> {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(BTreeMap::new());
        };
        serde_json::from_str::<BTreeMap<String, String>>(text).map_err(|err| {
            SnowflakeError::InvalidArgument(format!("invalid session_parameters_json: {err}"))
        })
    }
}
