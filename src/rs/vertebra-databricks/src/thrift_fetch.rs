//! Thrift result page consumption, Arrow batch assembly, and 4-way concurrent Cloud Fetch streaming.

use std::sync::{Arc, Mutex};

use arrow_ipc::{MessageHeader, root_as_message};
use bytes::Bytes;
use futures_util::stream::{self, StreamExt as _};
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::ARROW_IPC_EOS_MARKER;

use crate::arrow_ipc::{
    DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES, DatabricksArrowShmStream, arrow_schema_from_columns,
    decompress_lz4_frame, encode_empty_schema_ipc,
};
use crate::codec::{DatabricksCellValue, DatabricksColumnSchema, DatabricksQueryOptions};
use crate::download::{DownloadError, PRESIGNED_PREFETCH_CONCURRENCY};
use crate::errors::DatabricksError;
use crate::thrift_client::{ThriftHttpClient, ThriftOperation};
use crate::thrift_decode::{
    ArrowBatch, FetchResultsPage, TRowSetData, ThriftResultLink, decode_fetch_results_resp,
    tcolumns_to_rows,
};
use crate::thrift_types::{
    FetchOrientation, TOperationHandle, encode_fetch_results_req_with_orientation,
};

/// Raw Thrift execution outcome producing either uncompressed Arrow IPC streams or columnar rows.
#[derive(Debug)]
pub enum ThriftExecutionOutcome {
    ArrowStreams {
        schema: Vec<DatabricksColumnSchema>,
        streams: Vec<Bytes>,
        operation_id: String,
    },
    Rows {
        schema: Vec<DatabricksColumnSchema>,
        rows: Vec<Vec<DatabricksCellValue>>,
        operation_id: String,
    },
}

/// Streaming Thrift execution outcome writing Arrow batches and Cloud Fetch links directly into SHM.
pub enum ThriftArrowShmOutcome {
    Shm {
        schema: Vec<DatabricksColumnSchema>,
        shm_name: String,
        byte_len: usize,
        row_count: usize,
        region: Arc<ShmRegion>,
        operation_id: String,
    },
    Rows {
        schema: Vec<DatabricksColumnSchema>,
        rows: Vec<Vec<DatabricksCellValue>>,
        operation_id: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ObservedKind {
    None,
    Arrow,
    Columns,
}

fn strip_trailing_eos(raw: &[u8]) -> &[u8] {
    raw.strip_suffix(&ARROW_IPC_EOS_MARKER).unwrap_or(raw)
}

fn starts_with_arrow_schema_message(raw: &[u8]) -> bool {
    if raw.len() < 8 || raw[..4] != [0xFF, 0xFF, 0xFF, 0xFF] {
        return false;
    }
    let meta_size = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]) as usize;
    if meta_size == 0 || raw.len() < 8 + meta_size {
        return false;
    }
    root_as_message(&raw[8..8 + meta_size])
        .is_ok_and(|msg| msg.header_type() == MessageHeader::Schema)
}

fn resolve_arrow_schema_prefix(
    arrow_schema: Option<&[u8]>,
    fallback_columns: &[DatabricksColumnSchema],
) -> Result<Vec<u8>, DatabricksError> {
    if let Some(raw) = arrow_schema
        && !raw.is_empty()
    {
        return Ok(strip_trailing_eos(raw).to_vec());
    }
    let arrow_schema = arrow_schema_from_columns(fallback_columns)?;
    let empty_ipc = encode_empty_schema_ipc(&arrow_schema)?;
    Ok(strip_trailing_eos(&empty_ipc).to_vec())
}

struct AssembledBatch {
    ipc_bytes: Vec<u8>,
    row_count: Option<usize>,
}

fn assemble_arrow_batch_stream(
    batch: &ArrowBatch,
    lz4_compressed: bool,
    schema_prefix: &[u8],
) -> Result<Option<AssembledBatch>, DatabricksError> {
    if batch.batch.is_empty() {
        return Ok(None);
    }
    let payload = if lz4_compressed {
        decompress_lz4_frame(&batch.batch, DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES)?
    } else {
        batch.batch.clone()
    };
    if payload.is_empty() {
        return Ok(None);
    }
    let row_count = usize::try_from(batch.row_count).ok();
    if starts_with_arrow_schema_message(&payload) {
        if payload.ends_with(&ARROW_IPC_EOS_MARKER) {
            return Ok(Some(AssembledBatch {
                ipc_bytes: payload,
                row_count,
            }));
        }
        let mut out = Vec::with_capacity(payload.len() + ARROW_IPC_EOS_MARKER.len());
        out.extend_from_slice(&payload);
        out.extend_from_slice(&ARROW_IPC_EOS_MARKER);
        return Ok(Some(AssembledBatch {
            ipc_bytes: out,
            row_count,
        }));
    }

    let needs_eos = !payload.ends_with(&ARROW_IPC_EOS_MARKER);
    let extra = if needs_eos {
        ARROW_IPC_EOS_MARKER.len()
    } else {
        0
    };
    let mut out = Vec::with_capacity(schema_prefix.len() + payload.len() + extra);
    out.extend_from_slice(schema_prefix);
    out.extend_from_slice(&payload);
    if needs_eos {
        out.extend_from_slice(&ARROW_IPC_EOS_MARKER);
    }
    Ok(Some(AssembledBatch {
        ipc_bytes: out,
        row_count,
    }))
}

const MAX_EMPTY_REFRESH_PAGES: usize = 8;

async fn fetch_page_with_orientation(
    client: &ThriftHttpClient,
    op_handle: &TOperationHandle,
    orientation: FetchOrientation,
) -> Result<FetchResultsPage, DatabricksError> {
    let req = encode_fetch_results_req_with_orientation(
        client.next_seq(),
        op_handle,
        orientation,
        client.config().fetch_rows_per_rpc.max(1),
    )?;
    let resp_bytes = client.call(req).await?;
    let page = decode_fetch_results_resp(&resp_bytes)?;
    page.status.check()?;
    Ok(page)
}

async fn fetch_next_page(
    client: &ThriftHttpClient,
    op_handle: &TOperationHandle,
) -> Result<FetchResultsPage, DatabricksError> {
    fetch_page_with_orientation(client, op_handle, FetchOrientation::Next).await
}

async fn refresh_result_link(
    client: &ThriftHttpClient,
    op_handle: &TOperationHandle,
    seq_idx: usize,
    target: &ThriftResultLink,
    refresh_lock: &tokio::sync::Mutex<()>,
) -> Result<Option<ThriftResultLink>, DatabricksError> {
    let _guard = refresh_lock.lock().await;
    let mut orientation = FetchOrientation::First;
    let mut seen_idx = 0usize;
    let mut fallback_match: Option<ThriftResultLink> = None;
    let mut empty_pages = 0usize;

    loop {
        let page = fetch_page_with_orientation(client, op_handle, orientation).await?;
        let has_more = page.has_more_rows;
        match page.rows {
            TRowSetData::ResultLinks(links) => {
                if links.is_empty() {
                    empty_pages += 1;
                    if !has_more || empty_pages >= MAX_EMPTY_REFRESH_PAGES {
                        break;
                    }
                } else {
                    empty_pages = 0;
                    for candidate in links {
                        if candidate.start_row_offset == target.start_row_offset {
                            if seen_idx == seq_idx || target.row_count > 0 {
                                return Ok(Some(candidate));
                            }
                            if fallback_match.is_none() {
                                fallback_match = Some(candidate);
                            }
                        }
                        seen_idx += 1;
                    }
                }
            }
            _ => {
                empty_pages += 1;
                if !has_more || empty_pages >= MAX_EMPTY_REFRESH_PAGES {
                    break;
                }
            }
        }
        if !has_more {
            break;
        }
        orientation = FetchOrientation::Next;
    }

    Ok(fallback_match)
}

async fn download_result_link_with_refresh(
    client: &ThriftHttpClient,
    op_handle: &TOperationHandle,
    closed_by_server: bool,
    refresh_lock: &tokio::sync::Mutex<()>,
    seq_idx: usize,
    link: &ThriftResultLink,
) -> Result<(Bytes, Option<usize>), DatabricksError> {
    let initial_row_count = usize::try_from(link.row_count).ok();
    match client
        .downloader()
        .download(&link.file_link, link.http_headers.as_ref())
        .await
    {
        Ok(bytes) => Ok((bytes, initial_row_count)),
        Err(expired @ DownloadError::Expired { .. }) => {
            if closed_by_server {
                return Err(expired.into_databricks_error());
            }
            let Some(refreshed) =
                refresh_result_link(client, op_handle, seq_idx, link, refresh_lock).await?
            else {
                return Err(expired.into_databricks_error());
            };
            let refreshed_row_count = usize::try_from(refreshed.row_count)
                .ok()
                .or(initial_row_count);
            let bytes = client
                .downloader()
                .download(&refreshed.file_link, refreshed.http_headers.as_ref())
                .await
                .map_err(DownloadError::into_databricks_error)?;
            Ok((bytes, refreshed_row_count))
        }
        Err(other) => Err(other.into_databricks_error()),
    }
}

async fn close_if_needed(client: &ThriftHttpClient, op_handle: &TOperationHandle, closed: bool) {
    if !closed {
        let _ = client.close_operation(op_handle).await;
    }
}

async fn fetch_all_inner(
    client: &ThriftHttpClient,
    op: &mut ThriftOperation,
) -> Result<ThriftExecutionOutcome, DatabricksError> {
    let operation_id = op.handle.operation_id.guid_hex();
    let schema = op
        .metadata
        .as_ref()
        .map(|m| m.schema.clone())
        .unwrap_or_default();
    let lz4_compressed = op.metadata.as_ref().is_some_and(|m| m.lz4_compressed);
    let arrow_schema_bytes = op
        .metadata
        .as_ref()
        .and_then(|m| m.arrow_schema.as_deref())
        .map(<[u8]>::to_vec);

    if !op.handle.has_result_set {
        return Ok(ThriftExecutionOutcome::Rows {
            schema,
            rows: Vec::new(),
            operation_id,
        });
    }

    let mut kind = if arrow_schema_bytes.is_some() {
        ObservedKind::Arrow
    } else {
        ObservedKind::None
    };
    let mut schema_prefix: Option<Vec<u8>> = None;
    let mut streams: Vec<Bytes> = Vec::new();
    let mut rows: Vec<Vec<DatabricksCellValue>> = Vec::new();
    let mut all_links: Vec<(usize, ThriftResultLink)> = Vec::new();

    let mut pending_page = op.first_page.take();
    let mut need_fetch = pending_page.is_none();

    loop {
        let page = if let Some(first) = pending_page.take() {
            first.status.check()?;
            first
        } else if need_fetch {
            fetch_next_page(client, &op.handle).await?
        } else {
            break;
        };

        need_fetch = page.has_more_rows;
        match page.rows {
            TRowSetData::ArrowBatches(batches) => {
                kind = ObservedKind::Arrow;
                let prefix = match schema_prefix {
                    Some(ref p) => p.as_slice(),
                    None => {
                        let resolved =
                            resolve_arrow_schema_prefix(arrow_schema_bytes.as_deref(), &schema)?;
                        schema_prefix = Some(resolved);
                        schema_prefix.as_deref().expect("initialized")
                    }
                };
                for batch in &batches {
                    if let Some(assembled) =
                        assemble_arrow_batch_stream(batch, lz4_compressed, prefix)?
                    {
                        streams.push(Bytes::from(assembled.ipc_bytes));
                    }
                }
            }
            TRowSetData::ResultLinks(links) => {
                kind = ObservedKind::Arrow;
                for link in links {
                    let seq_idx = all_links.len();
                    all_links.push((seq_idx, link));
                }
            }
            TRowSetData::Columns(cols) => {
                kind = ObservedKind::Columns;
                rows.extend(tcolumns_to_rows(&cols)?);
            }
            TRowSetData::Empty => {}
        }

        if !need_fetch {
            break;
        }
    }

    if !all_links.is_empty() {
        all_links.sort_by_key(|(seq_idx, link)| (link.start_row_offset, *seq_idx));
        let op_handle = &op.handle;
        let closed_by_server = op.closed_by_server;
        let refresh_lock = tokio::sync::Mutex::new(());
        let mut prefetch = stream::iter(all_links)
            .map(|(seq_idx, link)| {
                let lock = &refresh_lock;
                async move {
                    let (bytes, _) = download_result_link_with_refresh(
                        client,
                        op_handle,
                        closed_by_server,
                        lock,
                        seq_idx,
                        &link,
                    )
                    .await?;
                    Ok::<Bytes, DatabricksError>(bytes)
                }
            })
            .buffered(PRESIGNED_PREFETCH_CONCURRENCY);

        while let Some(res) = prefetch.next().await {
            let raw = res?;
            if raw.is_empty() {
                continue;
            }
            if lz4_compressed {
                let decompressed =
                    decompress_lz4_frame(&raw, DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES)?;
                streams.push(Bytes::from(decompressed));
            } else {
                streams.push(raw);
            }
        }
    }

    match kind {
        ObservedKind::Arrow => Ok(ThriftExecutionOutcome::ArrowStreams {
            schema,
            streams,
            operation_id,
        }),
        ObservedKind::Columns | ObservedKind::None => Ok(ThriftExecutionOutcome::Rows {
            schema,
            rows,
            operation_id,
        }),
    }
}

/// Consume `op.first_page` and any remaining `FetchResults` pages, closing the operation afterwards.
pub(crate) async fn fetch_all(
    client: &ThriftHttpClient,
    mut op: ThriftOperation,
) -> Result<ThriftExecutionOutcome, DatabricksError> {
    let res = fetch_all_inner(client, &mut op).await;
    close_if_needed(client, &op.handle, op.closed_by_server).await;
    res
}

async fn fetch_all_to_shm_inner(
    client: &ThriftHttpClient,
    op: &mut ThriftOperation,
) -> Result<ThriftArrowShmOutcome, DatabricksError> {
    let operation_id = op.handle.operation_id.guid_hex();
    let schema = op
        .metadata
        .as_ref()
        .map(|m| m.schema.clone())
        .unwrap_or_default();
    let lz4_compressed = op.metadata.as_ref().is_some_and(|m| m.lz4_compressed);
    let arrow_schema_bytes = op
        .metadata
        .as_ref()
        .and_then(|m| m.arrow_schema.as_deref())
        .map(<[u8]>::to_vec);

    if !op.handle.has_result_set {
        return Ok(ThriftArrowShmOutcome::Rows {
            schema,
            rows: Vec::new(),
            operation_id,
        });
    }

    let mut kind = if arrow_schema_bytes.is_some() {
        ObservedKind::Arrow
    } else {
        ObservedKind::None
    };
    let mut schema_prefix: Option<Vec<u8>> = None;
    let mut shm_stream: Option<DatabricksArrowShmStream> = None;
    let mut rows: Vec<Vec<DatabricksCellValue>> = Vec::new();
    let mut all_links: Vec<(usize, ThriftResultLink)> = Vec::new();

    let mut pending_page = op.first_page.take();
    let mut need_fetch = pending_page.is_none();

    loop {
        let page = if let Some(first) = pending_page.take() {
            first.status.check()?;
            first
        } else if need_fetch {
            fetch_next_page(client, &op.handle).await?
        } else {
            break;
        };

        need_fetch = page.has_more_rows;
        match page.rows {
            TRowSetData::ArrowBatches(batches) => {
                kind = ObservedKind::Arrow;
                let prefix = match schema_prefix {
                    Some(ref p) => p.as_slice(),
                    None => {
                        let resolved =
                            resolve_arrow_schema_prefix(arrow_schema_bytes.as_deref(), &schema)?;
                        schema_prefix = Some(resolved);
                        schema_prefix.as_deref().expect("initialized")
                    }
                };
                if shm_stream.is_none() {
                    shm_stream = Some(DatabricksArrowShmStream::new(&schema)?);
                }
                let writer = shm_stream.as_mut().expect("shm_stream initialized");
                for batch in &batches {
                    if let Some(assembled) =
                        assemble_arrow_batch_stream(batch, lz4_compressed, prefix)?
                    {
                        writer.append_ipc_stream(&assembled.ipc_bytes, assembled.row_count)?;
                    }
                }
            }
            TRowSetData::ResultLinks(links) => {
                kind = ObservedKind::Arrow;
                for link in links {
                    let seq_idx = all_links.len();
                    all_links.push((seq_idx, link));
                }
            }
            TRowSetData::Columns(cols) => {
                kind = ObservedKind::Columns;
                rows.extend(tcolumns_to_rows(&cols)?);
            }
            TRowSetData::Empty => {}
        }

        if !need_fetch {
            break;
        }
    }

    if !all_links.is_empty() {
        all_links.sort_by_key(|(seq_idx, link)| (link.start_row_offset, *seq_idx));
        if shm_stream.is_none() {
            shm_stream = Some(DatabricksArrowShmStream::new(&schema)?);
        }
        let writer = shm_stream.as_mut().expect("shm_stream initialized");
        let op_handle = &op.handle;
        let closed_by_server = op.closed_by_server;
        let refresh_lock = tokio::sync::Mutex::new(());
        let mut prefetch = stream::iter(all_links)
            .map(|(seq_idx, link)| {
                let lock = &refresh_lock;
                async move {
                    download_result_link_with_refresh(
                        client,
                        op_handle,
                        closed_by_server,
                        lock,
                        seq_idx,
                        &link,
                    )
                    .await
                }
            })
            .buffered(PRESIGNED_PREFETCH_CONCURRENCY);

        while let Some(res) = prefetch.next().await {
            let (raw, known_rows) = res?;
            writer.append_compressed_or_raw(&raw, lz4_compressed, known_rows)?;
        }
    }

    match kind {
        ObservedKind::Arrow => {
            let writer = match shm_stream {
                Some(w) => w,
                None => DatabricksArrowShmStream::new(&schema)?,
            };
            let (shm_name, byte_len, row_count, region) = writer.finish()?;
            Ok(ThriftArrowShmOutcome::Shm {
                schema,
                shm_name,
                byte_len,
                row_count,
                region,
                operation_id,
            })
        }
        ObservedKind::Columns => Ok(ThriftArrowShmOutcome::Rows {
            schema,
            rows,
            operation_id,
        }),
        ObservedKind::None => {
            let writer = DatabricksArrowShmStream::new(&schema)?;
            let (shm_name, byte_len, row_count, region) = writer.finish()?;
            Ok(ThriftArrowShmOutcome::Shm {
                schema,
                shm_name,
                byte_len,
                row_count,
                region,
                operation_id,
            })
        }
    }
}

/// Stream Arrow batches and Cloud Fetch links directly into `ShmArrowStreamWriter`, closing the operation afterwards.
pub(crate) async fn fetch_all_to_shm(
    client: &ThriftHttpClient,
    mut op: ThriftOperation,
) -> Result<ThriftArrowShmOutcome, DatabricksError> {
    let res = fetch_all_to_shm_inner(client, &mut op).await;
    close_if_needed(client, &op.handle, op.closed_by_server).await;
    res
}

impl ThriftHttpClient {
    /// Execute a SQL statement over Thrift-over-HTTP and collect all Arrow streams or columnar rows.
    pub async fn execute_raw(
        &self,
        sql: &str,
        opts: &DatabricksQueryOptions,
        active_op: &Arc<Mutex<Option<TOperationHandle>>>,
    ) -> Result<ThriftExecutionOutcome, DatabricksError> {
        let op = self.run_statement(sql, opts, active_op).await?;
        fetch_all(self, op).await
    }

    /// Execute a SQL statement over Thrift-over-HTTP and stream Arrow batches or Cloud Fetch links
    /// directly into `ShmArrowStreamWriter`.
    pub async fn execute_arrow_shm_raw(
        &self,
        sql: &str,
        opts: &DatabricksQueryOptions,
        active_op: &Arc<Mutex<Option<TOperationHandle>>>,
    ) -> Result<ThriftArrowShmOutcome, DatabricksError> {
        let op = self.run_statement(sql, opts, active_op).await?;
        fetch_all_to_shm(self, op).await
    }
}
