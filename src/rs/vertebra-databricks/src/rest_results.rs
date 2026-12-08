//! REST v2.0 result pagination, 4-way concurrent presigned prefetch, and streaming SHM assembly.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::stream::{self, StreamExt as _};
use vertebra_core::shm::ShmRegion;

use crate::arrow_ipc::{
    DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES, DatabricksArrowShmStream, decompress_lz4_frame,
};
use crate::codec::{DatabricksCellValue, DatabricksColumnSchema, DatabricksQueryOptions};
use crate::download::{DownloadError, PRESIGNED_PREFETCH_CONCURRENCY};
use crate::errors::DatabricksError;
use crate::rest_client::RestStatementClient;
use crate::rest_models::{
    ExternalLinkChunk, StatementResponse, StatementResultData, decode_inline_rows,
    manifest_compression, schema_from_manifest,
};

/// Shared statement metadata returned alongside REST execution outcomes.
#[derive(Clone, Debug, Default)]
pub struct StatementOutcomeMeta {
    pub statement_id: String,
    pub schema: Vec<DatabricksColumnSchema>,
    pub total_rows: u64,
    pub total_byte_count: Option<u64>,
    pub truncated: bool,
    pub disposition: String,
    pub format: String,
    pub compression: Option<String>,
}

/// Raw REST execution outcome producing either uncompressed Arrow IPC streams or inline rows.
#[derive(Debug)]
pub enum RestExecutionOutcome {
    ArrowStreams {
        metadata: StatementOutcomeMeta,
        streams: Vec<Bytes>,
    },
    InlineRows {
        metadata: StatementOutcomeMeta,
        rows: Vec<Vec<DatabricksCellValue>>,
    },
}

/// Streaming REST execution outcome writing external Arrow chunks directly into `ShmArrowStreamWriter`.
pub enum RestArrowShmOutcome {
    Shm {
        metadata: StatementOutcomeMeta,
        shm_name: String,
        byte_len: usize,
        row_count: usize,
        region: Arc<ShmRegion>,
    },
    InlineRows {
        metadata: StatementOutcomeMeta,
        rows: Vec<Vec<DatabricksCellValue>>,
    },
}

#[derive(Clone, Debug)]
struct LinkTask {
    chunk_index: u64,
    position_in_chunk: usize,
    link: ExternalLinkChunk,
}

fn next_pagination_target(chunk: &StatementResultData) -> Option<(Option<String>, Option<u64>)> {
    let link_next_internal = chunk
        .external_links
        .as_ref()
        .and_then(|links| links.last())
        .and_then(|last| last.next_chunk_internal_link.clone());
    let link_next_index = chunk
        .external_links
        .as_ref()
        .and_then(|links| links.last())
        .and_then(|last| last.next_chunk_index);

    let internal = chunk
        .next_chunk_internal_link
        .clone()
        .or(link_next_internal)
        .filter(|s| !s.trim().is_empty());
    let index = chunk.next_chunk_index.or(link_next_index);
    if internal.is_some() || index.is_some() {
        Some((internal, index))
    } else {
        None
    }
}

fn build_metadata(resp: &StatementResponse, is_inline: bool) -> (StatementOutcomeMeta, bool) {
    let manifest = resp.manifest.as_ref();
    let schema = manifest.map(schema_from_manifest).unwrap_or_default();
    let compression_str = manifest_compression(manifest);
    let is_lz4 = compression_str.eq_ignore_ascii_case("LZ4_FRAME");
    let format = manifest.and_then(|m| m.format.clone()).unwrap_or_else(|| {
        if is_inline {
            "JSON_ARRAY".to_string()
        } else {
            "ARROW_STREAM".to_string()
        }
    });
    let disposition = if is_inline {
        "INLINE".to_string()
    } else {
        "EXTERNAL_LINKS".to_string()
    };
    let meta = StatementOutcomeMeta {
        statement_id: resp.statement_id.clone(),
        schema,
        total_rows: manifest.and_then(|m| m.total_row_count).unwrap_or(0),
        total_byte_count: manifest.and_then(|m| m.total_byte_count),
        truncated: manifest.and_then(|m| m.truncated).unwrap_or(false),
        disposition,
        format,
        compression: manifest.and_then(|m| m.result_compression.clone()),
    };
    (meta, is_lz4)
}

fn is_inline_response(resp: &StatementResponse) -> bool {
    if resp.result.as_ref().is_some_and(|r| r.data_array.is_some()) {
        return true;
    }
    if resp
        .result
        .as_ref()
        .is_some_and(|r| r.external_links.is_some())
    {
        return false;
    }
    resp.manifest
        .as_ref()
        .and_then(|m| m.format.as_deref())
        .is_some_and(|f| f.eq_ignore_ascii_case("JSON_ARRAY"))
}

impl RestStatementClient {
    async fn fetch_next_chunk(
        &self,
        statement_id: &str,
        internal_link: Option<String>,
        next_index: Option<u64>,
    ) -> Result<StatementResultData, DatabricksError> {
        if let Some(link) = internal_link {
            self.get_internal_link(&link).await
        } else if let Some(idx) = next_index {
            self.get_chunk(statement_id, idx).await
        } else {
            Err(DatabricksError::Codec(
                "pagination requested with neither internal link nor chunk index".to_string(),
            ))
        }
    }

    async fn collect_inline_rows(
        &self,
        statement_id: &str,
        schema: &[DatabricksColumnSchema],
        first_chunk: Option<StatementResultData>,
    ) -> Result<Vec<Vec<DatabricksCellValue>>, DatabricksError> {
        let mut rows = Vec::new();
        let mut visited_indices: HashSet<u64> = HashSet::new();
        let mut current = first_chunk;

        while let Some(chunk) = current {
            visited_indices.insert(chunk.chunk_index);
            if let Some(ref data_array) = chunk.data_array {
                rows.extend(decode_inline_rows(schema, data_array)?);
            }
            if let Some((internal, next_idx)) = next_pagination_target(&chunk) {
                if let Some(idx) = next_idx
                    && visited_indices.contains(&idx)
                {
                    break;
                }
                current = Some(
                    self.fetch_next_chunk(statement_id, internal, next_idx)
                        .await?,
                );
            } else {
                break;
            }
        }
        Ok(rows)
    }

    async fn collect_external_links(
        &self,
        statement_id: &str,
        first_chunk: Option<StatementResultData>,
    ) -> Result<Vec<LinkTask>, DatabricksError> {
        let mut tasks = Vec::new();
        let mut visited_indices: HashSet<u64> = HashSet::new();
        let mut current = first_chunk;

        while let Some(chunk) = current {
            visited_indices.insert(chunk.chunk_index);
            if let Some(ref links) = chunk.external_links {
                for (pos, link) in links.iter().enumerate() {
                    let chunk_idx = if link.chunk_index == 0 && chunk.chunk_index != 0 {
                        chunk.chunk_index
                    } else {
                        link.chunk_index
                    };
                    tasks.push(LinkTask {
                        chunk_index: chunk_idx,
                        position_in_chunk: pos,
                        link: link.clone(),
                    });
                }
            }
            if let Some((internal, next_idx)) = next_pagination_target(&chunk) {
                if let Some(idx) = next_idx
                    && visited_indices.contains(&idx)
                {
                    break;
                }
                current = Some(
                    self.fetch_next_chunk(statement_id, internal, next_idx)
                        .await?,
                );
            } else {
                break;
            }
        }

        Ok(tasks)
    }

    async fn download_link_with_refresh(
        &self,
        statement_id: &str,
        task: LinkTask,
    ) -> Result<(Bytes, Option<usize>), DatabricksError> {
        let row_count = task.link.row_count.and_then(|r| usize::try_from(r).ok());
        match self
            .downloader()
            .download(&task.link.external_link, task.link.http_headers.as_ref())
            .await
        {
            Ok(bytes) => Ok((bytes, row_count)),
            Err(DownloadError::Expired { .. }) => {
                let refreshed_chunk = self.get_chunk(statement_id, task.chunk_index).await?;
                let refreshed_link = refreshed_chunk
                    .external_links
                    .as_ref()
                    .and_then(|links| {
                        links
                            .get(task.position_in_chunk)
                            .or_else(|| links.first())
                    })
                    .ok_or_else(|| {
                        DatabricksError::Codec(format!(
                            "refreshed chunk {} for statement `{statement_id}` contained no external_links",
                            task.chunk_index
                        ))
                    })?;
                let bytes = self
                    .downloader()
                    .download(
                        &refreshed_link.external_link,
                        refreshed_link.http_headers.as_ref(),
                    )
                    .await
                    .map_err(DownloadError::into_databricks_error)?;
                Ok((bytes, row_count))
            }
            Err(other) => Err(other.into_databricks_error()),
        }
    }

    /// Execute a SQL statement over REST v2.0 and collect either uncompressed Arrow IPC streams
    /// or decoded `INLINE` rows.
    pub async fn execute_raw(
        &self,
        sql: &str,
        opts: &DatabricksQueryOptions,
        active_id: &Arc<Mutex<Option<String>>>,
    ) -> Result<RestExecutionOutcome, DatabricksError> {
        let resp = self.submit_and_wait(sql, opts, active_id).await?;
        let inline = is_inline_response(&resp);
        let (metadata, is_lz4) = build_metadata(&resp, inline);
        let statement_id = metadata.statement_id.clone();

        if inline {
            let rows = self
                .collect_inline_rows(&statement_id, &metadata.schema, resp.result)
                .await?;
            return Ok(RestExecutionOutcome::InlineRows { metadata, rows });
        }

        let tasks = self
            .collect_external_links(&statement_id, resp.result)
            .await?;
        let mut streams = Vec::with_capacity(tasks.len());
        let mut prefetch = stream::iter(tasks)
            .map(|task| {
                let stmt_id = statement_id.clone();
                async move { self.download_link_with_refresh(&stmt_id, task).await }
            })
            .buffered(PRESIGNED_PREFETCH_CONCURRENCY);

        while let Some(chunk_res) = prefetch.next().await {
            let (raw, _row_count) = chunk_res?;
            if is_lz4 {
                let decompressed =
                    decompress_lz4_frame(&raw, DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES)?;
                streams.push(Bytes::from(decompressed));
            } else {
                streams.push(raw);
            }
        }

        Ok(RestExecutionOutcome::ArrowStreams { metadata, streams })
    }

    /// Execute a SQL statement over REST v2.0, streaming decompressed `EXTERNAL_LINKS` Arrow IPC
    /// chunks directly into `ShmArrowStreamWriter` with 4-way bounded prefetch concurrency.
    pub async fn execute_arrow_shm_raw(
        &self,
        sql: &str,
        opts: &DatabricksQueryOptions,
        active_id: &Arc<Mutex<Option<String>>>,
    ) -> Result<RestArrowShmOutcome, DatabricksError> {
        let resp = self.submit_and_wait(sql, opts, active_id).await?;
        let inline = is_inline_response(&resp);
        let (metadata, is_lz4) = build_metadata(&resp, inline);
        let statement_id = metadata.statement_id.clone();

        if inline {
            let rows = self
                .collect_inline_rows(&statement_id, &metadata.schema, resp.result)
                .await?;
            return Ok(RestArrowShmOutcome::InlineRows { metadata, rows });
        }

        let tasks = self
            .collect_external_links(&statement_id, resp.result)
            .await?;
        let mut shm_stream = DatabricksArrowShmStream::new(&metadata.schema)?;
        let mut prefetch = stream::iter(tasks)
            .map(|task| {
                let stmt_id = statement_id.clone();
                async move { self.download_link_with_refresh(&stmt_id, task).await }
            })
            .buffered(PRESIGNED_PREFETCH_CONCURRENCY);

        while let Some(chunk_res) = prefetch.next().await {
            let (raw, row_count) = chunk_res?;
            shm_stream.append_compressed_or_raw(&raw, is_lz4, row_count)?;
        }

        let (shm_name, byte_len, row_count, region) = shm_stream.finish()?;
        Ok(RestArrowShmOutcome::Shm {
            metadata,
            shm_name,
            byte_len,
            row_count,
            region,
        })
    }
}
