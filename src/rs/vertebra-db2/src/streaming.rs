//! Streaming Arrow IPC (`UpstreamRowStream`, `Db2ArrowBatchChannel`) and progressive LOB
//! (`Db2LobChunkSource`, `Db2LobChannel`) execution over `justybase-db2` pull readers.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use vertebra_db::py_async::db_runtime_handle;

use crate::arrow_export::{
    Db2ColumnBuilder, Db2RowStream, ShmArrowBatchPart, append_upstream_value, build_arrow_schema,
    new_column_builders, next_shm_batch, stream_to_shm_region,
};
use crate::codecs::{Db2ColumnMeta, Db2Param, Db2SqlType, param_to_upstream};
use crate::connection::{Db2Connection, marks_broken};
use crate::errors::Db2Error;
use crate::pool::PooledDb2Connection;
use crate::runner::{infer_columns_from_values, run_with_timeout_handle, validate_and_plan};

/// Owned connection carried across streaming tasks, supporting both direct and pooled sessions.
pub enum Db2OwnedConn {
    Direct(Db2Connection),
    Pooled(PooledDb2Connection),
}

impl Db2OwnedConn {
    /// Mark the underlying connection broken so pooled connections release their slot on drop.
    pub fn mark_broken(&mut self) {
        match self {
            Self::Direct(conn) => conn.broken = true,
            Self::Pooled(pooled) => pooled.mark_broken(),
        }
    }

    /// Return a pooled connection cleanly or close a direct connection.
    pub async fn release_or_close(self) {
        match self {
            Self::Direct(mut conn) => {
                let _ = conn.close().await;
            }
            Self::Pooled(pooled) => {
                pooled.return_to_pool().await;
            }
        }
    }
}

impl Deref for Db2OwnedConn {
    type Target = Db2Connection;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Direct(conn) => conn,
            Self::Pooled(pooled) => pooled,
        }
    }
}

impl DerefMut for Db2OwnedConn {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Direct(conn) => conn,
            Self::Pooled(pooled) => pooled,
        }
    }
}

/// Pull-based adapter feeding borrowed [`justybase_db2::Db2RowReader::next_ref`] rows directly
/// into reusable columnar Arrow [`Db2ColumnBuilder`]s without per-row `Vec<Db2CellValue>` copies.
pub struct UpstreamRowStream<'r, 's> {
    columns: Vec<Db2ColumnMeta>,
    reader: &'r mut justybase_db2::Db2RowReader<'s>,
    pending_first_row: Option<Vec<justybase_db2::Db2Value>>,
}

impl<'r, 's> UpstreamRowStream<'r, 's> {
    /// Wrap an active [`justybase_db2::Db2RowReader`] for direct Arrow export using its DRDA
    /// `SQLDARD` column descriptors.
    pub fn new(reader: &'r mut justybase_db2::Db2RowReader<'s>) -> Self {
        let columns = reader
            .columns()
            .iter()
            .map(Db2ColumnMeta::from_upstream)
            .collect();
        Self {
            columns,
            reader,
            pending_first_row: None,
        }
    }

    /// Wrap an active [`justybase_db2::Db2RowReader`], inferring fallback column metadata from the
    /// first row only when the DRDA server omitted `SQLDARD` (as in synthetic replay fixtures).
    pub async fn open(reader: &'r mut justybase_db2::Db2RowReader<'s>) -> Result<Self, Db2Error> {
        Self::open_with_casing(reader, false).await
    }

    /// Wrap an active [`justybase_db2::Db2RowReader`], folding column names to lowercase when
    /// `lowercase` is `true` and falling back to first-row inference when `SQLDARD` is omitted.
    pub async fn open_with_casing(
        reader: &'r mut justybase_db2::Db2RowReader<'s>,
        lowercase: bool,
    ) -> Result<Self, Db2Error> {
        let mut columns: Vec<Db2ColumnMeta> = reader
            .columns()
            .iter()
            .map(|c| Db2ColumnMeta::from_upstream_with_casing(c, lowercase))
            .collect();
        let mut pending_first_row = None;
        if columns.is_empty()
            && let Some(first_row) = reader.next().await.map_err(Db2Error::from)?
        {
            columns = infer_columns_from_values(&first_row);
            pending_first_row = Some(first_row);
        }
        Ok(Self {
            columns,
            reader,
            pending_first_row,
        })
    }
}

impl Db2RowStream for UpstreamRowStream<'_, '_> {
    fn columns(&self) -> &[Db2ColumnMeta] {
        &self.columns
    }

    async fn next_into_builders(
        &mut self,
        builders: &mut [Db2ColumnBuilder],
    ) -> Result<bool, Db2Error> {
        if builders.len() != self.columns.len() {
            return Err(Db2Error::data(format!(
                "Arrow builder count {} does not match DRDA column count {}",
                builders.len(),
                self.columns.len()
            )));
        }
        if let Some(first_row) = self.pending_first_row.take() {
            if first_row.len() != self.columns.len() {
                return Err(Db2Error::data(format!(
                    "DRDA row width {} does not match column count {}",
                    first_row.len(),
                    self.columns.len()
                )));
            }
            for ((builder, col), val) in builders
                .iter_mut()
                .zip(self.columns.iter())
                .zip(first_row.iter())
            {
                let val_ref = justybase_db2::Db2ValueRef::from(val);
                append_upstream_value(builder, col, &val_ref)?;
            }
            return Ok(true);
        }
        let Some(row_ref) = self.reader.next_ref().await.map_err(Db2Error::from)? else {
            return Ok(false);
        };
        if row_ref.len() != self.columns.len() {
            return Err(Db2Error::data(format!(
                "DRDA row width {} does not match column count {}",
                row_ref.len(),
                self.columns.len()
            )));
        }
        for ((builder, col), val_ref) in builders
            .iter_mut()
            .zip(self.columns.iter())
            .zip(row_ref.iter())
        {
            append_upstream_value(builder, col, &val_ref)?;
        }
        Ok(true)
    }
}

/// Lazy single-batch Arrow IPC `VTBARROW` channel backed by a bounded producer task (`cap = 1`).
pub struct Db2ArrowBatchChannel {
    rx: Option<mpsc::Receiver<Result<ShmArrowBatchPart, Db2Error>>>,
    returned_conn: Option<oneshot::Receiver<Db2OwnedConn>>,
}

impl Db2ArrowBatchChannel {
    /// Construct a [`Db2ArrowBatchChannel`] from producer channels.
    pub(crate) fn from_channels(
        rx: mpsc::Receiver<Result<ShmArrowBatchPart, Db2Error>>,
        returned_conn: oneshot::Receiver<Db2OwnedConn>,
    ) -> Self {
        Self {
            rx: Some(rx),
            returned_conn: Some(returned_conn),
        }
    }

    /// Receive the next bounded `VTBARROW` shared-memory batch, or `Ok(None)` at EOF.
    pub async fn next_batch(&mut self) -> Result<Option<ShmArrowBatchPart>, Db2Error> {
        let Some(ref mut rx) = self.rx else {
            return Ok(None);
        };
        match rx.recv().await {
            Some(Ok(part)) => Ok(Some(part)),
            Some(Err(err)) => {
                self.rx = None;
                Err(err)
            }
            None => {
                self.rx = None;
                Ok(None)
            }
        }
    }

    /// Close the batch receiver immediately (unblocking early producer exit) and recover the
    /// underlying [`Db2OwnedConn`] if the producer has already finished.
    pub fn close(&mut self) -> Option<Db2OwnedConn> {
        self.rx = None;
        let conn = self
            .returned_conn
            .as_mut()
            .and_then(|rx| rx.try_recv().ok());
        if conn.is_some() {
            self.returned_conn = None;
        }
        conn
    }

    /// Close the batch receiver and asynchronously wait for the producer task to hand back the
    /// underlying [`Db2OwnedConn`] if still healthy.
    pub async fn close_async(&mut self) -> Option<Db2OwnedConn> {
        self.rx = None;
        match self.returned_conn.take() {
            Some(rx) => rx.await.ok(),
            None => None,
        }
    }
}

/// Async source of progressive LOB byte chunks.
pub trait Db2LobChunkSource: Send {
    fn byte_length(&self) -> u64;
    fn is_binary(&self) -> bool;
    fn next_chunk(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>, Db2Error>> + Send;
}

/// Bounded progressive LOB chunk channel backed by a single producer task owning [`Db2OwnedConn`].
pub struct Db2LobChannel {
    rx: Option<mpsc::Receiver<Result<Vec<u8>, Db2Error>>>,
    byte_length: u64,
    is_binary: bool,
    returned_conn: Option<oneshot::Receiver<Db2OwnedConn>>,
}

impl Db2LobChannel {
    /// Construct a [`Db2LobChannel`] from producer channels and LOB metadata.
    pub(crate) fn from_channels(
        rx: mpsc::Receiver<Result<Vec<u8>, Db2Error>>,
        byte_length: u64,
        is_binary: bool,
        returned_conn: oneshot::Receiver<Db2OwnedConn>,
    ) -> Self {
        Self {
            rx: Some(rx),
            byte_length,
            is_binary,
            returned_conn: Some(returned_conn),
        }
    }

    /// Close the LOB receiver immediately and recover [`Db2OwnedConn`] if already returned.
    pub fn close(&mut self) -> Option<Db2OwnedConn> {
        self.rx = None;
        let conn = self
            .returned_conn
            .as_mut()
            .and_then(|rx| rx.try_recv().ok());
        if conn.is_some() {
            self.returned_conn = None;
        }
        conn
    }

    /// Close the LOB receiver and asynchronously await clean connection handback.
    pub async fn close_async(&mut self) -> Option<Db2OwnedConn> {
        self.rx = None;
        match self.returned_conn.take() {
            Some(rx) => rx.await.ok(),
            None => None,
        }
    }
}

impl Db2LobChunkSource for Db2LobChannel {
    fn byte_length(&self) -> u64 {
        self.byte_length
    }

    fn is_binary(&self) -> bool {
        self.is_binary
    }

    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, Db2Error> {
        let Some(ref mut rx) = self.rx else {
            return Ok(None);
        };
        match rx.recv().await {
            Some(Ok(chunk)) => Ok(Some(chunk)),
            Some(Err(err)) => {
                self.rx = None;
                Err(err)
            }
            None => {
                self.rx = None;
                Ok(None)
            }
        }
    }
}

/// Resolved LOB payload from a row: either a progressive DRDA locator or inline `EXTDTA` bytes.
#[derive(Debug)]
pub(crate) enum Db2ExtractedLob {
    Progressive(justybase_db2::Db2LobValue),
    Inline { data: Vec<u8>, is_binary: bool },
}

/// Validate `column_index` and extract either a progressive locator or an inline LOB value.
pub(crate) fn extract_lob_from_row(
    row: &[justybase_db2::Db2Value],
    columns: &[Db2ColumnMeta],
    column_index: usize,
) -> Result<Db2ExtractedLob, Db2Error> {
    if column_index >= columns.len() {
        return Err(Db2Error::programming(format!(
            "LOB column_index {column_index} out of bounds for result with {} column(s)",
            columns.len()
        )));
    }
    let col_type = columns[column_index].sql_type;
    match row.get(column_index) {
        Some(justybase_db2::Db2Value::Lob(lob)) => Ok(Db2ExtractedLob::Progressive(*lob)),
        Some(justybase_db2::Db2Value::Null) => Err(Db2Error::data(format!(
            "LOB column at index {column_index} is NULL"
        ))),
        Some(justybase_db2::Db2Value::Bytes(bytes))
            if matches!(
                col_type,
                Db2SqlType::Blob
                    | Db2SqlType::Binary
                    | Db2SqlType::VarBinary
                    | Db2SqlType::Clob
                    | Db2SqlType::DbClob
                    | Db2SqlType::Xml
            ) =>
        {
            Ok(Db2ExtractedLob::Inline {
                data: bytes.clone(),
                is_binary: matches!(
                    col_type,
                    Db2SqlType::Blob | Db2SqlType::Binary | Db2SqlType::VarBinary
                ),
            })
        }
        Some(justybase_db2::Db2Value::Text(text))
            if matches!(
                col_type,
                Db2SqlType::Clob | Db2SqlType::DbClob | Db2SqlType::Xml
            ) =>
        {
            Ok(Db2ExtractedLob::Inline {
                data: text.as_bytes().to_vec(),
                is_binary: false,
            })
        }
        Some(_) => Err(Db2Error::data(format!(
            "column at index {column_index} is not a LOB column"
        ))),
        None => Err(Db2Error::data(format!(
            "row has {} column(s), cannot access LOB column_index {column_index}",
            row.len()
        ))),
    }
}

/// Stream a full query into a single unregistered `VTBARROW` POSIX shared-memory region.
pub async fn run_to_arrow_shm(
    conn: &mut Db2Connection,
    sql: &str,
    params: &[Db2Param],
    chunk_rows: usize,
) -> Result<ShmArrowBatchPart, Db2Error> {
    validate_and_plan(conn, sql, params)?;
    let values: Vec<justybase_db2::Db2Value> = params.iter().map(param_to_upstream).collect();
    let lowercase_columns = conn.config.enable_lowercase_column_names;
    let timeout = Duration::from_millis(conn.config.query_timeout_ms);
    let cancel = conn.cancel.clone();

    let res =
        run_with_timeout_handle(timeout, &cancel, async {
            let phase: Result<
                ShmArrowBatchPart,
                (Option<Db2Error>, Option<justybase_db2::Db2Error>),
            > = {
                let opened = if values.is_empty() {
                    conn.upstream_mut().query_stream(sql).await
                } else {
                    conn.upstream_mut()
                        .query_stream_with_params(sql, &values)
                        .await
                };
                match opened {
                    Ok(mut reader) => {
                        let export_res = async {
                            let mut stream =
                                UpstreamRowStream::open_with_casing(&mut reader, lowercase_columns)
                                    .await?;
                            stream_to_shm_region(&mut stream, chunk_rows).await
                        }
                        .await;
                        let close_res = reader.close().await;
                        match (export_res, close_res) {
                            (Ok(part), Ok(())) => Ok(part),
                            (Ok(_), Err(close_err)) => Err((None, Some(close_err))),
                            (Err(err), close_r) => Err((Some(err), close_r.err())),
                        }
                    }
                    Err(open_err) => Err((None, Some(open_err))),
                }
            };

            conn.sync_broken_from_upstream();
            match phase {
                Ok(part) => Ok(part),
                Err((Some(err), maybe_close_err)) => {
                    if let Some(close_err) = maybe_close_err {
                        let _ = conn.record_upstream_error(close_err);
                    }
                    Err(err)
                }
                Err((None, Some(upstream_err))) => Err(conn.record_upstream_error(upstream_err)),
                Err((None, None)) => Err(Db2Error::internal("unknown Db2 Arrow export error")),
            }
        })
        .await;

    match res {
        Ok((part, _)) => Ok(part),
        Err((err, timed_out)) => {
            if timed_out {
                conn.broken = true;
            }
            Err(err)
        }
    }
}

/// Open a lazy single-batch Arrow IPC shared-memory stream backed by a bounded producer task
/// (`mpsc::channel(1)`).
///
/// Early drop of the returned [`Db2ArrowBatchChannel`] stops the producer, marks the connection
/// broken, and drops [`Db2OwnedConn`] so pooled slots return immediately.
pub async fn open_arrow_batch_stream(
    mut conn: Db2OwnedConn,
    sql: String,
    params: Vec<Db2Param>,
    chunk_rows: usize,
) -> Result<Db2ArrowBatchChannel, Db2Error> {
    validate_and_plan(&mut conn, &sql, &params)?;

    let (tx, rx) = mpsc::channel::<Result<ShmArrowBatchPart, Db2Error>>(1);
    let (conn_tx, conn_rx) = oneshot::channel::<Db2OwnedConn>();
    let values: Vec<justybase_db2::Db2Value> = params.iter().map(param_to_upstream).collect();
    let lowercase_columns = conn.config.enable_lowercase_column_names;

    db_runtime_handle().spawn(async move {
        let eff_chunk = chunk_rows.max(1);
        enum ArrowProducerOutcome {
            Done,
            DroppedEarly,
            OpenFailed(justybase_db2::Db2Error),
            StreamFailed { err: Db2Error, close_failed: bool },
            CloseFailed(justybase_db2::Db2Error),
        }

        let outcome = {
            let open_res = if values.is_empty() {
                conn.upstream_mut().query_stream(&sql).await
            } else {
                conn.upstream_mut()
                    .query_stream_with_params(&sql, &values)
                    .await
            };
            match open_res {
                Err(err) => ArrowProducerOutcome::OpenFailed(err),
                Ok(mut reader) => {
                    let mut dropped_early = false;
                    let mut stream_err: Option<Db2Error> = None;
                    match UpstreamRowStream::open_with_casing(&mut reader, lowercase_columns).await
                    {
                        Err(err) => {
                            stream_err = Some(err);
                        }
                        Ok(mut stream) => {
                            let schema = build_arrow_schema(stream.columns());
                            let mut builders = new_column_builders(stream.columns(), eff_chunk);
                            let mut emitted_any = false;
                            loop {
                                match next_shm_batch(
                                    &mut stream,
                                    &schema,
                                    &mut builders,
                                    eff_chunk,
                                    &mut emitted_any,
                                )
                                .await
                                {
                                    Ok(Some(part)) => {
                                        if tx.send(Ok(part)).await.is_err() {
                                            dropped_early = true;
                                            break;
                                        }
                                    }
                                    Ok(None) => break,
                                    Err(err) => {
                                        stream_err = Some(err);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    let close_res = reader.close().await;
                    if dropped_early {
                        ArrowProducerOutcome::DroppedEarly
                    } else if let Some(err) = stream_err {
                        ArrowProducerOutcome::StreamFailed {
                            err,
                            close_failed: close_res.is_err(),
                        }
                    } else if let Err(close_err) = close_res {
                        ArrowProducerOutcome::CloseFailed(close_err)
                    } else {
                        ArrowProducerOutcome::Done
                    }
                }
            }
        };

        conn.sync_broken_from_upstream();
        match outcome {
            ArrowProducerOutcome::Done => {
                let _ = conn_tx.send(conn);
            }
            ArrowProducerOutcome::DroppedEarly => {
                conn.mark_broken();
                drop(conn);
            }
            ArrowProducerOutcome::OpenFailed(err) | ArrowProducerOutcome::CloseFailed(err) => {
                let mapped = conn.record_upstream_error(err);
                let _ = tx.send(Err(mapped)).await;
                if !conn.broken {
                    let _ = conn_tx.send(conn);
                }
            }
            ArrowProducerOutcome::StreamFailed { err, close_failed } => {
                if marks_broken(&err) || close_failed {
                    conn.mark_broken();
                }
                let _ = tx.send(Err(err)).await;
                if !conn.broken {
                    let _ = conn_tx.send(conn);
                }
            }
        }
    });

    Ok(Db2ArrowBatchChannel::from_channels(rx, conn_rx))
}

/// Open a progressive LOB chunk stream backed by a bounded producer task (`mpsc::channel(4)`).
///
/// Early drop of the returned [`Db2LobChannel`] stops the producer, marks the connection broken,
/// and drops [`Db2OwnedConn`] so pooled slots return immediately.
pub async fn open_lob_stream(
    mut conn: Db2OwnedConn,
    sql: String,
    params: Vec<Db2Param>,
    column_index: usize,
) -> Result<Db2LobChannel, Db2Error> {
    validate_and_plan(&mut conn, &sql, &params)?;

    let (meta_tx, meta_rx) = oneshot::channel::<Result<(u64, bool), Db2Error>>();
    let (chunk_tx, chunk_rx) = mpsc::channel::<Result<Vec<u8>, Db2Error>>(4);
    let (conn_tx, conn_rx) = oneshot::channel::<Db2OwnedConn>();
    let values: Vec<justybase_db2::Db2Value> = params.iter().map(param_to_upstream).collect();
    let lob_chunk_size = conn.config.lob_chunk_size.max(1);

    db_runtime_handle().spawn(async move {
        enum LobProducerOutcome {
            Done,
            DroppedEarly,
            SetupError(Db2Error),
            SetupUpstreamError(justybase_db2::Db2Error),
            StreamFailed {
                err: Db2Error,
                close_failed: bool,
            },
            CloseFailed(justybase_db2::Db2Error),
        }

        let mut meta_tx = Some(meta_tx);
        let outcome = {
            let open_res = if values.is_empty() {
                conn.upstream_mut().query_stream(&sql).await
            } else {
                conn.upstream_mut()
                    .query_stream_with_params(&sql, &values)
                    .await
            };
            match open_res {
                Err(err) => LobProducerOutcome::SetupUpstreamError(err),
                Ok(mut reader) => {
                    let col_metas: Vec<Db2ColumnMeta> = reader
                        .columns()
                        .iter()
                        .map(Db2ColumnMeta::from_upstream)
                        .collect();
                    let col_count = col_metas.len();
                    if column_index >= col_count {
                        let _ = reader.close().await;
                        LobProducerOutcome::SetupError(Db2Error::programming(format!(
                            "LOB column_index {column_index} out of bounds for result with {col_count} column(s)"
                        )))
                    } else {
                        match reader.next().await {
                            Ok(None) => {
                                let _ = reader.close().await;
                                LobProducerOutcome::SetupError(Db2Error::not_found(
                                    "LOB query returned no rows",
                                ))
                            }
                            Err(err) => {
                                let _ = reader.close().await;
                                LobProducerOutcome::SetupUpstreamError(err)
                            }
                            Ok(Some(first_row)) => {
                                match extract_lob_from_row(&first_row, &col_metas, column_index) {
                                    Err(err) => {
                                        let _ = reader.close().await;
                                        LobProducerOutcome::SetupError(err)
                                    }
                                    Ok(Db2ExtractedLob::Inline { data, is_binary }) => {
                                        match reader.close().await {
                                            Err(err) => LobProducerOutcome::SetupUpstreamError(err),
                                            Ok(()) => {
                                                let byte_length = data.len() as u64;
                                                let meta_sent = meta_tx.take().is_some_and(|mtx| {
                                                    mtx.send(Ok((byte_length, is_binary))).is_ok()
                                                });
                                                if !meta_sent {
                                                    LobProducerOutcome::DroppedEarly
                                                } else {
                                                    let mut dropped_early = false;
                                                    for chunk in data.chunks(lob_chunk_size) {
                                                        if chunk_tx
                                                            .send(Ok(chunk.to_vec()))
                                                            .await
                                                            .is_err()
                                                        {
                                                            dropped_early = true;
                                                            break;
                                                        }
                                                    }
                                                    if dropped_early {
                                                        LobProducerOutcome::DroppedEarly
                                                    } else {
                                                        LobProducerOutcome::Done
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Ok(Db2ExtractedLob::Progressive(lob)) => {
                                        let is_binary =
                                            lob.encoding == justybase_db2::Db2LobEncoding::Binary;
                                        let byte_length = lob.byte_length;
                                        let lob_open = reader.open_lob(&lob).await;
                                        match lob_open {
                                            Err(err) => {
                                                let _ = reader.close().await;
                                                LobProducerOutcome::SetupUpstreamError(err)
                                            }
                                            Ok(mut lob_reader) => {
                                                let meta_sent = meta_tx
                                                    .take()
                                                    .is_some_and(|mtx| {
                                                        mtx.send(Ok((byte_length, is_binary)))
                                                            .is_ok()
                                                    });
                                                if !meta_sent {
                                                    let _ = lob_reader.close().await;
                                                    let _ = reader.close().await;
                                                    LobProducerOutcome::DroppedEarly
                                                } else {
                                                    let mut dropped_early = false;
                                                    let mut chunk_err: Option<Db2Error> = None;
                                                    loop {
                                                        match lob_reader.next_chunk().await {
                                                            Ok(Some(chunk)) => {
                                                                if chunk_tx
                                                                    .send(Ok(chunk))
                                                                    .await
                                                                    .is_err()
                                                                {
                                                                    dropped_early = true;
                                                                    break;
                                                                }
                                                            }
                                                            Ok(None) => break,
                                                            Err(err) => {
                                                                chunk_err =
                                                                    Some(Db2Error::from(err));
                                                                break;
                                                            }
                                                        }
                                                    }
                                                    let lob_close_res = lob_reader.close().await;
                                                    let row_close_res = reader.close().await;
                                                    if dropped_early {
                                                        LobProducerOutcome::DroppedEarly
                                                    } else if let Some(err) = chunk_err {
                                                        LobProducerOutcome::StreamFailed {
                                                            err,
                                                            close_failed: lob_close_res.is_err()
                                                                || row_close_res.is_err(),
                                                        }
                                                    } else if let Err(err) =
                                                        lob_close_res.and(row_close_res)
                                                    {
                                                        LobProducerOutcome::CloseFailed(err)
                                                    } else {
                                                        LobProducerOutcome::Done
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        };

        conn.sync_broken_from_upstream();
        match outcome {
            LobProducerOutcome::Done => {
                let _ = conn_tx.send(conn);
            }
            LobProducerOutcome::DroppedEarly => {
                conn.mark_broken();
                drop(conn);
            }
            LobProducerOutcome::SetupError(err) => {
                if let Some(mtx) = meta_tx.take() {
                    let _ = mtx.send(Err(err));
                }
                drop(conn);
            }
            LobProducerOutcome::SetupUpstreamError(err) => {
                let mapped = conn.record_upstream_error(err);
                if let Some(mtx) = meta_tx.take() {
                    let _ = mtx.send(Err(mapped));
                }
                drop(conn);
            }
            LobProducerOutcome::StreamFailed { err, close_failed } => {
                if marks_broken(&err) || close_failed {
                    conn.mark_broken();
                }
                let _ = chunk_tx.send(Err(err)).await;
                if !conn.broken {
                    let _ = conn_tx.send(conn);
                }
            }
            LobProducerOutcome::CloseFailed(err) => {
                let mapped = conn.record_upstream_error(err);
                let _ = chunk_tx.send(Err(mapped)).await;
                if !conn.broken {
                    let _ = conn_tx.send(conn);
                }
            }
        }
    });

    let (byte_length, is_binary) = meta_rx
        .await
        .map_err(|_| Db2Error::internal("LOB producer task exited before sending metadata"))??;

    Ok(Db2LobChannel::from_channels(
        chunk_rx,
        byte_length,
        is_binary,
        conn_rx,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::config::parse_db2_dsn;
    use crate::errors::Db2ErrorKind;
    use crate::pool::test_support::ReplayOpener;
    use crate::pool::{Db2PoolCore, Db2PoolSettings};
    use crate::secrets::Db2StagedSecrets;

    fn make_test_pool(max_size: u32) -> Db2PoolCore {
        let cfg = parse_db2_dsn("db2://db2inst1:password@127.0.0.1:50000/TESTDB").expect("parse");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let opener = ReplayOpener {
            config: Arc::new(cfg.clone()),
            secrets,
            opens: Arc::new(AtomicUsize::new(0)),
        };
        let settings = Db2PoolSettings {
            min_size: 0,
            max_size,
            acquire_timeout: Duration::from_secs(2),
            statement_cache_capacity: 16,
        };
        Db2PoolCore::with_opener(cfg, settings, opener).expect("create pool")
    }

    #[tokio::test]
    async fn test_lob_channel_yields_chunks_then_none() {
        let (tx, rx) = mpsc::channel(4);
        let (_conn_tx, conn_rx) = oneshot::channel();
        tx.send(Ok(b"hello ".to_vec())).await.expect("send 1");
        tx.send(Ok(b"world".to_vec())).await.expect("send 2");
        drop(tx);

        let mut chan = Db2LobChannel::from_channels(rx, 11, true, conn_rx);
        assert_eq!(chan.byte_length(), 11);
        assert!(chan.is_binary());
        assert_eq!(
            chan.next_chunk().await.expect("c1"),
            Some(b"hello ".to_vec())
        );
        assert_eq!(
            chan.next_chunk().await.expect("c2"),
            Some(b"world".to_vec())
        );
        assert_eq!(chan.next_chunk().await.expect("eof"), None);
        assert_eq!(chan.next_chunk().await.expect("after eof"), None);
    }

    #[tokio::test]
    async fn test_lob_channel_error_item_surfaces_once() {
        let (tx, rx) = mpsc::channel(4);
        let (_conn_tx, conn_rx) = oneshot::channel();
        tx.send(Ok(b"part".to_vec())).await.expect("send 1");
        tx.send(Err(Db2Error::connection_failure("reset")))
            .await
            .expect("send err");
        drop(tx);

        let mut chan = Db2LobChannel::from_channels(rx, 10, false, conn_rx);
        assert!(!chan.is_binary());
        assert_eq!(chan.next_chunk().await.expect("c1"), Some(b"part".to_vec()));
        let err = chan.next_chunk().await.expect_err("surface err");
        assert_eq!(err.kind, Db2ErrorKind::ConnectionFailure);
        assert_eq!(chan.next_chunk().await.expect("after err"), None);
    }

    #[tokio::test]
    async fn test_lob_channel_early_drop_stops_producer_and_returns_pool_slot() {
        let pool = make_test_pool(1);
        let pooled = pool.acquire().await.expect("acquire");
        assert_eq!(pool.metrics().borrowed_size, 1);

        let mut conn = Db2OwnedConn::Pooled(pooled);
        let (tx, rx) = mpsc::channel::<Result<Vec<u8>, Db2Error>>(1);
        let (_conn_tx, conn_rx) = oneshot::channel::<Db2OwnedConn>();

        let producer = tokio::spawn(async move {
            for i in 0..10u8 {
                if tx.send(Ok(vec![i; 64])).await.is_err() {
                    conn.mark_broken();
                    drop(conn);
                    return;
                }
            }
        });

        let mut chan = Db2LobChannel::from_channels(rx, 640, true, conn_rx);
        let first = chan.next_chunk().await.expect("first chunk");
        assert!(first.is_some());

        drop(chan);
        producer.await.expect("producer stops cleanly");

        assert_eq!(
            pool.metrics().borrowed_size,
            0,
            "early LOB channel drop must return pool slot immediately"
        );
        pool.close().await;
    }

    #[tokio::test]
    async fn test_arrow_batch_channel_yields_single_region_at_a_time_and_returns_pool_slot_on_early_drop()
     {
        let pool = make_test_pool(1);
        let pooled = pool.acquire().await.expect("acquire");
        assert_eq!(pool.metrics().borrowed_size, 1);

        let conn = Db2OwnedConn::Pooled(pooled);
        let mut chan =
            open_arrow_batch_stream(conn, "SELECT * FROM REPLAY_WIDE".to_string(), Vec::new(), 1)
                .await
                .expect("open arrow stream");

        let batch = chan.next_batch().await.expect("first batch");
        assert!(batch.is_some());
        drop(batch);

        drop(chan);

        for _ in 0..50 {
            if pool.metrics().borrowed_size == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            pool.metrics().borrowed_size,
            0,
            "early Arrow stream drop must release pool slot"
        );
        pool.close().await;
    }

    #[test]
    fn test_open_lob_stream_bounds_helpers() {
        let make_col = |sql_type| Db2ColumnMeta {
            name: "c".to_string(),
            sql_type,
            nullable: true,
            display_size: None,
            precision: None,
            scale: None,
        };
        let cols = vec![
            make_col(Db2SqlType::Blob),
            make_col(Db2SqlType::VarChar),
            make_col(Db2SqlType::Blob),
            make_col(Db2SqlType::Clob),
        ];
        let row = vec![
            justybase_db2::Db2Value::Null,
            justybase_db2::Db2Value::Text("not a lob".to_string()),
            justybase_db2::Db2Value::Bytes(b"inline-blob".to_vec()),
            justybase_db2::Db2Value::Text("inline-clob".to_string()),
        ];

        let oob = extract_lob_from_row(&row, &cols, 4).expect_err("out of bounds");
        assert_eq!(oob.kind, Db2ErrorKind::Programming);

        let null_err = extract_lob_from_row(&row, &cols, 0).expect_err("null lob");
        assert_eq!(null_err.kind, Db2ErrorKind::Data);

        let non_lob = extract_lob_from_row(&row, &cols, 1).expect_err("non-lob");
        assert_eq!(non_lob.kind, Db2ErrorKind::Data);

        match extract_lob_from_row(&row, &cols, 2).expect("inline blob") {
            Db2ExtractedLob::Inline { data, is_binary } => {
                assert_eq!(data, b"inline-blob");
                assert!(is_binary);
            }
            Db2ExtractedLob::Progressive(_) => panic!("expected inline blob"),
        }

        match extract_lob_from_row(&row, &cols, 3).expect("inline clob") {
            Db2ExtractedLob::Inline { data, is_binary } => {
                assert_eq!(data, b"inline-clob");
                assert!(!is_binary);
            }
            Db2ExtractedLob::Progressive(_) => panic!("expected inline clob"),
        }
    }
}
