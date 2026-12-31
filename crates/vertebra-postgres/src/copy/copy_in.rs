use std::future::poll_fn;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use arrow_array::RecordBatch;
use bytes::BytesMut;
use postgres_protocol::message::backend::{Message, NotificationResponseBody, ParameterStatusBody};
use postgres_protocol::message::frontend;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::Instant;
use vertebra_db::arrow_ffi::ArrowFfiInput;

use super::binary::{
    BinaryCopyEncoder, COPY_DATA_CHUNK_BYTES, PGCOPY_HEADER_BYTES, parse_copy_command_tag,
    sanitize_copy_fail_reason,
};
use crate::codecs::CodecContext;
use crate::errors::PostgresError;
use crate::protocol::{MAX_BACKEND_FRAME_LENGTH, read_message};
use crate::query::parse_error_response;
use crate::result::{PgValue, TransactionStatus};
use crate::session::{CopySessionLease, ExchangeState, PostgresConnection};
use crate::types::TypeCatalog;

#[derive(Debug)]
enum DuplexWriteOutcome {
    Completed,
    BackendError {
        err: PostgresError,
        frame_torn: bool,
    },
}

enum DeferredAsyncFrame {
    Param {
        name: String,
        val: String,
    },
    Notification {
        pid: i32,
        channel: String,
        payload: String,
    },
}

fn parse_buffered_copy_in_message(
    read_buf: &mut BytesMut,
    deferred: &mut Vec<DeferredAsyncFrame>,
) -> Result<Option<PostgresError>, PostgresError> {
    loop {
        if read_buf.len() < 5 {
            return Ok(None);
        }
        let raw_len =
            u32::from_be_bytes([read_buf[1], read_buf[2], read_buf[3], read_buf[4]]) as usize;
        if !(4..=MAX_BACKEND_FRAME_LENGTH).contains(&raw_len) {
            return Err(PostgresError::Protocol(format!(
                "backend frame length {raw_len} is outside valid bounds 4..={MAX_BACKEND_FRAME_LENGTH}"
            )));
        }
        if read_buf.len() < 1 + raw_len {
            return Ok(None);
        }
        let msg = match Message::parse(read_buf) {
            Ok(Some(m)) => m,
            Ok(None) => return Ok(None),
            Err(e) => {
                return Err(PostgresError::Protocol(format!(
                    "malformed backend frame during COPY FROM: {e}"
                )));
            }
        };
        match msg {
            Message::NoticeResponse(_) => {}
            Message::ParameterStatus(body) => {
                process_param_body(&body, deferred)?;
            }
            Message::NotificationResponse(body) => {
                process_notify_body(&body, deferred)?;
            }
            Message::ErrorResponse(body) => {
                let srv = parse_error_response(&body)?;
                return Ok(Some(PostgresError::Server(srv)));
            }
            _ => {
                return Err(PostgresError::Protocol(
                    "unexpected backend message while streaming COPY FROM STDIN".to_string(),
                ));
            }
        }
    }
}

fn process_param_body(
    body: &ParameterStatusBody,
    deferred: &mut Vec<DeferredAsyncFrame>,
) -> Result<(), PostgresError> {
    let name = body
        .name()
        .map_err(|e| PostgresError::Protocol(format!("invalid ParameterStatus name UTF-8: {e}")))?
        .to_owned();
    let val = body
        .value()
        .map_err(|e| PostgresError::Protocol(format!("invalid ParameterStatus value UTF-8: {e}")))?
        .to_owned();
    deferred.push(DeferredAsyncFrame::Param { name, val });
    Ok(())
}

fn process_notify_body(
    body: &NotificationResponseBody,
    deferred: &mut Vec<DeferredAsyncFrame>,
) -> Result<(), PostgresError> {
    let channel = body
        .channel()
        .map_err(|e| {
            PostgresError::Protocol(format!("invalid NotificationResponse channel UTF-8: {e}"))
        })?
        .to_owned();
    let payload = body
        .message()
        .map_err(|e| {
            PostgresError::Protocol(format!("invalid NotificationResponse payload UTF-8: {e}"))
        })?
        .to_owned();
    deferred.push(DeferredAsyncFrame::Notification {
        pid: body.process_id(),
        channel,
        payload,
    });
    Ok(())
}

fn apply_deferred_frames(conn: &mut PostgresConnection, deferred: Vec<DeferredAsyncFrame>) {
    for item in deferred {
        match item {
            DeferredAsyncFrame::Param { name, val } => {
                conn.apply_parameter_status_kv(name, val);
            }
            DeferredAsyncFrame::Notification {
                pid,
                channel,
                payload,
            } => {
                conn.dispatch_notification(pid, channel, payload);
            }
        }
    }
}

/// Write a single complete PostgreSQL frontend frame (`frame`) while concurrently polling
/// `conn.stream` for inbound `ErrorResponse` / `NoticeResponse` / `ParameterStatus` frames so
/// full TCP windows never deadlock when the server aborts `COPY FROM` early.
async fn write_frame_duplex(
    conn: &mut PostgresConnection,
    frame: &[u8],
    flush_after: bool,
) -> Result<DuplexWriteOutcome, PostgresError> {
    let mut deferred: Vec<DeferredAsyncFrame> = Vec::new();
    if let Some(srv_err) = parse_buffered_copy_in_message(&mut conn.read_buf, &mut deferred)? {
        apply_deferred_frames(conn, deferred);
        return Ok(DuplexWriteOutcome::BackendError {
            err: srv_err,
            frame_torn: false,
        });
    }

    let mut written = 0usize;
    let mut flushed = !flush_after;
    let mut scratch = [0u8; 8192];

    let res = poll_fn(|cx| {
        loop {
            let mut rbuf = ReadBuf::new(&mut scratch);
            match Pin::new(&mut conn.stream).poll_read(cx, &mut rbuf) {
                Poll::Ready(Ok(())) => {
                    let filled = rbuf.filled();
                    if filled.is_empty() {
                        match parse_buffered_copy_in_message(&mut conn.read_buf, &mut deferred) {
                            Ok(Some(srv_err)) => {
                                return Poll::Ready(Ok(DuplexWriteOutcome::BackendError {
                                    err: srv_err,
                                    frame_torn: written > 0 && written < frame.len(),
                                }));
                            }
                            Ok(None) => {
                                return Poll::Ready(Err(PostgresError::Transport(
                                    "unexpected EOF from PostgreSQL backend during COPY FROM"
                                        .to_string(),
                                )));
                            }
                            Err(e) => return Poll::Ready(Err(e)),
                        }
                    }
                    conn.read_buf.extend_from_slice(filled);
                    match parse_buffered_copy_in_message(&mut conn.read_buf, &mut deferred) {
                        Ok(Some(srv_err)) => {
                            return Poll::Ready(Ok(DuplexWriteOutcome::BackendError {
                                err: srv_err,
                                frame_torn: written > 0 && written < frame.len(),
                            }));
                        }
                        Ok(None) => {}
                        Err(e) => return Poll::Ready(Err(e)),
                    }
                }
                Poll::Ready(Err(io_err)) => {
                    return Poll::Ready(Err(PostgresError::Transport(format!(
                        "socket read error during COPY FROM: {io_err}"
                    ))));
                }
                Poll::Pending => break,
            }
        }

        while written < frame.len() {
            match Pin::new(&mut conn.stream).poll_write(cx, &frame[written..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(PostgresError::Transport(
                        "socket write returned 0 bytes during COPY FROM".to_string(),
                    )));
                }
                Poll::Ready(Ok(n)) => {
                    written += n;
                }
                Poll::Ready(Err(io_err)) => {
                    match parse_buffered_copy_in_message(&mut conn.read_buf, &mut deferred) {
                        Ok(Some(srv_err)) => {
                            return Poll::Ready(Ok(DuplexWriteOutcome::BackendError {
                                err: srv_err,
                                frame_torn: true,
                            }));
                        }
                        _ => {
                            return Poll::Ready(Err(PostgresError::Transport(format!(
                                "socket write error during COPY FROM: {io_err}"
                            ))));
                        }
                    }
                }
                Poll::Pending => return Poll::Pending,
            }
        }

        if !flushed {
            match Pin::new(&mut conn.stream).poll_flush(cx) {
                Poll::Ready(Ok(())) => flushed = true,
                Poll::Ready(Err(io_err)) => {
                    return Poll::Ready(Err(PostgresError::Transport(format!(
                        "socket flush error during COPY FROM: {io_err}"
                    ))));
                }
                Poll::Pending => return Poll::Pending,
            }
        }

        Poll::Ready(Ok(DuplexWriteOutcome::Completed))
    })
    .await;

    apply_deferred_frames(conn, deferred);
    res
}

/// Write a PostgreSQL `CopyData` frame (`header` + `payload`) using vectored I/O (`writev` /
/// TLS scatter-gather) without copying `payload` into a staging frame buffer, while concurrently
/// polling `conn.stream` for inbound `ErrorResponse` / async frames.
async fn write_vectored_frame_duplex(
    conn: &mut PostgresConnection,
    header: &[u8; 5],
    payload: &[u8],
    flush_after: bool,
) -> Result<DuplexWriteOutcome, PostgresError> {
    let mut deferred: Vec<DeferredAsyncFrame> = Vec::new();
    if let Some(srv_err) = parse_buffered_copy_in_message(&mut conn.read_buf, &mut deferred)? {
        apply_deferred_frames(conn, deferred);
        return Ok(DuplexWriteOutcome::BackendError {
            err: srv_err,
            frame_torn: false,
        });
    }

    let total_len = header.len() + payload.len();
    let mut written = 0usize;
    let mut flushed = !flush_after;
    let mut scratch = [0u8; 8192];

    let res = poll_fn(|cx| {
        loop {
            let mut rbuf = ReadBuf::new(&mut scratch);
            match Pin::new(&mut conn.stream).poll_read(cx, &mut rbuf) {
                Poll::Ready(Ok(())) => {
                    let filled = rbuf.filled();
                    if filled.is_empty() {
                        match parse_buffered_copy_in_message(&mut conn.read_buf, &mut deferred) {
                            Ok(Some(srv_err)) => {
                                return Poll::Ready(Ok(DuplexWriteOutcome::BackendError {
                                    err: srv_err,
                                    frame_torn: written > 0 && written < total_len,
                                }));
                            }
                            Ok(None) => {
                                return Poll::Ready(Err(PostgresError::Transport(
                                    "unexpected EOF from PostgreSQL backend during COPY FROM"
                                        .to_string(),
                                )));
                            }
                            Err(e) => return Poll::Ready(Err(e)),
                        }
                    }
                    conn.read_buf.extend_from_slice(filled);
                    match parse_buffered_copy_in_message(&mut conn.read_buf, &mut deferred) {
                        Ok(Some(srv_err)) => {
                            return Poll::Ready(Ok(DuplexWriteOutcome::BackendError {
                                err: srv_err,
                                frame_torn: written > 0 && written < total_len,
                            }));
                        }
                        Ok(None) => {}
                        Err(e) => return Poll::Ready(Err(e)),
                    }
                }
                Poll::Ready(Err(io_err)) => {
                    return Poll::Ready(Err(PostgresError::Transport(format!(
                        "socket read error during COPY FROM: {io_err}"
                    ))));
                }
                Poll::Pending => break,
            }
        }

        while written < total_len {
            let write_poll = if written < header.len() {
                if conn.stream.is_write_vectored() {
                    let slices = [IoSlice::new(&header[written..]), IoSlice::new(payload)];
                    Pin::new(&mut conn.stream).poll_write_vectored(cx, &slices)
                } else {
                    Pin::new(&mut conn.stream).poll_write(cx, &header[written..])
                }
            } else {
                Pin::new(&mut conn.stream).poll_write(cx, &payload[written - header.len()..])
            };
            match write_poll {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(PostgresError::Transport(
                        "socket write returned 0 bytes during COPY FROM".to_string(),
                    )));
                }
                Poll::Ready(Ok(n)) => {
                    written += n;
                }
                Poll::Ready(Err(io_err)) => {
                    match parse_buffered_copy_in_message(&mut conn.read_buf, &mut deferred) {
                        Ok(Some(srv_err)) => {
                            return Poll::Ready(Ok(DuplexWriteOutcome::BackendError {
                                err: srv_err,
                                frame_torn: true,
                            }));
                        }
                        _ => {
                            return Poll::Ready(Err(PostgresError::Transport(format!(
                                "socket write error during COPY FROM: {io_err}"
                            ))));
                        }
                    }
                }
                Poll::Pending => return Poll::Pending,
            }
        }

        if !flushed {
            match Pin::new(&mut conn.stream).poll_flush(cx) {
                Poll::Ready(Ok(())) => flushed = true,
                Poll::Ready(Err(io_err)) => {
                    return Poll::Ready(Err(PostgresError::Transport(format!(
                        "socket flush error during COPY FROM: {io_err}"
                    ))));
                }
                Poll::Pending => return Poll::Pending,
            }
        }

        Poll::Ready(Ok(DuplexWriteOutcome::Completed))
    })
    .await;

    apply_deferred_frames(conn, deferred);
    res
}

/// Exclusive duplex streaming handle over `COPY ... FROM STDIN (FORMAT binary)`.
pub struct CopyFromStream {
    pub(crate) lease: Option<CopySessionLease>,
    encoder: BinaryCopyEncoder,
    arrow_plan: Option<Arc<crate::arrow::PostgresArrowImportPlan>>,
    column_count: usize,
    owns_transaction: bool,
    codec_context: Arc<CodecContext>,
    type_catalog: TypeCatalog,
    row_buf: BytesMut,
    chunk_frame_buf: BytesMut,
    closed: Arc<AtomicBool>,
    busy: Arc<AtomicBool>,
}

impl std::fmt::Debug for CopyFromStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyFromStream")
            .field("column_count", &self.column_count)
            .field("owns_transaction", &self.owns_transaction)
            .field("has_arrow_plan", &self.arrow_plan.is_some())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl CopyFromStream {
    pub(crate) fn new(
        lease: CopySessionLease,
        column_count: usize,
        owns_transaction: bool,
        codec_context: Arc<CodecContext>,
        type_catalog: TypeCatalog,
    ) -> Result<Self, PostgresError> {
        let encoder = BinaryCopyEncoder::new(column_count)?;
        Ok(Self::new_with_encoder_and_plan(
            lease,
            column_count,
            owns_transaction,
            codec_context,
            type_catalog,
            encoder,
            None,
        ))
    }

    pub(crate) fn new_with_encoder_and_plan(
        mut lease: CopySessionLease,
        column_count: usize,
        owns_transaction: bool,
        codec_context: Arc<CodecContext>,
        type_catalog: TypeCatalog,
        encoder: BinaryCopyEncoder,
        arrow_plan: Option<Arc<crate::arrow::PostgresArrowImportPlan>>,
    ) -> Self {
        if !owns_transaction {
            lease.mark_ambient_failed_on_retire();
        }
        Self {
            lease: Some(lease),
            encoder,
            arrow_plan,
            column_count,
            owns_transaction,
            codec_context,
            type_catalog,
            row_buf: BytesMut::with_capacity(COPY_DATA_CHUNK_BYTES),
            chunk_frame_buf: BytesMut::with_capacity(64),
            closed: Arc::new(AtomicBool::new(false)),
            busy: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Number of binary columns reported by `CopyInResponse`.
    pub const fn column_count(&self) -> usize {
        self.column_count
    }

    /// Return `true` once `finish()`, `abort()`, or a terminal error has closed the stream.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Shared lock-free closed flag for Python facade inspection.
    pub fn closed_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.closed)
    }

    fn enter_busy(&self) -> Result<BusyResetGuard, PostgresError> {
        if self.busy.swap(true, Ordering::AcqRel) {
            return Err(PostgresError::Interface(
                "overlapping COPY FROM operation is not allowed".to_string(),
            ));
        }
        Ok(BusyResetGuard {
            flag: Arc::clone(&self.busy),
        })
    }

    /// Encode `rows` one tuple at a time into `<= 64 KiB` `CopyData` frames while polling backend
    /// `ErrorResponse` frames concurrently to prevent full-window deadlocks.
    pub async fn write_rows(
        &mut self,
        column_oids: &[u32],
        rows: &[Vec<PgValue>],
    ) -> Result<(), PostgresError> {
        let _busy = self.enter_busy()?;
        if self.is_closed() || self.lease.is_none() {
            return Err(PostgresError::Interface(
                "cannot call write_rows on a closed COPY FROM stream".to_string(),
            ));
        }
        if self
            .lease
            .as_ref()
            .is_some_and(CopySessionLease::cancel_claimed)
        {
            let _ = self.abort_internal("COPY FROM cancelled").await;
            return Err(PostgresError::Operational(
                "COPY FROM write was cancelled".to_string(),
            ));
        }
        if column_oids.len() != self.column_count {
            let err = PostgresError::Data(format!(
                "COPY FROM column_oids length {} does not match column_count {}",
                column_oids.len(),
                self.column_count
            ));
            let _ = self.abort_internal("COPY FROM column_oids mismatch").await;
            return Err(err);
        }

        let mut stage = BytesMut::with_capacity(COPY_DATA_CHUNK_BYTES);
        for row in rows {
            self.row_buf.clear();
            if let Err(err) = self.encoder.encode_row_values(
                column_oids,
                row,
                &self.codec_context,
                &self.type_catalog,
                &mut self.row_buf,
            ) {
                if !stage.is_empty() {
                    stage.clear();
                }
                let _ = self.abort_internal("COPY FROM row encoding failed").await;
                return Err(err);
            }

            if self.row_buf.len() >= COPY_DATA_CHUNK_BYTES {
                if !stage.is_empty() {
                    self.flush_encoded_slice_internal(&stage, false).await?;
                    stage.clear();
                }
                let large_row = self.row_buf.split().freeze();
                self.flush_encoded_slice_internal(&large_row, false).await?;
                continue;
            }

            if stage.len() + self.row_buf.len() > COPY_DATA_CHUNK_BYTES {
                self.flush_encoded_slice_internal(&stage, false).await?;
                stage.clear();
            }
            stage.extend_from_slice(&self.row_buf);
            self.row_buf.clear();
        }

        if !stage.is_empty() {
            self.flush_encoded_slice_internal(&stage, true).await?;
        }
        if self
            .lease
            .as_ref()
            .is_some_and(CopySessionLease::cancel_claimed)
        {
            let _ = self.abort_internal("COPY FROM cancelled").await;
            return Err(PostgresError::Operational(
                "COPY FROM write was cancelled".to_string(),
            ));
        }
        Ok(())
    }

    /// Decode a self-contained Arrow IPC stream chunk (`<= 16 MiB` call, `<= 8 MiB` per batch),
    /// encode rows against the prevalidated [`crate::arrow::PostgresArrowImportPlan`] preserving
    /// `PGCOPY` header state, and flush via `CopyData`; aborts via `CopyFail` on any error.
    pub async fn write_arrow_ipc(&mut self, batch_ipc: &[u8]) -> Result<(), PostgresError> {
        let _busy = self.enter_busy()?;
        if self.is_closed() || self.lease.is_none() {
            return Err(PostgresError::Interface(
                "cannot call write_arrow_ipc on a closed COPY FROM stream".to_string(),
            ));
        }
        if self
            .lease
            .as_ref()
            .is_some_and(CopySessionLease::cancel_claimed)
        {
            let _ = self.abort_internal("COPY FROM Arrow cancelled").await;
            return Err(PostgresError::Operational(
                "COPY FROM Arrow write was cancelled".to_string(),
            ));
        }
        if self.arrow_plan.is_none() {
            let _ = self
                .abort_internal("write_arrow_ipc called on non-Arrow COPY stream")
                .await;
            return Err(PostgresError::Interface(
                "write_arrow_ipc requires a CopyFromStream opened via copy_from_arrow".to_string(),
            ));
        }

        let (schema, batches) = match crate::arrow::decode_bounded_ipc_batches(batch_ipc) {
            Ok(decoded) => decoded,
            Err(err) => {
                let _ = self
                    .abort_internal("COPY FROM Arrow IPC decode failed")
                    .await;
                return Err(err);
            }
        };

        let mut payload = std::mem::take(&mut self.row_buf);
        payload.clear();
        let encode_res: Result<(), PostgresError> = {
            let plan = self.arrow_plan.as_ref().expect("checked arrow_plan");
            if batches.is_empty() {
                let empty = RecordBatch::new_empty(schema);
                plan.encode_batch(
                    &empty,
                    &mut self.encoder,
                    &self.codec_context,
                    &self.type_catalog,
                    &mut payload,
                )
            } else {
                let mut status = Ok(());
                for batch in &batches {
                    if let Err(err) = plan.encode_batch(
                        batch,
                        &mut self.encoder,
                        &self.codec_context,
                        &self.type_catalog,
                        &mut payload,
                    ) {
                        status = Err(err);
                        break;
                    }
                }
                status
            }
        };

        if let Err(err) = encode_res {
            payload.clear();
            self.row_buf = payload;
            let _ = self
                .abort_internal("COPY FROM Arrow batch encoding failed")
                .await;
            return Err(err);
        }

        if !payload.is_empty() {
            let flush_res = self.flush_encoded_slice_internal(&payload, false).await;
            payload.clear();
            self.row_buf = payload;
            flush_res?;
        } else {
            self.row_buf = payload;
        }
        if self
            .lease
            .as_ref()
            .is_some_and(CopySessionLease::cancel_claimed)
        {
            let _ = self.abort_internal("COPY FROM Arrow cancelled").await;
            return Err(PostgresError::Operational(
                "COPY FROM Arrow write was cancelled".to_string(),
            ));
        }
        Ok(())
    }

    /// Encode a single Arrow [`RecordBatch`] directly into binary `COPY` frames using
    /// pre-downcast per-column encoders and stream in cache-resident `CopyData` chunks.
    pub async fn write_arrow_batch(&mut self, batch: &RecordBatch) -> Result<(), PostgresError> {
        let _busy = self.enter_busy()?;
        self.write_arrow_batch_unlocked(batch).await
    }

    /// Stream every [`RecordBatch`] from an [`ArrowFfiInput`] through [`Self::write_arrow_batch`].
    pub async fn write_arrow_input(&mut self, input: ArrowFfiInput) -> Result<(), PostgresError> {
        let _busy = self.enter_busy()?;
        if matches!(input, ArrowFfiInput::Stream(_)) {
            let (tx, mut rx) =
                tokio::sync::mpsc::channel::<Result<RecordBatch, arrow_schema::ArrowError>>(2);
            let producer = tokio::task::spawn_blocking(move || {
                for item in input {
                    if tx.blocking_send(item).is_err() {
                        break;
                    }
                }
            });
            while let Some(item) = rx.recv().await {
                let batch = match item {
                    Ok(b) => b,
                    Err(err) => {
                        drop(rx);
                        let _ = self
                            .abort_internal("COPY FROM Arrow stream producer error")
                            .await;
                        let _ = producer.await;
                        return Err(PostgresError::StreamProducer(format!(
                            "Arrow C stream batch error: {err}"
                        )));
                    }
                };
                if let Err(err) = self.write_arrow_batch_unlocked(&batch).await {
                    drop(rx);
                    let _ = producer.await;
                    return Err(err);
                }
            }
            if let Err(join_err) = producer.await {
                let _ = self
                    .abort_internal("COPY FROM Arrow stream task panicked")
                    .await;
                return Err(PostgresError::Operational(format!(
                    "Arrow C stream producer task failed: {join_err}"
                )));
            }
            return Ok(());
        }

        for item in input {
            let batch = match item {
                Ok(b) => b,
                Err(err) => {
                    let _ = self
                        .abort_internal("COPY FROM Arrow batch iterator error")
                        .await;
                    return Err(PostgresError::StreamProducer(format!(
                        "Arrow batch error: {err}"
                    )));
                }
            };
            self.write_arrow_batch_unlocked(&batch).await?;
        }
        Ok(())
    }

    async fn write_arrow_batch_unlocked(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(), PostgresError> {
        if self.is_closed() || self.lease.is_none() {
            return Err(PostgresError::Interface(
                "cannot call write_arrow on a closed COPY FROM stream".to_string(),
            ));
        }
        if self
            .lease
            .as_ref()
            .is_some_and(CopySessionLease::cancel_claimed)
        {
            let _ = self.abort_internal("COPY FROM Arrow cancelled").await;
            return Err(PostgresError::Operational(
                "COPY FROM Arrow write was cancelled".to_string(),
            ));
        }
        let Some(plan) = self.arrow_plan.as_ref().map(Arc::clone) else {
            let _ = self
                .abort_internal("write_arrow called on non-Arrow COPY stream")
                .await;
            return Err(PostgresError::Interface(
                "write_arrow requires a CopyFromStream opened via copy_from_arrow".to_string(),
            ));
        };

        let bound = match plan.bind_batch(batch, &self.type_catalog) {
            Ok(b) => b,
            Err(err) => {
                let _ = self
                    .abort_internal("COPY FROM Arrow batch schema bind failed")
                    .await;
                return Err(err);
            }
        };
        let num_rows = bound.num_rows();
        if num_rows == 0 {
            return Ok(());
        }
        if self.encoder.is_finished() || bound.num_columns() != self.encoder.expected_columns() {
            let _ = self
                .abort_internal("COPY FROM Arrow encoder state mismatch")
                .await;
            return Err(PostgresError::Data(
                "COPY FROM Arrow encoder state mismatch".to_string(),
            ));
        }

        let max_field_bytes = self.encoder.max_field_bytes();
        let max_row_bytes = self.encoder.max_row_bytes();
        let mut field_ctx = (*self.codec_context).clone();
        field_ctx.max_field_bytes = field_ctx.max_field_bytes.min(max_field_bytes);

        let mut buf = std::mem::take(&mut self.row_buf);
        buf.clear();
        if buf.capacity() < COPY_DATA_CHUNK_BYTES {
            buf.reserve(COPY_DATA_CHUNK_BYTES);
        }

        for row_idx in 0..num_rows {
            self.encoder.write_header(&mut buf);
            if let Err(err) = bound.encode_row_into(
                row_idx,
                max_field_bytes,
                max_row_bytes,
                &field_ctx,
                &self.type_catalog,
                &mut buf,
            ) {
                buf.clear();
                self.row_buf = buf;
                let _ = self
                    .abort_internal("COPY FROM Arrow batch encoding failed")
                    .await;
                return Err(err);
            }
            if buf.len() >= COPY_DATA_CHUNK_BYTES {
                let flush_res = self.flush_encoded_slice_internal(&buf, false).await;
                buf.clear();
                if let Err(err) = flush_res {
                    self.row_buf = buf;
                    return Err(err);
                }
            }
        }

        if !buf.is_empty() {
            let flush_res = self.flush_encoded_slice_internal(&buf, false).await;
            buf.clear();
            self.row_buf = buf;
            flush_res?;
        } else {
            self.row_buf = buf;
        }

        if self
            .lease
            .as_ref()
            .is_some_and(CopySessionLease::cancel_claimed)
        {
            let _ = self.abort_internal("COPY FROM Arrow cancelled").await;
            return Err(PostgresError::Operational(
                "COPY FROM Arrow write was cancelled".to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn flush_encoded_slice_internal(
        &mut self,
        payload: &[u8],
        flush_end: bool,
    ) -> Result<(), PostgresError> {
        let mut offset = 0usize;
        while offset < payload.len() {
            let end = (offset + COPY_DATA_CHUNK_BYTES).min(payload.len());
            let chunk = &payload[offset..end];
            let is_last = end == payload.len();
            offset = end;

            let frame_len = i32::try_from(chunk.len().saturating_add(4)).map_err(|_| {
                PostgresError::Protocol("CopyData chunk length overflows i32".to_string())
            })?;
            let mut hdr = [0u8; 5];
            hdr[0] = b'd';
            hdr[1..5].copy_from_slice(&frame_len.to_be_bytes());

            let outcome = {
                let lease = self.lease.as_mut().expect("checked lease active");
                let already_cancelled = lease.cancel_claimed();
                let cancel_notify = lease.cancel_notify();
                let connect_timeout = lease.connect_timeout();
                let flush_now = flush_end && is_last;
                let conn = lease.connection_mut();
                let timed = {
                    let write_fut = write_vectored_frame_duplex(conn, &hdr, chunk, flush_now);
                    tokio::pin!(write_fut);
                    let cancel_timeout = async move {
                        if !already_cancelled {
                            cancel_notify.notified().await;
                        }
                        tokio::time::sleep(connect_timeout).await;
                    };
                    tokio::pin!(cancel_timeout);
                    tokio::select! {
                        biased;
                        res = &mut write_fut => Some(res),
                        () = &mut cancel_timeout => None,
                    }
                };
                match timed {
                    Some(res) => res,
                    None => {
                        conn.mark_closed();
                        Err(PostgresError::Operational(
                            "cancelled COPY FROM write timed out while awaiting backend response"
                                .to_string(),
                        ))
                    }
                }
            };

            match outcome {
                Ok(DuplexWriteOutcome::Completed) => {}
                Ok(DuplexWriteOutcome::BackendError { err, frame_torn }) => {
                    self.recover_after_backend_error(frame_torn).await;
                    return Err(err);
                }
                Err(transport_err) => {
                    self.retire_on_failure().await;
                    return Err(transport_err);
                }
            }
        }
        Ok(())
    }

    async fn recover_after_backend_error(&mut self, frame_torn: bool) {
        self.closed.store(true, Ordering::Release);
        let Some(mut lease) = self.lease.take() else {
            return;
        };
        let deadline = Instant::now() + lease.connect_timeout();
        let drained = lease
            .connection_mut()
            .drain_to_ready_for_query_until(Some(deadline))
            .await
            .is_ok();

        if !drained || frame_torn || lease.cancel_claimed() {
            if !self.owns_transaction {
                lease.mark_ambient_failed_on_retire();
            }
            lease.finish_retired().await;
            return;
        }

        if self.owns_transaction {
            let rb_budget = lease.connect_timeout().min(Duration::from_millis(250));
            let conn = lease.connection_mut();
            if conn.transaction_status() != TransactionStatus::Idle {
                match tokio::time::timeout(rb_budget, conn.rollback()).await {
                    Ok(Ok(_)) => lease.finish_clean().await,
                    _ => {
                        conn.mark_closed();
                        lease.finish_retired().await;
                    }
                }
            } else {
                lease.finish_clean().await;
            }
        } else {
            lease.finish_clean().await;
        }
    }

    async fn retire_on_failure(&mut self) {
        self.closed.store(true, Ordering::Release);
        if let Some(mut lease) = self.lease.take() {
            lease.connection_mut().mark_closed();
            if !self.owns_transaction {
                lease.mark_ambient_failed_on_retire();
            }
            lease.finish_retired().await;
        }
    }

    /// Write the `PGCOPY` header (if zero rows were written), single `-1i16` trailer, and
    /// `CopyDone`, verify `CommandComplete("COPY <n>")` + `ReadyForQuery`, commit only
    /// COPY-owned transactions, and return the inserted row count.
    pub async fn finish(&mut self) -> Result<u64, PostgresError> {
        let _busy = self.enter_busy()?;
        if self.is_closed() || self.lease.is_none() {
            return Err(PostgresError::Interface(
                "cannot call finish() on a closed COPY FROM stream".to_string(),
            ));
        }
        if self
            .lease
            .as_ref()
            .is_some_and(CopySessionLease::cancel_claimed)
        {
            let _ = self.abort_internal("COPY FROM finish cancelled").await;
            return Err(PostgresError::Operational(
                "COPY FROM finish was cancelled".to_string(),
            ));
        }

        let mut trailer_payload = BytesMut::with_capacity(PGCOPY_HEADER_BYTES + 2);
        self.encoder.finish_trailer(&mut trailer_payload)?;

        self.chunk_frame_buf.clear();
        frontend::CopyData::new(trailer_payload.as_ref())
            .map_err(|e| {
                PostgresError::Protocol(format!("failed to encode CopyData trailer: {e}"))
            })?
            .write(&mut self.chunk_frame_buf);
        frontend::copy_done(&mut self.chunk_frame_buf);

        let write_outcome = {
            let lease = self.lease.as_mut().expect("checked lease");
            let already_cancelled = lease.cancel_claimed();
            let cancel_notify = lease.cancel_notify();
            let connect_timeout = lease.connect_timeout();
            let conn = lease.connection_mut();
            let timed = {
                let write_fut = write_frame_duplex(conn, &self.chunk_frame_buf, true);
                tokio::pin!(write_fut);
                let cancel_timeout = async move {
                    if !already_cancelled {
                        cancel_notify.notified().await;
                    }
                    tokio::time::sleep(connect_timeout).await;
                };
                tokio::pin!(cancel_timeout);
                tokio::select! {
                    biased;
                    res = &mut write_fut => Some(res),
                    () = &mut cancel_timeout => None,
                }
            };
            match timed {
                Some(res) => res,
                None => {
                    conn.mark_closed();
                    Err(PostgresError::Operational(
                        "cancelled COPY FROM finish timed out while flushing CopyDone".to_string(),
                    ))
                }
            }
        };
        self.chunk_frame_buf.clear();

        match write_outcome {
            Ok(DuplexWriteOutcome::Completed) => {}
            Ok(DuplexWriteOutcome::BackendError { err, frame_torn }) => {
                self.recover_after_backend_error(frame_torn).await;
                return Err(err);
            }
            Err(err) => {
                self.retire_on_failure().await;
                return Err(err);
            }
        }

        self.closed.store(true, Ordering::Release);
        let mut lease = self.lease.take().expect("checked lease");

        let mut copy_rows: Option<u64> = None;
        let mut server_err: Option<PostgresError> = None;
        let mut proto_err: Option<PostgresError> = None;

        let drain_res: Result<(), PostgresError> = {
            let already_cancelled = lease.cancel_claimed();
            let cancel_notify = lease.cancel_notify();
            let connect_timeout = lease.connect_timeout();
            let conn = lease.connection_mut();
            let drain_fut = async {
                loop {
                    let msg = read_message(&mut conn.stream, &mut conn.read_buf, None).await?;
                    match msg {
                        Message::CommandComplete(body) => match body.tag() {
                            Ok(tag) => match parse_copy_command_tag(tag) {
                                Ok(n) => copy_rows = Some(n),
                                Err(e) => proto_err = Some(e),
                            },
                            Err(e) => {
                                proto_err = Some(PostgresError::Protocol(format!(
                                    "invalid COPY FROM CommandComplete UTF-8: {e}"
                                )));
                            }
                        },
                        Message::ErrorResponse(body) => {
                            let srv = parse_error_response(&body)?;
                            if server_err.is_none() {
                                server_err = Some(PostgresError::Server(srv));
                            }
                        }
                        Message::NoticeResponse(_) => {}
                        Message::ParameterStatus(body) => {
                            conn.handle_parameter_status_frame(&body)?;
                        }
                        Message::NotificationResponse(body) => {
                            conn.handle_notification_frame(&body)?;
                        }
                        Message::ReadyForQuery(body) => {
                            conn.set_exchange_state(ExchangeState::Idle);
                            let status = TransactionStatus::from_wire_tag(body.status())?;
                            conn.set_transaction_status_from_wire(status);
                            break Ok(());
                        }
                        _ => {
                            break Err(PostgresError::Protocol(
                                "unexpected backend frame after COPY FROM CopyDone".to_string(),
                            ));
                        }
                    }
                }
            };
            tokio::pin!(drain_fut);
            let cancel_timeout = async move {
                if !already_cancelled {
                    cancel_notify.notified().await;
                }
                tokio::time::sleep(connect_timeout).await;
            };
            tokio::pin!(cancel_timeout);
            tokio::select! {
                biased;
                res = &mut drain_fut => res,
                () = &mut cancel_timeout => Err(PostgresError::Operational(
                    "cancelled COPY FROM finish timed out while awaiting server completion"
                        .to_string(),
                )),
            }
        };

        if let Err(drain_err) = drain_res {
            lease.connection_mut().mark_closed();
            if !self.owns_transaction {
                lease.mark_ambient_failed_on_retire();
            }
            lease.finish_retired().await;
            return Err(drain_err);
        }

        if let Some(err) = server_err {
            if lease.cancel_claimed() {
                if !self.owns_transaction {
                    lease.mark_ambient_failed_on_retire();
                }
                lease.finish_retired().await;
            } else if self.owns_transaction {
                let rolled_back = if lease.connection_mut().transaction_status()
                    != TransactionStatus::Idle
                {
                    if run_lease_tx_step(&mut lease, false, "COPY FROM error rollback timed out")
                        .await
                        .is_ok()
                        && !lease.cancel_claimed()
                    {
                        true
                    } else {
                        lease.connection_mut().mark_closed();
                        false
                    }
                } else {
                    true
                };
                if rolled_back {
                    lease.finish_clean().await;
                } else {
                    lease.finish_retired().await;
                }
            } else {
                lease.finish_clean().await;
            }
            return Err(err);
        }

        if let Some(err) = proto_err {
            if self.owns_transaction
                && !lease.cancel_claimed()
                && lease.connection_mut().transaction_status() != TransactionStatus::Idle
            {
                let _ = run_lease_tx_step(
                    &mut lease,
                    false,
                    "COPY FROM protocol error rollback timed out",
                )
                .await;
            }
            lease.connection_mut().mark_closed();
            if !self.owns_transaction {
                lease.mark_ambient_failed_on_retire();
            }
            lease.finish_retired().await;
            return Err(err);
        }

        let Some(rows) = copy_rows else {
            if self.owns_transaction
                && !lease.cancel_claimed()
                && lease.connection_mut().transaction_status() != TransactionStatus::Idle
            {
                let _ = run_lease_tx_step(
                    &mut lease,
                    false,
                    "COPY FROM missing CommandComplete rollback timed out",
                )
                .await;
            }
            lease.connection_mut().mark_closed();
            if !self.owns_transaction {
                lease.mark_ambient_failed_on_retire();
            }
            lease.finish_retired().await;
            return Err(PostgresError::Protocol(
                "missing CommandComplete(`COPY <n>`) after COPY FROM CopyDone".to_string(),
            ));
        };

        if self.owns_transaction {
            let commit_res = run_lease_tx_step(
                &mut lease,
                true,
                "cancelled COPY FROM commit timed out while awaiting server completion",
            )
            .await;
            if let Err(commit_err) = commit_res {
                let is_closed = lease.connection_mut().is_closed();
                if is_closed || lease.cancel_claimed() {
                    lease.finish_retired().await;
                } else if run_lease_tx_step(
                    &mut lease,
                    false,
                    "COPY FROM post-commit-error rollback timed out",
                )
                .await
                .is_ok()
                    && !lease.cancel_claimed()
                {
                    lease.finish_clean().await;
                } else {
                    lease.connection_mut().mark_closed();
                    lease.finish_retired().await;
                }
                return Err(commit_err);
            }
        }

        if lease.cancel_claimed() {
            if !self.owns_transaction {
                lease.mark_ambient_failed_on_retire();
                lease.finish_retired().await;
                return Err(PostgresError::Operational(
                    "COPY FROM finish was cancelled".to_string(),
                ));
            }
            lease.finish_retired().await;
        } else {
            lease.finish_clean().await;
        }
        Ok(rows)
    }

    /// Abort the active `COPY FROM` stream idempotently using sanitized `frontend::copy_fail`
    /// (`<= 256` UTF-8 bytes, NUL -> `'?'`), draining `ErrorResponse` + `ReadyForQuery` under
    /// `connect_timeout`, rolling back COPY-owned transactions, and leaving ambient transactions in `'E'`.
    pub async fn abort(&mut self, reason: &str) -> Result<(), PostgresError> {
        let _busy = self.enter_busy()?;
        self.abort_internal(reason).await
    }

    pub(crate) async fn abort_internal(&mut self, reason: &str) -> Result<(), PostgresError> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let Some(lease) = self.lease.take() else {
            return Ok(());
        };
        abort_copy_in_lease(lease, self.owns_transaction, reason).await;
        Ok(())
    }
}

impl Drop for CopyFromStream {
    fn drop(&mut self) {
        let Some(lease) = self.lease.take() else {
            return;
        };
        self.closed.store(true, Ordering::Release);
        let owns_transaction = self.owns_transaction;
        lease.begin_drop_cleanup();
        let cleanup = async move {
            abort_copy_in_lease(lease, owns_transaction, "COPY FROM dropped before finish").await;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(cleanup);
        } else {
            vertebra_db::py_async::db_runtime_handle().spawn(cleanup);
        }
    }
}

struct BusyResetGuard {
    flag: Arc<AtomicBool>,
}

impl Drop for BusyResetGuard {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

async fn run_lease_tx_step(
    lease: &mut CopySessionLease,
    is_commit: bool,
    timeout_msg: &'static str,
) -> Result<crate::TransactionDisposition, PostgresError> {
    let already_cancelled = lease.cancel_claimed();
    let cancel_notify = lease.cancel_notify();
    let connect_timeout = lease.connect_timeout();
    let conn = lease.connection_mut();
    let cancel_timeout = async move {
        if !already_cancelled {
            cancel_notify.notified().await;
        }
        tokio::time::sleep(connect_timeout).await;
    };
    tokio::pin!(cancel_timeout);
    let timed = if is_commit {
        let fut = conn.commit();
        tokio::pin!(fut);
        tokio::select! {
            biased;
            res = &mut fut => Some(res),
            () = &mut cancel_timeout => None,
        }
    } else {
        let fut = tokio::time::timeout(connect_timeout, conn.rollback());
        tokio::pin!(fut);
        tokio::select! {
            biased;
            res = &mut fut => res.ok(),
            () = &mut cancel_timeout => None,
        }
    };
    match timed {
        Some(res) => res,
        None => {
            conn.mark_closed();
            Err(PostgresError::Operational(timeout_msg.to_string()))
        }
    }
}

pub(crate) async fn abort_copy_in_lease(
    mut lease: CopySessionLease,
    owns_transaction: bool,
    reason: &str,
) {
    let sanitized = sanitize_copy_fail_reason(reason);
    let deadline = Instant::now() + lease.connect_timeout();

    let mut frame = BytesMut::with_capacity(6 + sanitized.len());
    if frontend::copy_fail(&sanitized, &mut frame).is_err() {
        lease.connection_mut().mark_closed();
        if !owns_transaction {
            lease.mark_ambient_failed_on_retire();
        }
        lease.finish_retired().await;
        return;
    }

    let send_and_drain = {
        let conn = lease.connection_mut();
        tokio::time::timeout_at(deadline, async {
            match write_frame_duplex(conn, &frame, true).await {
                Ok(DuplexWriteOutcome::Completed) => {
                    conn.drain_to_ready_for_query_until(Some(deadline)).await
                }
                Ok(DuplexWriteOutcome::BackendError { frame_torn, .. }) => {
                    if frame_torn {
                        Err(PostgresError::Transport(
                            "torn CopyFail frame during concurrent backend ErrorResponse"
                                .to_string(),
                        ))
                    } else {
                        conn.drain_to_ready_for_query_until(Some(deadline)).await
                    }
                }
                Err(e) => Err(e),
            }
        })
        .await
    };

    if !matches!(send_and_drain, Ok(Ok(()))) || lease.cancel_claimed() {
        lease.connection_mut().mark_closed();
        if !owns_transaction {
            lease.mark_ambient_failed_on_retire();
        }
        lease.finish_retired().await;
        return;
    }

    if owns_transaction {
        let needs_rb = lease.connection_mut().transaction_status() != TransactionStatus::Idle;
        if needs_rb {
            let rb = tokio::time::timeout_at(deadline, lease.connection_mut().rollback()).await;
            if !matches!(rb, Ok(Ok(_))) {
                lease.connection_mut().mark_closed();
                lease.finish_retired().await;
                return;
            }
        }
    }

    lease.finish_clean().await;
}

/// Abort a `CopyIn` subprotocol exchange opened directly on [`PostgresConnection`] (e.g. when
/// `CopyInResponse` reported non-binary format), draining `ErrorResponse` + `ReadyForQuery` boundedly.
pub(crate) async fn abort_copy_in_on_connection(
    conn: &mut PostgresConnection,
    reason: &str,
    deadline: Instant,
) -> Result<(), PostgresError> {
    let sanitized = sanitize_copy_fail_reason(reason);
    conn.write_buf.clear();
    frontend::copy_fail(&sanitized, &mut conn.write_buf)
        .map_err(|e| PostgresError::Protocol(format!("failed to encode CopyFail: {e}")))?;
    let write_res = tokio::time::timeout_at(deadline, async {
        conn.stream.write_all(&conn.write_buf).await?;
        conn.stream.flush().await
    })
    .await;
    conn.write_buf.clear();
    let write_res = match write_res {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(PostgresError::Transport(format!(
            "CopyFail write failed: {e}"
        ))),
        Err(_) => Err(PostgresError::Transport(
            "CopyFail write timed out".to_string(),
        )),
    };
    conn.close_on_err(write_res)?;
    conn.drain_to_ready_for_query_until(Some(deadline)).await
}
