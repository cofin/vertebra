use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use postgres_protocol::message::backend::Message;
use tokio::time::Instant;

use super::binary::{BinaryCopyDecoder, parse_copy_command_tag};
use crate::errors::PostgresError;
use crate::protocol::read_message;
use crate::query::parse_error_response;
use crate::result::TransactionStatus;
use crate::session::{CopySessionLease, ExchangeState};

/// Exclusive streaming handle over `COPY ... TO STDOUT (FORMAT binary)`.
pub struct CopyOut {
    lease: Option<CopySessionLease>,
    decoder: Option<BinaryCopyDecoder>,
    column_count: usize,
    rows_delivered: u64,
    exhausted: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
}

impl std::fmt::Debug for CopyOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyOut")
            .field("column_count", &self.column_count)
            .field("rows_delivered", &self.rows_delivered)
            .field("exhausted", &self.is_exhausted())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl CopyOut {
    pub(crate) fn new(lease: CopySessionLease, column_count: usize) -> Self {
        Self {
            lease: Some(lease),
            decoder: Some(BinaryCopyDecoder::new(column_count)),
            column_count,
            rows_delivered: 0,
            exhausted: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Number of binary columns reported by `CopyOutResponse`.
    pub const fn column_count(&self) -> usize {
        self.column_count
    }

    /// Cumulative count of decoded rows yielded by [`CopyOut::next_row`].
    pub const fn rows_delivered(&self) -> u64 {
        self.rows_delivered
    }

    /// Return `true` when `CopyDone` + `CommandComplete` + `ReadyForQuery` completed cleanly.
    pub fn is_exhausted(&self) -> bool {
        self.exhausted.load(Ordering::Acquire)
    }

    /// Return `true` when the stream has finished, errored, or been closed.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Shared lock-free `(exhausted, closed)` flags for Python facade inspection.
    pub fn status_flags(&self) -> (Arc<AtomicBool>, Arc<AtomicBool>) {
        (Arc::clone(&self.exhausted), Arc::clone(&self.closed))
    }

    /// Yield the next decoded row of optional column byte slices, or `Ok(None)` when the `COPY TO`
    /// stream finishes and verifies its `COPY <n>` completion tag.
    pub async fn next_row(&mut self) -> Result<Option<Vec<Option<Bytes>>>, PostgresError> {
        if self.is_exhausted() {
            return Ok(None);
        }
        if self.is_closed() || self.lease.is_none() {
            return Err(PostgresError::Interface(
                "cannot read from a closed COPY TO stream".to_string(),
            ));
        }

        if let Some(ref mut decoder) = self.decoder {
            match decoder.next_row() {
                Ok(Some(row)) => {
                    self.rows_delivered += 1;
                    return Ok(Some(row));
                }
                Ok(None) => {}
                Err(err) => {
                    self.abort_and_retire_on_error().await;
                    return Err(err);
                }
            }
        }

        loop {
            let msg = {
                let lease = self.lease.as_mut().expect("checked lease active");
                let already_cancelled = lease.cancel_claimed();
                let cancel_notify = lease.cancel_notify();
                let connect_timeout = lease.connect_timeout();
                let conn = lease.connection_mut();
                let timed = {
                    let read_fut = read_message(&mut conn.stream, &mut conn.read_buf, None);
                    tokio::pin!(read_fut);
                    let cancel_timeout = async move {
                        if !already_cancelled {
                            cancel_notify.notified().await;
                        }
                        tokio::time::sleep(connect_timeout).await;
                    };
                    tokio::pin!(cancel_timeout);
                    tokio::select! {
                        biased;
                        res = &mut read_fut => Some(res),
                        () = &mut cancel_timeout => None,
                    }
                };
                match timed {
                    Some(res) => res,
                    None => {
                        conn.mark_closed();
                        Err(PostgresError::Operational(
                            "cancelled COPY TO stream timed out while draining wire response"
                                .to_string(),
                        ))
                    }
                }
            };

            let msg = match msg {
                Ok(m) => m,
                Err(err) => {
                    self.retire_without_cancel().await;
                    return Err(err);
                }
            };

            match msg {
                Message::CopyData(body) => {
                    let decoder = self
                        .decoder
                        .as_mut()
                        .expect("decoder present before CopyDone");
                    if let Err(err) = decoder.push(body.data()) {
                        self.abort_and_retire_on_error().await;
                        return Err(err);
                    }
                    match decoder.next_row() {
                        Ok(Some(row)) => {
                            self.rows_delivered += 1;
                            return Ok(Some(row));
                        }
                        Ok(None) => {}
                        Err(err) => {
                            self.abort_and_retire_on_error().await;
                            return Err(err);
                        }
                    }
                }
                Message::CopyDone => {
                    return self.finish_after_copy_done().await;
                }
                Message::ErrorResponse(body) => {
                    let parsed = match parse_error_response(&body) {
                        Ok(srv) => PostgresError::Server(srv),
                        Err(err) => {
                            self.retire_without_cancel().await;
                            return Err(err);
                        }
                    };
                    self.drain_after_server_error().await;
                    return Err(parsed);
                }
                Message::NoticeResponse(_) => {}
                Message::ParameterStatus(body) => {
                    let res = self
                        .lease
                        .as_mut()
                        .expect("checked lease")
                        .connection_mut()
                        .handle_parameter_status_frame(&body);
                    if let Err(err) = res {
                        self.retire_without_cancel().await;
                        return Err(err);
                    }
                }
                Message::NotificationResponse(body) => {
                    let res = self
                        .lease
                        .as_mut()
                        .expect("checked lease")
                        .connection_mut()
                        .handle_notification_frame(&body);
                    if let Err(err) = res {
                        self.retire_without_cancel().await;
                        return Err(err);
                    }
                }
                _ => {
                    self.retire_without_cancel().await;
                    return Err(PostgresError::Protocol(
                        "unexpected backend frame during COPY TO STDOUT stream".to_string(),
                    ));
                }
            }
        }
    }

    async fn finish_after_copy_done(
        &mut self,
    ) -> Result<Option<Vec<Option<Bytes>>>, PostgresError> {
        let decode_res = self
            .decoder
            .take()
            .ok_or_else(|| PostgresError::Protocol("duplicate CopyDone frame".to_string()))
            .and_then(BinaryCopyDecoder::finish);

        let mut lease = self.lease.take().expect("lease present at CopyDone");
        let deadline = Instant::now() + lease.connect_timeout();
        let conn = lease.connection_mut();

        let mut tag_rows: Option<u64> = None;
        let mut server_err: Option<PostgresError> = None;
        let mut proto_err: Option<PostgresError> = None;

        loop {
            let msg = match read_message(&mut conn.stream, &mut conn.read_buf, Some(deadline)).await
            {
                Ok(m) => m,
                Err(err) => {
                    conn.mark_closed();
                    self.closed.store(true, Ordering::Release);
                    lease.finish_retired().await;
                    return Err(decode_res.err().unwrap_or(err));
                }
            };
            match msg {
                Message::CommandComplete(body) => match body.tag() {
                    Ok(tag) => match parse_copy_command_tag(tag) {
                        Ok(n) => tag_rows = Some(n),
                        Err(e) => proto_err = Some(e),
                    },
                    Err(e) => {
                        proto_err = Some(PostgresError::Protocol(format!(
                            "invalid COPY CommandComplete UTF-8: {e}"
                        )));
                    }
                },
                Message::ErrorResponse(body) => match parse_error_response(&body) {
                    Ok(srv) => {
                        if server_err.is_none() {
                            server_err = Some(PostgresError::Server(srv));
                        }
                    }
                    Err(e) => {
                        conn.mark_closed();
                        self.closed.store(true, Ordering::Release);
                        lease.finish_retired().await;
                        return Err(e);
                    }
                },
                Message::NoticeResponse(_) => {}
                Message::ParameterStatus(body) => {
                    if let Err(e) = conn.handle_parameter_status_frame(&body) {
                        self.closed.store(true, Ordering::Release);
                        lease.finish_retired().await;
                        return Err(e);
                    }
                }
                Message::NotificationResponse(body) => {
                    if let Err(e) = conn.handle_notification_frame(&body) {
                        self.closed.store(true, Ordering::Release);
                        lease.finish_retired().await;
                        return Err(e);
                    }
                }
                Message::ReadyForQuery(body) => {
                    conn.set_exchange_state(ExchangeState::Idle);
                    let status = match TransactionStatus::from_wire_tag(body.status()) {
                        Ok(s) => s,
                        Err(e) => {
                            conn.mark_closed();
                            self.closed.store(true, Ordering::Release);
                            lease.finish_retired().await;
                            return Err(e);
                        }
                    };
                    conn.set_transaction_status_from_wire(status);
                    break;
                }
                _ => {
                    conn.mark_closed();
                    self.closed.store(true, Ordering::Release);
                    lease.finish_retired().await;
                    return Err(PostgresError::Protocol(
                        "unexpected backend frame after CopyDone before ReadyForQuery".to_string(),
                    ));
                }
            }
        }

        if let Some(err) = server_err {
            self.closed.store(true, Ordering::Release);
            if lease.cancel_claimed() {
                lease.finish_retired().await;
            } else {
                lease.finish_clean().await;
            }
            return Err(err);
        }
        if let Err(err) = decode_res {
            self.closed.store(true, Ordering::Release);
            lease.finish_retired().await;
            return Err(err);
        }
        let decoded_rows = decode_res.expect("checked Ok");
        if let Some(err) = proto_err {
            self.closed.store(true, Ordering::Release);
            lease.finish_retired().await;
            return Err(err);
        }
        let Some(expected_tag_rows) = tag_rows else {
            self.closed.store(true, Ordering::Release);
            lease.finish_retired().await;
            return Err(PostgresError::Protocol(
                "missing CommandComplete(`COPY <n>`) after CopyDone".to_string(),
            ));
        };
        if decoded_rows != expected_tag_rows || self.rows_delivered != expected_tag_rows {
            self.closed.store(true, Ordering::Release);
            lease.finish_retired().await;
            return Err(PostgresError::Protocol(format!(
                "COPY TO row count mismatch: decoded {decoded_rows} (delivered {}), server tag reported COPY {expected_tag_rows}",
                self.rows_delivered
            )));
        }

        self.exhausted.store(true, Ordering::Release);
        self.closed.store(true, Ordering::Release);
        if lease.cancel_claimed() {
            lease.finish_retired().await;
        } else {
            lease.finish_clean().await;
        }
        Ok(None)
    }

    async fn drain_after_server_error(&mut self) {
        self.decoder = None;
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
        if !drained || lease.cancel_claimed() {
            lease.finish_retired().await;
        } else {
            lease.finish_clean().await;
        }
    }

    async fn abort_and_retire_on_error(&mut self) {
        self.decoder = None;
        self.closed.store(true, Ordering::Release);
        if let Some(lease) = self.lease.take() {
            lease.cancel_drain_and_retire().await;
        }
    }

    async fn retire_without_cancel(&mut self) {
        self.decoder = None;
        self.closed.store(true, Ordering::Release);
        if let Some(mut lease) = self.lease.take() {
            lease.connection_mut().mark_closed();
            lease.finish_retired().await;
        }
    }

    /// Idempotently close the `COPY TO` stream. If not yet exhausted, issues a generation-fenced
    /// `CancelRequest`, drains backend frames under `connect_timeout`, and retires the physical socket.
    pub async fn close(&mut self) -> Result<(), PostgresError> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.decoder = None;
        if let Some(lease) = self.lease.take() {
            lease.cancel_drain_and_retire().await;
        }
        Ok(())
    }
}

impl Drop for CopyOut {
    fn drop(&mut self) {
        self.decoder = None;
        let Some(lease) = self.lease.take() else {
            return;
        };
        self.closed.store(true, Ordering::Release);
        lease.spawn_cancel_and_retire_on_drop();
    }
}
