//! Pure-Rust [`SnowflakeArrowStream`] implementing [`vertebra_db::ArrowStreamSource`] with
//! bounded-concurrency partition prefetching and out-of-band [`SnowflakeCancelHandle`].

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, CancelSignal, ChannelArrowStreamSource,
    TransportError, poll_channel_with_cancel, wrap_cancel_with_signal,
};

use crate::errors::{SnowflakeError, sanitize_secret_text};
use crate::rest_client::SnowflakeRestClient;

/// Convert a [`SnowflakeError`] into an engine-neutral [`TransportError`] with secrets redacted.
#[must_use]
pub fn snowflake_error_to_transport(err: SnowflakeError) -> TransportError {
    match err {
        SnowflakeError::Cancelled(_) => TransportError::Cancelled,
        SnowflakeError::Closed => TransportError::Closed,
        SnowflakeError::Timeout(msg) => TransportError::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            sanitize_secret_text(&msg),
        )),
        SnowflakeError::Config(msg)
        | SnowflakeError::InvalidArgument(msg)
        | SnowflakeError::Codec(msg) => TransportError::InvalidConfig(sanitize_secret_text(&msg)),
        SnowflakeError::Api {
            status,
            sqlstate,
            message,
            ..
        } => {
            if sqlstate.as_deref() == Some("57014") {
                return TransportError::Cancelled;
            }
            let sanitized = sanitize_secret_text(&message);
            if status == 400 {
                TransportError::InvalidConfig(sanitized)
            } else {
                TransportError::Io(io::Error::other(sanitized))
            }
        }
        SnowflakeError::Auth(msg) | SnowflakeError::Http(msg) | SnowflakeError::Shm(msg) => {
            TransportError::Io(io::Error::other(sanitize_secret_text(&msg)))
        }
    }
}

/// Out-of-band cancellation handle cancelling a Snowflake statement via
/// `POST /api/v2/statements/{handle}/cancel`.
pub struct SnowflakeCancelHandle {
    rest: Arc<SnowflakeRestClient>,
    statement_handle: Option<String>,
    active_handle_slot: Option<Arc<Mutex<Option<String>>>>,
}

impl SnowflakeCancelHandle {
    /// Create a cancellation handle targeting an explicit `statement_handle`.
    #[must_use]
    pub fn for_handle(rest: Arc<SnowflakeRestClient>, statement_handle: String) -> Self {
        Self {
            rest,
            statement_handle: Some(statement_handle),
            active_handle_slot: None,
        }
    }

    /// Create a cancellation handle reading the active handle dynamically from `active_handle_slot`.
    #[must_use]
    pub fn for_slot(
        rest: Arc<SnowflakeRestClient>,
        active_handle_slot: Arc<Mutex<Option<String>>>,
    ) -> Self {
        Self {
            rest,
            statement_handle: None,
            active_handle_slot: Some(active_handle_slot),
        }
    }

    fn resolve_handle(&self) -> Option<String> {
        if let Some(ref h) = self.statement_handle
            && !h.is_empty()
        {
            return Some(h.clone());
        }
        self.active_handle_slot.as_ref().and_then(|slot| {
            slot.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
                .filter(|h| !h.is_empty())
        })
    }
}

impl CancelHandle for SnowflakeCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            let Some(handle) = self.resolve_handle() else {
                return Ok(());
            };
            self.rest
                .cancel_statement(&handle)
                .await
                .map_err(snowflake_error_to_transport)
        })
    }
}

/// Pure-Rust [`ArrowStreamSource`] streaming Snowflake Arrow IPC partitions in exact order
/// with bounded-concurrency prefetching and out-of-band cancellation.
pub struct SnowflakeArrowStream {
    schema: SchemaRef,
    channel: ChannelArrowStreamSource,
    cancel_signal: Arc<CancelSignal>,
    cancel: Option<Arc<dyn CancelHandle>>,
    producer_task: Option<JoinHandle<()>>,
    exhausted: bool,
}

const _: fn() = || {
    fn assert_stream<T: ArrowStreamSource + Send + Unpin>() {}
    assert_stream::<SnowflakeArrowStream>();
};

impl SnowflakeArrowStream {
    /// Wrap a bounded `mpsc::Receiver` fed by a Snowflake partition prefetch task.
    #[must_use]
    pub fn new(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel_signal: Arc<CancelSignal>,
        cancel_handle: Option<Arc<dyn CancelHandle>>,
        producer_task: Option<JoinHandle<()>>,
    ) -> Self {
        let wrapped = wrap_cancel_with_signal(&cancel_signal, cancel_handle);
        Self {
            schema: Arc::clone(&schema),
            channel: ChannelArrowStreamSource::new(schema, rx, None),
            cancel_signal,
            cancel: wrapped,
            producer_task,
            exhausted: false,
        }
    }
}

impl Drop for SnowflakeArrowStream {
    fn drop(&mut self) {
        self.cancel_signal.mark_cancelled();
        if let Some(task) = self.producer_task.take() {
            task.abort();
        }
    }
}

impl ArrowStreamSource for SnowflakeArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let this = self.get_mut();
        if this.exhausted {
            return Poll::Ready(None);
        }
        let poll = poll_channel_with_cancel(
            &mut this.channel,
            &this.cancel_signal,
            &mut this.exhausted,
            cx,
        );
        if this.exhausted
            && let Some(task) = this.producer_task.take()
        {
            task.abort();
        }
        poll
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel.as_ref().map(Arc::clone)
    }
}
