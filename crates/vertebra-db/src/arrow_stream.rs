//! Engine-neutral pure-Rust Arrow [`RecordBatch`] stream trait and blocking [`RecordBatchReader`]
//! adapter.
//!
//! Compiles under `--no-default-features --features arrow-ffi` with zero `pyo3` or TLS
//! dependencies.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use tokio::sync::mpsc;

use crate::arrow_ffi::ipc_panic_message;
use crate::cancel::{CancelHandle, CancelSignal, TransportError};

/// Engine-neutral pure-Rust streaming source of Arrow [`RecordBatch`] values.
///
/// Every Arrow-capable Vertebra database driver implements this trait unconditionally (without
/// requiring `pyo3`) so downstream wire protocols, HTTP streaming transcoders, and C Data
/// Interface exporters can pull batches uniformly and propagate out-of-band cancellation.
pub trait ArrowStreamSource: Send + Unpin {
    /// Return the schema shared by all batches produced by this stream.
    fn schema(&self) -> SchemaRef;

    /// Poll for the next [`RecordBatch`], `None` on end-of-stream, or `Err(TransportError)`.
    fn poll_next_batch(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>>;

    /// Return an optional out-of-band cancellation handle paired with this stream.
    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        None
    }
}

impl<T: ArrowStreamSource + ?Sized> ArrowStreamSource for Box<T> {
    fn schema(&self) -> SchemaRef {
        (**self).schema()
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        Pin::new(&mut **self).poll_next_batch(cx)
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        (**self).cancel_handle()
    }
}

/// Zero-allocation future returned by [`ArrowStreamSourceExt::next_batch`].
pub struct NextBatchFuture<'a, S: ArrowStreamSource + ?Sized> {
    source: &'a mut S,
}

impl<S: ArrowStreamSource + ?Sized> Future for NextBatchFuture<'_, S> {
    type Output = Option<Result<RecordBatch, TransportError>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut *self.source).poll_next_batch(cx)
    }
}

/// Async convenience helpers for any [`ArrowStreamSource`].
pub trait ArrowStreamSourceExt: ArrowStreamSource {
    /// Await the next [`RecordBatch`] from this stream without heap allocation.
    fn next_batch(&mut self) -> NextBatchFuture<'_, Self> {
        NextBatchFuture { source: self }
    }
}

impl<T: ArrowStreamSource + ?Sized> ArrowStreamSourceExt for T {}

/// In-memory [`ArrowStreamSource`] backed by a pre-materialized `Vec<RecordBatch>`.
pub struct VecArrowStreamSource {
    schema: SchemaRef,
    batches: std::vec::IntoIter<RecordBatch>,
    cancel: Option<Arc<dyn CancelHandle>>,
    exhausted: bool,
}

impl VecArrowStreamSource {
    /// Create a stream yielding `batches` under `schema`.
    #[must_use]
    pub fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self {
            schema,
            batches: batches.into_iter(),
            cancel: None,
            exhausted: false,
        }
    }

    /// Attach an out-of-band [`CancelHandle`] to this stream.
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = Some(cancel);
        self
    }
}

impl ArrowStreamSource for VecArrowStreamSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        if self.exhausted {
            return Poll::Ready(None);
        }
        match self.batches.next() {
            Some(batch) => Poll::Ready(Some(Ok(batch))),
            None => {
                self.exhausted = true;
                Poll::Ready(None)
            }
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel.as_ref().map(Arc::clone)
    }
}

/// Bounded-channel [`ArrowStreamSource`] driven by a producer task sending batches over
/// `tokio::sync::mpsc::Receiver`.
///
/// Dropping this source closes the receiver immediately so producers observe send closure and
/// stop work with bounded memory.
pub struct ChannelArrowStreamSource {
    schema: SchemaRef,
    rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
    cancel: Option<Arc<dyn CancelHandle>>,
    exhausted: bool,
}

impl ChannelArrowStreamSource {
    /// Create a channel-backed stream paired with an optional [`CancelHandle`].
    #[must_use]
    pub fn new(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        Self {
            schema,
            rx,
            cancel,
            exhausted: false,
        }
    }
}

impl ArrowStreamSource for ChannelArrowStreamSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        if self.exhausted {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
            Poll::Ready(None) => {
                self.exhausted = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel.as_ref().map(Arc::clone)
    }
}

/// Bounded blocking-producer-to-async-consumer [`RecordBatch`] queue shared by synchronous-worker
/// drivers (such as DuckDB and SQLite) without coupling producer threads to a Tokio runtime.
///
/// Backpressure blocks the producer via [`Condvar`] once `capacity` batches are queued and wakes
/// both sides promptly on cancellation, producer completion, or consumer drop.
pub struct BlockingBatchQueue {
    state: Mutex<BlockingBatchQueueState>,
    space_available: Condvar,
}

struct BlockingBatchQueueState {
    buf: VecDeque<Result<RecordBatch, TransportError>>,
    capacity: usize,
    closed_by_producer: bool,
    closed_by_consumer: bool,
    consumer_waker: Option<Waker>,
}

impl BlockingBatchQueue {
    /// Create a bounded batch queue holding at most `capacity.max(1)` items.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            state: Mutex::new(BlockingBatchQueueState {
                buf: VecDeque::with_capacity(cap),
                capacity: cap,
                closed_by_producer: false,
                closed_by_consumer: false,
                consumer_waker: None,
            }),
            space_available: Condvar::new(),
        }
    }

    /// Push one batch or error from a blocking producer thread, blocking while the queue is full
    /// until space frees up, the consumer drops, or `cancelled` becomes `true`.
    ///
    /// Returns `false` if the consumer dropped or an `Ok` batch was suppressed by cancellation.
    pub fn push(&self, item: Result<RecordBatch, TransportError>, cancelled: &AtomicBool) -> bool {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !guard.closed_by_consumer
            && !cancelled.load(Ordering::Acquire)
            && guard.buf.len() >= guard.capacity
        {
            guard = self
                .space_available
                .wait(guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        if guard.closed_by_consumer {
            return false;
        }
        if cancelled.load(Ordering::Acquire) && item.is_ok() {
            return false;
        }
        guard.buf.push_back(item);
        let waker = guard.consumer_waker.take();
        drop(guard);
        if let Some(waker) = waker {
            waker.wake();
        }
        true
    }

    /// Signal end-of-stream from the producer side and wake any parked consumer task.
    pub fn close_producer(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.closed_by_producer = true;
        let waker = guard.consumer_waker.take();
        drop(guard);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Wake both blocked producers and any parked async consumer after cancellation is flagged.
    pub fn notify_cancelled(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let waker = guard.consumer_waker.take();
        self.space_available.notify_all();
        drop(guard);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Close the consumer side on stream drop, discarding queued batches and unblocking producers.
    pub fn close_consumer(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.closed_by_consumer = true;
        guard.buf.clear();
        guard.consumer_waker = None;
        self.space_available.notify_all();
    }

    /// Poll for the next queued item from an async consumer task.
    pub fn poll_pop(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(item) = guard.buf.pop_front() {
            self.space_available.notify_one();
            return Poll::Ready(Some(item));
        }
        if guard.closed_by_producer {
            return Poll::Ready(None);
        }
        match &mut guard.consumer_waker {
            Some(existing) if existing.will_wake(cx.waker()) => {}
            slot => *slot = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

/// RAII guard invoking [`BlockingBatchQueue::close_producer`] on every exit path, including panic.
pub struct BlockingProducerCloseGuard {
    queue: Arc<BlockingBatchQueue>,
}

impl BlockingProducerCloseGuard {
    /// Arm a producer close guard for `queue`.
    #[must_use]
    pub fn new(queue: Arc<BlockingBatchQueue>) -> Self {
        Self { queue }
    }
}

impl Drop for BlockingProducerCloseGuard {
    fn drop(&mut self) {
        self.queue.close_producer();
    }
}

/// Poll `channel` while also observing `signal` without losing wakeups when cancellation fires
/// while a consumer is parked on an idle open channel.
pub fn poll_channel_with_cancel(
    channel: &mut ChannelArrowStreamSource,
    signal: &CancelSignal,
    exhausted: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<Option<Result<RecordBatch, TransportError>>> {
    if signal.is_cancelled() {
        *exhausted = true;
        return Poll::Ready(Some(Err(TransportError::Cancelled)));
    }
    match Pin::new(channel).poll_next_batch(cx) {
        Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
        Poll::Ready(Some(Err(err))) => {
            *exhausted = true;
            Poll::Ready(Some(Err(err)))
        }
        Poll::Ready(None) => {
            *exhausted = true;
            Poll::Ready(None)
        }
        Poll::Pending => {
            if signal.register_and_check(cx) {
                *exhausted = true;
                Poll::Ready(Some(Err(TransportError::Cancelled)))
            } else {
                Poll::Pending
            }
        }
    }
}

/// Synchronous [`RecordBatchReader`] adapter driving an async [`ArrowStreamSource`] via
/// [`crate::runtime::block_on_runtime`].
///
/// Safe to poll both outside and inside active Tokio runtimes (`current_thread` or
/// `multi_thread`), maps [`TransportError`] into [`ArrowError::ExternalError`] so callers can
/// downcast back to [`TransportError`], and traps Rust panics inside `next()` and `Drop` so no
/// unwind can cross `extern "C"` Arrow C Stream Interface callbacks.
pub struct ArrowStreamBlockingReader {
    schema: SchemaRef,
    source: Option<Box<dyn ArrowStreamSource>>,
    exhausted: bool,
}

impl ArrowStreamBlockingReader {
    /// Wrap a boxed [`ArrowStreamSource`] as a synchronous [`RecordBatchReader`].
    #[must_use]
    pub fn new(source: Box<dyn ArrowStreamSource>) -> Self {
        let schema = source.schema();
        Self {
            schema,
            source: Some(source),
            exhausted: false,
        }
    }

    /// Return the underlying stream's optional [`CancelHandle`].
    #[must_use]
    pub fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.source.as_ref().and_then(|s| s.cancel_handle())
    }
}

impl Drop for ArrowStreamBlockingReader {
    fn drop(&mut self) {
        if let Some(source) = self.source.take() {
            let _ = catch_unwind(AssertUnwindSafe(move || drop(source)));
        }
    }
}

impl Iterator for ArrowStreamBlockingReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.exhausted {
            return None;
        }
        let Some(source) = self.source.as_mut() else {
            self.exhausted = true;
            return None;
        };
        match catch_unwind(AssertUnwindSafe(|| {
            crate::runtime::block_on_runtime(source.next_batch())
        })) {
            Ok(Some(Ok(batch))) => Some(Ok(batch)),
            Ok(Some(Err(err))) => {
                self.exhausted = true;
                Some(Err(ArrowError::ExternalError(Box::new(err))))
            }
            Ok(None) => {
                self.exhausted = true;
                None
            }
            Err(payload) => {
                self.exhausted = true;
                let msg = ipc_panic_message(payload.as_ref());
                Some(Err(ArrowError::ExternalError(Box::new(
                    TransportError::Io(io::Error::other(format!(
                        "ArrowStreamSource panicked: {msg}"
                    ))),
                ))))
            }
        }
    }
}

impl RecordBatchReader for ArrowStreamBlockingReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    use super::*;
    use crate::cancel::BoxFuture;

    struct FlagCancelHandle {
        cancelled: Arc<AtomicBool>,
    }

    impl CancelHandle for FlagCancelHandle {
        fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
            self.cancelled.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    fn sample_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
        ]))
    }

    fn sample_batch(schema: &SchemaRef, ids: &[i64], labels: &[Option<&str>]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(labels.to_vec())),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn vec_and_channel_sources_stream_batches_and_preserve_schema() {
        let schema = sample_schema();
        let b1 = sample_batch(&schema, &[1, 2], &[Some("a"), None]);
        let empty = RecordBatch::new_empty(Arc::clone(&schema));
        let b2 = sample_batch(&schema, &[3], &[Some("c")]);

        let mut vec_src = VecArrowStreamSource::new(
            Arc::clone(&schema),
            vec![b1.clone(), empty.clone(), b2.clone()],
        );
        assert_eq!(vec_src.schema(), schema);
        let mut collected = Vec::new();
        while let Some(batch) = vec_src.next_batch().await {
            collected.push(batch.unwrap());
        }
        assert_eq!(collected.len(), 3);
        assert_eq!(collected[0].num_rows(), 2);
        assert_eq!(collected[1].num_rows(), 0);
        assert_eq!(collected[2].num_rows(), 1);
        assert!(vec_src.next_batch().await.is_none());

        let mut zero_src = VecArrowStreamSource::new(Arc::clone(&schema), Vec::new());
        assert_eq!(zero_src.schema(), schema);
        assert!(zero_src.next_batch().await.is_none());

        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(b1)).await.unwrap();
        tx.send(Ok(b2)).await.unwrap();
        drop(tx);

        let mut chan_src = ChannelArrowStreamSource::new(Arc::clone(&schema), rx, None);
        assert_eq!(chan_src.schema(), schema);
        let first = chan_src.next_batch().await.unwrap().unwrap();
        let second = chan_src.next_batch().await.unwrap().unwrap();
        assert_eq!(first.num_rows(), 2);
        assert_eq!(second.num_rows(), 1);
        assert!(chan_src.next_batch().await.is_none());
        assert!(chan_src.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn channel_source_backpressure_and_cancel_handle() {
        let schema = sample_schema();
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel: Arc<dyn CancelHandle> = Arc::new(FlagCancelHandle {
            cancelled: Arc::clone(&cancelled),
        });

        let (tx, rx) = mpsc::channel(1);
        let mut src = ChannelArrowStreamSource::new(Arc::clone(&schema), rx, Some(cancel));
        let handle = src.cancel_handle().expect("cancel handle");
        handle.cancel().await.unwrap();
        assert!(cancelled.load(Ordering::SeqCst));

        tx.send(Err(TransportError::Cancelled)).await.unwrap();
        let err = src.next_batch().await.unwrap().unwrap_err();
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));

        // Dropping the consumer closes the bounded channel so producers abort promptly.
        drop(src);
        let b = sample_batch(&schema, &[9], &[Some("z")]);
        assert!(tx.send(Ok(b)).await.is_err());
    }

    #[test]
    fn blocking_reader_works_outside_and_inside_tokio_runtime() {
        let schema = sample_schema();
        let b1 = sample_batch(&schema, &[10, 20], &[Some("x"), Some("y")]);

        // Plain thread with TransportError preservation.
        let (tx, rx) = mpsc::channel(2);
        tx.try_send(Ok(b1.clone())).unwrap();
        tx.try_send(Err(TransportError::Cancelled)).unwrap();
        drop(tx);
        let mut reader = ArrowStreamBlockingReader::new(Box::new(ChannelArrowStreamSource::new(
            Arc::clone(&schema),
            rx,
            None,
        )));
        assert_eq!(reader.schema(), schema);
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 2);
        let arrow_err = reader.next().unwrap().unwrap_err();
        match arrow_err {
            ArrowError::ExternalError(boxed) => {
                let transport_err = boxed
                    .downcast_ref::<TransportError>()
                    .expect("expected TransportError inside ArrowError::ExternalError");
                assert!(matches!(transport_err, TransportError::Cancelled));
                assert_eq!(transport_err.sqlstate(), Some("57014"));
            }
            other => panic!("expected ExternalError, got {other:?}"),
        }
        assert!(reader.next().is_none());
        assert!(reader.next().is_none());

        // Inside a current_thread Tokio runtime while producer runs on the shared DB runtime.
        let ct = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ct_rows: usize = ct.block_on(async {
            let (tx, rx) = mpsc::channel(1);
            let s = Arc::clone(&schema);
            let batch = b1.clone();
            crate::runtime::runtime_handle().spawn(async move {
                let _ = tx.send(Ok(batch)).await;
            });
            let reader = ArrowStreamBlockingReader::new(Box::new(ChannelArrowStreamSource::new(
                s, rx, None,
            )));
            reader.map(|r| r.unwrap().num_rows()).sum()
        });
        assert_eq!(ct_rows, 2);

        // Inside a multi_thread Tokio runtime.
        let mt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mt_rows: usize = mt.block_on(async {
            let src = VecArrowStreamSource::new(Arc::clone(&schema), vec![b1.clone()]);
            let reader = ArrowStreamBlockingReader::new(Box::new(src));
            reader.map(|r| r.unwrap().num_rows()).sum()
        });
        assert_eq!(mt_rows, 2);
    }

    #[tokio::test]
    async fn poll_channel_with_cancel_wakes_parked_consumer() {
        use crate::cancel::wrap_cancel_with_signal;

        struct NoopCancel;
        impl CancelHandle for NoopCancel {
            fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
                Box::pin(async { Ok(()) })
            }
        }

        let schema = sample_schema();
        let (_tx, rx) = mpsc::channel::<Result<RecordBatch, TransportError>>(1);
        let signal = Arc::new(CancelSignal::new());
        let handle = wrap_cancel_with_signal(&signal, Some(Arc::new(NoopCancel))).unwrap();
        let mut channel = ChannelArrowStreamSource::new(schema, rx, None);
        let mut exhausted = false;

        let consumer = tokio::spawn(async move {
            std::future::poll_fn(|cx| {
                poll_channel_with_cancel(&mut channel, &signal, &mut exhausted, cx)
            })
            .await
        });
        tokio::task::yield_now().await;
        handle.cancel().await.unwrap();

        let err = tokio::time::timeout(std::time::Duration::from_secs(2), consumer)
            .await
            .expect("parked consumer must wake immediately on cancel")
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));
    }
}
