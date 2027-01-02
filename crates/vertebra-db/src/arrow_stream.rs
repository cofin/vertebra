//! Engine-neutral pure-Rust Arrow [`RecordBatch`] stream trait and blocking [`RecordBatchReader`]
//! adapter.
//!
//! Compiles under `--no-default-features --features arrow-ffi` with zero `pyo3` or TLS
//! dependencies.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use tokio::sync::mpsc;

use crate::cancel::{CancelHandle, TransportError};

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

/// Synchronous [`RecordBatchReader`] adapter driving an async [`ArrowStreamSource`] via
/// [`crate::runtime::block_on_runtime`].
///
/// Safe to poll both outside and inside active Tokio runtimes (`current_thread` or
/// `multi_thread`), and maps [`TransportError`] into [`ArrowError::ExternalError`] so callers can
/// downcast back to [`TransportError`].
pub struct ArrowStreamBlockingReader {
    schema: SchemaRef,
    source: Box<dyn ArrowStreamSource>,
    exhausted: bool,
}

impl ArrowStreamBlockingReader {
    /// Wrap a boxed [`ArrowStreamSource`] as a synchronous [`RecordBatchReader`].
    #[must_use]
    pub fn new(source: Box<dyn ArrowStreamSource>) -> Self {
        let schema = source.schema();
        Self {
            schema,
            source,
            exhausted: false,
        }
    }

    /// Return the underlying stream's optional [`CancelHandle`].
    #[must_use]
    pub fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.source.cancel_handle()
    }
}

impl Iterator for ArrowStreamBlockingReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.exhausted {
            return None;
        }
        match crate::runtime::block_on_runtime(self.source.next_batch()) {
            Some(Ok(batch)) => Some(Ok(batch)),
            Some(Err(err)) => Some(Err(ArrowError::ExternalError(Box::new(err)))),
            None => {
                self.exhausted = true;
                None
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
}
