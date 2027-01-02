//! Bounded-backpressure Arrow Flight encoding/decoding streams with cancellation propagation.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError as ArrowFlightError;
use arrow_flight::{FlightData, FlightDescriptor};
use arrow_schema::SchemaRef;
use futures_util::{Stream, StreamExt};
use prost::Message;
use tokio::sync::mpsc;
use tonic::{Status, Streaming};
use vertebra_db::arrow_ffi::{
    record_batch_logical_memory_size, validate_ipc_compressed_body_bounds,
    validate_ipc_record_batch,
};
use vertebra_db::{ArrowStreamSource, CancelHandle};

use super::error::FlightError;

/// Maximum consecutive metadata-only / `MessageHeader::NONE` frames permitted before rejecting.
pub const MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES: usize = 64;
/// Maximum dictionary batches permitted per inbound `FlightData` stream.
pub const MAX_FLIGHT_DICTIONARIES: usize = 256;

/// Adapter presenting a [`Box<dyn ArrowStreamSource>`] as a `futures::Stream` of
/// `Result<RecordBatch, arrow_flight::error::FlightError>` without buffering ahead.
struct ArrowSourceStream {
    source: Box<dyn ArrowStreamSource>,
}

impl Stream for ArrowSourceStream {
    type Item = Result<RecordBatch, ArrowFlightError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut *self.source).poll_next_batch(cx) {
            Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
            Poll::Ready(Some(Err(err))) => {
                let status: Status = FlightError::Transport(err).into();
                Poll::Ready(Some(Err(ArrowFlightError::Tonic(Box::new(status)))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

fn trigger_cancel_once(
    cancel: Option<Arc<dyn CancelHandle>>,
    cancelled_once: &AtomicBool,
    rt_handle: Option<&tokio::runtime::Handle>,
) {
    let Some(handle) = cancel else {
        return;
    };
    if cancelled_once.swap(true, Ordering::AcqRel) {
        return;
    }
    let fut = async move {
        let _ = handle.cancel().await;
    };
    if let Ok(current) = tokio::runtime::Handle::try_current() {
        current.spawn(fut);
    } else if let Some(rt) = rt_handle {
        rt.spawn(fut);
    } else {
        vertebra_core::runtime::runtime_handle().spawn(fut);
    }
}

/// Stream wrapper receiving bounded [`FlightData`] frames and firing [`CancelHandle::cancel`]
/// promptly if dropped before normal stream completion (e.g. client disconnect or `RST_STREAM`).
struct CancelOnDropFlightStream {
    rx: mpsc::Receiver<Result<FlightData, Status>>,
    cancel: Option<Arc<dyn CancelHandle>>,
    cancelled_once: Arc<AtomicBool>,
    rt_handle: Option<tokio::runtime::Handle>,
    completed: bool,
}

impl Stream for CancelOnDropFlightStream {
    type Item = Result<FlightData, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
            Poll::Ready(None) => {
                self.completed = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for CancelOnDropFlightStream {
    fn drop(&mut self) {
        self.rx.close();
        if !self.completed {
            trigger_cancel_once(
                self.cancel.take(),
                &self.cancelled_once,
                self.rt_handle.as_ref(),
            );
        }
    }
}

/// Stream an [`ArrowStreamSource`] into bounded [`FlightData`] frames with HTTP/2 backpressure
/// and drop-driven [`CancelHandle`] propagation.
///
/// The producer reserves channel capacity via `mpsc::Sender::reserve` *before* polling the next
/// encoded frame, ensuring upstream batches are never pulled ahead of `buffer_batches`. Dropping
/// the returned stream before EOF closes the channel immediately and invokes `CancelHandle::cancel()`.
pub fn arrow_stream_to_flight_data(
    source: Box<dyn ArrowStreamSource>,
    buffer_batches: usize,
    max_message_bytes: usize,
) -> Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>> {
    let cap = buffer_batches.max(1);
    let schema = source.schema();
    let cancel_handle = source.cancel_handle();
    let cancelled_once = Arc::new(AtomicBool::new(false));
    let rt_handle = tokio::runtime::Handle::try_current().ok();

    let (tx, rx) = mpsc::channel::<Result<FlightData, Status>>(cap);

    let target_size = if max_message_bytes <= 1024 {
        max_message_bytes.max(256)
    } else {
        max_message_bytes
            .saturating_sub(max_message_bytes / 8)
            .max(1024)
    };

    let producer_cancel = cancel_handle.clone();
    let producer_cancelled_once = Arc::clone(&cancelled_once);
    let producer_rt = rt_handle.clone();

    let producer = async move {
        let mut encoder = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .with_max_flight_data_size(target_size)
            .build(ArrowSourceStream { source });

        loop {
            let Ok(permit) = tx.reserve().await else {
                trigger_cancel_once(
                    producer_cancel,
                    &producer_cancelled_once,
                    producer_rt.as_ref(),
                );
                break;
            };

            let next_item = tokio::select! {
                biased;
                () = tx.closed() => {
                    trigger_cancel_once(
                        producer_cancel,
                        &producer_cancelled_once,
                        producer_rt.as_ref(),
                    );
                    break;
                }
                item = encoder.next() => item,
            };

            match next_item {
                Some(Ok(flight_data)) => {
                    if flight_data.encoded_len() > max_message_bytes {
                        trigger_cancel_once(
                            producer_cancel,
                            &producer_cancelled_once,
                            producer_rt.as_ref(),
                        );
                        permit.send(Err(Status::resource_exhausted(format!(
                            "encoded FlightData message ({} bytes) exceeds max_encoding_message_size ({max_message_bytes} bytes)",
                            flight_data.encoded_len()
                        ))));
                        break;
                    }
                    permit.send(Ok(flight_data));
                }
                Some(Err(err)) => {
                    let status: Status = FlightError::ArrowFlight(err).into();
                    permit.send(Err(status));
                    break;
                }
                None => break,
            }
        }
    };

    if let Some(ref handle) = rt_handle {
        handle.spawn(producer);
    } else {
        vertebra_core::runtime::runtime_handle().spawn(producer);
    }

    Box::pin(CancelOnDropFlightStream {
        rx,
        cancel: cancel_handle,
        cancelled_once,
        rt_handle,
        completed: false,
    })
}

struct PreDecodeLimits {
    max_decoding_message_size: usize,
    consecutive_none: usize,
    dict_count: usize,
    dict_bytes: usize,
}

impl PreDecodeLimits {
    fn new(max_decoding_message_size: usize) -> Self {
        Self {
            max_decoding_message_size,
            consecutive_none: 0,
            dict_count: 0,
            dict_bytes: 0,
        }
    }

    fn validate_frame(&mut self, fd: &FlightData) -> Result<(), FlightError> {
        let limit = self.max_decoding_message_size;
        if fd.encoded_len() > limit {
            return Err(FlightError::ResourceExhausted(format!(
                "inbound FlightData ({} bytes) exceeds max_decoding_message_size ({limit} bytes)",
                fd.encoded_len()
            )));
        }
        if fd.data_body.len() > limit {
            return Err(FlightError::ResourceExhausted(format!(
                "inbound FlightData body ({} bytes) exceeds max_decoding_message_size ({limit} bytes)",
                fd.data_body.len()
            )));
        }
        if fd.data_header.is_empty() {
            if !fd.data_body.is_empty() {
                return Err(FlightError::InvalidArgument(
                    "FlightData frame has non-empty data_body with empty data_header".to_owned(),
                ));
            }
            self.consecutive_none += 1;
            if self.consecutive_none > MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES {
                return Err(FlightError::InvalidArgument(format!(
                    "exceeded {MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES} consecutive empty FlightData frames"
                )));
            }
            return Ok(());
        }

        let message = arrow_ipc::root_as_message(&fd.data_header).map_err(|err| {
            FlightError::InvalidArgument(format!("invalid Arrow IPC header: {err:?}"))
        })?;
        let body_len = usize::try_from(message.bodyLength()).map_err(|_| {
            FlightError::InvalidArgument(format!(
                "negative Arrow IPC bodyLength {}",
                message.bodyLength()
            ))
        })?;
        if body_len > fd.data_body.len() {
            return Err(FlightError::InvalidArgument(format!(
                "Arrow IPC bodyLength ({body_len}) exceeds FlightData body ({} bytes)",
                fd.data_body.len()
            )));
        }
        if body_len > limit {
            return Err(FlightError::ResourceExhausted(format!(
                "Arrow IPC bodyLength ({body_len}) exceeds max_decoding_message_size ({limit} bytes)"
            )));
        }
        let body_slice = &fd.data_body[..body_len];

        match message.header_type() {
            arrow_ipc::MessageHeader::NONE => {
                self.consecutive_none += 1;
                if self.consecutive_none > MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES {
                    return Err(FlightError::InvalidArgument(format!(
                        "exceeded {MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES} consecutive NONE FlightData frames"
                    )));
                }
            }
            arrow_ipc::MessageHeader::Schema => {
                self.consecutive_none = 0;
            }
            arrow_ipc::MessageHeader::RecordBatch => {
                self.consecutive_none = 0;
                let rb = message.header_as_record_batch().ok_or_else(|| {
                    FlightError::InvalidArgument("missing Arrow IPC RecordBatch header".to_owned())
                })?;
                validate_ipc_record_batch(&rb, body_len).map_err(FlightError::InvalidArgument)?;
                validate_ipc_compressed_body_bounds(&rb, body_slice, Some(limit)).map_err(
                    |msg| {
                        if msg.contains("exceeds limit") {
                            FlightError::ResourceExhausted(msg)
                        } else {
                            FlightError::InvalidArgument(msg)
                        }
                    },
                )?;
            }
            arrow_ipc::MessageHeader::DictionaryBatch => {
                self.consecutive_none = 0;
                self.dict_count += 1;
                if self.dict_count > MAX_FLIGHT_DICTIONARIES {
                    return Err(FlightError::ResourceExhausted(format!(
                        "dictionary batch count exceeds limit ({MAX_FLIGHT_DICTIONARIES})"
                    )));
                }
                self.dict_bytes = self.dict_bytes.saturating_add(body_len);
                if self.dict_bytes > limit {
                    return Err(FlightError::ResourceExhausted(format!(
                        "cumulative dictionary payload ({} bytes) exceeds max_decoding_message_size ({limit} bytes)",
                        self.dict_bytes
                    )));
                }
                let dict = message.header_as_dictionary_batch().ok_or_else(|| {
                    FlightError::InvalidArgument(
                        "missing Arrow IPC DictionaryBatch header".to_owned(),
                    )
                })?;
                if let Some(rb) = dict.data() {
                    validate_ipc_record_batch(&rb, body_len)
                        .map_err(FlightError::InvalidArgument)?;
                    validate_ipc_compressed_body_bounds(&rb, body_slice, Some(limit)).map_err(
                        |msg| {
                            if msg.contains("exceeds limit") {
                                FlightError::ResourceExhausted(msg)
                            } else {
                                FlightError::InvalidArgument(msg)
                            }
                        },
                    )?;
                }
            }
            other => {
                return Err(FlightError::InvalidArgument(format!(
                    "unsupported Arrow IPC message header {other:?}"
                )));
            }
        }
        Ok(())
    }
}

fn map_decoder_err(err: ArrowFlightError) -> FlightError {
    match err {
        ArrowFlightError::Tonic(status) => FlightError::from(*status),
        ArrowFlightError::ProtocolError(msg) | ArrowFlightError::DecodeError(msg) => {
            FlightError::InvalidArgument(msg)
        }
        other => FlightError::ArrowFlight(other),
    }
}

/// Decode an inbound `FlightData` stream into its initial `(Option<FlightDescriptor>, SchemaRef)`
/// and a bounded `mpsc::Receiver<Result<RecordBatch, FlightError>>` with backpressure,
/// pre-decompression bomb protection, dictionary caps, and frame bounds.
pub async fn decode_flight_data_stream<S>(
    input: S,
    buffer_batches: usize,
    max_decoding_message_size: usize,
) -> Result<
    (
        Option<FlightDescriptor>,
        SchemaRef,
        mpsc::Receiver<Result<RecordBatch, FlightError>>,
    ),
    FlightError,
>
where
    S: Stream<Item = Result<FlightData, Status>> + Send + 'static,
{
    let cap = buffer_batches.max(1);
    let mut pre_limits = PreDecodeLimits::new(max_decoding_message_size);
    let mut pending_descriptor: Option<FlightDescriptor> = None;
    let validated = input.filter_map(move |res| {
        let out = match res {
            Ok(mut fd) => match pre_limits.validate_frame(&fd) {
                Ok(()) => {
                    if fd.data_header.is_empty() {
                        if pending_descriptor.is_none() && fd.flight_descriptor.is_some() {
                            pending_descriptor = fd.flight_descriptor;
                        }
                        None
                    } else {
                        if fd.flight_descriptor.is_none()
                            && let Some(desc) = pending_descriptor.take()
                        {
                            fd.flight_descriptor = Some(desc);
                        }
                        Some(Ok(fd))
                    }
                }
                Err(err) => Some(Err(ArrowFlightError::Tonic(Box::new(Status::from(err))))),
            },
            Err(status) => Some(Err(ArrowFlightError::Tonic(Box::new(status)))),
        };
        std::future::ready(out)
    });
    let mut decoder = FlightDataDecoder::new(validated);

    let mut first_descriptor: Option<FlightDescriptor> = None;
    let mut consecutive_none = 0usize;
    let schema = loop {
        match decoder.next().await {
            Some(Ok(decoded)) => {
                if first_descriptor.is_none() && decoded.inner.flight_descriptor.is_some() {
                    first_descriptor.clone_from(&decoded.inner.flight_descriptor);
                }
                match decoded.payload {
                    DecodedPayload::Schema(schema) => break schema,
                    DecodedPayload::None => {
                        consecutive_none += 1;
                        if consecutive_none > MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES {
                            return Err(FlightError::InvalidArgument(format!(
                                "exceeded {MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES} consecutive empty FlightData frames before Schema"
                            )));
                        }
                        continue;
                    }
                    DecodedPayload::RecordBatch(_) => {
                        return Err(FlightError::InvalidArgument(
                            "received RecordBatch before Schema message in FlightData stream"
                                .to_owned(),
                        ));
                    }
                }
            }
            Some(Err(err)) => return Err(map_decoder_err(err)),
            None => {
                return Err(FlightError::InvalidArgument(
                    "FlightData stream closed before sending Schema message".to_owned(),
                ));
            }
        }
    };

    let (tx, rx) = mpsc::channel::<Result<RecordBatch, FlightError>>(cap);
    tokio::spawn(async move {
        let mut post_none = 0usize;
        loop {
            let Ok(permit) = tx.reserve().await else {
                break;
            };
            let next_item = tokio::select! {
                biased;
                () = tx.closed() => break,
                item = decoder.next() => item,
            };
            match next_item {
                Some(Ok(decoded)) => match decoded.payload {
                    DecodedPayload::RecordBatch(batch) => {
                        post_none = 0;
                        match record_batch_logical_memory_size(&batch) {
                            Ok(mem) if mem > max_decoding_message_size => {
                                permit.send(Err(FlightError::ResourceExhausted(format!(
                                    "decoded RecordBatch logical memory ({mem} bytes) exceeds max_decoding_message_size ({max_decoding_message_size} bytes)"
                                ))));
                                break;
                            }
                            Ok(_) => permit.send(Ok(batch)),
                            Err(msg) => {
                                permit.send(Err(FlightError::InvalidArgument(msg)));
                                break;
                            }
                        }
                    }
                    DecodedPayload::None => {
                        post_none += 1;
                        if post_none > MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES {
                            permit.send(Err(FlightError::InvalidArgument(format!(
                                "exceeded {MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES} consecutive empty FlightData frames"
                            ))));
                            break;
                        }
                        drop(permit);
                    }
                    DecodedPayload::Schema(_) => {
                        permit.send(Err(FlightError::InvalidArgument(
                            "unexpected duplicate Schema message in FlightData stream".to_owned(),
                        )));
                        break;
                    }
                },
                Some(Err(err)) => {
                    permit.send(Err(map_decoder_err(err)));
                    break;
                }
                None => break,
            }
        }
    });

    Ok((first_descriptor, schema, rx))
}

/// Decode a `tonic::Streaming<FlightData>` `DoPut` stream into `(SchemaRef, batch_rx)`.
pub async fn flight_data_to_batch_channel(
    input: Streaming<FlightData>,
    buffer_batches: usize,
    max_decoding_message_size: usize,
) -> Result<(SchemaRef, mpsc::Receiver<Result<RecordBatch, FlightError>>), FlightError> {
    let (_descriptor, schema, rx) =
        decode_flight_data_stream(input, buffer_batches, max_decoding_message_size).await?;
    Ok((schema, rx))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use arrow_array::Int64Array;
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_schema::{DataType, Field, Schema};
    use vertebra_db::{BoxFuture, TransportError, VecArrowStreamSource};

    use super::*;

    struct CountingCancelHandle {
        calls: Arc<AtomicUsize>,
    }

    impl CancelHandle for CountingCancelHandle {
        fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    struct CountingStreamSource {
        schema: SchemaRef,
        total_batches: usize,
        produced: Arc<AtomicUsize>,
        cancel: Arc<dyn CancelHandle>,
    }

    impl ArrowStreamSource for CountingStreamSource {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }

        fn poll_next_batch(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
            let idx = self.produced.fetch_add(1, Ordering::SeqCst);
            if idx >= self.total_batches {
                self.produced.fetch_sub(1, Ordering::SeqCst);
                return Poll::Ready(None);
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&self.schema),
                vec![Arc::new(Int64Array::from(vec![idx as i64]))],
            )
            .expect("batch");
            Poll::Ready(Some(Ok(batch)))
        }

        fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
            Some(Arc::clone(&self.cancel))
        }
    }

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
    }

    #[tokio::test]
    async fn arrow_stream_to_flight_data_round_trips_multi_batch() {
        let schema = test_schema();
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![3, 4, 5]))],
        )
        .unwrap();
        let src = Box::new(VecArrowStreamSource::new(
            Arc::clone(&schema),
            vec![b1.clone(), b2.clone()],
        ));

        let flight_stream = arrow_stream_to_flight_data(src, 4, 16 * 1024 * 1024);
        let mapped = flight_stream.map(|r| r.map_err(|s| ArrowFlightError::Tonic(Box::new(s))));
        let mut decoded = FlightRecordBatchStream::new_from_flight_data(mapped);

        let mut batches = Vec::new();
        while let Some(item) = decoded.next().await {
            batches.push(item.expect("valid batch"));
        }
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0], b1);
        assert_eq!(batches[1], b2);
    }

    #[tokio::test]
    async fn arrow_stream_backpressure_bounds_upstream_production_and_cancels_on_drop() {
        let schema = test_schema();
        let produced = Arc::new(AtomicUsize::new(0));
        let cancel_calls = Arc::new(AtomicUsize::new(0));
        let cancel: Arc<dyn CancelHandle> = Arc::new(CountingCancelHandle {
            calls: Arc::clone(&cancel_calls),
        });
        let src = Box::new(CountingStreamSource {
            schema,
            total_batches: 50,
            produced: Arc::clone(&produced),
            cancel,
        });

        let buffer_batches = 2;
        let mut stream = arrow_stream_to_flight_data(src, buffer_batches, 16 * 1024 * 1024);

        tokio::time::sleep(Duration::from_millis(25)).await;
        // Channel capacity = 2 holds Schema + Batch 0; producer must pause before pulling all 50.
        let before_drain = produced.load(Ordering::SeqCst);
        assert!(
            before_drain <= buffer_batches,
            "producer must respect buffer_batches={buffer_batches} backpressure, produced={before_drain}"
        );

        // Drain schema + first batch; producer advances modestly.
        let _schema_msg = stream.next().await.expect("schema").expect("ok");
        let _batch0 = stream.next().await.expect("batch0").expect("ok");
        tokio::time::sleep(Duration::from_millis(25)).await;
        let after_two = produced.load(Ordering::SeqCst);
        assert!(after_two > before_drain);
        assert!(after_two <= buffer_batches + 3);
        assert_eq!(cancel_calls.load(Ordering::SeqCst), 0);

        // Dropping the stream early must invoke CancelHandle::cancel() exactly once.
        drop(stream);
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(cancel_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn arrow_stream_normal_completion_does_not_invoke_cancel() {
        let schema = test_schema();
        let cancel_calls = Arc::new(AtomicUsize::new(0));
        let cancel: Arc<dyn CancelHandle> = Arc::new(CountingCancelHandle {
            calls: Arc::clone(&cancel_calls),
        });
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7]))],
        )
        .unwrap();
        let src = Box::new(VecArrowStreamSource::new(schema, vec![b1]).with_cancel(cancel));

        let mut stream = arrow_stream_to_flight_data(src, 2, 16 * 1024 * 1024);
        while let Some(item) = stream.next().await {
            item.expect("ok");
        }
        drop(stream);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(cancel_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn decode_flight_data_stream_preserves_leading_descriptor_only_frame() {
        let schema = test_schema();
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![11, 22]))],
        )
        .unwrap();
        let src = Box::new(VecArrowStreamSource::new(
            Arc::clone(&schema),
            vec![b1.clone()],
        ));
        let mut frames: Vec<Result<FlightData, Status>> = vec![Ok(FlightData {
            flight_descriptor: Some(FlightDescriptor::new_cmd(b"double".to_vec())),
            ..FlightData::default()
        })];
        let mut encoded = arrow_stream_to_flight_data(src, 4, 16 * 1024 * 1024);
        while let Some(item) = encoded.next().await {
            frames.push(item);
        }
        let (desc, decoded_schema, mut rx) =
            decode_flight_data_stream(futures_util::stream::iter(frames), 4, 16 * 1024 * 1024)
                .await
                .expect("descriptor-only leading frame must decode cleanly");
        assert_eq!(desc, Some(FlightDescriptor::new_cmd(b"double".to_vec())));
        assert_eq!(decoded_schema, schema);
        let got = rx.recv().await.expect("batch").expect("ok");
        assert_eq!(got, b1);
    }
}
