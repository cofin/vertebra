//! `tonic` [`FlightService`] implementation adapting [`FlightBackend`] + [`FlightAuthProvider`].

use std::pin::Pin;
use std::sync::Arc;

use arrow_flight::flight_service_server::FlightService;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, Result as FlightActionResult,
    SchemaResult, Ticket,
};
use futures_util::{Stream, StreamExt};
use prost::Message;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status, Streaming};

use super::auth::{FlightAuthProvider, FlightPrincipal, extract_peer_identity};
use super::error::FlightError;
use super::server::{
    DEFAULT_MAX_DECODING_MESSAGE_SIZE, DEFAULT_MAX_ENCODING_MESSAGE_SIZE,
    DEFAULT_STREAM_BUFFER_BATCHES,
};
use super::stream::{arrow_stream_to_flight_data, decode_flight_data_stream};
use super::traits::FlightBackend;

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// `arrow-flight` [`FlightService`] backed by a pluggable [`FlightBackend`] and
/// [`FlightAuthProvider`].
pub struct VertebraFlightService<B: FlightBackend> {
    backend: Arc<B>,
    auth: Arc<dyn FlightAuthProvider>,
    stream_buffer_batches: usize,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
}

impl<B: FlightBackend> VertebraFlightService<B> {
    /// Create a new [`VertebraFlightService`] with default stream buffer and message limits.
    #[must_use]
    pub fn new(backend: Arc<B>, auth: Arc<dyn FlightAuthProvider>) -> Self {
        Self {
            backend,
            auth,
            stream_buffer_batches: DEFAULT_STREAM_BUFFER_BATCHES,
            max_decoding_message_size: DEFAULT_MAX_DECODING_MESSAGE_SIZE,
            max_encoding_message_size: DEFAULT_MAX_ENCODING_MESSAGE_SIZE,
        }
    }

    /// Configure bounded channel depth and decoding/encoding message size ceilings.
    #[must_use]
    pub fn with_limits(
        mut self,
        stream_buffer_batches: usize,
        max_decoding_message_size: usize,
        max_encoding_message_size: usize,
    ) -> Self {
        self.stream_buffer_batches = stream_buffer_batches.max(1);
        self.max_decoding_message_size = max_decoding_message_size;
        self.max_encoding_message_size = max_encoding_message_size;
        self
    }

    async fn authenticate<T>(&self, request: &Request<T>) -> Result<FlightPrincipal, Status> {
        let peer_identity = extract_peer_identity(request);
        self.auth
            .authenticate(request.metadata(), peer_identity)
            .await
    }
}

#[tonic::async_trait]
impl<B: FlightBackend + 'static> FlightService for VertebraFlightService<B> {
    type HandshakeStream = BoxStream<HandshakeResponse>;
    type ListFlightsStream = BoxStream<FlightInfo>;
    type DoGetStream = BoxStream<FlightData>;
    type DoPutStream = BoxStream<PutResult>;
    type DoActionStream = BoxStream<FlightActionResult>;
    type ListActionsStream = BoxStream<ActionType>;
    type DoExchangeStream = BoxStream<FlightData>;

    async fn handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        let peer_identity = extract_peer_identity(&request).cloned();
        let metadata = request.metadata().clone();
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel::<Result<HandshakeRequest, FlightError>>(
            self.stream_buffer_batches.max(1),
        );
        tokio::spawn(async move {
            loop {
                let Ok(permit) = tx.reserve().await else {
                    break;
                };
                let next_item = tokio::select! {
                    biased;
                    () = tx.closed() => break,
                    item = inbound.next() => item,
                };
                match next_item {
                    Some(Ok(msg)) => permit.send(Ok(msg)),
                    Some(Err(status)) => {
                        permit.send(Err(FlightError::from(status)));
                        break;
                    }
                    None => break,
                }
            }
        });

        let output = self
            .backend
            .handshake(&metadata, peer_identity.as_ref(), rx)
            .await
            .map_err(Status::from)?;
        let stream: Self::HandshakeStream = Box::pin(futures_util::stream::iter(
            output.responses.into_iter().map(Ok),
        ));
        let mut response = Response::new(stream);
        *response.metadata_mut() = output.metadata;
        Ok(response)
    }

    async fn list_flights(
        &self,
        request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        let principal = self.authenticate(&request).await?;
        let flights = self
            .backend
            .list_flights(&principal, request.into_inner())
            .await
            .map_err(Status::from)?;
        let stream: Self::ListFlightsStream =
            Box::pin(futures_util::stream::iter(flights.into_iter().map(Ok)));
        Ok(Response::new(stream))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let principal = self.authenticate(&request).await?;
        let info = self
            .backend
            .get_flight_info(&principal, request.into_inner())
            .await
            .map_err(Status::from)?;
        Ok(Response::new(info))
    }

    async fn poll_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        let _principal = self.authenticate(&request).await?;
        Err(Status::unimplemented("PollFlightInfo is not implemented"))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let principal = self.authenticate(&request).await?;
        let schema = self
            .backend
            .get_schema(&principal, request.into_inner())
            .await
            .map_err(Status::from)?;
        Ok(Response::new(schema))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let principal = self.authenticate(&request).await?;
        let source = self
            .backend
            .do_get(&principal, request.into_inner())
            .await
            .map_err(Status::from)?;
        let stream = arrow_stream_to_flight_data(
            source,
            self.stream_buffer_batches,
            self.max_encoding_message_size,
        );
        Ok(Response::new(stream))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let principal = self.authenticate(&request).await?;
        let (descriptor, schema, batch_rx) = decode_flight_data_stream(
            request.into_inner(),
            self.stream_buffer_batches,
            self.max_decoding_message_size,
        )
        .await
        .map_err(Status::from)?;
        let results = self
            .backend
            .do_put(&principal, descriptor, schema, batch_rx)
            .await
            .map_err(Status::from)?;
        let stream: Self::DoPutStream =
            Box::pin(futures_util::stream::iter(results.into_iter().map(Ok)));
        Ok(Response::new(stream))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let principal = self.authenticate(&request).await?;
        let results = self
            .backend
            .do_action(&principal, request.into_inner())
            .await
            .map_err(Status::from)?;
        let stream: Self::DoActionStream =
            Box::pin(futures_util::stream::iter(results.into_iter().map(Ok)));
        Ok(Response::new(stream))
    }

    async fn list_actions(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        let principal = self.authenticate(&request).await?;
        let actions = self
            .backend
            .list_actions(&principal)
            .await
            .map_err(Status::from)?;
        let stream: Self::ListActionsStream =
            Box::pin(futures_util::stream::iter(actions.into_iter().map(Ok)));
        Ok(Response::new(stream))
    }

    async fn do_exchange(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        let principal = self.authenticate(&request).await?;
        let max_decode = self.max_decoding_message_size;
        let max_encode = self.max_encoding_message_size;
        let cap = self.stream_buffer_batches.max(1);
        let mut inbound = request.into_inner();
        let (in_tx, in_rx) = mpsc::channel::<Result<FlightData, FlightError>>(cap);

        tokio::spawn(async move {
            loop {
                let Ok(permit) = in_tx.reserve().await else {
                    break;
                };
                let next_item = tokio::select! {
                    biased;
                    () = in_tx.closed() => break,
                    item = inbound.next() => item,
                };
                match next_item {
                    Some(Ok(msg)) => {
                        if msg.encoded_len() > max_decode {
                            permit.send(Err(FlightError::ResourceExhausted(format!(
                                "DoExchange inbound FlightData ({} bytes) exceeds max_decoding_message_size ({max_decode} bytes)",
                                msg.encoded_len()
                            ))));
                            break;
                        }
                        permit.send(Ok(msg));
                    }
                    Some(Err(status)) => {
                        permit.send(Err(FlightError::from(status)));
                        break;
                    }
                    None => break,
                }
            }
        });

        let mut out_rx = self
            .backend
            .do_exchange(&principal, in_rx)
            .await
            .map_err(Status::from)?;

        let out_stream = futures_util::stream::poll_fn(move |cx| match out_rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(Ok(msg))) => {
                if msg.encoded_len() > max_encode {
                    std::task::Poll::Ready(Some(Err(Status::resource_exhausted(format!(
                        "DoExchange outbound FlightData ({} bytes) exceeds max_encoding_message_size ({max_encode} bytes)",
                        msg.encoded_len()
                    )))))
                } else {
                    std::task::Poll::Ready(Some(Ok(msg)))
                }
            }
            std::task::Poll::Ready(Some(Err(err))) => {
                std::task::Poll::Ready(Some(Err(Status::from(err))))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        });

        Ok(Response::new(Box::pin(out_stream)))
    }
}
