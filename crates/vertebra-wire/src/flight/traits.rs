//! Pluggable [`FlightBackend`] trait covering all 9 core Apache Arrow Flight RPCs.

use arrow_flight::{
    Action, ActionType, Criteria, FlightData, FlightDescriptor, FlightInfo, HandshakeRequest,
    HandshakeResponse, PutResult, Result as FlightActionResult, SchemaResult, Ticket,
};
use arrow_schema::SchemaRef;
use tokio::sync::mpsc;
use tonic::metadata::MetadataMap;
use vertebra_db::{ArrowStreamSource, BoxFuture};
use vertebra_http::tls::ClientIdentity;

use super::auth::FlightPrincipal;
use super::error::FlightError;

/// Output of [`FlightBackend::handshake`], allowing backends to emit response metadata headers
/// (such as `authorization: Bearer <token>`) alongside handshake response frames.
#[derive(Debug, Default)]
pub struct HandshakeOutput {
    /// Handshake response messages streamed back to the client.
    pub responses: Vec<HandshakeResponse>,
    /// Optional response metadata headers (for example `authorization`).
    pub metadata: MetadataMap,
}

/// Pluggable backend implementing all 9 core Apache Arrow Flight RPCs.
pub trait FlightBackend: Send + Sync {
    /// `Handshake`: optional authentication / token exchange RPC (runs before Bearer auth).
    fn handshake<'a>(
        &'a self,
        _metadata: &'a MetadataMap,
        _peer_identity: Option<&'a ClientIdentity>,
        _requests: mpsc::Receiver<Result<HandshakeRequest, FlightError>>,
    ) -> BoxFuture<'a, Result<HandshakeOutput, FlightError>> {
        Box::pin(async {
            Err(FlightError::Unimplemented(
                "Handshake is not implemented by this backend".to_owned(),
            ))
        })
    }

    /// `ListFlights`: enumerate available datasets matching optional `criteria`.
    fn list_flights<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _criteria: Criteria,
    ) -> BoxFuture<'a, Result<Vec<FlightInfo>, FlightError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// `GetFlightInfo`: resolve schema, endpoints, and tickets for `descriptor`.
    fn get_flight_info<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        descriptor: FlightDescriptor,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>>;

    /// `GetSchema`: return the serialized Arrow IPC schema for `descriptor`.
    fn get_schema<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        descriptor: FlightDescriptor,
    ) -> BoxFuture<'a, Result<SchemaResult, FlightError>>;

    /// `DoGet`: open a streaming [`ArrowStreamSource`] for `ticket`.
    fn do_get<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        ticket: Ticket,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>>;

    /// `DoPut`: ingest a bounded stream of decoded Arrow [`arrow_array::RecordBatch`] values.
    fn do_put<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _descriptor: Option<FlightDescriptor>,
        _schema: SchemaRef,
        _batches: mpsc::Receiver<Result<arrow_array::RecordBatch, FlightError>>,
    ) -> BoxFuture<'a, Result<Vec<PutResult>, FlightError>> {
        Box::pin(async {
            Err(FlightError::Unimplemented(
                "DoPut is not implemented by this backend".to_owned(),
            ))
        })
    }

    /// `DoExchange`: full-duplex bounded [`FlightData`] bidirectional stream.
    fn do_exchange<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _inbound: mpsc::Receiver<Result<FlightData, FlightError>>,
    ) -> BoxFuture<'a, Result<mpsc::Receiver<Result<FlightData, FlightError>>, FlightError>> {
        Box::pin(async {
            Err(FlightError::Unimplemented(
                "DoExchange is not implemented by this backend".to_owned(),
            ))
        })
    }

    /// `ListActions`: enumerate custom server action types.
    fn list_actions<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Vec<ActionType>, FlightError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// `DoAction`: execute a custom server action and stream zero or more result payloads.
    fn do_action<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _action: Action,
    ) -> BoxFuture<'a, Result<Vec<FlightActionResult>, FlightError>> {
        Box::pin(async {
            Err(FlightError::Unimplemented(
                "DoAction is not implemented by this backend".to_owned(),
            ))
        })
    }
}
