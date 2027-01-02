//! Error types for the `vertebra-wire` Arrow Flight and Flight SQL servers.

use arrow_flight::error::FlightError as ArrowFlightError;
use arrow_schema::ArrowError;
use thiserror::Error;
use tonic::Status;
use vertebra_db::TransportError;

/// Domain error returned by [`super::FlightBackend`] and [`super::sql::FlightSqlService`]
/// implementations before mapping onto gRPC [`tonic::Status`].
#[derive(Debug, Error)]
pub enum FlightError {
    /// Invalid server configuration (for example, neither TLS nor `enable_h2c` enabled).
    #[error("invalid Flight configuration: {0}")]
    InvalidConfig(String),
    /// Invalid request arguments or malformed protocol payloads.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// Missing or invalid client authentication credentials.
    #[error("unauthenticated: {0}")]
    Unauthenticated(String),
    /// Authenticated principal lacks permission for the requested resource or handle.
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    /// Requested flight, ticket, action, or prepared statement handle was not found.
    #[error("not found: {0}")]
    NotFound(String),
    /// Message size, prepared statement cap, or concurrency limit exceeded.
    #[error("resource exhausted: {0}")]
    ResourceExhausted(String),
    /// RPC or command is not implemented by the backend.
    #[error("unimplemented: {0}")]
    Unimplemented(String),
    /// Query or stream execution was cancelled.
    #[error("cancelled: {0}")]
    Cancelled(String),
    /// Underlying Arrow schema, IPC, or batch error.
    #[error("Arrow error: {0}")]
    Arrow(#[from] ArrowError),
    /// Underlying `arrow-flight` codec or protocol error.
    #[error("Arrow Flight error: {0}")]
    ArrowFlight(#[from] ArrowFlightError),
    /// Underlying database/stream transport error.
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
    /// Protobuf decode error.
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
    /// Operating system I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Internal server error.
    #[error("internal error: {0}")]
    Internal(String),
}

impl From<FlightError> for Status {
    fn from(err: FlightError) -> Self {
        match err {
            FlightError::InvalidConfig(msg) | FlightError::InvalidArgument(msg) => {
                Status::invalid_argument(msg)
            }
            FlightError::Unauthenticated(msg) => Status::unauthenticated(msg),
            FlightError::PermissionDenied(msg) => Status::permission_denied(msg),
            FlightError::NotFound(msg) => Status::not_found(msg),
            FlightError::ResourceExhausted(msg) => Status::resource_exhausted(msg),
            FlightError::Unimplemented(msg) => Status::unimplemented(msg),
            FlightError::Cancelled(msg) => Status::cancelled(msg),
            FlightError::Arrow(ArrowError::InvalidArgumentError(msg)) => {
                Status::invalid_argument(msg)
            }
            FlightError::Arrow(e) => Status::internal(e.to_string()),
            FlightError::ArrowFlight(e) => match e {
                ArrowFlightError::Tonic(status) => *status,
                ArrowFlightError::ProtocolError(msg) | ArrowFlightError::DecodeError(msg) => {
                    Status::invalid_argument(msg)
                }
                ArrowFlightError::Arrow(ArrowError::InvalidArgumentError(msg)) => {
                    Status::invalid_argument(msg)
                }
                ArrowFlightError::NotYetImplemented(msg) => Status::unimplemented(msg),
                other => Status::internal(other.to_string()),
            },
            FlightError::Transport(TransportError::Cancelled) => {
                Status::cancelled("stream execution cancelled")
            }
            FlightError::Transport(e) => Status::internal(e.to_string()),
            FlightError::Decode(e) => Status::invalid_argument(format!("invalid protobuf: {e}")),
            FlightError::Io(e) => Status::internal(e.to_string()),
            FlightError::Internal(msg) => Status::internal(msg),
        }
    }
}

impl From<Status> for FlightError {
    fn from(status: Status) -> Self {
        match status.code() {
            tonic::Code::InvalidArgument => Self::InvalidArgument(status.message().to_owned()),
            tonic::Code::Unauthenticated => Self::Unauthenticated(status.message().to_owned()),
            tonic::Code::PermissionDenied => Self::PermissionDenied(status.message().to_owned()),
            tonic::Code::NotFound => Self::NotFound(status.message().to_owned()),
            tonic::Code::ResourceExhausted => Self::ResourceExhausted(status.message().to_owned()),
            tonic::Code::Unimplemented => Self::Unimplemented(status.message().to_owned()),
            tonic::Code::Cancelled => Self::Cancelled(status.message().to_owned()),
            _ => Self::Internal(status.message().to_owned()),
        }
    }
}
