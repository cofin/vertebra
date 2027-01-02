//! Apache Arrow Flight and Flight SQL server implementation over `vertebra-http` streaming HTTP/2.

pub mod auth;
pub mod error;
pub mod server;
pub mod service;
pub mod sql;
pub mod stream;
pub mod traits;

pub use auth::{AllowAnonymousFlightAuth, FlightAuthProvider, FlightPrincipal, JwksFlightAuth};
pub use error::FlightError;
pub use server::{
    DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_DECODING_MESSAGE_SIZE, DEFAULT_MAX_ENCODING_MESSAGE_SIZE,
    DEFAULT_STREAM_BUFFER_BATCHES, FLIGHT_SERVICE_PATH_PREFIX, FlightServer, FlightServerConfig,
};
pub use service::VertebraFlightService;
pub use sql::{
    DEFAULT_MAX_PREPARED_PER_PRINCIPAL, DEFAULT_MAX_PREPARED_STATEMENTS,
    DEFAULT_MAX_TOTAL_BOUND_BYTES, DEFAULT_PREPARED_STATEMENT_TTL_SECS, FlightSqlService,
    GetTablesFilter, MAX_SQL_INFO_CODES, MAX_TABLE_TYPES_FILTER, PreparedSlotReservation,
    PreparedStatementEntry, PreparedStatementInfo, PreparedStatementRegistry,
    VertebraFlightSqlAdapter, build_flight_info_for_schema,
};
pub use stream::{
    MAX_CONSECUTIVE_NONE_FLIGHT_FRAMES, MAX_FLIGHT_DICTIONARIES, arrow_stream_to_flight_data,
    decode_flight_data_stream, flight_data_to_batch_channel,
};
pub use traits::{FlightBackend, HandshakeOutput};
