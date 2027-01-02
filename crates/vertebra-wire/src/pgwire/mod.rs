//! PostgreSQL Wire Protocol v3.0 server (`SSLRequest`, `CancelRequest`, `StartupMessage`,
//! `SCRAM-SHA-256` / cleartext / trust auth, simple & extended query portal streaming over
//! `ArrowStreamSource`).

pub mod auth;
pub mod error;
pub mod protocol;
pub mod server;
pub mod session;
pub mod traits;

pub use auth::{
    AuthMethod, AuthProvider, DEFAULT_SCRAM_ITERATIONS, MAX_SCRAM_ITERATIONS, MIN_SCRAM_ITERATIONS,
    ScramSha256Server, StaticAuthProvider, StoredScramCredentials, TrustAuthProvider,
    mock_scram_credentials,
};
pub use error::PgWireError;
pub use protocol::{
    CANCEL_REQUEST_CODE, DEFAULT_MAX_MESSAGE_BYTES, DEFAULT_MAX_STARTUP_BYTES, DescribeKind,
    FrontendMessage, GSSENC_REQUEST_CODE, MAX_AUTH_MESSAGE_BYTES, PROTOCOL_VERSION_3_0,
    SSL_REQUEST_CODE, StartupPacket,
};
pub use server::{DEFAULT_STARTUP_TIMEOUT_SECS, PgWireConfig, PgWireServer, PgWireService};
pub use session::{DEFAULT_MAX_PORTALS, DEFAULT_MAX_PREPARED_STATEMENTS};
pub use traits::{
    CatalogProvider, DefaultCatalogProvider, PgQueryOutcome, PreparedPlan, QueryExecutor,
    SessionInfo,
};
