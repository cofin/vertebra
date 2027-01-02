//! Structured PostgreSQL Wire Protocol v3.0 error types and SQLSTATE mappings.

use thiserror::Error;
use vertebra_db::TransportError;
use vertebra_db::postgres::PgCodecError;

/// Error returned by [`crate::pgwire::PgWireServer`], authentication, framing, or query execution.
#[derive(Debug, Error)]
pub enum PgWireError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("PostgreSQL codec error: {0}")]
    Codec(#[from] PgCodecError),
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
    #[error("TLS error: {0}")]
    Tls(String),
    #[error("protocol error ({code}): {message}")]
    Protocol { code: &'static str, message: String },
    #[error("authentication error ({code}): {message}")]
    Auth { code: &'static str, message: String },
    #[error("query error ({code}): {message}")]
    Query {
        code: &'static str,
        message: String,
        detail: Option<String>,
        hint: Option<String>,
    },
    #[error("invalid PGWire configuration: {0}")]
    Config(String),
}

impl PgWireError {
    /// Construct a protocol error with an explicit 5-character SQLSTATE code.
    pub fn protocol(code: &'static str, message: impl Into<String>) -> Self {
        Self::Protocol {
            code,
            message: message.into(),
        }
    }

    /// Construct an authentication error with an explicit 5-character SQLSTATE code.
    pub fn auth(code: &'static str, message: impl Into<String>) -> Self {
        Self::Auth {
            code,
            message: message.into(),
        }
    }

    /// Construct a query execution error with an explicit 5-character SQLSTATE code.
    pub fn query(code: &'static str, message: impl Into<String>) -> Self {
        Self::Query {
            code,
            message: message.into(),
            detail: None,
            hint: None,
        }
    }

    /// Construct a `57014` (`query_canceled`) error.
    pub fn cancelled() -> Self {
        Self::query("57014", "canceling statement due to user request")
    }

    /// Construct a `42P03` (`duplicate_cursor`) error for named portal collision.
    pub fn duplicate_cursor(name: &str) -> Self {
        Self::query("42P03", format!("cursor \"{name}\" already exists"))
    }

    /// Construct a `42P05` (`duplicate_prepared_statement`) error.
    pub fn duplicate_statement(name: &str) -> Self {
        Self::query(
            "42P05",
            format!("prepared statement \"{name}\" already exists"),
        )
    }

    /// Construct a `26000` (`invalid_sql_statement_name`) error.
    pub fn undefined_statement(name: &str) -> Self {
        Self::query(
            "26000",
            format!("prepared statement \"{name}\" does not exist"),
        )
    }

    /// Construct a `34000` (`invalid_cursor_name`) error.
    pub fn undefined_portal(name: &str) -> Self {
        Self::query("34000", format!("portal \"{name}\" does not exist"))
    }

    /// Return the 5-character PostgreSQL SQLSTATE code for wire `ErrorResponse` frames.
    pub const fn sqlstate(&self) -> &'static str {
        match self {
            Self::Io(_) | Self::Tls(_) => "08006",
            Self::Codec(PgCodecError::Data(_)) => "22000",
            Self::Codec(PgCodecError::Protocol(_)) => "08P01",
            Self::Transport(err) => match err.sqlstate() {
                Some(code) => code,
                None => "XX000",
            },
            Self::Protocol { code, .. } | Self::Auth { code, .. } | Self::Query { code, .. } => {
                code
            }
            Self::Config(_) => "F0000",
        }
    }

    /// Return the PostgreSQL wire severity (`FATAL` for startup/protocol/auth errors, `ERROR` otherwise).
    pub const fn severity(&self) -> &'static str {
        match self {
            Self::Auth { .. } | Self::Protocol { .. } | Self::Tls(_) | Self::Io(_) => "FATAL",
            Self::Codec(_) | Self::Transport(_) | Self::Query { .. } | Self::Config(_) => "ERROR",
        }
    }

    /// Return a safe, client-facing message string without embedding secret key material.
    pub fn wire_message(&self) -> String {
        match self {
            Self::Io(err) => format!("connection I/O failure: {}", err.kind()),
            Self::Codec(err) => err.to_string(),
            Self::Transport(TransportError::Cancelled) => {
                "canceling statement due to user request".to_string()
            }
            Self::Transport(err) => err.to_string(),
            Self::Tls(msg) | Self::Config(msg) => msg.clone(),
            Self::Protocol { message, .. }
            | Self::Auth { message, .. }
            | Self::Query { message, .. } => message.clone(),
        }
    }

    /// Return optional error detail for `ErrorResponse` (`D` field).
    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::Query { detail, .. } => detail.as_deref(),
            _ => None,
        }
    }

    /// Return optional error hint for `ErrorResponse` (`H` field).
    pub fn hint(&self) -> Option<&str> {
        match self {
            Self::Query { hint, .. } => hint.as_deref(),
            _ => None,
        }
    }
}
