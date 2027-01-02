//! Pure-Rust PostgreSQL wire codec error categories (`PgCodecError`).

/// Canonical error categories emitted by pure-Rust PostgreSQL wire codecs and Arrow row encoders.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PgCodecError {
    /// Invalid data value, range overflow, or unsupported schema mapping.
    #[error("PostgreSQL data error: {0}")]
    Data(String),
    /// Invalid PostgreSQL wire protocol code, format code, or framing invariant.
    #[error("PostgreSQL protocol error: {0}")]
    Protocol(String),
}
