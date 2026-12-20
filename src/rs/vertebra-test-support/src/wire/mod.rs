//! Pure byte-level protocol wire frame builders and readers with zero driver crate dependencies.

pub mod drda;
pub mod pg;
pub mod tds;
pub mod tns;

/// SCRAM-SHA-256 server handshake helpers re-exported from [`pg`].
pub mod scram {
    pub use super::pg::{ParsedSaslInitial, parse_sasl_initial, scram_verify_and_sign};
}
