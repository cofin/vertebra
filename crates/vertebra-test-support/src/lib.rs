//! Shared dev-only test harnesses, protocol wire builders, and broker-pinning
//! conformance macros for Vertebra Rust test suites.

#[cfg(feature = "broker")]
pub mod broker;
#[cfg(feature = "broker")]
mod dbrpc_codec;
#[cfg(feature = "loopback")]
pub mod loopback;
#[cfg(feature = "pure-rust-verify")]
pub mod pure_rust_verify;
#[cfg(feature = "tls")]
pub mod tls;
#[cfg(feature = "loopback")]
pub mod wire;

#[cfg(test)]
mod tests;
