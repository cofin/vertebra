//! Shared dev-only test harnesses, protocol wire builders, `proptest` generators,
//! and broker-pinning conformance macros for Vertebra Rust test suites.

#[cfg(feature = "broker")]
pub mod broker;
pub mod env;
#[cfg(feature = "loopback")]
pub mod loopback;
#[cfg(feature = "proptest")]
pub mod proptest_gen;
#[cfg(feature = "tls")]
pub mod tls;
#[cfg(feature = "loopback")]
pub mod wire;

#[cfg(test)]
mod tests;
