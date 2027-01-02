//! `vertebra-wire` — Modular PostgreSQL Wire Protocol v3.0 (`pgwire`), Delta Sharing REST
//! (`delta-sharing`), and Apache Arrow Flight / Flight SQL (`flight`) protocol servers with
//! optional `PyO3` bindings.

#[cfg(feature = "delta-sharing")]
pub mod delta_sharing;
#[cfg(feature = "flight")]
pub mod flight;
#[cfg(feature = "pgwire")]
pub mod pgwire;
#[cfg(feature = "pyo3")]
mod py;
