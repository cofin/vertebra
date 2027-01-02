//! `vertebra-wire` — Modular PostgreSQL Wire Protocol v3.0 (`pgwire`) and Delta Sharing REST
//! (`delta-sharing`) protocol servers with optional `PyO3` bindings.

#[cfg(feature = "delta-sharing")]
pub mod delta_sharing;
#[cfg(feature = "pgwire")]
pub mod pgwire;
#[cfg(feature = "pyo3")]
mod py;
