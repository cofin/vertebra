//! Pooled outbound HTTP client, stream framing, SigV4 signing, and model provider streams.
//!
//! Everything in this module is free of Python types so it can be tested and benchmarked without
//! an interpreter. `vertebra-py` binds it into `vertebra._vertebra`.

mod client;
mod eventstream;
mod lines;
pub mod provider;
mod resolve;
#[cfg(test)]
pub(crate) mod testing;

pub use crate::sigv4::{SigV4Credentials, sign_headers};
pub use client::{
    AddressPolicy, BodyChunks, BufferedResponse, OutboundClient, OutboundClientConfig,
    OutboundError, OutboundRequest, StreamingResponse, TimeoutPhase,
};
pub use lines::{FrameError, SseDecoder};
