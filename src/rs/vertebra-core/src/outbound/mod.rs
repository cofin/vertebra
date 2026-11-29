//! Pooled outbound HTTP client, stream framing, SigV4 signing, and model provider streams.
//!
//! Everything in this module is free of Python types so it can be tested and benchmarked without
//! an interpreter. `vertebra-py` binds it into `vertebra._vertebra`.

mod client;
pub mod eventstream;
pub mod lines;
pub mod provider;
mod resolve;
pub mod sigv4;
#[cfg(test)]
pub(crate) mod testing;

pub use client::{
    AddressPolicy, BodyChunks, BufferedResponse, OutboundClient, OutboundClientConfig,
    OutboundError, OutboundRequest, StreamingResponse, TimeoutPhase,
};
pub use eventstream::{EventStreamDecoder, EventStreamMessage};
pub use lines::{FrameError, LineSplitter, SseDecoder};
pub use resolve::{is_non_link_local, is_public};
pub use sigv4::{SigV4Credentials, sign_headers};
