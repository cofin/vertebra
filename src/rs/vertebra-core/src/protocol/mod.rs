//! Protocol definitions for IPC control plane.

pub mod codec;

/// Request flags for IPC messages.
pub mod flags {
    /// No special flags.
    pub const NONE: u32 = 0;
    /// Request requires immediate processing (skip queue).
    pub const PRIORITY: u32 = 1 << 0;
    /// Payload is compressed.
    pub const COMPRESSED: u32 = 1 << 1;
    /// Request expects no response.
    pub const FIRE_AND_FORGET: u32 = 1 << 2;
    /// Request is part of a batch.
    pub const BATCH: u32 = 1 << 3;
    /// Response indicates success.
    pub const OK: u32 = 1 << 4;
    /// Response contains an error.
    pub const ERROR: u32 = 1 << 5;
    // Bits 1 << 6 and 1 << 7 belong to `CompressionCodec` when `COMPRESSED` is set (previously
    // duplicated by retired `STREAMING` and `FINAL`); bits 1 << 8 and 1 << 9 were retired with
    // `HEADERS_SENT` and `TRAILERS`. Keep higher flag bit positions stable.
    /// Batch or response payload lives in an out-of-line named SHM overflow region.
    pub const SHM_OVERFLOW: u32 = 1 << 10;
    /// Request arrived over TLS (HTTPS, WSS, or HTTP/3); carried per request in `TransportNode::request_flags`.
    pub const TLS: u32 = 1 << 11;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_flags() {
        let f = flags::PRIORITY | flags::BATCH;
        assert!(f & flags::PRIORITY != 0);
        assert!(f & flags::BATCH != 0);
        assert!(f & flags::COMPRESSED == 0);
    }
}
