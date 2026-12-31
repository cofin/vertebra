//! Request payload size enforcement (`413 Payload Too Large`) and bounded `gzip`/`br`/`zstd`/`deflate` decompression.

use std::io::Read;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http::StatusCode;
use http_body_util::BodyExt;
use hyper::body::Body;
use serde::{Deserialize, Serialize};

/// Default wall-clock budget for reading an entire incoming HTTP request body.
pub const DEFAULT_BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Configurable byte limits for incoming HTTP request payloads.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(default)]
pub struct PayloadLimits {
    /// Maximum compressed or uncompressed wire payload size in bytes (default: 10 MiB).
    pub max_body_size: usize,
    /// Maximum decompressed payload size in bytes to prevent zip/zstd bombs (default: 32 MiB).
    pub max_decompressed_size: usize,
}

impl Default for PayloadLimits {
    fn default() -> Self {
        Self {
            max_body_size: 10 * 1024 * 1024,
            max_decompressed_size: 32 * 1024 * 1024,
        }
    }
}

/// Errors produced during request payload validation and decompression.
#[derive(Debug, thiserror::Error)]
pub enum PayloadError {
    #[error("request payload length {actual} exceeds limit {limit}")]
    TooLarge { actual: usize, limit: usize },
    #[error("decompressed request payload exceeds limit {limit}")]
    DecompressedTooLarge { limit: usize },
    #[error("unsupported content-encoding: {0}")]
    UnsupportedEncoding(String),
    #[error("corrupt compressed request payload: {0}")]
    DecompressionFailed(String),
    /// Error reading the underlying HTTP body stream.
    #[error("failed to read request body stream: {0}")]
    StreamRead(String),
    /// Timed out waiting for the client to finish sending the request body.
    #[error("timed out reading request body")]
    Timeout,
}

impl PayloadError {
    /// Map the payload error to its canonical HTTP status code.
    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::TooLarge { .. } | Self::DecompressedTooLarge { .. } => {
                StatusCode::PAYLOAD_TOO_LARGE
            }
            Self::UnsupportedEncoding(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::DecompressionFailed(_) | Self::StreamRead(_) => StatusCode::BAD_REQUEST,
            Self::Timeout => StatusCode::REQUEST_TIMEOUT,
        }
    }
}

/// Streamingly collect an HTTP request body while enforcing `limits.max_body_size` on every frame
/// and optionally decompressing `Content-Encoding` (`gzip`, `deflate`, `br`, `zstd`).
pub async fn collect_bounded_body<B>(
    body: B,
    content_length: Option<usize>,
    content_encoding: Option<&str>,
    limits: &PayloadLimits,
) -> Result<Bytes, PayloadError>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    collect_bounded_body_with_timeout(
        body,
        content_length,
        content_encoding,
        limits,
        DEFAULT_BODY_READ_TIMEOUT,
    )
    .await
}

/// Streamingly collect an HTTP request body with an explicit total read deadline.
///
/// A zero `timeout` disables the wall-clock deadline. Decompression of payloads larger than
/// 64 KiB is offloaded to Tokio's bounded blocking pool.
pub async fn collect_bounded_body_with_timeout<B>(
    mut body: B,
    content_length: Option<usize>,
    content_encoding: Option<&str>,
    limits: &PayloadLimits,
    timeout: Duration,
) -> Result<Bytes, PayloadError>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    if let Some(len) = content_length
        && len > limits.max_body_size
    {
        return Err(PayloadError::TooLarge {
            actual: len,
            limit: limits.max_body_size,
        });
    }

    let lower_hint = body.size_hint().lower() as usize;
    if lower_hint > limits.max_body_size {
        return Err(PayloadError::TooLarge {
            actual: lower_hint,
            limit: limits.max_body_size,
        });
    }

    if body.is_end_stream() {
        return Ok(Bytes::new());
    }

    let deadline = (!timeout.is_zero()).then(|| tokio::time::Instant::now() + timeout);
    let mut first_chunk: Option<Bytes> = None;
    let mut multi_buf: Option<BytesMut> = None;
    let mut total_bytes = 0usize;

    loop {
        let next_frame = if let Some(deadline) = deadline {
            match tokio::time::timeout_at(deadline, body.frame()).await {
                Ok(frame_opt) => frame_opt,
                Err(_) => return Err(PayloadError::Timeout),
            }
        } else {
            body.frame().await
        };
        let Some(frame_res) = next_frame else {
            break;
        };
        let frame = frame_res.map_err(|e| PayloadError::StreamRead(e.to_string()))?;
        if let Ok(data) = frame.into_data() {
            if data.is_empty() {
                continue;
            }
            total_bytes = total_bytes.saturating_add(data.len());
            if total_bytes > limits.max_body_size {
                return Err(PayloadError::TooLarge {
                    actual: total_bytes,
                    limit: limits.max_body_size,
                });
            }
            if let Some(ref mut buf) = multi_buf {
                buf.extend_from_slice(&data);
            } else if let Some(prev) = first_chunk.take() {
                let cap = content_length
                    .unwrap_or(total_bytes * 2)
                    .min(limits.max_body_size)
                    .max(total_bytes);
                let mut buf = BytesMut::with_capacity(cap);
                buf.extend_from_slice(&prev);
                buf.extend_from_slice(&data);
                multi_buf = Some(buf);
            } else {
                first_chunk = Some(data);
            }
        }
    }

    let raw_bytes = if let Some(buf) = multi_buf {
        buf.freeze()
    } else {
        first_chunk.unwrap_or_default()
    };

    if let Some(enc) = is_active_content_encoding(content_encoding) {
        return decode_request_payload_async(raw_bytes, Some(enc), *limits).await;
    }

    Ok(raw_bytes)
}

/// Return the trimmed `Content-Encoding` directive when decompression is required.
pub(crate) fn is_active_content_encoding(raw: Option<&str>) -> Option<&str> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("identity") {
        None
    } else {
        Some(trimmed)
    }
}

/// Validate a pre-buffered request payload (HTTP/3 QUIC) and decompress when `Content-Encoding` is active.
///
/// Returns `(decoded_bytes, was_decompressed)` so uncompressed payloads remain zero-copy `Bytes` slices.
pub fn decode_buffered_body(
    body: Bytes,
    content_length: Option<usize>,
    content_encoding: Option<&str>,
    limits: &PayloadLimits,
) -> Result<(Bytes, bool), PayloadError> {
    if let Some(len) = content_length
        && len > limits.max_body_size
    {
        return Err(PayloadError::TooLarge {
            actual: len,
            limit: limits.max_body_size,
        });
    }
    if body.len() > limits.max_body_size {
        return Err(PayloadError::TooLarge {
            actual: body.len(),
            limit: limits.max_body_size,
        });
    }
    if body.is_empty() {
        return Ok((Bytes::new(), false));
    }
    if let Some(enc) = is_active_content_encoding(content_encoding) {
        return decode_request_payload(&body, Some(enc), limits).map(|decoded| (decoded, true));
    }
    Ok((body, false))
}

/// Async variant of [`decode_buffered_body`] that offloads decompression above 64 KiB
/// to Tokio's bounded blocking pool.
pub async fn decode_buffered_body_async(
    body: Bytes,
    content_length: Option<usize>,
    content_encoding: Option<&str>,
    limits: &PayloadLimits,
) -> Result<(Bytes, bool), PayloadError> {
    if let Some(len) = content_length
        && len > limits.max_body_size
    {
        return Err(PayloadError::TooLarge {
            actual: len,
            limit: limits.max_body_size,
        });
    }
    if body.len() > limits.max_body_size {
        return Err(PayloadError::TooLarge {
            actual: body.len(),
            limit: limits.max_body_size,
        });
    }
    if body.is_empty() {
        return Ok((Bytes::new(), false));
    }
    if let Some(enc) = is_active_content_encoding(content_encoding) {
        return decode_request_payload_async(body, Some(enc), *limits)
            .await
            .map(|decoded| (decoded, true));
    }
    Ok((body, false))
}

/// Async variant of [`decode_request_payload`] that offloads payloads larger than 64 KiB
/// to Tokio's bounded blocking pool.
pub async fn decode_request_payload_async(
    body: Bytes,
    content_encoding: Option<&str>,
    limits: PayloadLimits,
) -> Result<Bytes, PayloadError> {
    if body.len() > limits.max_body_size {
        return Err(PayloadError::TooLarge {
            actual: body.len(),
            limit: limits.max_body_size,
        });
    }
    let Some(enc) = is_active_content_encoding(content_encoding) else {
        return Ok(body);
    };
    if body.len() > crate::compression::CODEC_OFFLOAD_THRESHOLD_BYTES {
        let _permit = crate::compression::codec_blocking_semaphore()
            .acquire()
            .await
            .map_err(|e| PayloadError::DecompressionFailed(e.to_string()))?;
        let enc_owned = enc.to_owned();
        tokio::task::spawn_blocking(move || {
            decode_request_payload(&body, Some(enc_owned.as_str()), &limits)
        })
        .await
        .map_err(|e| PayloadError::DecompressionFailed(e.to_string()))?
    } else {
        decode_request_payload(&body, Some(enc), &limits)
    }
}

/// Derive libzstd `window_log_max` from `max_decompressed_size`.
///
/// The lower bound of `21` (2 MiB) matches libzstd's default streaming window for level-3
/// frames so small legitimate streaming payloads continue to decode when `max_decompressed_size`
/// is low, while capping the default 32 MiB limit at `25` (32 MiB) instead of libzstd's
/// 128 MiB default (`27`).
fn zstd_window_log_max(max_decompressed_size: usize) -> u32 {
    let clamped = max_decompressed_size.max(1);
    let log2_ceil = usize::BITS - clamped.saturating_sub(1).leading_zeros();
    log2_ceil.clamp(21, 27)
}

fn read_bounded<R: Read>(
    mut reader: R,
    max_decompressed_size: usize,
) -> Result<Bytes, PayloadError> {
    let hard_cap = max_decompressed_size.saturating_add(1);
    let mut out = Vec::with_capacity(hard_cap.min(64 * 1024));
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let remaining = hard_cap.saturating_sub(out.len());
        if remaining == 0 {
            break;
        }
        let to_read = remaining.min(chunk.len());
        match reader.read(&mut chunk[..to_read]) {
            Ok(0) => break,
            Ok(n) => {
                if out.len().saturating_add(n) > max_decompressed_size {
                    return Err(PayloadError::DecompressedTooLarge {
                        limit: max_decompressed_size,
                    });
                }
                let needed = out.len().saturating_add(n);
                if needed > out.capacity() {
                    let next_cap = out.capacity().saturating_mul(2).max(needed).min(hard_cap);
                    out.reserve_exact(next_cap.saturating_sub(out.len()));
                }
                out.extend_from_slice(&chunk[..n]);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(PayloadError::DecompressionFailed(e.to_string())),
        }
    }
    if out.len() > max_decompressed_size {
        return Err(PayloadError::DecompressedTooLarge {
            limit: max_decompressed_size,
        });
    }
    Ok(Bytes::from(out))
}

/// Validate and optionally decompress an incoming HTTP request payload according to `Content-Encoding`.
pub fn decode_request_payload(
    body: &[u8],
    content_encoding: Option<&str>,
    limits: &PayloadLimits,
) -> Result<Bytes, PayloadError> {
    if body.len() > limits.max_body_size {
        return Err(PayloadError::TooLarge {
            actual: body.len(),
            limit: limits.max_body_size,
        });
    }

    let Some(raw_enc) = content_encoding else {
        return Ok(Bytes::copy_from_slice(body));
    };
    let enc = raw_enc.trim().to_ascii_lowercase();
    if enc.is_empty() || enc == "identity" {
        return Ok(Bytes::copy_from_slice(body));
    }

    match enc.as_str() {
        "gzip" | "x-gzip" => {
            let decoder = flate2::read::GzDecoder::new(body);
            read_bounded(decoder, limits.max_decompressed_size)
        }
        "deflate" => {
            let decoder = flate2::read::ZlibDecoder::new(body);
            read_bounded(decoder, limits.max_decompressed_size)
        }
        "br" => {
            let decoder = brotli::Decompressor::new(body, 4096);
            read_bounded(decoder, limits.max_decompressed_size)
        }
        "zstd" => {
            let mut decoder = zstd::stream::read::Decoder::new(body)
                .map_err(|e| PayloadError::DecompressionFailed(e.to_string()))?;
            decoder
                .window_log_max(zstd_window_log_max(limits.max_decompressed_size))
                .map_err(|e| PayloadError::DecompressionFailed(e.to_string()))?;
            read_bounded(decoder, limits.max_decompressed_size)
        }
        other => Err(PayloadError::UnsupportedEncoding(other.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zstd_window_log_max_scales_and_caps_32_mib_at_25() {
        assert_eq!(zstd_window_log_max(16), 21);
        assert_eq!(zstd_window_log_max(2 * 1024 * 1024), 21);
        assert_eq!(zstd_window_log_max(4 * 1024 * 1024), 22);
        assert_eq!(zstd_window_log_max(16 * 1024 * 1024), 24);
        assert_eq!(zstd_window_log_max(32 * 1024 * 1024), 25);
        assert_eq!(zstd_window_log_max(64 * 1024 * 1024), 26);
        assert_eq!(zstd_window_log_max(256 * 1024 * 1024), 27);
    }
}
