//! Zero-GIL HTTP response compression negotiation and encoding (`compression.rs`).

use std::cell::RefCell;
use std::io::Write;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, header};
use serde::{Deserialize, Serialize};

/// Supported HTTP response `Content-Encoding` codecs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseCodec {
    Zstd,
    Brotli,
    Gzip,
}

impl ResponseCodec {
    fn priority(self) -> u8 {
        match self {
            Self::Zstd => 3,
            Self::Brotli => 2,
            Self::Gzip => 1,
        }
    }
}

/// Configuration for automatic HTTP response compression in Rust.
#[derive(Debug, Clone)]
pub struct CompressionConfig {
    /// Minimum uncompressed body length in bytes before compressing (default: 512).
    pub minimum_size: usize,
    /// Zstd compression level (1..=22, default: 3).
    pub zstd_level: i32,
    /// Brotli quality level (0..=11, default: 4).
    pub brotli_quality: u32,
    /// Gzip compression level (0..=9, default: 6).
    pub gzip_level: u32,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            minimum_size: 512,
            zstd_level: 3,
            brotli_quality: 4,
            gzip_level: 6,
        }
    }
}

/// Negotiate the preferred `ResponseCodec` from an `Accept-Encoding` header value.
pub fn negotiate_response_codec(accept_encoding: &str) -> Option<ResponseCodec> {
    negotiate_response_codec_for(
        accept_encoding,
        &[
            ResponseCodec::Zstd,
            ResponseCodec::Brotli,
            ResponseCodec::Gzip,
        ],
    )
}

fn negotiate_response_codec_for(
    accept_encoding: &str,
    allowed: &[ResponseCodec],
) -> Option<ResponseCodec> {
    let mut scores: [Option<f32>; 3] = [None; 3];
    let slot_of = |codec: ResponseCodec| match codec {
        ResponseCodec::Zstd => 0,
        ResponseCodec::Brotli => 1,
        ResponseCodec::Gzip => 2,
    };

    for raw_part in accept_encoding.split(',') {
        let mut segments = raw_part.trim().split(';');
        let token = segments.next().unwrap_or("").trim();
        let codec = if token.eq_ignore_ascii_case("zstd") {
            ResponseCodec::Zstd
        } else if token.eq_ignore_ascii_case("br") {
            ResponseCodec::Brotli
        } else if token.eq_ignore_ascii_case("gzip") || token.eq_ignore_ascii_case("x-gzip") {
            ResponseCodec::Gzip
        } else {
            continue;
        };
        if !allowed.contains(&codec) {
            continue;
        }
        let mut q = 1.0f32;
        for param in segments {
            let trimmed = param.trim();
            if let Some(val) = trimmed
                .strip_prefix("q=")
                .or_else(|| trimmed.strip_prefix("Q="))
                && let Ok(parsed) = val.trim().parse::<f32>()
            {
                q = parsed;
            }
        }
        let idx = slot_of(codec);
        if !q.is_finite() || q <= 0.0 {
            scores[idx] = Some(0.0);
        } else if scores[idx] != Some(0.0) {
            scores[idx] = Some(scores[idx].map_or(q, |prev| prev.max(q)));
        }
    }

    let mut best: Option<(ResponseCodec, f32)> = None;
    for &codec in allowed {
        let Some(q) = scores[slot_of(codec)] else {
            continue;
        };
        if q <= 0.0 {
            continue;
        }
        if best.is_none_or(|(best_codec, best_q)| {
            q > best_q
                || ((q - best_q).abs() < f32::EPSILON && codec.priority() > best_codec.priority())
        }) {
            best = Some((codec, q));
        }
    }
    best.map(|(c, _)| c)
}

fn is_compressible_content_type(content_type: &str) -> bool {
    let media = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if media.is_empty() || media == "text/event-stream" {
        return false;
    }
    media.starts_with("text/")
        || media.contains("json")
        || media.contains("javascript")
        || media.contains("xml")
        || media.contains("svg")
        || media.contains("wasm")
}

fn weaken_strong_etag(headers: &mut HeaderMap) {
    let Some(raw) = headers.get(header::ETAG).and_then(|v| v.to_str().ok()) else {
        return;
    };
    let trimmed = raw.trim();
    if trimmed.starts_with('"')
        && let Ok(weak) = HeaderValue::from_str(&format!("W/{trimmed}"))
    {
        headers.insert(header::ETAG, weak);
    }
}

/// Compress a response body in Rust if it meets the size threshold and compressible media type.
pub fn compress_response_body(
    body: &[u8],
    accept_encoding: Option<&str>,
    content_type: &str,
    config: &CompressionConfig,
) -> Option<(ResponseCodec, Bytes)> {
    if body.len() < config.minimum_size || !is_compressible_content_type(content_type) {
        return None;
    }
    let codec = negotiate_response_codec(accept_encoding?)?;
    encode(
        codec,
        body,
        config.zstd_level,
        config.gzip_level,
        config.brotli_quality,
    )
    .map(|data| (codec, data))
}

thread_local! {
    static ZSTD: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> = const { RefCell::new(None) };
    static DEFLATE: RefCell<Option<(u32, flate2::write::DeflateEncoder<Vec<u8>>)>> = const { RefCell::new(None) };
}

fn encode(
    codec: ResponseCodec,
    body: &[u8],
    zstd_level: i32,
    gzip_level: u32,
    brotli_quality: u32,
) -> Option<Bytes> {
    match codec {
        ResponseCodec::Zstd => ZSTD.with_borrow_mut(|slot| {
            if slot.as_ref().is_none_or(|(level, _)| *level != zstd_level) {
                *slot = Some((zstd_level, zstd::bulk::Compressor::new(zstd_level).ok()?));
            }
            let Ok(mut out) = slot.as_mut()?.1.compress(body) else {
                *slot = None;
                return None;
            };
            // Bulk compression reserves the worst-case size even for highly repetitive input.
            if out.capacity() > 256 * 1024 && out.len() < out.capacity() / 2 {
                out.shrink_to_fit();
            }
            Some(Bytes::from(out))
        }),
        ResponseCodec::Gzip => DEFLATE.with_borrow_mut(|slot| {
            if slot.as_ref().is_none_or(|(level, _)| *level != gzip_level) {
                let encoder = flate2::write::DeflateEncoder::new(
                    Vec::new(),
                    flate2::Compression::new(gzip_level),
                );
                *slot = Some((gzip_level, encoder));
            }
            let encoder = &mut slot.as_mut()?.1;
            // RFC 1952 member with no optional fields. reset transfers the entire
            // allocation to the response and retains only the deflate compressor.
            encoder
                .get_mut()
                .extend_from_slice(&[0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255]);
            let Ok(mut out) = encoder
                .write_all(body)
                .and_then(|()| encoder.reset(Vec::new()))
            else {
                *slot = None;
                return None;
            };
            let mut crc = flate2::Crc::new();
            crc.update(body);
            out.extend_from_slice(&crc.sum().to_le_bytes());
            out.extend_from_slice(&crc.amount().to_le_bytes());
            Some(Bytes::from(out))
        }),
        ResponseCodec::Brotli => {
            let mut writer = brotli::CompressorWriter::new(Vec::new(), 4096, brotli_quality, 22);
            writer.write_all(body).ok()?;
            Some(Bytes::from(writer.into_inner()))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompressionBackend {
    Zstd,
    Gzip,
    #[serde(alias = "br")]
    Brotli,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CompressionOffloadConfig {
    pub backend: CompressionBackend,
    pub minimum_size: usize,
    pub gzip_compress_level: u32,
    pub brotli_quality: u32,
    pub zstd_level: i32,
    pub exclude_patterns: Vec<String>,
    pub excluded_paths: Vec<String>,
    #[serde(default)]
    pub exclude_content_types: Vec<String>,
}

impl Default for CompressionOffloadConfig {
    fn default() -> Self {
        Self {
            backend: CompressionBackend::Zstd,
            minimum_size: 500,
            gzip_compress_level: 6,
            brotli_quality: 4,
            zstd_level: 3,
            exclude_patterns: Vec::new(),
            excluded_paths: Vec::new(),
            exclude_content_types: Vec::new(),
        }
    }
}

impl CompressionOffloadConfig {
    pub fn is_path_excluded(&self, path: &str) -> bool {
        if self.excluded_paths.iter().any(|p| p == path) {
            return true;
        }
        self.exclude_patterns
            .iter()
            .any(|pattern| path == pattern || path.starts_with(pattern.as_str()))
    }

    pub fn is_content_type_excluded(&self, content_type: &str) -> bool {
        if self.exclude_content_types.is_empty() {
            return false;
        }
        let media = content_type.split(';').next().unwrap_or("").trim();
        if media.is_empty() {
            return false;
        }
        self.exclude_content_types.iter().any(|excluded| {
            let excluded_media = excluded.split(';').next().unwrap_or("").trim();
            !excluded_media.is_empty() && excluded_media.eq_ignore_ascii_case(media)
        })
    }

    pub fn compress_if_eligible(
        &self,
        path: &str,
        accept_encoding: Option<&str>,
        headers: &mut HeaderMap,
        body: Bytes,
    ) -> Bytes {
        if body.len() < self.minimum_size || self.is_path_excluded(path) {
            return body;
        }
        if headers.contains_key(header::CONTENT_ENCODING) {
            return body;
        }
        let Some(ct) = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
        else {
            return body;
        };
        if self.is_content_type_excluded(ct) || !is_compressible_content_type(ct) {
            return body;
        }
        crate::cors::append_vary_token(headers, "Accept-Encoding");
        let Some(accept) = accept_encoding else {
            return body;
        };

        let target_codec = match self.backend {
            CompressionBackend::Zstd => ResponseCodec::Zstd,
            CompressionBackend::Gzip => ResponseCodec::Gzip,
            CompressionBackend::Brotli => ResponseCodec::Brotli,
        };
        let Some(negotiated) = negotiate_response_codec_for(accept, &[target_codec]) else {
            return body;
        };

        let Some(compressed) = encode(
            negotiated,
            &body,
            self.zstd_level,
            self.gzip_compress_level,
            self.brotli_quality,
        ) else {
            return body;
        };
        let encoding = match negotiated {
            ResponseCodec::Zstd => "zstd",
            ResponseCodec::Gzip => "gzip",
            ResponseCodec::Brotli => "br",
        };
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static(encoding));
        weaken_strong_etag(headers);
        headers.remove(header::CONTENT_LENGTH);
        compressed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compressors_reset_between_independent_responses_and_level_changes() {
        use std::io::Read;
        for level in [1, 1, 4, 4, 1] {
            for size in [0, 79, 512 * 1024] {
                let input: Vec<_> = (0..size).map(|i| (i * 31 + level) as u8).collect();
                for backend in [CompressionBackend::Gzip, CompressionBackend::Zstd] {
                    let gzip = backend == CompressionBackend::Gzip;
                    let config = CompressionOffloadConfig {
                        backend,
                        gzip_compress_level: level,
                        zstd_level: level as i32,
                        minimum_size: 0,
                        ..Default::default()
                    };
                    let mut headers = HeaderMap::new();
                    headers.insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(size));
                    let output = config.compress_if_eligible(
                        "/",
                        Some("gzip, zstd"),
                        &mut headers,
                        Bytes::copy_from_slice(&input),
                    );
                    assert!(!headers.contains_key(header::CONTENT_LENGTH));
                    let mut decoded = Vec::new();
                    if gzip {
                        flate2::read::GzDecoder::new(&output[..])
                            .read_to_end(&mut decoded)
                            .unwrap();
                    } else {
                        decoded = zstd::stream::decode_all(&output[..]).unwrap();
                    }
                    assert_eq!(input, decoded);
                }
            }
        }
    }

    #[test]
    fn offload_compresses_zstd_gzip_and_brotli() {
        let raw = Bytes::from(vec![b'a'; 1024]);

        for (backend, accept, expected_encoding) in [
            (CompressionBackend::Zstd, "zstd, gzip", "zstd"),
            (CompressionBackend::Gzip, "gzip, deflate", "gzip"),
            (CompressionBackend::Brotli, "br, gzip", "br"),
        ] {
            let cfg = CompressionOffloadConfig {
                backend,
                minimum_size: 256,
                ..CompressionOffloadConfig::default()
            };
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            headers.insert(header::ETAG, HeaderValue::from_static("\"abc\""));
            let compressed =
                cfg.compress_if_eligible("/items", Some(accept), &mut headers, raw.clone());
            assert!(compressed.len() < raw.len());
            assert_eq!(
                headers
                    .get(header::CONTENT_ENCODING)
                    .and_then(|v| v.to_str().ok()),
                Some(expected_encoding)
            );
            assert_eq!(
                headers.get(header::ETAG).and_then(|v| v.to_str().ok()),
                Some("W/\"abc\"")
            );
            assert_eq!(
                headers.get(header::VARY).and_then(|v| v.to_str().ok()),
                Some("Accept-Encoding")
            );
        }
    }

    #[test]
    fn offload_respects_q_zero_token_boundaries_and_exclusions() {
        let raw = Bytes::from(vec![b'x'; 1024]);
        let br_cfg = CompressionOffloadConfig {
            backend: CompressionBackend::Brotli,
            minimum_size: 128,
            ..CompressionOffloadConfig::default()
        };

        let mut no_ct = HeaderMap::new();
        assert_eq!(
            br_cfg.compress_if_eligible("/items", Some("br"), &mut no_ct, raw.clone()),
            raw
        );
        assert!(no_ct.get(header::CONTENT_ENCODING).is_none());

        let mut sse_hdrs = HeaderMap::new();
        sse_hdrs.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream; charset=utf-8"),
        );
        assert_eq!(
            br_cfg.compress_if_eligible("/events", Some("br"), &mut sse_hdrs, raw.clone()),
            raw
        );
        assert!(sse_hdrs.get(header::CONTENT_ENCODING).is_none());

        for rejected_accept in ["br;q=0", "library", "BR;Q=0.0", "br, br;q=0"] {
            let mut hdrs = HeaderMap::new();
            hdrs.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
            let out = br_cfg.compress_if_eligible(
                "/items",
                Some(rejected_accept),
                &mut hdrs,
                raw.clone(),
            );
            assert_eq!(out, raw, "accept={rejected_accept}");
            assert!(hdrs.get(header::CONTENT_ENCODING).is_none());
            assert_eq!(
                hdrs.get(header::VARY).and_then(|v| v.to_str().ok()),
                Some("Accept-Encoding")
            );
        }

        let gzip_cfg = CompressionOffloadConfig {
            backend: CompressionBackend::Gzip,
            minimum_size: 128,
            ..CompressionOffloadConfig::default()
        };
        let mut upper_hdrs = HeaderMap::new();
        upper_hdrs.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        upper_hdrs.insert(header::ETAG, HeaderValue::from_static("W/\"already\""));
        let out = gzip_cfg.compress_if_eligible(
            "/items",
            Some("zstd, GZIP"),
            &mut upper_hdrs,
            raw.clone(),
        );
        assert!(out.len() < raw.len());
        assert_eq!(
            upper_hdrs.get(header::ETAG).and_then(|v| v.to_str().ok()),
            Some("W/\"already\"")
        );

        let excluded_ct_cfg = CompressionOffloadConfig {
            backend: CompressionBackend::Gzip,
            minimum_size: 128,
            exclude_content_types: vec!["application/json".to_string()],
            ..CompressionOffloadConfig::default()
        };
        let mut json_hdrs = HeaderMap::new();
        json_hdrs.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("APPLICATION/JSON; charset=utf-8"),
        );
        let unchanged = excluded_ct_cfg.compress_if_eligible(
            "/items",
            Some("gzip"),
            &mut json_hdrs,
            raw.clone(),
        );
        assert_eq!(unchanged, raw);
        assert!(json_hdrs.get(header::CONTENT_ENCODING).is_none());
    }
}
