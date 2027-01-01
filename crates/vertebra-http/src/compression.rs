//! Zero-GIL HTTP response compression negotiation and encoding (`compression.rs`).

use std::cell::RefCell;
use std::io::Write;
use std::sync::OnceLock;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, header};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

/// Payloads larger than this threshold are offloaded to Tokio's blocking pool so
/// synchronous compression or decompression does not stall async reactor workers.
pub(crate) const CODEC_OFFLOAD_THRESHOLD_BYTES: usize = 64 * 1024;

/// Bounded concurrency semaphore shared by compression and decompression blocking tasks.
pub(crate) fn codec_blocking_semaphore() -> &'static Semaphore {
    static SEM: OnceLock<Semaphore> = OnceLock::new();
    SEM.get_or_init(|| {
        let permits = crate::config::num_cpus().saturating_mul(2).max(4);
        Semaphore::new(permits)
    })
}

/// Supported HTTP response `Content-Encoding` codecs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResponseCodec {
    Zstd,
    Brotli,
    Gzip,
}

impl ResponseCodec {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Zstd => "zstd",
            Self::Brotli => "br",
            Self::Gzip => "gzip",
        }
    }

    pub(crate) const fn sidecar_extension(self) -> &'static str {
        match self {
            Self::Zstd => ".zst",
            Self::Brotli => ".br",
            Self::Gzip => ".gz",
        }
    }

    pub(crate) fn from_encoding(encoding: &str) -> Option<Self> {
        let encoding = encoding.trim();
        if encoding.eq_ignore_ascii_case("zstd") {
            Some(Self::Zstd)
        } else if encoding.eq_ignore_ascii_case("br") {
            Some(Self::Brotli)
        } else if encoding.eq_ignore_ascii_case("gzip") || encoding.eq_ignore_ascii_case("x-gzip") {
            Some(Self::Gzip)
        } else {
            None
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Zstd => 0,
            Self::Brotli => 1,
            Self::Gzip => 2,
        }
    }

    const fn priority(self) -> u8 {
        match self {
            Self::Zstd => 3,
            Self::Brotli => 2,
            Self::Gzip => 1,
        }
    }
}

fn parse_qvalue(raw: &str) -> Option<f32> {
    let q = raw.trim().parse::<f32>().ok()?;
    if q.is_finite() && (0.0..=1.0).contains(&q) {
        Some(q)
    } else {
        None
    }
}

fn score_accept_encoding(accept_encoding: &str) -> [Option<f32>; 3] {
    let mut explicit: [Option<f32>; 3] = [None; 3];
    let mut wildcard: Option<f32> = None;

    for raw_part in accept_encoding.split(',') {
        let mut segments = raw_part.trim().split(';');
        let token = segments.next().unwrap_or("").trim();
        let is_wildcard = token == "*";
        let codec = if is_wildcard {
            None
        } else {
            match ResponseCodec::from_encoding(token) {
                Some(codec) => Some(codec),
                None => continue,
            }
        };

        let mut q: Option<f32> = None;
        let mut invalid = false;
        for param in segments {
            let trimmed = param.trim();
            if let Some(val) = trimmed
                .strip_prefix("q=")
                .or_else(|| trimmed.strip_prefix("Q="))
            {
                match parse_qvalue(val) {
                    Some(parsed) => {
                        q = Some(if parsed == 0.0 || q == Some(0.0) {
                            0.0
                        } else {
                            q.map_or(parsed, |prev| prev.max(parsed))
                        });
                    }
                    None => {
                        invalid = true;
                        break;
                    }
                }
            }
        }
        if invalid {
            continue;
        }
        let q = q.unwrap_or(1.0);

        if is_wildcard {
            if q == 0.0 {
                wildcard = Some(0.0);
            } else if wildcard != Some(0.0) {
                wildcard = Some(wildcard.map_or(q, |prev| prev.max(q)));
            }
        } else if let Some(codec) = codec {
            let idx = codec.index();
            if q == 0.0 {
                explicit[idx] = Some(0.0);
            } else if explicit[idx] != Some(0.0) {
                explicit[idx] = Some(explicit[idx].map_or(q, |prev| prev.max(q)));
            }
        }
    }

    if let Some(w) = wildcard
        && w > 0.0
    {
        for slot in &mut explicit {
            if slot.is_none() {
                *slot = Some(w);
            }
        }
    }

    explicit
}

pub(crate) fn negotiate_accept_encoding(
    accept_encoding: &str,
    available: &[ResponseCodec],
) -> Option<ResponseCodec> {
    if accept_encoding.trim().is_empty() || available.is_empty() {
        return None;
    }
    let scores = score_accept_encoding(accept_encoding);
    let mut best: Option<(ResponseCodec, f32)> = None;
    for &codec in available {
        let Some(q) = scores[codec.index()] else {
            continue;
        };
        if q <= 0.0 {
            continue;
        }
        if best.is_none_or(|(best_codec, best_q)| {
            if (q - best_q).abs() < f32::EPSILON {
                codec.priority() > best_codec.priority()
            } else {
                q > best_q
            }
        }) {
            best = Some((codec, q));
        }
    }
    best.map(|(codec, _)| codec)
}

pub(crate) fn rank_accepted_encodings(accept_encoding: &str) -> ([ResponseCodec; 3], usize) {
    let mut ranked = [ResponseCodec::Zstd; 3];
    if accept_encoding.trim().is_empty() {
        return (ranked, 0);
    }
    let scores = score_accept_encoding(accept_encoding);
    let mut entries = [(ResponseCodec::Zstd, 0.0f32); 3];
    let mut count = 0usize;
    for codec in [
        ResponseCodec::Zstd,
        ResponseCodec::Brotli,
        ResponseCodec::Gzip,
    ] {
        if let Some(q) = scores[codec.index()]
            && q > 0.0
        {
            entries[count] = (codec, q);
            count += 1;
        }
    }
    entries[..count].sort_unstable_by(|(a_codec, a_q), (b_codec, b_q)| {
        if (a_q - b_q).abs() < f32::EPSILON {
            b_codec.priority().cmp(&a_codec.priority())
        } else {
            b_q.total_cmp(a_q)
        }
    });
    for (dst, (codec, _)) in ranked[..count].iter_mut().zip(&entries[..count]) {
        *dst = *codec;
    }
    (ranked, count)
}

#[inline]
fn starts_with_ignore_ascii_case(haystack: &str, prefix: &str) -> bool {
    haystack
        .as_bytes()
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix.as_bytes()))
}

#[inline]
fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    let n = needle.as_bytes();
    let h = haystack.as_bytes();
    !n.is_empty() && h.len() >= n.len() && h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
}

fn is_compressible_content_type(content_type: &str) -> bool {
    let media = content_type.split(';').next().unwrap_or("").trim();
    if media.is_empty() || media.eq_ignore_ascii_case("text/event-stream") {
        return false;
    }
    starts_with_ignore_ascii_case(media, "text/")
        || contains_ignore_ascii_case(media, "json")
        || contains_ignore_ascii_case(media, "javascript")
        || contains_ignore_ascii_case(media, "xml")
        || contains_ignore_ascii_case(media, "svg")
        || contains_ignore_ascii_case(media, "wasm")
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

#[inline]
fn brotli_lgwin(body_len: usize) -> u32 {
    if body_len <= (1 << 10) - 16 {
        return 10;
    }
    let needed = body_len.saturating_add(16);
    let bits = usize::BITS - needed.saturating_sub(1).leading_zeros();
    bits.clamp(10, 22)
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
            let initial_cap = body.len().min(256 * 1024).saturating_add(18);
            let dst = encoder.get_mut();
            *dst = Vec::with_capacity(initial_cap);
            dst.extend_from_slice(&[0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255]);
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
            let lgwin = brotli_lgwin(body.len());
            let initial_cap = body.len().min(256 * 1024);
            let buf_size = body.len().clamp(256, 4096);
            let mut writer = brotli::CompressorWriter::new(
                Vec::with_capacity(initial_cap),
                buf_size,
                brotli_quality,
                lgwin,
            );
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
        if self.excluded_paths.is_empty() && self.exclude_patterns.is_empty() {
            return false;
        }
        let norm = vertebra_core::router::normalize_request_path(path);
        let p = norm.as_ref();
        if self.excluded_paths.iter().any(|excluded| {
            !excluded.is_empty()
                && vertebra_core::router::normalize_request_path(excluded).as_ref() == p
        }) {
            return true;
        }
        self.exclude_patterns.iter().any(|pattern| {
            if pattern.is_empty() {
                return false;
            }
            let pat_norm = vertebra_core::router::normalize_request_path(pattern);
            let pat = pat_norm.as_ref();
            p == pat
                || pat == "/"
                || (p.starts_with(pat) && p.as_bytes().get(pat.len()) == Some(&b'/'))
        })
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

    fn negotiate_target(
        &self,
        path: &str,
        accept_encoding: Option<&str>,
        headers: &mut HeaderMap,
        body_len: usize,
    ) -> Option<ResponseCodec> {
        if body_len < self.minimum_size || self.is_path_excluded(path) {
            return None;
        }
        if headers.contains_key(header::CONTENT_ENCODING) {
            return None;
        }
        let ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())?;
        if self.is_content_type_excluded(ct) || !is_compressible_content_type(ct) {
            return None;
        }
        crate::cors::append_vary_token(headers, "Accept-Encoding");
        let accept = accept_encoding?;
        let target_codec = match self.backend {
            CompressionBackend::Zstd => ResponseCodec::Zstd,
            CompressionBackend::Gzip => ResponseCodec::Gzip,
            CompressionBackend::Brotli => ResponseCodec::Brotli,
        };
        negotiate_accept_encoding(accept, &[target_codec])
    }

    pub fn compress_if_eligible(
        &self,
        path: &str,
        accept_encoding: Option<&str>,
        headers: &mut HeaderMap,
        body: Bytes,
    ) -> Bytes {
        let Some(negotiated) = self.negotiate_target(path, accept_encoding, headers, body.len())
        else {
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
        headers.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static(negotiated.as_str()),
        );
        weaken_strong_etag(headers);
        headers.remove(header::CONTENT_LENGTH);
        compressed
    }

    /// Pre-normalize configured exclusion lists once for repeated request checks.
    pub fn compile(self) -> CompiledCompressionOffload {
        CompiledCompressionOffload::new(self)
    }

    /// Compress `body` if eligible, offloading payloads larger than 64 KiB to Tokio's
    /// bounded blocking pool.
    pub async fn compress_if_eligible_async(
        &self,
        path: &str,
        accept_encoding: Option<&str>,
        headers: &mut HeaderMap,
        body: Bytes,
    ) -> Bytes {
        let Some(negotiated) = self.negotiate_target(path, accept_encoding, headers, body.len())
        else {
            return body;
        };
        let compressed = if body.len() > CODEC_OFFLOAD_THRESHOLD_BYTES {
            let Ok(_permit) = codec_blocking_semaphore().acquire().await else {
                return body;
            };
            let zstd_level = self.zstd_level;
            let gzip_level = self.gzip_compress_level;
            let brotli_quality = self.brotli_quality;
            let input = body.clone();
            match tokio::task::spawn_blocking(move || {
                encode(negotiated, &input, zstd_level, gzip_level, brotli_quality)
            })
            .await
            {
                Ok(Some(bytes)) => bytes,
                _ => return body,
            }
        } else {
            match encode(
                negotiated,
                &body,
                self.zstd_level,
                self.gzip_compress_level,
                self.brotli_quality,
            ) {
                Some(bytes) => bytes,
                None => return body,
            }
        };
        headers.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static(negotiated.as_str()),
        );
        weaken_strong_etag(headers);
        headers.remove(header::CONTENT_LENGTH);
        compressed
    }
}

/// Pre-normalized wrapper around [`CompressionOffloadConfig`] avoiding per-request
/// path normalization and media-type splitting.
#[derive(Debug, Clone)]
pub struct CompiledCompressionOffload {
    config: CompressionOffloadConfig,
    excluded_paths: Vec<String>,
    exclude_patterns: Vec<String>,
    exclude_content_types: Vec<String>,
}

impl CompiledCompressionOffload {
    pub fn new(config: CompressionOffloadConfig) -> Self {
        let excluded_paths = config
            .excluded_paths
            .iter()
            .filter(|p| !p.is_empty())
            .map(|p| vertebra_core::router::normalize_request_path(p).into_owned())
            .collect();
        let exclude_patterns = config
            .exclude_patterns
            .iter()
            .filter(|p| !p.is_empty())
            .map(|p| vertebra_core::router::normalize_request_path(p).into_owned())
            .collect();
        let exclude_content_types = config
            .exclude_content_types
            .iter()
            .map(|ct| {
                ct.split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase()
            })
            .filter(|ct| !ct.is_empty())
            .collect();
        Self {
            config,
            excluded_paths,
            exclude_patterns,
            exclude_content_types,
        }
    }

    #[inline]
    pub fn is_path_excluded(&self, path: &str) -> bool {
        if self.excluded_paths.is_empty() && self.exclude_patterns.is_empty() {
            return false;
        }
        let norm = vertebra_core::router::normalize_request_path(path);
        let p = norm.as_ref();
        if self.excluded_paths.iter().any(|excluded| excluded == p) {
            return true;
        }
        self.exclude_patterns.iter().any(|pat| {
            p == pat
                || pat == "/"
                || (p.starts_with(pat.as_str()) && p.as_bytes().get(pat.len()) == Some(&b'/'))
        })
    }

    #[inline]
    pub fn is_content_type_excluded(&self, content_type: &str) -> bool {
        if self.exclude_content_types.is_empty() {
            return false;
        }
        let media = content_type.split(';').next().unwrap_or("").trim();
        !media.is_empty()
            && self
                .exclude_content_types
                .iter()
                .any(|excluded| excluded.eq_ignore_ascii_case(media))
    }

    fn negotiate_target(
        &self,
        path: &str,
        accept_encoding: Option<&str>,
        headers: &mut HeaderMap,
        body_len: usize,
    ) -> Option<ResponseCodec> {
        if body_len < self.config.minimum_size || self.is_path_excluded(path) {
            return None;
        }
        if headers.contains_key(header::CONTENT_ENCODING) {
            return None;
        }
        let ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())?;
        if self.is_content_type_excluded(ct) || !is_compressible_content_type(ct) {
            return None;
        }
        crate::cors::append_vary_token(headers, "Accept-Encoding");
        let accept = accept_encoding?;
        let target_codec = match self.config.backend {
            CompressionBackend::Zstd => ResponseCodec::Zstd,
            CompressionBackend::Gzip => ResponseCodec::Gzip,
            CompressionBackend::Brotli => ResponseCodec::Brotli,
        };
        negotiate_accept_encoding(accept, &[target_codec])
    }

    pub async fn compress_if_eligible_async(
        &self,
        path: &str,
        accept_encoding: Option<&str>,
        headers: &mut HeaderMap,
        body: Bytes,
    ) -> Bytes {
        let Some(negotiated) = self.negotiate_target(path, accept_encoding, headers, body.len())
        else {
            return body;
        };
        let compressed = if body.len() > CODEC_OFFLOAD_THRESHOLD_BYTES {
            let Ok(_permit) = codec_blocking_semaphore().acquire().await else {
                return body;
            };
            let zstd_level = self.config.zstd_level;
            let gzip_level = self.config.gzip_compress_level;
            let brotli_quality = self.config.brotli_quality;
            let input = body.clone();
            match tokio::task::spawn_blocking(move || {
                encode(negotiated, &input, zstd_level, gzip_level, brotli_quality)
            })
            .await
            {
                Ok(Some(bytes)) => bytes,
                _ => return body,
            }
        } else {
            match encode(
                negotiated,
                &body,
                self.config.zstd_level,
                self.config.gzip_compress_level,
                self.config.brotli_quality,
            ) {
                Some(bytes) => bytes,
                None => return body,
            }
        };
        headers.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static(negotiated.as_str()),
        );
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

    #[test]
    fn negotiate_and_rank_accept_encoding_enforces_rfc_9110_qvalues() {
        let all = [
            ResponseCodec::Zstd,
            ResponseCodec::Brotli,
            ResponseCodec::Gzip,
        ];

        assert_eq!(
            negotiate_accept_encoding("br;q=0.5, gzip;q=0.9", &all),
            Some(ResponseCodec::Gzip)
        );
        assert_eq!(
            negotiate_accept_encoding("zstd;q=0, br;q=0.8, gzip", &all),
            Some(ResponseCodec::Gzip)
        );
        assert_eq!(
            negotiate_accept_encoding("zstd;q=0, *", &all),
            Some(ResponseCodec::Brotli)
        );
        assert_eq!(negotiate_accept_encoding("*;q=0", &all), None);
        assert_eq!(
            negotiate_accept_encoding("x-gzip", &all),
            Some(ResponseCodec::Gzip)
        );
        assert_eq!(
            negotiate_accept_encoding("x-gzip;q=0.7, br;q=0.4", &all),
            Some(ResponseCodec::Gzip)
        );
        assert_eq!(
            negotiate_accept_encoding("gzip;q=0.5, br;q=0.5, zstd;q=0.5", &all),
            Some(ResponseCodec::Zstd)
        );
        assert_eq!(
            negotiate_accept_encoding("gzip;q=0, gzip;q=1.0", &all),
            None
        );
        assert_eq!(
            negotiate_accept_encoding("gzip;q=0, *", &[ResponseCodec::Gzip]),
            None
        );

        for malformed in [
            "",
            "   ",
            "gzip;q=1.5",
            "gzip;q=-0.1",
            "gzip;q=NaN",
            "gzip;q=inf",
            "gzip;q=invalid",
        ] {
            assert_eq!(
                negotiate_accept_encoding(malformed, &all),
                None,
                "malformed={malformed:?}"
            );
            let (_, count) = rank_accepted_encodings(malformed);
            assert_eq!(count, 0, "malformed={malformed:?}");
        }

        let (ranked, count) = rank_accepted_encodings("br;q=0.5, gzip;q=0.9, zstd;q=0.5");
        assert_eq!(
            &ranked[..count],
            &[
                ResponseCodec::Gzip,
                ResponseCodec::Zstd,
                ResponseCodec::Brotli,
            ]
        );

        let (ranked_wildcard, count_wildcard) = rank_accepted_encodings("zstd;q=0, *");
        assert_eq!(
            &ranked_wildcard[..count_wildcard],
            &[ResponseCodec::Brotli, ResponseCodec::Gzip]
        );
    }

    #[test]
    fn compressible_content_type_matches_mixed_case_and_rejects_binary_or_sse() {
        for compressible in [
            "TEXT/HTML; charset=utf-8",
            "Application/JSON",
            "application/problem+JSON; charset=utf-8",
            "Application/JavaScript",
            "image/SVG+xml",
            "application/WASM",
            "  TeXt/PlAiN  ",
        ] {
            assert!(
                is_compressible_content_type(compressible),
                "expected compressible: {compressible}"
            );
        }
        for non_compressible in [
            "",
            "   ",
            "text/event-stream",
            "TEXT/EVENT-STREAM; charset=utf-8",
            "image/png",
            "application/octet-stream",
            "video/mp4",
        ] {
            assert!(
                !is_compressible_content_type(non_compressible),
                "expected non-compressible: {non_compressible}"
            );
        }
    }
}
