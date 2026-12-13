---
type: Task
id: "ch04:t12"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "HTTP IdleTimeoutStream vectored writes, compressor reuse, and single-pass proxy strip"
description: "Forward poll_write_vectored on IdleTimeoutStream, cache thread-local zstd and gzip compressors in CompressionOffloadConfig, and strip untrusted proxy headers in one HeaderMap::keys bitmask pass."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/server.rs:860-905"
  - "src/rs/vertebra-http/src/compression.rs:250-335"
  - "src/rs/vertebra-http/src/tls.rs:365-405"
  - "src/rs/vertebra-http/src/tls.rs:540-565"
files:
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/src/tls.rs
tests:
  - src/rs/vertebra-http/src/server.rs
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 0d1bd554
sources:
  - id: http-server
    resource: "repo:src/rs/vertebra-http/src/server.rs::IdleTimeoutStream"
    title: "HTTP ingress idle timeout stream wrapper"
  - id: http-compression
    resource: "repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig"
    title: "Native HTTP compression offload"
  - id: http-tls
    resource: "repo:src/rs/vertebra-http/src/tls.rs::strip_untrusted_proxy_headers"
    title: "Untrusted proxy header stripping"
tags:
  - http-ingress
  - compression
  - performance
---

# ch04:t12 — HTTP `IdleTimeoutStream` Vectored Writes, Compressor Reuse, and Single-Pass Proxy Strip

## Objective & Scope Boundary

Implement three focused HTTP ingress optimizations in `vertebra-http`: vectored write forwarding on `IdleTimeoutStream`, thread-local compressor reuse for zstd and gzip in `CompressionOffloadConfig`, and single-pass bitmask proxy header stripping in `tls.rs`[^http-server][^http-compression][^http-tls].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/server.rs:860-905` — `AsyncWrite for IdleTimeoutStream<S>`.
- `src/rs/vertebra-http/src/compression.rs:250-335` — `CompressionOffloadConfig::compress_if_eligible` (`minimum_size`, `zstd_level`, `gzip_compress_level`, `brotli_quality`).
- `src/rs/vertebra-http/src/tls.rs:365-405` — `PROXY_IDENTITY_HEADERS`, `PROXY_FORWARDING_HEADERS`, and `remove_proxy_*_headers` helpers.
- `src/rs/vertebra-http/src/tls.rs:540-565` — `strip_untrusted_proxy_headers` split between unconditional identity stripping and conditional forwarding stripping.

## Contracts & Edge Cases

- **`IdleTimeoutStream<S>` (`server.rs`)**:
  - Implement `fn is_write_vectored(&self) -> bool { self.inner.is_write_vectored() }` and `fn poll_write_vectored(self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[std::io::IoSlice<'_>]) -> Poll<std::io::Result<usize>>` inside `impl<S: AsyncWrite + Unpin> AsyncWrite for IdleTimeoutStream<S>`.
  - Forward `Pin::new(&mut this.inner).poll_write_vectored(cx, bufs)` and set `this.activity = true` whenever the result is `Poll::Ready(Ok(n))` with `n > 0`.
- **Thread-local zstd and gzip reuse (`compression.rs`)**:
  - Store `thread_local! { static ZSTD_COMPRESSOR: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> = const { RefCell::new(None) }; }` so each Tokio worker thread initializes its zstd context once and only recreates it if `self.zstd_level` changes.
  - Store `thread_local! { static GZIP_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) }; }` and shrink buffers back to `256 KiB` after reuse so outlier payloads do not pin RAM. Because `flate2::Compress` emits raw DEFLATE (`zlib_header = false`) or zlib (`zlib_header = true`) rather than RFC 1952 gzip framing, either:
    - Reuse a thread-local raw `flate2::Compress::new(flate2::Compression::new(self.gzip_compress_level), false)`, resetting via `compress.reset()` before each payload and recreating when `self.gzip_compress_level` changes. Write the 10-byte RFC 1952 gzip header (`[0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff]`) into cleared `GZIP_SCRATCH`, compress raw DEFLATE via `compress_vec` with `FlushCompress::Finish`, append `flate2::Crc` CRC32 plus `(body.len() as u32).to_le_bytes()` (ISIZE), and return `Bytes::copy_from_slice(&scratch)`; OR
    - Take `scratch` from `GZIP_SCRATCH`, compress via `flate2::write::GzEncoder::new(scratch, flate2::Compression::new(self.gzip_compress_level))` + `write_all` + `finish()`, copy out `Bytes::copy_from_slice`, and return the cleared/capped `Vec<u8>` back to `GZIP_SCRATCH`.
  - Preserve exact live `compress_if_eligible` behavior (`src/rs/vertebra-http/src/compression.rs:262-328`): skip bodies with `body.len() < self.minimum_size`, excluded paths (`self.is_path_excluded`), existing `Content-Encoding`, missing/excluded/non-compressible `Content-Type`, append `Vary: Accept-Encoding`, weaken strong ETags, remove `Content-Length`, and return the original `body` unchanged on compression error (no new expansion fallback branch).
- **Single-pass proxy header strip (`tls.rs`)**:
  - Preserve the exact split in `strip_untrusted_proxy_headers` (`src/rs/vertebra-http/src/tls.rs:544-556`):
    - Unconditionally strip `PROXY_IDENTITY_HEADERS` (6 headers after `ch01` adds `x-vertebra-mtls-sha256`: `x-goog-iap-jwt-assertion`, `x-forwarded-client-cert`, `ssl-client-subject-dn`, `x-client-ssl-san-uri`, `x-vertebra-mtls-subject`, `x-vertebra-mtls-sha256`) whenever the peer is untrusted.
    - Conditionally strip `PROXY_FORWARDING_HEADERS` (4 headers: `x-forwarded-for`, `x-forwarded-proto`, `x-forwarded-host`, `forwarded`) ONLY when `!proxy_config.trusted_cidrs.is_empty()`.
  - Scan `headers.keys()` once into a `u16` bitmask covering `PROXY_IDENTITY_HEADERS` (bits `0..6`) and, when `strip_forwarding` is true (`!proxy_config.trusted_cidrs.is_empty()`), `PROXY_FORWARDING_HEADERS` (bits `6..10`). When `mask == 0`, return immediately with zero `HeaderMap::remove` calls. When `mask != 0`, iterate set bits via `mask.trailing_zeros()` and call `headers.remove(...)` only for present keys.
  - Reuse the same single-pass identity bitmask helper inside `remove_proxy_identity_headers` (called by `normalize_trusted_proxy_headers`).
- **Edge cases**:
  - Vectored write with empty `bufs` (`Ok(0)`) must not set `this.activity = true`.
  - Multiple values for the same proxy header name (`HeaderMap::remove` removes all entries for that key) continue to be stripped completely; forwarding headers (`x-forwarded-*`, `forwarded`) remain untouched when `proxy_config.trusted_cidrs.is_empty()`.
  - Zstd compression errors reset/drop the cached compressor entry in `ZSTD_COMPRESSOR` so a faulted context is never reused.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Vectored write forwarding & activity flag | `src/rs/vertebra-http/src/server.rs` | `is_write_vectored()` forwards true/false; `poll_write_vectored` writes all `IoSlice` buffers in one call and toggles `activity` only when `n > 0`. |
| Thread-local zstd & gzip reuse across levels | `src/rs/vertebra-http/src/compression.rs` | Repeated zstd/gzip calls and level switches round-trip through `zstd::stream::decode_all` and `flate2::read::GzDecoder` (valid RFC 1952 gzip header, CRC32, and ISIZE trailer) while honoring `minimum_size` and `Vary`/`ETag`/`Content-Encoding`; oversized scratch buffers shrink back to cap. |
| Single-pass proxy header strip (identity vs forwarding) | `src/rs/vertebra-http/src/tls.rs` | Clean headers perform zero removals; untrusted peer with empty `trusted_cidrs` strips all 6 identity headers while preserving forwarding headers; untrusted peer with non-empty `trusted_cidrs` strips both identity and multi-value forwarding headers. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked -q
```

## Acceptance Criteria

- [x] `IdleTimeoutStream` forwards `is_write_vectored` and `poll_write_vectored` and tracks activity on `n > 0`.
- [x] `CompressionOffloadConfig` reuses thread-local zstd and gzip compressor state with bounded scratch memory while matching `minimum_size` and live header behavior.
- [x] `tls.rs` strips untrusted proxy headers in a single `headers.keys()` bitmask pass preserving the unconditional 6-header identity vs conditional forwarding-header split.
- [x] `cargo test -p vertebra-http --features tls,http3,compression` passes with zero warnings.
