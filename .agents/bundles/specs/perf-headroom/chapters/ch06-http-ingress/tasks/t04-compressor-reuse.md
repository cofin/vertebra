---
type: Task
id: "perf-headroom:ch06:t04"
chapter_id: ch06-http-ingress
title: Per-thread zstd and gzip compressor reuse
description: compress_if_eligible reuses one zstd context per thread for bodies under 128 KiB and one deflate state per thread for gzip, with output byte-identical to encode_all and GzEncoder; brotli is unchanged.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch06:t01"]
read_set:
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/tests/it/ingress_fastpath.rs
files:
  - src/rs/vertebra-http/src/compression.rs
tests:
  - src/rs/vertebra-http/src/compression.rs
estimated_loc: 225
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: offload
    resource: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
    title: "compress_if_eligible and its tests"
  - id: fastpath-tests
    resource: repo:src/rs/vertebra-http/tests/it/ingress_fastpath.rs::cors_and_compression_preserve_vary_skip_incompressible_types_and_align_version_tags
    title: "Integration coverage of the offload"
  - id: benches
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "compression_offload group"
tags: [compression, zstd, gzip, performance]
---

# ch06:t04 — Per-Thread zstd and gzip Compressor Reuse

## Objective & Scope Boundary

`CompressionOffloadConfig::compress_if_eligible` builds a new zstd or gzip compressor for every compressed response (R6.3).[^offload]
Keep one per runtime thread and reset it per body. The output bytes must not change.
Brotli stays as it is: `brotli` 7.0.0 `CompressorWriter` has no reset.

## Bounded Read Manifest

- `compression.rs` — `compress_if_eligible`, `weaken_strong_etag`, the `tests` module.
- Locked dependency facts, already verified:
  - `zstd` 0.14.5 `stream::functions::copy_encode` (used by `encode_all`): `Encoder::new(dest, level)`; reads up to 128 KiB (`MAX_BUFFERED`); when the source is shorter, `set_pledged_src_size(Some(len))`; one `write_all(head)`; `io::copy` of the rest only when the head filled; `finish()`.
  - `zstd::stream::raw::Encoder::with_dictionary(level, &[])` creates the context with `CCtx::try_create`, `set_parameter(CParameter::CompressionLevel(level))`, and `load_dictionary(&[])`.
  - `zstd::stream::write::Encoder::with_context(writer, &mut CCtx)` resets the session (`ResetDirective::SessionOnly`) and keeps parameters.
  - `flate2` 1.1.11 `GzEncoder::new` writes a ten-byte header `1f 8b 08 00 00 00 00 00 XFL ff` into the writer first. XFL is `2` when `level >= 9`, `4` when `level <= 1`, otherwise `0`.
  - `GzEncoder` deflates with `zio::Writer::new(w, Compress::new(level, false))`, exactly as `write::DeflateEncoder::new`. It ends with `flate2::Crc` sum and amount, each as four little-endian bytes.
  - `DeflateEncoder::reset(w)` finishes the old stream, calls `Compress::reset` (which clears the deflate tables), and swaps in `w`. `DeflateEncoder::get_mut` returns the inner writer.
  - `flate2::Compression::new(10)` is accepted by the default `miniz_oxide` backend, and its XFL byte is `2`.

## Symbol & Signature Contracts

Private helpers in `compression.rs`; `compress_if_eligible` keeps its signature.

- `fn zstd_encode(body: &[u8], level: i32) -> io::Result<Vec<u8>>`:
  - Bodies of 128 KiB (131,072 bytes) or more: `zstd::stream::encode_all(body, level)`.
  - Smaller bodies: borrow a `thread_local!` `RefCell<Option<(i32, zstd::zstd_safe::CCtx<'static>)>>`. Rebuild it with the three calls above when empty or when the stored level differs.
  - Then `write::Encoder::with_context(Vec::new(), &mut cctx)`, `set_pledged_src_size(Some(body.len() as u64))`, `write_all(body)`, `finish()`.
  - When `try_borrow_mut` fails, call `encode_all`.
- `fn gzip_encode(body: &[u8], level: u32) -> io::Result<Vec<u8>>`:
  - Borrow a `thread_local!` `RefCell<Option<(u32, flate2::write::DeflateEncoder<Vec<u8>>)>>`. Rebuild it when empty or the level differs.
  - Build `out` with the ten header bytes, the XFL rule taken from `flate2::Compression::new(level).level()`.
  - On a rebuild, construct `DeflateEncoder::new(out, Compression::new(level))`. Otherwise call `encoder.reset(out)` once and drop the empty `Vec` it returns.
  - `write_all(body)`, `try_finish()`, then take the output with `std::mem::take(encoder.get_mut())`. The stream stays finished, so the next call's `reset(out)` finishes nothing and resets the compressor exactly once per body.
  - Do not call `reset(Vec::new())` to retrieve the output: that finishes a stream into a throwaway `Vec` and zero-fills the deflate tables a second time per body.
  - Append `Crc::sum()` and `Crc::amount()` of `body`, each little-endian.
  - When `try_borrow_mut` fails, use `GzEncoder` as today.
- In `compress_if_eligible`, the `ResponseCodec::Zstd` and `ResponseCodec::Gzip` arms call these helpers. Header updates and the `body` fallback on `Err` stay exactly as today.

## Edge Cases & Error Semantics

| Case | Behaviour |
| --- | --- |
| Body exactly 131,072 bytes | `encode_all` path, matching `copy_encode`, which does not pledge a full head |
| Level changes between calls on one thread | Cached state is rebuilt before use |
| Previous call failed mid-stream | `with_context` and `DeflateEncoder::reset` discard leftover state first |
| Encoder error | Response body returned uncompressed with headers untouched, as today |
| Retained memory | One zstd context sized for bodies under 128 KiB at the configured level, and one deflate state, per thread that compresses |

## Public-Seam Test Blueprint

Add to `compression.rs` `mod tests`, written and passing before the helpers change. They compare against today's code, so they pass before and after.

| Test | Assertion |
| --- | --- |
| `offload_zstd_matches_encode_all_across_sizes_and_levels` | For levels -1, 0, 1, 3, 9 and sizes 500, 1,024, 4,096, 16,384, 65,536, 131,071, 131,072, 131,073, 307,200, and for level 19 at sizes 500 to 131,073 (where the pledged size limits the window), `compress_if_eligible` output equals `zstd::stream::encode_all(&body[..], level)` |
| `offload_gzip_matches_gz_encoder_across_sizes_and_levels` | For levels 0, 1, 6, 9, 10 and the same sizes, output equals `GzEncoder::new(Vec::new(), Compression::new(level))` after `write_all` and `finish` |
| `offload_reuse_survives_size_and_level_changes_on_one_thread` | One thread runs 300 KiB, 1 KiB, 300 KiB, 1 KiB at level 3, then 1 KiB at level 9, then level 3 again; every output equals a fresh encoder's |

- Bodies alternate repetitive JSON-like text with bytes from a fixed-seed generator in the test module.
- Each call uses a fresh `HeaderMap` with `content-type: application/json`, `minimum_size: 0`, and `Accept-Encoding` naming only the backend.
- `offload_compresses_zstd_gzip_and_brotli` and `offload_respects_q_zero_token_boundaries_and_exclusions` pass unchanged.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --lib -- compression::tests)
(cd src/rs && cargo test -q -p vertebra-http --features tls,http3,compression --test it -- ingress_fastpath)
```

Measure `compression_offload/` inside the same environment with the chapter's interleaved Criterion protocol.[^benches] Primary ids: `zstd_1k`, `zstd_16k`, `gzip_1k`, `gzip_16k`. Guard: `brotli_1k` must not regress by more than its spread. Decide zstd reuse and gzip reuse separately under the root Keep rule: a helper stays only if one of its two ids improves by more than the spread and `brotli_1k` does not regress; otherwise revert that helper and keep the tests.

## Acceptance Criteria

- The three equivalence tests pass before and after the change.
- `cors_and_compression_preserve_vary_skip_incompressible_types_and_align_version_tags` passes unchanged.[^fastpath-tests]
- The commit body lists before and after values and the keep decision for zstd and gzip separately.

## Notes & Discoveries

- Below 128 KiB, `encode_all` at this `zstd` version already records the content size, so zstd shrinks its window to the body. The per-call saving is likely below the 25–100 us the research note estimated.
- `brotli` reuse is out of scope; record nothing for it except the guard number.

[^offload]: repo:src/rs/vertebra-http/src/compression.rs::CompressionOffloadConfig
[^fastpath-tests]: repo:src/rs/vertebra-http/tests/it/ingress_fastpath.rs::cors_and_compression_preserve_vary_skip_incompressible_types_and_align_version_tags
[^benches]: repo:src/rs/vertebra-http/benches/server_throughput.rs
