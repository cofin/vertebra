---
type: Task
id: "perf-headroom:ch09:t08"
chapter_id: ch09-rust-removals
title: One compression implementation in vertebra-http
description: Port the integration test of compress_response_body to CompressionOffloadConfig::compress_if_eligible, then delete compress_response_body, CompressionConfig, and negotiate_response_codec.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
files:
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
tests:
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
estimated_loc: 90
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-compression
    resource: repo:src/rs/vertebra-http/src/compression.rs::compress_response_body
    title: "Second compression implementation"
  - id: http-compression-it
    resource: repo:src/rs/vertebra-http/tests/it/assets_and_observability.rs
    title: "Its only caller, an integration test"
tags: [cleanup, http, compression]
---

# ch09:t08 — One Compression Implementation in vertebra-http

## Objective & Scope Boundary

`compress_response_body`, `CompressionConfig`, and `negotiate_response_codec` form a second compressor that only one integration test calls (R9.5).[^http-compression] Production compresses through `CompressionOffloadConfig::compress_if_eligible`, which ch06 rewrites for compressor reuse.

This task ports the test to the offload API and deletes the second implementation. It does not touch `compress_if_eligible`, `negotiate_response_codec_for`, `ResponseCodec`, `is_compressible_content_type`, `weaken_strong_etag`, or the per-thread encoder helpers ch06 adds.

## Bounded Read Manifest

- `compression.rs`: `ResponseCodec`, `CompressionConfig`, `impl Default for CompressionConfig`, `negotiate_response_codec`, `negotiate_response_codec_for`, `compress_response_body`, `CompressionOffloadConfig`.
- `tests/it/assets_and_observability.rs`: the `use vertebra_http::compression::...` line and test `response_compression_negotiation_and_threshold`.[^http-compression-it]

## Contracts & Edge Cases

Remove `CompressionConfig` with its `Default` impl, `negotiate_response_codec`, and `compress_response_body`. Keep `use std::io::Write` only if the offload code still writes through it after ch06.

Removal search, per the chapter spec pattern, for `compress_response_body` and `negotiate_response_codec`. Also run `grep -rn 'compression::CompressionConfig\|compression::{' src/rs tools docs` to separate the Rust type from the public Python `CompressionConfig`, which stays and is unrelated. After the edit, no Rust hit remains.

Behaviour that only the removed function had: choosing among zstd, brotli, and gzip by `q` value. The offload compresses with its one configured backend, so the ported test checks negotiation against that backend.

## Test Matrix

Rewrite `response_compression_negotiation_and_threshold` in place, importing `CompressionBackend` and `CompressionOffloadConfig`:

| Step | Assertion |
| --- | --- |
| `cfg = CompressionOffloadConfig { backend: CompressionBackend::Zstd, minimum_size: 16, ..Default::default() }`; body `b"tiny"`, `content-type: text/plain`, accept `"zstd, br, gzip"` | Body returned unchanged; no `content-encoding` header. |
| The existing `payload` byte string, `content-type: application/json`, accept `"gzip, zstd;q=1.0, br;q=0.9"` | `content-encoding` is `zstd`; `zstd::stream::decode_all` of the output equals the payload. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-http --all-targets --features tls,compression -- -D warnings)
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo test -q -p vertebra-http --features tls,compression --lib -- compression:: \
    && cargo test -q -p vertebra-http --features tls,compression --test it -- assets_and_observability::
)
```

No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- `compression.rs` exports one compressor entry point, `CompressionOffloadConfig::compress_if_eligible`.

[^http-compression]: repo:src/rs/vertebra-http/src/compression.rs::compress_response_body
[^http-compression-it]: repo:src/rs/vertebra-http/tests/it/assets_and_observability.rs
