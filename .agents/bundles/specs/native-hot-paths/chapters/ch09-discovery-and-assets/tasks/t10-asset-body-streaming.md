---
type: Task
id: native-hot-paths:ch09:t10
chapter_id: ch09-discovery-and-assets
title: Streamed and cached asset bodies
description: Stream large asset bodies from disk, cache small fingerprinted bodies within a byte budget, and stop opening files for HEAD and 304 replies.
status: draft
state: in_progress
priority: high
verification_strategy: unit-test
worksheet_format: full
depends_on: ["native-hot-paths:ch09:t02", "native-hot-paths:ch09:t09"]
read_set:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/body.rs
  - src/rs/vertebra-http/src/dev_proxy.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - src/rs/vertebra-http/tests/it/streaming_body.rs
files:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/dev_proxy.rs
tests:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
estimated_loc: 280
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10 item 6
tags: [assets, http-ingress, streaming]
---
# t10 — Streamed and cached asset bodies

## Objective & Scope Boundary

Every 200 reads the whole file into memory, including multi-megabyte wasm, and HEAD reads it only to drop it. [^research] After this task large bodies stream in fixed frames, small fingerprinted bodies come from a bounded cache, and HEAD opens no file. The task changes the internal response type of `assets.rs` and its two consumers.

## Bounded Read Manifest

- `assets.rs` after t09: `StaticAssetResponse`, `serve_static_representation`, `IndexedAsset`, the range branch.
- `response.rs::static_asset_response` and `body.rs` (`ResponseBody`, `full_body`, `stream_body`, `FrameReceiver`).
- `dev_proxy.rs`: every construction of `StaticAssetResponse`.
- `tests/it/streaming_body.rs`: how streamed bodies are collected in tests.

## Symbol & Signature Contracts

`assets.rs`:

```rust
pub(crate) enum AssetBody {
    Empty,
    Bytes(Bytes),
    File { path: PathBuf, start: u64, len: u64 },
}

pub(crate) struct StaticAssetResponse {
    pub response: Response<AssetBody>,
    pub mime: &'static str,
}

pub(crate) const STREAM_THRESHOLD_BYTES: u64 = 256 * 1024;
pub(crate) const STREAM_FRAME_BYTES: usize = 64 * 1024;

pub struct StaticAssetServeConfig {
    // existing fields
    pub body_cache_bytes: usize,       // default 64 * 1024 * 1024
    pub body_cache_file_bytes: u64,    // default 1024 * 1024
}

pub(crate) async fn stream_file(path: PathBuf, start: u64, len: u64) -> ResponseBody;
```

`serve_static_representation` takes one more argument, `head_only: bool`, passed by both call sites in `response.rs` as `parts.method == Method::HEAD`.

Body selection for 200 and 206, after t09's lookup:

| Condition | Body |
| --- | --- |
| `head_only` | `Empty`, with `Content-Length` set from metadata |
| Indexed entry or sidecar holds a cached body | `Bytes` clone |
| Indexed, 200, fingerprinted or `index.html`, length at most `body_cache_file_bytes`, budget reserved | Read once, store, `Bytes` |
| Length or range length above `STREAM_THRESHOLD_BYTES` | `File` |
| Otherwise | One read into `Bytes` |

Cache storage: `IndexedAsset` and `IndexedSidecar` each gain `body: OnceLock<Bytes>`. `AssetIndex` gains `cache_remaining: AtomicUsize`, initialized from `body_cache_bytes`. A reservation uses `fetch_update` and fails without blocking when the budget is short. When t09's in-place change detection fires for an entry with a cached body, the response uses the fresh read and the entry is marked uncacheable through an `AtomicBool`; its old bytes are no longer served.

Every response that carries a body sets `Content-Length` explicitly.

`stream_file` opens the file with `tokio::fs::File`, seeks to `start`, and sends frames of at most `STREAM_FRAME_BYTES` through a `tokio::sync::mpsc` channel of depth 4 wrapped by `stream_body`. It stops after `len` bytes. On a read error it drops the sender, so the connection closes short of `Content-Length`.

`response.rs::static_asset_response` maps the body: `Empty` to `full_body(Bytes::new())`, `Bytes` to `full_body`, `File` to `stream_file(...).await`. The function becomes `async`. Its `Method::HEAD` body swap is removed because `head_only` already yields `Empty`.

`dev_proxy.rs` wraps its collected bytes in `AssetBody::Bytes`.

Public wrappers `serve_static` and `serve_static_request` keep returning `Response<Full<Bytes>>`. They read a `File` body fully before returning.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `Range: bytes=0-1023` on a 2 GiB file | 206 with a 1 KiB `Bytes` body; no large allocation |
| `Range` spanning more than 256 KiB | 206 streamed from `start` |
| Precompressed sidecar chosen | The sidecar's own cache slot and length apply |
| `body_cache_bytes` is 0 | Nothing is cached |
| Budget exhausted | Later eligible files are read per request or streamed |
| Two requests race to fill one cache slot | Both read; `OnceLock` keeps one copy; the budget is charged once |
| File shrinks while streaming | The stream ends early and the connection closes |
| Client disconnects mid-stream | The send fails and the task exits |
| Live mode | No cache; the threshold and HEAD rules apply |
| 304 | `Empty`; no file open |

## Public-Seam Test Blueprint

Unit tests in `assets.rs`:

- `head_request_opens_no_file`: after startup indexing, remove the file; HEAD still returns 200 with the indexed `Content-Length`.
- `fingerprinted_body_is_cached_once`: two GETs return bodies sharing one allocation (`Bytes::as_ptr` equality); the remaining budget drops by the file length once.
- `budget_limits_cached_bytes`: with `body_cache_bytes` below the second file's size, the second file is served and not cached.
- `large_body_streams_in_frames`: a 1 MiB non-fingerprinted file yields a `File` body.
- `large_range_streams_from_offset`.
- `cached_body_is_dropped_after_in_place_replace`.

Dispatch tests in `response.rs`, collecting the body with `read_http_body`:

- `streamed_asset_body_matches_file_and_content_length`: a 1 MiB wasm file arrives byte-identical with `content-length` equal to its size.
- `head_on_large_asset_has_headers_and_empty_body`.
- The existing isolation tests pass.

`tests/it/assets_and_observability.rs` passes unchanged through the public wrappers.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib -- assets response::tests dev_proxy
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it assets_and_observability
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench static_serving -- --warm-up-time 1 --measurement-time 3 asset_
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings)
```

## Acceptance Criteria

- All listed tests pass.
- `asset_wasm_head` median is at most 5 percent of the t01 baseline.
- `asset_fingerprinted_200` median is at most 25 percent of the t01 baseline, because the body comes from the cache.
- Peak resident memory while serving 16 concurrent `asset_wasm_200` requests grows by less than 4 MiB over idle, against about 64 MiB before. Measure with the command below against `vtb run` and record both values here.

```bash
oha -n 400 -c 16 http://127.0.0.1:8000/module.wasm & sleep 1; ps -o rss= -p "$(pgrep -f vertebra-server | head -1)"; wait
```

| Scenario id | t01 baseline | After t09 | After t10 |
| --- | --- | --- | --- |
| `asset_fingerprinted_200` | from t01 | from t09 | recorded at execution |
| `asset_wasm_200` | from t01 | from t09 | recorded at execution |
| `asset_wasm_head` | from t01 | from t09 | recorded at execution |

## Notes & Discoveries

- `ResponseBody` is `Either<Full<Bytes>, FrameReceiver>`, so streaming needs no new body type.
- ch06 and ch08 also edit `response.rs`. This task touches `static_asset_response` and its two call sites.

- Done: `AssetBody`, `StaticAssetResponse { response: Response<AssetBody>, mime }`, `STREAM_THRESHOLD_BYTES`, `STREAM_FRAME_BYTES`, `body_cache_bytes`, `body_cache_file_bytes`, the `head_only` argument at both `response.rs` call sites, `stream_file`, the per-entry and per-sidecar `OnceLock<Bytes>` slots, the `cache_remaining` budget with refund on a lost `OnceLock` race, explicit `Content-Length` on every response, and `AssetBody::Bytes` in `dev_proxy.rs`. The public wrappers read a `File` body fully (`StaticAssetResponse::into_full`).
- Design change: only fingerprinted files are cached, not `index.html`. A cached body is served with no filesystem call, so a cached `index.html` replaced in place would be served stale until restart, which breaks the t09 rule that an in-place replacement is detected on the next read. `index.html` is read per request; with the precomputed headers `spa_navigation` still drops to about 25 percent of t01.
- Design change: `stream_file` is a plain function returning `ResponseBody`, and `static_asset_response` stays sync. `stream_file` reads up to 1 MiB per `spawn_blocking` hop (`STREAM_READ_BYTES`) and slices 64 KiB frames from that buffer with `Bytes::slice`. A first version read each 64 KiB frame through `tokio::fs::File` and measured 1.96 ms for `asset_wasm_200`; the 1 MiB hop measures 0.96 ms against a t01 range of 0.52 to 1.14 ms, with no 4 MiB allocation per request.
- Design change: `static_asset_response` keeps a `Method::HEAD` guard that maps any body to empty, because the dev proxy path does not pass `head_only`.
- `replaced: AtomicBool` on `IndexedAsset` is the uncacheable flag; it is set whenever a read finds length or mtime changed. A cached body is served without opening the file, so the change is detected by the next uncached read of that entry (a range request or a sidecar miss); `cached_body_is_dropped_after_in_place_replace` covers that sequence.
- Verified: the six assets tests and two response tests in the blueprint pass with the commands listed in the t09 note; `tests/it/assets_and_observability.rs` passes unchanged.

| Scenario id | t01 baseline | After t10, run 1 | After t10, run 2 |
| --- | --- | --- | --- |
| `asset_fingerprinted_200` | 159.09 / 183.56 µs | 1.5490 µs | 2.2613 µs |
| `asset_wasm_200` | 1.1446 ms / 524.66 µs | 1.9608 ms (64 KiB hops) | 960.48 µs |
| `asset_wasm_head` | 605.08 / 698.06 µs | 1.2641 µs | 1.4235 µs |

Load average 46 at the start of run 1 and 26 at the start of run 2. `asset_wasm_head` is 0.2 percent and `asset_fingerprinted_200` about 1 percent of t01, both met.

- Peak RSS under `oha -n 400 -c 16 --no-tui` on a 4 MiB `module.wasm` from an isolated frontend directory (`App(cross_origin_isolation="require-corp")`, `dist/` in the working directory), debug `vertebra-server` linked to the venv Python, RSS sampled every 50 ms, load average 33 to 36:

  | Read per blocking hop | Run | Idle RSS | Peak RSS | Growth | Requests/s |
  | --- | --- | --- | --- | --- | --- |
  | 1 MiB (shipped) | 1 | 126,960 KiB | 149,216 KiB | 21.7 MiB | 892 |
  | 1 MiB (shipped) | 2 | 149,216 KiB | 149,952 KiB | 0.7 MiB | 844 |
  | 1 MiB (shipped) | 3 | 149,952 KiB | 154,192 KiB | 4.1 MiB | 723 |
  | 256 KiB (trial) | 1 | 125,200 KiB | 167,104 KiB | 40.9 MiB | 843 |
  | 256 KiB (trial) | 2 | 171,120 KiB | 175,664 KiB | 4.4 MiB | 912 |
  | 256 KiB (trial) | 3 | 175,680 KiB | 180,208 KiB | 4.4 MiB | 810 |

  The first burst after startup grows 22 MiB, above the 4 MiB target; later bursts grow 0.7 to 4.4 MiB. A smaller hop did not lower the first burst, so the growth is not the per-stream read buffer (16 streams x 1 MiB); it matches per-thread allocator heaps and stacks of the blocking threads created on the first burst, which stay resident. The 1 MiB hop stays. No before number exists: the `dd43135e` binary was not rebuilt against the venv Python, and its design read the whole 4 MiB file per request (16 x 4 MiB in flight).

- Remaining: the first burst after startup grows RSS by 22 MiB against the 4 MiB bound, measured on a debug build. Re-measure with a release `vertebra-server` linked to the venv Python, including a `dd43135e` before run, and record it here. The streaming code is in `766d0986`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
