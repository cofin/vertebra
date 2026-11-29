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

| Scenario id | t01 baseline (run 1 / run 2) | After t10 (run 1 / run 2) | Share of baseline |
| --- | --- | --- | --- |
| `asset_fingerprinted_200` | 88.576 / 88.292 µs | 1.4262 / 1.4191 µs | 1.6 percent |
| `asset_wasm_200` | 260.29 / 249.08 µs | 498.08 / 486.42 µs | 193 percent |
| `asset_wasm_head` | 258.65 / 248.76 µs | 1.1613 / 1.1550 µs | 0.45 percent |

Quiet host: release-derived bench profile, `dd43135e` worktree as the t01 baseline and the current tree, two interleaved runs, macOS arm64 M1 Max, 2026-11-29, load average 1.9 at start. `asset_wasm_head` (0.45 percent, bound 5) and `asset_fingerprinted_200` (1.6 percent, bound 25) are met. `asset_wasm_200` costs about twice the baseline: the baseline reads the 4 MiB file into one buffer, while streaming takes four 1 MiB `spawn_blocking` hops and 64 frames, and its after interval is wide (451 to 539 µs). No bound covers it.

- Peak RSS under `oha -n 400 -c 16 --no-tui` on a 4 MiB `module.wasm` from an isolated frontend directory (`App(cross_origin_isolation="require-corp")` plus a `/health` route, `dist/` in the working directory), embedded topology, release `vertebra-server` linked to the venv Python with a release `_vertebra`, RSS sampled every 50 ms, three bursts per server start with 2 s between them, two server starts per tree. Before is `dd43135e` (its own release server and extension); after is the current tree. Load average 2.3 at start, no other work running.

  | Tree | Start | Idle RSS | Burst 1 growth | Burst 2 growth | Burst 3 growth | Requests/s |
  | --- | --- | --- | --- | --- | --- | --- |
  | `dd43135e` | 1 | 120,384 KiB | 144.3 MiB | 3.9 MiB | 2.4 MiB | 1,470 to 1,516 |
  | `dd43135e` | 2 | 120,272 KiB | 137.5 MiB | 10.1 MiB | 0.6 MiB | 1,512 to 1,533 |
  | current | 1 | 115,856 KiB | 23.4 MiB | 1.8 MiB | 3.2 MiB | 1,388 to 1,405 |
  | current | 2 | 116,032 KiB | 24.4 MiB | 0.2 MiB | 1.4 MiB | 1,405 to 1,415 |

  The first burst grows 23 to 24 MiB on the release build against the 4 MiB bound (not met), down from 138 to 144 MiB before. `vmmap --summary` before and after the first burst attributes the growth: the physical footprint rises 24.3 MiB, all of it in the region `vmmap` labels `IOAccelerator` (5.3 MiB to 30.0 MiB), most likely the Rust global allocator's (mimalloc) segments: the process does no GPU work and the system malloc zones are unchanged and thread stacks add 0.3 MiB for the 15 to 18 blocking threads the burst creates. Sixteen concurrent streams each hold a 1 MiB read buffer until their 64 KiB slices are written (`STREAM_READ_BYTES`), so 16 MiB is live at peak by design, and mimalloc keeps the freed segments resident for reuse, which is why later bursts grow by 0.2 to 3.9 MiB. Meeting 4 MiB on the first burst needs a smaller per-hop read (at most 256 KiB at 16 streams) or a bounded buffer pool.

- Remaining: the first burst grows RSS by 23 to 24 MiB on a release build against the 4 MiB bound (138 to 144 MiB before). The growth is the 16 x 1 MiB in-flight read buffers retained by mimalloc. Either lower `STREAM_READ_BYTES` and re-measure `asset_wasm_200` and the burst, or restate the bound through `/flow:revise ch09-discovery-and-assets`. The streaming code is in `766d0986`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
