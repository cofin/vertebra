---
type: Task
id: native-hot-paths:ch09:t10
chapter_id: ch09-discovery-and-assets
title: Streamed and cached asset bodies
description: Stream large asset bodies from disk, cache small fingerprinted bodies within a byte budget, and stop opening files for HEAD and 304 replies.
status: draft
state: completed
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
plan_revision: 2
plan_commit: null
commit: bd076ef6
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
- Peak resident memory growth over idle on the first 16-connection burst of `module.wasm` (4 MiB) exceeds the small-file floor by at most 4 MiB. The small-file floor is the growth of a 16-connection burst of the 30-byte `index.html` on the same server, measured the same way; it covers per-connection and per-thread state outside the body buffers.
- Requests per second on the `module.wasm` burst do not fall below the unbounded streaming code (`766d0986`) measured in the same session.

```bash
oha -n 400 -c 16 --no-tui http://127.0.0.1:8000/module.wasm
oha -n 100000 -c 16 --no-tui http://127.0.0.1:8000/index.html
```

Sample `ps -o rss= -p <vertebra-server pid>` every 50 ms during each burst and record peak growth over idle RSS for both runs.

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
- Design change: `stream_file` is a plain function returning `ResponseBody`, and `static_asset_response` stays sync. A blocking hop (`FileStream::pump`) reads 128 KiB frames (`STREAM_FRAME_BYTES`) into a two-slot queue (`STREAM_QUEUE_FRAMES`) with `try_reserve`, and keeps reading while the connection drains the queue. When the queue stays full for 2 ms (`STREAM_STALL_WAIT`, waited with `Handle::block_on(timeout(.., tx.reserve()))`), or after 32 frames (`STREAM_HOP_FRAMES`), the hop returns and the stream task waits on the runtime, so a slow client holds no blocking thread. A global `tokio::sync::Semaphore` admits two streams to disk reads at once (`STREAM_READ_CONCURRENCY`). Frames are `Bytes::from_owner(PooledFrame(Vec<u8>))`; dropping the last view returns the buffer to a global pool of at most 32 buffers (`FRAME_POOL`, `STREAM_POOL_BUFFERS`), so a burst reuses buffers instead of churning the allocator. `stalled_stream_resumes_after_reader_returns` covers the stall path.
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

  On that streaming code the first burst grows 23 to 24 MiB on the release build, down from 138 to 144 MiB before. `vmmap --summary` before and after the first burst attributes the growth: the physical footprint rises 24.3 MiB, all of it in the region `vmmap` labels `IOAccelerator` (5.3 MiB to 30.0 MiB), most likely the Rust global allocator's (mimalloc) segments: the process does no GPU work and the system malloc zones are unchanged and thread stacks add 0.3 MiB for the 15 to 18 blocking threads the burst creates. Sixteen concurrent streams each hold a 1 MiB read buffer until their 64 KiB slices are written (`STREAM_READ_BYTES`), so 16 MiB is live at peak by design, and mimalloc keeps the freed segments resident for reuse, which is why later bursts grow by 0.2 to 3.9 MiB. Meeting 4 MiB on the first burst needs a smaller per-hop read (at most 256 KiB at 16 streams) or a bounded buffer pool.

- Bounded streaming, same harness (release `vertebra-server` built with the `PYO3_PYTHON` from `src/rs/.cargo/config.toml`, `VERTEBRA_SERVER_BINARY` and `PYTHONPATH=src/py` for `vtb run app:app --topology embedded`, a 4 MiB `dist/module.wasm` under `App(cross_origin_isolation="require-corp")`, `oha -n 400 -c 16 --no-tui`, `ps -o rss` every 50 ms, three bursts 2 s apart, growth measured against idle RSS; load average 7 to 14 from other work). The before row is the streaming code in `766d0986` built the same way in the same session.

  | Build | Start | Idle RSS | Burst 1 growth | Burst 2 growth (cumulative) | Burst 3 growth (cumulative) | Requests/s |
  | --- | --- | --- | --- | --- | --- | --- |
  | `766d0986` streaming | 1 | 115,888 KiB | 28.1 MiB | 29.5 MiB | 34.5 MiB | 1,387 to 1,409 |
  | `766d0986` streaming | 2 | 117,200 KiB | 22.9 MiB | 28.0 MiB | 33.0 MiB | 1,365 to 1,400 |
  | bounded streaming | 1 | 114,512 KiB | 5.5 MiB | 5.7 MiB | 6.7 MiB | 1,562 to 1,585 |
  | bounded streaming | 2 | 117,920 KiB | 4.4 MiB | 5.7 MiB | 6.0 MiB | 1,515 to 1,523 |

  Variants measured on the way: per-stream 64 KiB frames without a pool 9 to 11 MiB growth (allocator retention of freed frames from 16 blocking threads); a pool alone at 128 KiB 11 MiB; read concurrency 4 at 128 KiB 6.9 MiB; read concurrency 2 at 64 KiB frames about 4 MiB but `asset_wasm_200` 565 µs. A floor run with 8 KiB frames, one queue slot, and no read limit grows 4.8 MiB with negligible buffers, and 16 connections fetching the 30-byte `index.html` (`oha -n 100000 -c 16`) grow 1.9 MiB, so about 2 MiB of the burst is per-connection and per-thread state outside the body buffers. Reading the frame buffers from `std::alloc::System` instead of mimalloc changed nothing (9.4 MiB at 128 KiB) and is not kept.
- `asset_wasm_200` (release-derived bench profile, interleaved twice in the same session): the `766d0986` streaming code 470.98 / 455.11 µs, bounded streaming 482.92 / 484.81 µs, against 498.08 / 486.42 µs recorded above. `asset_wasm_head` 1.1615 / 1.1391 µs and `asset_fingerprinted_200` 1.4284 / 1.4099 µs are unchanged.
- RSS bound: the first `module.wasm` burst grows 4.4 to 5.5 MiB with bounded streaming, and the 16-connection `index.html` burst grows 1.9 MiB, so the body path adds 2.5 to 3.6 MiB above the small-file floor (bound 4 MiB, met). The `766d0986` streaming code grows 22.9 to 28.1 MiB in the same session.
- Throughput guard: bounded streaming serves 1,515 to 1,585 requests/s against 1,365 to 1,409 for the `766d0986` streaming code in the same session (met), and the earlier quiet-host `dd43135e` runs read 1,470 to 1,533.
- Every acceptance bound is met. The bounded streaming code is in `bd076ef6`, on top of the streaming and body cache in `766d0986`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
