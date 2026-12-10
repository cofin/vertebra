---
type: Task
id: "ch06-performance-optimizations:t09"
chapter_id: ch06-performance-optimizations
title: "Borrow Cow paths and pre-size HeaderMap in AssetManager and use stack itoa_buf in SseHub"
description: "Defer PathBuf cloning on static cache hits by storing Cow<Path> in Target, pre-size static response HeaderMap capacities, and eliminate heap String ID allocations in SseHub.publish using stack SeqId."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/assets.rs:774-786"
  - "src/rs/vertebra-http/src/assets.rs:995-1160"
  - "src/rs/vertebra-http/src/assets.rs:1180-1267"
  - "src/rs/vertebra-http/src/sse.rs:80-131"
  - "src/rs/vertebra-http/src/sse.rs:174-244"
  - "src/rs/vertebra-http/src/sse.rs:350-376"
  - "src/rs/vertebra-http/src/sse.rs:1380-1404"
files:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/sse.rs
tests:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/sse.rs
estimated_loc: 135
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-http-assets
    resource: src/rs/vertebra-http/src/assets.rs
    title: "Rust static asset manager and cache lookup"
  - id: src-http-sse
    resource: src/rs/vertebra-http/src/sse.rs
    title: "Rust SSE framing and SseHub broadcast replay buffer"
tags:
  - performance
  - rust
  - static-assets
  - sse
completed_at: 2026-12-10T00:47:31Z
blocked_reason: null
---

# Task t09: Borrow `Cow` Paths and Pre-Size `HeaderMap` in `AssetManager` and Use Stack `itoa_buf` in `SseHub`

## Objective & Scope Boundary

Remove per-hit `PathBuf` clones and `HeaderMap` reallocations in `src/rs/vertebra-http/src/assets.rs` [^src-http-assets] and eliminate heap `String` allocations for auto-sequenced SSE event IDs in `src/rs/vertebra-http/src/sse.rs` [^src-http-sse] (`perf-12`, `REQ-18`). Preserve all `ch03` protected-metadata checks (`tauri.conf.json`, `.vertebra/`) and `exclude_prefixes` behavior in `assets.rs`.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/assets.rs:774-786`: Inspect `Target<'a>` fields.
- `src/rs/vertebra-http/src/assets.rs:995-1160`: Inspect `serve_static_representation` 304/HEAD/cache-hit/blocking-read paths and `respond` header construction.
- `src/rs/vertebra-http/src/assets.rs:1180-1267`: Inspect `select_indexed` (where `chosen.path.clone()` and `asset.path.clone()` run) and `select_live`.
- `src/rs/vertebra-http/src/sse.rs:80-131`: Inspect `SseEvent.encode_into` and `SseEvent.encode`.
- `src/rs/vertebra-http/src/sse.rs:174-244`: Inspect `SseTopicBuffer` entry storage and `replay_since`.
- `src/rs/vertebra-http/src/sse.rs:350-376`: Inspect `SseHub.publish` sequence ID generation.
- `src/rs/vertebra-http/src/sse.rs:1380-1404`: Inspect `SeqId` and `itoa_buf`.

## Symbol & Signature Contracts

Update `src/rs/vertebra-http/src/assets.rs` [^src-http-assets]:

- Change `Target<'a>.read_path` from `PathBuf` to `Cow<'a, Path>` (imported from `std.borrow.Cow`).
- In `AssetManager.select_indexed`:
  - Borrow `Cow.Borrowed(chosen.path.as_path())` for sidecars and `Cow.Borrowed(asset.path.as_path())` for base assets instead of cloning `PathBuf` on every request.
- In `AssetManager.select_live`:
  - Store `Cow.Owned(read_path)` for live filesystem hits.
- In `AssetManager.serve_static_representation`:
  - 304 Not Modified, `head_only`, and in-memory cached body hits (`asset.body_slot(sidecar).get()`) never materialize an owned `PathBuf`.
  - On cache miss before `tokio.task.spawn_blocking`, materialize `let read_path = target.read_path.clone().into_owned();` (or extract into owned `PathBuf` once and reuse for `AssetBody.File` if streaming fallback is taken, avoiding a second `PathBuf` clone on lines 1094 and 1099).
  - Pre-size `HeaderMap.with_capacity(4)` on the 304 Not Modified response (line 1001) and `HeaderMap.with_capacity(8)` in `AssetManager.respond` (line 1120).

Update `src/rs/vertebra-http/src/sse.rs` [^src-http-sse]:

- Add `#[derive(Debug, Clone, Copy)]` to `SeqId` (stack `[u8; 20]` + `start: usize`).
- Add `#[derive(Debug)] enum EventId { Seq(SeqId), Custom(String) }` with `fn as_str(&self) -> &str` returning `seq.as_str()` or `s.as_str()`.
- Store `VecDeque<(EventId, Bytes)>` inside `SseTopicBuffer`, updating `push`, `push_encoded(&mut self, id: EventId, encoded: Bytes)`, and `replay_since` to compare `id.as_str() == target.as_ref()`.
- Add `fn encode_with_id(&self, override_id: Option<&str>) -> Bytes` on `SseEvent` (called by `SseEvent.encode` with `None`), so `SseEvent.encode_into_with_id` writes `override_id.or(self.id.as_deref())` directly into `BytesMut` without mutating `event.id` or allocating a `String`.
- In `SseHub.publish(&self, topic: &str, event: SseEvent) -> Bytes`:
  - When `event.id` is `None`, compute `seq` via `channel.next_seq.fetch_add(1, Ordering.Relaxed)` and `seq_id = itoa_buf(seq)`, encode directly via `event.encode_with_id(Some(seq_id.as_str()))`, and store `EventId.Seq(seq_id)` in the replay ring with zero heap `String` allocations.
  - When `event.id` is `Some(ref id)`, encode via `event.encode()` and store `EventId.Custom(sanitize_header_field(id).into_owned())` in the replay ring.

## Edge Cases & Error Semantics

- **Large file streaming after blocking open**: When `opened.body` is `None` in `serve_static_representation`, `AssetBody.File` needs an owned `PathBuf`. Move `read_path` back out of `spawn_blocking` (or clone only on the uncached streaming branch) so cache hits stay allocation-free.
- **SSE explicit vs auto-generated IDs**: Explicit `event.id` containing `\r`, `\n`, or `\0` must still be sanitized identically both on the wire and in `SseTopicBuffer.replay_since`. Auto-generated sequence IDs (`1`, `2`, ..., `u64.MAX`) are pure ASCII digits and match `Last-Event-ID` replay lookups identically.
- **Topic eviction fallback**: When `get_or_create_topic` returns `None` (max active topics reached), `SseHub.publish` still returns `event.encode()` cleanly.

## Public-Seam Test Blueprint

Update inline `#[cfg(test)]` suites in `src/rs/vertebra-http/src/assets.rs` and `src/rs/vertebra-http/src/sse.rs`:

- In `assets.rs`: verify indexed requests return `Cow.Borrowed` in `Target.read_path` for both base and precompressed sidecar assets. Also verify 304, HEAD, cached body, Range, and streaming responses return exact headers while `tauri.conf.json` and `.vertebra/` remain blocked.
- In `sse.rs`: verify `SseHub.publish` without explicit ID emits monotonic `id: 1`, `id: 2`, ... frames byte-for-byte identical to before, supports `Last-Event-ID` replay against `EventId.Seq` entries (including large `u64` values via `itoa_buf`), and preserves CRLF sanitization for custom IDs.

## Verification

Run targeted `vertebra-http` unit tests and Clippy:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http assets -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http sse -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression,gcp -- -D warnings
```

## Acceptance Criteria

- [ ] `Target<'a>.read_path` borrows `&'a Path` via `Cow.Borrowed` on indexed static hits with zero `PathBuf` clones on cache hits, HEAD, and 304 responses.
- [ ] Static response `HeaderMap` instances are pre-sized (`with_capacity(4)` / `with_capacity(8)`).
- [ ] `SseHub.publish` formats auto-numbered IDs via stack `itoa_buf` and stores `EventId.Seq` in `SseTopicBuffer` with zero heap `String` allocations.
- [ ] Targeted `cargo test -p vertebra-http` and `cargo clippy` pass with zero warnings.

## Notes & Discoveries

- `SeqId` and `itoa_buf` already exist in `src/rs/vertebra-http/src/sse.rs:1380-1403` and are reused directly for `SseHub.publish`.
- `serve_static_representation` extracts `target.read_path` via `std::mem::replace(..., Cow::Borrowed(Path::new(""))).into_owned()` and returns `read_path` from `spawn_blocking` so live filesystem hits do zero `PathBuf` clones and uncached streaming fallbacks avoid a second clone.
- Targeted `cargo clippy -p vertebra-http` ran with `--features tls,http3,compression` and with default features (`--all-targets -- -D warnings`) because the `gcp` feature exists on `vertebra-py`/`vertebra-db`, not on `vertebra-http`; full workspace `make lint` was not run here (reserved for chapter verification).

[^src-http-assets]: `src/rs/vertebra-http/src/assets.rs` — Rust static asset manager and cache lookup.
[^src-http-sse]: `src/rs/vertebra-http/src/sse.rs` — Rust SSE framing and SseHub broadcast replay buffer.
