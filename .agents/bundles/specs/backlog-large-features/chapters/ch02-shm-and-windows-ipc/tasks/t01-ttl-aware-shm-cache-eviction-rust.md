---
type: Task
id: "ch02:t01"
chapter_id: ch02-shm-and-windows-ipc
title: "Implement TTL-first and CLOCK-aware arena eviction in SharedCache (#419)"
description: "Replace FIFO arena wraparound in SharedCache with extent-aware allocation that reclaims expired arena entries first, selects unreferenced and soonest-expiring live victims via CLOCK, and keeps evictions accurate."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/broker/cache/layout.rs:49-111"
  - "src/rs/vertebra-core/src/broker/cache/layout.rs:227-256"
  - "src/rs/vertebra-core/src/broker/cache/layout.rs:320-383"
  - "src/rs/vertebra-core/src/broker/cache/mod.rs:42-165"
  - "src/rs/vertebra-core/src/broker/cache/mod.rs:294-420"
  - "src/rs/vertebra-core/src/broker/cache/ops.rs:167-362"
  - "src/rs/vertebra-core/src/broker/cache/ops.rs:500-559"
  - "src/rs/vertebra-core/src/broker/cache/tests.rs:801-837"
files:
  - src/rs/vertebra-core/src/broker/cache/layout.rs
  - src/rs/vertebra-core/src/broker/cache/mod.rs
  - src/rs/vertebra-core/src/broker/cache/ops.rs
tests:
  - src/rs/vertebra-core/src/broker/cache/tests.rs
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: cache-layout
    resource: "repo:src/rs/vertebra-core/src/broker/cache/layout.rs::ShmCacheHeader"
    title: "ShmCacheHeader layout and slot snapshot contracts"
  - id: cache-mod
    resource: "repo:src/rs/vertebra-core/src/broker/cache/mod.rs::SharedCache"
    title: "SharedCache arena reservation and liveness checks"
  - id: cache-ops
    resource: "repo:src/rs/vertebra-core/src/broker/cache/ops.rs::SharedCache::set"
    title: "SharedCache set, add, and get arena paths"
tags:
  - cache
  - shm
  - eviction
  - rust
  - issue-419
completed_at: 2026-12-17T15:52:43Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the Rust core portion of GitHub issue `#419` in `SharedCache`. Replace blind FIFO overwrite on overflow arena wraparound (`value.len() > 856`) with TTL-first reclamation and CLOCK plus soonest-expiry victim selection so long-lived large values survive ring wraps when expired or colder large entries exist [^cache-layout] [^cache-mod] [^cache-ops].

Scope boundaries:
- Keep `ShmCacheHeader` 128-byte size and 64-byte alignment intact by placing arena synchronization fields inside `_pad2`.
- Keep lock-free `get()` reads protected by seqlock `slot.seq` verification and `XxHash3_64` payload digests.
- Python `test_cache.py` coverage lives in `ch02:t02`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/cache/layout.rs:49-111` — `ShmCacheHeader`, `ArenaEntry`, and `CacheSlotSnapshot` [^cache-layout]
- `src/rs/vertebra-core/src/broker/cache/layout.rs:227-256` — `SharedCache::inspect_existing_region_size` [^cache-layout]
- `src/rs/vertebra-core/src/broker/cache/layout.rs:320-383` — `write_arena_entry_locked` and `select_clock_victim` [^cache-layout]
- `src/rs/vertebra-core/src/broker/cache/mod.rs:42-165` — `from_region_at_offset` header initialization [^cache-mod]
- `src/rs/vertebra-core/src/broker/cache/mod.rs:294-420` — `is_arena_entry_live`, `reserve_and_write_arena`, `reserve_arena`, and `write_arena_payload` [^cache-mod]
- `src/rs/vertebra-core/src/broker/cache/ops.rs:167-362` — `get` arena read path and `set` write path [^cache-ops]
- `src/rs/vertebra-core/src/broker/cache/ops.rs:500-559` — `add` arena allocation path [^cache-ops]
- `src/rs/vertebra-core/src/broker/cache/tests.rs:801-837` — existing `1 << 40` future-ticket invariant test

## Symbol & Signature Contracts

1. **`src/rs/vertebra-core/src/broker/cache/layout.rs`**:
   - Repurpose `ShmCacheHeader::_pad2: [u8; 32]` into `arena_lock: AtomicU32`, `arena_cursor_off: AtomicU32`, `arena_alloc_seq: AtomicU64`, and `_pad2: [u8; 16]`, preserving `size_of::<ShmCacheHeader>() == 128` and `align_of::<ShmCacheHeader>() == 64`.
   - Pack `ArenaEntry.ticket` as `((alloc_seq as u64) << 32) | (byte_off as u64)` where `alloc_seq >= 1` (`arena_alloc_seq.fetch_add(1) + 1`) and `byte_off < arena_size <= 256 MiB < 2^32`.
   - Extend `CacheSlotSnapshot::Occupied` (or expose `clock_and_flags: u32`) so arena scans inspect `CLOCK_REF_BIT` without re-reading the slot.
   - Change `#[cfg(unix)]` on `SharedCache::inspect_existing_region_size` (line 227) to `#[cfg(any(unix, windows))]` so `SharedCache::open_or_create_named` compiles on Windows in `ch02:t06`.
2. **`src/rs/vertebra-core/src/broker/cache/mod.rs`**:
   - Update `is_arena_entry_live(&self, ticket: u64, val_len: usize) -> bool`: extract `byte_off = (ticket & 0xFFFF_FFFF) as u64`, `alloc_seq = ticket >> 32`, and verify `alloc_seq > 0`, `alloc_seq <= self.header().arena_alloc_seq.load(Ordering::Acquire)`, and `byte_off.saturating_add(aligned_len) <= self.arena_size as u64`. Note that synthetic `1 << 40` (`alloc_seq == 256`) still fails on single-entry segments as tested in `tests.rs`.
   - Add an RAII `ArenaLockGuard<'a>` acquiring `hdr.arena_lock` via `crate::sync::{wait_on_address_timeout, wake_one}` and releasing it on drop. Implement `reserve_and_write_arena_locked(&self, _guard: &ArenaLockGuard<'_>, value: &[u8], exclude_key_hash: Option<(u64, &[u8])>) -> Option<(ArenaEntry, u64)>` (returning `(entry, evicted_live_count)`), with `reserve_and_write_arena` acquiring the guard only for direct callers/tests:
     - Fast path: while `arena_alloc_seq` has not wrapped and `arena_cursor_off + aligned_len <= arena_size`, advance `arena_cursor_off` and write immediately.
     - Reclamation path on wrap or full arena: scan `slots[0..self.capacity]` once at timestamp `now = monotonic_now_ns()`:
       - Reclaim every expired (`expiry_ns > 0 && now >= expiry_ns`) `VAL_FLAG_ARENA` slot via seqlock CAS (`write_tombstone_locked`) and increment `hdr.expirations` (without incrementing `hdr.evictions`).
       - Treat any slot matching `exclude_key_hash` as freeable without counting an eviction (`set` overwriting the same key).
       - Compute free gaps across `[0, arena_size)` from remaining live arena `[off, off + aligned_len)` extents sorted by `off` (searching next-fit from `arena_cursor_off`, then from `0`). If a contiguous free gap `>= aligned_len` exists, allocate at its start without evicting any live entry.
       - If no contiguous gap `>= aligned_len` fits: run two-pass CLOCK + TTL-soonest victim selection over live arena entries, clearing `CLOCK_REF_BIT` on referenced entries in pass 1 and sorting candidates by `(has_clock_ref, expiry_sort_key, alloc_seq)` where `expiry_sort_key = if expiry_ns == 0 { u64::MAX } else { expiry_ns }`. Evict victims via seqlock CAS (`write_tombstone_locked`) and increment `evicted_live_count` until a contiguous gap `>= aligned_len` opens, then allocate and write payload while still holding `ArenaLockGuard`.
3. **`src/rs/vertebra-core/src/broker/cache/ops.rs`**:
   - Update `get()` arena validation (lines 185-211) to use `is_arena_entry_live(ticket, vlen)` and `(ticket & 0xFFFF_FFFF) as usize` as the arena byte offset, remove the stale `cursor_after = hdr.arena_write_cursor.load(Ordering::Acquire); cursor_after.saturating_sub(ticket) >= (self.arena_size as u64)` check at lines 205-206, and retain `seq1 == seq2` seqlock verification plus `Self::arena_payload_digest(ticket, &out) == digest`.
   - In `set()` and `add()`, when `use_arena` (`value.len() > SHM_CACHE_MAX_VALUE_BYTES`) is true, hold `ArenaLockGuard` across `reserve_and_write_arena_locked`, payload write, and target slot seqlock CAS publication into `slots[0..self.capacity]`. Pass `Some((hash, key))` in `set()` so replacing an existing key's own large payload does not count as a live eviction, and so no concurrent writer can overwrite an uncommitted reservation before publication. Add `evicted_live_count` to `hdr.evictions` alongside any inline slot eviction.

## Edge Cases & Error Semantics

- **Value larger than `arena_size - 8`**: `aligned_len >= arena_size` returns `None` immediately (resulting in `false` from `set`/`add`), unchanged from prior behavior.
- **Replacing own large value in `set(k, big2)`**: Excluding `(hash, key)` during arena free-extent calculation prevents `set` from evicting a third party or self-counting an eviction when `k` replaces its own buffer.
- **Concurrent reader safety**: Evicted arena slots are tombstoned via seqlock (`seq` bumped to next even number) with a `Release` fence before `write_arena_payload` writes into reclaimed arena bytes, so concurrent readers either fail `seq1 == seq2` or fail `arena_payload_digest(ticket, &out) == digest`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-core/src/broker/cache/tests.rs`**:
  - Verify a live long-TTL (or immortal) large value survives arena wraparound while expired large values exist, with `stats().evictions == 0` and `stats().expirations >= 1`.
  - Verify among live large values, unreferenced and closest-to-expiry entries are evicted before `get`-refreshed or longer-TTL / immortal large values.
  - Verify `stats().evictions` increments once per evicted live arena entry and does not increment on expired reclamation or key overwrite.
  - Verify `test_shm_cache_arena_slot_with_out_of_range_ticket_or_length_reads_as_absent` continues to pass unchanged.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker::cache`

## Acceptance Criteria

- Expired large values are reclaimed before evicting live large values in `SharedCache`.
- Live arena eviction prefers unreferenced and soonest-expiring entries, and `stats().evictions` remains accurate.
- `cargo fmt`, `cargo clippy`, and `vertebra-core` cache tests pass.

## Notes & Discoveries

- Packing `(alloc_seq << 32) | byte_off` into `ArenaEntry.ticket` preserves 128-byte `ShmCacheHeader` ABI layout and satisfies the existing `1 << 40` future-ticket test without adding per-slot pointers.
- `test_shm_cache_arena_read_misses_after_lapped_writer_overwrites_published_payload` in `tests.rs` was updated to check `SharedCache::unpack_arena_ticket(stalled_ticket) == (1, 0)` and digest mismatch detection, removing the obsolete `stalled_ticket == 0` and monotonic cursor-wrapping `is_arena_entry_live` assertions.
- `cargo fmt --all -- --check` failed on `src/rs/vertebra-core/src/shm.rs` due to concurrent edits from `ch02:t03`, and mutating `make lint` was not run to avoid colliding with `ch02:t03`; read-only `rustfmt --edition 2024 --check` on the four `broker/cache/` files, `cargo clippy -p vertebra-core --all-targets -- -D warnings`, and `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker::cache` all passed.
