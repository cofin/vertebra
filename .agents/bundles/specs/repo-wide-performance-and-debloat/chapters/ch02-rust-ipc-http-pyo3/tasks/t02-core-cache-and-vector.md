---
type: Task
id: "ch02:t02"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Optimize vertebra-core SharedCache, StatementCache, and Vector hot paths"
description: "Gate CLOCK_REF_BIT fetch_or behind a read check, eliminate 856B stack zero-init via MaybeUninit, add zero-copy SharedCache::get_with, hoist l2_norm_f32(query), and remove per-token String allocations in StaticTextEmbedder."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-core/src/broker/cache/mod.rs
  - src/rs/vertebra-core/src/broker/cache/ops.rs
  - src/rs/vertebra-core/src/broker/statement_cache.rs
  - src/rs/vertebra-core/src/vector.rs
files:
  - src/rs/vertebra-core/src/broker/cache/mod.rs
  - src/rs/vertebra-core/src/broker/cache/ops.rs
  - src/rs/vertebra-core/src/broker/statement_cache.rs
  - src/rs/vertebra-core/src/vector.rs
tests:
  - src/rs/vertebra-core/src/broker/cache/tests.rs
  - src/rs/vertebra-core/src/broker/statement_cache.rs
  - src/rs/vertebra-core/src/vector.rs
estimated_loc: 320
plan_revision: 3
plan_commit: f9db7db3
commit: 3dc47472
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 02 specification and SharedCache::get_with contract"
  - id: rs-cache-ops
    resource: repo:src/rs/vertebra-core/src/broker/cache/ops.rs
    title: "SharedCache get and has_key CLOCK_REF_BIT writes and stack buffers"
  - id: rs-stmt-cache
    resource: repo:src/rs/vertebra-core/src/broker/statement_cache.rs
    title: "ShmStatementCache lookup CLOCK_REF_BIT write and stack words"
  - id: rs-vector
    resource: repo:src/rs/vertebra-core/src/vector.rs
    title: "top_k_search, VectorCache::similarity_search, and StaticTextEmbedder"
tags:
  - performance
  - rust
  - cache
  - vector
  - shm
---

# Task ch02:t02 — Optimize vertebra-core SharedCache, StatementCache, and Vector hot paths

## Objective & Scope Boundary

Eliminate multi-core cache-line write storms on `SharedCache` and `ShmStatementCache` hits, avoid 856-byte stack zero-initialization on every cache lookup, expose zero-copy `SharedCache::get_with`, and remove repeated query norm and per-token `String` allocations in `vector.rs`[^ch-spec].

Scope is limited to `broker/cache/{mod,ops}.rs`, `broker/statement_cache.rs`, and `vector.rs`. Do not touch `broker/lease/` or PyO3 bindings (`ch02:t07`).

## Bounded Read Manifest

- `../spec.md` — `SharedCache::get_with` contract and R2.2 requirements[^ch-spec].
- `src/rs/vertebra-core/src/broker/cache/ops.rs` — Inspect `SharedCache::get`, `SharedCache::has_key`, and `read_slot_snapshot` callers[^rs-cache-ops].
- `src/rs/vertebra-core/src/broker/cache/mod.rs` — Inspect slot helpers and non-breaking dead/duplicated internal helpers.
- `src/rs/vertebra-core/src/broker/statement_cache.rs` — Inspect `ShmStatementCache::lookup`[^rs-stmt-cache].
- `src/rs/vertebra-core/src/vector.rs` — Inspect `cosine_similarity_f32`, `top_k_search`, `VectorCache::similarity_search`, and `StaticTextEmbedder::embed_text_into`[^rs-vector].

## Contracts & Edge Cases

- **Read-before-`fetch_or` on `CLOCK_REF_BIT` (`src/rs/vertebra-core/src/broker/cache/ops.rs::SharedCache`, `src/rs/vertebra-core/src/broker/statement_cache.rs::ShmStatementCache::lookup`)**: In `SharedCache::get` (both inline and arena hit branches), guard `slot.clock_and_flags.fetch_or(CLOCK_REF_BIT, Ordering::Relaxed)` with `if (flags & CLOCK_REF_BIT) == 0` using the `flags` word already read inside the seqlock. Apply the same read check in `SharedCache::has_key` and in `ShmStatementCache::lookup` (checking `(dc & CLOCK_REF_BIT) == 0`)[^rs-cache-ops][^rs-stmt-cache].
- **Eliminate stack zero-init (`ops.rs`, `statement_cache.rs`)**: Replace `let mut key_words = [0u64; 16]` and `let mut val_words = [0u64; 107]` in `ops.rs` (and `let mut words = [0u64; 28]` in `statement_cache.rs`) with `[MaybeUninit<u64>; N]`. Initialize only `0..num_words` before forming the bounded `&[u8]` slice (`len <= num_words * 8`), keeping strict `// SAFETY:` invariants for initialized prefix length[^rs-cache-ops][^rs-stmt-cache].
- **Zero-copy `SharedCache::get_with` (`ops.rs`)**: Implement `pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R>` and `pub fn try_get_inline_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<Option<R>>` (returning `Some(Some(r))` on inline hit, `Some(None)` on miss/expired, and `None` when the key maps to an arena entry requiring detached read). Delegate `SharedCache::get` to `get_with(key, |b| b.to_vec())` to avoid duplicating seqlock logic[^ch-spec][^rs-cache-ops].
- **Hoisted query norm (`vector.rs`)**: Add `#[inline] pub fn cosine_similarity_with_norm_f32(a: &[f32], norm_a: f32, b: &[f32]) -> f32` computing `dot_product_f32` and `l2_norm_f32(b)` only (returning `0.0` immediately when `norm_a <= 1e-12`). Compute `query_norm = l2_norm_f32(query)` once before the row loop in `top_k_search` and `VectorCache::similarity_search`[^rs-vector].
- **Zero-alloc tokenization (`vector.rs`)**: In `StaticTextEmbedder::embed_text_into`, avoid `token.to_ascii_lowercase()` heap `String` allocation on every token. When `self.vocab.is_none()`, hash ASCII-lowercased bytes directly into FNV-1a in registers; when `self.vocab.is_some()`, lowercase ASCII tokens up to 128 bytes into a stack `[u8; 128]` buffer and probe `map.get(stack_str)` before falling back to heap `String` only for tokens > 128 bytes[^rs-vector].
- **Non-breaking cleanup (`broker/cache/mod.rs`)**: Consolidate repeated seqlock backoff and key-word comparison helpers across `broker/cache/{mod,ops}.rs` without altering public types.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| `SharedCache::get_with` & `try_get_inline_with` inline/arena/miss/expired | `broker/cache/tests.rs` | Inline returns `Some(Some(val))`, miss/expired returns `Some(None)`, arena entry returns `None` from `try_get_inline_with` and `Some(val)` from `get_with` |
| Multi-core CLOCK eviction still honors `CLOCK_REF_BIT` | `broker/cache/tests.rs` & `statement_cache.rs` | Bit starts set on insert, clears on clock hand sweep, and is re-set by `get`/`lookup` after sweep clears it |
| `top_k_search` & `VectorCache::similarity_search` cosine parity | `vector.rs` | Zero-norm query returns `0.0`; non-zero query produces bit-equivalent ranking and scores within `1e-6` |
| `StaticTextEmbedder::embed_text_into` ASCII, Unicode, long token (>128 B), and vocab lookup | `vector.rs` | Mixed-case ASCII and >128 B tokens produce identical embeddings to previous lowercase implementation |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --lib --tests -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib -- broker::cache broker::statement_cache vector --quiet
```

## Acceptance Criteria

- [ ] `SharedCache::get`/`has_key` and `ShmStatementCache::lookup` issue `fetch_or(CLOCK_REF_BIT)` only when the bit is clear.
- [ ] Stack buffers in `ops.rs` and `statement_cache.rs` use `MaybeUninit` with zero full-array zero-init on hot lookups.
- [ ] `SharedCache::get_with` and `try_get_inline_with` compile cleanly and pass inline, arena, miss, and expiry tests.
- [ ] `top_k_search` and `VectorCache::similarity_search` compute `l2_norm_f32(query)` once per search; `embed_text_into` allocates zero `String`s for ASCII tokens <= 128 bytes.
- [ ] Scoped `cargo clippy` and `cargo test` exit 0.

[^ch-spec]: `../spec.md`
[^rs-cache-ops]: `src/rs/vertebra-core/src/broker/cache/ops.rs`
[^rs-stmt-cache]: `src/rs/vertebra-core/src/broker/statement_cache.rs`
[^rs-vector]: `src/rs/vertebra-core/src/vector.rs`
