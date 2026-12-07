---
type: Task
id: "ch09-rust-drivers:t06"
chapter_id: ch09-rust-drivers
title: "Collapse the four Postgres response loops"
description: "Extract one generic response loop shared by query, query_with_row_sink, query_with_description, and execute_cached_named_statement, and cache codec_ctx: Arc<CodecContext> on PostgresConnection."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t04"
read_set:
  - "src/rs/vertebra-postgres/src/session.rs::query_with_row_sink"
  - "src/rs/vertebra-postgres/src/session.rs::query"
  - "src/rs/vertebra-postgres/src/session.rs::execute_cached_named_statement"
  - "src/rs/vertebra-postgres/src/session.rs::query_with_description"
files:
  - "src/rs/vertebra-postgres/src/session.rs"
tests:
  - "src/rs/vertebra-postgres/tests/query_protocol.rs"
  - "src/rs/vertebra-postgres/tests/statement_cache.rs"
  - "src/rs/vertebra-postgres/tests/result_contract.rs"
estimated_loc: 450
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 0fe78577
last_verified_commit: 19dc7258
verification_evidence: "drive_extended_response_loop + cached Arc<CodecContext> + 65 postgres tests"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - postgres
  - hot-path
  - duplication
---

# Collapse the four Postgres response loops

## Objective & Scope Boundary

The four `PostgresConnection` methods repeat a 150-165 line response loop (finding 1) [^scout], and 26 hot query/pipeline/portal/copy sites rebuild `CodecContext` with 3 `HashMap` lookups and 3 `String` allocations per call. Move the loop into one private generic method, keep the four public methods as thin wrappers, and cache `codec_ctx: Arc<CodecContext>` on `PostgresConnection`. Class `equivalent`. This is the row-decode hot path.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/session.rs::query_with_row_sink`
- `src/rs/vertebra-postgres/src/session.rs::query`
- `src/rs/vertebra-postgres/src/session.rs::execute_cached_named_statement`
- `src/rs/vertebra-postgres/src/session.rs::query_with_description`

## Contracts & Edge Cases

- **P0 optimization (`CodecContext` cache):** store `codec_ctx: Arc<CodecContext>` on `PostgresConnection` and refresh it only when `ParameterStatus` updates `DateStyle`, `IntervalStyle`, or `TimeZone`. Reuse the cached `Arc<CodecContext>` across all 26 hot query, pipeline, portal, and copy call sites instead of running 3 `HashMap` lookups + 3 `String` allocations on every call.
- Diff the four loops first and list each difference (row sink, description capture, statement-cache update) in the commit message.
- The shared method takes the varying parts as generic parameters (`F: FnMut(...)` or a private trait with one impl per caller). No `&mut dyn`, no `Box<dyn>`.
- Public signatures of `query`, `query_with_row_sink`, and `query_with_description` stay byte-identical.
- Error order, `close_on_err` calls, and `ReadyForQuery` handling stay identical in every path.
- If one loop differs in control flow beyond a hook, leave it inline and record why in the commit message.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Query paths | `--test query_protocol --test result_contract` | Pass unchanged. |
| Cached statements | `--test statement_cache` | Pass unchanged. |
| ParameterStatus refresh | `DateStyle`/`IntervalStyle`/`TimeZone` update | Cached `codec_ctx` updates immediately for subsequent decodes. |
| Real Criterion bench | `cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-postgres --bench postgres_native` before and after | No regression (do NOT use test-mode `make postgres-bench-check` as the perf gate). |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test query_protocol --test statement_cache --test result_contract --quiet
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-postgres --bench postgres_native
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- One response loop remains, generic over its hooks.
- `PostgresConnection` caches `codec_ctx: Arc<CodecContext>` refreshed only on `DateStyle`/`IntervalStyle`/`TimeZone` `ParameterStatus` messages.
- About 450 net lines leave `session.rs`.
- Real `cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-postgres --bench postgres_native` (before and after) shows no regression.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
