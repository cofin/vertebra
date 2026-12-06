---
type: Task
id: "ch09-rust-drivers:t06"
chapter_id: ch09-rust-drivers
title: "Collapse the four Postgres response loops"
description: "Extract one generic response loop shared by query, query_with_row_sink, query_with_description, and execute_cached_named_statement."
worksheet_format: compact
status: stable
state: pending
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
plan_revision: 1
plan_commit: 83450587
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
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

The four `PostgresConnection` methods repeat a 150-165 line response loop (finding 1) [^scout]. Move the loop into one private generic method and keep the four public methods as thin wrappers. Class `equivalent`. This is the row-decode hot path.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/session.rs::query_with_row_sink`
- `src/rs/vertebra-postgres/src/session.rs::query`
- `src/rs/vertebra-postgres/src/session.rs::execute_cached_named_statement`
- `src/rs/vertebra-postgres/src/session.rs::query_with_description`

## Contracts & Edge Cases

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
| Bench | `cargo bench ... --bench postgres_native` before and after | No regression beyond `make bench-check` threshold. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test query_protocol --test statement_cache --test result_contract --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- One response loop remains, generic over its hooks.
- About 450 net lines leave `session.rs`.
- `make bench-micro` and the `postgres_native` bench show no regression.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
