---
type: Task
id: "hot-path-debloat:ch04:t01"
chapter_id: ch04-rust-ts-tools-ci
title: "Consolidate Rust, TypeScript, tooling, docs, and CI"
description: "Deduplicate Rust driver PyO3 blocks, vertebra-db helpers, runtime crate duplicates, TS client helpers, benchmark/release tools, Makefile, and CI workflows."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-db/src/wire_encode.rs"
files:
  - src/rs/vertebra-db/src/wire_encode.rs
tests:
  - src/rs/vertebra-db/src/wire_encode.rs
estimated_loc: 900
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: aec9e51be
sources:
  - id: wire-encode
    resource: repo:src/rs/vertebra-db/src/wire_encode.rs
    title: "Shared database wire encoding"
tags:
  - rust
  - ci
completed_at: 2026-12-29T00:22:37Z
blocked_reason: null
---

# Consolidate Rust, TypeScript, tooling, docs, and CI

## Objective & Scope Boundary
Execute Chapter 4 after `ch02-hot-paths` merges.[^wire-encode]

## Bounded Read Manifest
- `src/rs/vertebra-db/src/wire_encode.rs`

## Contracts & Edge Cases
- All 17 native stubs, wheel boundaries, and TS exports stay unchanged; TS bundles do not grow.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Stubtest + wheels + TS | Full check | Zero drift or size regression |

## Verification
- `make dev && make lint-all && make test`

## Acceptance Criteria
- [ ] All Rust, TS, tooling, and CI consolidations pass verification.
