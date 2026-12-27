---
type: Task
id: "native-event-loop:ch01:t03"
chapter_id: ch01-prototype-and-decision
title: "Run go/no-go comparison and write ADR"
description: "Compare the compiled prototype (or ch01:t01 early-exit result) against the best of uvloop and zuvloop and either promote ch02 or write a no-custom-loop ADR and remove all prototype artifacts."
status: stable
worksheet_format: compact
state: planned
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "native-event-loop:ch01:t01"
read_set:
  - ".agents/bundles/research/custom_event_loop_20261223.md"
  - ".agents/bundles/specs/native-event-loop/spec.md"
files:
  - .agents/bundles/research/custom_event_loop_20261223.md
  - .agents/bundles/knowledge/decisions/adr-012-custom-event-loop-decision.md
tests: []
estimated_loc: 80
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Research dossier and go/no-go thresholds"
tags:
  - decisions
  - adr
  - event-loop
---

# Run go/no-go comparison and write ADR

## Objective & Scope Boundary
`t02` and `t04` are only required when `t01` passes the `>= 15%` threshold. If `ch01:t01` triggered the `< 15%` early exit, skip `t02` and `t04` cleanly and record the "no custom loop" ADR directly.
Otherwise wait for `t02` and `t04` to complete. Build `vertebra-server` with `--features proto-loop` and run >= 5 repeats per cell with truncated `-o`. Compare the prototype against the best of `uvloop` and `zuvloop` (with `asyncio` and `rloop` as reference baselines) using `native-event-loop/spec.md` R3.[^research-dossier]
All three rules must pass for a "go":
- At least 15% higher throughput on at least 2 of sqlite, Redis, and Postgres at concurrency 64 on both 3.12 and 3.14t.
- No server scenario loses more than 3% throughput or more than 5% p99 latency.
- Cold-path `httpx2` and `asyncpg` complete with zero deadlocks or errors (<= 3% parity checked in `ch02` once native socket transports ship).

If run-to-run spread exceeds 3%, the result is inconclusive, not a pass.
On no-go, write `adr-012-custom-event-loop-decision.md` (or next free number), delete `src/rs/vertebra-py/src/proto_loop.rs`, revert `#[cfg(feature = "proto-loop")]` wiring in `src/rs/vertebra-py/src/lib.rs`, remove `proto-loop` from `src/rs/vertebra-py/Cargo.toml` and `src/rs/vertebra-http/Cargo.toml`, delete `src/py/tests/unit/server/test_proto_loop.py` and `tools/benchmarks/proto_loop.py`, rebuild default `_vertebra` (`uv run --no-sync maturin develop --uv`), and archive `ch02` and `ch03`.

## Bounded Read Manifest
- `.agents/bundles/research/custom_event_loop_20261223.md`
- `.agents/bundles/specs/native-event-loop/spec.md`

## Contracts & Edge Cases
- When `t01` meets or exceeds the 15% threshold, verify `t02` and `t04` are completed before running prototype benchmarks. On a sub-15% early exit, `t02` and `t04` stay skipped.
- Record raw medians and run-to-run spread for every scenario and interpreter version.
- Use `adr-012-custom-event-loop-decision.md` or the next free ADR number when written.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Go outcome | All 3 rules pass with spread <= 3% | ADR records "go"; refine `ch02-production-loop` |
| No-go / early exit | Early exit skips `t02` and `t04`, or any rule fails | ADR records "no"; any prototype artifacts (including `lib.rs` wiring) removed; `ch02` and `ch03` archived |
| Inconclusive | Spread > 3% | Re-run on quieter host before deciding |

## Verification
- `bb okf validate --strict --include-specs --workspace . --json`
- `bb design check .agents/bundles/specs/native-event-loop --vocabulary`
- `make stubtest` (after rebuilding default `_vertebra` without `--features proto-loop`)

## Acceptance Criteria
- [ ] Decision ADR cites measured release-build medians and spread.
- [ ] All prototype artifacts (`proto_loop.rs`, `src/rs/vertebra-py/src/lib.rs` feature wiring, both `Cargo.toml` features, `test_proto_loop.py`, `proto_loop.py`) are removed on no-go and default `cargo clippy -- -D warnings` is clean.
