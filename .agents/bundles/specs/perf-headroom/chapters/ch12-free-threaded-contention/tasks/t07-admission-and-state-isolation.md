---
type: Task
id: "perf-headroom:ch12:t07"
chapter_id: ch12-free-threaded-contention
title: Cache-line isolation of admission counters and the server-state reference count
description: Wrap the admission counters in CacheLine or align ServerState to a cache line, at the sites t05 selects, and keep the change only if the free-threaded A/B run passes the chapter's decision rule.
status: stable
state: pending
priority: P3
verification_strategy: characterization
worksheet_format: full
depends_on: ["perf-headroom:ch12:t06"]
read_set:
  - src/rs/vertebra-http/src/backpressure.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-core/src/buffer.rs
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
  - .agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
files:
  - src/rs/vertebra-http/src/backpressure.rs
  - src/rs/vertebra-http/src/server.rs
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
tests:
  - src/rs/vertebra-http/src/backpressure.rs
  - src/rs/vertebra-http/src/server.rs
estimated_loc: 25
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: cache-line
    resource: repo:src/rs/vertebra-core/src/buffer.rs::CacheLine
    title: "Cache-line aligned wrapper"
  - id: metrics
    resource: repo:src/rs/vertebra-http/src/backpressure.rs::BackpressureMetrics
    title: "Admission counters"
  - id: controller
    resource: repo:src/rs/vertebra-http/src/backpressure.rs::BackpressureController
    title: "Admission controller that owns the metrics"
  - id: server-state
    resource: repo:src/rs/vertebra-http/src/server.rs::ServerState
    title: "Server state behind an Arc"
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
    title: "Environments, A/B protocol, decision rule, and Outcome Recording"
tags: [free-threading, cache-lines, backpressure]
---

# ch12:t07 — Cache-Line Isolation of Admission Counters and the Server-State Reference Count

## Objective & Scope Boundary

Cache-line isolation of admission counters and the server-state reference count, part of R12.2. Change only the sites that the note's `Layout and Contention Profile` section from t05 marks as selected. If t05 selects neither, this task changes no source file and runs no A/B: it writes its note section and `## Notes & Discoveries` as `Outcome: no site selected` with t05's evidence, and commits the note section alone, per the chapter's `Outcome Recording`.[^chapter]

Each change is a layout change only. t06's outcome is already installed; this task's `before` side includes it.

Order of work:

1. Before build: run the rebuild set (the B-GIL server line and the B-FT server line) and snapshot `before`.
2. Apply the change for each selected site, rerun every Verification line, run the rebuild set, and snapshot `after`.
3. Rerun the t05 layout print and confirm each selected field now starts on its own cache line.
4. Run the A/B and apply the Decision Rule.
5. If the rule fails, restore both files to the parent commit's code and install the `before` side.
6. Write the note section and `## Notes & Discoveries`, then commit.

## Bounded Read Manifest

- The note's `Layout and Contention Profile` section from t05, and t06's outcome.
- `src/rs/vertebra-core/src/buffer.rs` — `CacheLine` and its `cfg_attr` alignments.[^cache-line]
- For each selected site, its struct, constructor, and every field access in that file.
- Chapter spec — `Environments`, `Embedded-Interpreter Exports`, `Quiet-Host Rule`, `A/B Protocol`, `Decision Rule`, and `Outcome Recording`.[^chapter]

## Symbol & Signature Contracts

| Site | Change |
| --- | --- |
| `BackpressureController.metrics`[^controller][^metrics] | `CacheLine<BackpressureMetrics>`; accesses use `self.metrics.0` |
| `ServerState`[^server-state] | The same two `cfg_attr` alignment attributes `CacheLine` uses, so the `Arc` counts sit alone at the start of the allocation and the first fields start on the next line |

No public signature, constructor argument, `Default` behaviour, or wire byte changes. Memory grows by under 256 bytes for both sites together.

## Edge Cases & Error Semantics

- `ServerState` stays constructible through `ServerState::new` and struct literals in tests; an alignment attribute changes neither.
- Admission limits, queueing, circuit states, and the metrics snapshot values stay unchanged; existing tests cover them.
- On Apple Silicon, `CacheLine` aligns to 128 bytes; `ServerState` follows the same rule.

## Public-Seam Test Blueprint

Isolation has no new behaviour to test. The existing tests in the touched modules are the guard:

| Module | Tests |
| --- | --- |
| `backpressure` | All tests in its `tests` module, including `accepts_up_to_limit` and `priority_route_bypasses_unary_saturation_without_mutating_in_flight` |
| `server` | All tests in its `tests` module |

No test asserts a size or alignment.

## Verification

Rebuild check:

```bash
source .tmp/bench-env.sh
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Rust checks, in the E-GIL subshell from the chapter spec with these cargo commands:

```bash
cargo test -p vertebra-http --lib -q -- backpressure:: server::
cargo clippy -p vertebra-http --all-targets -q -- -D warnings
cargo fmt --all -- --check
```

Benchmark, per the chapter's A/B protocol with `<task>` = `t07`:

- Free-threaded targets `vtb-ft-native-4w,vtb-ft-native-8w`; GIL targets `vtb-embedded-native,vtb-shm-native-4w`; scenarios `hello,json`.
- Keep the change only if the Decision Rule passes with `hello` as the primary scenario.

## Acceptance Criteria

- Existing tests, Clippy, and `cargo fmt` pass.
- The note gains an `Admission and Server-State Isolation` section with the changed sites, the layout after the change, the summary rows, and the outcome; or, when t05 selected no site, the section reads `Outcome: no site selected` and no source file changes.
- The commit body states the before and after medians, the gain, the spread, and the outcome, or that no site was selected.
- No knowledge chapter changes.

## Notes & Discoveries

Write `Outcome: applied`, `Outcome: reverted`, or `Outcome: no site selected` here, followed by the summary rows and the changed sites when an A/B ran, when the task finishes.

[^cache-line]: repo:src/rs/vertebra-core/src/buffer.rs::CacheLine
[^metrics]: repo:src/rs/vertebra-http/src/backpressure.rs::BackpressureMetrics
[^controller]: repo:src/rs/vertebra-http/src/backpressure.rs::BackpressureController
[^server-state]: repo:src/rs/vertebra-http/src/server.rs::ServerState
[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
