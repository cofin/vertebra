---
type: Task
id: "perf-headroom:ch12:t06"
chapter_id: ch12-free-threaded-contention
title: Cache-line isolation of dispatcher shards
description: Wrap the dispatcher shard mutexes that t05 selects in CacheLine, and keep the change only if the free-threaded A/B run passes the chapter's decision rule.
status: stable
state: pending
priority: P3
verification_strategy: characterization
worksheet_format: full
depends_on: ["perf-headroom:ch12:t05"]
read_set:
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-core/src/buffer.rs
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
  - .agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
files:
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
tests:
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
estimated_loc: 30
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: cache-line
    resource: repo:src/rs/vertebra-core/src/buffer.rs::CacheLine
    title: "Cache-line aligned wrapper"
  - id: bridge
    resource: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation
    title: "Embedded correlation shards"
  - id: shm
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
    title: "Shared-memory correlation shards and correlation_shard accessor"
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
    title: "Environments, A/B protocol, decision rule, and Outcome Recording"
tags: [free-threading, cache-lines, dispatcher]
---

# ch12:t06 — Cache-Line Isolation of Dispatcher Shards

## Objective & Scope Boundary

Cache-line isolation of dispatcher shards, part of R12.2. Change only the dispatcher sites that the note's `Layout and Contention Profile` section from t05 marks as selected. If t05 selects neither, this task changes no source file and runs no A/B: it writes its note section and `## Notes & Discoveries` as `Outcome: no site selected` with t05's evidence, and commits the note section alone, per the chapter's `Outcome Recording`.[^chapter]

Each change is a layout change only.

Order of work:

1. Before build: run the rebuild set (the B-GIL server line and the B-FT server line) and snapshot `before`.
2. Apply the change for each selected site, rerun every Verification line, run the rebuild set, and snapshot `after`.
3. Rerun the t05 layout print and confirm each selected shard now starts on its own cache line.
4. Run the A/B and apply the Decision Rule.
5. If the rule fails, restore both files to the parent commit's code and install the `before` side.
6. Write the note section and `## Notes & Discoveries`, then commit.

## Bounded Read Manifest

- The note's `Layout and Contention Profile` section from t05.
- `src/rs/vertebra-core/src/buffer.rs` — `CacheLine` and its `cfg_attr` alignments.[^cache-line]
- For each selected site, its struct, constructor, and every field access in that file.
- Chapter spec — `Environments`, `Embedded-Interpreter Exports`, `Quiet-Host Rule`, `A/B Protocol`, `Decision Rule`, and `Outcome Recording`.[^chapter]

## Symbol & Signature Contracts

| Site | Change |
| --- | --- |
| `BridgeCorrelation.shards`[^bridge] | `[CacheLine<Mutex<InFlightRequests>>; BRIDGE_SHARDS]`; the constructor wraps each `Mutex` in `CacheLine`; accesses use `.0` |
| `ShmDispatcher.correlation_shards`[^shm] | `[CacheLine<Mutex<InFlightRequests>>; SHM_CORRELATION_SHARDS]`; `correlation_shard` keeps returning `&Mutex<InFlightRequests>` through `.0` |

No public signature, constructor argument, `Default` behaviour, or wire byte changes. Memory grows by under 1 KiB per dispatcher.

## Edge Cases & Error Semantics

- Shard selection, capacity, and the 503 on a full table stay unchanged; existing tests cover them.
- On Apple Silicon, `CacheLine` aligns to 128 bytes.

## Public-Seam Test Blueprint

Isolation has no new behaviour to test. The existing tests in the touched modules are the guard:

| Module | Tests |
| --- | --- |
| `dispatcher::bridge` | All tests in its `tests` module, including capacity and completion |
| `dispatcher::shm` | All tests, including `dispatch_with_scratch_reuses_buffers_and_completes_single_and_mixed_shards` |

No test asserts a size or alignment.

## Verification

Rebuild check:

```bash
source .tmp/bench-env.sh
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Rust checks, in the E-GIL subshell from the chapter spec with these cargo commands:

```bash
cargo test -p vertebra-http --lib -q -- dispatcher::
cargo clippy -p vertebra-http --all-targets -q -- -D warnings
cargo fmt --all -- --check
```

Benchmark, per the chapter's A/B protocol with `<task>` = `t06`:

- Free-threaded targets `vtb-ft-native-4w,vtb-ft-native-8w`; GIL targets `vtb-shm-native-4w,vtb-shm-native-8w`; scenarios `hello,json`.
- Keep the change only if the Decision Rule passes with `hello` as the primary scenario.

## Acceptance Criteria

- Existing tests, Clippy, and `cargo fmt` pass.
- The note gains a `Dispatcher Shard Isolation` section with the changed sites, the layout after the change, the summary rows, and the outcome; or, when t05 selected no site, the section reads `Outcome: no site selected` and no source file changes.
- The commit body states the before and after medians, the gain, the spread, and the outcome, or that no site was selected.
- No knowledge chapter changes.

## Notes & Discoveries

Write `Outcome: applied`, `Outcome: reverted`, or `Outcome: no site selected` here, followed by the summary rows and the changed sites when an A/B ran, when the task finishes.

[^cache-line]: repo:src/rs/vertebra-core/src/buffer.rs::CacheLine
[^bridge]: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation
[^shm]: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
