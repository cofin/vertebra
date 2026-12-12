---
type: Spec
parent_flow: perf-headroom
chapter_id: ch11-release-profile
title: Release Profile
description: Measure thin against full link-time optimization on release throughput and build cost, then make the workspace release profile, review check PERF-09, and the workflow chapter state the chosen values.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch09-rust-removals]
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/perf-headroom/spec.md
    title: "Requirement R11.2, Measurement, Keep, and Environment rules"
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace [profile.release]"
  - id: checklist
    resource: repo:.agents/skills/review-core/references/checklist.md
    title: "Review check PERF-09"
  - id: workflow
    resource: repo:.agents/bundles/knowledge/workflow.md
    title: "Reusable Actions & Profiles bullet"
  - id: makefile
    resource: repo:Makefile
    title: "build, bench, bench-ft, build-pgo, and rs-bench targets"
  - id: bench-workflow
    resource: repo:.github/workflows/benchmark.yml
    title: "Benchmark job: make build under a 90-minute timeout"
  - id: release-workflow
    resource: repo:.github/workflows/release.yaml
    title: "Release wheel matrix built by maturin and build_server_binary.py"
  - id: release-binaries
    resource: repo:.github/workflows/release-binaries.yml
    title: "Release server binaries built with cargo --release"
  - id: server-binary
    resource: repo:tools/scripts/build_server_binary.py::ServerBinaryBuilder
    title: "Server binary build defaults to the release profile"
  - id: rust-pgo
    resource: repo:tools/pgo/rust_pgo.py::_server_cargo_command
    title: "PGO builds with cargo build --release"
  - id: find-server
    resource: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
    title: "Server binary lookup: VERTEBRA_SERVER_BINARY, then CARGO_TARGET_DIR"
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Ranked findings, item 9: release profile"
tags: [performance, build, release-profile, lto, benchmarks]
---

# Release Profile

<!-- truth: start -->
- `[profile.release]` in `src/rs/Cargo.toml` sets `lto = "thin"` and `codegen-units = 4`; review check PERF-09 requires `lto = true` and `codegen-units = 1`.
- Commit `8853cac0c` (#152) made that change inside a CI caching pull request that lists it under "fast Cargo build profiles" and gives no measurement or runner limit.
- Release wheels, release binaries, `make build`, `make bench`, `make bench-ft`, `make build-pgo`, and every `cargo bench` build use this profile.
- Both tasks are ordinary worksheets run by `/flow:implement` in order; every outcome is specified in advance.
- t01 builds both profiles from one commit in two extra worktrees, never in the shared `.venv`, and writes the numbers to `research/release-profile-lto.md`.
- Full LTO returns only for a median gain of 2% or more on `hello` or `json` on `vtb-embedded-native` or `vtb-shm-native-4w`, with no regression, within the release runners' time and memory limits (R11.2).
- Criterion results guard against regression only; they cannot select full LTO.
- t02 reads the note's Decision section and applies exactly one fully specified branch: Outcome A (full LTO in `src/rs/Cargo.toml` and `workflow.md`) or Outcome B (thin LTO kept, PERF-09 corrected).
- Every quiet-host check follows chapter 1's Quiet-Host Rule.
- `workflow.md` states profile values only; measurement figures stay in the research note and commit bodies.
- No task adds a test or lint that asserts profile values; agreement is checked by reading and by `make review-check`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

The release profile and its review check disagree, and nobody has measured what the difference costs or buys.[^workspace-cargo][^checklist]
The workflow chapter documents the thin values.[^workflow]

Commit `8853cac0c` (2026-11-22, pull request #152) added `[profile.ci]` and changed `[profile.release]` from `lto = true`, `codegen-units = 1` to `lto = "thin"`, `codegen-units = 4`.
The commit message and pull request body list the change among "fast Cargo build profiles" and give no throughput number, memory figure, or runner limit.
The motive was build time, so this chapter records build time and peak memory beside throughput.[^headroom]

Builds that read `[profile.release]`:

| Build | How it selects the profile |
| --- | --- |
| Release wheels | `release.yaml` runs cibuildwheel; maturin builds release, and `build_server_binary.py build` defaults to `--profile release`[^release-workflow][^server-binary] |
| Release binaries | `release-binaries.yml` runs `cargo build --release`[^release-binaries] |
| `make build`, `make bench`, benchmark workflow | `cargo build --release` and `maturin develop -r`[^makefile][^bench-workflow] |
| `make bench-ft` | `cargo build --release --target-dir src/rs/target-ft`[^makefile] |
| `make build-pgo` | `cargo build --release` with injected `RUSTFLAGS`[^rust-pgo] |
| `make rs-bench`, Criterion | The `bench` profile inherits `release` |

`[profile.ci]` is removed by ch09 (R9.6); this chapter neither reads nor writes it.

## 2. Requirements, Concrete Contracts & Architecture

| ID | Requirement | Tasks |
| --- | --- | --- |
| R11.1 | A measurement compares `lto = "thin"`, `codegen-units = 4` with `lto = true`, `codegen-units = 1` on throughput and build time. | t01 |
| R11.2 | The profile, review check PERF-09, and the workflow chapter state the same values. Full link-time optimisation returns only for a median gain of 2% or more with no regression and within the release runners' time and memory limits. | t02 |

### Variants

| Variant | Profile keys | How t01 builds it |
| --- | --- | --- |
| Thin | `lto = "thin"`, `codegen-units = 4` (the manifest today) | No profile override |
| Full | `lto = true`, `codegen-units = 1` | `CARGO_PROFILE_RELEASE_LTO=true`, `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, and the same two `CARGO_PROFILE_BENCH_*` keys |

Both variants keep `opt-level = 3` and `panic = "unwind"`.
The override is an environment setting, so both variants build from byte-identical sources at one commit.

### Isolation

The root Environment rule names this chapter's exception: the two variants build outside the chapter 1 release environment, and never into the shared `.venv`.[^root-spec]
t01 builds each variant in its own detached worktree under `$LTO_ROOT`, outside the repository, with its own `.venv`, its own `CARGO_TARGET_DIR`, and its own in-tree extension files.
Each variant's environment script derives every path from `git rev-parse --show-toplevel` and refuses to load in any other worktree, or when the variant's `.venv` is a symlink (a session-start hook links `.venv` into linked worktrees, and the variant would then build into the shared environment).
Each script sets `VERTEBRA_SERVER_BINARY` to its own variant's release binary, because `find_server_binary` reads that variable before `CARGO_TARGET_DIR`.[^find-server]
The primary checkout, the shared `.venv`, and this worktree's `src/rs/target` are never written; t01 ends with the chapter 1 checksum check of the shared environment.
Results go to `$LTO_ROOT/results`; only the research note enters the tree.

### Decision Rule

R11.2 sets the threshold: full link-time optimisation returns only for a median gain of 2% or more with no regression and within the release runners' time and memory limits.[^root-spec]
t01 applies this rule to its own numbers and writes the outcome to the note's Decision section; t02 reads it and applies that outcome's branch.

Definitions, over `N >= 5` kept interleaved pairs:

- A cell is one `(target, scenario, concurrency)` row from `python -m tools.benchmarks run -t vtb -s default`. Its value is `rps`; higher is better.
- A Criterion benchmark is one benchmark ID in the tracked bench targets: `spsc`, `ring_throughput`, `codec`, and `shm_transport` (`vertebra-core`); `server_throughput`, `static_serving`, and `sse_hub` (`vertebra-http`); `postgres_native` (`vertebra-postgres`). Its value is `median.point_estimate` in nanoseconds; lower is better.
- `median_thin` and `median_full` are the medians over the `N` runs of each variant.
- Spread follows the root Keep rule: the larger of the two variants' maximum minus minimum across the `N` runs, in the value's own unit.
- Gain of a cell is `median_full / median_thin - 1`.
- A deciding cell is a `hello` or `json` cell on `vtb-embedded-native` or `vtb-shm-native-4w`.

Outcome A applies when all three conditions hold. Otherwise Outcome B applies.

1. **Gain.** At least one deciding cell has a gain of 2% or more and `median_full - median_thin` greater than its spread.
2. **No regression.** No cell has `median_thin - median_full` greater than its spread, and no Criterion benchmark has `median_full - median_thin` greater than its spread.
3. **Build limits.** The full variant passes both build-limit checks in t01: peak build memory against the smallest release runner, and projected CI job time.

Criterion results enter condition 2 only. A Criterion gain cannot select Outcome A.
The pull request that made the change states build speed as its only motive and names no limit, which is why condition 3 is a hard gate.

| Outcome | `src/rs/Cargo.toml` | PERF-09 | Workflow chapter |
| --- | --- | --- | --- |
| A, full LTO | `lto = true`, `codegen-units = 1` | Unchanged; already agrees | Values change to full |
| B, thin LTO | Unchanged | Values change to thin | Unchanged; already agrees |

t02 lists all three files in `files:`, so its commit touches a declared file under either branch.

### Non-Goals / Out-of-Scope

| Item | Reason |
| --- | --- |
| Intermediate profiles such as full LTO with four codegen units | R11.1 names two variants. |
| `[profile.ci]` | ch09 removes it. |
| PGO and free-threaded measurements | Both follow whichever profile ships; ch12 measures free-threaded builds after this chapter lands. |
| Per-package LTO | Cargo does not accept `lto` in per-package profile overrides. |
| The Tauri launcher's own `[profile.release]` and its line in `packaging-and-pgo.md` | A separate manifest outside the workspace; it already uses full LTO and is documented correctly. |
| Changelog entries that mention the thin values | They record a past release. |
| Tests or lints that read profile values, dependency pins, or configuration | The root plan forbids them. |
| Measurement figures in `workflow.md` or any knowledge chapter | The root Measurement rule keeps them in the research note and commit bodies. |

### Failure Modes / Invariants

- The two variants build from the same commit; a run built from a different commit is discarded.
- Every variant run follows chapter 1's Quiet-Host Rule; a pair whose post-run process check shows a process the run did not start is discarded and repeated (t01, section 4).
- A cell or benchmark missing or reporting errors in any run is left out of the rule and listed in the note.
- `make build-pgo` reads the same profile in both phases, so it stays consistent under either outcome.
- ch12 builds its free-threaded baseline after this chapter lands, so its before and after numbers share one profile.

## 3. Documentation & OKF Knowledge Plan

`[0/3 files documented]`

| File | Change | Task |
| --- | --- | --- |
| `.agents/bundles/specs/perf-headroom/research/release-profile-lto.md` | New research note with every number and the decision | t01 |
| `.agents/bundles/knowledge/workflow.md` | `[profile.release]` values change to full (Outcome A only); rebases on ch09's edit of the same bullet | t02 |
| `.agents/skills/review-core/references/checklist.md` | PERF-09 values change to thin (Outcome B only) | t02 |

No `docs/` page names the release profile values.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R11.1 | ch11:t01 |
| R11.2 | ch11:t02 |

## 5. Implementation Plan

t01 measures and writes the note; t02 applies the outcome the note records.

- [ ] **ch11:t01** — Measure thin and full LTO on throughput and build cost. ([t01-measure-release-profiles.md](tasks/t01-measure-release-profiles.md))
- [ ] **ch11:t02** — Apply the measured profile: full LTO in the profile and workflow chapter, or thin LTO kept and PERF-09 corrected. ([t02-apply-measured-profile.md](tasks/t02-apply-measured-profile.md))

Chapter check (under 60 seconds), from the worktree root:

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo metadata --format-version 1 --no-deps > /dev/null)
make review-check
flow okf validate
```

The release builds and benchmark runs belong to t01 only.

## 6. Current State & Remaining Plan Snapshot

- State: planned. Starts after ch09 lands, on the stack in chapter order (ch09, ch11, ch12).
- Both branches of t02 are fully specified; t01's note selects one.
- The measurement needs several quiet hours: two clean release builds and at least ten interleaved benchmark runs.

[^root-spec]: repo:.agents/bundles/specs/perf-headroom/spec.md
[^workspace-cargo]: repo:src/rs/Cargo.toml
[^checklist]: repo:.agents/skills/review-core/references/checklist.md
[^workflow]: repo:.agents/bundles/knowledge/workflow.md
[^makefile]: repo:Makefile
[^bench-workflow]: repo:.github/workflows/benchmark.yml
[^release-workflow]: repo:.github/workflows/release.yaml
[^release-binaries]: repo:.github/workflows/release-binaries.yml
[^server-binary]: repo:tools/scripts/build_server_binary.py::ServerBinaryBuilder
[^rust-pgo]: repo:tools/pgo/rust_pgo.py::_server_cargo_command
[^find-server]: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
