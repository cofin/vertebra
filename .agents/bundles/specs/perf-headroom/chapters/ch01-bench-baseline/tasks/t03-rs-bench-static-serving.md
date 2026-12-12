---
type: Task
id: "perf-headroom:ch01:t03"
chapter_id: ch01-bench-baseline
title: make rs-bench runs static_serving
description: make rs-bench, and through it bench-baseline and bench-check, runs every vertebra-http Criterion benchmark, and the workflow and benchmark chapters list the set.
status: stable
state: pending
priority: P1
verification_strategy: static_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch01:t01", "perf-headroom:ch01:t02"]
read_set:
  - Makefile
  - src/rs/vertebra-http/Cargo.toml
  - src/rs/vertebra-core/Cargo.toml
  - .agents/bundles/knowledge/workflow.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
files:
  - Makefile
  - .agents/bundles/knowledge/workflow.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests:
  - src/rs/vertebra-http/benches/static_serving.rs
estimated_loc: 15
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: makefile
    resource: repo:Makefile
    title: "rs-bench, bench-baseline, and bench-check targets"
  - id: http-cargo
    resource: repo:src/rs/vertebra-http/Cargo.toml
    title: "Declared vertebra-http benchmarks"
  - id: core-cargo
    resource: repo:src/rs/vertebra-core/Cargo.toml
    title: "Declared vertebra-core benchmarks"
  - id: workflow
    resource: repo:.agents/bundles/knowledge/workflow.md
    title: "Canonical make commands"
  - id: bench-guide
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark targets table"
tags: [benchmarks, criterion, makefile]
---

# ch01:t03 — make rs-bench Runs static_serving

## Objective & Scope Boundary

Add `static_serving` to `make rs-bench` (R1.2).[^makefile] `bench-baseline` and `bench-check` both depend on `rs-bench`, so they run it too. `vertebra-http/Cargo.toml` already declares the benchmark with `harness = false`.[^http-cargo]

In scope: the `rs-bench` recipe and two knowledge chapters. Out of scope: target names, defaults such as `BASELINE ?= pre-cleanup`, and every other recipe.

## Bounded Read Manifest

- `Makefile` — the `rs-bench`, `bench-baseline`, and `bench-check` targets.
- `src/rs/vertebra-http/Cargo.toml` and `src/rs/vertebra-core/Cargo.toml` — the `[[bench]]` entries.[^core-cargo]
- `.agents/bundles/knowledge/workflow.md` — the `# 4. Full Release Gate ... & Benchmarks` command block.[^workflow]
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — section `## 1. Benchmark Targets`.[^bench-guide]

## Contracts & Edge Cases

- In the `rs-bench` recipe, replace `cargo bench -p vertebra-http --bench server_throughput && cargo bench -p vertebra-http --bench sse_hub` with one call: `cargo bench -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub`. The `vertebra-core` and `vertebra-postgres` calls stay as they are.
- The target name, its help text, and its exit behaviour stay the same; a failing benchmark still stops the `&&` chain.
- In `workflow.md`, add one line after the `make bench` line in the same code block, aligned like its neighbours: `make rs-bench` with a comment listing `vertebra-core` (`spsc`, `ring_throughput`, `codec`, `shm_transport`; `--features compression`), `vertebra-http` (`server_throughput`, `static_serving`, `sse_hub`), and `vertebra-postgres` (`postgres_native`).
- In `benchmarks-and-free-threaded.md`, section 1 table:
  - Add a `make rs-bench` row with its command and the same benchmark list, noting that `make bench-baseline` and `make bench-check` run it first.
  - In the `cargo bench` row, remove `guards`; no `vertebra-core` benchmark has that name.
  - In the `cargo bench` row, state that the `server_throughput` `router` group times `Router::resolve_method` on a hit and a miss across 100 routes.
- ch01:t01 adds the closing `Release Benchmarks in a Linked Worktree` section to the same chapter. Edit on top of that text and leave that section unchanged.
- Do not edit the sentence that says no throughput figures are recorded outside `tools/benchmarks/results/`.
- Write in present tense with no history wording. Keep every existing footnote.

## Test Matrix

| Check | Expected result |
| --- | --- |
| `make -n rs-bench` | Prints one `vertebra-http` call naming `server_throughput`, `static_serving`, and `sse_hub` |
| `cargo bench -p vertebra-http --bench static_serving -- --test` | Prints `Success` for every `static_serving/*` id |
| `rg -n 'guards' .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` | No match |
| `flow okf validate` | No finding names either edited knowledge file |

## Verification

Run inside the release environment (ch01:t01), with the embedded-interpreter variables the chapter spec's section Cargo commands that link Python gives.

```bash
source .tmp/bench-env.sh
make -n rs-bench
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo bench -p vertebra-http --bench static_serving -- --test
)
! rg -n 'guards' .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
flow okf validate
```

## Acceptance Criteria

- `make rs-bench` runs all three `vertebra-http` benchmarks; nothing else in the `Makefile` changes.
- Both knowledge chapters list the same `rs-bench` set and name `resolve_method` for the `router` group.
- Every command under Verification exits `0`.

[^makefile]: repo:Makefile
[^http-cargo]: repo:src/rs/vertebra-http/Cargo.toml
[^core-cargo]: repo:src/rs/vertebra-core/Cargo.toml
[^workflow]: repo:.agents/bundles/knowledge/workflow.md
[^bench-guide]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
