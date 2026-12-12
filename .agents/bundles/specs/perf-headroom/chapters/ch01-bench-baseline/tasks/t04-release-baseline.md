---
type: Task
id: "perf-headroom:ch01:t04"
chapter_id: ch01-bench-baseline
title: Baseline note
description: Run five quiet-host benchmark rounds and one saved Criterion run in the release environment, and record the baseline note that serves as this plan's host and drift reference.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch01:t01", "perf-headroom:ch01:t02", "perf-headroom:ch01:t03"]
read_set:
  - .agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
  - .agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
  - Makefile
  - tools/benchmarks/cli.py
  - tools/benchmarks/targets.py
  - tools/benchmarks/adapters/sql/cli.py
  - tools/benchmarks/adapters/storage.py
  - tools/benchmarks/micro.py
files:
  - .agents/bundles/specs/perf-headroom/research/baseline_<YYYYMMDD>.md
tests: []
estimated_loc: 245
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter-spec
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Quiet-Host Rule, Baseline Command Set, Aggregation Rule, and Baseline Note Contract"
  - id: note-model
    resource: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
    title: "Research note frontmatter to mirror"
  - id: makefile
    resource: repo:Makefile
    title: "bench-run and rs-bench targets"
  - id: bench-cli
    resource: repo:tools/benchmarks/cli.py
    title: "Server benchmark runner"
tags: [benchmarks, baseline, release-build]
---

# ch01:t04 — Baseline Note

## Objective & Scope Boundary

Record the release baseline (R1.3, baseline note). The note is the host and drift reference for this plan; each later task takes its before number from its own interleaved run on its parent commit. The chapter spec defines every command, rule, and required table; this worksheet orders them.[^chapter-spec]

In scope: the benchmark rounds, the Criterion run, and the note. Out of scope: any source change, any knowledge chapter, `workflow.md`, or skill file, any change to the shared `.venv` or the primary checkout, and committing anything under `.tmp/`.

## Bounded Read Manifest

- Chapter spec sections Release Benchmark Environment, Quiet-Host Rule, Baseline Command Set, Aggregation Rule, and Baseline Note Contract.[^chapter-spec]
- `allocator-override_20261211.md` frontmatter, as the shape to mirror.[^note-model]
- `Makefile` targets `bench-run` and `rs-bench`.[^makefile]
- `tools/benchmarks/cli.py` `run`, for the JSONL row fields `target`, `scenario`, `concurrency`, `rps`, `latency_p50_s`, and `latency_p99_s`.[^bench-cli]

## Contracts & Edge Cases

Run these steps in order from the worktree root, in one shell after `source .tmp/bench-env.sh`.

1. Rerun environment step 4 of the Release Benchmark Environment, including the names check. If either check reports a change, stop and report it; do not continue or repair. If a commit since ch01:t01 changed a file under `src/rs` outside a `benches/` folder, rebuild the affected artifacts with the commands under Rebuilding inside the environment and rerun the checksum check.
2. Record the host facts the `## Host and Build` section needs, including `oha --version`, SMT state, and turbo state, before round 1.
3. Run rounds 1 to 5 of the Baseline Command Set. Apply the Quiet-Host Rule before each round, and its process check after each round. Replace a discarded round before moving to the next.
4. Run the Criterion block once, after round 5, under the same Quiet-Host Rule.
5. Rerun the checksum check and the names check. A change stops the task, as in step 1.
6. Aggregate per the Aggregation Rule. Confirm each round has 20 server rows, 2 data rows, 4 SQL reports, 2 storage reports, and one micro report.
7. Write `research/baseline_<YYYYMMDD>.md` exactly per the Baseline Note Contract, dated on the day of round 1. Name each missing row under `## Gaps` with its error text.

Edge cases:

- A capture that exits non-zero leaves its round incomplete. Rerun that command once in the same round; if it fails again, record it under gaps and continue.
- `sql check` exits `1` when any case is slower than its comparator. That exit is expected, and `|| true` keeps the round going.
- If the load check still fails after 30 minutes of rechecks, the Quiet-Host Rule's structured choice applies; a round run anyway is marked noisy in `## Method`.
- Nothing under `.tmp/` is staged. `tools/benchmarks/results/` gains ignored JSONL and DuckDB files only.
- The note's tables are research data under this spec. No knowledge chapter, `workflow.md`, or skill file receives any number from them.

## Test Matrix

| Check | Expected result |
| --- | --- |
| Environment step 4 import paths | Every path starts with the worktree's `src/py/vertebra/` |
| `sha256sum -c .tmp/bench/shared-venv-pth.sha256`, after the run | Only `OK` lines |
| Names check from environment step 2, after the run | No output |
| `ls .tmp/bench/baseline` | `r1` to `r5`, each with the eleven files the Baseline Command Set writes |
| `ls src/rs/target/criterion/router/*/perf-headroom/estimates.json` | Two files, one per `router` case |
| `rg -c '^## ' .agents/bundles/specs/perf-headroom/research/baseline_*.md` | `10` |
| `flow okf validate` | No finding names the note |
| `git status --short` | This task adds only the note; any other new change, such as a lockfile, is reported and left unstaged |

## Verification

```bash
source .tmp/bench-env.sh
sha256sum -c .tmp/bench/shared-venv-pth.sha256
(cd "$(readlink -f .venv)/lib/python3.12/site-packages" && ls -1d *.dist-info | sort | sha256sum) | diff - .tmp/bench/shared-venv-dist-info.sha256
ls .tmp/bench/baseline/r1 .tmp/bench/baseline/r5
ls src/rs/target/criterion/router/*/perf-headroom/estimates.json
rg -c '^## ' .agents/bundles/specs/perf-headroom/research/baseline_*.md
flow okf validate
git status --short
```

## Acceptance Criteria

- The note exists, follows the Baseline Note Contract, and every table row has five-round statistics or a matching gaps entry.
- `## Host and Build` records the `oha` version, SMT and turbo state, and `## Method` records the explicit `-d`, `-w`, and `-c` values.
- The shared environment's checksums match before and after the run.
- The Criterion baseline `perf-headroom` exists for every benchmark id in the note.
- Every command under Verification exits `0`.

[^chapter-spec]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
[^note-model]: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
[^makefile]: repo:Makefile
[^bench-cli]: repo:tools/benchmarks/cli.py
