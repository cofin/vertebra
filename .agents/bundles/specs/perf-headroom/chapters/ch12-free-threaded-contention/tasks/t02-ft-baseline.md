---
type: Task
id: "perf-headroom:ch12:t02"
chapter_id: ch12-free-threaded-contention
title: Free-threaded and GIL release baseline
description: Build the free-threaded artifacts beside chapter 1's release environment, run five repetitions at one, four, and eight workers or threads, and record the baseline in the chapter's research note.
status: stable
state: pending
priority: P2
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch12:t01"]
read_set:
  - .agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
  - .agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
  - .agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
  - tools/benchmarks/targets.py
  - Makefile
files:
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
tests: []
estimated_loc: 110
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
    title: "Environments, Quiet-Host Rule, and summary script"
  - id: bench-env
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment and Quiet-Host Rule"
  - id: makefile
    resource: repo:Makefile
    title: "bench-ft build steps"
  - id: ft-env
    resource: repo:tools/benchmarks/targets.py::_ft_env
    title: "Free-threaded server environment"
  - id: allocator
    resource: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
    title: "Research note frontmatter and measurement layout to mirror"
tags: [benchmarks, free-threading, baseline]
---

# ch12:t02 — Free-Threaded and GIL Release Baseline

## Objective & Scope Boundary

Record the release baseline every later task in this chapter compares against (R12.1). The GIL side uses chapter 1's release environment;[^bench-env] the free-threaded side follows `make bench-ft`'s two build steps in `.venv-ft` and `src/rs/target-ft`.[^makefile][^ft-env] The chapter spec's `Environments` section gives the exact commands.[^chapter]

This task changes no code and writes one research note.

## Bounded Read Manifest

- Chapter spec sections `Environments`, `Quiet-Host Rule`, and `A/B Protocol` (the summary script).[^chapter]
- Chapter 1 spec, `Release Benchmark Environment`, for creating `.tmp/bench-env.sh` if it is missing, and `Quiet-Host Rule`.[^bench-env]
- `tools/benchmarks/targets.py` — `_ft_env` and the three `vtb-ft-native-*` targets from t01.[^ft-env]
- `research/allocator-override_20261211.md` — frontmatter keys and the measurement-host paragraph to mirror.[^allocator]

## Contracts & Edge Cases

Steps, from the worktree root:

1. `source .tmp/bench-env.sh`, `export FT_PYTHON=3.15t AB=.tmp/ch12`, `mkdir -p "$AB/t02"`, and save the summary script as `$AB/summarise.py`.
2. Run both B-GIL lines and both B-FT lines. Chapters 2 to 11 changed Rust sources and possibly the release profile after chapter 1's build, so both sides are rebuilt at this commit.
3. Confirm the free-threaded build: `.venv-ft/bin/python -c 'import sys, vertebra._vertebra, vertebra._sqlite; print(sys._is_gil_enabled())'` prints `False`.
4. Record host facts: `lscpu | grep -E 'Model name|^CPU\(s\)|Thread'`, `uname -r`, `ldd --version | head -1`, `oha --version`, `"$(uv python find 3.15t)" -VV`, `"$PYO3_PYTHON" -VV`, `sysctl -n kernel.perf_event_paranoid`, and `git rev-parse --short HEAD`.
5. Five repetitions, each under chapter 1's Quiet-Host Rule. Odd repetitions run the free-threaded command first; even ones run the GIL command first. Both append to `$AB/t02/baseline.jsonl`:
   - Free-threaded: `"$PYO3_PYTHON" -m tools.benchmarks run -t vtb-ft-native-1w,vtb-ft-native-4w,vtb-ft-native-8w -s hello,json,echo,path_param -d 15 -w 3 -c 128 -o "$AB/t02/baseline.jsonl"`
   - GIL: `"$PYO3_PYTHON" -m tools.benchmarks run -t vtb-embedded-native,vtb-embedded-native-4w,vtb-shm-native-1w,vtb-shm-native-4w,vtb-shm-native-8w -s hello,json,echo,path_param -d 15 -w 3 -c 128 -o "$AB/t02/baseline.jsonl"`
6. Summarise with `"$PYO3_PYTHON" "$AB/summarise.py" "$AB/t02/baseline.jsonl" "$AB/t02/baseline.jsonl"`.
7. Compute scaling ratios from median `rps` per topology and scenario: four-to-one and eight-to-one.

Note `research/free-threaded-contention.md`:

- Frontmatter mirrors `allocator-override_20261211.md`: `type: Research`, `research_id: "free-threaded-contention-<YYYYMMDD>"` with the run date, `title`, `description`, `scope: architecture`, `status: stable`, `state: promoted`, `promoted_to: "perf-headroom"`, `tags`, `generated`, `verified`, and `sources` with one matching `[^id]:` footnote each.
- Sections: `Question`, `Setup` (host facts, environments, commands, discarded runs), `Baseline` (median `rps`, median p99 ms, and spread per target and scenario), `Scaling` (ratios), and `Limitations`. Later tasks add their own sections.
- The truth block states the four-to-one and eight-to-one `hello` ratios for each topology.
- `Limitations` says that eight free-threaded threads oversubscribe the host's 6 cores, and that `perf` was unavailable at the recorded paranoid level.

The commit body states the four-thread and one-thread free-threaded `hello` medians and their ratio.

Edge cases:

- A free-threaded server that fails to start under the strict flag means the GIL re-enabled at import. Record the suspect extensions from the server log, stop, and report to the user; the task does not complete, because every later task in this chapter benchmarks the free-threaded server.
- A target that errors in one repetition is rerun once in that repetition; a second failure goes into `Limitations` and the row is left out.

## Test Matrix

| Check | Expected |
| --- | --- |
| `sha256sum -c .tmp/bench/shared-venv-pth.sha256` after the builds | Only `OK` lines |
| `sys._is_gil_enabled()` in `.venv-ft` | `False` |
| `wc -l < .tmp/ch12/t02/baseline.jsonl` | `160`: 5 per target and scenario, or fewer only for rows the note lists |
| `git status --short` | Only the new note; no `uv.lock` change |
| `flow okf validate` | No finding for the note |

## Verification

```bash
source .tmp/bench-env.sh
sha256sum -c .tmp/bench/shared-venv-pth.sha256
wc -l < .tmp/ch12/t02/baseline.jsonl
git status --short
flow okf validate
```

## Acceptance Criteria

- The note records the setup, five-repetition medians, spreads, and scaling ratios for every target and scenario above.
- The commit body states the free-threaded `hello` medians at four and one threads.
- No knowledge chapter changes.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
[^bench-env]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
[^makefile]: repo:Makefile
[^ft-env]: repo:tools/benchmarks/targets.py::_ft_env
[^allocator]: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
