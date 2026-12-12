---
type: Task
id: "perf-headroom:ch11:t01"
chapter_id: ch11-release-profile
title: Measure thin and full LTO on throughput and build cost
description: Build the thin and full link-time optimization variants in two extra worktrees, run interleaved release benchmarks and Criterion, record build time and peak memory, apply the decision rule, and write the research note.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/Cargo.toml
  - Makefile
  - .github/workflows/benchmark.yml
  - .github/workflows/release.yaml
  - .github/workflows/release-binaries.yml
  - tools/benchmarks/cli.py
  - tools/benchmarks/targets.py
  - src/py/vertebra/supervisor/_supervisor.py
  - .agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
  - .agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
files:
  - .agents/bundles/specs/perf-headroom/research/release-profile-lto.md
tests: []
estimated_loc: 160
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace [profile.release]"
  - id: makefile
    resource: repo:Makefile
    title: "build and rs-bench targets"
  - id: bench-cli
    resource: repo:tools/benchmarks/cli.py::run
    title: "Benchmark run command and JSONL rows"
  - id: bench-targets
    resource: repo:tools/benchmarks/targets.py
    title: "vtb-embedded-native and vtb-shm-native-4w targets"
  - id: find-server
    resource: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
    title: "Server binary lookup: VERTEBRA_SERVER_BINARY, then CARGO_TARGET_DIR"
  - id: bench-workflow
    resource: repo:.github/workflows/benchmark.yml
    title: "Benchmark job timeout and build step"
  - id: release-workflow
    resource: repo:.github/workflows/release.yaml
    title: "Release wheel runners"
  - id: release-binaries
    resource: repo:.github/workflows/release-binaries.yml
    title: "Release binary runners"
  - id: ch01-env
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment and shared-environment checksum"
tags: [performance, release-profile, lto, benchmarks, measurement]
---

# ch11:t01 — Measure Thin and Full LTO

## Objective & Scope Boundary

Produce the numbers that decide the release profile (R11.1), and write them with the decision to `.agents/bundles/specs/perf-headroom/research/release-profile-lto.md`.
The variants, the isolation scheme, and the decision rule are defined in the chapter spec; this worksheet is the procedure. t02 reads the note's Decision section and applies that outcome.
This task edits no source file, no manifest, and nothing in the repository except the new note.[^workspace-cargo]

## Bounded Read Manifest

- `src/rs/Cargo.toml` — `[profile.release]`.
- `Makefile` — `build` and `rs-bench` targets.[^makefile]
- `tools/benchmarks/cli.py::run` — options and the `target`, `scenario`, `concurrency`, `rps`, and `errors` fields of each JSONL row.[^bench-cli]
- `tools/benchmarks/targets.py` — the `vtb-embedded-native` and `vtb-shm-native-4w` targets, both in `-t vtb`.[^bench-targets]
- `src/py/vertebra/supervisor/_supervisor.py::find_server_binary` — `VERTEBRA_SERVER_BINARY` wins over `CARGO_TARGET_DIR`.[^find-server]
- `chapters/ch01-bench-baseline/spec.md` — Release Benchmark Environment (`.tmp/bench-env.sh`, `.tmp/bench/shared-venv-pth.sha256`, and Cargo commands that link Python) and the Quiet-Host Rule.[^ch01-env]
- `.github/workflows/benchmark.yml` — `timeout-minutes: 90` and the "Build Optimized" step.[^bench-workflow]
- `.github/workflows/release.yaml` `build_wheels` and `.github/workflows/release-binaries.yml` `build` — runner labels.[^release-workflow][^release-binaries]
- `research/allocator-override_20261211.md` — research note frontmatter shape to copy.

## Contracts & Edge Cases

### 1. Preconditions

- HEAD of this worktree is the commit where ch11 starts, after ch09 lands, with no ch11 edit. Record it as `SHA`.
- `.tmp/bench/shared-venv-pth.sha256` exists from chapter 1.
- Nothing else builds or benchmarks on the host for the whole task.
- Free disk space covers two full release target directories plus two virtual environments.

### 2. Isolated variants

This is the chapter's exception to the root Environment rule: the variants build in two extra worktrees, never into the shared `.venv` or this worktree's `src/rs/target`. Run from this worktree's root.

`LTO_ROOT` does not persist between separate shell calls, so every command block in this worksheet begins with the same line that derives it:

```bash
export LTO_ROOT="$(realpath -m "${XDG_CACHE_HOME:-$HOME/.cache}/vertebra-release-profile")"
```

Create the variant worktrees. A session-start hook can link `.venv` into a linked worktree; the loop removes such a link (`unlink` removes the link, never its target) so each variant gets its own environment:

```bash
export LTO_ROOT="$(realpath -m "${XDG_CACHE_HOME:-$HOME/.cache}/vertebra-release-profile")"
SHA="$(git rev-parse HEAD)"
mkdir -p "$LTO_ROOT/results"
git worktree add --detach "$LTO_ROOT/thin" "$SHA"
git worktree add --detach "$LTO_ROOT/full" "$SHA"
for V in thin full; do [ ! -L "$LTO_ROOT/$V/.venv" ] || unlink "$LTO_ROOT/$V/.venv"; done
```

Write `$LTO_ROOT/env-thin.sh`:

```bash
ROOT="$(git rev-parse --show-toplevel)"
[ "$ROOT" = "$LTO_ROOT/thin" ] || { echo "env-thin.sh: source it inside $LTO_ROOT/thin" >&2; return 1; }
[ ! -L "$ROOT/.venv" ] || { echo "env-thin.sh: $ROOT/.venv is a symlink to another environment; unlink it first" >&2; return 1; }
export CARGO_TARGET_DIR="$ROOT/src/rs/target"
export UV_PROJECT_ENVIRONMENT="$ROOT/.venv"
export PYO3_PYTHON="$ROOT/.venv/bin/python"
export VERTEBRA_SERVER_BINARY="$CARGO_TARGET_DIR/release/vertebra-server"
export CARGO_BUILD_JOBS=4
export CARGO_INCREMENTAL=0
unset RUSTC_WRAPPER VIRTUAL_ENV CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS CARGO_PROFILE_BENCH_LTO CARGO_PROFILE_BENCH_CODEGEN_UNITS
```

Write `$LTO_ROOT/env-full.sh` as the same file with `thin` replaced by `full` in its first three lines, followed by:

```bash
export CARGO_PROFILE_RELEASE_LTO=true
export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1
export CARGO_PROFILE_BENCH_LTO=true
export CARGO_PROFILE_BENCH_CODEGEN_UNITS=1
```

- Every path comes from `git rev-parse --show-toplevel`, so sourcing from a subdirectory such as `src/rs` still resolves the variant root, and sourcing in any other worktree fails.
- The script refuses to load when `$ROOT/.venv` is a symlink. `UV_PROJECT_ENVIRONMENT` points at `$ROOT/.venv`, so a linked `.venv` would make `uv sync` and `maturin develop` build into the shared environment.
- `VERTEBRA_SERVER_BINARY` is set explicitly, so a value inherited from the calling shell never points a run at the other variant's server.[^find-server]
- `CARGO_BUILD_JOBS=4` matches the four-core Linux runners that build release wheels and run the benchmark workflow.
- `RUSTC_WRAPPER` is unset so no compiler cache shortens either build.

Prepare each variant, mirroring the benchmark workflow's setup:

```bash
export LTO_ROOT="$(realpath -m "${XDG_CACHE_HOME:-$HOME/.cache}/vertebra-release-profile")"
for V in thin full; do
  (cd "$LTO_ROOT/$V" && . "$LTO_ROOT/env-$V.sh" \
    && uv sync --frozen --no-install-local --all-extras --dev --group bench --python 3.12 \
    && (cd src/ts/vertebra-client && bun install --frozen-lockfile) \
    && (cd src/rs && cargo fetch --locked))
done
```

### 3. Build cost

Build thin, then full, each into its empty target directory. Each build runs in a transient user unit so its whole-tree memory peak is reported. The block ends by proving the shared environment is untouched.

```bash
export LTO_ROOT="$(realpath -m "${XDG_CACHE_HOME:-$HOME/.cache}/vertebra-release-profile")"
for V in thin full; do
  (cd "$LTO_ROOT/$V" && systemd-run --user --wait --pipe --collect --same-dir \
    --setenv=PATH --setenv=HOME --setenv=LTO_ROOT --setenv=V="$V" \
    /bin/bash -c '. "$LTO_ROOT/env-$V.sh" && UV_NO_SYNC=1 /usr/bin/time -v -o "$LTO_ROOT/results/build-$V.time" make build' \
    > "$LTO_ROOT/results/build-$V.log" 2>&1)
done
for V in thin full; do
  (cd "$LTO_ROOT/$V/src/rs" && . "$LTO_ROOT/env-$V.sh" \
    && cargo bench -p vertebra-core --features compression --no-run \
    && cargo bench -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub --no-run \
    && cargo bench -p vertebra-postgres --bench postgres_native --locked --no-run)
done
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

The second loop compiles the Criterion benches once per variant, so no timed run includes compile time.

Record per variant:

| Field | Source |
| --- | --- |
| Wall time | `Elapsed (wall clock) time` in `build-<V>.time` |
| CPU time | `User time` plus `System time` in `build-<V>.time` |
| Largest single process | `Maximum resident set size` in `build-<V>.time` |
| Whole-build memory peak | `Memory peak` line that `systemd-run --wait` prints into `build-<V>.log` |

If `systemd-run --user` is unavailable, run the same `bash -c` command directly and record only the largest single process; the memory check in section 6 then uses that value and the note says so.

### 4. Interleaved runs

Run until `N >= 5` pairs are kept. Pair `i` runs thin then full when `i` is odd, and full then thin when `i` is even.

Apply chapter 1's Quiet-Host Rule before each variant run, including its 30-minute limit and structured choice, and record the start load average. After each variant run, rerun only its process check, as its own command. If it prints a process this run did not start, discard the whole pair and repeat it.

One variant run, for variant `V` and pair `i`:

```bash
export LTO_ROOT="$(realpath -m "${XDG_CACHE_HOME:-$HOME/.cache}/vertebra-release-profile")"
cd "$LTO_ROOT/$V" && . "$LTO_ROOT/env-$V.sh"
uv run --no-sync --group bench python -m tools.benchmarks run -t vtb -s default \
  -o "$LTO_ROOT/results/e2e-$V-$i.jsonl" --note "release-profile $V pair $i"
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo bench -p vertebra-core --features compression \
    && cargo bench -p vertebra-http --bench server_throughput \
    && cargo bench -p vertebra-http --bench static_serving \
    && cargo bench -p vertebra-http --bench sse_hub \
    && cargo bench -p vertebra-postgres --bench postgres_native --locked
)
cp -r "$CARGO_TARGET_DIR/criterion" "$LTO_ROOT/results/criterion-$V-$i"
```

The subshell is chapter 1's Cargo commands that link Python block, computed from the variant's `PYO3_PYTHON`: `vertebra-http` builds its benches with the default `python` feature and `vertebra-postgres` with PyO3 `auto-initialize`, so both need the embedded-interpreter exports. The subshell keeps `PYTHONHOME` away from the next `uv run`.

If one bench target cannot run on the host, drop it from every run of both variants and list it in the note.

### 5. Analysis

Apply the chapter spec's definitions and Decision Rule exactly.

- Key server rows by `target`, `scenario`, and `concurrency`; read `rps` and `errors`.[^bench-cli]
- Read each benchmark's `median.point_estimate` from `criterion-<V>-<i>/**/new/estimates.json`.
- Spread is the larger of the two variants' maximum minus minimum across the kept runs, in the value's unit.
- Gain is judged only on the deciding cells: `hello` and `json` on `vtb-embedded-native` and `vtb-shm-native-4w`. Every other cell and every Criterion benchmark enters only the no-regression condition.
- A cell or benchmark missing in any run, or with `errors > 0` in any run, is excluded and listed. If every deciding cell is excluded, condition 1 fails and Outcome B applies.
- Any helper script lives under `$LTO_ROOT`, never in the repository.

### 6. Build limits

Memory check:

- Read the current RAM of each runner label in `release.yaml` `build_wheels` and `release-binaries.yml` `build` from GitHub's hosted-runner reference for public repositories. Record each value with the page's URL.
- `R_min` is the smallest of them. The check passes when the full variant's whole-build memory peak is at most `0.8 * R_min`.

Time check, with `W_thin` and `W_full` the two build wall times:

| Workflow | Inputs | Projection | Passes when |
| --- | --- | --- | --- |
| `benchmark.yml` | Latest successful run: job duration `D_job`, "Build Optimized" step duration `D_build` | `D_job + D_build * (W_full / W_thin - 1)` | At most 75 minutes; the job limit is 90 |
| `release.yaml` | Latest successful run: longest `build_wheels` job `D_wheels` | `D_wheels * W_full / W_thin` | At most 300 minutes; the job sets no limit, so GitHub's 360-minute default applies |

Get durations with `gh run list --workflow <file> --status success --limit 1 --json databaseId` and `gh run view <id> --json jobs`.
When a workflow has no successful run, its check passes only when `W_full / W_thin <= 2.0`, and the note says no CI timing exists.

### 7. Research note

Write `research/release-profile-lto.md` with the frontmatter keys of `allocator-override_20261211.md`: `type: Research`, `research_id: "release-profile-lto-<YYYYMMDD>"`, `status: stable`, `state: promoted`, `promoted_to: "perf-headroom"`, `sources` with one `[^id]:` footnote each.
Cite `src/rs/Cargo.toml`, `Makefile`, `benchmark.yml`, `release.yaml`, `release-binaries.yml`, and the runner reference URL.

Body sections, in this order:

1. **Decision** — Outcome A or B, the condition that decided it, and the best deciding cell with its gain, median difference, and spread.
2. **Host and commit** — `SHA`, CPU model, core count, RAM, kernel, `rustc -V`, linker, and `N`.
3. **Throughput** — every cell: target, scenario, concurrency, `median_thin`, `median_full`, gain, median difference, spread. Deciding cells first.
4. **Criterion** — per bench target, the number of benchmarks; then every benchmark whose median difference exceeds its spread in either direction.
5. **Build cost** — per variant: wall time, CPU time, largest single process, whole-build memory peak.
6. **Build limits** — every input and projection from section 6, and pass or fail.
7. **Exclusions** — excluded cells and benchmarks, and discarded pairs with the process that discarded them.

Commit the note alone, with no task or chapter label, for example `docs(agents): record the release profile measurement`. The body names the outcome, the best deciding cell's gain and spread, both build wall times, and the full variant's memory peak.

### 8. Cleanup

Copy every number the note needs before removing `$LTO_ROOT`.

```bash
export LTO_ROOT="$(realpath -m "${XDG_CACHE_HOME:-$HOME/.cache}/vertebra-release-profile")"
git worktree remove --force "$LTO_ROOT/thin"
git worktree remove --force "$LTO_ROOT/full"
rm -rf "$LTO_ROOT"
```

## Test Matrix

No test is added. The measurement matrix:

| Measured | Thin | Full | Repetitions |
| --- | --- | --- | --- |
| `tools.benchmarks run -t vtb -s default` | Yes | Yes | `N >= 5` kept pairs, interleaved |
| Eight Criterion bench targets | Yes | Yes | `N >= 5` kept pairs, interleaved |
| `make build` wall, CPU, and memory | Yes | Yes | Once, from an empty target directory |

## Verification

From this worktree's root, after cleanup:

```bash
source .tmp/bench-env.sh
sha256sum -c .tmp/bench/shared-venv-pth.sha256
git worktree list
git status --short
flow okf validate
```

The checksum check prints only `OK` lines.
`git worktree list` shows neither variant worktree.
`git status --short` shows the new research note and nothing else from this task.

## Acceptance Criteria

- The note holds every section in section 7, with `N >= 5` kept pairs.
- The decision follows the chapter spec's rule exactly, and the note names the condition that decided it.
- The shared `.venv`, this worktree's `src/rs/target`, and every tracked file except the new note are unchanged.
- The note's commit touches only the note, and its body carries the deciding numbers.

[^workspace-cargo]: repo:src/rs/Cargo.toml
[^makefile]: repo:Makefile
[^bench-cli]: repo:tools/benchmarks/cli.py::run
[^bench-targets]: repo:tools/benchmarks/targets.py
[^find-server]: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
[^bench-workflow]: repo:.github/workflows/benchmark.yml
[^release-workflow]: repo:.github/workflows/release.yaml
[^release-binaries]: repo:.github/workflows/release-binaries.yml
[^ch01-env]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
