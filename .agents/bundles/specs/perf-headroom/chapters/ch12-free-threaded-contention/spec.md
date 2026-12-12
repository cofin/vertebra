---
type: Spec
parent_flow: perf-headroom
chapter_id: ch12-free-threaded-contention
title: Free-Threaded Contention
description: Record a free-threaded baseline at one, four, and eight worker threads, apply each contention candidate only where an interleaved benchmark shows the required gain at four threads, and record allocator contention and worker scaling in a research note.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch09-rust-removals, ch11-release-profile]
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
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Stored one-to-four-worker scaling and the free-threaded candidates"
  - id: allocator
    resource: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
    title: "Allocator verdict, threaded probe method, and the untested free-threaded regime"
  - id: bench-env
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment and Quiet-Host Rule"
  - id: request-batch
    resource: repo:src/rs/vertebra-py/src/request.rs::RequestBatch
    title: "Per-request clone of the bound application"
  - id: path-names
    resource: repo:src/rs/vertebra-py/src/headers.rs::PATH_PARAM_NAMES
    title: "Global mutex on path-parameter name lookup"
  - id: worker
    resource: repo:src/py/vertebra/server/worker.py::Worker
    title: "Worker binds the application once per batch"
  - id: bridge-shards
    resource: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation
    title: "Embedded correlation shards"
  - id: shm-shards
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
    title: "Shared-memory correlation shards"
  - id: backpressure
    resource: repo:src/rs/vertebra-http/src/backpressure.rs::BackpressureMetrics
    title: "Admission counters"
  - id: server-state
    resource: repo:src/rs/vertebra-http/src/server.rs::ServerState
    title: "Server state cloned per request"
  - id: cache-line
    resource: repo:src/rs/vertebra-core/src/buffer.rs::CacheLine
    title: "Cache-line aligned wrapper"
  - id: targets
    resource: repo:tools/benchmarks/targets.py
    title: "Benchmark targets and free-threaded environment"
  - id: makefile
    resource: repo:Makefile
    title: "bench-ft and rs-test targets"
  - id: bench-knowledge
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark suite and free-threaded build chapter"
tags: [performance, free-threading, contention, benchmarks, pyo3]
---

# Free-Threaded Contention

<!-- truth: start -->
- t01 adds free-threaded targets and a path-parameter scenario; t02 records a release baseline at one, four, and eight free-threaded threads beside GIL builds.
- Every task is an ordinary worksheet that `/flow:implement` runs in order, with every outcome specified in advance.
- Four candidates are each applied, measured, and kept only if their own interleaved A/B run passes the decision rule; otherwise the task reverts the change, keeps the benchmark, and records the result in the note: a per-batch cached app reference (t03), a lock-free interned-name lookup (t04), cache-line isolation of dispatcher shards (t06), and of admission counters and the server-state reference count (t07).[^request-batch][^path-names][^bridge-shards][^backpressure][^server-state]
- t05 prints the compiler's layout of the isolation sites and selects which ones t06 and t07 pad. A task with no selected site records `no site selected` in the note and completes with no code change.
- `vtb-ft-native-4w` decides: the primary scenario gains 3% or more and more than the spread. `vtb-ft-native-8w` only guards against loss, because eight threads oversubscribe this 6-core host.
- No GIL row may lose more than its spread.
- Every benchmark run follows chapter 1's Quiet-Host Rule.
- t08 records allocator contention and where one-to-four-worker scaling is lost. This chapter does not act on it.[^allocator]
- Every results table lives in `research/free-threaded-contention.md`. The knowledge chapter gains only the new targets and scenario.
- GIL builds use chapter 1's release environment; free-threaded builds use `.venv-ft` and `src/rs/target-ft`. Nothing builds into or tests against the shared `.venv`.
- `perf c2c` needs `kernel.perf_event_paranoid` at 1 or lower; the host reports 4. Without it, t05 selects sites from the layout alone.
- Every task runs; nothing is closed without running, and nothing is deferred or skipped.
- Python-visible behaviour of `Request`, `RequestBatch`, and `request.path_params` does not change.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem

Stored results show `hello` throughput rising only 1.2x in shared-memory mode and 1.6x embedded from one worker to four.[^headroom] No free-threaded release run backs any contention claim, and the allocator question is open for free-threaded builds because no free-threaded extension build existed on the measurement host.[^allocator]

Four code sites look contended on free-threaded builds. Each was confirmed by reading the code at the plan commit; none has been measured.

| Site | What happens per request | Evidence |
| --- | --- | --- |
| `RequestBatch.__getitem__` and `RequestBatchIterator.__next__` | `clone_ref` of the application object owned by the main thread, then a matching release | Read[^request-batch][^worker] |
| `path_param_name` | Locks the global `PATH_PARAM_NAMES` mutex and scans it, per parameter | Read[^path-names] |
| `BridgeCorrelation.shards`, `ShmDispatcher.correlation_shards` | Unpadded shard mutexes, each locked on insert and take | Read; layout inferred[^bridge-shards][^shm-shards] |
| `BackpressureMetrics`, `ServerState` | A per-admission `accepted` counter beside read-mostly fields, and an `Arc::clone` of the server state in each request's `service_fn` call | Read; layout inferred[^backpressure][^server-state] |

On a free-threaded build, an object owned by another thread takes atomic reference-count updates. The application object is created on the main thread, so every worker thread's clone writes one shared cache line. A `RequestBatch` is created on the worker thread that reads it, so a reference to it stays thread-local.

### 1.2 Objectives

1. Record a free-threaded and GIL release baseline that later work can compare against (R12.1).
2. Apply each candidate only where its benchmark shows the gain the decision rule requires (R12.2).
3. Record allocator contention and the one-to-four-worker scaling profile for a later plan (R12.3).

### 1.3 Approach Decision

| Option | Verdict | Reason |
| --- | --- | --- |
| Apply every candidate and measure once | Rejected | A regression in one would hide a gain in another. |
| Measure each candidate alone with interleaved A/B runs | Chosen | Each result is attributable, and each change can be reverted alone. |
| Isolate every struct the audit lists | Rejected | The layouts were inferred by hand; padding a site the printed layout does not implicate adds memory for no expected gain. |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

| ID | Requirement | Tasks |
| --- | --- | --- |
| R12.1 | A free-threaded release build and baseline exist for four and eight worker threads. | t01, t02 |
| R12.2 | Per-batch app binding, a read-mostly path-parameter name table, and cache-line padding of dispatcher shards, admission counters, and the server-state reference count are each applied only if the free-threaded benchmark improves by 3% or more at four or more threads, above the spread, with no regression on GIL builds. | t03, t04, t05, t06, t07 |
| R12.3 | A research note records allocator contention under free-threaded load and a profile of one-to-four-worker scaling. | t08 |

### Environments

Every command runs from the worktree root and starts with `source .tmp/bench-env.sh`, which chapter 1 writes.[^bench-env] If the file is missing, create the environment with steps 1 to 4 of chapter 1's Release Benchmark Environment first. Scratch output goes to `AB=.tmp/ch12`, which Git ignores.

| Name | Interpreter | Location | Rebuild |
| --- | --- | --- | --- |
| GIL release | `$PYO3_PYTHON` from `.tmp/bench-env.sh` (Python 3.12) | `.tmp/venv-bench`; server at `src/rs/target/release/vertebra-server`, found through `CARGO_TARGET_DIR` | B-GIL |
| Free-threaded | `FT_PYTHON=3.15t`, the default `make bench-ft` picks | `.venv-ft` and `src/rs/target-ft`, both ignored by Git | B-FT |

The free-threaded environment is the exception the root Environment rule names. `make bench-ft` syncs `.venv-ft` with `uv sync --python "$FT_PYTHON" --no-dev` and builds the workspace with `--release --target-dir src/rs/target-ft`.[^makefile] This chapter runs the same two steps itself so it can add `--frozen`, the `sqlite` extra that t08 needs, a forced rebuild of `vertebra`, and a server-only cargo build. The editable free-threaded build writes a `cpython-315t` extension beside chapter 1's `cpython-312` one in `src/py/vertebra/`, so neither replaces the other.

B-GIL rebuilds inside chapter 1's environment. Run the `maturin` line only when the task changed `vertebra-py`; run the server line after any change to `vertebra-py` or `vertebra-http`, because the server links `vertebra-py`.

```bash
uv run --no-sync maturin develop --uv -r
(cd src/rs && cargo build --release -p vertebra-http --features python,tls,compression,http3)
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

B-FT rebuilds the free-threaded artifacts. Run the `uv sync` line when the task changed `vertebra-py` or on the first build; run the server line after any Rust change. `--target-dir` and the per-command `CARGO_TARGET_DIR` keep these builds out of chapter 1's target directory.

```bash
export FT_PYTHON=3.15t
UV_PROJECT_ENVIRONMENT="$PWD/.venv-ft" CARGO_TARGET_DIR="$PWD/src/rs/target-ft" \
  uv sync --python "$FT_PYTHON" --no-dev --frozen --extra sqlite --reinstall-package vertebra
(cd src/rs && PYO3_PYTHON="$(uv python find "$FT_PYTHON")" cargo build --release -p vertebra-http --target-dir target-ft)
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

A checksum line that does not print `OK` stops the task; report it and do not repair the shared environment. `git status --short` shows no tracked change after either build, and `uv.lock` stays untouched because of `--frozen`.

### Embedded-Interpreter Exports

Cargo commands that link Python (`vertebra-py`, and `vertebra-http` with its default `python` feature) run in a subshell that exports what `Makefile::rs-test` exports, computed once from the interpreter before the first cargo command.[^makefile] E-GIL uses `PY="$PYO3_PYTHON"`; E-FT uses `PY="$PWD/.venv-ft/bin/python"` and passes `--target-dir target-ft` to every cargo command.

```bash
(
  PY="$PYO3_PYTHON"
  export PYTHONHOME="$("$PY" -c 'import sys; print(sys.base_prefix)')"
  export PYTHONPATH="$PWD/src/py:$("$PY" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  export LD_LIBRARY_PATH="$("$PY" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  export PYO3_PYTHON="$(realpath "$PY")"
  cd src/rs
  <cargo commands>
)
```

Python commands such as `uv run --no-sync pytest` run outside the subshell, so `PYTHONHOME` never reaches the virtual environment's interpreter.

### Quiet-Host Rule

Every benchmark run follows chapter 1's Quiet-Host Rule.[^bench-env] The note records every discarded run and every run marked noisy.

### A/B Protocol

Each candidate task follows these steps with its own targets, scenarios, and rebuild set from the Decision Rule table.

1. **Before build.** With the task's new tests in place and the change not yet applied, run the task's rebuild set, then copy into `$AB/<task>/before/`: `src/rs/target-ft/release/vertebra-server` as `ft-server`, `src/rs/target/release/vertebra-server` as `gil-server`, and the two extension files below.
2. **After build.** Apply the change, run the rebuild set, and copy the same four files into `$AB/<task>/after/`.
3. **Install a side.** Copy the side's four files back to their paths with `cp --remove-destination`.
4. **Quiet host.** Apply the Quiet-Host Rule to every run.
5. **Run.** Five repetitions. Odd repetitions run `before` then `after`; even repetitions run `after` then `before`. Each side's rows append to `$AB/<task>/<side>.jsonl`.
6. **Summarise** with the script below and apply the Decision Rule.
7. **Leave the kept side.** Install the side the rule keeps, and leave the source matching it.

Extension files:

```bash
FT_EXT="$(.venv-ft/bin/python -c 'import vertebra._vertebra as m; print(m.__file__)')"
GIL_EXT="$("$PYO3_PYTHON" -c 'import vertebra._vertebra as m; print(m.__file__)')"
```

Run commands, after `source .tmp/bench-env.sh` and `export FT_PYTHON=3.15t`:

```bash
"$PYO3_PYTHON" -m tools.benchmarks run -t <ft targets> -s <scenarios> -d 15 -w 3 -c 128 -o "$AB/<task>/<side>.jsonl"
"$PYO3_PYTHON" -m tools.benchmarks run -t <gil targets> -s <scenarios> -d 15 -w 3 -c 128 -o "$AB/<task>/<side>.jsonl"
```

The free-threaded targets set `VERTEBRA_STRICT_FREE_THREADING=1` themselves after t01, so a server whose GIL re-enables at import fails to start.

Summary script, saved as `$AB/summarise.py` and never committed. Spread follows the root keep rule: the larger of the two sides' maximum minus minimum.

```python
import json
import statistics
import sys


def load(path):
    rows = {}
    with open(path) as handle:
        for line in handle:
            row = json.loads(line)
            rows.setdefault((row["target"], row["scenario"]), []).append((row["rps"], row["latency_p99_s"]))
    return rows


before, after = load(sys.argv[1]), load(sys.argv[2])
for key in sorted(before):
    if key not in after:
        print(f"{key[0]:24} {key[1]:12} no after-side rows")
        continue
    b = [rps for rps, _ in before[key]]
    a = [rps for rps, _ in after[key]]
    mb, ma = statistics.median(b), statistics.median(a)
    spread = max(max(b) - min(b), max(a) - min(a))
    pb = statistics.median(p99 for _, p99 in before[key]) * 1000
    pa = statistics.median(p99 for _, p99 in after[key]) * 1000
    print(
        f"{key[0]:24} {key[1]:12} before={mb:,.0f} after={ma:,.0f} gain={ma / mb - 1:+.1%} "
        f"spread={spread / mb:.1%} above_spread={ma - mb > spread} loss={mb - ma > spread} "
        f"p99_ms={pb:.2f}/{pa:.2f} n={len(b)}/{len(a)}"
    )
```

Run it as `"$PYO3_PYTHON" "$AB/summarise.py" "$AB/<task>/before.jsonl" "$AB/<task>/after.jsonl"`. For a single-sided run, pass the same file twice and read the `before` columns.

### Decision Rule

A candidate's change stays when all three hold. Otherwise the task restores the touched source files, keeps its tests and benchmark, and records the result in the research note.

1. **Gain at four threads.** On the candidate's primary scenario, `vtb-ft-native-4w` shows a median gain of 3% or more, and `above_spread=True`.
2. **No free-threaded loss.** No free-threaded row in the run shows `loss=True`. `vtb-ft-native-8w` counts only here: eight server threads, the server's Tokio threads, and `oha` share this host's 6 cores and 12 hardware threads, so an eight-thread result measures oversubscription, and it never decides a gain.
3. **No GIL loss.** No GIL row in the run shows `loss=True`.

The 3% floor sits on top of the root keep rule. Free-threaded runs on this host share cores with the load generator, so their run-to-run spread is wider than on GIL builds, and a gain just above one noisy spread is not enough.

| Candidate | Task | Primary scenario | Other scenario | Free-threaded targets | GIL targets | Rebuild set |
| --- | --- | --- | --- | --- | --- | --- |
| Per-batch cached app reference | t03 | `hello` | `json` | `vtb-ft-native-4w`, `vtb-ft-native-8w` | `vtb-embedded-native`, `vtb-shm-native-4w` | B-GIL both lines, B-FT both lines |
| Lock-free interned-name lookup | t04 | `path_param` | none | `vtb-ft-native-4w`, `vtb-ft-native-8w` | `vtb-embedded-native`, `vtb-shm-native-4w` | B-GIL both lines, B-FT both lines |
| Dispatcher shard isolation | t06 | `hello` | `json` | `vtb-ft-native-4w`, `vtb-ft-native-8w` | `vtb-shm-native-4w`, `vtb-shm-native-8w` | B-GIL server line, B-FT server line |
| Admission and server-state isolation | t07 | `hello` | `json` | `vtb-ft-native-4w`, `vtb-ft-native-8w` | `vtb-embedded-native`, `vtb-shm-native-4w` | B-GIL server line, B-FT server line |

### Outcome Recording

Every candidate task (t03, t04, t06, t07) ends `completed`; the root keep rule says a reverted change completes its requirement. Its section in `research/free-threaded-contention.md` and its worksheet's `## Notes & Discoveries` start with `Outcome: applied`, `Outcome: reverted`, or, for t06 or t07 when t05 selected none of its sites, `Outcome: no site selected`, followed by the summary rows when an A/B ran. Each candidate lists the note in `files:`, and its commit always holds its note section, plus its tests when it adds any and the change when applied, so a revert-and-record or no-site commit still touches a declared file. The commit body states the before and after medians, the gain, and the spread, or that no site was selected. No knowledge chapter receives a result.

### Contracts

- **Request.** `Request.app`, `Request.url_for`, `Request._bind_app`, `Request.from_parts(app=...)`, and `RequestBatch._bind_app` keep their Python signatures, results, and exceptions. Each `batch[i]` access and each iteration step returns a new `Request`, as today.
- **Binding time.** A request gets its application from the batch only if the batch was bound when the request was created, as today.
- **Garbage collection.** Every new reference edge is visited by `__traverse__`. Cycles through request state, the request, the batch, and the application are collected, as the existing `request_batch_bind_app_propagates_to_getitem_and_iter_and_collects_cycles` test checks.
- **Path parameters.** `request.path_params` returns a fresh `dict` with the same keys and values. One name maps to one shared `str` object across requests and threads while the table has room, as today.
- **Cache-line isolation.** Isolation changes no behaviour, public signature, or wire byte. `ShmDispatcher::correlation_shard` keeps returning `&Mutex<InFlightRequests>`.
- **Rust visibility.** Rust `pub` items are internal, per the root spec.

### Architecture

No component gains a responsibility. The per-batch cached app reference adds a private `AppBinding` enum inside `request.rs`. The interned-name lookup changes storage layout only. Isolation wraps fields in the existing `CacheLine` type, which is 64-byte aligned, or 128 on Apple Silicon, or gives `ServerState` the same alignment.[^cache-line] The tools gain two free-threaded targets and one scenario.[^targets]

### Non-Goals / Out-of-Scope

| Item | Reason |
| --- | --- |
| Changing the allocator of any extension or the server | Rejected by the root spec; t08 only measures.[^allocator] |
| Acting on t08 findings | They feed a later plan. |
| Making shared name strings immortal | Not one of the candidates; t08 may list it as a follow-up. |
| Removing the per-request `Arc::clone` of `ServerState` | A larger change than isolation; outside R12.2. |
| Changing `make bench-ft` | A make target keeps its meaning under the non-breaking rule. |
| Load-generator pinning in the harness | t08 measures load-generator saturation without changing the harness. |
| Lowering `kernel.perf_event_paranoid` | A host-wide security setting that only the machine owner changes. |
| Results tables or throughput figures in a knowledge chapter | The root measurement rule; results live in the research note, which is removed when the plan is archived. |

### Failure Modes / Invariants

- A request kept alive after its batch is released still resolves `url_for`, because the request holds the batch and the batch holds the application.
- `RequestBatch.__clear__` drops the application only when the batch is in unreachable garbage. A reachable request keeps its batch reachable through `Request.__traverse__`.
- The name table never holds its insert lock across a Python allocation, so a waiting thread cannot stall a free-threaded stop-the-world pause.
- A reader of the name table sees only filled slots, because the count is published with `Release` after the slot is set and read with `Acquire`.
- A benchmark run on a loaded host is discarded and repeated, per chapter 1's Quiet-Host Rule.
- If the GIL re-enables at import, the strict flag makes the free-threaded server fail to start, and the run is invalid. t02 then stops and reports the suspect extensions; every later benchmark needs a working free-threaded server.
- A rebuild that changes the shared environment's checksums stops the task.

## 3. Documentation & OKF Knowledge Plan

`[0/1 files documented]`

| File | Change | Task |
| --- | --- | --- |
| `knowledge/testing/benchmarks-and-free-threaded.md`[^bench-knowledge] | The benchmark targets section's `make bench-ft` row names `vtb-ft-native-1w`, `-4w`, and `-8w` and the strict flag; the harness section's `scenarios.py` bullet names `path_param` | t01 |

t01 rebases its two edits on the text chapters 1, 2, and 6 leave in that file, and finds them by section heading, because chapter 1 adds a section. No knowledge chapter records a result or links the research note.

The research note `research/free-threaded-contention.md` is created by t02 and extended by t03 to t08. It holds every results table and is removed when the plan is archived.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R12.1 | ch12:t01, ch12:t02 |
| R12.2 | ch12:t03, ch12:t04, ch12:t05, ch12:t06, ch12:t07 |
| R12.3 | ch12:t08 |

## 5. Implementation Plan

`/flow:implement` runs t01 to t08 in order; they share the research note and the quiet host. t05's selection list tells t06 and t07 which sites to pad.

- [ ] **ch12:t01** — Free-threaded targets at one and eight threads and a path-parameter scenario. ([t01-ft-targets-and-path-scenario.md](tasks/t01-ft-targets-and-path-scenario.md))
- [ ] **ch12:t02** — Free-threaded and GIL release baseline. ([t02-ft-baseline.md](tasks/t02-ft-baseline.md))
- [ ] **ch12:t03** — Per-batch cached app reference. ([t03-batch-app-binding.md](tasks/t03-batch-app-binding.md))
- [ ] **ch12:t04** — Lock-free interned-name lookup. ([t04-path-param-name-table.md](tasks/t04-path-param-name-table.md))
- [ ] **ch12:t05** — Layout print and contention profile that select isolation sites. ([t05-layout-and-contention-profile.md](tasks/t05-layout-and-contention-profile.md))
- [ ] **ch12:t06** — Cache-line isolation of dispatcher shards. ([t06-dispatcher-shard-isolation.md](tasks/t06-dispatcher-shard-isolation.md))
- [ ] **ch12:t07** — Cache-line isolation of admission counters and the server-state reference count. ([t07-admission-and-state-isolation.md](tasks/t07-admission-and-state-isolation.md))
- [ ] **ch12:t08** — Allocator contention and worker scaling research note. ([t08-allocator-and-scaling-note.md](tasks/t08-allocator-and-scaling-note.md))

Chapter check, under 60 seconds on a warm build:

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check tools/benchmarks src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
uv run --no-sync pytest src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/ffi/test_request_url_for.py -q --tb=short
(
  PY="$PYO3_PYTHON"
  export PYTHONHOME="$("$PY" -c 'import sys; print(sys.base_prefix)')"
  export PYTHONPATH="$PWD/src/py:$("$PY" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  export LD_LIBRARY_PATH="$("$PY" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  export PYO3_PYTHON="$(realpath "$PY")"
  cd src/rs
  cargo clippy -p vertebra-py -p vertebra-http --all-targets -q -- -D warnings
  cargo test -p vertebra-py --lib -q -- request::tests headers::tests
)
```

Benchmarks, profiles, free-threaded test runs, and full suites are named per task and are not part of this check.

## 6. Current State & Remaining Plan Snapshot

- State: planned. Starts after ch09 and ch11 land.
- All eight tasks are open, and all run. t05's selection decides which sites t06 and t07 pad; a task with no selected site completes with no code change.
- t05 and t08 need `kernel.perf_event_paranoid` at 1 or lower for `perf`; the host reports 4. Only the machine owner changes it. Without it, t05 selects sites from the printed layout and t08 attributes CPU with `pidstat` and `mpstat` alone.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^allocator]: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
[^bench-env]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
[^request-batch]: repo:src/rs/vertebra-py/src/request.rs::RequestBatch
[^path-names]: repo:src/rs/vertebra-py/src/headers.rs::PATH_PARAM_NAMES
[^worker]: repo:src/py/vertebra/server/worker.py::Worker
[^bridge-shards]: repo:src/rs/vertebra-http/src/dispatcher/bridge.rs::BridgeCorrelation
[^shm-shards]: repo:src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher
[^backpressure]: repo:src/rs/vertebra-http/src/backpressure.rs::BackpressureMetrics
[^server-state]: repo:src/rs/vertebra-http/src/server.rs::ServerState
[^cache-line]: repo:src/rs/vertebra-core/src/buffer.rs::CacheLine
[^targets]: repo:tools/benchmarks/targets.py
[^makefile]: repo:Makefile
[^bench-knowledge]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
