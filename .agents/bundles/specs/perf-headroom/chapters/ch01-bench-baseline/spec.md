---
type: Spec
parent_flow: perf-headroom
chapter_id: ch01-bench-baseline
title: Benchmark Baseline
description: Create the isolated release environment every chapter builds and tests in, point the router Criterion benchmark at the production lookup, run static_serving from make rs-bench, and record a release baseline note.
status: stable
state: planned
planning_status: complete
depends_on_chapters: []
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
    title: "Ranked speed-ups and the missing end-to-end baseline"
  - id: router
    resource: repo:src/rs/vertebra-http/src/routing.rs::Router
    title: "Router with resolve_method, lookup_method, and lookup"
  - id: resolve-route
    resource: repo:src/rs/vertebra-http/src/response.rs::resolve_route
    title: "Ingress route resolution calls Router::resolve_method"
  - id: throughput-bench
    resource: repo:src/rs/vertebra-http/benches/server_throughput.rs
    title: "Router, direct dispatch, and bridge dispatch Criterion groups"
  - id: static-bench
    resource: repo:src/rs/vertebra-http/benches/static_serving.rs
    title: "Discovery and static asset Criterion group"
  - id: makefile
    resource: repo:Makefile
    title: "build, rs-test, rs-bench, bench-run, and bench-micro targets"
  - id: http-cargo
    resource: repo:src/rs/vertebra-http/Cargo.toml
    title: "vertebra-server binary and its features"
  - id: bench-cli
    resource: repo:tools/benchmarks/cli.py
    title: "End-to-end server benchmark runner, its -d/-w/-c defaults, and JSONL rows"
  - id: targets
    resource: repo:tools/benchmarks/targets.py
    title: "Server and data benchmark targets"
  - id: sql-cli
    resource: repo:tools/benchmarks/adapters/sql/cli.py
    title: "SQL adapter capture and comparator check"
  - id: storage-bench
    resource: repo:tools/benchmarks/adapters/storage.py
    title: "Storage adapter capture"
  - id: micro
    resource: repo:tools/benchmarks/micro.py
    title: "Python micro-benchmarks and import timings"
  - id: find-binary
    resource: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
    title: "Server binary lookup: VERTEBRA_SERVER_BINARY, then CARGO_TARGET_DIR"
  - id: pyproject
    resource: repo:pyproject.toml
    title: "Root [tool.maturin] for _vertebra, dependency groups, and editable extension sources"
tags: [benchmarks, criterion, baseline, routing, environment]
---

# Benchmark Baseline

<!-- truth: start -->
- Every build, test run, and benchmark in this plan runs in a worktree-local environment at `.tmp/venv-bench`, entered with `source .tmp/bench-env.sh` from the worktree root.
- The shared `.venv` is never built into or tested against; one checksum file over its `.pth` files and its sorted `*.dist-info` names proves it after every rebuild.
- The Release Benchmark Environment section stands on its own: a chapter that needs only the environment, not the baseline numbers, uses that section alone.
- Rebuilds use three named commands: one companion extension, `_vertebra`, or the server binary, each in release mode.
- ch01:t01 creates the environment before any source change, so every later Verification block can source it.
- The `router` Criterion group measures `Router::resolve_method`, the lookup the ingress calls, on a hit and a miss across 100 routes.
- `make rs-bench`, and therefore `make bench-baseline` and `make bench-check`, run `static_serving` beside `server_throughput` and `sse_hub`.
- One baseline note, `research/baseline_<YYYYMMDD>.md`, records five quiet-host rounds of server, SQL, storage, and micro-benchmarks, plus one Criterion run saved as `perf-headroom`.
- Each recorded metric carries its median, minimum, maximum, and spread, where spread is maximum minus minimum across rounds.
- A later task takes its before number from an interleaved run on its parent commit with the Baseline Command Set flags; the note is the host and drift reference, not the before number.
- `Router::lookup` stays in this chapter; ch09 removes it.
<!-- truth: end -->

## 1. Specification, Context & Provenance

After this chapter, an isolated release environment exists in the worktree, the router benchmark times the production lookup, `make rs-bench` covers every `vertebra-http` benchmark, and a recorded release baseline exists. The plan's research ran no end-to-end benchmark, because no release server binary existed.[^headroom]

Verified at `plan_commit`:

- `resolve_route` in `response.rs` calls `Router::resolve_method`.[^resolve-route] The `router/lookup_static_100_routes` case calls `Router::lookup`, which no production path calls.[^router][^throughput-bench]
- `make rs-bench` runs `server_throughput` and `sse_hub` from `vertebra-http`; it skips the declared `static_serving` benchmark.[^makefile][^static-bench]
- The `server_throughput.rs` header says `bridge_dispatch` uses "arena + slab". The dispatcher submits through `BatchBridge::submit_inprocess_batch`, which writes no slab.
- The worktree `.venv` is a symlink to the primary checkout's environment. Its editable `.pth` files point at the primary checkout's `src/py`.[^pyproject]
- `maturin develop` installs into whichever environment `uv run` selects. Run with the default `.venv`, it would repoint the shared environment at this worktree.
- The `Makefile` puts the worktree's `.venv/bin` first on `PATH`, and that directory holds `python`, `maturin`, and `vtb` from the shared environment. Every Python tool in the recipes runs through `uv run`, which puts the selected environment's `bin` ahead of it.[^makefile]
- `pyproject.toml` puts `src/py` on pytest's path, so tests import the worktree's `vertebra` package. That package has no compiled extensions until environment step 3 builds them.[^pyproject]
- `vertebra-py` has no `pyproject.toml`; the root `[tool.maturin]` builds `vertebra._vertebra` from `src/rs/vertebra-py/Cargo.toml`. Each of the 16 companion crates has its own `pyproject.toml`.[^pyproject]
- `Makefile::build` builds the server with `cargo build --workspace`, excluding `vertebra-py` and the 16 companion crates, `--release --features vertebra-http/python,vertebra-http/tls,vertebra-http/compression,vertebra-http/http3`.[^makefile] The binary is `vertebra-server` in `vertebra-http`.[^http-cargo] `cargo build -p vertebra-http --features python,tls,compression,http3` resolves a different feature set for `vertebra-db`: the workspace build enables its empty `default` feature and the single-package build does not. The first single-package server build after `make build` therefore recompiles `vertebra-db` and `vertebra-http` with no code difference; later single-package builds reuse those artifacts.
- `find_server_binary` returns `VERTEBRA_SERVER_BINARY` when it is set. Otherwise it returns `$CARGO_TARGET_DIR/release/vertebra-server`, then `debug/`, when the file exists, then the packaged `bin/` copy, then the newest build under the repository.[^find-binary]
- `tools.benchmarks run` defaults to `-d 10 -w 2 -c 128`; none of the chosen scenarios sets its own concurrency levels.[^bench-cli]
- No `vtb` or data target in `tools/benchmarks/targets.py` speaks HTTP/2; every one is `protocol="http1"`.[^targets]

Relevant knowledge: [Project Workflow](../../../../knowledge/workflow.md) and [Benchmarks and Free-Threaded Testing](../../../../knowledge/testing/benchmarks-and-free-threaded.md).

## 2. Requirements, Concrete Contracts & Architecture

| ID | Requirement | Tasks |
| --- | --- | --- |
| R1.1 | The router Criterion benchmark measures `Router::resolve_method`, the lookup the server calls. | ch01:t02 |
| R1.2 | `make rs-bench` and `make bench-check` run the `static_serving` benchmark. | ch01:t03 |
| R1.3 | A release build exists and a baseline note records `make bench`, the SQL and storage adapter captures, `make rs-bench`, and `make bench-micro`. | ch01:t01, ch01:t04 |

### Router Benchmark Contract

The `router` group in `server_throughput.rs` holds two cases on the same 100-route table:

| Case id | Call | Expected resolution |
| --- | --- | --- |
| `resolve_method_static_100_routes` | `resolve_method(&Method::GET, "/api/v1/resource/50")` | `RouteResolution::Matched` |
| `resolve_method_miss_100_routes` | `resolve_method(&Method::GET, "/api/v1/missing")` | `RouteResolution::NotFound` |

Each case asserts its expected resolution once before timing, so a broken table fails `--test` mode.

### Release Benchmark Environment

This section stands on its own. A chapter that needs only the environment, not the baseline numbers, follows this section and nothing else in this spec. ch01:t01 runs steps 1 to 4 once per worktree. A later chapter runs them itself only when `.tmp/bench-env.sh` or `.tmp/venv-bench` is missing. Run every step from the worktree root. `.tmp/` is ignored by Git, so the environment, captures, and scratch scripts never reach a commit.

The entry point is `.tmp/bench-env.sh`. Every Verification block and chapter check in this plan starts with `source .tmp/bench-env.sh` and takes the interpreter from `$PYO3_PYTHON`, never `.venv/bin/python`. It sets:

| Name | Value | Effect |
| --- | --- | --- |
| `UV_PROJECT_ENVIRONMENT` | `<worktree>/.tmp/venv-bench` | `uv sync`, `uv run`, and `maturin develop --uv` use this environment, not the shared `.venv` |
| `PYO3_PYTHON` | `$UV_PROJECT_ENVIRONMENT/bin/python` | PyO3 builds link this interpreter; commands that need Python run it |
| `CARGO_TARGET_DIR` | `<worktree>/src/rs/target` | Cargo and `find_server_binary` use the worktree's own build |
| `VIRTUAL_ENV`, `VERTEBRA_SERVER_BINARY` | unset | An activated environment cannot redirect `uv`; `find_server_binary` falls through to `CARGO_TARGET_DIR` |

`<worktree>` is `$(git rev-parse --show-toplevel)`, evaluated each time the file is sourced.

1. Write the entry point. The quoted heredoc writes the `$(...)` text literally, so it is evaluated when sourced:

   ```bash
   mkdir -p .tmp
   cat > .tmp/bench-env.sh <<'EOF'
   _vtb_root="$(git rev-parse --show-toplevel)"
   export UV_PROJECT_ENVIRONMENT="$_vtb_root/.tmp/venv-bench"
   export PYO3_PYTHON="$UV_PROJECT_ENVIRONMENT/bin/python"
   export CARGO_TARGET_DIR="$_vtb_root/src/rs/target"
   unset VIRTUAL_ENV VERTEBRA_SERVER_BINARY _vtb_root
   EOF
   ```

2. Record the shared environment before building. Two files hold the record:

   | File | Holds |
   | --- | --- |
   | `.tmp/bench/shared-venv-pth.sha256` | One checksum file listing both inputs: the hash of every editable `.pth` file, and the hash of every `*.dist-info/METADATA` file, whose path carries the distribution's name and version |
   | `.tmp/bench/shared-venv-dist-info.sha256` | The hash of the sorted `*.dist-info` directory names, read from standard input |

   ```bash
   mkdir -p .tmp/bench/baseline
   site="$(readlink -f .venv)/lib/python3.12/site-packages"
   sha256sum "$site"/*.pth "$site"/*.dist-info/METADATA > .tmp/bench/shared-venv-pth.sha256
   (cd "$site" && ls -1d *.dist-info | sort | sha256sum) > .tmp/bench/shared-venv-dist-info.sha256
   ```

   Two commands check the record. The checksum check catches a rewritten editable link and a removed, upgraded, or reinstalled distribution (its `METADATA` path disappears or its content changes); it prints only `OK` lines when nothing changed:

   ```bash
   sha256sum -c .tmp/bench/shared-venv-pth.sha256
   ```

   The names check catches any change to the set of distribution names, including an added one; it prints nothing when nothing changed:

   ```bash
   (cd "$(readlink -f .venv)/lib/python3.12/site-packages" && ls -1d *.dist-info | sort | sha256sum) | diff - .tmp/bench/shared-venv-dist-info.sha256
   ```

   Every block that rebuilds ends with the first command; other chapters call only that one. `sha256sum -c` cannot hash a live directory listing, so the second command, which also catches an added distribution, runs in step 4 and in ch01:t04 before and after the rounds.

3. Create and fill the environment, then build release artifacts. `make build` runs `ts-build`, the release `cargo build`, `maturin develop --uv -r` for `_vertebra` and all 16 companion extensions, and `uv build`.[^makefile]

   Before building, check free space on the filesystem that holds the worktree with `df -B1G --output=avail .`. The worktree has no Rust target directory yet. A full release build of the workspace plus the environment is estimated at tens of gigabytes (the primary checkout's target directory, which also holds debug builds, is over 100 GB). If the printed value is below `60`, stop and report it; delete nothing.

   ```bash
   source .tmp/bench-env.sh
   uv sync --frozen --python 3.12 --all-extras --group bench --group duckdb --group bench-comparators
   make ts-install
   make build
   make bench-tools
   ```

4. Confirm isolation. Every printed path starts with `<worktree>/src/py/vertebra/`, both files exist, the checksum check prints only `OK` lines, and the names check prints nothing.

   ```bash
   source .tmp/bench-env.sh
   "$PYO3_PYTHON" -c "import vertebra, vertebra._vertebra as a, vertebra._duckdb as b, vertebra._sqlite as c, vertebra._storage as d; print(vertebra.__file__, a.__file__, b.__file__, c.__file__, d.__file__)"
   test -x src/rs/target/release/vertebra-server && test -x "$UV_PROJECT_ENVIRONMENT/bin/vtb"
   sha256sum -c .tmp/bench/shared-venv-pth.sha256
   (cd "$(readlink -f .venv)/lib/python3.12/site-packages" && ls -1d *.dist-info | sort | sha256sum) | diff - .tmp/bench/shared-venv-dist-info.sha256
   ```

#### Rebuilding inside the environment

After a Rust edit, rebuild only with these three commands, after `source .tmp/bench-env.sh`. Each builds in release mode. `make dev`, `make dev-ext`, and `make install` never run: the first two produce debug builds, and `make install` rebuilds `.venv`.

| Name | Rebuilds | Command |
| --- | --- | --- |
| One companion extension | `vertebra._<ext>` from `src/rs/vertebra-<ext>` | `uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-<ext>/Cargo.toml` |
| `_vertebra` | `vertebra._vertebra` from `src/rs/vertebra-py`, through the root `[tool.maturin]` | `uv run --no-sync maturin develop --uv -r` |
| Server binary | `src/rs/target/release/vertebra-server` | `(cd src/rs && cargo build --release -p vertebra-http --features python,tls,compression,http3)` |

A `vertebra-core` change reaches `_vertebra`, the server binary, and the companion extensions that depend on it; rebuild each artifact the task's benchmark or tests load. A block that rebuilds ends with `sha256sum -c .tmp/bench/shared-venv-pth.sha256`. Once the environment is sourced, `uv run --no-sync pytest ...` runs against it.

#### Cargo commands that link Python

Cargo test and bench commands that link the interpreter (`vertebra-py`, `vertebra-http` with its default `python` feature, `vertebra-core --features pyo3`) set the embedded-interpreter variables `Makefile::rs-test` sets.[^makefile] Compute them once from `$PYO3_PYTHON` inside a subshell, so `PYTHONHOME` never reaches later `uv run` commands:

```bash
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs && cargo test -p vertebra-py --lib
)
```

The last line is the block's own cargo command.

### Quiet-Host Rule

This is the single quiet-host definition for the plan; ch11 and ch12 cite it by this heading. A round (a benchmark run, an A/B pair, or a Criterion run) starts only when both checks pass:

- **Process check.** This command prints nothing:

  ```bash
  pgrep -af '[c]argo (build|test|bench|clippy|install)|[r]ustc|[m]aturin|[p]ytest|[v]itest|[o]ha |[h]2load|[v]ertebra-server'
  ```

  Run it as its own command, with nothing else on its command line: no `&&`, no `;`, no other command in the same tool call. The agent's shell wraps the whole command text, so any other word on that line (for example `which oha h2load`, a `cp` that names `vertebra-server`, or `cargo bench`) appears in the wrapping shell's arguments and matches. The bracketed first letters keep the pattern from matching the `pgrep` process alone, not a wrapping shell that carries other words.
- **Load check.** The first field of `/proc/loadavg` is below `2.0`. This host has 12 logical CPUs and idles between 1.1 and 1.9 with interactive sessions open.

If either check fails, recheck both every minute for at most 30 minutes. After 30 minutes, stop and ask the user with a structured choice: wait longer, run anyway and mark the round noisy in the note, or stop.

After the round, rerun only the process check, again as its own command; the round itself raises the load average, so it is not rechecked. If the process check prints a process this round did not start, discard the round and run it again. Record each round's start load average, every round marked noisy, and every discarded round in the note.

### Baseline Command Set

Run five rounds, `r` from 1 to 5, in one shell after `source .tmp/bench-env.sh`. Each round runs every step in this order, so drift spreads across all metric kinds. A later task that needs a before and after number reuses the command and flags for its metric from this set.

```bash
R=".tmp/bench/baseline/r$r"; mkdir -p "$R"; cut -d' ' -f1 /proc/loadavg > "$R/loadavg"
TARGETS=vtb-embedded-native,vtb-embedded-asgi,vtb-shm-native-1w,vtb-shm-native-4w \
  SCENARIOS=hello,json,body_1k,body_10k,body_100k \
  BENCH_ARGS="-d 10 -w 2 -c 128 -o $R/server.jsonl --note perf-headroom-baseline-r$r" make bench-run
VTB_BENCH_DB_BACKEND=sqlite VTB_BENCH_DB_DSN="$PWD/.tmp/bench/vtb-bench.db" \
  TARGETS=vtb-data-embedded-native-1w,vtb-data-shm-native-4w SCENARIOS=db \
  BENCH_ARGS="-d 10 -w 2 -c 128 -o $R/data.jsonl --note perf-headroom-baseline-r$r" make bench-run
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine duckdb --dsn :memory: --iterations 1000 --warmup 100 --output "$R/duckdb.json"
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlspec --sqlspec-engine duckdb --dsn :memory: --iterations 1000 --warmup 100 --output "$R/sqlspec-duckdb.json"
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --iterations 1000 --warmup 100 --output "$R/sqlite-memory.json"
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn "$PWD/.tmp/bench/adapter-sqlite.db" --iterations 1000 --warmup 100 --output "$R/sqlite-file.json"
uv run --no-sync python -m tools.benchmarks.adapters.sql check --report "$R/duckdb.json" --report "$R/sqlspec-duckdb.json" --report "$R/sqlite-memory.json" --report "$R/sqlite-file.json" > "$R/sql-check.txt" || true
uv run --no-sync python -m tools.benchmarks.adapters.storage capture --backend local --root "$PWD/.tmp/bench/storage-root" --iterations 500 --warmup 50 --output "$R/storage-local.json"
uv run --no-sync python -m tools.benchmarks.adapters.storage capture --backend memory --iterations 500 --warmup 50 --output "$R/storage-memory.json"
uv run --no-sync --group bench python -m tools.benchmarks.micro --json --iterations 1000 > "$R/micro.json"
```

`make bench` is `make build` followed by `make bench-run`. The build runs once, in environment step 3, and each round calls `make bench-run`.[^makefile][^bench-cli] `-d 10 -w 2 -c 128` are the runner's defaults, written out so the note and later runs name them.[^bench-cli] The SQL captures and the comparator check use the SQL adapter CLI;[^sql-cli] the storage captures use the storage adapter CLI.[^storage-bench] `make bench-micro` runs the same micro module, here with `--json` at its default 1000 iterations.[^micro]

After round 5, run the `make rs-bench` benchmark set once with a saved Criterion baseline. Criterion's own samples serve as its repetitions. Explicit `--bench` flags keep the library test harness from receiving `--save-baseline`. The subshell sets the embedded-interpreter variables as in Cargo commands that link Python.

```bash
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo bench -p vertebra-core --features compression --bench spsc --bench ring_throughput --bench codec --bench shm_transport -- --save-baseline perf-headroom \
    && cargo bench -p vertebra-http --bench server_throughput --bench static_serving --bench sse_hub -- --save-baseline perf-headroom \
    && cargo bench -p vertebra-postgres --bench postgres_native --locked -- --save-baseline perf-headroom
)
```

### Aggregation Rule

For each metric, take its five round values and record the median, minimum, maximum, and spread. Spread is the maximum minus the minimum, in the metric's own unit, the same quantity the root Keep rule uses. A scratch script under `.tmp/bench/` may do the arithmetic; it is never committed.

Server rows are keyed by `target`, `scenario`, and `concurrency` from the JSONL files. The runner prints an error and skips a failed scenario, so count rows per round.[^bench-cli] A key missing from any round goes under the note's gaps, not into a table.

For Criterion, read `src/rs/target/criterion/<id>/perf-headroom/estimates.json`. Record `median.point_estimate` and the `median.confidence_interval` bounds, in nanoseconds.

### Baseline Note Contract

The note lives at `.agents/bundles/specs/perf-headroom/research/baseline_<YYYYMMDD>.md`, dated on the day of round 1. It is the host and drift reference for this plan. A later task compares its own interleaved before and after runs, not against the note.

Frontmatter mirrors the two existing research notes:

- `type: Research`, `research_id: "baseline-<YYYYMMDD>"`, `scope: architecture`, `status: stable`, `state: promoted`, `promoted_to: "perf-headroom"`.
- `tags: [research, benchmarks, baseline, performance]`, `generated: { by: flow/0.40.0, at: <run end> }`.
- `verified:` holds one entry with `by: agent:flow-executor`, `at`, and `commit`, the short SHA the build used.
- `sources:` covers `repo:Makefile`, `repo:tools/benchmarks/cli.py`, `repo:tools/benchmarks/adapters/sql/cli.py`, `repo:tools/benchmarks/adapters/storage.py`, `repo:tools/benchmarks/micro.py`, and `repo:src/rs/Cargo.toml`, each with a footnote.

The body opens with a truth block of at most 40 lines. It states the commit, the host in one line, the rounds run and discarded, and which sections have gaps; it holds no metric values. These sections follow in order:

| Section | Required content |
| --- | --- |
| `## Host and Build` | Commit, run dates, CPU model, core count, kernel, glibc, Python, `rustc`, and the `oha --version` output. CPU governor, SMT state (`/sys/devices/system/cpu/smt/active`), and turbo state (`/sys/devices/system/cpu/intel_pstate/no_turbo` or `/sys/devices/system/cpu/cpufreq/boost`), each when readable or `unreadable`. The `[profile.release]` values in `src/rs/Cargo.toml`. The environment steps used. |
| `## Method` | The Baseline Command Set flags, including the explicit `-d`, `-w`, and `-c` values, each round's start load average, every round marked noisy, and every discarded round with its reason. |
| `## Server Scenarios` | One row per `vtb-embedded-native`, `vtb-embedded-asgi`, `vtb-shm-native-1w`, and `vtb-shm-native-4w` crossed with `hello`, `json`, `body_1k`, `body_10k`, and `body_100k`. Columns: requests per second (median, min, max, spread) and p50 and p99 latency medians in ms. |
| `## Database Scenario` | `db` on `vtb-data-embedded-native-1w` and `vtb-data-shm-native-4w` against SQLite, with the server-scenario columns. |
| `## SQL Adapter Cases` | Every case and driver in the four captures. DuckDB: `point_select_1` and `analytical_scan_1000` for `vertebra-duckdb-sync`, `vertebra-duckdb-async`, and `duckdb`, plus the `vertebra-sqlspec-duckdb-sync` capture. SQLite in memory and on file: `point_select_1`, `multi_row_select_10`, and `cursor_point_select_1` for `vertebra-sqlite-sync`, `vertebra-sqlite-async`, `sqlite3`, and `aiosqlite`. Columns: `median_ms` (median, min, max, spread), `p99_ms` median, and `ops_per_sec` median. |
| `## Comparator Check` | The `[PASS]`, `[ALLOW]`, `[FAIL]`, `[SKIP]`, and `[MISSING]` lines from round 3's `sql-check.txt`, and any line whose status differs between rounds. |
| `## Storage Adapter Cases` | `put`, `get`, and `range_read` at `4kib` and `1mib` for `vertebra-storage-sync`, `vertebra-storage-async`, and each comparator, on `local` and on `memory`, with the SQL columns. |
| `## Criterion Groups` | Every benchmark id the Criterion run produced, including `router/resolve_method_static_100_routes`, `router/resolve_method_miss_100_routes`, `direct_dispatch`, `bridge_dispatch`, `bridge_dispatch_adaptive`, every `static_serving` and `sse_hub` case, and the `vertebra-core` and `postgres` groups. Columns: median ns and its 95% interval. |
| `## Python Micro-Benchmarks` | Every `samples` entry in `micro.json`, with `median_ns` (median, min, max, spread), `p99_ns` median, and `ops_per_sec` median. The three `import_ms` timings with the same statistics. Arrow results when present, or the reason they were skipped. |
| `## Gaps` | Each expected row that no round produced, with the command's error text. `None` when every row exists. |

Every number appears once, in its table.

### Non-Goals / Out-of-Scope

- Removing `Router::lookup`, `Router::lookup_method`, or `RouterError` (ch09).
- HTTP/2, compression offload, header-encoding, and response-building Criterion cases (ch06).
- New micro-benchmark cases (ch04) and a storage `head` case (ch03).
- Free-threaded builds and baselines (ch12) and release-profile changes (ch11).
- A `tools/benchmarks/baselines/*.json` record; raw captures stay under `.tmp/bench/baseline/` for the life of this spec.
- Changing the defaults of `make bench-check` or any other make target.
- Recording baseline numbers in a knowledge chapter, `workflow.md`, or a skill file.

### Failure Modes / Invariants

- If `sha256sum -c .tmp/bench/shared-venv-pth.sha256` or the names check reports a change, stop. Report it to the user and do not repair the shared environment.
- If free space on the worktree's filesystem is below 60 GB before environment step 3 builds, stop and report it; delete nothing.
- A `uv run`, `uv sync`, `maturin`, or `make` call made without `source .tmp/bench-env.sh` can build into the shared environment. Every shell sources it first.
- A bare `python`, `maturin`, or `vtb` inside a `make` recipe resolves to the shared environment through the Makefile's `PATH`. Python tools run through `uv run --no-sync` or `"$PYO3_PYTHON"`.
- A round run while another workload is active is discarded and repeated, per the Quiet-Host Rule.
- A capture that fails because an optional comparator is missing still records the Vertebra drivers; the note names the missing comparator under gaps.
- `make rs-bench` exits non-zero if any listed benchmark fails to build or run.

## 3. Documentation & OKF Knowledge Plan

| File | Change | Task |
| --- | --- | --- |
| `knowledge/testing/benchmarks-and-free-threaded.md` | A closing section on release benchmarks in a linked worktree | ch01:t01 |
| `knowledge/workflow.md` | A `make rs-bench` line listing its Criterion benchmarks | ch01:t03 |
| `knowledge/testing/benchmarks-and-free-threaded.md` | `make rs-bench` row, the corrected `cargo bench` list, and the `router` cases | ch01:t03 |
| `specs/perf-headroom/research/baseline_<YYYYMMDD>.md` | New baseline note | ch01:t04 |

No task edits the sentence in `benchmarks-and-free-threaded.md` that says no throughput figures are recorded outside `tools/benchmarks/results/`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R1.1 | ch01:t02 |
| R1.2 | ch01:t03 |
| R1.3 | ch01:t01, ch01:t04 |

## 5. Implementation Plan

- [ ] **ch01:t01** — Release benchmark environment. ([t01-release-environment.md](tasks/t01-release-environment.md))
- [ ] **ch01:t02** — Router benchmark measures `resolve_method`. ([t02-router-resolve-bench.md](tasks/t02-router-resolve-bench.md))
- [ ] **ch01:t03** — `make rs-bench` runs `static_serving`. ([t03-rs-bench-static-serving.md](tasks/t03-rs-bench-static-serving.md))
- [ ] **ch01:t04** — Baseline note. ([t04-release-baseline.md](tasks/t04-release-baseline.md))

t01 runs first, so t02 and t03 verify inside the environment. t02 and t03 touch separate source files; t03 waits for t02 only so its knowledge text names the final case ids, and it edits the knowledge chapter after t01's closing section. t04 needs all three.

Chapter check (under 60 seconds on a warm build):

```bash
source .tmp/bench-env.sh
(
  py_home="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
  py_site="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  py_lib="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
  export PYTHONHOME="$py_home" PYTHONPATH="$PWD/src/py:$py_site" LD_LIBRARY_PATH="$py_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cd src/rs \
    && cargo fmt --all -- --check \
    && cargo clippy -p vertebra-http --all-targets -- -D warnings \
    && cargo bench -p vertebra-http --bench server_throughput --bench static_serving -- --test
)
flow okf validate
```

The baseline run is not part of this check; t04 names it.

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- This chapter is first in the stack: ch01, ch02, ch03, ch05, ch06, ch07, ch08, ch09, ch11, ch12, ch04, ch10. Every later chapter builds and tests in the environment t01 creates; ch11 and ch12 build their variants elsewhere, as the root Environment rule states.
- The first release build in t01 takes the longest step of the chapter. The baseline run in t04 takes about 90 minutes on a quiet host.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^router]: repo:src/rs/vertebra-http/src/routing.rs::Router
[^resolve-route]: repo:src/rs/vertebra-http/src/response.rs::resolve_route
[^throughput-bench]: repo:src/rs/vertebra-http/benches/server_throughput.rs
[^static-bench]: repo:src/rs/vertebra-http/benches/static_serving.rs
[^makefile]: repo:Makefile
[^http-cargo]: repo:src/rs/vertebra-http/Cargo.toml
[^bench-cli]: repo:tools/benchmarks/cli.py
[^targets]: repo:tools/benchmarks/targets.py
[^sql-cli]: repo:tools/benchmarks/adapters/sql/cli.py
[^storage-bench]: repo:tools/benchmarks/adapters/storage.py
[^micro]: repo:tools/benchmarks/micro.py
[^find-binary]: repo:src/py/vertebra/supervisor/_supervisor.py::find_server_binary
[^pyproject]: repo:pyproject.toml
