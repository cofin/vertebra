---
type: Task
id: "ch08:t10"
chapter_id: ch08-agent-mcp-wasm-typescript
title: "Cross-stack release and free-threaded benchmark gate vs ch01:t01"
description: "Run final release (make build) and free-threaded (.venv-ft) benchmark and contention gates comparing against ch01:t01 baselines, verify dist/webmcp.js size reduction, and sync testing/benchmarks-and-free-threaded.md."
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch01:t01"
  - "ch06:t02"
  - "ch06:t03"
  - "ch06:t04"
  - "ch06:t06"
  - "ch06:t07"
  - "ch06:t08"
  - "ch06:t09"
  - "ch06:t10"
  - "ch07:t01"
  - "ch07:t02"
  - "ch07:t03"
  - "ch07:t04"
  - "ch07:t05"
  - "ch07:t06"
  - "ch07:t07"
  - "ch07:t08"
  - "ch07:t09"
  - "ch07:t10"
  - "ch07:t11"
  - "ch07:t12"
  - "ch08:t01"
  - "ch08:t02"
  - "ch08:t03"
  - "ch08:t04"
  - "ch08:t05"
  - "ch08:t06"
  - "ch08:t07"
  - "ch08:t08"
  - "ch08:t09"
read_set:
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
files:
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests:
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 90
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch08-spec
    resource: ../spec.md
    title: "Chapter 08 specification"
  - id: root-spec
    resource: ../../../spec.md
    title: "Root specification acceptance scenarios"
  - id: know-bench
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmarks and free-threaded verification OKF chapter"
  - id: test-ft-gil
    resource: repo:src/py/tests/unit/test_freethreaded_gil.py
    title: "Free-threaded Python GIL verification tests"
  - id: test-ft-hotpath
    resource: repo:src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
    title: "Hot-path dispatch and free-threaded contention tests"
tags:
  - benchmarks
  - freethreaded
  - release
  - verification
  - okf
---

# ch08:t10: Cross-stack release and free-threaded benchmark gate vs ch01:t01

## Objective & Scope Boundary

Implement R8.10 and finalize R8.9 by executing the release (`make build`) and free-threaded (`.venv-ft`) benchmark verification gate against the `ch01:t01` baselines, verifying `dist/webmcp.js` size savings, and syncing `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` in present tense[^ch08-spec][^root-spec][^know-bench]. Do not alter production code here; route any measured regression back to its owning task before closing.

## Bounded Read Manifest

- `.agents/bundles/specs/repo-wide-performance-and-debloat/spec.md` — acceptance scenarios and baseline targets[^root-spec].
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — current benchmark workflow and free-threaded guidance[^know-bench].
- `src/py/tests/unit/test_freethreaded_gil.py` and `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` — free-threaded verification suites[^test-ft-gil][^test-ft-hotpath].

## Contracts & Edge Cases

- **Release benchmark comparison (`make build`)**:
  - Run `make build` once to compile release Rust extensions and `@vertebra/client` bundles.
  - Run `make bench`, `make bench-micro`, and `make bench-check BASELINE=pre-perf-20261219` against the release baseline recorded in `ch01:t01`[^root-spec].
  - Capture post-optimization adapter reports with `uv run --no-sync --group bench python -m tools.benchmarks.adapters.{sql,storage}` `capture` and compare each candidate JSON via `compare --candidate <post-json> --baseline tools/benchmarks/baselines/pre-perf-20261219/<file>.json` (`sql-sqlite.json`, `sql-duckdb.json`, `sql-sqlspec-sqlite.json`, `storage-memory.json`, `storage-local.json`); conditionally run `tools.benchmarks.adapters.cache` `capture` + `compare --candidate <post-json> --baseline tools/benchmarks/baselines/pre-perf-20261219/cache-resp.json` when `REDIS_URL`/`VALKEY_URL` is configured and the baseline artifact exists.
  - Verify `src/ts/vertebra-client/dist/webmcp.js` shows the expected ~75 KB size reduction vs `ch01:t01` baseline.
- **Free-threaded `3.14t`/`3.15t` verification (`.venv-ft`)**:
  - Run `make bench-ft` and execute `test_freethreaded_gil.py` plus `test_hotpath_dispatch_and_freethreaded.py` under `.venv-ft`, verifying `sys._is_gil_enabled() is False` and zero multi-threaded contention failures across `WASMPluginHost`, `MCPAuthPolicy`, `MCPTokenProvider`, `SkillCatalog`, `OrderedDict` caches, and core runtime structures[^test-ft-gil][^test-ft-hotpath].
- **27th OKF knowledge chapter sync**: Update `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` in present tense documenting the release and `.venv-ft` benchmark verification commands, regression check thresholds, and observed post-optimization verification workflow (no historical changelog prose), then validate with `flow okf validate --strict --json`[^know-bench].

## Test Matrix

| Case | Command / File | Assertion |
|---|---|---|
| Release cross-stack perf vs `ch01:t01` | `make bench`, `make bench-micro`, `make bench-check BASELINE=pre-perf-20261219`, `--group bench` `tools.benchmarks.adapters.{sql,storage}` (and conditional `cache`) `capture` + `compare` | Targeted hot paths meet or exceed +20% gains with zero regression threshold failures against `tools/benchmarks/baselines/pre-perf-20261219/`. |
| Free-threaded `3.14t`/`3.15t` safety & perf | `make bench-ft`, `test_freethreaded_gil.py`, `test_hotpath_dispatch_and_freethreaded.py` | GIL remains disabled (`sys._is_gil_enabled() is False`); all contention tests and benchmarks pass. |
| WebMCP bundle & OKF strict gate | `ls -lh src/ts/vertebra-client/dist/webmcp.js`, `flow okf validate --strict --json` | `dist/webmcp.js` reflects ~75 KB reduction; all 27 OKF chapters validate cleanly. |

## Verification

```bash
make build
make bench-micro
make bench-check BASELINE=pre-perf-20261219
mkdir -p /tmp/post-perf-20261219
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --no-external --output /tmp/post-perf-20261219/sql-sqlite.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql compare --candidate /tmp/post-perf-20261219/sql-sqlite.json --baseline tools/benchmarks/baselines/pre-perf-20261219/sql-sqlite.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine duckdb --dsn :memory: --no-external --output /tmp/post-perf-20261219/sql-duckdb.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql compare --candidate /tmp/post-perf-20261219/sql-duckdb.json --baseline tools/benchmarks/baselines/pre-perf-20261219/sql-duckdb.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlspec --sqlspec-engine sqlite --dsn :memory: --no-external --output /tmp/post-perf-20261219/sql-sqlspec-sqlite.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql compare --candidate /tmp/post-perf-20261219/sql-sqlspec-sqlite.json --baseline tools/benchmarks/baselines/pre-perf-20261219/sql-sqlspec-sqlite.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.storage capture --backend memory --no-external --output /tmp/post-perf-20261219/storage-memory.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.storage compare --candidate /tmp/post-perf-20261219/storage-memory.json --baseline tools/benchmarks/baselines/pre-perf-20261219/storage-memory.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.storage capture --backend local --root /tmp/vtb-bench-storage --no-external --output /tmp/post-perf-20261219/storage-local.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.storage compare --candidate /tmp/post-perf-20261219/storage-local.json --baseline tools/benchmarks/baselines/pre-perf-20261219/storage-local.json
make bench-ft
.venv-ft/bin/pytest src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short
flow okf validate --strict --json
```

## Acceptance Criteria

- Release (`make build`) and `.venv-ft` benchmarks verify targeted performance improvements against `ch01:t01` baselines with zero regressions.
- Free-threaded `3.14t`/`3.15t` tests pass with `sys._is_gil_enabled() is False` and zero locking/race failures.
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` is synced in present tense and `flow okf validate --strict --json` exits 0.

[^ch08-spec]: `../spec.md`
[^root-spec]: `../../../spec.md`
[^know-bench]: `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`
[^test-ft-gil]: `src/py/tests/unit/test_freethreaded_gil.py`
[^test-ft-hotpath]: `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py`
