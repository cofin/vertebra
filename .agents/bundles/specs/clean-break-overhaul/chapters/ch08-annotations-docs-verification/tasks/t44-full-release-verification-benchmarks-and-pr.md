---
type: Task
id: "ch08:t44"
chapter_id: ch08-annotations-docs-verification
title: "Run full release, 3.14t/3.15t, and benchmark checks and prepare consolidated PR"
description: "Execute full release verification (make check, make docs), free-threaded Python 3.14t/3.15t builds (Linux x86_64 CXXFLAGS for grpcio, .venv-ft synced via --frozen --no-install-local --group build --group test, and all 17 PyO3 extensions built into src/rs/target-ft via maturin develop --uv), zero-skip free-threaded pytest, make bench-ft, and release before/after benchmarks (make build, make rs-bench, make bench-micro, make bench, make bench-diff); update harness/config contracts in benchmarks-and-free-threaded.md, draft the single clean PR closing all 19 issues, and hand off archival to flow spec closeout clean-break-overhaul --apply."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch08:t42"
read_set:
  - "Makefile:170-191"
  - "Makefile:400-465"
  - "Makefile:570-645"
  - ".github/workflows/ci.yml:400-406"
  - ".github/workflows/ci.yml:493-500"
  - ".agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md:140-260"
files:
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests:
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 95
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8847377d
sources:
  - id: makefile
    resource: "repo:Makefile"
    title: "Polyglot check, docs, build, and benchmark targets"
  - id: benchmarks-doc
    resource: "repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md"
    title: "Benchmarks and free-threaded Python verification chapter"
  - id: ft-tests
    resource: "repo:src/py/tests/unit/test_freethreaded_gil.py"
    title: "Free-threaded GIL-disabled verification tests"
tags:
  - verification
  - benchmarks
  - free-threaded
  - release
  - closeout
---

# ch08:t44 — Run Full Release, `3.14t`/`3.15t`, and Benchmark Checks and Prepare Consolidated PR

## Objective & Scope Boundary

Execute the complete release verification suite, free-threaded Python `3.14t`/`3.15t` extension builds, zero-skip GIL-disabled pytest verification, `make bench-ft`, and release before/after benchmarks across `feat/clean-break-overhaul`[^makefile][^ft-tests]. Update harness and configuration contracts in `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`, keeping throughput numbers strictly in `tools/benchmarks/results/` and the PR summary[^benchmarks-doc]. Verify `make review-check` and `flow okf validate` while `clean-break-overhaul` is active, prepare the pull request closing all 19 issues (`#339`–`#356`, `#359`), and hand off spec archival to `flow spec closeout clean-break-overhaul --apply`.

## Bounded Read Manifest

- `Makefile:170-191` — `dev` and `build` 17-extension `maturin develop --uv` loops (`EXTENSIONS`, `DEV_EXT_FLAGS_mysql`).
- `Makefile:400-465` — `lint`, `lint-all`, `stubtest`, `review-check`, `check`, and `docs` recipes.
- `Makefile:570-645` — `bench`, `bench-ft`, `bench-diff`, `rs-bench`, `bench-micro`, and `bench-check` recipes.
- `.github/workflows/ci.yml:400-406` and `.github/workflows/ci.yml:493-500` — Linux x86_64 free-threaded `CXXFLAGS` (`-include x86gprintrin.h`) and `uv sync --frozen --no-install-local --group ...` pattern.
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md:140-260` — benchmark baselines, no-in-repo-throughput invariant at line 150, free-threaded build/test sections, and harness contracts.

## Symbol & Signature Contracts

1. **Full Polyglot & Documentation Verification**:
   - Confirm zero remaining `from __future__ import annotations` lines across `src/py/vertebra`, `src/py/tests`, `tools`, and `docs`.
   - Run `make check` (`make dev` + `make lint` + `make rs-test` + `make ts-test` + `make coverage`).
   - Run `make docs` (docstring scan including `.pyi` overloads, diagram check, CLI docs check, Zensical build, postbuild, and artifact verification).
   - Confirm all 18 root exports in `src/ts/vertebra-client/src/index.ts` remain present and minified wheel bundle builds cleanly without wheel sourcemaps.
2. **Free-Threaded Python `3.14t` / `3.15t` Verification**:
   - Resolve `FT_PY` (`3.15t` if installed or installable, fallback `3.14t`) and mirror `.github/workflows/ci.yml:401-405,494-498`: on Linux x86_64 free-threaded builds export `CXXFLAGS="$(uv run --no-project --python "$FT_PY" python -c 'import sysconfig; print(sysconfig.get_config_var("CFLAGS") or "")') -include x86gprintrin.h"` (needed for `grpcio==1.86.0` GCC 15 C++ builds because `uv.lock` has no `cp314t`/`cp315t` `grpcio` wheels), then run `UV_PROJECT_ENVIRONMENT=.venv-ft uv sync --frozen --python "$FT_PY" --no-install-local --group build --group test`. Omit `--all-extras` (which pulls `embeddings` -> `fastembed` -> `onnxruntime==1.32.0`, lacking both an sdist and `cp315t` wheels) and keep `--no-install-local` (so `uv sync` does not double-compile all 17 Rust extensions into default `src/rs/target` before the `maturin develop --uv` loop); do NOT rely on `make bench-ft`, which passes `--no-dev` and omits `pytest` and PyO3 extension builds.
   - Build and install `_vertebra` plus all 16 companion PyO3 extensions into `.venv-ft` using `UV_PROJECT_ENVIRONMENT=.venv-ft VIRTUAL_ENV="$(pwd)/.venv-ft" PYO3_PYTHON="$(pwd)/.venv-ft/bin/python" CARGO_TARGET_DIR="$(pwd)/src/rs/target-ft" uv run --no-sync maturin develop --uv` (and `-m src/rs/vertebra-<ext>/Cargo.toml`, passing `--features test-server` for `mysql`).
   - Run a pre-pytest import probe under `.venv-ft/bin/python -X gil=0` importing all 17 extension modules (`vertebra._vertebra` plus the 16 companions) and asserting `sys._is_gil_enabled() is False`.
   - Run `.venv-ft/bin/python -X gil=0 -m pytest src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short -rs` asserting zero skipped extension modules (all 17 `_GIL_EXEMPT_MODULES`, Oracle, and PostgreSQL concurrent tests run and pass under `Py_GIL_DISABLED`).
   - Run `make bench-ft` separately afterward for free-threaded server benchmarks (keep throughput results in `tools/benchmarks/results/` and the PR summary).
3. **Release Before/After Benchmarks & Startup RSS**:
   - Run `make build` (release TS client, release Rust crates, release maturin extensions, wheel build).
   - Run `make rs-bench` (including `server_throughput` on `Router::resolve_method` and `static_serving`), `make bench-micro`, `make bench`, and `make bench-diff` (comparing against baseline `pre-refactor` or pre-overhaul baseline captured on the same machine).
   - Capture before/after metrics in `tools/benchmarks/results/` and the PR summary for HTTP throughput, HTTP/2 (`vtb-h2c`/`vtb-h2-tls`), direct DB-to-HTTP SQLSpec (`return_format="json_bytes"`), DuckDB `prepare_cached`, local storage `_resolve_local`, query parsing, and server startup RSS (distinguishing removed allocation capacity from measured resident memory).
4. **Harness Knowledge Update, PR Preparation & Post-Task Closeout**:
   - Update `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` strictly with harness and configuration contracts (`Makefile` `pre-refactor` baseline fix, `vtb-h2c`/`vtb-h2-tls` targets, `static_serving` in `make rs-bench`, locked `[profile.release]`, updated warm import timing, and `verified[0].at >= generated.at`). Honor line 150 ("No throughput figures are recorded in the repository outside `tools/benchmarks/results/`.") by recording verified throughput numbers only in `tools/benchmarks/results/` and the PR summary.
   - Verify `make review-check` and `flow okf validate` pass while `clean-break-overhaul` is still active; do NOT manually edit `.agents/bundles/log.md` or `.agents/bundles/specs/index.md` inside this task.
   - Verify Git hygiene: active branch is `feat/clean-break-overhaul` (not `main`), all commits are signed conventional commits (`commit.gpgsign=true`), zero untracked scratch files remain, and zero Git tags are created or modified.
   - Prepare the single clean pull request summary closing all 19 issues:
     `Closes #339, Closes #340, Closes #341, Closes #342, Closes #343, Closes #344, Closes #345, Closes #346, Closes #347, Closes #348, Closes #349, Closes #350, Closes #351, Closes #352, Closes #353, Closes #354, Closes #355, Closes #356, Closes #359`.
   - After synchronizing the task state and commit, run `flow spec closeout clean-break-overhaul --apply` (which logs the archive entry in `.agents/bundles/log.md`, resets `.agents/bundles/specs/index.md`, and removes the completed spec directory) followed by a final post-closeout `make review-check`.
   - Keep commits local and do not push or open the remote PR until explicit user delivery approval.

## Edge Cases & Error Semantics

- **Same-machine benchmark comparability (`PERF-08`)**: Record host CPU, Python version, commit SHA, and machine metadata alongside before/after numbers in `tools/benchmarks/results/` and the PR summary; never compare runs across different hosts.
- **Free-threaded `.venv-ft` sequencing**: Run the `.venv-ft` `--frozen --no-install-local --group build --group test` sync (with subshell-scoped Linux x86_64 `CXXFLAGS` for `grpcio`), 17-extension `CARGO_TARGET_DIR="$(pwd)/src/rs/target-ft"` `maturin develop --uv` build, and `-X gil=0` pytest suite BEFORE `make bench-ft`, because `make bench-ft` runs `uv sync --no-dev` on `.venv-ft`.
- **Missing optional load drivers (`oha`, `h2load`, `ghz`, `k6`)**: Run `make bench-tools` first if any load driver is missing, and record explicitly if a host lacks a driver rather than fabricating numbers.
- **Resident spec check (`DOC-07`)**: Complete `ch08:t44` while `clean-break-overhaul` is active, then execute `flow spec closeout clean-break-overhaul --apply` and re-run `make review-check` so zero resident `state: completed` specs remain in `.agents/bundles/specs/`.

## Public-Seam Test Blueprint

- Full `make check` (`dev` + `lint` + `rs-test` + `ts-test` + `coverage`), `make docs`, `make review-check`, `flow okf validate`.
- Free-threaded `.venv-ft` 17-extension import check and `-X gil=0` pytest run of `test_freethreaded_gil.py` and `test_hotpath_dispatch_and_freethreaded.py` with zero skipped extension modules.
- Release `make build`, `make rs-bench`, `make bench-micro`, `make bench`, `make bench-ft`, and `make bench-diff`.

## Verification

```bash
rg -n "from __future__ import annotations" src/py/vertebra src/py/tests tools docs && exit 1 || true
make check
make docs
FT_PY="${FT_PYTHON:-$(uv python find 3.15t >/dev/null 2>&1 && echo 3.15t || echo 3.14t)}"
(
  if [ "$(uname -s)" = "Linux" ] && [ "$(uname -m)" = "x86_64" ]; then
    CXXFLAGS="$(uv run --no-project --python "$FT_PY" python -c 'import sysconfig; print(sysconfig.get_config_var("CFLAGS") or "")') -include x86gprintrin.h"
    export CXXFLAGS
  fi
  UV_PROJECT_ENVIRONMENT=.venv-ft uv sync --frozen --python "$FT_PY" --no-install-local --group build --group test
)
UV_PROJECT_ENVIRONMENT=.venv-ft VIRTUAL_ENV="$(pwd)/.venv-ft" PYO3_PYTHON="$(pwd)/.venv-ft/bin/python" CARGO_TARGET_DIR="$(pwd)/src/rs/target-ft" uv run --no-sync maturin develop --uv
for ext in bundler storage mysql bigquery databricks db2 mssql spanner duckdb oracle postgres sqlite redis valkey mongodb sybase; do
  flags=""
  if [ "$ext" = "mysql" ]; then flags="--features test-server"; fi
  UV_PROJECT_ENVIRONMENT=.venv-ft VIRTUAL_ENV="$(pwd)/.venv-ft" PYO3_PYTHON="$(pwd)/.venv-ft/bin/python" CARGO_TARGET_DIR="$(pwd)/src/rs/target-ft" uv run --no-sync maturin develop --uv -m "src/rs/vertebra-${ext}/Cargo.toml" $flags
done
.venv-ft/bin/python -X gil=0 -c 'import importlib, sys; mods = ("vertebra._vertebra","vertebra._bundler","vertebra._storage","vertebra._mysql","vertebra._bigquery","vertebra._databricks","vertebra._db2","vertebra._mongodb","vertebra._mssql","vertebra._oracle","vertebra._postgres","vertebra._spanner","vertebra._duckdb","vertebra._sqlite","vertebra._sybase","vertebra._redis","vertebra._valkey"); [importlib.import_module(m) for m in mods]; assert sys._is_gil_enabled() is False'
.venv-ft/bin/python -X gil=0 -m pytest src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short -rs
make bench-ft
make build
make rs-bench
make bench-micro
make bench
make bench-diff
make review-check
flow okf validate
```

## Acceptance Criteria

- [x] `make check` and `make docs` pass. Report upstream warnings separately and confirm the compiled SQLSpec fix clears them under strict warning handling.
- [x] `.venv-ft` builds all 17 PyO3 extensions cleanly, `.venv-ft/bin/python -X gil=0` confirms `sys._is_gil_enabled() is False` across all 17 extensions with zero skipped extension modules in `test_freethreaded_gil.py`, and `make bench-ft` completes cleanly.
- [x] Release before/after benchmarks (`make rs-bench`, `make bench-micro`, `make bench`, `make bench-diff`) complete with throughput metrics saved in `tools/benchmarks/results/` and the PR summary, while `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` updates only harness/config contracts and stamps `verified[0].at >= generated.at`.
- [x] `make review-check` and `flow okf validate` pass cleanly while `clean-break-overhaul` is active, the single clean PR body closing all 19 issues is ready for user delivery approval, and post-task closeout runs via `flow spec closeout clean-break-overhaul --apply` followed by a final `make review-check`.

## Notes & Discoveries

The staged release gate covers all 17 native modules, lint and type checks, 2,376 Rust tests, 381 TypeScript tests and 20,348 Python tests with 542 skips. The locked SQLSpec 0.76.0 wheel emits 142 deprecation warnings. The compiled SQLSpec patch at the same tree as `2181f9a6` passes the full Python suite with zero warnings. Both upstream regression probes pass with that wheel.

All 17 modules retain GIL-disabled execution on 3.14.10t and 3.15.2t. Each interpreter passes the 169-test GIL and hot-path gate with zero skips. Linux-specific shared memory checks require Linux CI.

The release comparison uses the same host, records both release profiles and reports concurrent compilation. All 17 staged wheels pass native module isolation checks. The final release reinstallation and packaging run continues independently at user request. The PR draft and ignored benchmark output hold the measurements. The separate benchmark plan remains pending.
