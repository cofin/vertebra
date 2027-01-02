---
type: Guide
title: Project Workflow
description: Canonical polyglot build, Fast Chapter Gate, full release gate, and Flow OKF v0.3 chapter-batch execution rules for Vertebra.
status: stable
tags:
  - workflow
  - commands
  - verification
  - testing
  - ci
generated:
  by: flow/0.30.1
  at: "2026-11-06T18:28:00Z"
verified:
  - by: agent:flow-setup
    at: "2027-01-01T21:59:00Z"
    commit: "34d532ea0"
  - by: agent:bb-learn
    at: "2026-12-30T07:05:00Z"
    commit: "80ddd0933"
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:flow-learn
    at: "2026-12-19T23:45:00Z"
    commit: "1a00d9f8"
  - by: agent:flow-learn
    at: "2026-12-19T17:35:00Z"
    commit: "309c17a5"
  - by: agent:bb-executor
    at: "2026-12-18T17:50:00Z"
    commit: "86a84d91b"
  - by: agent:bb-executor
    at: "2026-12-16T00:19:00Z"
    commit: 00e80cd8
  - by: agent:flow-executor
    at: "2026-12-13T16:56:52Z"
    commit: d64def3b
  - by: agent:flow-executor
    at: "2026-12-13T15:43:21Z"
    commit: 73515656
  - by: agent:flow-executor
    at: "2026-12-09T23:50:00Z"
    commit: ecf49a73
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-17T08:15:00Z"
    commit: 5a833832
  - by: agent:flow-archive
    at: "2026-11-16T15:16:00Z"
    commit: 11020d84
  - by: agent:flow-archive
    at: "2026-11-14T22:49:00Z"
    commit: ff9f78cb
sources:
  - id: review-index
    resource: repo:tools/scripts/review_setup/_loaders.py::_get_tracked_files
    title: Git inventory for review scope checks
  - id: src-makefile
    resource: repo:Makefile
    title: "Canonical polyglot build, test, lint, docs, and benchmark targets"
  - id: src-tools-scripts-setup-env-sh
    resource: repo:tools/scripts/setup-env.sh
    title: "Repository tooling module (tools/scripts/setup-env.sh)"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Python package metadata, dependencies, and tool configuration"
  - id: src-cargo-toml
    resource: repo:Cargo.toml
    title: "Rust crate manifest (Cargo.toml)"
  - id: src-package-json
    resource: repo:js/vertebra-client/package.json
    title: "TypeScript package manifest (js/vertebra-client/package.json)"
  - id: test-optional-driver-wheels
    resource: repo:tests/unit/db/test_optional_driver_wheels.py
    title: "Core, server, and companion wheel isolation and dependency-group boundary tests"
  - id: src-build-ci-wheels
    resource: repo:tools/scripts/build_ci_wheels.py::stage_wheel_binaries
    title: "Recursive nested native extension staging for CI wheel installs"
  - id: src-check-package-metadata
    resource: repo:tools/scripts/check_package_metadata.py::find_metadata_problems
    title: "Manifest field and maturin>=1.12,<2 checks across all 18 pyprojects"
  - id: src-check-coverage-thresholds
    resource: repo:tools/scripts/check_coverage_thresholds.py
    title: "Polyglot Python JSON and Rust LCOV coverage threshold checker"
  - id: src-vitest-config
    resource: repo:js/vertebra-client/vitest.config.ts
    title: "TypeScript Vitest V8 coverage configuration"
  - id: src-sqlspec-microbench
    resource: repo:tools/benchmarks/sqlspec_micro.py
    title: "Deterministic SQLSpec microbenchmark gate"
---

# Project Workflow

<!-- truth: start -->
- Specifications (`specs/<flow_id>/spec.md`), chapter specs (`chapters/<ch_id>/spec.md`), and task worksheets (`tasks/<id>-<slug>.md`) are the sole authority for Flow state and commits.
- Batch edits across the active chapter (`1..4` tasks) in one pass, then validate once with the **Fast Chapter Gate** (`< 60s`, scoped to touched languages: Ruff and Mypy on touched Python files, `cargo clippy -p <crate>` on touched crates, `make lint-ts` when `js/` changed, plus targeted unit tests); reserve the **Full Release Gate** (tier 4 below, anything over 60 seconds, and Docker-backed suites) for `/flow:finish` or CI.
- Rebuild touched PyO3 extensions via `make dev` (or `uv run --no-sync maturin develop --uv -m crates/<crate>/Cargo.toml`) after any Rust edit before running `pytest` or `stubtest`. `uv sync` does not detect Rust edits, and `uv sync --no-install-local` uninstalls the local packages, so follow either with `make dev`.
- Test through public seams in canonical module test files; never mock the system under test, write tautological assertions, or create standalone `test_*remediation*.py` / `test_*audit*.py` files.
- In linked `git worktree` checkouts, reuse the symlinked `.venv` via `uv run --no-sync` without running `make install`; edit worktree `.agents/` directly when `ignore_policy` is `shared`.
- Subdirectory `index.md` files and `log.md` never carry YAML frontmatter, bundle bodies never use standalone `---` rules, chapters/tasks are never marked `deferred` without `deferred_by: "user"`, Git tags are never created or mutated, and all work lands on dedicated branches with signed conventional commits (`commit.gpgsign=true`).
<!-- truth: end -->

## Canonical Verification Tiers & `Makefile` Commands

[`tools/scripts/setup-env.sh`](../../../tools/scripts/setup-env.sh)[^src-tools-scripts-setup-env-sh] (`make setup-env`, called by `make install` and `make upgrade`) restores public PyPI, npm, and crates.io registries on hosts whose mirrors override them and is a no-op elsewhere.

```bash
# 1. Bootstrap & Native PyO3 Extension Rebuild (primary checkout; symlinked in linked worktrees)
# Configure public registries where needed; no-op elsewhere
make setup-env
# destroy + clean + setup-env, pin Python 3.12, uv sync --no-install-local --all-extras --dev --group doc --group polars, ts-install/build, dev
make install
# cargo build non-extension crates + maturin develop across vertebra-core, vertebra-server, and all 16 companion PyO3 extensions
make dev
# Rebuild one native extension in debug mode (core|server|bundler|storage|mysql|bigquery|databricks|db2|mssql|spanner|duckdb|mongodb|oracle|postgres|sqlite|redis|valkey|sybase)
make dev-ext EXT=postgres
# uv lock --upgrade + uv sync, cargo update, bun update
make upgrade
# Remove Python/Rust/TS build artifacts and caches (keeps .venv)
make clean
# Non-main branch only: check metadata, bump version, relock uv/cargo, build docs
make release bump=patch
# Finalize the current X.Y.Z-(alpha|beta|rc).N pre-release as X.Y.Z
make release
# Start or advance a pre-release
make pre-release version=0.15.0-alpha.1

# 2. Fast Chapter Gate (< 60s — run once per chapter batch, only for the languages the chapter touched)
# Python lint and format on touched files
uv run --no-sync ruff check <files> && uv run --no-sync ruff format --check <files>
# Python types on touched files
uv run --no-sync mypy <files>
# Targeted Python unit test file
uv run --no-sync pytest tests/unit/server/test_dispatch.py -q
# Rust fmt + Clippy on the touched crate
(cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)
# Targeted Rust crate test suite
cargo test --manifest-path Cargo.toml -p vertebra-core
# TypeScript Biome + tsc and Vitest, only when js/ changed
make lint-ts && make ts-test
# Check review manifests, skills, agents and relative Markdown links in every bundle index, including specs/index.md
make review-check
# Route changed files to owning review areas and shards (BASE=origin/main)
make review-route

# 3. Scoped Engine, Wheel & Documentation Gates
# Unified metadata-driven %-test rule across all 15 engines (Rust crate tests + stubtest + engine & filtered shared Python suites)
# Engines: sqlite, duckdb, mysql, mssql, oracle, postgres, redis, valkey, databricks, mongodb, db2, sybase, bigquery, spanner, datafusion
make <engine>-test
# Build slim vertebra-core wheel (includes framework-free sqlalchemy/sqlspec/alchemy/broker extensions, storage_common, and sqlalchemy.dialects)
make core-wheel-check
# Build relocatable vertebra-server wheel and smoke test vtb run (plus make <pkg>-wheel-check via verify_wheels.py for all 16 companion crates)
make server-wheel-check
# Live database conformance suite (ENGINE=<duckdb|mysql|mariadb|mssql|oracle|redis|sqlite|valkey|mongodb|db2|sybase|cockroachdb|bigquery|spanner> [VERSION=<v>])
make db-conformance
# Opt-in live cloud and GCP integration tests (-m "live_cloud or live_gcp")
make live-cloud-test
# Deterministic SQLSpec hot-path microbenchmark gate (no external DB containers)
uv run --no-sync python -m tools.benchmarks.sqlspec_micro --check
# Criterion postgres_native test mode (make postgres-bench for Criterion bench run)
make postgres-bench-check
# Per-entry mypy over tools/benchmarks/external/
make bench-external-check
# Scan public docstrings (.pyi-only --check-overloads), check diagrams and CLI docs, build Zensical site, run postbuild, and verify artifacts
make docs
# make docs + live zensical serve HTTP 200 check (make docs-serve, make docs-clean, make docs-rust)
make docs-check

# 4. Full Release Gate (run once at /flow:finish or CI, never per-step) & Benchmarks
# Composed read-only CI gate (lint-ts lint-py stubtest lint-rs), including workspace Clippy with --features tls,http3,compression,gcp,vertebra-mysql/test-server and Pyright
make lint-all
# Auto-fix Biome, Ruff, rustfmt + Clippy, then TS typecheck, Mypy, pyright --threads, check_extras, check_package_metadata, 17-ext stubtest, and review-check
make lint
# 17-extension fail-loud mypy.stubtest against already-built extensions (run make dev first after Rust or .pyi changes)
make stubtest
# Clean /dev/shm/{test-*,*vertebra*}, then run workspace Rust tests (auto-detects cargo nextest via RS_TEST_RUNNER=auto|nextest|cargo) + non-http3 check
make rs-test
# Run pytest tests in 3 parallel -n auto --dist loadscope stages against already-built native extensions (run make dev after Rust changes)
make py-test
# rs-test + py-test + ts-test
make test
# Parallel pytest --cov (branch=true, parallel=true) -> coverage combine -> xml/json/html + check_coverage_thresholds.py (>=85% line, >=71% branch, >=90% sqlspec/driver & native.py)
make coverage
# Rust workspace coverage via cargo llvm-cov --lcov -> lcov.info + check_coverage_thresholds.py (per-crate >=70% line, RS_MIN_CRATE_LINE override)
make rs-coverage
# TypeScript Vitest V8 coverage gate (vitest.config.ts: lines >= 85, branches >= 80)
make ts-coverage
# dev + lint + rs-test + ts-test + coverage (single stubtest and single pytest run)
make check
# ts-build, release cargo build, maturin develop -r across vertebra-core, vertebra-server, and 16 companion extensions, uv build (make build-pgo for PGO)
make build
# Check and install missing benchmark load drivers (oha, h2load, ghz, k6)
make bench-tools
# make build + bench-run (also bench-run, bench-all, bench-all-run, bench-ft, rs-bench, bench-micro, bench-baseline [NAME=pre-refactor], bench-check [BASELINE=pre-refactor], bench-report)
make bench
# Run PostgreSQL SHM ablation benchmarks (pg-ablation targets, http_arena_db scenarios; BENCH_ARGS= to customize)
make bench-pg-ablation
# Run the core, HTTP (including static_serving) and PostgreSQL Criterion suites
make rs-bench
```

## Enabled Static Lint & Type Enforcement

Use native Python annotations. Quote individual forward references and types imported under `TYPE_CHECKING`. Omit `from __future__ import annotations` in application code, tools, tests and examples.

`make lint-all` composes `lint-ts`, `lint-py`, `stubtest`, and `lint-rs` ([`Makefile`](../../../Makefile)[^src-makefile]):

- **Ruff (`pyproject.toml`)**[^src-pyproject-toml]: Enforces `E`, `F`, `I`, `UP`, `B`, `SIM`, `TID251`, `D418`, `S307`, `PLC0415`, `TC006`, `RET501`, `RET504`, `RET505`, `PIE790`, `PIE810`, `FURB110`, `RUF022`, `TRY203`, `TRY300`, `TRY301`, `PERF401`, `BLE001`, `S110`, `S112`, and the complexity ratchet (`C901 <= 35`, `PLR0912 <= 45`, `PLR0915 <= 130`, `PLR0911 <= 28`; `tests/**` exempts `TID251`, `S307`, `PLC0415`, and complexity rules).
- **Mypy (`pyproject.toml`)**[^src-pyproject-toml]: Enforces `strict = true`, `warn_unreachable = true`, and error codes `redundant-expr`, `truthy-bool`, and `redundant-self` across `conftest.py`, `python/vertebra`, `tests/{_support,unit,integration}`, `tools/{scripts,pgo,docs,benchmarks}`, and `docs/examples`.
- **Pyright (`pyproject.toml`)**[^src-pyproject-toml]: Invoked via `uv run --no-sync pyright --threads` over `python/vertebra` and `tools` with `reportUnnecessaryIsInstance`, `reportUnnecessaryComparison`, `reportUnnecessaryCast`, `reportUnnecessaryContains`, `reportUnusedClass`, and `reportUnusedFunction` set to `"error"`.
- **Rust (`Cargo.toml` `[workspace.lints]`)**[^src-cargo-toml]: Sets `unsafe_op_in_unsafe_fn = "deny"` under `[workspace.lints.rust]` and `too_many_arguments = "allow"`, `allow_attributes_without_reason = "warn"`, `redundant_clone = "warn"`, `dbg_macro = "warn"`, `todo = "warn"`, `inefficient_to_string = "warn"`, `implicit_clone = "warn"`, `cloned_instead_of_copied = "warn"`, and `flat_map_option = "warn"` under `[workspace.lints.clippy]`, enforced as errors under `cargo clippy --workspace --all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server -- -D warnings`.
- **TypeScript (`package.json`, `tsconfig.json`, `tsconfig.test.json`, `biome.json`)**[^src-package-json]: `bun run typecheck` runs `tsc --noEmit` and `tsc -p tsconfig.test.json` with `strict`, `noUncheckedIndexedAccess`, `noUnusedLocals`, `noUnusedParameters`, `noImplicitOverride`, `noFallthroughCasesInSwitch`, and `noImplicitReturns`; Biome enforces `noExplicitAny`, `noExcessiveCognitiveComplexity <= 25`, `noEmptyBlockStatements`, and `noConsole` (allowing `warn` and `error`, disabled under `src/hmr/**` and `src/vite/**`).
- **Coverage & Microbenchmark Gates**: [`pyproject.toml`](../../../pyproject.toml)[^src-pyproject-toml] enables `branch = true`, `parallel = true`, and `fail_under = 80`; `make coverage` combines parallel `.coverage.*` shards and runs [`tools/scripts/check_coverage_thresholds.py`](../../../tools/scripts/check_coverage_thresholds.py)[^src-check-coverage-thresholds] enforcing `>= 85%` global line, `>= 71%` global branch, and `>= 90%` line on `extensions/sqlspec/driver` and `native.py`. `make rs-coverage` generates `lcov.info` via `cargo llvm-cov nextest --workspace` and checks per-crate line floors (`>= 70%` default, with explicit `--crate-min-line` ratchet floors for the 13 crates below 70%, excluding `vertebra-test-support`). `make ts-coverage` runs [`vitest.config.ts`](../../../js/vertebra-client/vitest.config.ts)[^src-vitest-config] (`lines: 85`, `branches: 80`, `src/**/*.{ts,tsx}`). [`tools/benchmarks/sqlspec_micro.py`](../../../tools/benchmarks/sqlspec_micro.py)[^src-sqlspec-microbench] (`--check`) checks SQLSpec session, struct, JSON-bytes, and plugin overhead in CI.
- **Stub Overload Docstrings**: `tools.docs.scan_public_docstrings --check-overloads` (run in `make docs`) stays scoped to `.pyi` stub files because Ruff `D418` enforces `@overload` docstring prohibition across `.py` modules and skips `.pyi` stubs.

## Polyglot Rebuild & Hygiene Rules

- **GNU Make 4.0 or Newer**: The `Makefile` runs each recipe in one shell (`.ONESHELL`). GNU Make 3.81, the macOS system `make`, ignores `.ONESHELL`, so multi-line recipes such as `rs-test`, `py-test`, `lint`, and `check` fail; the `Makefile` prints a warning on that version. On macOS, `brew install make` and run `gmake`.
- **Rust to Python FFI Rebuild**: Use `uv run --no-sync` to preserve installed extras in an existing `.venv` or linked `git worktree`. After editing any `.rs` file in `vertebra-core`, `vertebra-db`, `vertebra-resp`, or any of the 17 extension crates, rebuild the touched extension (or run `make dev`) before running `pytest`, `pyright`, or `mypy.stubtest`.
- **Wheel Isolation & Release Guards**: [`pyproject.toml`](../../../pyproject.toml)[^src-pyproject-toml] publishes slim `vertebra-core` (`msgspec>=0.23.0` only, `module-name = "vertebra._vertebra"`, `maturin>=1.12,<2`, PEP 639 `license = "MIT"`), shipping `extensions/__init__.py`, `storage_common.py`, framework-free `sqlalchemy`/`sqlspec`/`alchemy`/`broker` modules, and `sqlalchemy.dialects` entry points (24 `.vertebra`/`.vertebra_async` dialects across 12 engines) while excluding server/host subpackages (`django`, `fastapi`, `flask`, `grpc`, `litestar`, `ords`, `starlette`, `web`), the eight framework-coupled extension files (`session_helpers.py`, `alchemy/{native,providers,exceptions}.py`, `sqlspec/{native,store}.py`, `sqlalchemy/store.py`, `broker/plugin.py`), and recursive `**/_native.pyi` (wheel) plus separate `**/*.so`, `**/*.pyd`, and `**/*.dylib` companion files. `vertebra-server` (`vertebra-core==<version>`, `click>=8.1`, `vtb` launcher binary in `.data/scripts/` via `[[bin]] name = "vtb"`, `pack` plus 16 mirrored companion extras) owns server/CLI/agent entry points while excluding `_vertebra.pyi`, `_testing.py*`, and recursive companion native files. Each of the 16 companion packages pins `vertebra-core==<version>`, declares `python-packages = []` with separate `.so`, `.pyd`, and `.dylib` excludes (plus a globset brace exclude for sibling adapter directories on the 14 database companions), and ships only its owning subpackage `_native.<ext>` + `_native.pyi` stub (`vertebra.build._native`, `vertebra.storage._native`, or `vertebra.db.adapters.<engine>._native`). Wheel/sdist layout, wheel dependency checks, entry-point separation, and isolated venv checks (for the 8 `COMPANION_SPECS` packages, installing `vertebra-server` for `bundler`; the 8 `STANDALONE_SPECS` packages check wheel archive layout only) are enforced by `make core-wheel-check`, `make server-wheel-check`, and `make <name>-wheel-check` via `tools/scripts/verify_wheels.py`. CI stages native binaries recursively with `build_ci_wheels.py::stage_wheel_binaries`[^src-build-ci-wheels]. The separate `tools/scripts/check_package_metadata.py`[^src-check-package-metadata] checks source manifest fields and README files, while [`tests/unit/db/test_optional_driver_wheels.py`](../../../tests/unit/db/test_optional_driver_wheels.py)[^test-optional-driver-wheels] covers wheel and dependency-group boundaries offline. `.github/workflows/release.yaml` runs `validate_release_manifest` (blocking git pins and tag/version mismatches), checks artifacts with `twine check --strict`, builds sdists for all 18 packages (core, server, and all 16 companions), and publishes each package to PyPI from its own `pypi-<package>` environment on `release` events (or manual `publish_release_tag` dispatch).
- **TypeScript Bundle Sync**: `make ts-build` compiles all 27 `@vertebra/client` entrypoints (`.` root plus 26 subpaths including `./ords`, `./ords/apex`, and `./agent/acp` in [`package.json`](../../../js/vertebra-client/package.json)[^src-package-json]) and copies `dist/` into `python/vertebra/server/_js/bundle/`.
- **Shared-Memory Cleanup**: `make rs-test` clears `/dev/shm/test-*` and `/dev/shm/*vertebra*`. Parallel agents must run targeted `cargo test -p <crate>` commands instead so concurrent SHM segments are not unlinked.
- **Dependency Group Isolation**: Keep upstream `duckdb` in `[dependency-groups].duckdb` (composed into `bench`), pin `pyarrow!=27.0.0`, keep HTTP benchmark servers (`granian`, `uvicorn[standard]`) in `bench-servers`, PostgreSQL comparators (`asyncpg`, `psycopg[binary,pool]`) in `postgres-bench`, remaining comparative drivers in `bench-db-comparators`/`bench-storage-comparators`/`bench-comparators`, fine-grained `test-*` subgroups composed into `test`, opt-in heavy packages in `test-integrations`, and Zensical plus `click` and `msgspec>=0.23.0` (needed by `generate_cli_docs.py` under `--only-group doc`) in `doc` ([`pyproject.toml`](../../../pyproject.toml)[^src-pyproject-toml]). `tools/scripts/check_extras.py` enforces optional-import parity with `[project.optional-dependencies]` (companion wheels and `server`, treating third-party app libraries as user-supplied).
- **Docs, Secrets & Git Config**: Keep `navigation.indexes` disabled in `zensical.toml`; use `"mock-oauth-token"` in GCS/IAM tests (`git-secrets` blocks real OAuth2 prefixes); keep `extensions.worktreeConfig` and `core.hooksPath` unset in `.git/config`.

## GitHub Actions CI Tiers & Caching

- **Single Native Build per Python Version**: `.github/workflows/ci.yml` uses a two-stage canary funnel: `build-native-canary` builds Python `3.14` wheels first (`build_ci_wheels.py build --profile dev --with-server --sdists`) and runs `canary-python` (`unit`, `integration/{server,agent,framework,db,extensions,embeddings}`), then `build-native-matrix` builds `3.12` and `3.14t` wheels and runs `test-python-matrix`, `verify-wheels`, and database conformance jobs (`uv sync --frozen --no-install-local`).
- **Reusable Actions & Profiles**: `.github/actions/setup-rust-build` configures fast linkers, `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_INCREMENTAL=0`, optional remote `sccache`, and `Swatinem/rust-cache@v2` (`save-if` on `main`); `.github/actions/setup-python-env` handles Python setup; `.github/actions/dump-docker-diagnostics` prints container inventory, lifecycle events, surviving container logs, and host disk and memory state when a Docker-backed conformance job fails. `Cargo.toml` sets `[profile.release]` to full LTO, one codegen unit, optimization level 3, `panic = "unwind"`, and `strip = "symbols"`.
- **PR vs. Full Matrix**: Lightweight lint, TypeScript, docs, and cleanup jobs run on `ubuntu-slim`, while `lint-python` and `lint-rust` run on `ubuntu-latest`. Both pull requests and `main` pushes follow path filters, and `main` expands database conformance to all engines plus PostgreSQL `14` and `19` when a database or CI path changes (`workflow_dispatch` runs everything). `.github/workflows/ci-full.yml` adds PostgreSQL `14`–`19`, the multi-version `db-conformance-full` matrix, `test-windows`, `test-rust-macos`, and opt-in `live-cloud-verification` (`full-ci`, `macos`, `windows`, or `workflow_dispatch`). `.github/workflows/cache-cleanup.yml` prunes closed-PR caches.

## Direct Markdown Continuity & Chapter-Batch Loop

Quote commit hashes in YAML frontmatter. A short SHA such as `"298148e2"` becomes a number in some YAML parsers if left unquoted. Check `missing_commits` and `problems` in `flow sync --dry-run --flow <flow_id> --json` before closeout.

Use a checkout with a populated Git index for review checks. The validator uses `git ls-files` to resolve suppression scopes. A bare archive of the sources can falsely report that no files match a scope [^review-index].

1. Resolve `.agents/setup-state.json` (`bundle_root: ".agents/bundles"`, `ignore_policy: "shared"`), read [`.agents/bundles/index.md`](../index.md), and load only the active chapter's `spec.md` and `tasks/*.md`.
2. Run preflight checks (`chapter_dependencies_closed_and_reviewed`, `chapter_planning_status_complete`, `dependencies_closed`, `worksheet_complete`, `verification_strategy_declared`, `plan_identity_matches`, `target_symbols_exist`).
3. Implement the chapter's `1..4` vertical-slice tasks in one cohesive pass so shared files are edited once.
4. Run the **Fast Chapter Gate** (`exit 0`), commit exact task-owned code/test paths first as signed commit `<CODE_SHA>`, and update `tasks/*.md`, `chapters/<ch_id>/spec.md`, `chapters/index.md`, root `spec.md`, and affected docs in present tense before running Zero-Context Chapter Review (`@code-reviewer` + `@quality-reviewer`).
5. Run `/flow:learn` to reconcile drift and refresh `knowledge/**`, `.agents/skills/`, and `.agents/agents/`. Archive completed specs on the working branch via `/flow:archive` (`make review-check` rejects resident `state: completed` root specs).

Provenance sources: [`Makefile`](../../../Makefile)[^src-makefile], [`Cargo.toml`](../../../Cargo.toml)[^src-cargo-toml].

[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^src-tools-scripts-setup-env-sh]: `tools/scripts/setup-env.sh` — Repository tooling module (tools/scripts/setup-env.sh).
[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-cargo-toml]: `Cargo.toml` — Rust crate manifest (Cargo.toml).
[^src-package-json]: `js/vertebra-client/package.json` — TypeScript package manifest (js/vertebra-client/package.json).
[^review-index]: `tools/scripts/review_setup/_loaders.py::_get_tracked_files` — Git inventory for review scope checks.
[^test-optional-driver-wheels]: `tests/unit/db/test_optional_driver_wheels.py` — Core, server, and companion wheel isolation and dependency-group boundary tests.
[^src-build-ci-wheels]: `tools/scripts/build_ci_wheels.py::stage_wheel_binaries` — Recursive nested native extension staging for CI wheel installs.
[^src-check-package-metadata]: `tools/scripts/check_package_metadata.py::find_metadata_problems` — Manifest field and `maturin>=1.12,<2` checks across all 18 manifests.
[^src-check-coverage-thresholds]: `tools/scripts/check_coverage_thresholds.py` — Polyglot Python JSON and Rust LCOV coverage threshold checker.
[^src-vitest-config]: `js/vertebra-client/vitest.config.ts` — TypeScript Vitest V8 coverage configuration (`lines: 85`, `branches: 80`).
[^src-sqlspec-microbench]: `tools/benchmarks/sqlspec_micro.py` — Deterministic SQLSpec microbenchmark gate.
