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
    resource: repo:src/rs/Cargo.toml
    title: "Rust crate manifest (src/rs/Cargo.toml)"
  - id: src-package-json
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript package manifest (src/ts/vertebra-client/package.json)"
---

# Project Workflow

<!-- truth: start -->
- Specifications (`specs/<flow_id>/spec.md`), chapter specs (`chapters/<ch_id>/spec.md`), and task worksheets (`tasks/<id>-<slug>.md`) are the sole authority for Flow state and commits.
- Batch edits across the active chapter (`1..4` tasks) in one pass, then validate once with the **Fast Chapter Gate** (`< 60s`, scoped to touched languages: Ruff and Mypy on touched Python files, `cargo clippy -p <crate>` on touched crates, `make lint-ts` when `src/ts/` changed, plus targeted unit tests); reserve **Full Release Gate** runs (`make lint-all`, `make stubtest`, `make check`, `> 60s`, or Docker-backed suites) for `/flow:finish` or CI.
- Rebuild touched PyO3 extensions via `make dev` (or `uv run --no-sync maturin develop --uv -m src/rs/<crate>/Cargo.toml`) after any Rust edit before running `pytest` or `stubtest`.
- Test through public seams in canonical module test files; never mock the system under test, write tautological assertions, or create standalone `test_*remediation*.py` / `test_*audit*.py` files.
- In linked `git worktree` checkouts, reuse the symlinked `.venv` via `uv run --no-sync` without running `make install`; edit worktree `.agents/` directly when `ignore_policy` is `shared`.
- Subdirectory `index.md` files and `log.md` never carry YAML frontmatter, bundle bodies never use standalone `---` rules, chapters/tasks are never marked `deferred` without `deferred_by: "user"`, Git tags are never created or mutated, and all work lands on dedicated branches with signed conventional commits (`commit.gpgsign=true`).
<!-- truth: end -->

## Canonical Verification Tiers & `Makefile` Commands

[`tools/scripts/setup-env.sh`](../../../tools/scripts/setup-env.sh)[^src-tools-scripts-setup-env-sh] (`make setup-env`, called by `make install` and `make upgrade`) restores public PyPI, npm, and crates.io registries on hosts whose mirrors override them and is a no-op elsewhere.

```bash
# 1. Bootstrap & Native PyO3 Extension Rebuild (primary checkout; symlinked in linked worktrees)
make setup-env                                                        # Configure public registries where needed; no-op elsewhere
make install                                                          # destroy + clean + setup-env, pin Python 3.12, uv sync --all-extras --dev --group doc --group polars, ts-install/build, dev
make dev                                                              # cargo build non-extension crates + maturin develop across all 17 PyO3 extensions
make dev-ext EXT=postgres                                             # Rebuild one native extension in debug mode (core|bundler|storage|mysql|bigquery|databricks|db2|mssql|spanner|duckdb|mongodb|oracle|postgres|sqlite|redis|valkey|sybase)
make upgrade                                                          # uv lock --upgrade + uv sync, cargo update, bun update
make clean                                                            # Remove Python/Rust/TS build artifacts and caches (keeps .venv)
make release bump=patch                                               # Non-main branch only: check metadata, bump version, relock uv/cargo, build docs
make release                                                          # Finalize the current X.Y.Z-(alpha|beta|rc).N pre-release as X.Y.Z
make pre-release version=0.12.0-alpha.1                               # Start or advance a pre-release

# 2. Fast Chapter Gate (< 60s — run once per chapter batch, only for the languages the chapter touched)
uv run --no-sync ruff check <files> && uv run --no-sync ruff format --check <files>        # Python lint and format on touched files
uv run --no-sync mypy <files>                                                              # Python types on touched files
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py -q                       # Targeted Python unit test file
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)  # Rust fmt + Clippy on the touched crate
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core                              # Targeted Rust crate test suite
make lint-ts && make ts-test                                                               # TypeScript Biome + tsc and Vitest, only when src/ts/ changed
make review-check                                                                          # Review manifests, skills, agents, and OKF bundle, only when .agents/ changed
make review-route                                                                          # Route changed files to owning review areas and shards (BASE=origin/main)

# 3. Scoped Engine, Wheel & Documentation Gates
make sqlite-test     # vertebra-sqlite Rust tests, stubtest, and Python suites (make sqlite-wheel-check for wheel isolation)
make duckdb-test     # vertebra-duckdb Rust tests, stubtest, and Python suites (make duckdb-wheel-check)
make mysql-test      # vertebra-mysql Rust tests, stubtest, and Python suites (make mysql-wheel-check)
make mssql-test      # vertebra-mssql Rust tests, stubtest, and Python suites (make mssql-wheel-check)
make oracle-test     # vertebra-oracle Rust tests, stubtest, and Python Oracle suites (make oracle-wheel-check)
make postgres-test   # vertebra-postgres Rust tests and _postgres stubtest (make postgres-wheel-check)
make redis-test      # vertebra-redis Rust tests, stubtest, and Python Redis/queue suites (make redis-wheel-check)
make valkey-test     # vertebra-valkey Rust tests, stubtest, and Python Valkey/queue suites (make valkey-wheel-check)
make databricks-test # vertebra-databricks Rust tests, stubtest, and Python unit tests (make databricks-wheel-check)
make db2-test        # vertebra-db2 Rust tests, stubtest, and Python unit tests (make db2-wheel-check)
make mongodb-test    # vertebra-mongodb Rust tests, stubtest, and Python unit/conformance suites (make mongodb-wheel-check)
make sybase-test     # vertebra-sybase Rust tests, stubtest, and Python unit/conformance suites (make sybase-wheel-check)
make core-wheel-check # Build relocatable vertebra-server + vertebra-core wheel and smoke test vtb run (plus make <pkg>-wheel-check via verify_wheels.py for all 16 companion crates)
make db-conformance  # Live database conformance suite (ENGINE=<duckdb|mysql|mariadb|mssql|oracle|redis|sqlite|valkey|mongodb|db2|sybase> [VERSION=<v>])
make postgres-bench-check # Criterion postgres_native test mode + comparator tests (make postgres-bench for live run)
make docs            # Scan public docstrings (.pyi-only --check-overloads), check diagrams and CLI docs, build Zensical site, run postbuild, and verify artifacts
make docs-check      # make docs + live zensical serve HTTP 200 check (make docs-serve, make docs-clean, make docs-rust)

# 4. Full Release Gate (run once at /flow:finish or CI, never per-step) & Benchmarks
make lint-all                                                         # Composed read-only CI gate (lint-ts lint-py stubtest lint-rs), including workspace Clippy with --features tls,http3,compression,gcp,vertebra-mysql/test-server and Pyright
make lint                                                             # Auto-fix Biome, Ruff, rustfmt + Clippy, then TS typecheck, Mypy, bare Pyright, check_extras, check_package_metadata, 17-ext stubtest, and review-check
make stubtest                                                         # 17-extension fail-loud mypy.stubtest against already-built extensions (run make dev first after Rust or .pyi changes)
make rs-test                                                          # Clean /dev/shm/{test-*,*vertebra*}, then cargo test --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server
make py-test                                                          # Run pytest src/py/tests against already-built native extensions (no rebuild or stubtest; run make dev after Rust changes)
make test                                                             # rs-test + py-test + ts-test
make coverage                                                         # pytest --cov -> coverage.xml + htmlcov/
make check                                                            # dev + lint + rs-test + ts-test + coverage (single stubtest and single pytest run)
make build                                                            # ts-build, release cargo build, maturin develop -r across extensions, uv build (make build-pgo for PGO)
make bench-tools                                                      # Check and install missing benchmark load drivers (oha, h2load, ghz, k6)
make bench                                                            # make build + bench-run (also bench-run, bench-all, bench-all-run, bench-ft, rs-bench, bench-micro, bench-baseline [NAME=pre-cleanup], bench-check [BASELINE=pre-cleanup], bench-report)
```

## Enabled Static Lint & Type Enforcement

`make lint-all` composes `lint-ts`, `lint-py`, `stubtest`, and `lint-rs` ([`Makefile`](../../../Makefile)[^src-makefile]):

- **Ruff (`pyproject.toml`)**[^src-pyproject-toml]: Enforces `E`, `F`, `I`, `UP`, `B`, `SIM`, `TID251`, `D418`, `S307`, `PLC0415`, `TC006`, `RET501`, `RET504`, `RET505`, `PIE790`, `PIE810`, `FURB110`, `RUF022`, `TRY203`, `TRY300`, `TRY301`, `PERF401`, `BLE001`, `S110`, `S112`, and the complexity ratchet (`C901 <= 56`, `PLR0912 <= 55`, `PLR0915 <= 157`, `PLR0911 <= 28`; `src/py/tests/**` exempts `TID251`, `S307`, `PLC0415`, and complexity rules).
- **Mypy (`pyproject.toml`)**[^src-pyproject-toml]: Enforces `strict = true`, `warn_unreachable = true`, and error codes `redundant-expr`, `truthy-bool`, and `redundant-self` across `src/py/vertebra`, `src/py/tests/{unit,integration}`, `tools/{scripts,pgo,docs,benchmarks}`, and `docs/examples`.
- **Pyright (`pyproject.toml`)**[^src-pyproject-toml]: Invoked bare (`uv run --no-sync pyright`) over `src/py/vertebra` and `tools` with `reportUnnecessaryIsInstance`, `reportUnnecessaryComparison`, `reportUnnecessaryCast`, `reportUnnecessaryContains`, `reportUnusedClass`, and `reportUnusedFunction` set to `"error"`.
- **Rust (`src/rs/Cargo.toml` `[workspace.lints]`)**[^src-cargo-toml]: Sets `unsafe_op_in_unsafe_fn = "deny"` under `[workspace.lints.rust]` and `too_many_arguments = "allow"`, `allow_attributes_without_reason = "warn"`, `redundant_clone = "warn"`, `dbg_macro = "warn"`, and `todo = "warn"` under `[workspace.lints.clippy]`, enforced as errors under `cargo clippy --workspace --all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server -- -D warnings`.
- **TypeScript (`package.json`, `tsconfig.json`, `tsconfig.test.json`, `biome.json`)**[^src-package-json]: `bun run typecheck` runs `tsc --noEmit` and `tsc -p tsconfig.test.json` with `strict`, `noUncheckedIndexedAccess`, `noUnusedLocals`, `noUnusedParameters`, `noImplicitOverride`, `noFallthroughCasesInSwitch`, and `noImplicitReturns`; Biome enforces `noExplicitAny`, `noExcessiveCognitiveComplexity <= 25`, `noEmptyBlockStatements`, and `noConsole` (allowing `warn` and `error`, disabled under `src/hmr/**` and `src/vite/**`).
- **Stub Overload Docstrings**: `tools.docs.scan_public_docstrings --check-overloads` (run in `make docs`) stays scoped to `.pyi` stub files because Ruff `D418` enforces `@overload` docstring prohibition across `.py` modules and skips `.pyi` stubs.

## Polyglot Rebuild & Hygiene Rules

- **GNU Make 4.0 or Newer**: The `Makefile` runs each recipe in one shell (`.ONESHELL`). GNU Make 3.81, the macOS system `make`, ignores `.ONESHELL`, so multi-line recipes such as `rs-test`, `py-test`, `lint`, and `check` fail; the `Makefile` prints a warning on that version. On macOS, `brew install make` and run `gmake`.
- **Rust to Python FFI Rebuild**: Use `uv run --no-sync` to preserve installed extras in an existing `.venv` or linked `git worktree`. After editing any `.rs` file in `vertebra-core`, `vertebra-db`, `vertebra-resp`, or any of the 17 extension crates, rebuild the touched extension (or run `make dev`) before running `pytest`, `pyright`, or `mypy.stubtest`.
- **Wheel Isolation & Release Guards**: [`pyproject.toml`](../../../pyproject.toml)[^src-pyproject-toml] publishes `vertebra-core` (`module-name = "vertebra._vertebra"`). Each of the 16 companion packages pins `vertebra-core==<version>`, includes only its own `.pyi` stub, and excludes `vertebra/*.py` files (verified by `make <name>-wheel-check` via `tools/scripts/verify_wheels.py` and `tools/scripts/check_package_metadata.py`). `.github/workflows/release.yaml` runs `validate_release_manifest` (failing if `[tool.uv.sources]` carries git pins or tags mismatch versions), checks artifacts with `twine check --strict`, builds sdists for core plus all 16 companions, and uploads to PyPI only on `release` events.
- **TypeScript Bundle Sync**: `make ts-build` compiles all 18 `@vertebra/client` entrypoints ([`package.json`](../../../src/ts/vertebra-client/package.json)[^src-package-json]) and copies `dist/` into `src/py/vertebra/server/_js/bundle/`.
- **Shared-Memory Cleanup**: `make rs-test` clears `/dev/shm/test-*` and `/dev/shm/*vertebra*`. Parallel agents must run targeted `cargo test -p <crate>` commands instead so concurrent SHM segments are not unlinked.
- **Dependency Group Isolation**: Keep upstream `duckdb>=1.0; python_version < '3.14'` in `[dependency-groups].duckdb` and `bench`, HTTP benchmark tools in `bench`, PostgreSQL comparators in `postgres-bench`, and Zensical packages in `doc` ([`pyproject.toml`](../../../pyproject.toml)[^src-pyproject-toml]). `tools/scripts/check_extras.py` enforces optional-import parity with `[project.optional-dependencies]`.
- **Docs, Secrets & Git Config**: Keep `navigation.indexes` disabled in `zensical.toml`; use `"mock-oauth-token"` in GCS/IAM tests (`git-secrets` blocks real OAuth2 prefixes); keep `extensions.worktreeConfig` and `core.hooksPath` unset in `.git/config`.

## GitHub Actions CI Tiers & Caching

- **Single Native Build per Python Version**: `.github/workflows/ci.yml` builds wheels once in `build-native` via `tools/scripts/build_ci_wheels.py build` (`maturin build --strip --auditwheel skip --profile dev`) and shares them (`retention-days: 1`) across `test-python` (`-n auto --dist loadscope`), `verify-wheels`, and database conformance jobs (`uv sync --frozen --no-install-local`).
- **Reusable Actions & Profiles**: `.github/actions/setup-rust-build` configures fast linkers, `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_INCREMENTAL=0`, optional remote `sccache`, and `Swatinem/rust-cache@v2` (`save-if` on `main`); `.github/actions/setup-python-env` handles Python setup. `src/rs/Cargo.toml` defines `[profile.ci]` (`opt-level = 2`, `lto = false`, `codegen-units = 16`, `strip = "symbols"`) and `[profile.release]` (`lto = "thin"`, `codegen-units = 4`).
- **PR vs. Full Matrix**: Lightweight lint, TypeScript, docs, and cleanup jobs run on `ubuntu-slim`. Pull requests run a lean tier (`3.12`, `3.14t`, `3.15t`; PostgreSQL `14` and `18`; representative DB rows). Add label `full-ci` for the full Python/database/macOS matrix or `macos` for macOS Rust tests (`push` to `main` and nightly runs execute the full matrix). `.github/workflows/cache-cleanup.yml` prunes closed-PR caches.

## Direct Markdown Continuity & Chapter-Batch Loop

1. Resolve `.agents/setup-state.json` (`bundle_root: ".agents/bundles"`, `ignore_policy: "shared"`), read [`.agents/bundles/index.md`](../index.md), and load only the active chapter's `spec.md` and `tasks/*.md`.
2. Run preflight checks (`chapter_dependencies_closed_and_reviewed`, `chapter_planning_status_complete`, `dependencies_closed`, `worksheet_complete`, `verification_strategy_declared`, `plan_identity_matches`, `target_symbols_exist`).
3. Implement the chapter's `1..4` vertical-slice tasks in one cohesive pass so shared files are edited once.
4. Run the **Fast Chapter Gate** (`exit 0`), commit exact task-owned code/test paths first as signed commit `<CODE_SHA>`, and update `tasks/*.md`, `chapters/<ch_id>/spec.md`, `chapters/index.md`, root `spec.md`, and affected docs in present tense before running Zero-Context Chapter Review (`@code-reviewer` + `@quality-reviewer`).
5. Run `/flow:learn` to reconcile drift and refresh `knowledge/**`, `.agents/skills/`, and `.agents/agents/`. Archive completed specs on the working branch via `/flow:archive` (`make review-check` rejects resident `state: completed` root specs).

Provenance sources: [`Makefile`](../../../Makefile)[^src-makefile], [`src/rs/Cargo.toml`](../../../src/rs/Cargo.toml)[^src-cargo-toml].

[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^src-tools-scripts-setup-env-sh]: `tools/scripts/setup-env.sh` — Repository tooling module (tools/scripts/setup-env.sh).
[^src-pyproject-toml]: `pyproject.toml` — Python package metadata, dependencies, and tool configuration.
[^src-cargo-toml]: `src/rs/Cargo.toml` — Rust crate manifest (src/rs/Cargo.toml).
[^src-package-json]: `src/ts/vertebra-client/package.json` — TypeScript package manifest (src/ts/vertebra-client/package.json).
