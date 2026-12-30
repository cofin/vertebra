---
type: Guide
title: Agentic Review and Benchmark Gates
description: Manifest-driven review workflow, checklist validation, and benchmark regression gates.
status: stable
tags:
  - review
  - testing
  - benchmarks
  - quality
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:bb-learn
    at: "2026-12-30T07:05:00Z"
    commit: "80ddd0933"
  - by: agent:executor
    at: "2026-12-20T21:40:00Z"
    commit: "712f80c60"
  - by: agent:flow-executor
    at: "2026-12-13T15:43:38Z"
    commit: 73515656
  - by: agent:flow-executor
    at: "2026-11-17T08:15:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: src-tools-scripts-review-setup-py
    resource: repo:tools/scripts/review_setup/validator.py
    title: "Repository tooling module (tools/scripts/review_setup/validator.py)"
  - id: src-review-core-references-areas-toml
    resource: repo:.agents/skills/review-core/references/areas.toml
    title: "Repository source (.agents/skills/review-core/references/areas.toml)"
  - id: src-tools-benchmarks-cli-py
    resource: repo:tools/benchmarks/cli.py
    title: "Repository tooling module (tools/benchmarks/cli.py)"
  - id: src-makefile
    resource: repo:Makefile
    title: "Canonical polyglot build, test, lint, docs, and benchmark targets"
  - id: src-check-extras-py
    resource: repo:tools/scripts/check_extras.py
    title: "Bidirectional pyproject.toml optional extras parity checker"
  - id: src-check-coverage-thresholds
    resource: repo:tools/scripts/check_coverage_thresholds.py
    title: "Polyglot Python JSON and Rust LCOV coverage threshold checker"
  - id: src-vitest-config
    resource: repo:src/ts/vertebra-client/vitest.config.ts
    title: "TypeScript Vitest V8 coverage thresholds"
  - id: src-sqlspec-microbench
    resource: repo:tools/benchmarks/sqlspec_micro.py
    title: "SQLSpec microbenchmark regression check"
  - id: src-sqlspec-property-tests
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py
    title: "Hypothesis property-equivalence tests for SQLSpec and wire encoding"
---

# Agentic Review and Benchmark Gates

<!-- truth: start -->
- `make review-route BASE=origin/main` maps modified files to owning areas and shards (covering all 17 PyO3 extensions under `[areas.pyo3-bridge]`).
- `make lint` / `make lint-all` enforce `bun run typecheck` (`tsc --noEmit` and `tsc -p tsconfig.test.json`), bare `pyright` (`src/py/vertebra` and `tools`), `tools/scripts/check_extras.py`, `tools/scripts/check_package_metadata.py`, and fail-loud 17-extension `mypy.stubtest`; `make review-check` runs local agentic review validation on demand.
- Polyglot coverage gates enforce Python line+branch floors (`make coverage`: `>= 85%` line, `>= 71%` branch, `>= 90%` on `extensions/sqlspec/driver` and `native.py`), Rust per-crate line floors (`make rs-coverage`: `>= 70%` default, with per-crate `--crate-min-line` ratchet floors for the 13 crates whose PyO3 bindings or live-server paths are exercised outside Rust-only tests, excluding `vertebra-test-support`), and TypeScript V8 floors (`make ts-coverage`: `lines >= 85`, `branches >= 80`, covering `src/**/*.{ts,tsx}`) [^src-check-coverage-thresholds] [^src-vitest-config].
- Test reviews enforce anti-monolith (`<= 1,500`-LOC domain modules with shared contract harnesses) and anti-tiny-file (`>= 4` tests per module) hygiene, protocol-verified doubles under `src/py/tests/_support/`, and `hypothesis` / inline Rust `proptest` equivalence tests without exceeding 17 Cargo integration binaries [^src-sqlspec-property-tests].
- `make bench-check BASELINE=pre-refactor` runs `rs-bench` and enforces `<= 3%` throughput regression and `<= 5%` latency increase; `python -m tools.benchmarks.sqlspec_micro --check` gates SQLSpec hot-path overhead [^src-sqlspec-microbench].
- Every false-positive suppression is cataloged in `false-positive-suppressions.md` with concrete evidence.
<!-- truth: end -->

## Overview

The Vertebra agentic review system provides automated, manifest-driven static and architectural quality gates across Rust, Python, and TypeScript subsystems. It pairs specialized review skills with strict finding ledgers, workspace type/extras parity gates, and automated performance regression checks.

## Review Architecture

1. **Manifest and Routing**:
   - `areas.toml` defines area manifests, ownership patterns, shard paths, validation budgets, and static subagent tool lists (omitting runtime-only dynamic MCP multiplexer tools `call_mcp_tool`, `list_resources`, and `read_resource` from `.agents/agents/*.md` frontmatter so custom subagents launch cleanly against the static tool registry). `[areas.pyo3-bridge]` owns all 17 native extensions and their `.pyi` stubs.
   - `make review-route BASE=origin/main` routes changed repository files to their designated area reviewers.
2. **Review Execution, Static Type/Extras Gates, and Ledger Validation**:
   - Area reviewers audit code against authoritative checklists (`RT-01..12`, `HTTP-01..12`, `FFI-01..10`, `PY-01..14`, etc.).
   - `make review-check` enforces AST-level Python structural invariants in [`tools/scripts/review_setup/validator.py`](../../../../tools/scripts/review_setup/validator.py)[^src-tools-scripts-review-setup-py], including `PY-07` (clean domain naming without `Vertebra*`, `Native*`, `*Vtb*`, or `X = Y` compatibility aliases), `python_imports` (rejecting cross-module imports of single-underscore symbols other than `_vertebra`/`_native`, cross-directory underscore module imports outside the four reserved package-local names, cross-package private module imports, `_Rust`/`_Native` import aliases, and plain-to-underscore import aliases), and `PYO3-01` (storage-plane adapters must use native Rust Tokio awaitables instead of `to_thread`), while `make lint-all` (Ruff `TID251` and `PLC0415`) enforces `PY-08`.
   - `make lint` and `make lint-all` ([`Makefile`](../../../../Makefile)[^src-makefile]) compose `lint-ts`, `lint-py`, `stubtest`, and `lint-rs`: Biome + `bun run typecheck` (`tsc --noEmit` and `tsc -p tsconfig.test.json`), `uv run --no-sync` across Ruff, Mypy, and bare `pyright` (`src/py/vertebra` and `tools`), bidirectional extras verification via [`tools/scripts/check_extras.py`](../../../../tools/scripts/check_extras.py)[^src-check-extras-py], package metadata verification via `tools/scripts/check_package_metadata.py`, fail-loud extension presence checks + `mypy.stubtest` across all 17 extensions, and Rust `cargo fmt` + `cargo clippy --workspace --all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server -- -D warnings`.
   - Findings adhere to machine-validated Markdown ledgers checked via `uv run --no-sync python -m tools.scripts.review_setup ledger <path>`.
3. **Coverage & Test-Hygiene Gates**:
   - **Branch & Line Coverage Enforcement**: `make coverage` runs parallel branch coverage (`branch = true`, `parallel = true`), combines shards, and invokes [`tools/scripts/check_coverage_thresholds.py`](../../../../tools/scripts/check_coverage_thresholds.py)[^src-check-coverage-thresholds] (`>= 85%` global line, `>= 71%` global branch, `>= 90%` line on `extensions/sqlspec/driver` and `native.py`). `make rs-coverage` enforces a `>= 70%` default per-crate Rust line floor (with explicit `--crate-min-line` ratchet floors for `resp` 64, `mssql` 64, `db2` 62, `mysql` 58, `sqlite` 58, `bigquery` 56, `postgres` 56, `spanner` 56, `duckdb` 54, `py` 54, `oracle` 47, and PyO3-only `redis`/`valkey` 0, excluding `vertebra-test-support`) via `cargo llvm-cov nextest --workspace --lcov`, and `make ts-coverage` enforces [`vitest.config.ts`](../../../../src/ts/vertebra-client/vitest.config.ts)[^src-vitest-config] (`lines: 85`, `branches: 80`, `src/**/*.{ts,tsx}`).
   - **Anti-Monolith & Anti-Tiny-File Hygiene**: Domain unit test modules stay focused below `1,500` LOC by splitting by transport/domain and factoring shared invariants into contract harnesses (`AdapterContractCase`, `_asgi_extension_contract.py`) and sync/async `mode` parametrization (`tests._support.{settle,enter_context}`). Standalone 1–3 test files are consolidated into owning domain modules, and shared test doubles live under `src/py/tests/_support/` rather than duplicated per-package `_doubles.py` files.
   - **Property Equivalence**: Parameter rebinding, identifier quoting, and wire-codec round-trips carry `hypothesis` equivalence tests ([`test_property_equivalence.py`](../../../../src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py)[^src-sqlspec-property-tests]) and inline Rust `proptest` unit modules (`vertebra-core::wire_proptests`), keeping Cargo integration binaries capped at 17.
4. **Benchmark Regression Gate**:
   - `make rs-bench`: Runs Rust Criterion benchmarks (`vertebra-core`, `vertebra-http`, `vertebra-postgres`).
   - `make bench-micro`: Measures hot-path primitive and warm import latencies.
   - `uv run --no-sync python -m tools.benchmarks.sqlspec_micro --check`: Enforces SQLSpec session, struct, JSON-bytes, and plugin overhead ceilings without external DB containers [^src-sqlspec-microbench].
   - `make bench-baseline NAME=pre-refactor`: Runs `rs-bench` and records authoritative baseline metrics.
   - `make bench-check BASELINE=pre-refactor`: Runs `rs-bench` and ensures zero regressions exceeding 3% throughput drop or 5% latency increase.

Provenance sources: [^src-review-core-references-areas-toml], [^src-tools-benchmarks-cli-py].

[^src-tools-scripts-review-setup-py]: `tools/scripts/review_setup/validator.py` — Repository tooling module (tools/scripts/review_setup/validator.py).
[^src-review-core-references-areas-toml]: `.agents/skills/review-core/references/areas.toml` — Repository source (.agents/skills/review-core/references/areas.toml).
[^src-tools-benchmarks-cli-py]: `tools/benchmarks/cli.py` — Repository tooling module (tools/benchmarks/cli.py).
[^src-makefile]: `Makefile` — Canonical polyglot build, test, lint, docs, and benchmark targets.
[^src-check-extras-py]: `tools/scripts/check_extras.py` — Bidirectional `pyproject.toml` optional extras parity checker.
[^src-check-coverage-thresholds]: `tools/scripts/check_coverage_thresholds.py` — Polyglot Python JSON and Rust LCOV coverage threshold checker.
[^src-vitest-config]: `src/ts/vertebra-client/vitest.config.ts` — TypeScript Vitest V8 coverage thresholds (`lines: 85`, `branches: 80`).
[^src-sqlspec-microbench]: `tools/benchmarks/sqlspec_micro.py` — Deterministic SQLSpec microbenchmark regression gate.
[^src-sqlspec-property-tests]: `src/py/tests/unit/extensions/sqlspec/test_property_equivalence.py` — Hypothesis property-equivalence tests for SQLSpec and wire encoding.
