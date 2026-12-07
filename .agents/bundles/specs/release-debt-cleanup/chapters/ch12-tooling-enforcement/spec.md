---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch12-tooling-enforcement
parent_flow: release-debt-cleanup
title: "TypeScript Client, Tools, and Lint Enforcement"
description: "Clean the TypeScript client, tools, Makefile, and CI, then enable lint rules that keep the removed over-checks, swallowed errors, and dead code from returning."
status: stable
state: in_progress
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-server-runtime
  - ch02-framework
  - ch03-data-plane
  - ch04-db-adapters
  - ch05-sqlspec
  - ch06-host-frameworks
  - ch07-agent
  - ch08-rust-runtime
  - ch09-rust-drivers
  - ch10-tests-data
  - ch11-tests-core
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
state_revision: 2
current_task: null
last_verified_checkpoint: 2ad16440
last_reviewed_commit: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T03:50:00Z" }
verified: []
tags:
  - lint
  - enforcement
  - tooling
  - typescript
  - makefile
  - ci
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements R1-R9, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: scout-tests
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: source-scanner inventory"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
  - id: makefile
    resource: Makefile
    title: "Lint, test, docs, and wheel-check targets"
  - id: ci
    resource: .github/workflows/ci.yml
    title: "CI workflow"
  - id: precommit
    resource: .pre-commit-config.yaml
    title: "Pre-commit hooks"
  - id: cargo
    resource: src/rs/Cargo.toml
    title: "Rust workspace manifest"
  - id: review-setup
    resource: tools/scripts/review_setup/validator.py
    title: "Agentic review setup validator"
  - id: docstrings
    resource: tools/docs/scan_public_docstrings.py
    title: "Public docstring scanners"
  - id: verify-storage
    resource: tools/scripts/verify_wheels.py
    title: "Table-driven companion and standalone wheel verifier"
  - id: ts-agent
    resource: src/ts/vertebra-client/src/agent/index.ts
    title: "MCP, A2A, agent stream, and workflow clients"
  - id: biome
    resource: src/ts/vertebra-client/biome.json
    title: "Biome lint configuration"
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: "Naming, layout, and hot-path rules"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Makefile targets and Fast Chapter Gate"
---

# TypeScript Client, Tools, and Lint Enforcement (`ch12-tooling-enforcement`)

<!-- truth: start -->
- This chapter runs last. Chapters 1-11 remove most violations first, so each rule task here fixes only the residual hits [^root-spec].
- Every new rule lands as a ratchet: one task per rule family enables it, fixes residual hits, and deletes the scanner test or custom check it replaces.
- Before a scanner is deleted, its replacement rule is proven to reject one representative violation in a temporary file.
- Ruff `TID251` replaces the `vertebra._typing`, `importlib.import_module`, and `msgspec.json.schema_components` bans; `D418` enforces `.py` overload docstrings while `scan_public_docstrings --check-overloads` stays narrowed to `.pyi` stubs (which Ruff `D418` skips); `S307` and `PLC0415` replace the `eval` scanner and the two function-scoped import scanners in `src/py/tests/unit/test_import_boundaries.py` [^scout] [^scout-tests].
- Import-boundary gates are permanent tests, along with the PY-07 naming check and the storage-plane `to_thread` check in `review_setup` [^root-spec] [^review-setup].
- PA-27 and PA-28 are approved: `t17` updates `py-test` and `check`, and `t28`–`t30` enable `BLE001`/`S110`/`S112`, the Pyright "unnecessary" rules (removing the positional path override in `Makefile`), and the complexity ratchet [^root-spec].
- PA-37 is declined: `t31` (`TRY004`) stays `deferred` with `deferred_by: "user"` and `TRY004` stays off [^root-spec].
- Clippy gains `[workspace.lints]`; `too_many_arguments` is allowed once at workspace level, and every other `allow` carries a reason [^cargo].
- The Makefile composes `lint-all` from `lint-ts`, `lint-py`, `stubtest`, and `lint-rs`, fixes `rs-bench`/`bench-baseline`/`bench-check`, and Linux CI jobs call Makefile targets while macOS Rust stays on direct `cargo test` for GNU Make 3.81 safety [^makefile] [^ci].
- One table-driven `verify_wheels.py` replaces four wheel verifiers; `build_ci_wheels.py verify` keeps its CLI [^verify-storage].
- `review_setup.py` becomes a package; `python -m tools.scripts.review_setup` keeps working [^review-setup].
- `@vertebra/client/agent` keeps its export surface after `agent/index.ts` splits into one file per client [^ts-agent].
- No inline `noqa`, `type: ignore`, or `@ts-expect-error` is added. Config `per-file-ignores` cover only banned-API owner files, lazy-`__getattr__` export modules, legitimate kept-construct owners (`framework/di/_core.py` for `S307`, `server/_dispatch.py` and `server/_responses.py` for `BLE001`), and test-wide or tools-wide exemptions no wider than the scanner a rule replaces [^root-spec].
- Worksheets name test files by the paths chapters 10 and 11 leave, such as `unit/tools/test_review_setup.py`, `unit/test_typing.py`, and `unit/build/packaging/` [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

This chapter turns the cleanup into checks that `make lint-all` enforces (R8) [^root-spec]. It also cleans the code the scout audited outside the Python package: the TypeScript client, `tools/`, the Makefile, and CI [^scout].

### 1.1 Chapter Scope & Deliverables

- TypeScript: strict tsc flags, type-checked tests, Biome complexity, empty-block, and console rules, the `agent/` split, and one test file per adapter.
- Tools: over-check and swallowed-error cuts, world-driver renames and split, SQL adapter split, one wheel verifier, and a slimmer `review_setup` package.
- Makefile and CI: composed lint recipes, one stubtest recipe, fixed benchmark targets (`rs-bench`, `bench-baseline`, `bench-check`), and Linux CI calling Makefile targets while keeping macOS Rust on direct `cargo test`.
- Lint rules: Ruff, Mypy, Pyright, and Clippy rule families, each as one ratchet task.
- Docs: the four section 3 rows this chapter owns, plus changelog entries.

### 1.2 Code Analysis & Seam Summary

| Area | Seam | Finding [^scout] |
| --- | --- | --- |
| Ruff | `pyproject.toml` `[tool.ruff.lint]` | `select = ["E","F","I","UP","B","SIM"]`, no per-file ignores [^pyproject] |
| Pyright | `[tool.pyright]` | `standard`, `include = ["src/py/vertebra"]`; 320 errors with "unnecessary" rules on |
| Mypy | `[tool.mypy]` | `strict` without `warn_unreachable` |
| Clippy | `src/rs/Cargo.toml` | No `[workspace.lints]`; 135 `too_many_arguments` allows [^cargo] |
| Biome and tsc | `biome.json`, `tsconfig.json` | Defaults plus `noExplicitAny`; tests not type-checked [^biome] |
| Makefile | `lint`, `lint-py`, `lint-all`, `dev`, `build` | Extension list 7x, stubtest 12x, ruff path list 6x [^makefile] |
| CI | `ci.yml` lint, docs, macOS Rust steps | Inline recipe copies; docs gate skips `render_diagrams --check` [^ci] |
| Pre-commit | `ruff` and `review-setup` hooks | `review-setup` runs `uv run` without `--no-sync` and matches `review_setup\.py` by path [^precommit] |
| Import bans | `review_setup.py::ReviewSetupValidator._check_python_imports` | 160 lines of AST duplicating `TID251` [^review-setup] |
| Overload docstrings | `scan_public_docstrings.py::scan_overload_docstrings` | Duplicates `D418` [^docstrings] |
| Wheel verifiers | `verify_{oracle,postgres,storage}_wheel.py`, `_wheel_verify.py` | Four entry points, one contract [^verify-storage] |
| TS agent | `src/agent/index.ts` | Four clients in 1,205 lines [^ts-agent] |

### 1.3 Rule Families and What They Replace

| Task | Rules | Replaces | Gate |
| --- | --- | --- | --- |
| `t20` | `TID251` | `_check_python_imports` import bans; `schema_components` scanners | none |
| `t21` | `D418` | `.py` branch of `--check-overloads` (scanner narrowed to `.pyi` stubs) | none |
| `t22` | `S307` | zero-`eval` scanner | none |
| `t23` | `PLC0415`, `TC006` | both function-scoped import scanners | none |
| `t24` | `RET501`, `RET504`, `RET505`, `PIE790`, `PIE810`, `FURB110`, `RUF022` | none | none |
| `t25` | `TRY203`, `TRY300`, `TRY301`, `PERF401` | none | none |
| `t26` | mypy `warn_unreachable`, `redundant-expr`, `truthy-bool`, `redundant-self` | none | none |
| `t27` | Clippy workspace lints | none | none |
| `t28` | `BLE001`, `S110`, `S112` | none | PA-28 (approved) |
| `t29` | Pyright `reportUnnecessary*`, `reportUnused{Class,Function}` | `test_pyproject_typing_and_coverage_policy` if still present | PA-28 (approved) |
| `t30` | `C901`, `PLR0911`, `PLR0912`, `PLR0915` | none | PA-28 (approved) |
| `t31` | `TRY004` | none | PA-37 (declined; deferred) |
| `t01`-`t03` | tsc strict flags, test type-check, Biome complexity, empty blocks, console | none | none |

## 2. Requirements, Concrete Contracts & Architecture

### Chapter Requirements

- **C1 (R8)** Each rule family above is enabled in config and passes on `src/py/vertebra`, `src/py/tests`, `tools`, and `docs/examples`, or on `src/rs` and `src/ts/vertebra-client` for Clippy and Biome.
- **C2 (R8)** A scanner test or custom check is deleted only after its replacement rule rejects a representative violation in a temporary file, with the command and output recorded in `verification_evidence`.
- **C3 (R1, R2)** Tools and the TypeScript client drop internal over-checks and swallowed errors under the root keep rules.
- **C4 (R3)** Makefile, CI, and wheel verifiers keep one copy of each recipe.
- **C5 (R6)** `agent/index.ts`, `_db_drivers.py`, `adapters/sql.py`, and `review_setup.py` split along the scout's seams as pure moves after their logic cuts.
- **C6 (R7)** TypeScript tests are type-checked and organized one file per source module.
- **C7 (R9)** Section 3 rows for `AGENTS.md`, `product-guidelines.md`, `knowledge/workflow.md`, and the review-core checklist are updated.

### Keep List

- TypeScript: wire and protocol decode ladders in `agent/` and `websocket.ts`; browser-boundary `catch {}` around `JSON.parse`, `socket.close`, and `localStorage`; backoff in `client/retry.ts` and `internal/reconnect.ts` (FP-TS-01); `MCP_SESSION_VERSIONS` [^scout].
- Tools: `getattr(sys, "_is_gil_enabled", None)`; `isinstance(..., dict)` on load-driver JSON and `pyproject.toml` data; `except BaseException: rollback; raise` in seeding; `logger.exception` in hook teardown; `from_postgres_report`, which `capture_postgres_adapter_report` calls.
- Checks with no linter equivalent: `check_extras.py`, `check_package_metadata.py`, the docstring leak and TypedDict/Struct scanners, the stubtest presence probe, the PY-07 naming check, and the storage-plane `to_thread` check.
- Import-boundary gates, all permanent: cross-extension imports, Valkey not importing Redis, the GCS embedder not importing storage, and `db/adapters` not importing `vertebra.agent` in `unit/test_import_boundaries.py`; the db and extension gates in `unit/db/test_import_boundaries.py` and `unit/extensions/test_import_boundaries.py`, including no `to_thread` in the Postgres and DuckDB adapters, Cargo dependency isolation, and no `dbapi` in the Oracle crate [^scout-tests]. `TID251` has no per-path scope and replaces none of them.
- Rust: SHM layout asserts, `SAFETY` comments, ring orderings, keep-alive `dead_code` allows, and compile-time `Send`/`Sync` assertions.

### Owner Approval Rows

| Row | Task | State |
| --- | --- | --- |
| PA-27 | `t17` | approved (`completed`) |
| PA-28 | `t28`, `t29`, `t30` | approved (`completed`) |
| PA-37 | `t31` (`TRY004` error types) | declined (`deferred`, `deferred_by: "user"`) |

A declined row turns its task `deferred` with `deferred_by: "user"`. A later task that depended on a deferred task treats that dependency as met.

### Non-Goals / Out-of-Scope

- Ruff `ANN401` (about 7,800 hits), `TRY003`, `PLR0913`, `PLR2004`, `EM`, `D1xx`, and `SLF001` in tests stay off [^scout].
- Clippy `unwrap_used`, `expect_used`, and `needless_pass_by_value` stay off: about 2,400 unwraps are mostly in tests, and PyO3 functions take owned arguments.
- Running `review_setup validate` in CI. It runs in pre-commit and `make review-check` today; adding it is an open question.
- Splitting `targets.py`, `adapters/storage.py`, `adapters/cache.py`, `render_diagrams.py`, `rust_pgo.py`, and `build_server_binary.py`; splits are follow-up work if ever needed.
- Renaming `WorldDriver` protocol methods from `*_sync`/`*_async`; the class names change, the tools-internal protocol stays.
- Deleting Makefile and CI text-pin tests. `ch10` and `ch11` own them under PA-26; `t16` updates any that remain.
- Per-path banned-api for the storage `to_thread` rule; Ruff has no per-path bans.
- `PLW0603` (module `global` statements, 20 hits). Replacing them with holder objects or class attributes adds wrappers and removes no code or scanner.

### Failure Modes / Invariants

| Case | Handling |
| --- | --- |
| A replacement rule misses a form the scanner caught (for example relative `from ._typing import`) | Keep that one sub-check in its current owner and record why. |
| A residual fix would change a public name, argument, error type, or fallback | Stop. Report a new register row. Do not apply the fix. |
| A rule needs an exemption | Use `per-file-ignores` within the root acceptance line's categories, with a reason in evidence. Never inline `noqa`. |
| A fix touches a per-request or per-query path | Run `make bench-micro` before and after; revert and block on regression. |
| `make lint-all` is slower than 60 seconds | The Fast Chapter Gate runs narrowed commands; full `lint-all` runs at `/flow:finish`. |
| `native-drivers-expansion` lands new `verify_*_wheel.py` scripts first | `t12` folds them into the verifier table. |

## 3. Documentation & OKF Knowledge Plan

`[5/5 files documented]`

| Target | Task | Change |
| --- | --- | --- |
| `AGENTS.md` | `t32` | Makefile target descriptions and the boundary-only check sentence. |
| `.agents/bundles/product/product-guidelines.md` | `t32` | Boundary-only validation rule, register approval rule, single PY-07 enforcer [^guidelines]. |
| `.agents/bundles/knowledge/workflow.md` | `t32` | Enabled rule families and composed `lint-all` [^workflow]. |
| `.agents/skills/review-core/references/checklist.md` | `t32` | Over-check and swallowed-error items. |
| `CHANGELOG.md` | `t17`, `t28`, `t29`, `t30`, `t32` | PA-27 and PA-28 entries plus non-register lint rule additions (PA-37 `t31` is deferred). |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| C1 | `t01`, `t02`, `t03`, `t20`-`t30` (`t31` deferred) |
| C2 | `t20`, `t21`, `t22`, `t23` |
| C3 | `t07`, `t08`, `t09`, `t13` |
| C4 | `t12`, `t16`, `t17`, `t18` |
| C5 | `t05`, `t10`, `t11`, `t14` |
| C6 | `t01`, `t05`, `t06` |
| C7 | `t32` |

## 5. Implementation Plan

- [x] [c6367c56] ch12-tooling-enforcement:t01 — Enable strict tsc flags and type-check TypeScript tests (tasks/t01-ts-strict-flags-and-test-typecheck.md)
- [x] [45a1fa19] ch12-tooling-enforcement:t02 — Cap TypeScript cognitive complexity at 25 (tasks/t02-ts-cognitive-complexity-refactor.md)
- [x] [a73cb71a] ch12-tooling-enforcement:t03 — Enable Biome empty-block and console rules (tasks/t03-ts-empty-blocks-and-console-rules.md)
- [x] [bbb63edb] ch12-tooling-enforcement:t05 — Split agent/index.ts into one file per client (tasks/t05-ts-split-agent-module.md)
- [x] [d35f3124] ch12-tooling-enforcement:t06 — Split catch-all adapter tests and flatten tests/unit (tasks/t06-ts-split-adapter-tests.md)
- [x] [ae2fcb5a] ch12-tooling-enforcement:t07 — Remove over-checks in benchmark and docs tools (tasks/t07-tools-benchmark-overchecks.md)
- [x] [cbce4a8b] ch12-tooling-enforcement:t08 — Stop swallowing errors in benchmark tools (tasks/t08-tools-benchmark-swallowed-errors.md)
- [x] [7afebcff] ch12-tooling-enforcement:t09 — Rename world drivers and share the loop lock (tasks/t09-tools-world-driver-cleanup.md)
- [x] [ca6213f9] ch12-tooling-enforcement:t10 — Split world drivers into a db package (tasks/t10-tools-world-driver-split.md)
- [x] [f4f8cb57] ch12-tooling-enforcement:t11 — Split SQL adapter benchmarks per engine (tasks/t11-tools-sql-adapter-split.md)
- [x] [cee7b366] ch12-tooling-enforcement:t12 — Collapse four wheel verifiers into one (tasks/t12-tools-wheel-verifier-consolidation.md)
- [x] [a9bf0644] ch12-tooling-enforcement:t13 — Slim review_setup.py parsing and dispatch (tasks/t13-tools-review-setup-slim.md)
- [x] [6e28866c] ch12-tooling-enforcement:t14 — Split review_setup.py into a package (tasks/t14-tools-review-setup-package.md)
- [x] [90357335] ch12-tooling-enforcement:t16 — Compose Makefile lint and build recipes (tasks/t16-makefile-compose-lint-and-build.md)
- [x] [61f4c632] ch12-tooling-enforcement:t17 — Stop py-test rebuilding and run pytest once in check (tasks/t17-makefile-test-composition.md)
- [x] [b63a81f1] ch12-tooling-enforcement:t18 — Make CI call Makefile targets (tasks/t18-ci-call-makefile-targets.md)
- [x] [532ff92b] ch12-tooling-enforcement:t20 — Replace import-ban scanners with ruff TID251 (tasks/t20-lint-banned-api-tid251.md)
- [x] [e374dee7] ch12-tooling-enforcement:t21 — Replace the overload docstring scanner with D418 (tasks/t21-lint-d418-overload-docstrings.md)
- [x] [0814a4b0] ch12-tooling-enforcement:t22 — Replace the eval scanner with ruff S307 (tasks/t22-lint-s307-eval.md)
- [x] [480609da] ch12-tooling-enforcement:t23 — Enable PLC0415 and TC006 (tasks/t23-lint-import-hygiene.md)
- [x] [e12be217] ch12-tooling-enforcement:t24 — Enable return, pass, and __all__ simplification rules (tasks/t24-lint-simplification-autofix.md)
- [x] [a1da4331] ch12-tooling-enforcement:t25 — Enable TRY203, TRY300, TRY301, and PERF401 (tasks/t25-lint-try-and-perf-rules.md)
- [x] [b3e961ed] ch12-tooling-enforcement:t26 — Enable mypy warn_unreachable and redundancy codes (tasks/t26-mypy-warn-unreachable.md)
- [x] [193402c0] ch12-tooling-enforcement:t27 — Add Clippy workspace lints (tasks/t27-clippy-workspace-lints.md)
- [x] [f2929d28] ch12-tooling-enforcement:t28 — Enable BLE001, S110, and S112 repo-wide (tasks/t28-lint-swallowed-errors-ble001.md)
- [x] [dca3a506] ch12-tooling-enforcement:t29 — Enable Pyright unnecessary-check and unused rules (tasks/t29-pyright-unnecessary-rules.md)
- [x] [057cd9af] ch12-tooling-enforcement:t30 — Add a complexity ratchet for production and tools (tasks/t30-lint-complexity-ratchet.md)
- [-] ch12-tooling-enforcement:t31 — Enable TRY004 and raise TypeError for type checks (tasks/t31-lint-try004-type-errors.md)
- [x] [2ad16440] ch12-tooling-enforcement:t32 — Sync AGENTS.md, guidelines, workflow, checklist, and changelog (tasks/t32-docs-agents-guidelines-workflow.md)

### Execution Order

Four chains run in parallel at the start: TypeScript (`t01`->`t02`->`t03`->{`t05`,`t06`}), benchmark tools (`t07`->`t08`->`t09`->`t10`->`t11`), wheel verification (`t12`), and `TID251`/review setup (`t20`->`t13`->`t14`, with `t12`->`t14`). `t27` has no dependencies. `t21` follows `t08`, `t12`, and `t20`; `t16` follows `t01`, `t12`, and `t21`; `t17` follows `t16`; `t18` follows `t14`, `t16`, and `t21`. Ruff/mypy rule tasks chain `t21`->`t22`->`t23`->`t24`->`t25`->`t26` (with `t16`->`t24`), followed by PA-28 tasks serialized on `CHANGELOG.md` and `Makefile`: `t17`+`t26`->`t28`, `t18`+`t28`->`t29`, `t29`->`t30` (`t31` is deferred). `t32` depends on `t05`, `t06`, `t17`, `t18`, `t26`, `t27`, `t28`, `t29`, and `t30` and runs last.

### Fast Chapter Gate

Each command finishes under 60 seconds on a warm cache. Full `make lint-all` and `make check` run at `/flow:finish`.

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples
uv run --no-sync ruff format --check tools
uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/tools/test_public_docstrings.py src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/tools/test_adapter_benchmarks_sql.py src/py/tests/unit/tools/test_data_apps_native.py -q --tb=short
make -n lint-all check >/dev/null
cd src/ts/vertebra-client && bunx biome check . && bun run typecheck && bunx vitest run
```

## 6. Current State & Remaining Plan Snapshot

All 28 active tasks are implemented and verified at `2ad16440` (`28` completed, `0` pending, `0` blocked, `1` deferred `t31` under PA-37). Fast Chapter Gate passes across Ruff (`1,337` files), targeted pytest (`200 passed`), `make -n lint-all check`, TypeScript Biome/`tsc`/`vitest` (`196/196 passed`), and `review_setup validate`. Dual independent read-only review is the next step before chapter closeout and full `/flow:finish` verification.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements R1-R9, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^scout-tests]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: source-scanner inventory.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^makefile]: `Makefile` — Lint, test, docs, and wheel-check targets.
[^ci]: `.github/workflows/ci.yml` — CI workflow.
[^precommit]: `.pre-commit-config.yaml` — Pre-commit hooks.
[^cargo]: `src/rs/Cargo.toml` — Rust workspace manifest.
[^review-setup]: `tools/scripts/review_setup/validator.py` — Agentic review setup validator.
[^docstrings]: `tools/docs/scan_public_docstrings.py` — Public docstring scanners.
[^verify-storage]: `tools/scripts/verify_wheels.py` — Table-driven companion and standalone wheel verifier.
[^ts-agent]: `src/ts/vertebra-client/src/agent/index.ts` — MCP, A2A, agent stream, and workflow clients.
[^biome]: `src/ts/vertebra-client/biome.json` — Biome lint configuration.
[^guidelines]: `.agents/bundles/product/product-guidelines.md` — Naming, layout, and hot-path rules.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Makefile targets and Fast Chapter Gate.
