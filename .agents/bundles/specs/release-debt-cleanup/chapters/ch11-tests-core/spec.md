---
type: Chapter
flow_id: release-debt-cleanup
chapter_id: ch11-tests-core
parent_flow: release-debt-cleanup
title: "Core, Agent, and Integration Tests"
description: "Cut low-signal tests, consolidate source scanners for chapter 12, and reorganize every Python test directory outside unit/db and unit/extensions to mirror the source layout."
status: stable
state: in_progress
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-server-runtime
  - ch02-framework
  - ch07-agent
  - ch08-rust-runtime
  - ch10-tests-data
replan_trigger: null
plan_revision: 2
plan_commit: a75234db
state_revision: 2
current_task: null
last_verified_checkpoint: b60e9466
last_reviewed_commit: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:15:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T03:50:00Z" }
verified: []
tags:
  - tests
  - cleanup
  - test-layout
  - python
  - agent
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R7, and Owner Approval Register"
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria and canonical test layout"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Polyglot test matrix and test file references"
  - id: review-setup
    resource: tools/scripts/review_setup.py
    title: "Review setup validator and private-typing allowlist"
  - id: ci
    resource: .github/workflows/ci.yml
    title: "CI lint, mypy, check_extras, and pytest jobs"
  - id: pre-commit
    resource: .pre-commit-config.yaml
    title: "Pre-commit review-setup hook file filter"
  - id: pyproject
    resource: pyproject.toml
    title: "Pytest and Ruff configuration"
---

# Core, Agent, and Integration Tests (`ch11-tests-core`)

<!-- truth: start -->
- Scope is every directory under `src/py/tests/` except `unit/db/` and `unit/extensions/`, plus the test paths named in `Makefile`, `.github/workflows/`, `.pre-commit-config.yaml`, and the `review_setup.py` allowlist [^root-spec].
- The scoped suite holds 216 files, 116,445 lines, and 3,072 tests; the scout estimates about 10% of tests carry low signal [^scout-tests-other].
- Organization is the larger problem: eight catch-all files hold 20.3K lines, and about 14 files sit in the wrong directory [^scout-tests-other].
- Every test file ends at `tests/unit/<pkg>/test_<module>.py`, mirroring `src/py/vertebra/<pkg>/<module>.py` [^test-strength].
- Source scanners move into `unit/test_import_boundaries.py`. Import-boundary gates there are permanent; only the `schema_components`, function-scoped-import, and `eval` scanners leave, in the chapter 12 tasks that enable `TID251`, `PLC0415`, and `S307` [^root-spec].
- PA-26 is approved: `t22` deletes brittle Makefile, `pyproject.toml`, `zensical.toml`, CSS, and style source-scanner pins while keeping the four high-signal release, CI-cache, status-check, and relocatable-server contract tests.
- Logic cuts run before pure moves. Each move updates every reference to the old path in the same commit, because `review_setup` fails on a broken bundle source [^review-setup].
- Tests whose names contain `_and_` are not split; the root spec lists that as a non-goal [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

After this chapter, a reader finds the tests for `vertebra/agent/mcp/sessions.py` in `tests/unit/agent/mcp/test_sessions.py`. Catch-all files such as `test_core_and_observability.py` (3,805 lines) are gone. Tests that only pin a removed name, a re-export, or a config substring are deleted [^scout-tests-other].

The chapter runs after `ch01-server-runtime`, `ch02-framework`, `ch07-agent`, `ch08-rust-runtime`, and `ch10-tests-data`. Chapters 1, 2, and 7 split `server/_dispatch.py`, `framework/security.py`, `MCPCore`, `a2a/service.py`, and `runtime.py`, and rewrite the tests of guards they delete. Test targets in this chapter follow the module names those chapters leave, and paths under `unit/db/` and `unit/extensions/` follow the layout chapter 10 leaves.

### 1.1 Chapter Scope & Deliverables

- Low-signal cuts: tombstones, enumerated export pins, weak asserts, embedder pins, existence-only tests, a dead fixture package, and a duplicate `check_extras` run (`t02` to `t05`).
- One scanner file, `src/py/tests/unit/test_import_boundaries.py`, with permanent gates and the three rule-replaced scanners handed to chapter 12 (`t01`).
- Parametrized sibling tests and environment hygiene (`t06`).
- Tests that drive public entry points instead of private `MCPCore`, A2A, and worker helpers (`t08`, `t09`).
- Split catch-all files and relocated misplaced files (`t10` to `t21`).
- Approved PA-26 brittle config-pin deletions with four high-signal release/CI/packaging tests kept (`t22`).
- Present-tense test matrix chapter (`t23`).

### 1.2 Code Analysis & Seam Summary

| Area | Current file | Lines | Target |
| --- | --- | --- | --- |
| Agent core | `unit/agent/test_core_and_observability.py` | 3,805 | `unit/agent/core/test_<module>.py`, `unit/agent/test_telemetry.py` |
| Agent runtime | `unit/agent/test_runtime_and_workflows.py` | 2,990 | `unit/agent/providers/`, `test_runtime.py`, `test_confirmation.py`, `test_controller.py`, `test_sessions.py` |
| MCP | `unit/agent/test_mcp_core_and_plugin.py`, `test_mcp_protocol_sessions_and_sse.py` | 5,784 | `unit/agent/mcp/` |
| Telemetry | `unit/telemetry/test_telemetry_and_platform.py` | 2,892 | `unit/telemetry/test_<module>.py`, `unit/server/test_platform.py` |
| Framework | `unit/framework/test_framework_subdomains.py` | 2,064 | `unit/framework/security/`, `test_htmx.py`, `test_channels.py`, `test_stores.py` |
| Server | `unit/server/test_runner.py` | 2,500 | `unit/server/test_dispatch.py`, `test_worker.py` |
| Packaging | `unit/build/test_packaging_and_pgo.py` | 1,923 | `unit/build/packaging/`, `unit/tools/test_check_extras.py` |
| Storage | `unit/storage/test_gcs_token_refresh.py` | 1,959 | DuckDB and embedder tests leave for `unit/db` and `unit/embeddings` |

Path references outside tests that a move must update:

| Reference | Old path |
| --- | --- |
| `tools/scripts/review_setup.py::ReviewSetup._check_python_imports` (`allowed_private_typing`) | `unit/framework/test_typing.py` [^review-setup] |
| `.pre-commit-config.yaml` `review-setup` hook `files:` | `unit/test_review_setup.py` [^pre-commit] |
| `Makefile` `redis-test` and `valkey-test` recipes | `unit/framework/test_queue_backends_and_channels.py` (not moved) |
| About 50 lines in `.agents/bundles/knowledge/**`, 15 of them in `testing/polyglot-test-matrix.md` | catch-all and misplaced files [^test-matrix] |
| `.agents/bundles/specs/native-drivers-expansion/**` | `unit/build/test_packaging_and_pgo.py` |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Chapter Requirements

- **C1 Cut low-signal tests.** Delete tombstone, export-pin, existence-only, no-assert, and stubtest-covered tests (root R7).
- **C2 Keep every gate live.** A scanner leaves pytest only when a lint rule replaces it in the same commit, or when PA-26 approves its deletion.
- **C3 Mirror the source layout.** Every test file maps to one source module or package. New test directories get `__init__.py`.
- **C4 Moves are pure.** Test bodies move byte for byte. Only imports, docstrings, and repo-root depth change. Collected test counts match before and after.
- **C5 References move with files.** Each move task updates every reference to the old path in the same commit.
- **C6 Public seams in tests.** Tests drive public entry points when one reaches the branch under test.

### 2.2 Scanner Hand-Off to Chapter 12

`t01` collects these tests in `src/py/tests/unit/test_import_boundaries.py`. Chapter 12 deletes each scanner that has a replacement rule in the task that enables that rule. Rows marked `none` are permanent import-boundary gates; no chapter deletes them. `TID251` is a repo-wide ban with no per-path scope, so it cannot express a rule such as "db adapters must not import `vertebra.agent`".

| Test in `test_import_boundaries.py` | Origin | Replacement rule |
| --- | --- | --- |
| `test_framework_extension_imports_isolated_from_siblings_and_alchemy` | `framework/test_typing.py` | none; runtime import check stays |
| `test_framework_extensions_do_not_import_each_other` | `framework/test_typing.py` | none; permanent import-boundary gate |
| `test_scanned_modules_do_not_call_msgspec_schema_components` | `framework/test_typing.py`, `agent/test_core_and_observability.py` | `TID251` banned API |
| `test_scanned_modules_have_no_function_scoped_imports` | `framework/test_typing.py` | `PLC0415` |
| `test_queues_config_has_no_function_scoped_imports` | `extensions/test_import_boundaries.py` (collected by `ch10-tests-data:t29`) | `PLC0415` |
| `test_db_adapters_do_not_import_agent` | `agent/test_mcp_enterprise_tools.py` | none; permanent import-boundary gate |
| `test_google_embedder_does_not_import_storage` | `storage/test_gcs_token_refresh.py` | none; permanent import-boundary gate |
| `test_valkey_queue_backend_does_not_import_redis` | `framework/test_queue_backends_and_channels.py` | none; permanent import-boundary gate |
| `test_agent_schema_module_has_no_eval_calls` | `agent/test_core_and_observability.py` | `S307` |

### 2.3 Chapter Keep List

- `importorskip` (109 sites) and `skipif` (16 sites): optional dependency and platform gates.
- `unit/test_freethreaded_gil.py::test_native_modules_declare_gil_used_false` and every multi-thread GIL test in that file.
- `unit/framework/test_import_map.py::test_generate_import_map_include_client_and_sync_wheel_bundle` and `::test_client_subpaths_derived_dynamically_from_package_json`: Python and TypeScript version and subpath parity.
- `unit/docs/test_examples.py`: executes documented examples and checks their layout.
- `integration/agent/{mcp,a2a}_conformance_app.py`: their `test_*` functions are conformance tool handlers.
- `pytest.raises(ValueError | TypeError)` on wire and user input.
- Subprocess import-isolation tests.
- `@pytest.mark.anyio` usage and the root `conftest.py` SHM sweep, plus `unit/test_conftest_shm_cleanup.py`, which tests that sweep.
- `unit/test_review_setup.py::test_real_repo_review_setup_passes` and `::test_real_repo_bundles_and_privacy_pass`: CI runs neither pre-commit nor `make review-check`, so these are the only CI gate on review setup [^ci].
- `unit/build/test_packaging_and_pgo.py::test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete` and `::test_pyproject_sqlalchemy_dialect_entry_points_resolve`.
- `test_optional_dependency_literals_name_declared_extras` and its helper chain: `check_extras.py` does not check malformed literals.
- Wall-clock sleeps in scope: each one simulates work duration or polls a subprocess under a deadline.
- `unit/tools/test_bench_infrastructure.py::test_release_workflow_guards_sdist_pypi_and_git_pins`, `::test_ci_jobs_behind_build_native_state_their_own_status_check`, `::test_ci_matrix_jobs_restore_the_uv_cache_that_build_native_saves`, and `unit/build/packaging/` `test_build_rs_and_maturin_wheel_include_for_relocatable_server`: high-signal release, CI, and relocatable-server contract guards carved out of PA-26 in `t22`.
- `unit/framework/test_app.py::test_welcome_page_assets_shipped_in_package_data`: it reads packaged assets through `importlib.resources`.

### 2.4 Non-Goals / Out-of-Scope

- Splitting tests whose names contain `_and_` (1,100 names); a root non-goal [^root-spec].
- `unit/db/` and `unit/extensions/`, owned by `ch10-tests-data`. `t01`, `t18`, `t19`, and `t21` each write a small, named change there against chapter 10's layout. Files chapter 10 created in this chapter's directories (`framework/test_channels.py`, `framework/test_vite_and_docs_portal.py`, `server/test_lanes.py`, `build/codegen/test_codegen_suite.py`, `extensions/litestar/__init__.py`) are appended to, never recreated.
- Moving `unit/docs/test_examples.py` layout checks into a `tools/docs` checker: it adds a tool and removes no lines, and the checks stay valid in pytest.
- Folding `test_optional_dependency_literals_name_declared_extras` into `tools/scripts/check_extras.py`: `tools/` belongs to chapter 12. `t17` moves the gate to `unit/tools/test_check_extras.py` as the hand-off point.
- Per-test review of the 351 `pytest.raises(ValueError | TypeError)` sites: each production chapter that deletes a guard deletes that guard's tests (root edge-case table).
- `*legacy_error_handler*` tests in `unit/server/test_exception_policy.py` and `test_worker_exceptions.py`: `ch01-server-runtime` owns them under PA-02.
- Private coupling beyond the files named in `t08` and `t09`: other private calls follow modules that chapters 1, 2, and 7 still reshape.
- Enabling `TID251`, `PLC0415`, and `S307`, which chapter 12 does.

### 2.5 Failure Modes / Invariants

| Case | Required handling |
| --- | --- |
| A moved test resolves the repo root with `Path(__file__).parents[N]` | Recompute `N` for the new depth; collection fails loudly otherwise. |
| A moved test loads files beside it (`unit/agent/fixtures/`) | Move the fixture directory with the test. |
| Two new files share a basename in different directories | Both directories carry `__init__.py`; `unit/` uses package-mode collection. |
| A knowledge chapter `sources:` entry names a moved file | Update it in the same commit; `review_setup validate` fails on broken sources. |
| A target module was renamed by chapters 1, 2, or 7 | Name the test file after the current module and record the mapping in the commit body. |
| A test listed for deletion no longer exists | Skip it; an earlier chapter already removed it. |
| Collected counts differ after a move | Stop and find the lost or duplicated test before committing. |

## 3. Documentation & OKF Knowledge Plan

`[13/13 files documented]`

| Target | Task | Change |
| --- | --- | --- |
| `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` | `t10` to `t13`, `t23` | Path fixes per move; `t23` rewrites the layout description. |
| `.agents/bundles/knowledge/domains/storage/object-storage.md` | `t04` | Remove the deleted integration storage fixture source. |
| `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` | `t14` | New telemetry test paths. |
| `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md` | `t16` | `test_runner.py` path. |
| `.agents/bundles/knowledge/workflow.md` | `t16` | `test_runner.py` path. |
| `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` | `t17` | Packaging test paths. |
| `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` | `t17` | Packaging test paths. |
| `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` | `t17`, `t20` | Packaging and bench test paths. |
| `.agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md` | `t19` | `unit/build/codegen/` paths. |
| `.agents/bundles/knowledge/domains/framework/framework-extension-limitations.md` | `t19` | `_queue_doubles.py` name. |
| `.agents/skills/review-python-framework/references/layout-and-serializers.md` | `t19` | `unit/test_typing.py` path. |
| `docs/usage/a2a-and-workflows.md` | `t11` | `providers/test_live.py` path. |
| `CHANGELOG.md` | `t22` | One PA-26 line. |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| Root R4 dead code | `t04` |
| Root R6 file size | `t10`, `t11`, `t12`, `t14`, `t15`, `t16`, `t17`, `t18` |
| Root R7 test signal | `t02`, `t03`, `t05`, `t06`, `t22` |
| Root R7 mirrored layout | `t10` to `t21` |
| Root R8 enforcement hand-off | `t01` |
| Root R9 docs | `t04`, `t10` to `t21`, `t23` |
| C1 | `t02`, `t03`, `t05` |
| C2 | `t01`, `t22` |
| C3, C4, C5 | `t10` to `t21` |
| C6 | `t08`, `t09` |

## 5. Implementation Plan

### Low-Signal Cuts and Scanner Hand-Off

- [x] [68875c20] t01 — Consolidate import-boundary and source scanners into one file (tasks/t01-consolidate-source-scanners.md)
- [x] [cc9d237a] t02 — Delete framework and utils tombstone and export-pin tests (tasks/t02-delete-framework-tombstones.md)
- [x] [38f17337] t03 — Delete runtime existence, stubtest-covered, and duplicate-lint tests (tasks/t03-delete-runtime-existence-tests.md)
- [x] [33a34fa1] t04 — Delete the unused integration storage fixture package (tasks/t04-delete-dead-storage-fixtures.md)
- [x] [e43efc78] t05 — Cut enumerated export pins, weak asserts, and embedder pins (tasks/t05-audit-export-pins-and-weak-asserts.md)
- [x] [adc0eead] t06 — Parametrize sibling tests and fix environment hygiene (tasks/t06-parametrize-twins-and-env-hygiene.md)

### Public Entry Points in Tests

- [x] [dfe6b8a7] t08 — Rewrite MCP and A2A tests through public entry points (tasks/t08-decouple-agent-tests-from-privates.md)
- [x] [49d14084] t09 — Rewrite server dispatch tests through public entry points (tasks/t09-decouple-server-tests-from-privates.md)

### Catch-All Splits and Relocations

- [x] [295f4f31] t10 — Split the agent core catch-all test file (tasks/t10-split-agent-core-tests.md)
- [x] [b93a97f6] t11 — Split agent runtime tests and move provider tests (tasks/t11-split-agent-runtime-and-providers.md)
- [x] [82b80d42] t12 — Split the two MCP catch-all test files (tasks/t12-split-mcp-catch-all-tests.md)
- [x] [d31521a2] t13 — Move remaining MCP and A2A tests into mirrored packages (tasks/t13-move-mcp-and-a2a-test-files.md)
- [x] [e465c561] t14 — Split the telemetry and platform catch-all test file (tasks/t14-split-telemetry-tests.md)
- [x] [8118424e] t15 — Split the framework subdomains catch-all test file (tasks/t15-split-framework-subdomain-tests.md)
- [x] [b9a82a5f] t16 — Split server runner tests and redistribute ffi tests (tasks/t16-split-runner-and-ffi-tests.md)
- [x] [47101101] t17 — Split the packaging and PGO catch-all test file (tasks/t17-split-packaging-tests.md)
- [x] [e46aba4d] t18 — Move DuckDB and embedder tests out of GCS token tests (tasks/t18-split-gcs-token-tests.md)
- [x] [c100c36c] t19 — Relocate misplaced framework, codegen, and typing tests (tasks/t19-relocate-framework-misplaced-tests.md)
- [x] [5390be06] t20 — Relocate top-level unit test files into package directories (tasks/t20-relocate-top-level-unit-tests.md)
- [x] [292bf21c] t21 — Move Litestar fast-path tests out of unit/server (tasks/t21-relocate-litestar-server-tests.md)

### Owner-Approved Deletions and Docs

- [x] [6e490652] t22 — Delete config text pins and style source scanners (tasks/t22-delete-config-pins-and-style-scanners.md)
- [x] [d8bd7d6e] t23 — Sync the test matrix chapter and changelog (tasks/t23-sync-test-docs-and-changelog.md)

### Task Order

- `t01`, `t02`, `t03`, `t04` are independent and start first.
- `t05` follows `t01` to `t03`; `t06`, `t08`, `t09`, `t10`, `t14`, `t15`, `t17`, `t18`, `t19`, and `t21` follow `t05`.
- Agent moves chain `t10` -> `t11` -> `t12` -> `t13`; `t12` also needs `t08`.
- `t16` needs `t09` and `t14`; `t17` needs `t03` and `t05`; `t18` needs `t01` and `t05`; `t19` needs `t02`, `t05`, `t06`, and `t17`; `t20` needs `t06`, `t15`, and `t17`.
- `t22` runs after the moves of the files it edits (`t01`, `t14`, `t17`, `t19`, `t20`), and `t23` runs last after `t04`, `t10` to `t22`.
- `t01`, `t18`, `t19`, and `t21` write under `unit/db/` or `unit/extensions/` at the paths chapter 10 leaves; the chapter-level dependency on `ch10-tests-data` orders them.

### Fast Chapter Gate (`< 60s`)

```bash
uv run --no-sync ruff check src/py/tests && uv run --no-sync ruff format --check src/py/tests
uv run --no-sync pytest src/py/tests/unit src/py/tests/integration --collect-only -q
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/test_typing.py src/py/tests/unit/telemetry src/py/tests/unit/agent/core -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

Full `make py-test` and `make check` run only at `/flow:finish`. CI also runs Mypy over `src/py/tests/unit` [^ci], so each task runs `mypy` on the files it touches.

## 6. Current State & Remaining Plan Snapshot

All 22 tasks are implemented and verified (`22` completed, `0` pending, `0` blocked, `0` deferred) with Fast Chapter Gate passing at `b60e9466` (`ruff` clean, strict `mypy src/py/tests/unit` 0 errors across 442 files, `15,999` collected tests across `unit` and `integration`, `374 passed, 1 skipped` on the gate suite, and `review_setup validate` passing). Dual independent read-only review is the next step before chapter closeout. Pytest settings come from `pyproject.toml` [^pyproject].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R7, and Owner Approval Register.
[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria and canonical test layout.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Polyglot test matrix and test file references.
[^review-setup]: `tools/scripts/review_setup.py` — Review setup validator and private-typing allowlist.
[^ci]: `.github/workflows/ci.yml` — CI lint, mypy, check_extras, and pytest jobs.
[^pre-commit]: `.pre-commit-config.yaml` — Pre-commit review-setup hook file filter.
[^pyproject]: `pyproject.toml` — Pytest and Ruff configuration.
