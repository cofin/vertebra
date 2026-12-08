---
type: Task
id: "ch11-tests-core:t22"
chapter_id: ch11-tests-core
title: "Delete config text pins and style source scanners"
description: "Delete brittle Makefile, pyproject, zensical, CSS, and style source-scanner pins while keeping the four high-signal release/CI/relocatable-server contract tests."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch11-tests-core:t01"
  - "ch11-tests-core:t14"
  - "ch11-tests-core:t17"
  - "ch11-tests-core:t19"
  - "ch11-tests-core:t20"
read_set:
  - src/py/tests/unit/test_typing.py
  - src/py/tests/unit/framework/test_database_plugin.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/telemetry/test_genai.py
  - src/py/tests/unit/build/packaging/
  - src/py/tests/unit/tools/test_build_server_binary.py
  - src/py/tests/unit/tools/test_bench_infrastructure.py
  - src/py/tests/unit/tools/test_bench_fixtures.py
  - src/py/tests/unit/tools/test_docs_tooling.py
  - CHANGELOG.md
files:
  - src/py/tests/unit/test_typing.py
  - src/py/tests/unit/framework/test_database_plugin.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/telemetry/test_genai.py
  - src/py/tests/unit/build/packaging/
  - src/py/tests/unit/tools/test_build_server_binary.py
  - src/py/tests/unit/tools/test_bench_infrastructure.py
  - src/py/tests/unit/tools/test_bench_fixtures.py
  - src/py/tests/unit/tools/test_docs_tooling.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/test_typing.py
  - src/py/tests/unit/framework/test_database_plugin.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/telemetry/test_genai.py
  - src/py/tests/unit/tools/test_bench_infrastructure.py
  - src/py/tests/unit/tools/test_bench_fixtures.py
  - src/py/tests/unit/tools/test_docs_tooling.py
estimated_loc: 650
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 6e490652
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 6e490652
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R7, and Owner Approval Register"
tags:
  - tests
  - config-pins
  - scanners
---

# Delete config text pins and style source scanners

## Objective & Scope Boundary

Implement approved Owner Approval Register row PA-26 for this chapter [^root-spec] [^scout-tests-other]. Delete brittle `Makefile`, `pyproject.toml`, `zensical.toml`, CSS, and style/tombstone source-scanner pins that have no lint replacement. Keep import-boundary gates in `unit/test_import_boundaries.py` and keep the four high-signal release, CI-cache, status-check, and relocatable-server contract tests listed below.

Class: `behavior_change`, public (PA-26 approved).

## Bounded Read Manifest

Locate each test by name with `git grep -n "def <name>" -- src/py/tests`, because `t14`, `t17`, and `t20` move some of them.

Delete list (brittle text pins and style scanners):

- `test_pyproject_typing_and_coverage_policy`
- `test_database_plugin_lives_in_framework_layer_and_uses_provider`
- `test_redis_and_valkey_lua_promote_array_like_envelope_and_nack` (only its `nack_src` AST block)
- `test_genai_module_places_tuple_dunder_all_at_module_top`
- `test_release_workflow_python_315_matrix`, `test_makefile_and_ci_release_workflows_wire_core_wheel_smoke_and_arm64`
- `test_makefile_isolates_pypi_duckdb_and_oracle_test_has_no_fallback`, `test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest`, `test_ci_workflow_defines_db_conformance_matrix_and_oracle_job`, `test_ci_workflow_lint_macos_and_thirteen_wheel_checks`, `test_bench_comparators_group_isolation` (pin half only)
- `test_pyproject_bench_comparators_group_isolated`
- `test_zensical_navigation_separates_server_databases_and_storage`, `test_zensical_css_and_attribute_templates_enforce_left_bars_and_non_empty_rows`, `test_agent_reference_documents_session_store_members`, `test_zensical_config_branding_uses_cofin_vertebra`

Explicit keep list (high-signal CI, release, and packaging contract tests):

1. `test_release_workflow_guards_sdist_pypi_and_git_pins` (originally `src/py/tests/unit/test_bench_infrastructure.py:534`, moved to `unit/tools/test_bench_infrastructure.py`)
2. `test_build_rs_and_maturin_wheel_include_for_relocatable_server` (originally `src/py/tests/unit/build/test_packaging_and_pgo.py:1109`, moved to `unit/build/packaging/`)
3. `test_ci_jobs_behind_build_native_state_their_own_status_check` (originally `src/py/tests/unit/test_bench_infrastructure.py:486`, moved to `unit/tools/test_bench_infrastructure.py`)
4. `test_ci_matrix_jobs_restore_the_uv_cache_that_build_native_saves` (originally `src/py/tests/unit/test_bench_infrastructure.py:498`, moved to `unit/tools/test_bench_infrastructure.py`)

## Contracts & Edge Cases

- Delete each listed test whole, except two partial cuts:
  - `test_redis_and_valkey_lua_promote_array_like_envelope_and_nack`: delete the `nack_src`, `tree`, `func_node` lines; keep the envelope, Lua, and enqueue behavior asserts; drop `_and_nack` from the name.
  - `test_bench_comparators_group_isolation`: delete the `Makefile` and `pyproject.toml` asserts; keep the `FIXTURE_SPECS` MinIO checks and the three `pytest.raises(ValueError, match="MinIO")` blocks; rename it `test_minio_fixtures_are_rejected`.
- Keep helpers, constants, and imports (`yaml`, `_ci_jobs`, `_extract_package_name`, etc.) still used by the four kept high-signal tests; delete only helpers and imports that become unused.
- Remove the deleted names from the `__all__` tuple in `test_docs_tooling.py`.
- Keep the four high-signal tests enumerated above, plus `test_framework_extension_imports_isolated_from_siblings_and_alchemy` and every scanner in `unit/test_import_boundaries.py`, the SQLAlchemy entry-point tests, `test_optional_dependency_literals_name_declared_extras`, `test_real_repo_review_setup_passes`, `test_real_repo_bundles_and_privacy_pass`, and the `test_import_map.py` package parity tests.
- Add one line under the unreleased "Changed" heading of `CHANGELOG.md`, unless chapter 10 already added the PA-26 line: brittle `Makefile`, `pyproject.toml`, and docs-config text pins left the test suite while release/CI/relocatable-server contract guards stay.

## Test Matrix

| File | Expectation after cut |
| --- | --- |
| each edited file | passes; only deleted tests leave the collected count |

## Verification

```bash
uv run --no-sync ruff check src/py/tests && uv run --no-sync ruff format --check src/py/tests
uv run --no-sync pytest src/py/tests/unit/test_typing.py src/py/tests/unit/framework/test_database_plugin.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/telemetry src/py/tests/unit/build/packaging src/py/tests/unit/tools/test_bench_infrastructure.py src/py/tests/unit/tools/test_bench_fixtures.py src/py/tests/unit/tools/test_docs_tooling.py -n auto -q --tb=short
```

## Acceptance Criteria

- `git grep -n -e '"Makefile"' -e "zensical.toml" -e "extra.css" -- src/py/tests ':!src/py/tests/unit/db' ':!src/py/tests/unit/extensions'` returns only tests that read their own `tmp_path` output.
- All four explicitly kept high-signal tests (`test_release_workflow_guards_sdist_pypi_and_git_pins`, `test_build_rs_and_maturin_wheel_include_for_relocatable_server`, `test_ci_jobs_behind_build_native_state_their_own_status_check`, and `test_ci_matrix_jobs_restore_the_uv_cache_that_build_native_saves`) remain present and pass.
- `unit/test_import_boundaries.py` is unchanged.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R7, and Owner Approval Register.
