---
type: Task
id: "ch11-tests-core:t01"
chapter_id: ch11-tests-core
title: "Consolidate import-boundary and source scanners into one file"
description: "Move every AST and getsource scanner out of behavior tests into unit/test_import_boundaries.py, with permanent import-boundary gates and the three scanners chapter 12 replaces with lint rules in separate sections."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/framework/test_typing.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_mcp_enterprise_tools.py
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/extensions/test_import_boundaries.py
files:
  - src/py/tests/unit/test_import_boundaries.py
  - src/py/tests/unit/framework/test_typing.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_mcp_enterprise_tools.py
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/extensions/test_import_boundaries.py
tests:
  - src/py/tests/unit/test_import_boundaries.py
  - src/py/tests/unit/extensions/test_import_boundaries.py
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 68875c20
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 68875c20
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R7, and Owner Approval Register"
tags:
  - tests
  - scanners
  - lint-handoff
---

# Consolidate import-boundary and source scanners into one file

## Objective & Scope Boundary

Collect the source scanners in this chapter's scope into `src/py/tests/unit/test_import_boundaries.py`, in two sections. The first holds permanent import-boundary gates, which no lint rule replaces. The second holds the three scanner kinds chapter 12 replaces: `schema_components` calls (`TID251`), function-scoped imports (`PLC0415`), and `eval` (`S307`). Behavior tests keep only their behavior assertions. Every gate stays live, and chapter 12 edits one file [^scout-tests-other] [^root-spec].

Class: `equivalent`. No scanner is deleted here except one duplicate. Import-boundary gates are permanent. Style scanners and config text pins with no replacement rule stay in their files, and `t22` deletes them under PA-26.

## Bounded Read Manifest

- `src/py/tests/unit/framework/test_typing.py` (`_CHAPTER_EXTENSION_HOSTS`, `_CHAPTER_OWNED_SUBTREES`, `_iter_chapter_python_files`, and the four tests below)
- `src/py/tests/unit/agent/test_core_and_observability.py::test_toolspec_and_msgspec_schema_components_without_eval`
- `src/py/tests/unit/agent/test_core_and_observability.py::test_schema_builder_nested_structs_preserves_defs_via_serializer`
- `src/py/tests/unit/agent/test_mcp_enterprise_tools.py::test_tool_registry_provider_controller_and_route_discovery`
- `src/py/tests/unit/storage/test_gcs_token_refresh.py::test_google_embedder_uses_vertebra_gcp_token_cache_without_storage_import`
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py::test_valkey_queue_backend_isolation`

## Contracts & Edge Cases

| Source | Block | New test in `test_import_boundaries.py` | Chapter 12 replacement |
| --- | --- | --- | --- |
| `test_typing.py::test_framework_extension_imports_isolated_from_siblings_and_alchemy` | whole test (subprocess) | same name | none; it stays permanently |
| `test_typing.py::test_chapter_extension_modules_have_no_cross_extension_imports` | whole test | `test_framework_extensions_do_not_import_each_other` | none; permanent import-boundary gate |
| `test_typing.py::test_chapter_modules_use_centralized_schema_components` | whole test | `test_scanned_modules_do_not_call_msgspec_schema_components` | `TID251` banned API |
| `test_typing.py::test_chapter_modules_have_no_disallowed_function_scoped_imports` | whole test | `test_scanned_modules_have_no_function_scoped_imports` | `PLC0415` |
| `extensions/test_import_boundaries.py::test_queues_config_has_no_function_scoped_imports` (collected there by `ch10-tests-data:t29`) | whole test | same name | `PLC0415` |
| `test_mcp_enterprise_tools.py::test_tool_registry_provider_controller_and_route_discovery` | leading `adapters_root` AST loop | `test_db_adapters_do_not_import_agent` | none; permanent import-boundary gate |
| `test_gcs_token_refresh.py::test_google_embedder_uses_vertebra_gcp_token_cache_without_storage_import` | `source_text`, `tree`, `imported_modules` asserts | `test_google_embedder_does_not_import_storage` | none; permanent import-boundary gate |
| `test_queue_backends_and_channels.py::test_valkey_queue_backend_isolation` | three `inspect.getsource(valkey_queue_mod)` asserts | `test_valkey_queue_backend_does_not_import_redis` | none; permanent import-boundary gate |
| `test_core_and_observability.py::test_toolspec_and_msgspec_schema_components_without_eval` | `eval_calls` AST block | `test_agent_schema_module_has_no_eval_calls` | `S307` |
| `test_core_and_observability.py::test_schema_builder_nested_structs_preserves_defs_via_serializer` | `direct_calls` AST block | deleted | covered by `test_scanned_modules_do_not_call_msgspec_schema_components`, because `src/py/vertebra/agent` is a scanned subtree |

- Rename `_CHAPTER_OWNED_SUBTREES` to `_SCANNED_SUBTREES` and `_iter_chapter_python_files` to `_iter_scanned_python_files`. Keep the tuple contents. Drop any entry whose path no longer exists after chapters 1, 2, and 7.
- Use one `_REPO_ROOT = Path(__file__).resolve().parents[4]` and derive every scanned path from it.
- If chapter 2 merged the Redis and Valkey queue modules so `valkey_queue_mod` no longer exists, drop that scanner and say so in the commit body.
- Remove imports (`ast`, `inspect`, `re`) that become unused in the source files.
- The behavior tests keep their names. Rename only when the remaining body no longer matches the name, and drop `_without_eval` or `_without_storage_import` from those names.

## Test Matrix

| Test | Expectation |
| --- | --- |
| Nine tests in `test_import_boundaries.py` (five parametrized cases for the subprocess test) | pass on the current tree |
| Each behavior test that lost a scanner block | passes with unchanged behavior assertions |
| Planting `import vertebra.agent` in a scratch copy of a `db/adapters` module | `test_db_adapters_do_not_import_agent` fails; revert the plant |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/framework/test_typing.py src/py/tests/unit/agent/test_mcp_enterprise_tools.py src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/extensions/test_import_boundaries.py && uv run --no-sync ruff format --check src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/framework/test_typing.py src/py/tests/unit/agent/test_mcp_enterprise_tools.py src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/extensions/test_import_boundaries.py
uv run --no-sync mypy src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/framework/test_typing.py src/py/tests/unit/agent/test_mcp_enterprise_tools.py src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/extensions/test_import_boundaries.py
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/framework/test_typing.py src/py/tests/unit/agent/test_mcp_enterprise_tools.py src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/extensions/test_import_boundaries.py -q --tb=short
```

## Acceptance Criteria

- `git grep -n -e "ast.parse" -e "inspect.getsource" -- src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_mcp_enterprise_tools.py src/py/tests/unit/storage/test_gcs_token_refresh.py` returns no scanner over `src/py/vertebra`.
- `test_typing.py` holds no AST scanner; `test_pyproject_typing_and_coverage_policy` stays for `t22`.
- `test_import_boundaries.py` follows module layout: docstring, imports, constants, tests, private helpers.
- The chapter spec hand-off table lists every scanner in the new file.
- `extensions/test_import_boundaries.py` no longer holds `test_queues_config_has_no_function_scoped_imports`.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R7, and Owner Approval Register.
