# Planner Notes: ch11-tests-core

## Files Written

- `chapters/ch11-tests-core/spec.md`
- `chapters/ch11-tests-core/tasks/t01-consolidate-source-scanners.md`
- `chapters/ch11-tests-core/tasks/t02-delete-framework-tombstones.md`
- `chapters/ch11-tests-core/tasks/t03-delete-runtime-existence-tests.md`
- `chapters/ch11-tests-core/tasks/t04-delete-dead-storage-fixtures.md`
- `chapters/ch11-tests-core/tasks/t05-audit-export-pins-and-weak-asserts.md`
- `chapters/ch11-tests-core/tasks/t06-parametrize-twins-and-env-hygiene.md`
- `chapters/ch11-tests-core/tasks/t08-decouple-agent-tests-from-privates.md`
- `chapters/ch11-tests-core/tasks/t09-decouple-server-tests-from-privates.md`
- `chapters/ch11-tests-core/tasks/t10-split-agent-core-tests.md`
- `chapters/ch11-tests-core/tasks/t11-split-agent-runtime-and-providers.md`
- `chapters/ch11-tests-core/tasks/t12-split-mcp-catch-all-tests.md`
- `chapters/ch11-tests-core/tasks/t13-move-mcp-and-a2a-test-files.md`
- `chapters/ch11-tests-core/tasks/t14-split-telemetry-tests.md`
- `chapters/ch11-tests-core/tasks/t15-split-framework-subdomain-tests.md`
- `chapters/ch11-tests-core/tasks/t16-split-runner-and-ffi-tests.md`
- `chapters/ch11-tests-core/tasks/t17-split-packaging-tests.md`
- `chapters/ch11-tests-core/tasks/t18-split-gcs-token-tests.md`
- `chapters/ch11-tests-core/tasks/t19-relocate-framework-misplaced-tests.md`
- `chapters/ch11-tests-core/tasks/t20-relocate-top-level-unit-tests.md`
- `chapters/ch11-tests-core/tasks/t21-relocate-litestar-server-tests.md`
- `chapters/ch11-tests-core/tasks/t22-delete-config-pins-and-style-scanners.md`
- `chapters/ch11-tests-core/tasks/t23-sync-test-docs-and-changelog.md`

## Task Summaries

- t01 — Move nine scanners into `unit/test_import_boundaries.py`: five permanent import-boundary gates, and the `schema_components`, two function-scoped-import, and `eval` scanners that chapter 12 deletes when `TID251`, `PLC0415`, and `S307` land.
- t02 — Delete framework and utils tombstone, export-pin, and no-assert tests.
- t03 — Delete runtime existence-only tests, four stubtest-covered native export tests, and the pytest rerun of `check_extras.py`.
- t04 — Delete `src/py/tests/integration/storage/` (16 unused fixtures) and its two references.
- t05 — Cut 19 enumerated whole low-signal tests and 12 embedded pin/weak-assert blocks across 24 concrete files (including `embeddings/test_google_embedders.py:88-95,415-418,721-722`), with no blind sweep and no edits under `integration/`.
- t06 — Parametrize sibling tests in six files and replace direct `os.environ` writes with `monkeypatch`.
- t08 — Drive `MCPCore` tests through `handle_payload` and the A2A REST test through real requests.
- t09 — Drive server runner and hot-path tests through public dispatch and z-page entry points.
- t10 — Split `test_core_and_observability.py` into `unit/agent/core/` and `unit/agent/test_telemetry.py`.
- t11 — Split `test_runtime_and_workflows.py` and move provider tests into `unit/agent/providers/`.
- t12 — Split the two MCP catch-all files into `unit/agent/mcp/`.
- t13 — Move the remaining 19 MCP and A2A files into `unit/agent/{mcp,a2a,bridges}/`.
- t14 — Split `test_telemetry_and_platform.py` into telemetry module files and `unit/server/test_platform.py`.
- t15 — Split `test_framework_subdomains.py` into framework module files and `unit/framework/security/`.
- t16 — Split `test_runner.py` into `test_dispatch.py` and `test_worker.py`, and move worker and handler-id tests out of `test_ffi.py`.
- t17 — Split `test_packaging_and_pgo.py` into `unit/build/packaging/` and `unit/tools/` files.
- t18 — Move DuckDB tests out of `test_gcs_token_refresh.py` into `unit/db/adapters/duckdb/test_gcs_auth.py` and Google embedder tests into `unit/embeddings/`.
- t19 — Relocate build, codegen, cache, typing, and plugin-registry tests; rename queue doubles; update the `review_setup.py` allowlist.
- t20 — Relocate top-level `test_utils_*` (keeping 38-line `test_utils_misc.py` intact as `utils/test_misc.py`), bench, and review-setup tests; update the pre-commit filter.
- t21 — Move the three Litestar fast-path test files into `unit/extensions/litestar/`.
- t22 — PA-26 approved: delete brittle Makefile, `pyproject.toml`, `zensical.toml`, CSS, and style source-scanner pins while keeping the four high-signal release, CI-cache, status-check, and relocatable-server contract tests.
- t23 — Rewrite the polyglot test matrix chapter for the new layout (runs after `t22`).

## Root Spec Issues

- **Chapter 12 hand-off.** Chapter 12's rule-enabling tasks delete only the rule-replaced scanners in `src/py/tests/unit/test_import_boundaries.py`, each in the commit that enables its rule: `test_scanned_modules_do_not_call_msgspec_schema_components` (`TID251`), `test_scanned_modules_have_no_function_scoped_imports` and `test_queues_config_has_no_function_scoped_imports` (`PLC0415`), and `test_agent_schema_module_has_no_eval_calls` (`S307`). The subprocess test and the four cross-package import gates are permanent. The table is in chapter spec section 2.2.
- **Chapter 12 hand-off.** `test_optional_dependency_literals_name_declared_extras` checks malformed optional-dependency literals that `tools/scripts/check_extras.py` does not cover. `t17` moves it to `unit/tools/test_check_extras.py`. Folding it into `check_extras.py` is `tools/` work for chapter 12, if wanted.
- **Overlap with ch10.** ch11 depends on ch10. `t01` (one scanner from `unit/extensions/test_import_boundaries.py`), `t18` (`unit/db/adapters/duckdb/test_gcs_auth.py`), `t19` (one import line in `unit/extensions/litestar/test_queues.py`), and `t21` (Litestar tests into `unit/extensions/litestar/`) write into chapter 10's tree at the paths chapter 10 leaves. `t15` appends to `framework/test_channels.py`, and `t19` adds files beside `build/codegen/test_codegen_suite.py`; chapter 10 creates both.
- **Active spec references.** `t17` moves `unit/build/test_packaging_and_pgo.py`, which the active `native-drivers-expansion` spec cites (for example `ch03-db2` source `packaging-test`). The root non-goal excludes that spec except for chapter 10 path updates. `t17` updates those references so `review_setup` does not fail on a broken source; the root non-goal should allow this.
- **Scout correction.** The scout says `test_review_setup.py::test_real_repo_review_setup_passes` and `::test_real_repo_bundles_and_privacy_pass` duplicate the pre-commit hook and `make review-check`. CI runs neither, so these tests are the only CI gate on review setup. The chapter keeps them.
- **Scout correction.** `unit/cli/test_realtime_offload.py` tests `vertebra.cli.plugin_registry`, so it is renamed in place to `unit/cli/test_plugin_registry.py` rather than moved out of `unit/cli/`.
- **Scout correction.** The scout cites eight `Makefile` references; only `redis-test` and `valkey-test` name an in-scope test file (`unit/framework/test_queue_backends_and_channels.py`), and no task moves it.
- **PA-26 scope.** Docs-config pins (`zensical.toml`, `extra.css`, Jinja templates, `docs/reference/agent/workflows.md`) are grouped with the Makefile and CI pins under PA-26 in `t22`. If the owner reads PA-26 as Makefile and CI only, the docs-config pins need their own row.

## Open Questions

- The Fast Chapter Gate runtime is unmeasured. `pytest --collect-only` over all of `src/py/tests` plus the targeted run should finish under 60 seconds; if not, narrow the collect step to `src/py/tests/unit/agent src/py/tests/unit/framework src/py/tests/unit/server`.
- Target filenames for `t10` to `t13` and `t15` depend on module names that chapters 2 and 7 create (`agent/mcp/core/`, `agent/confirmation.py`, `a2a/push.py`, `framework/security/`). The worksheets give a naming rule; workers confirm names at execution.
