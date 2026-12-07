---
type: Research
title: "Cleanup Scout: Remaining Python Tests"
description: "Read-only scout audit of Remaining Python Tests for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Remaining Python Tests

Audit stopped early on coordinator instruction (quota). Everything below is from evidence already gathered; unreached items are marked "not audited". No files were modified. Paths are relative to `src/py/tests/` unless they start with a repo-root name.

## 1. Scope stats

- 216 files, 116,445 LOC, 3,072 test functions (78,621 LOC inside test bodies), 14,813 `assert` statements.
- Largest directories: `unit/agent` 27.7K, `unit/framework` 22.9K, `unit/server` 16.6K, `integration` 9.2K, `unit/tools` 8.2K, `unit/storage` 8.1K.
- Key counts:
  - `read_text(`/`inspect.getsource`/`ast.parse`: 123 hits in 30 files (not 29); only 15 files scan repo sources or config.
  - Omnibus tests: 1,100 of 3,072 names contain `_and_`; 116 tests exceed 80 lines, 14 exceed 150.
  - Weak-shaped asserts: 471 `is not None`, 180 `mod.X is X` re-export identities, 53 `not hasattr`, 28 `callable`, 23 `__all__` membership.
  - Private coupling: 163 private call sites (38 files), 611 private attribute reads (85 files), 60 `monkeypatch.setattr` of private names (28 files), 118 files import a private `vertebra.*._x` module.
  - Mocks are rare: `Mock(`/`MagicMock`/`AsyncMock` 34 hits in 4 files; `monkeypatch.setattr` 465 in 76 files.
  - `time.sleep` 16 sites in 10 files; `parametrize` 974 hits in 145 files (already heavily used).
- Ruff selects only `E,F,I,UP,B,SIM` (`pyproject.toml:336`), so no enabled linter rule covers any scanner below.

**Low-signal estimate: about 10% of tests, about 5-6% of LOC (roughly 6-7K).** Two random samples of 60 tests each gave 6-7 low-signal tests per sample (export pins, constant echoes, config pins, private-helper tests, no-assert tests). The suite is mostly behavioural (wire bytes, status codes, named fields). The bigger problem is organisation, not weak assertions.

## 2. Findings

| # | Category | Pattern | Count | Representative sites | Class | Est. net LOC |
|---|---|---|---|---|---|---|
| 1 | source scanner | AST/getsource import-layering and style checks inside unit tests | 9 tests, 7 files | `unit/framework/test_typing.py:366,390,407`; `unit/agent/test_mcp_enterprise_tools.py:258`; `unit/storage/test_gcs_token_refresh.py:983`; `unit/framework/test_queue_backends_and_channels.py:290,336`; `unit/agent/test_core_and_observability.py:2151,2848` | equivalent if moved to a lint rule | -200 |
| 2 | config pinning | Tests asserting substrings of Makefile, CI YAML, `pyproject.toml`, `zensical.toml`, CSS, `build.rs` | ~20 tests | `unit/test_bench_infrastructure.py:264,328,358,419,534`; `unit/build/test_packaging_and_pgo.py:276,1109,1540`; `unit/tools/test_docs_tooling.py:46,62,92`; `unit/framework/test_typing.py:424`; `unit/tools/test_bench_fixtures.py:29` | behavior_change (loses CI-config drift alarms) | -550 |
| 3 | duplicate of lint | Tests re-running a linter that `make lint` or pre-commit already runs | 4 | `unit/build/test_packaging_and_pgo.py:947` (plus ~150-line AST helper near 1020-1105) and `:1601` vs `tools/scripts/check_extras.py`; `unit/test_review_setup.py:623,631` vs `.pre-commit-config.yaml:39` | equivalent | -200 |
| 4 | tombstone / export pin | "Removed symbol is absent" and `mod.X is X` tests | ~35 dominated tests (~300 LOC) plus ~250 embedded asserts | `unit/framework/test_app.py:279,953`; `unit/framework/test_vertebra_di.py:126,135`; `unit/framework/test_params.py:539`; `unit/utils/test_text_and_humanize.py:40`; `unit/utils/test_utils_core.py:161`; `unit/server/test_hotpath_dispatch_and_freethreaded.py:87` | equivalent (stubtest and Pyright cover public surface) | -500 |
| 5 | covered by stubtest | Native-module "exports class" tests | 4 parametrized | `unit/test_freethreaded_gil.py:132,142,153,163` | equivalent; keep `GIL_USED` test at `:117` | -40 |
| 6 | dead fixture file | `integration/storage/conftest.py`: 16 fixtures, `git grep -w` for each returned 0 users in `src/py/tests`; the directory has no test files | 1 file | referenced only by `.agents/bundles/knowledge/domains/storage/object-storage.md:119,197` and a docstring at `tools/benchmarks/fixtures.py:274` | equivalent | -198 |
| 7 | no-assert / existence | Tests with no assert, or only `callable`/`is not None` | ~15 no-assert, 21 all-weak | `unit/server/test_runner.py:667,671`; `unit/ffi/test_ffi.py:262`; `unit/cli/test_cli_theme.py:155,266`; `unit/framework/test_hmr_routing.py:133,168`; `unit/framework/test_ssr.py:110` | equivalent | -120 |
| 8 | parametrize | Structurally identical sibling tests | 10 groups, 43 tests | `unit/test_bench_infrastructure.py:40-97`; `unit/framework/test_import_map.py:19`; `unit/cli/test_cli_theme.py:84`; `unit/utils/test_text_and_humanize.py:125`; `unit/framework/test_app.py:64` | equivalent | -150 |
| 9 | private details | Tests calling or patching private helpers | 163 calls, 60 patches | `unit/agent/test_mcp_core_and_plugin.py` (26 calls such as `_handle_tools_call`); `unit/server/test_runner.py` (`_process_batch`); `unit/server/test_hotpath_dispatch_and_freethreaded.py:810`; `unit/agent/test_a2a_http_bindings.py:572`; `unit/test_conftest_shm_cleanup.py` | behavior_change if dropped; rewrite through public entry points | ~0, rewrite |
| 10 | catch-all files | Files mixing unrelated subjects | 8 files, 20.3K LOC | see section 3 | equivalent (moves) | 0 |
| 11 | misplaced | Tests in a directory that does not match the module under test | ~14 files | see section 3 | equivalent | 0 |
| 12 | hygiene | Env mutation without cleanup; wall-clock sleeps | 1 + 16 | `unit/test_utils_misc.py:12-16` (writes `os.environ` directly); `unit/server/test_wsgi_adaptive_pool.py:53,166,188,275`; `unit/framework/test_di_context.py:839` | equivalent | small |

### Source-scanner inventory (30 matching files)

Real scanners of repo files; "covered" means an enabled rule exists today:

| File:line | What it scans | Covered today? | Replacement |
|---|---|---|---|
| `unit/framework/test_typing.py:366` | no cross-extension imports | No | ruff `TID251` or extend `tools/scripts/review_setup/validator.py::_check_python_imports` (line 1803) |
| `unit/framework/test_typing.py:390`; `unit/agent/test_core_and_observability.py:2848` | no direct `msgspec.json.schema_components` (duplicated twice) | No | `TID251` banned-api |
| `unit/framework/test_typing.py:407` | no function-scoped imports | No | ruff `PLC0415` |
| `unit/framework/test_typing.py:424` | Pyright/Mypy/coverage settings in `pyproject.toml` | No | delete; it pins config to itself |
| `unit/framework/test_database_plugin.py:343` | regex for `Provide` in module source | No | delete (tombstone) |
| `unit/framework/test_queue_backends_and_channels.py:290` | valkey module does not import redis | No | `TID251` |
| `unit/framework/test_queue_backends_and_channels.py:336` | `nack` has exactly one `return` | No | delete; behaviour is asserted in the same test |
| `unit/agent/test_core_and_observability.py:2151` | no `eval()` call | No | ruff `S307` |
| `unit/agent/test_mcp_enterprise_tools.py:258` | `db/adapters` never imports `vertebra.agent` | No | `TID251` or the review_setup rule |
| `unit/storage/test_gcs_token_refresh.py:983` | embeddings does not import `vertebra.storage` | No | same |
| `unit/telemetry/test_telemetry_and_platform.py:532` | `__all__` is a tuple above defs, one module only | No | review_setup layout rule for all modules, or delete |
| `unit/build/test_packaging_and_pgo.py:947,1601` | optional-dependency literals vs extras | Yes: `check_extras.py` runs in `make lint` | delete `:1601`; fold `:947` helper into `check_extras.py` |
| `unit/build/test_packaging_and_pgo.py:276,1109,1540` | release YAML, `build.rs`, Makefile | No | delete or move to one CI-config check script |
| `unit/build/test_packaging_and_pgo.py:623` | SQLAlchemy entry-point set | No | keep; `:641` resolves them, which is behavioural |
| `unit/test_bench_infrastructure.py:264-565,594` | Makefile, `ci.yml`, `release.yaml` | No | same as above |
| `unit/tools/test_bench_fixtures.py:29` | dependency groups, Makefile | No | same |
| `unit/tools/test_docs_tooling.py:46,62,81,92` | `zensical.toml`, CSS, Jinja, docs markdown | Not verified against `make docs` | delete styling pins |
| `unit/docs/test_examples.py:99,118,133,148,199,249` | docs examples layout, comments, snippet markers | No (ruff/mypy cover syntax only) | keep the checks; move into a `tools/docs` checker run by `make docs` |
| `unit/test_review_setup.py:623,631` | whole-repo validator | Yes: pre-commit hook and `make review-check` | delete both |
| `unit/framework/test_import_map.py:134,167` | TS `package.json` version and subpaths | n/a | keep (cross-language parity) |

Not scanners (they read their own `tmp_path` output or a subprocess log), so leave alone: `integration/framework/test_passkey_browser.py`, `integration/server/test_vertebra_server.py`, `unit/tools/test_e2e_benchmarks.py`, `unit/tools/test_cli_matrix_filters.py`, `unit/tools/test_bench_runner_hooks.py`, `unit/framework/test_prerender.py`, `unit/framework/test_orchestrator.py`, `unit/framework/test_wasm_static_assets.py`, `unit/cli/test_cli_js.py`, `unit/cli/test_mcp_cli.py`, `unit/cli/test_cli_inspect.py`, `unit/cli/test_cli_commands.py`, `unit/codegen/test_codegen_typescript.py`, `unit/build/test_spa_export.py`, `unit/build/test_sidecar_runtime.py`. `unit/framework/test_app.py:567` was not opened.

## 3. File organization

Canonical rule from `test-strength.md`: `unit/<pkg>/test_<module>.py`.

Split by subject (run boundaries taken from test-name prefixes):
- `unit/agent/test_core_and_observability.py` (3,805 LOC, 142 tests) into `agent/core/test_jsonrpc.py`, `test_sse_broker.py` (lines ~349-1429 and 2884-3400), `test_identity.py` (IAP/JWKS 2313-2689), `test_schema.py`, and `agent/test_telemetry.py` (merge with existing `test_agent_telemetry.py`).
- `unit/agent/test_runtime_and_workflows.py` (2,990) into `providers/test_google.py` (122-592), `test_runtime.py`, `test_confirmation_gate.py` (2448-2710), `test_controller.py`.
- `unit/agent/test_mcp_core_and_plugin.py` (2,977) and `test_mcp_protocol_sessions_and_sse.py` (2,807) into `agent/mcp/test_service.py`, `test_sessions.py` (cache slot/session 1647-2415), `test_registry.py`, `test_stdio.py`, `test_routes.py`. Move the other `test_mcp_*` and `test_a2a_*` files under `agent/mcp/` and `agent/a2a/` to mirror the source packages.
- `unit/telemetry/test_telemetry_and_platform.py` (2,892; the only file in its directory) into `test_logger.py`, `test_otel.py`, `test_genai.py`, `test_plugin.py` (2528-2819), with z-pages and worker-loop tests going to `unit/server/test_platform.py`.
- `unit/framework/test_framework_subdomains.py` (2,064) into `test_security_plugin.py` (759-1765, about 30 tests), `test_htmx.py`, `test_channels.py`, `test_stores.py`.
- `unit/server/test_runner.py` (2,500) into `test_dispatch.py` and `test_worker.py`.
- `unit/build/test_packaging_and_pgo.py` (1,923) into `build/packaging/test_standalone.py`, `test_onefile.py`, `test_pgo.py`, plus `tools/test_build_server_binary.py` and `tools/test_check_extras.py`.
- `unit/storage/test_gcs_token_refresh.py` (1,959) also holds DuckDB driver and Google embedder tests; move those to `unit/db` and `unit/embeddings`.

Move to the matching directory:
- `unit/framework/{test_import_map,test_orchestrator,test_js_config,test_wasm_static_assets}.py` to `unit/build/` (they import `vertebra.build.*`).
- `unit/codegen/` to `unit/build/codegen/`; `unit/framework/test_hmr_routing.py` goes with it.
- `unit/framework/test_cache_store.py` to `unit/cache/`.
- `unit/framework/test_typing.py` to `unit/test_typing.py`.
- `unit/server/test_litestar_{direct_fastpath,routing_acceleration,rust_offload}.py` to `unit/extensions/litestar/`.
- `unit/cli/test_realtime_offload.py` imports framework live/security modules, not offload; rename and move.
- Top-level `unit/test_utils_{misc,init,json}.py` into `unit/utils/` (`test_utils_json.py:354-530` holds gRPC and wasm tests that belong in `unit/wasm/` and `unit/server/`).
- `unit/test_bench_infrastructure.py`, `test_benchmarks_cli.py`, `test_review_setup.py` to `unit/tools/`.
- `unit/ffi/test_ffi.py` mixes supervisor, worker, and router tests; redistribute.
- Rename helper modules consistently: `unit/framework/queue_test_doubles.py` to `_queue_doubles.py`, matching `unit/agent/_cache_doubles.py`.

## 4. Keep list

- `importorskip` (109) and `skipif` (16): optional third-party and platform gates.
- `unit/test_freethreaded_gil.py:117,172-397`: real multi-thread and GIL-state checks.
- `unit/framework/test_import_map.py:134,167`: Python/TypeScript version and subpath parity.
- `unit/docs/test_examples.py:81,327-551`: executes documented examples.
- `integration/agent/{mcp,a2a}_conformance_app.py`: `test_*` functions there are conformance tool handlers, not pytest tests.
- `pytest.raises(ValueError|TypeError)` on wire/user input (351 hits), for example `unit/agent/test_a2a_protocol.py:1193` and `unit/agent/test_core_and_observability.py:3662`. Which of these assert internal defensive branches was not audited.
- Subprocess import-isolation tests such as `unit/framework/test_typing.py:343`: they verify real import behaviour.
- `@pytest.mark.anyio` usage (FP-TEST-01) and the root `conftest.py` SHM sweep.

## 5. Proposed tasks

1. **Replace source scanners with lint rules.** Files: `pyproject.toml` (enable `PLC0415`, `TID251`, `S307`) or `tools/scripts/review_setup/validator.py`; remove the scanner blocks in finding 1. About 250 LOC. Check: `uv run --no-sync ruff check src/py/vertebra && uv run --no-sync pytest src/py/tests/unit/framework/test_typing.py src/py/tests/unit/test_review_setup.py -q --tb=short`.
2. **Delete config-pin and duplicate-lint tests** (findings 2, 3). Files: `unit/test_bench_infrastructure.py`, `unit/build/test_packaging_and_pgo.py`, `unit/tools/test_docs_tooling.py`, `unit/tools/test_bench_fixtures.py`, `unit/test_review_setup.py`. About 750 LOC. Check: `uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py src/py/tests/unit/tools/test_docs_tooling.py -q --tb=short`.
3. **Delete tombstone, export-pin, existence, and stubtest-covered tests** (findings 4, 5, 7). About 660 LOC across roughly 30 files. Check: `uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_vertebra_di.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/utils -q --tb=short`.
4. **Delete `integration/storage/`** and fix the two references. About 200 LOC. Check: `git grep -n "integration/storage"` returns nothing.
5. **Parametrize duplicate groups and fix hygiene** (findings 8, 12). About 200 LOC. Check: `uv run --no-sync pytest src/py/tests/unit/framework/test_import_map.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/test_utils_misc.py -q --tb=short`.
6. **Split the agent catch-all files** into `agent/core`, `agent/mcp`, `agent/a2a`, `agent/providers`. About 14K LOC moved, no logic change. Check: `uv run --no-sync pytest src/py/tests/unit/agent -q --tb=short -x` (runtime under 60s not verified).
7. **Split the telemetry, framework-subdomains, runner, and packaging files.** About 9.4K LOC moved. Check: pytest on the four new directories.
8. **Relocate misplaced files** (section 3 move list) and update external references. Check: `uv run --no-sync pytest src/py/tests/unit/build src/py/tests/unit/utils -q --tb=short && make review-check`.
9. **Reduce private coupling** (finding 9), starting with `unit/agent/test_mcp_core_and_plugin.py`, `unit/server/test_runner.py`, `unit/test_conftest_shm_cleanup.py`. Sequence this after the production cleanup tasks that rename those helpers.

## 6. Risks

- **External path references break on move.** `Makefile` (8 refs, e.g. lines 371 and 387 name `unit/framework/test_queue_backends_and_channels.py`), `.github/workflows/ci.yml` (7), `.pre-commit-config.yaml:42`, `tools/scripts/review_setup/validator.py` (allowlists `unit/framework/test_typing.py`), and about 50 references in `.agents/bundles/knowledge/**` (15 in `testing/polyglot-test-matrix.md`).
- **Owner sign-off needed** for task 2 (drops the only automated alarm on CI/release workflow drift) and for enabling `PLC0415` repo-wide (may surface many existing violations; count not audited).
- **Private coupling blocks other scopes.** Any production task that moves module-level helpers onto classes will break the 163 private call sites and 60 private patches; coordinate ordering.
- **Omnibus tests** (1,100 `_and_` names) were not proposed for splitting: that would add LOC, and the owner should decide whether failure localisation is worth it.
- **Not audited:** `unit/embeddings`, `unit/codegen`, `unit/tools/test_data_apps_*`, and most of `integration/db` beyond grep counts and sampling; the 48 `pytest.skip(` sites for missing rationale; per-test review of the 351 `raises(ValueError|TypeError)` sites; whether tests named `*legacy_error_handler*` (`unit/server/test_exception_policy.py:641,669`, `unit/server/test_worker_exceptions.py:540`) protect a production compat path that another scope plans to remove.
