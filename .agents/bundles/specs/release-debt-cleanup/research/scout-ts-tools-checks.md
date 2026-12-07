---
type: Research
title: "Cleanup Scout: TypeScript Client, Tools, and Checks"
description: "Read-only scout audit of TypeScript Client, Tools, and Checks for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: TypeScript Client, Tools, and Checks

Audit stopped early on coordinator instruction (quota). Everything below is from evidence already gathered; sections not reached are marked "not audited". Nothing was edited.

## 1. Scope stats

- **TS client** (`src/ts/vertebra-client`): 44 files, 10,467 lines. In `src`: `typeof` 100, `try {` 36, bindingless `catch {` 16, `as unknown as` 2, `any` 0, `biome-ignore` 0, non-null `!` 0.
- **tools/** : 57 Python files, 23,016 lines. `isinstance(` 118, `Any` 253, `contextlib.suppress(` 34, 3-arg `getattr` 34, `callable(` 30, `except Exception|BaseException` 19, `hasattr(` 16, `cast(` 4, `noqa`/`type: ignore`/inline `#` 0.
- **Config**: Makefile 802 lines, ci.yml 832, release.yaml 572, `.pre-commit-config.yaml` 42.
- **Lint config today**: ruff `select = ["E","F","I","UP","B","SIM"]`, `ignore = ["E501"]`, no per-file-ignores (`pyproject.toml:336-338`). Pyright is `standard` on `src/py/vertebra` only. Mypy is `strict` without `warn_unreachable`. No `[workspace.lints]`, `clippy.toml` or `rustfmt.toml` under `src/rs`. Biome is defaults plus `noExplicitAny`. `tsconfig.json` includes `src/**` only.
- **Probe: pyright with the "unnecessary" rules on** (`src/py/vertebra` + `tools`, 706 files, 30s): 320 errors.
  - `reportUnnecessaryIsInstance` 250 (top: `db/adapters/postgres/types.py` 32, `framework/security.py` 9, `storage/_store.py` 7)
  - `reportUnnecessaryComparison` 29, `reportUnnecessaryCast` 15, `reportUnnecessaryContains` 4
  - `reportUnusedClass` 11, `reportUnusedFunction` 10
  - Only 3 of the 320 are in `tools/`.
- **Probe: ruff extended rules** (`src/py/vertebra` / `src/py/tests` / `tools`):
  - `BLE001` 241 / 30 / 9
  - `S110` 21 / – / 2
  - `C901` 442 / 157 / 39
  - `PLR0912` 251 / 50 / 17
  - `PLR0915` 136 / 274 / 14
  - `PLC0415` 39 / 299 / 12
  - `TRY004` 33 / – / 7
  - `TC006` 22 / 114 / –
  - `PIE790` 452 / – / – (mostly stubs)
  - `SLF001` 871 / 1260 / 6
  - `ANN401` 4770 / 2928 / 127
- **Probe: TS**: `tsc --noUnusedLocals --noUnusedParameters --noImplicitOverride --noFallthroughCasesInSwitch --noImplicitReturns` gives 0 errors in `src`. Type-checking `tests/` as well gives 8 errors, all in `tests/agent.test.ts` (lines 121, 707-714). Biome opt-in rules: `noExcessiveCognitiveComplexity` 20, `noEmptyBlockStatements` 28, `noConsole` 16.

## 2. Findings

| # | category | pattern | count | representative path:line | class | est. net LOC |
|---|---|---|---|---|---|---|
| 1 | checks / redundancy | Same recipe copied instead of composed: 13-extension module list, stubtest, ruff path list | module list 7x, `mypy.stubtest` 12x in Makefile + 1 in CI, ruff path list 6x, `maturin develop` 28 lines | `Makefile:167-179`, `188-200`, `242`, `247-248`, `453-492` (`lint`, `lint-py`, `lint-all` are three copies) | equivalent | -120 |
| 2 | checks / redundancy | `make check` = `lint test coverage`: stubtest runs twice (lint + py-test), the full pytest suite runs twice (py-test + coverage), and `py-test: dev` rebuilds all 13 extensions | 3 | `Makefile:240-244`, `436-441`, `503` | behavior_change (a bare `make py-test` would no longer build) | -10 |
| 3 | checks / redundancy | Lint inside a test target: `postgres-bench-check` runs ruff check, ruff format and mypy on files `lint-all` already covers | 3 lines | `Makefile:729-731` | equivalent | -3 |
| 4 | checks / drift | Docs gate exists in 3 copies; both CI copies omit `render_diagrams --check`, which the Makefile runs | 3 | `Makefile:517-522`, `ci.yml:354-360`, `docs.yml` build step | behavior_change (CI gains the diagram check) | -12 |
| 5 | checks / drift | CI re-implements Makefile recipes inline: `lint-python`, `lint-ts`, macOS Rust env setup | 3 | `ci.yml:265-271`, `191-196`, `635-643` vs `Makefile:215-238` | equivalent | -20 |
| 6 | checks duplicating linters | `review_setup._check_python_imports` (160 lines of AST) bans `vertebra._typing`, `importlib.import_module` and `to_thread`; ruff `TID251` banned-api plus per-file-ignores does this. Its `Vertebra*`/`Native*` class-name check is also enforced by `test_drop_in_names_and_generics.py`, per the product guidelines | 1 method, 5 sub-checks | `tools/scripts/review_setup/validator.py` | equivalent for imports; naming check must keep one owner | -120 |
| 7 | checks duplicating linters | `scan_public_docstrings --check-overloads` is ruff `D418` | 1 scanner | `tools/docs/scan_public_docstrings.py:102`, `292-315` | equivalent | -40 |
| 8 | meta-checks | Tests that read the Makefile and workflow text and assert on substrings; these pin the duplication in rows 1-5 | 6 Makefile reads, 4 `ci.yml` loads | `src/py/tests/unit/test_bench_infrastructure.py:266`, `308-330`, `596`; `src/py/tests/unit/build/test_packaging_and_pgo.py:1543-1575`; `src/py/tests/unit/tools/test_bench_fixtures.py:81` | behavior_change (drops text pins) | -150 |
| 9 | indirection / near-duplicates | Four wheel-verification entry points for the same contract: generic CLI, table-driven companion script, and hand-written oracle and postgres twins. Makefile has 13 `*-wheel-check` targets; CI uses one `build_ci_wheels.py verify` | 4 scripts, 1,075 lines | `tools/scripts/verify_wheels.py` (consolidated from oracle, postgres, storage, and `_wheel_verify.py` CLI); `Makefile:269-415` | equivalent | -350 |
| 10 | indirection | `review_setup.py` hand-rolls YAML parsing and argv parsing; has pass-through wrappers; calls another class's private `_matches_any` 4 times | 1 file, 2,127 lines | `:211-317` (pyyaml is already a dependency, `pyproject.toml:15`), `:2030-2114`, `:1997-2003`, `:710`, `726`, `760`, `985` | equivalent | -200 |
| 11 | over-checking | `import_optional` followed by `getattr(mod, name, None)` + `callable()` or `hasattr()` for symbols the pinned dependency always exports | ~10 | `tools/benchmarks/fixtures.py:437-438`, `445-446`, `460-461`; `tools/benchmarks/adapters/sql.py:1259`, `1275`, `1291`, `1437` | behavior_change (AttributeError replaces a silent skip) | -25 |
| 12 | over-checking | Blind `except Exception: pass/continue/return {}` and `suppress(Exception)` around our own drivers | 9 `BLE001`, 2 `S110`, 34 suppress | `tools/benchmarks/baseline.py:44`, `88`, `112`; `tools/scripts/review_setup/validator.py`; `tools/benchmarks/apps/_db_drivers.py:486-494`; `tools/benchmarks/adapters/cache.py:645-647` | behavior_change (errors surface) | -40 |
| 13 | over-checking | Catch-all row coercion `record_to_world_row(record: Any, ...)` with None/Mapping/Sequence/getattr ladder; pyright flags `isinstance(bytes)` always true and a `str is None` compare | 3 | `tools/benchmarks/apps/_db_drivers.py:184-201`, `tools/benchmarks/apps/data_frameworks.py:351`, `tools/docs/generate_cli_docs.py:205` | equivalent for the last two; first needs each driver to return a typed row | -30 |
| 14 | near-duplicates / naming | Six world-driver classes each carry `_loop_init_lock` and sync/async twins. `NativeSQLiteWorldDriver` and `NativePostgresWorldDriver` break the no-`Native*` rule; `StdlibPostgresWorldDriver` actually uses psycopg; the protocol uses `*_sync`/`*_async` method suffixes | 6 classes, ~1,660 lines | `tools/benchmarks/apps/_db_drivers.py:92-123`, `358`, `507`, `632`, `792`, `817` | equivalent | -250 |
| 15 | dead / stale | "Legacy" bridge `from_postgres_report` is used only by tests. Function-local imports in `provider_stream.py` | 1 function, 12 `PLC0415` | `tools/benchmarks/adapters/base.py:336-341` (git grep: 2 test files, `adapters/__init__.py`, one knowledge chapter); `tools/benchmarks/provider_stream.py:151-157`, `179-180` | behavior_change (removes a tested public helper) | -60 |
| 16 | TS organization | `agent/index.ts` holds four unrelated clients; 8 functions over cognitive complexity 15 (max 36) | 1,205 lines | `src/agent/index.ts:274` (McpClient), `:907` (A2aClient), `:1080`, `:1159`; complexity at `:104`, `:298`, `:485` | equivalent | 0 (move) |
| 17 | TS readability | `HttpClient.callWithResponse` is ~150 lines, cognitive complexity 65 | 1 | `src/client/client.ts:60-200` | equivalent | 0 |
| 18 | TS checks gap | Tests are never type-checked; 8 latent errors | 8 | `tsconfig.json` (`include: ["src/**/*"]`), `tests/agent.test.ts:121`, `707-714` | equivalent | +5 |
| 19 | TS tests | Catch-all multi-adapter test files; tests split between `tests/` and `tests/unit/` with no rule | 2 files, 1,061 lines | `tests/unit/react_vue_svelte.test.ts:281-489`, `tests/unit/angular_htmx_vite.test.ts:181-337` | equivalent | 0 |
| 20 | Makefile hygiene | Inconsistent `uv run` vs `uv run --no-sync` and `PYTHONPATH` prefixes across engine test targets; `coverage` swallows report errors | 9 lines without `--no-sync`; `PYTHONPATH="src/py:."` 25x | `Makefile:297-298`, `312-313`, `327-328`, `438-439` | equivalent, except coverage errors would surface | -15 |

Dead-code candidates in `src/py/vertebra` that pyright's `reportUnusedClass`/`reportUnusedFunction` surfaced (outside my scope; not confirmed with git grep; private base classes and mixins may be false positives, so each needs a repo-wide grep before deletion):
- `db/arrow.py:697`, `729`
- `db/adapters/valkey/core.py:47`, `65`, `96`; `db/adapters/redis/core.py:44`
- `db/adapters/postgres/change_stream.py:61`
- `framework/_router.py:880`
- `extensions/sqlspec/_driver.py:118`; `extensions/sqlspec/adapters/spanner/adk.py:581`
- `extensions/flask/sessions.py:33`, `146`; `extensions/flask/json_provider.py:25`; `extensions/fastapi/responses.py:94` (all named `_Fallback*`)

### Rule codes worth enabling

**Pyright** (`[tool.pyright]`) is the native detector for the owner's "over-checks" complaint:
- `reportUnnecessaryIsInstance`, `reportUnnecessaryComparison`, `reportUnnecessaryCast`, `reportUnnecessaryContains` = "error"
- `reportUnusedClass`, `reportUnusedFunction` = "error"
- Add `tools` to `include`.

**Mypy**: `warn_unreachable = true`, plus `enable_error_code = ["redundant-expr", "truthy-bool", "redundant-self"]`.

**Ruff**, in the order I'd add them:
- `BLE001`, `S110`, `S112`, `TRY004`, `TRY203`, `TRY300`, `TRY301` (TRY203, useless try/except, is recommended untested; it showed zero hits or was not reported)
- `RET501`, `RET504`, `RET505`, `PIE790`, `PIE810`, `FURB110`, `PERF401`, `RUF022`
- `TC006`, `PLC0415`, `TID251` (replaces row 6), `D418` (replaces row 7), `PLW0603`
- Complexity: `C901` with `max-complexity` ratcheted (start around 25), `PLR0912`, `PLR0915`, `PLR0911`
- Keep off: `ANN401` (7,800 hits), `TRY003`, `PLR0913`, `PLR2004`, `EM`, `D1xx`
- Tests only: `SLF001` off, `PT011`/`PT012`/`PT018` optional

**Clippy** (not audited beyond confirming nothing is configured): a `[workspace.lints.clippy]` block is the natural home; the Rust scout should name the lints (candidates: `unwrap_used`, `expect_used`, `redundant_clone`, `needless_pass_by_value`, `allow_attributes_without_reason`).

**Biome / tsc**:
- `suspicious/noEmptyBlockStatements`, `complexity/noExcessiveCognitiveComplexity` (max ~25), `suspicious/noConsole` with an hmr/vite override
- `noUnusedLocals`, `noUnusedParameters`, `noImplicitOverride`, `noFallthroughCasesInSwitch`, `noImplicitReturns` — all free today
- A `tsconfig.test.json` that includes `tests/`

## 3. File organization

- `src/ts/vertebra-client/src/agent/index.ts` → `agent/mcp.ts` (lines 1-797), `agent/a2a.ts` (798-1074), `agent/stream.ts` (`AgentStreamClient`), `agent/workflow.ts` (`WorkflowLiveSubscriber`); `index.ts` becomes re-exports. Split `tests/agent.test.ts` (1,226 lines) the same way.
- `tests/unit/react_vue_svelte.test.ts`, `tests/unit/angular_htmx_vite.test.ts` → one file per adapter; pick one test directory.
- `tools/scripts/review_setup/` (split from 2,127-line monolith) → package `tools/scripts/review_setup/` with `manifest.py`, `markdown.py`, `router.py`, `ledger.py`, `validator.py` (one `_check_*` per rule, dispatch table replacing the 10 `if` blocks at `:610-645`), `cli.py` (argparse).
- `tools/scripts/{_wheel_verify,verify_oracle_wheel,verify_postgres_wheel,verify_storage_wheel}.py` → one `verify_wheels.py` with oracle and postgres as `CompanionWheelSpec` entries; Makefile gets one `%-wheel-check` pattern rule.
- `tools/benchmarks/adapters/sql.py` (1,897 lines; one `capture_<engine>_report` of 100-190 lines per engine) → `adapters/sql/<engine>.py` plus `adapters/sql/cli.py`.
- `tools/benchmarks/apps/_db_drivers.py` (988 lines) → `seed.py`, `sqlite.py`, `postgres.py`, with a shared per-loop lock helper.
- Makefile: `EXTENSIONS :=` variable with `$(foreach)`, `PY_LINT_PATHS`, `STUBTEST_MODULES`; `lint-all: lint-ts lint-py stubtest lint-rs`.
- Not audited for layout: `tools/benchmarks/targets.py` (1,091), `adapters/storage.py` (970), `adapters/cache.py` (752), `tools/docs/render_diagrams.py` (788), `tools/pgo/rust_pgo.py` (717), `scripts/build_server_binary.py` (624).

## 4. Keep list

- `typeof`/`Array.isArray` ladders in `src/agent/index.ts` (e.g. `:112`, `:163`, `:251`, `:542-603`) and `websocket.ts:393`: wire and protocol decoding.
- Bindingless `catch {}` around `JSON.parse`, `socket.close`, `localStorage` (`websocket.ts:390`, `494`; `sse.ts:147`; `store/index.ts:82`): browser boundary.
- Hand-rolled backoff (`client/retry.ts`, `internal/reconnect.ts`): suppressed by FP-TS-01; already shared by websocket, sse and hmr.
- `MCP_SESSION_VERSIONS` (`agent/index.ts:7`): interop with external servers, not internal compatibility.
- `getattr(sys, "_is_gil_enabled", None)` (`tools/benchmarks/adapters/base.py:97`): Python 3.12 lacks it.
- `isinstance(..., dict)` on load-driver JSON output (`tools/benchmarks/drivers.py:166-482`) and on `pyproject.toml` data in `check_extras.py`: external input.
- `except BaseException: rollback; raise` in seeding (`_db_drivers.py:324`, `338`) and `logger.exception` in hook teardown (`runner.py:287`).
- `check_extras.py`, `check_package_metadata.py`, and the leak and TypedDict/Struct scanners: no linter equivalent. `twine check --strict` (`release.yaml:489`) overlaps only on readme validity.
- The fail-loud stubtest presence probe: without it stubtest errors are less clear.

## 5. Proposed tasks

1. **Turn on native over-check detection in tools/** — `pyproject.toml`, `tools/**`. ~150 LOC. Covers rows 11-13, 15. Tests: `src/py/tests/unit/tools/`. Check: `uv run --no-sync ruff check tools && uv run --no-sync mypy tools/scripts tools/docs tools/pgo && uv run --no-sync pytest src/py/tests/unit/tools -q --tb=short -x`. Repo-wide pyright and ruff enablement belongs to the Python-scope tasks; this task sets the config and a baseline.
2. **Deduplicate Makefile lint and build recipes** — `Makefile`. ~250 LOC. Rows 1-3, 20. Tests: `src/py/tests/unit/test_bench_infrastructure.py`, `src/py/tests/unit/build/test_packaging_and_pgo.py`. Check: `make -n lint-all check py-test >/dev/null && uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py -q --tb=short`.
3. **Make CI call Makefile targets** — `.github/workflows/ci.yml`, `docs.yml`. ~60 LOC. Rows 4-5. Same tests as task 2.
4. **Replace Makefile/CI text-pin tests with `make -n` behaviour checks, or delete them** — the three test files in row 8. ~200 LOC. Do before or with task 2.
5. **Collapse wheel verifiers** — `tools/scripts/*wheel*.py`, `build_ci_wheels.py`, Makefile wheel-check targets. ~700 LOC. Tests: `src/py/tests/unit/db/test_optional_driver_wheels.py`, `src/py/tests/unit/build/test_packaging_and_pgo.py`. Check: `uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/build/test_packaging_and_pgo.py -q --tb=short`.
6. **Split and slim `review_setup.py`; move import bans to `TID251` and overload docstrings to `D418`** — `tools/scripts/review_setup/`, `tools/docs/scan_public_docstrings.py`, `pyproject.toml`, `.pre-commit-config.yaml`. ~600 LOC. Tests: `src/py/tests/unit/test_review_setup.py`, `src/py/tests/unit/tools/test_public_docstrings.py`. Check: `uv run --no-sync pytest src/py/tests/unit/test_review_setup.py src/py/tests/unit/tools/test_public_docstrings.py -q --tb=short && make review-check`.
7. **Benchmark world drivers: split, rename, share loop-lock** — `tools/benchmarks/apps/_db*.py`. ~500 LOC. Tests: `src/py/tests/unit/tools/test_data_apps_*.py`. Check: `uv run --no-sync pytest src/py/tests/unit/tools/test_data_apps_native.py src/py/tests/unit/tools/test_data_apps_frameworks.py -q --tb=short`.
8. **TS: split `agent/`, extract `callWithResponse` helpers, type-check tests, enable strict flags and Biome rules** — `src/ts/vertebra-client/**`. ~1,400 LOC moved. Tests: `tests/agent.test.ts`, `tests/unit/client.test.ts`. Check: `cd src/ts/vertebra-client && bunx biome check . && bunx tsc --noEmit && bunx vitest run tests/agent.test.ts tests/unit/client.test.ts`.
9. **Split `adapters/sql.py` per engine** — `tools/benchmarks/adapters/`. ~1,900 LOC moved. Test: `src/py/tests/unit/tools/test_adapter_benchmarks_sql.py`. Check: `uv run --no-sync pytest src/py/tests/unit/tools/test_adapter_benchmarks_sql.py -q --tb=short`.

## 6. Risks

- **Meta-tests block the Makefile cleanup**: tests assert on Makefile and CI substrings (row 8) and parse the `lint`/`lint-all` recipes; any dedup fails them until task 4 lands. `AGENTS.md` and `.agents/bundles/knowledge/workflow.md` also describe target contents and need a sync.
- **Owner sign-off needed**:
  - dropping `py-test: dev` (changes the developer habit);
  - whether `make check` should keep running pytest twice;
  - enabling `BLE001` and the pyright "unnecessary" rules repo-wide (about 240 and 300 fixes in `src/py/vertebra`, some on hot paths such as `postgres/types.py`);
  - whether `review_setup validate` should run in CI — today only pre-commit and `make review-check` invoke it, and agent definitions under `.agents/agents/` reference its `route` and `ledger` subcommands.
- **Public API**: `src/index.ts` re-exports from `./agent/index`, and `package.json` subpath exports and `tsup.config.ts` entries must keep resolving after the split. `computeBackoffDelay` is a public export.
- **Release path**: `release.yaml` and `build_ci_wheels.py` import the `verify_*_wheel` modules; consolidation must keep the `build_ci_wheels.py verify` CLI stable.
- **Not audited**: `release.yaml`, `release-binaries.yml`, `benchmark.yml`, `security.yml` and `cache-cleanup.yml` in detail; `tools/pgo`; `tools/docs` beyond `scan_public_docstrings`; `tools/benchmarks/{targets,micro,cli,store,reports}.py` bodies; TS `live/`, `hmr/`, `webmcp.ts`, `apex/` and the framework adapters beyond grep; Rust clippy lint selection; pre-commit versus `make lint` flag parity beyond noting pre-commit runs `ruff --fix` without `--unsafe-fixes` at the same ruff version (0.17.6).
- **Stray file**: the pyright probe config and a `dup.py` from another agent sit in the shared scratchpad; neither is in the repo.
