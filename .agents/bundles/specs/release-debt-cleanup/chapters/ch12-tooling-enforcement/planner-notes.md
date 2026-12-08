# Planner Notes: ch12-tooling-enforcement

## Files Written

- `chapters/ch12-tooling-enforcement/spec.md`
- `chapters/ch12-tooling-enforcement/tasks/t01-ts-strict-flags-and-test-typecheck.md`
- `chapters/ch12-tooling-enforcement/tasks/t02-ts-cognitive-complexity-refactor.md`
- `chapters/ch12-tooling-enforcement/tasks/t03-ts-empty-blocks-and-console-rules.md`
- `chapters/ch12-tooling-enforcement/tasks/t05-ts-split-agent-module.md`
- `chapters/ch12-tooling-enforcement/tasks/t06-ts-split-adapter-tests.md`
- `chapters/ch12-tooling-enforcement/tasks/t07-tools-benchmark-overchecks.md`
- `chapters/ch12-tooling-enforcement/tasks/t08-tools-benchmark-swallowed-errors.md`
- `chapters/ch12-tooling-enforcement/tasks/t09-tools-world-driver-cleanup.md`
- `chapters/ch12-tooling-enforcement/tasks/t10-tools-world-driver-split.md`
- `chapters/ch12-tooling-enforcement/tasks/t11-tools-sql-adapter-split.md`
- `chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md`
- `chapters/ch12-tooling-enforcement/tasks/t13-tools-review-setup-slim.md`
- `chapters/ch12-tooling-enforcement/tasks/t14-tools-review-setup-package.md`
- `chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md`
- `chapters/ch12-tooling-enforcement/tasks/t17-makefile-test-composition.md`
- `chapters/ch12-tooling-enforcement/tasks/t18-ci-call-makefile-targets.md`
- `chapters/ch12-tooling-enforcement/tasks/t20-lint-banned-api-tid251.md`
- `chapters/ch12-tooling-enforcement/tasks/t21-lint-d418-overload-docstrings.md`
- `chapters/ch12-tooling-enforcement/tasks/t22-lint-s307-eval.md`
- `chapters/ch12-tooling-enforcement/tasks/t23-lint-import-hygiene.md`
- `chapters/ch12-tooling-enforcement/tasks/t24-lint-simplification-autofix.md`
- `chapters/ch12-tooling-enforcement/tasks/t25-lint-try-and-perf-rules.md`
- `chapters/ch12-tooling-enforcement/tasks/t26-mypy-warn-unreachable.md`
- `chapters/ch12-tooling-enforcement/tasks/t27-clippy-workspace-lints.md`
- `chapters/ch12-tooling-enforcement/tasks/t28-lint-swallowed-errors-ble001.md`
- `chapters/ch12-tooling-enforcement/tasks/t29-pyright-unnecessary-rules.md`
- `chapters/ch12-tooling-enforcement/tasks/t30-lint-complexity-ratchet.md`
- `chapters/ch12-tooling-enforcement/tasks/t31-lint-try004-type-errors.md`
- `chapters/ch12-tooling-enforcement/tasks/t32-docs-agents-guidelines-workflow.md`

## Task Summaries

- `t01` — Five strict tsc flags, `tsconfig.test.json`, `typecheck` script, eight test type errors fixed.
- `t02` — Biome cognitive complexity max 25; refactor `HttpClient.callWithResponse` and agent functions above it.
- `t03` — Biome `noEmptyBlockStatements` and `noConsole` (`options: { allow: ["warn", "error"] }`) with an hmr/vite override so `src/htmx/index.ts:90` (`console.error`) and `src/store/index.ts:66` (`console.warn`) stay intact; keep-list catches get a comment.
- `t05` — Pure move: `agent/index.ts` into `mcp.ts`, `a2a.ts`, `stream.ts`, `workflow.ts`, `json.ts`; tests split to `tests/agent/`.
- `t06` — Pure move: one test file per adapter; `tests/unit/` flattened into `tests/`.
- `t07` — Remove `getattr`/`callable` probes after `import_optional`, two always-true checks, `tools/benchmarks/targets.py:97` `getattr(scope, "proto", "http")`, and "legacy" wording.
- `t08` — Remove blind `except Exception` and `suppress(Exception)` around our own code in tools (not `review_setup`).
- `t09` — Rename `Native*`/`Stdlib*` world drivers, share the per-loop lock helper, type row coercion.
- `t10` — Pure move: `_db_drivers.py` into `apps/db/{core,seed,sqlite,postgres}.py`.
- `t11` — Pure move: `adapters/sql.py` into an `adapters/sql/` package per engine.
- `t12` — One table-driven `verify_wheels.py` replaces three verifier scripts and the `_wheel_verify` CLI; one Makefile pattern recipe; knowledge and spec sources that cite the deleted scripts move in the same commit.
- `t13` — `review_setup.py`: `yaml.safe_load`, `argparse`, dispatch table, module-level matcher, no swallowed errors.
- `t14` — Pure move: `review_setup.py` into a package with `__main__.py` (ordered after `t12`); every bundle source, footnote, and link to the old file moves in the same commit.
- `t16` — Makefile variables, one stubtest recipe, `lint-all` composed of four targets, `--no-sync` everywhere, `coverage` errors surface, `rs-bench` includes `postgres_native`, `bench-baseline` drops duplicate `bench-micro`, `bench-check` defaults to `pre-cleanup` and runs `rs-bench`; the MySQL `test-server` dev flag (PA-25) survives the extension loop.
- `t17` — PA-27 approved (`pending`): `py-test` stops building; `check` runs stubtest and pytest once; `CHANGELOG.md` entry added.
- `t18` — Linux CI lint and docs jobs call Makefile targets (verifying `ubuntu-slim` `make` and `--only-group doc` `render_diagrams --check`); macOS Rust job stays on direct `cargo test` for GNU Make 3.81 safety; pre-commit uses `--no-sync`.
- `t20` — `TID251` for three banned names, with ignores for four owner files, `src/py/tests/**`, and `tools/**`; delete the `_check_python_imports` import sub-checks and the `schema_components` scanner in `unit/test_import_boundaries.py`.
- `t21` — `D418`; delete `--check-overloads` scanner, tests, and flag from Makefile and both docs workflows.
- `t22` — `S307`, with ignores for `framework/di/_core.py` (string-annotation fallback) and `src/py/tests/**` (Django migration round trip); delete `test_agent_schema_module_has_no_eval_calls`.
- `t23` — `PLC0415` and `TC006`; convert lazy optional imports in `cli/plugin_registry.py` (9 sites) and `cache/_{sync,async}.py` (9 sites) to `import_optional`; `PLC0415` ignores for tests and the three lazy-`__getattr__` modules; delete both function-scoped import scanners in `unit/test_import_boundaries.py`.
- `t24` — `RET501`, `RET504`, `RET505`, `PIE790`, `PIE810`, `FURB110`, `RUF022` with autofix.
- `t25` — `TRY203`, `TRY300`, `TRY301`, `PERF401`.
- `t26` — Mypy `warn_unreachable` plus `redundant-expr`, `truthy-bool`, `redundant-self`.
- `t27` — Clippy `[workspace.lints]`, members opted in, 135 `too_many_arguments` allows removed, reasons on the rest.
- `t28` — PA-28 approved (`pending`): `BLE001`, `S110`, `S112` repo-wide; serialized after `t17` and `t26`.
- `t29` — PA-28 approved (`pending`): Pyright `reportUnnecessary*` and `reportUnused{Class,Function}`, `tools` added to include, and `Makefile` pyright calls drop positional `src/py/vertebra`; serialized after `t18` and `t28`.
- `t30` — PA-28 approved (`pending`): `C901` and `PLR091x` ratchet starting at 25; tests exempt; serialized after `t29`.
- `t31` — PA-37 declined (`deferred`, `deferred_by: "user"`): `TRY004` stays off.
- `t32` — Runs last after `t05`, `t06`, `t17`, `t18`, `t26`, `t27`, `t28`, `t29`, and `t30`; updates `AGENTS.md`, product guidelines, workflow chapter, review-core checklist, stale paths, and `CHANGELOG.md`.

## Root Spec Issues

- **`TRY004`.** PA-37 was declined by user; `t31` is `deferred` with `deferred_by: "user"` and `TRY004` stays off.
- **Scanner hand-off.** Chapter 11 collects scanners in `src/py/tests/unit/test_import_boundaries.py`. This chapter deletes only the `schema_components` scanner (`t20`), the `eval` scanner (`t22`), and the two function-scoped import scanners (`t23`). The cross-package import gates there, and the db and extension gates for thread offload, Cargo dependencies, and the Oracle crate, are permanent.
- **`S307` owner ignore.** `t22` adds a `per-file-ignores` entry for `src/py/vertebra/framework/di/_core.py` under the orchestrator's ruling. It is a production owner of `eval`, not a banned-API owner in the `TID251` sense; if the root acceptance line is read narrowly, it should name this file.
- **`TID251` in `docs/examples`.** `t20` exempts tests and tools, which the replaced checks never covered. `docs/examples` stays under the rule with zero hits; the replaced checks did not scan it either.
- **Conflict with `native-drivers-expansion`.** That spec adds `verify_db2_wheel.py` and sibling verifier scripts. `t12` folds any that have landed into `verify_wheels.py` and rewrites that spec's sources that cite deleted scripts.
- **Scout claim corrected.** `tools/benchmarks/adapters/base.py::from_postgres_report` is not dead; `capture_postgres_adapter_report` calls it. It is on the keep list; only its "legacy" docstring wording changes.
- **Section 3 table.** Root section 3 lists four `ch12` rows. This chapter also owns `CHANGELOG.md` entries for PA-27, PA-28, and PA-37, which the "Each chapter" row covers.

## Open Questions

- Should `review_setup validate` run in CI? Today only pre-commit and `make review-check` run it. Left as a non-goal pending an owner decision.
- PA-27 and PA-28 are approved (`t17`, `t28`, `t29`, `t30` are pending); PA-37 is declined (`t31` is deferred).
- `t20` assumes ruff `TID251` resolves relative `from ._typing import` inside `src/py/vertebra/`. The proof step settles it; if not, that sub-check stays in `review_setup`.
- `t30` starts complexity thresholds at 25. If more than 30 functions exceed them after chapters 1-11, the task raises the threshold to the observed maximum and records it for later ratchet steps.
