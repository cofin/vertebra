# Planner Notes: ch10-tests-data

## Files Written

- `chapters/ch10-tests-data/spec.md`
- `chapters/ch10-tests-data/tasks/t01-core-db-pins.md` through `tasks/t50-docs-test-layout.md` (50 worksheets)

## Task Summaries

- `t01` to `t03`: delete tombstone and runtime structure-pin tests in core, engine, and Postgres db files.
- `t04` to `t07`: the same for relational SQLSpec, other SQLSpec, data-plane extension, and host-framework files.
- `t08`, `t09`: replace private executor-identity and lease-plan pins with observable call and release counts.
- `t10`: delete defensive-branch tests only where ch04 or ch05 removed the guard.
- `t11`, `t12`: event waits in place of ordering sleeps; unique fast-path SHM name.
- `t13` to `t15`: shared doubles in `db/_doubles.py` (with `settle`), engine `_doubles.py`, and `extensions/sqlspec/_doubles.py`; no test imports another test module.
- `t16`: one `db/_pipeline_contract.py` replaces twelve pipeline exit copies.
- `t17` to `t24`: merge about 121 sync/async twin pairs by file group.
- `t25`, `t26`: engine-parametrized SQLSpec adapter contract file for registration, migrations, errors, ADK stores, and reconcile hooks.
- `t27`: subject names in place of `r209`, `1130b3`, `0722`, and `R1.14` labels.
- `t28`, `t29`: collect every source scanner into `db/test_import_boundaries.py` and `extensions/test_import_boundaries.py`, kept gates and PA-26 candidates in separate sections. The thread-offload, Cargo-dependency, and crate-`dbapi` gates are kept permanently; the DuckDB test splits into a kept import gate and deleted structure pins. The queues function-scoped-import scanner is kept until `PLC0415` replaces it in ch12.
- `t30` (blocked, PA-26): delete the style and tombstone scanner section in both files; CHANGELOG line.
- `t31` to `t42`: db moves (`t31` rewrites every importer of the moved Postgres doubles) into `db/adapters/<engine>/`, `db/{driver,dialer,dbapi}/`, and mirrored root files; Makefile engine targets switch to directories.
- `t43` to `t48`: extension moves into `extensions/<package>/`; three misplaced files move to `build/codegen/`, `framework/`, and `server/`.
- `t49`: `native-drivers-expansion` unit test paths use `db/adapters/<engine>/`.
- `t50`: test matrix layout section and a stale-reference sweep.

## Root Spec Issues

- R7 says tests mirror `src/py/vertebra/<pkg>/<module>.py`. The scout proposed `db/<engine>/`; this chapter uses `db/adapters/<engine>/` to match R7. The one exception is `db/adapters/redis_valkey/`, because one parametrized suite covers two source packages.
- ch10 writes into ch11-owned directories: `unit/framework/test_channels.py` (channel bus tests from a db file), `unit/build/codegen/test_codegen_suite.py`, `unit/framework/test_vite_and_docs_portal.py`, `unit/server/test_lanes.py`, and `unit/extensions/litestar/__init__.py`. ch11 depends on ch10 and appends to these files; the root Cross-Chapter Ordering table records the rule.
- `t34` edits `src/py/tests/unit/test_bench_infrastructure.py` (ch11 scope) if its `make -n oracle-test` path pin still exists. ch10 runs before ch11, so the file is still at its current path.
- PA-26 covers "style and tombstone source scanners". This chapter reads AST-based `__slots__` checks as style scanners under PA-26, and runtime `__slots__` checks as R7 structure pins that need no approval. The register row could state that split.
- Plain `assert not hasattr(...)` tombstone tests are treated as R7 test deletions, not PA-26 public changes. If the owner wants those under PA-26 too, `t01` to `t07` need the same blocked state.
- ch12 edits the Makefile after ch10. The engine targets now name directories, which ch12 should keep when it rewrites recipes.

## Open Questions

- Whether `test_conformance_gate.py::test_native_integration_suites_declare_driver_engine_markers_and_no_for_loops_in_tests` stays. It reads source and checks a style rule, but the scout keep list protects the whole file. The plan keeps it.
- Chapters 3 to 6 are not written yet, so test names they delete or rename are unknown. Worksheets tell workers to follow the current file and record differences in the commit message.
- The local debug build is stale (`tls_profile` keyword errors in 46 MySQL tests). `make dev` is listed before the first task.
