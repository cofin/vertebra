# Planner Notes: ch10-tests-data

## Files Written

- `chapters/ch10-tests-data/spec.md`
- 30 task worksheets: `t01`–`t03`, `t08`–`t19`, `t25`–`t37`, `t49`, `t50`

## Task Summaries

- `t01` to `t03`: delete tombstone and runtime structure-pin tests across db (`t01`), SQLSpec (`t02`), and data-plane/host-framework extensions (`t03`).
- `t08`, `t09`: replace private executor-identity and lease-plan pins with observable call and release counts.
- `t10`: delete defensive-branch tests only where ch04 or ch05 removed the guard.
- `t11`, `t12`: event waits in place of ordering sleeps; unique fast-path SHM name.
- `t13` to `t15`: shared doubles in `db/_doubles.py` (with `settle`), engine `_doubles.py`, and `extensions/sqlspec/_doubles.py`; no test imports another test module.
- `t16`: one `db/_pipeline_contract.py` replaces twelve pipeline exit copies.
- `t17` to `t19`: merge about 121 sync/async twin pairs across relational/cloud db (`t17`), Postgres and Redis/Valkey (`t18`), and SQLSpec/extension suites (`t19`).
- `t25`, `t26`: engine-parametrized SQLSpec adapter contract file for registration, migrations, errors, ADK stores, and reconcile hooks.
- `t27`: subject names in place of `r209`, `1130b3`, `0722`, and `R1.14` labels.
- `t28`, `t29`: collect every source scanner into `db/test_import_boundaries.py` and `extensions/test_import_boundaries.py`, kept gates and PA-26 candidates in separate sections. `t29` keeps `test_sqlspec_package_uses_public_driver_and_result_seams` and the `sqlspec.adapters` import ban from `test_core_adapter_data_dictionaries_slots_bases_and_import_hygiene` in the kept section, placing only the `__slots__`/`__future__` pin half into the PA-26 candidate section. The thread-offload, Cargo-dependency, and crate-`dbapi` gates stay permanently; the queues function-scoped-import scanner stays until `PLC0415` replaces it in ch12.
- `t30` (pending, PA-26 approved): delete the style and tombstone scanner section in both files while keeping every import-boundary gate; add one internal `CHANGELOG.md` line.
- `t31` to `t34`: db and broker moves (`t31` Postgres doubles/files/splits; `t32` Oracle+MySQL+MSSQL; `t33` Spanner+BigQuery+SQLite+DuckDB+Redis/Valkey with `spanner/__init__.py` and `bigquery/__init__.py`; `t34` OLAP/dialers/channels/dataplane/core/DB-API/broker) with Makefile engine targets switched to directories.
- `t35` to `t37`: extension moves (`t35` SQLSpec adapters+core with `sqlspec/adapters/__init__.py`; `t36` SQLAlchemy+alchemy+storage+GCP/drop-in dissolution; `t37` host frameworks + misplaced files with all seven host-framework `__init__.py` files, `litestar/test_autowire.py`, `litestar/test_frontend.py`, and `django/test_storage.py`).
- `t49`: verify `native-drivers-expansion` (`plan_revision: 4`) has zero remaining flat-path references.
- `t50`: test matrix layout section and stale-reference sweep.

## Root Spec Issues

- R7 mirrors `src/py/vertebra/<pkg>/<module>.py` via `db/adapters/<engine>/`. The one exception is `db/adapters/redis_valkey/`, because one parametrized suite covers both source packages.
- ch10 writes into ch11-owned directories: `unit/framework/test_channels.py`, `unit/build/codegen/test_codegen_suite.py`, `unit/framework/test_vite_and_docs_portal.py`, `unit/server/test_lanes.py`, and `unit/extensions/litestar/__init__.py`. ch11 depends on ch10 and appends to these files.
- `t32` edits `src/py/tests/unit/test_bench_infrastructure.py` (ch11 scope) if its `make -n oracle-test` path pin still exists.
- ch12 edits the Makefile after ch10 and preserves the directory-based engine targets.

## Open Questions

- `test_conformance_gate.py::test_native_integration_suites_declare_driver_engine_markers_and_no_for_loops_in_tests` stays protected by the keep list.
- Chapters 3 to 6 may delete or rename tests listed here before ch10 runs; workers follow the current files and record differences in commit messages.
- Local debug builds must run `make dev` before the first task so native extension signatures match the current source tree.
