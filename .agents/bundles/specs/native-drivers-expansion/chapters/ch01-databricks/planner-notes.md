# ch01-databricks Planner Notes

## Files Written

- `spec.md`
- `tasks/t02-crate-manifests.md` through `tasks/t35-review-areas-and-docs.md` (34 worksheets)

## Task Summaries

- `t02`..`t03`: crate manifests (`[lints] workspace = true`, `futures-util`, `arrow-ffi` feature, version read from bumpversion), workspace member and crate root.
- `t04`..`t09`: errors, Rust-cached `TokenSource`, codec types, REST models, zero-reparse streaming Arrow IPC SHM writer, Arrow rows reusing `vertebra_db::arrow_ffi`.
- `t10`..`t11`: REST submit/poll/cancel with `result_compression` fallback; pooled `PresignedDownloader` with 4-way concurrent prefetch streaming into SHM.
- `t12`..`t16`: Thrift protocol, request encoders, response decoders with `directResults`, session flow with pooled `PresignedDownloader`, 4-way concurrent Cloud Fetch loop.
- `t17`: unified facade, hoisted `vertebra_db::LeaseSlot`, Thrift parameter forwarding, `ring` audit.
- `t18`..`t22`: hoisted `run_sync_with_completion_queue`, `SyncDatabricksCursor`, `AsyncDatabricksCursor`, `SyncDatabricksClient`, `AsyncDatabricksClient` (all `frozen, immutable_type, module = "vertebra._databricks"`, no `Py` struct prefix), type stub, compiled extension tests under `unit/db/adapters/databricks/`.
- `t23`..`t29`: CLI auth, token provider, typed `DatabricksConfig`, typed `DatabricksCore`, `_DatabricksDriverBase` + `SyncDatabricksDriver`, `AsyncDatabricksDriver` + `mode`-parametrized `test_driver.py`, exports and registry.
- `t30`..`t35`: root pyproject, consolidated `verify_wheels.py` and variable-driven Makefile, post-cleanup CI and release workflows, sibling excludes with `test_extension_wheels.py`, shared tests, review areas and docs (including `native-stubs/data.md`).

## Open Questions

- Thrift field ids follow `databricks-sql-python`; the opt-in live cluster test in `t34` is the only check against a real server.
