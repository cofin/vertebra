# Planner Notes — `ch16-datafusion-federation`

## Files Written

- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch16-datafusion-federation/spec.md`
- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch16-datafusion-federation/tasks/t01-datafusion-native-object-store-and-lake.md`
- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch16-datafusion-federation/tasks/t02-relational-pushdown-table-providers.md`
- `.agents/bundles/specs/vdp-stacked-prs/chapters/ch16-datafusion-federation/tasks/t03-apex-federated-execution-tests-and-docs.md`

## Task Summaries

- `ch16:t01` — Upgrades `python/vertebra/db/adapters/datafusion/{config.py,core.py,driver.py}` for DataFusion 55+ native `datafusion.object_store` (`AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `Http`, `LocalFileSystem`), partitioned Parquet/CSV/JSON `register_listing_table` / `register_csv` / `register_json` prefix scans without eager PyArrow RAM loads, and `vertebra.db.lake` Iceberg/DuckLake table registration (`TableRegistration.format` adding `"snowflake"`, `"iceberg"`, `"ducklake"`).
- `ch16:t02` — Implements pushdown relational `TableProvider` wrappers (`RelationalTableDataset(pyarrow.dataset.Dataset)` via `ctx.register_dataset`) in `python/vertebra/db/adapters/datafusion/providers.py` translating DataFusion projections and `pyarrow.compute.Expression` filters into dialect-parameterized SQL (`:1`, `$1`, `?`, `@pN`) for `oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, and `spanner`, with zero-copy `__arrow_c_stream__` early-stop streaming under `GlobalLimitExec`, exact residual PyArrow filtering, and deadlock-free async-driver bridging.
- `ch16:t03` — Implements executable `ApexFederatedQuery.execute_arrow()` and `stream_arrow_ipc()` with `:APP_ID`/`:APP_PAGE_ID`/`:APP_SESSION`/`:APP_USER`/page-item `param_values` binding and real non-empty logical/physical explain plans in `python/vertebra/extensions/ords/apex/bridge.py`, adds federation tests, and updates `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` and `docs/usage/lakehouse.md`.

## Root Spec Issues

- None. Note for downstream implementation verification: empirical probing of installed `datafusion` 55.0.0 confirmed two critical invariants baked into `ch16:t02`:
  1. `DatasetExec` treats `pyarrow.dataset.Dataset` pushdown as exact and omits an upper `FilterExec`, so any untranslatable filter conjunct must be applied via PyArrow residual filtering on `ds.Scanner.from_batches(..., columns=columns, filter=residual_filter)` to avoid returning unfiltered rows.
  2. Custom `pyarrow.dataset.Dataset` subclasses must override both `get_fragments(filter=None)` and `scanner(*args, **kwargs)`, and fragment objects must be plain Python objects (not uninitialized Cython `pyarrow.dataset.Fragment` subclasses, which segfault).
  3. Existing `tests/unit/db/adapters/datafusion/test_datafusion.py` explicitly asserts unregistered `http://` and `https://` URIs raise `NotSupportedError`, so native `Http` object stores require explicit registration via `register_object_store(...)`.

## Open Questions

None.
