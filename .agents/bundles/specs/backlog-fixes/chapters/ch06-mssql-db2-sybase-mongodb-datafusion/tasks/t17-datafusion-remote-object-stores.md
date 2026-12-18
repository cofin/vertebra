---
type: Task
id: "ch06:t17"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "DataFusion remote and object-store sources via vertebra.storage (#483)"
description: "Enable DataFusionEngine and DataFusionCore to register and query remote s3://, gs://, az://, r2://, and oci:// Parquet, CSV, and NDJSON sources via vertebra.storage."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/datafusion/config.py:18-45"
  - "src/py/vertebra/db/adapters/datafusion/core.py:104-196"
  - "src/py/vertebra/db/adapters/datafusion/driver.py:20-40"
  - "src/py/vertebra/db/adapters/datafusion/driver.py:56-96"
  - "src/py/vertebra/db/adapters/datafusion/driver.py:143-154"
  - "src/py/vertebra/storage/arrow.py:44-98"
files:
  - src/py/vertebra/db/adapters/datafusion/core.py
  - src/py/vertebra/db/adapters/datafusion/driver.py
tests:
  - src/py/tests/unit/db/adapters/datafusion/test_datafusion.py
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: datafusion-core
    resource: "repo:src/py/vertebra/db/adapters/datafusion/core.py::DataFusionCore"
    title: "DataFusion session builder and source registration helpers"
tags:
  - datafusion
  - storage
  - arrow
  - python
completed_at: 2026-12-16T15:54:57Z
blocked_reason: null
---

# Task ch06:t17 — DataFusion remote and object-store sources via vertebra.storage (#483)

## Objective & Scope Boundary

Enable `DataFusionEngine` and `DataFusionCore` to register and query remote `s3://`, `gs://`, `az://`, `r2://`, and `oci://` Parquet, CSV, and NDJSON datasets backed by `vertebra.storage` (`SyncObjectStore`)[^datafusion-core]. Covers GitHub issue `#483`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/datafusion/config.py:18-45` (`TableRegistration`, read-only reference; `FrozenBaseStruct` with `gc=False` remains unchanged)
- `src/py/vertebra/db/adapters/datafusion/core.py:104-196` (`resolve_local_path`, `register_file_source`, `register_store_parquet`)
- `src/py/vertebra/db/adapters/datafusion/driver.py:20-40`, `56-96`, `143-154` (`DataFusionEngine.__slots__`, `__init__`, `register_table`, `register_parquet_from_store`, `_ensure_context`)
- `src/py/vertebra/storage/arrow.py:44-98` (`normalize_arrow_format`, `iter_batches_sync`)

## Contracts & Edge Cases

- Keep `TableRegistration` (`src/py/vertebra/db/adapters/datafusion/config.py`) unchanged (`frozen=True, gc=False`); pass storage credentials and options through `register_object_store` or `SyncObjectStore` rather than adding a mutable `dict` field onto a `gc=False` struct.
- In `src/py/vertebra/db/adapters/datafusion/core.py`:
  - Recognize remote object-store schemes `("s3", "gs", "az", "r2", "oci")` via `is_remote_object_store_uri(uri: str) -> bool` and extract `(base_url, key)` via `split_object_store_uri(uri: str) -> tuple[str, str]`.
  - Add `register_store_source(ctx: Any, name: str, store: SyncObjectStore, key: str, *, file_format: Literal["parquet", "csv", "ndjson"] = "parquet") -> tuple[TableRegistration, Any | None]` supporting Parquet (`read_table_sync` or `store.get` / local path), CSV (`pa_csv.read_csv`), and NDJSON (`pa_json.read_json`), keeping `register_store_parquet` delegating with `file_format="parquet"`.
  - Add `resolve_remote_store(uri: str, *, stores: Mapping[str, SyncObjectStore] | None = None, storage_options: Mapping[str, Any] | None = None) -> tuple[SyncObjectStore, str, bool]` matching registered `SyncObjectStore` prefixes or constructing a `SyncObjectStore(uri_base, options=storage_options)` when unregistered, closing ephemeral stores after loading Arrow tables cleanly in `finally:`.
  - Update `register_file_source` (and `_ensure_context`) to route remote `s3://`/`gs://`/`az://`/`r2://`/`oci://` URIs through `resolve_remote_store` + `register_store_source` (or `ctx.register_object_store` when explicitly bound) and raise `ImproperConfigurationError` / `NotSupportedError` for invalid or unsupported schemes.
- In `src/py/vertebra/db/adapters/datafusion/driver.py`:
  - Add `"_stores"` to `DataFusionEngine.__slots__` (`__slots__ = ("_arrow_tables", "_config", "_ctx", "_stores", "_tables")`) and initialize `self._stores: dict[str, SyncObjectStore] = {}` in `__init__`.
  - Add `register_object_store(self, prefix_or_store: str | SyncObjectStore, store: SyncObjectStore | None = None) -> None` and `register_store_source(self, name: str, store: SyncObjectStore, key: str, *, format: Literal["parquet", "csv", "ndjson"] = "parquet") -> TableRegistration` on `DataFusionEngine`, retaining registered `self._stores` and registering tables across lazy `_ensure_context()` initialization.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/datafusion/test_datafusion.py` with `@pytest.mark.parametrize("scheme", ["s3", "gs", "az", "r2", "oci"])` and `@pytest.mark.parametrize("fmt", ["parquet", "csv", "ndjson"])` tests using `MemoryConfig` / custom registered `SyncObjectStore` doubles verifying:
  - `engine.register_object_store("s3://bucket", store)` + `engine.register_table(TableRegistration(name=..., uri="s3://bucket/path.parquet", format=...))` queries Parquet, CSV, and NDJSON datasets cleanly.
  - `engine.register_store_source(...)` works for Parquet, CSV, and NDJSON across `MemoryConfig` and `LocalConfig`, and rejects unsupported remote schemes cleanly.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/datafusion/core.py src/py/vertebra/db/adapters/datafusion/driver.py src/py/tests/unit/db/adapters/datafusion/test_datafusion.py && uv run --no-sync mypy src/py/vertebra/db/adapters/datafusion/core.py src/py/vertebra/db/adapters/datafusion/driver.py src/py/tests/unit/db/adapters/datafusion/test_datafusion.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/datafusion/test_datafusion.py -q --tb=short
```

## Acceptance Criteria

- `DataFusionEngine` registers and queries `s3://`, `gs://`, `az://`, `r2://`, and `oci://` Parquet, CSV, and NDJSON sources via `vertebra.storage`.
- `ruff`, `mypy`, and `test_datafusion.py` pass with zero errors.

## Notes & Discoveries

- `datafusion.SessionContext.register_object_store` only accepts `datafusion.object_store` native Rust store classes (`AmazonS3`, `GoogleCloud`, `MicrosoftAzure`, `LocalFileSystem`, `HTTP`) and rejects `vertebra.storage.SyncObjectStore`, so remote URIs route through `DataFusionCore.resolve_remote_store` + `DataFusionCore.register_store_source` (loading Parquet via `read_table_sync` / `pq.read_table`, CSV via `pa_csv.read_csv`, and NDJSON via `pa_json.read_json`, and closing ephemeral stores in `finally:`).
- Live cloud object-store buckets (`s3://`, `gs://`, `az://`, `r2://`, `oci://`) were not queried over the network; unit tests verify all 5 schemes and 3 formats against `MemoryConfig`, `LocalConfig`, and store doubles.
- Standalone `uv` commands in the sandbox required `UV_CACHE_DIR=/tmp/uv-cache` due to read-only `/home` cache lock; `make lint` was not run repo-wide because parallel workers (`ch06:t09`, `ch06:t12`) have active edits in other areas.
