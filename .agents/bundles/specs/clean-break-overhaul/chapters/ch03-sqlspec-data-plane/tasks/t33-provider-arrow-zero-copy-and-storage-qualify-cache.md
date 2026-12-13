---
type: Task
id: "ch03:t33"
chapter_id: ch03-sqlspec-data-plane
title: "Eliminate triple copy in src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor and cache URI/root in ObjectStoreBackend._qualify"
description: "Pass ArrowCursor.buffer_view() and memoryview(sink.getvalue()) directly to PEP 3118 NativeArrowCursor.write_ipc_to_shm with columnar table construction for positional rows, and cache parsed store URI, protocol, prefix, and resolved local root in ObjectStoreBackend.__init__."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t15"
read_set:
  - "src/py/vertebra/extensions/sqlspec/provider/arrow.py:72-190"
  - "src/py/vertebra/extensions/sqlspec/storage.py:75-170"
  - "src/py/vertebra/extensions/sqlspec/storage.py:215-260"
  - "src/py/vertebra/extensions/sqlspec/storage.py:675-765"
  - "src/py/tests/unit/extensions/sqlspec/test_arrow.py:1-140"
  - "src/py/tests/unit/extensions/sqlspec/test_storage.py:1-140"
files:
  - src/py/vertebra/extensions/sqlspec/provider/arrow.py
  - src/py/vertebra/extensions/sqlspec/storage.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
estimated_loc: 150
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 4ccc33b9
sources:
  - id: provider-arrow
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor"
    title: "Provider Arrow SHM writer"
  - id: sqlspec-storage
    resource: "repo:src/py/vertebra/extensions/sqlspec/storage.py::ObjectStoreBackend"
    title: "SQLSpec ObjectStoreProtocol backend and path qualification"
tags:
  - sqlspec
  - arrow
  - storage
  - zero-copy
  - caching
---

# Task ch03:t33: Eliminate triple copy in `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor` and cache URI/root in `ObjectStoreBackend._qualify`

## Objective & Scope Boundary

Eliminate the triple copy inside `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor` (PyArrow round-trip on existing `ArrowCursor`, dict materialization for positional rows, and `.to_pybytes()` before SHM write)[^provider-arrow], and eliminate repeated `urlparse(self.store_uri)` and `Path(raw_root).resolve()` syscalls in `ObjectStoreBackend._qualify`, `_strip_matching_uri_prefix`, and `resolve_uri`[^sqlspec-storage].

In scope:
- Refactoring `_write_vtbarrow_cursor` and `_coerce_pyarrow_table` in `src/py/vertebra/extensions/sqlspec/provider/arrow.py`:
  - Fast path when `isinstance(data, ArrowCursor)` with IPC bytes: pass `data.buffer_view()` straight into `NativeArrowCursor.write_ipc_to_shm(shm_name, view, row_count)` with zero PyArrow round-trip and zero `.to_pybytes()` copy.
  - Positional row fast path (`list[list[Any] | tuple[Any, ...]]` with `columns`): build `pa.Table.from_arrays` column-wise without allocating intermediate `dict` per row.
  - Stream write path: pass `memoryview(sink.getvalue())` straight into `NativeArrowCursor.write_ipc_to_shm(shm_name, mv, row_count)` without calling `.to_pybytes()`.
- Caching `_parsed_store_uri`, `_store_scheme`, `_store_netloc`, `_store_prefix`, and `_local_root: Path | None` once in `ObjectStoreBackend.__init__` in `src/py/vertebra/extensions/sqlspec/storage.py` and reusing them in `_qualify`, `_strip_matching_uri_prefix`, and `resolve_uri`.
- Unit tests in `test_arrow.py` and `test_storage.py`.

Out of scope:
- `BrokerRPCResponse` schema and `_should_spill_select` (owned by `ch03:t34`).
- `NativeArrowCursor.write_ipc_to_shm` Rust PEP 3118 implementation (completed in `ch03:t15`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/provider/arrow.py:72-190`: `_coerce_dict_rows`, `_coerce_pyarrow_table`, and `_write_vtbarrow_cursor`.
- `src/py/vertebra/extensions/sqlspec/storage.py:75-170`: `ObjectStoreBackend.__init__` and URI parsing helpers.
- `src/py/vertebra/extensions/sqlspec/storage.py:215-260`: `resolve_uri` and prefix stripping.
- `src/py/vertebra/extensions/sqlspec/storage.py:675-765`: `_qualify` and `_strip_matching_uri_prefix`.
- `src/py/tests/unit/extensions/sqlspec/test_arrow.py:1-140`: SQLSpec Arrow provider tests.
- `src/py/tests/unit/extensions/sqlspec/test_storage.py:1-140`: `ObjectStoreBackend` path qualification tests.

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/provider/arrow.py`

1. In `_write_vtbarrow_cursor(data: Any, *, columns: Sequence[str] | None = None) -> ArrowCursor`:
   - **Existing `ArrowCursor` fast path**: if `isinstance(data, ArrowCursor) and (data._shm_cursor is not None or data._buffer is not None)`:
     - Obtain `view = data.buffer_view()`.
     - Write once via `native_cur = NativeArrowCursor.write_ipc_to_shm(shm_name, view, int(data.row_count))` and return `ArrowCursor(native_cur, columns=tuple(data.columns or columns or ()), used_shm=True, row_count=int(data.row_count))`.
   - **PyArrow path**:
     - When `data` is a non-empty sequence of positional sequences (`list`/`tuple`) and `columns` is provided, build column arrays via `cols = list(columns); col_arrays = [pa.array(col_vals) for col_vals in zip(*data, strict=False)]; table = pa.Table.from_arrays(col_arrays, names=cols)` (zero dict allocation per row).
     - Write IPC stream to `sink = pa.BufferOutputStream()`, get `buf = sink.getvalue()`, and pass `memoryview(buf)` directly into `NativeArrowCursor.write_ipc_to_shm(shm_name, memoryview(buf), row_count)` — never call `.to_pybytes()`.
   - Preserve the non-PyArrow fallback path when `pyarrow` is not installed.

### `src/py/vertebra/extensions/sqlspec/storage.py`

1. Extend `ObjectStoreBackend.__slots__` (`src/py/vertebra/extensions/sqlspec/storage.py:84`) with `"_local_root"`, `"_parsed_store_uri"`, `"_store_netloc"`, `"_store_prefix"`, and `"_store_scheme"`.
2. In `ObjectStoreBackend.__init__`:
   - Parse `self.store_uri` once via `urlparse(self.store_uri)` and cache:
     - `self._parsed_store_uri: ParseResult`
     - `self._store_scheme: str` (normalized lowercase scheme, e.g. `"file"`, `"s3"`, `"gs"`, `""`)
     - `self._store_netloc: str`
     - `self._store_prefix: str` (normalized stripped path prefix)
     - `self._local_root: Path | None` (computed once via `Path(raw_root).resolve()` when local/file scheme; `None` for remote object stores)
3. Update `_qualify(self, path: str | Path) -> str`, `_strip_matching_uri_prefix(self, raw_path: str) -> str`, and `resolve_uri(self, path: str | Path) -> str`:
   - Use cached `_parsed_store_uri`, `_store_scheme`, `_store_netloc`, `_store_prefix`, and `_local_root` directly with zero `urlparse(self.store_uri)` or `Path(raw_root).resolve()` calls on the hot path.
   - Retain all path-traversal containment checks (`..` escape rejection) using `self._local_root` so security semantics remain identical.

## Edge Cases & Error Semantics

- **Path traversal containment (`../etc/passwd`)**: Caching `self._local_root` must preserve exact rejection of paths escaping the local root directory.
- **Full URI passed to `_qualify("s3://bucket/prefix/a.parquet")`**: Matching scheme, netloc, and prefix strip using cached values; mismatched scheme or bucket raises the same error as before.
- **Empty positional rows with `columns=["id", "name"]`**: Builds an empty `pa.Table.from_pydict({col: [] for col in cols})` with exact column schema.
- **Row with fewer/more cells than `columns` or mixed types**: If `pa.Table.from_arrays` raises `pa.ArrowInvalid` on heterogeneous column types, fall back gracefully to `pa.Table.from_pylist` so no existing caller breaks.

## Public-Seam Test Blueprint

- `src/py/tests/unit/extensions/sqlspec/test_arrow.py`:
  - `test_write_vtbarrow_cursor_existing_arrow_cursor_skips_pyarrow_and_to_pybytes`: wrap an existing `ArrowCursor`, spy on `pyarrow` / verify `.to_pybytes()` is never called, and assert identical rows and columns in the resulting SHM cursor.
  - `test_write_vtbarrow_cursor_positional_rows_zero_to_pybytes`: pass `[[1, "a"], [2, "b"]]` with `columns=["id", "name"]`, assert zero `.to_pybytes()` invocation, and verify decoded table matches.
- `src/py/tests/unit/extensions/sqlspec/test_storage.py`:
  - `test_object_store_backend_qualify_uses_cached_uri_and_root`: instantiate `ObjectStoreBackend` for both `file://` local root and `gs://bucket/prefix`, monkeypatch `urlparse` / `Path.resolve` after `__init__` to fail if called on `self.store_uri` / root, invoke `_qualify` and `resolve_uri` repeatedly, and assert exact outputs plus path-traversal rejection.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/provider/arrow.py src/py/vertebra/extensions/sqlspec/storage.py src/py/tests/unit/extensions/sqlspec/test_arrow.py src/py/tests/unit/extensions/sqlspec/test_storage.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/provider/arrow.py src/py/vertebra/extensions/sqlspec/storage.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_arrow.py src/py/tests/unit/extensions/sqlspec/test_storage.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_write_vtbarrow_cursor` performs zero `.to_pybytes()` calls, handles existing `ArrowCursor` via `buffer_view()`, and constructs PyArrow tables from positional rows without intermediate dicts.
- [ ] `ObjectStoreBackend` caches parsed URI components and resolved local root in `__init__` and invokes neither `urlparse(self.store_uri)` nor `Path(root).resolve()` per `_qualify` / `resolve_uri` call.
- [ ] `ruff check`, `mypy`, `test_arrow.py`, and `test_storage.py` pass.

## Notes & Discoveries

- Note that `Path.resolve()` may still be needed on untrusted relative user subpaths containing symlinks if `_qualify` previously enforced symlink containment; cache only the store's `_local_root` in `__init__` and use fast lexical normalization for plain relative paths without `..` or symlinks where safe.
