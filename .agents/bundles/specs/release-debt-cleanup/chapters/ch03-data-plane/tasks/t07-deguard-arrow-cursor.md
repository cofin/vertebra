---
type: Task
id: "ch03-data-plane:t07"
chapter_id: ch03-data-plane
title: "Remove hasattr probes from ArrowCursor"
description: "Drop hasattr probes on the internally built native IPC cursor and pyarrow readers; keep every probe on caller-supplied SHM regions."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/arrow.py::ArrowCursor"
  - "src/py/vertebra/_vertebra.pyi::ArrowCursor"
  - "src/py/vertebra/db/arrow.py::read_arrow_shm"
files:
  - src/py/vertebra/db/arrow.py
tests:
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_postgres_native_adapter_arrow.py
estimated_loc: 40
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 2567f132
last_reviewed_commit: null
verification_evidence: "ArrowCursor internal hasattr probes removed + duck-typed SHM tests added, 2678 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 2567f132
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: arrow
    resource: src/py/vertebra/db/arrow.py
    title: "ArrowCursor wrapper"
  - id: vertebra-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native ArrowCursor stub"
tags:
  - arrow
  - over-checking
  - native
---

# Remove hasattr probes from ArrowCursor

## Objective & Scope Boundary

Delete the `hasattr` probes in `ArrowCursor` that sit on objects this module builds itself: the lazily built native IPC cursor and pyarrow readers and tables decoded from a buffer (scout finding 4)[^scout][^arrow]. Class: `equivalent`.

`self._shm_cursor` is not internal. Public `read_arrow_shm(region)` and `ArrowCursor(buffer, ...)` store any caller object that has `shm_name`, `byte_len`, and `buffer_view` as `_shm_cursor`, and Postgres passes `shm_cursor=result.buffer`, typed `bytes | Any`. Every `hasattr(self._shm_cursor, ...)` probe and every probe on a table that may come from `self._shm_cursor.to_arrow_table()` is a public-argument guard and stays.

Out of scope: the `import_optional("vertebra._vertebra")` sites in `_new_native_ipc_cursor`, `ArrowCursor.from_rows`, and `write_arrow_shm` (`t27`, PA-10).

## Bounded Read Manifest

- `ArrowCursor.release`: `hasattr(self._native_ipc_cursor, "release")`. `_native_ipc_cursor` is only set by `_ensure_native_ipc_cursor` from `_vertebra.ArrowCursor.from_ipc_bytes`.
- `ArrowCursor.__arrow_c_stream__`: `hasattr(reader, "__arrow_c_stream__")` on the reader from `pa.ipc.open_stream` (pyarrow `>=18` declares it).
- `ArrowCursor.to_pylist`: the `hasattr(tbl, "to_pylist")` in the branch where `self._shm_cursor is None`, where `tbl` is decoded from the cursor's own buffer.
- `_vertebra.pyi::ArrowCursor`: confirm `release` is declared[^vertebra-stub].

## Contracts & Edge Cases

- Annotate `self._native_ipc_cursor` as the native `ArrowCursor | None` under `TYPE_CHECKING`, and call `release()` on it directly.
- Delete the `reader` probe and the `self._shm_cursor is None` branch `tbl` probe.
- Keep every `hasattr(self._shm_cursor, ...)` probe, the entry probes in `__init__` and `read_arrow_shm`, the `row_count` probe in `__init__`, the `tbl` probes in `__arrow_c_schema__`, `__arrow_c_stream__`, and the `self._shm_cursor is not None` branch of `to_pylist`, and the `_ipc_table_cache` probe. Each guards a caller-supplied region or a value derived from it.
- Keep `is_arrow_bulk_input` probes; user data enters there.
- Keep `to_pyarrow` and `num_rows`; they have 16 and 106 call sites.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| SHM-backed cursor | Native `ArrowCursor` | `len`, `columns`, `to_pylist`, `release` unchanged. |
| IPC-bytes cursor | `from_ipc_bytes` payload, pyarrow absent | `release()` releases the native IPC cursor as before. |
| Duck-typed region | `read_arrow_shm(obj)` where `obj` has `shm_name`, `byte_len`, `buffer_view` only | `columns`, `to_pylist`, `release` behave as before; no `AttributeError`. |
| Postgres buffer | `ArrowCursor` built with `shm_cursor=PostgresArrowResult.buffer` | Same results as before. |
| Released cursor | After `release()` | Same error as before. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_arrow_streams.py src/py/tests/unit/db/test_enterprise_olap_drivers.py src/py/tests/unit/db/test_postgres_native_adapter_arrow.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `grep -c 'hasattr(self._native_ipc_cursor' src/py/vertebra/db/arrow.py` returns `0`.
- `grep -c 'hasattr(reader' src/py/vertebra/db/arrow.py` returns `0`.
- Every `hasattr(self._shm_cursor, ...)` probe in `db/arrow.py` remains.
- The duck-typed region and Postgres buffer rows have tests.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^arrow]: `src/py/vertebra/db/arrow.py` — ArrowCursor wrapper.
[^vertebra-stub]: `src/py/vertebra/_vertebra.pyi` — Native ArrowCursor stub.
