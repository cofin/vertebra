---
type: Task
id: "ch03:t34"
chapter_id: ch03-sqlspec-data-plane
title: "Emit positional rows in _BaseSQLSpecProvider and remove double-encode in _should_spill_select"
description: "Update _BaseSQLSpecProvider extraction helpers to emit positional list[list[Any]] sequences without per-row key repetition while keeping BrokerRPCResponse.rows wire union compatible with legacy dict-row transport doubles, and replace the throwaway encode_msgpack_bytes call in _should_spill_select with a short-circuiting byte-size estimator."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t33"
read_set:
  - "src/py/vertebra/extensions/sqlspec/provider/rpc.py:1-51"
  - "src/py/vertebra/extensions/sqlspec/provider/_base.py:305-340"
  - "src/py/vertebra/extensions/sqlspec/provider/_base.py:394-415"
  - "src/py/vertebra/extensions/sqlspec/provider/_base.py:455-537"
  - "src/py/tests/unit/extensions/sqlspec/test_provider.py:1-160"
files:
  - src/py/vertebra/extensions/sqlspec/provider/rpc.py
  - src/py/vertebra/extensions/sqlspec/provider/_base.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
estimated_loc: 130
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 389d37cd
sources:
  - id: provider-rpc
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/rpc.py::BrokerRPCResponse"
    title: "SQLSpec broker RPC response frame schema"
  - id: provider-base
    resource: "repo:src/py/vertebra/extensions/sqlspec/provider/_base.py::_BaseSQLSpecProvider"
    title: "SQLSpec broker host provider base and Arrow spill threshold"
tags:
  - sqlspec
  - provider
  - rpc
  - msgpack
  - performance
---

# Task ch03:t34: Emit positional rows in `_BaseSQLSpecProvider` and remove double-encode in `_should_spill_select`

## Objective & Scope Boundary

Eliminate per-row column-key duplication on broker RPC frames by emitting canonical positional sequences (`list[list[Any]]`) paired with `BrokerRPCResponse.columns` from `_BaseSQLSpecProvider`[^provider-rpc][^provider-base]. Preserve `BrokerRPCResponse.rows`'s `list[list[Any] | dict[str, Any]]` wire union so legacy dict-row doubles decode without `msgspec.ValidationError` and `provider/_sync.py` / `_async.py` stay `mypy`-clean prior to `ch03:t35`. Replace the throwaway `encode_msgpack_bytes(rows)` pass in `_should_spill_select` with a short-circuiting byte estimator.

In scope:
- Updating `BrokerRPCResponse` docstring and field ordering in `src/py/vertebra/extensions/sqlspec/provider/rpc.py` while keeping `rows: list[list[Any] | dict[str, Any]] = msgspec.field(default_factory=list)` (positional `list[list[Any]]` is canonical for all first-party providers; `dict[str, Any]` stays accepted for external transport doubles).
- Updating `_BaseSQLSpecProvider._extract_sql_result`, `_ok_select_one_response`, and `_finalize_stream_rows` (`src/py/vertebra/extensions/sqlspec/provider/_base.py:395`, called by `src/py/vertebra/extensions/sqlspec/provider/_sync.py:411` and `src/py/vertebra/extensions/sqlspec/provider/_async.py:422`) in `src/py/vertebra/extensions/sqlspec/provider/_base.py` to emit positional `list[Any]` rows aligned with `columns: list[str]` (removing `[dict(row) for row in raw_rows]` dict copies while preserving `list[list[Any] | dict[str, Any]]` annotations so `_sync.py` and `_async.py` stay `mypy`-clean prior to `ch03:t35`).
- Replacing `encode_msgpack_bytes(rows)` inside `_should_spill_select` with a short-circuiting recursive byte-size estimator `_estimate_rows_bytes(rows, limit)` that stops traversing as soon as accumulated estimated bytes reach `self.arrow_threshold_bytes`.
- Unit tests in `src/py/tests/unit/extensions/sqlspec/test_provider.py`.

Out of scope:
- Stream chunk producers in `provider/_sync.py`, `provider/_async.py`, and `ProxySyncDriver` / `ProxyAsyncDriver` consumers (owned by `ch03:t35`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/provider/rpc.py:1-51`: `BrokerRPCRequest` and `BrokerRPCResponse` (`rows: list[dict[str, Any] | list[Any]]`).
- `src/py/vertebra/extensions/sqlspec/provider/_base.py:305-340`: `_should_spill_select` and `_build_spilled_select_response`.
- `src/py/vertebra/extensions/sqlspec/provider/_base.py:394-415`: `_finalize_stream_rows` called by `src/py/vertebra/extensions/sqlspec/provider/_sync.py:411` and `src/py/vertebra/extensions/sqlspec/provider/_async.py:422`.
- `src/py/vertebra/extensions/sqlspec/provider/_base.py:455-537`: `_ok_select_one_response` and `_extract_sql_result`.
- `src/py/tests/unit/extensions/sqlspec/test_provider.py:1-160`: provider RPC framing and Arrow spill tests.

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/provider/rpc.py`

Keep `BrokerRPCResponse.rows` typed as the positional-first union:
```python
rows: list[list[Any] | dict[str, Any]] = msgspec.field(default_factory=list)
```
Document in `BrokerRPCResponse`'s docstring that first-party providers emit positional `list[list[Any]]` rows aligned with `columns: list[str]`, while `dict[str, Any]` remains accepted for defensive wire compatibility with legacy transport doubles.

### `src/py/vertebra/extensions/sqlspec/provider/_base.py`

1. Add short-circuiting size estimator `_estimate_value_bytes(value: Any, remaining: int) -> int` and `_should_spill_select(self, rows: Sequence[Sequence[Any] | Mapping[str, Any]]) -> bool`:
   - If `len(rows) >= self.arrow_threshold_rows`: return `True`.
   - If `not rows or self.arrow_threshold_bytes <= 0`: return `False`.
   - Accumulate per-cell wire estimate (`None`/`bool`: 1 byte; `int`/`float`: 9 bytes; `str`: `len(s) + 5` bytes; `bytes`/`bytearray`/`memoryview`: `len(b) + 5` bytes; nested `list`/`tuple`/`dict`: container header + recursive item estimates bounded to depth 4; other objects: 32 bytes).
   - Return `True` immediately on the first row/cell where `total >= self.arrow_threshold_bytes` (zero `encode_msgpack_bytes` call and zero full allocation).
2. Update `_extract_sql_result(result: SQLResult) -> tuple[list[list[Any] | dict[str, Any]], list[str], int]`:
   - Read raw positional/mapping rows from `result` (`result.data` or `result.get_data()`).
   - If rows are tuples/lists, emit positional `[list(row) for row in raw_rows]` with zero dict creation.
   - If rows are dicts/mappings, derive `columns = list(result.column_names) if result.column_names else list(raw_rows[0].keys())` and emit `[[row.get(c) for c in columns] for row in raw_rows]`.
3. Update `_finalize_stream_rows(stream: _ProviderStream, raw_rows: list[Any], *, exhausted: bool, batch_size: int) -> tuple[list[list[Any] | dict[str, Any]], list[str], bool]` (`src/py/vertebra/extensions/sqlspec/provider/_base.py:395`):
   - Remove the `[dict(row) for row in raw_rows]` dict-copying comprehension so `src/py/vertebra/extensions/sqlspec/provider/_sync.py:411` and `src/py/vertebra/extensions/sqlspec/provider/_async.py:422` inherit positional stream rows directly with zero dead dict-copying code left in `_base.py`.
   - Populate `stream.columns` from the first mapping row (`list(raw_rows[0].keys())`) or `stream.stream_obj.column_types` when unset.
   - Normalize each streamed row into a positional `list[Any]`: for `Mapping` rows emit `[row.get(c) for c in stream.columns]`; for sequence rows emit `list(row)` directly.
   - Preserve `has_more = (not exhausted) and (len(rows) >= batch_size)` and the `list[list[Any] | dict[str, Any]]` return annotation so `_sync.py` and `_async.py` stay `mypy`-clean before `ch03:t35`.
4. Update `_ok_select_one_response(self, request, key, row)`:
   - Accept `Mapping[str, Any] | Sequence[Any] | None` plus optional `columns: Sequence[str] | None = None`.
   - When `row` is a mapping, derive `cols = list(columns) if columns else list(row.keys())` and emit `rows=[[row.get(c) for c in cols]]`, `columns=cols`.
   - When `row` is a positional sequence, emit `rows=[list(row)]`, `columns=list(columns or ())`.

## Edge Cases & Error Semantics

- **Legacy dict-row transport doubles**: Decoding a `BrokerRPCResponse` containing `rows=[{"id": 1}]` via `msgspec.msgpack.decode(..., type=BrokerRPCResponse)` continues succeeding without `ValidationError`.
- **Huge single string or blob cell**: Estimator immediately short-circuits on row 0 without touching subsequent rows when `len(cell) >= arrow_threshold_bytes`.
- **Empty result set (`rows=[]`)**: `_should_spill_select([])` returns `False`; `_extract_sql_result` returns `([], columns, affected)`.
- **Nested dict/list cell inside a row**: Estimator accounts for nested strings/bytes and caps recursion depth at 4 (adding 64 bytes for deeper subtrees) to prevent pathological recursion.
- **Single-pass RPC encoding**: Non-spilled `select` responses encode to MessagePack/JSON exactly once in `_encode_raw_response`, never inside `_should_spill_select`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/extensions/sqlspec/test_provider.py`:
  - `test_broker_rpc_response_emits_positional_rows_and_decodes_legacy_dict_rows`: verify `_extract_sql_result`, `_finalize_stream_rows`, and `_ok_select_one_response` emit positional `list[Any]` rows paired with `columns`, round-trip through `encode_msgpack_bytes` / `decode_msgpack(..., type=BrokerRPCResponse)`, and confirm legacy dict rows still decode cleanly.
  - `test_should_spill_select_never_calls_encode_msgpack_bytes_and_short_circuits`: spy on `encode_msgpack_bytes` (assert 0 calls during `_should_spill_select`), verify small rows stay inline, and verify large rows trigger Arrow SHM spill immediately.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/provider/rpc.py src/py/vertebra/extensions/sqlspec/provider/_base.py src/py/tests/unit/extensions/sqlspec/test_provider.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/provider/rpc.py src/py/vertebra/extensions/sqlspec/provider/_base.py src/py/vertebra/extensions/sqlspec/provider/_sync.py src/py/vertebra/extensions/sqlspec/provider/_async.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_provider.py -q --tb=short
```

## Acceptance Criteria

- [ ] `BrokerRPCResponse.rows` keeps `list[list[Any] | dict[str, Any]]` wire union compatibility while `_BaseSQLSpecProvider` (`_extract_sql_result`, `_finalize_stream_rows`, and `_ok_select_one_response`) emits positional `list[Any]` rows paired with `columns` without dict-copying.
- [ ] `_should_spill_select` short-circuits via byte estimation with zero `encode_msgpack_bytes` calls.
- [ ] `ruff check`, `mypy` (including `provider/_sync.py` and `provider/_async.py`), and `test_provider.py` pass.

## Notes & Discoveries

- Keeping `list[list[Any] | dict[str, Any]]` on `BrokerRPCResponse.rows` preserves `ch03/spec.md` legacy dict-row double compatibility and prevents intermediate `mypy` failures on `provider/_sync.py` and `provider/_async.py` before `ch03:t35` runs.
