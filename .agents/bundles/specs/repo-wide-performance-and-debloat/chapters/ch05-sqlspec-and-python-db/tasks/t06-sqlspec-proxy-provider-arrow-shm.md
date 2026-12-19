---
type: Task
id: "ch05:t06"
chapter_id: ch05-sqlspec-and-python-db
title: "Consolidate SQLSpec proxy and provider, add Proxy _stmt_cache fast paths, and fix Arrow SHM unlink"
description: "Execute Stream 6 (-550 to -750 LOC) across proxy/ and provider/, add guarded _stmt_cache fast paths to Proxy*Driver, skip redundant tuple copies, fix macOS POSIX SHM unlink leak, precompile segment regex, and add EPERM inline fallback."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch02:t08"
  - "ch05:t01"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/extensions/sqlspec/driver/projection.py
  - src/py/vertebra/extensions/sqlspec/proxy/_common.py
  - src/py/vertebra/extensions/sqlspec/proxy/_sync.py
  - src/py/vertebra/extensions/sqlspec/proxy/_async.py
  - src/py/vertebra/extensions/sqlspec/proxy/streaming.py
  - src/py/vertebra/extensions/sqlspec/provider/_common.py
  - src/py/vertebra/extensions/sqlspec/provider/_sync.py
  - src/py/vertebra/extensions/sqlspec/provider/_async.py
  - src/py/vertebra/extensions/sqlspec/provider/arrow.py
  - src/py/vertebra/extensions/sqlspec/provider/rpc.py
files:
  - src/py/vertebra/extensions/sqlspec/proxy/_common.py
  - src/py/vertebra/extensions/sqlspec/proxy/_sync.py
  - src/py/vertebra/extensions/sqlspec/proxy/_async.py
  - src/py/vertebra/extensions/sqlspec/proxy/streaming.py
  - src/py/vertebra/extensions/sqlspec/provider/_common.py
  - src/py/vertebra/extensions/sqlspec/provider/_sync.py
  - src/py/vertebra/extensions/sqlspec/provider/_async.py
  - src/py/vertebra/extensions/sqlspec/provider/arrow.py
  - src/py/vertebra/extensions/sqlspec/provider/rpc.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
estimated_loc: 750
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:58:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 05 specification and Stream 6 proxy/provider contracts"
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec proxy, provider, and Arrow SHM findings"
  - id: proxy-common
    resource: repo:src/py/vertebra/extensions/sqlspec/proxy/_common.py
    title: "Proxy row projection and redundant tuple list copy"
  - id: provider-arrow
    resource: repo:src/py/vertebra/extensions/sqlspec/provider/arrow.py::_unlink_arrow_shm
    title: "Provider VTBARROW SHM writer, regex, and macOS unlink bug"
tags:
  - performance
  - debloat
  - sqlspec
  - proxy
  - arrow
---

# Consolidate SQLSpec Proxy, Provider, and Arrow SHM

## Objective & Scope Boundary

Consolidate pure sync/async logic into `proxy/_common.py` and `provider/_common.py` (`-550` to `-750` LOC, Stream 6), add guarded `_stmt_cache` and raw-select fast paths to `Proxy*Driver`, eliminate redundant tuple copying, and fix the macOS POSIX SHM unlink leak and `EPERM` fallback in `provider/arrow.py`[^ch-spec][^sqlspec-audit].

Changes stay strictly inside `extensions/sqlspec/proxy/` and `extensions/sqlspec/provider/`. Do not touch `driver/`, `adapters/`, `plugin.py`, or `db/arrow.py`.

## Bounded Read Manifest

- `../spec.md` — Guarded `_stmt_cache` projection contract and Stream 6 boundaries[^ch-spec].
- `src/py/vertebra/extensions/sqlspec/proxy/_common.py` — Inspect `_Projection._materialize` (redundant `[tuple(row) for row in rows]` copy), `_validate_rpc_response`, and `_BaseProxyDriverMixin`[^proxy-common].
- `src/py/vertebra/extensions/sqlspec/proxy/{_sync,_async,streaming}.py` — Inspect `ProxySyncDriver`/`ProxyAsyncDriver` execution, projection, and stream state.
- `src/py/vertebra/extensions/sqlspec/provider/{_common,_sync,_async,rpc}.py` — Inspect `_op_select_to_arrow`, `_build_select_response`, `_build_spilled_select_response`, `_track_arrow_cursor`, request/response validation, param normalization, and Arrow unpack duplication.
- `src/py/vertebra/extensions/sqlspec/provider/arrow.py` — Inspect `_write_vtbarrow_cursor` (both `NativeArrowCursor.write_ipc_to_shm` call sites), `_is_arrow_segment_name`, and `_unlink_arrow_shm`[^provider-arrow].

## Contracts & Edge Cases

- **Guarded `_stmt_cache` & raw-select on `Proxy*Driver` (`proxy/_sync.py`, `proxy/_async.py`, `proxy/_common.py`)**: Reuse the guarded `_stmt_cache` lookup from `ch05:t01` across proxy projection, wire, Arrow, and raw-select methods with `_CLOSED_CONNECTION` identity checks, `_mark_closed()` invalidation, and `self.connection is self._bound_connection` verification[^ch-spec]. In `src/py/vertebra/extensions/sqlspec/proxy/_common.py::_Projection._materialize`, skip rebuilding `[tuple(row) for row in rows]` when rows are already tuples (and avoid re-converting when `positions` was empty)[^proxy-common].
- **macOS POSIX SHM unlink fix & end-to-end `EPERM` inline fallback (`provider/arrow.py`, `provider/{_common,_sync,_async}.py`, `proxy/_common.py`)**:
  - Precompile `_ARROW_SEGMENT_RE = re.compile(r"/?vtb-arrow-[0-9]+-[0-9]+")` at module scope for `_is_arrow_segment_name`[^provider-arrow].
  - In `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_unlink_arrow_shm`, remove the `if shm_path.exists():` `/dev/shm` gate before calling `NativeArrowCursor(shm_name, 0).release()` so POSIX `shm_unlink` executes on macOS (where `/dev/shm` does not exist), while still cleaning up any leftover `/dev/shm/<name>` file on Linux[^provider-arrow].
  - In `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_write_vtbarrow_cursor`, catch `PermissionError` (`EPERM`/`EACCES`) at BOTH `NativeArrowCursor.write_ipc_to_shm` call sites (both the existing `ArrowCursor` `buffer_view()` branch and the PyArrow table serialization branch), materializing owned `bytes` (`bytes(view)` / `bytes(payload)`) and returning an inline `ArrowCursor(owned_bytes, columns=..., used_shm=False, row_count=row_count)`[^sqlspec-audit].
  - Update `_op_select_to_arrow` and `_build_select_response` (plus `_build_spilled_select_response` in `provider/_common.py`) across `src/py/vertebra/extensions/sqlspec/provider/_sync.py` and `src/py/vertebra/extensions/sqlspec/provider/_async.py` so whenever `cursor.used_shm is False` they skip `_track_arrow_cursor` and emit an inline `BrokerRPCResponse(is_arrow_shm=False, ...)` carrying the inline payload/rows handled cleanly by `src/py/vertebra/extensions/sqlspec/proxy/_common.py` (and `proxy/{_sync,_async}.py`).
- **Stream 6 consolidation (`proxy/_common.py`, `provider/_common.py`)**: Hoist pure request/response validation, parameter normalization, Arrow unpack, and stream-state bookkeeping shared between sync and async modules without altering public classes or method signatures.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| `ProxySyncDriver`/`ProxyAsyncDriver` warm `_stmt_cache` & closed guard | `test_proxy.py` | Repeated projection/wire/raw-select queries hit `_stmt_cache`; closed proxy raises `ImproperConfigurationError`; tuple rows avoid extra copy |
| Provider sync/async RPC, param normalization & Arrow unpack | `test_provider.py` | Shared `_common.py` helpers preserve identical RPC framing, error mapping, and Arrow payloads |
| macOS `_unlink_arrow_shm`, precompiled regex & end-to-end `EPERM` fallback | `test_arrow.py`, `test_provider.py`, `test_proxy.py` | `_unlink_arrow_shm` invokes `NativeArrowCursor(shm_name, 0).release()` even when `/dev/shm` is absent; both `write_ipc_to_shm` sites in `_write_vtbarrow_cursor` return owned-bytes `ArrowCursor(used_shm=False)` on `PermissionError`; sync/async `_op_select_to_arrow` and `_build_select_response` skip `_track_arrow_cursor` and emit inline `BrokerRPCResponse(is_arrow_shm=False, ...)` decoded cleanly by `proxy/_common.py` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/proxy src/py/vertebra/extensions/sqlspec/provider && \
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/proxy src/py/vertebra/extensions/sqlspec/provider && \
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/extensions/sqlspec/test_provider.py src/py/tests/unit/extensions/sqlspec/test_arrow.py -q --tb=short
```

## Acceptance Criteria

- [ ] `ProxySyncDriver` and `ProxyAsyncDriver` use guarded `_stmt_cache` fast paths and avoid redundant `[tuple(row) for row in rows]` copying.
- [ ] `_unlink_arrow_shm` calls `NativeArrowCursor(shm_name, 0).release()` regardless of `/dev/shm`, `_is_arrow_segment_name` uses a precompiled regex, both `write_ipc_to_shm` sites in `_write_vtbarrow_cursor` fall back to owned-bytes inline `ArrowCursor(used_shm=False)` on `PermissionError`, and provider/proxy sync+async paths emit and consume inline `BrokerRPCResponse(is_arrow_shm=False, ...)` without calling `_track_arrow_cursor`.
- [ ] Sync/async duplication across `proxy/` and `provider/` is consolidated into `_common.py` (`-550` to `-750` LOC).
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0.

[^ch-spec]: `../spec.md`
[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^proxy-common]: `src/py/vertebra/extensions/sqlspec/proxy/_common.py`
[^provider-arrow]: `src/py/vertebra/extensions/sqlspec/provider/arrow.py::_unlink_arrow_shm`
