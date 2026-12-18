---
type: Task
id: "ch08:t23"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Verify DBRPC lease_slot/lease_generation, emit DBRPCOp.CLOSE on stream close, and reject unknown dialects (#549)"
description: "Check lease_slot and lease_generation in decode_dbrpc_request, send DBRPCOp.CLOSE on _BaseBrokerStream close/aclose, and reject unknown dialects in transport."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t22"
read_set:
  - "src/py/vertebra/extensions/broker/dbrpc.py:142-159"
  - "src/py/vertebra/extensions/broker/_stream.py:184-262"
  - "src/py/vertebra/extensions/broker/transport.py:234-272"
  - "src/py/tests/unit/extensions/broker/test_transport.py:200-350"
files:
  - src/py/vertebra/extensions/broker/dbrpc.py
  - src/py/vertebra/extensions/broker/_stream.py
  - src/py/vertebra/extensions/broker/transport.py
tests:
  - src/py/tests/unit/extensions/broker/test_transport.py
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: broker-dbrpc
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::decode_dbrpc_request"
    title: "DBRPC binary frame header/body validator"
  - id: broker-stream
    resource: "repo:src/py/vertebra/extensions/broker/_stream.py::_BaseBrokerStream"
    title: "Sync and async DBRPC streaming cursors"
  - id: broker-transport
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::_BaseBrokerTransport"
    title: "Statement cache dialect tag resolution"
tags:
  - broker
  - dbrpc
  - streaming
  - bugfix
  - issue-549
completed_at: 2026-12-16T21:22:35Z
blocked_reason: null
---

## Objective & Scope Boundary

Fix the first half of GitHub issue `#549`: validate `lease_slot` and `lease_generation` in `decode_dbrpc_request`, emit `DBRPCOp.CLOSE` when closing started DBRPC streams (`SyncBrokerStream.close` / `AsyncBrokerStream.aclose`), and reject unknown statement-cache dialects instead of colliding on `dialect_tag = 0`[^broker-dbrpc][^broker-stream][^broker-transport].

Scope boundaries:
- `BrokerPlugin` state keys/shutdown/unlink, transport `close()`, and `reclaim_worker` counters live in `ch08:t24`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/dbrpc.py:142-159` — `decode_dbrpc_request`[^broker-dbrpc]
- `src/py/vertebra/extensions/broker/_stream.py:184-262` — `SyncBrokerStream.close` and `AsyncBrokerStream.aclose`[^broker-stream]
- `src/py/vertebra/extensions/broker/transport.py:234-272` — `get_or_compile_statement` dialect lookup[^broker-transport]
- `src/py/tests/unit/extensions/broker/test_transport.py:200-350` — DBRPC stream and statement cache tests

## Symbol & Signature Contracts

1. **`src/py/vertebra/extensions/broker/dbrpc.py`**:
   - In `decode_dbrpc_request`, verify `req.lease_slot == hdr.lease_slot` and `req.lease_generation == hdr.lease_generation` alongside `version`, `op`, and `request_id`, raising `ValueError("dbrpc header metadata does not match body payload")` on any mismatch.
2. **`src/py/vertebra/extensions/broker/_stream.py`**:
   - Add `_closed: bool = False` and `_close_impl()` on `_BaseBrokerStream`.
   - When `_started` is `True` and `not self._cancelled` and `self._engine_pool_id is not None and self._dialect_tag > 0`, send a `DBRPCOp.CLOSE` frame via `BrokerEngineRegistry.execute(self._dialect_tag, self._engine_pool_id, encode_dbrpc_request(...))` (suppressing transient teardown errors cleanly like `_cancel_impl` so `close()`/`aclose()` stay idempotent).
   - Call `_close_impl()` from `SyncBrokerStream.close()` and via `SyncPool.default().submit_async(self._close_impl)` from `AsyncBrokerStream.aclose()`.
3. **`src/py/vertebra/extensions/broker/transport.py`**:
   - In `get_or_compile_statement`, normalize `dialect.lower()` and raise `ValueError(f"unsupported broker statement dialect: {dialect!r}")` when `dialect` is not in `_DIALECT_TAGS` instead of defaulting to `0`.

## Edge Cases & Error Semantics

- **Idempotent close**: Calling `stream.close()` or `await stream.aclose()` multiple times or after `cancel()` emits `DBRPCOp.CLOSE` at most once (and never after `cancel()`).
- **Chunk-source streams**: Streams backed only by `chunk_source` (`_engine_pool_id is None` or `_started is False`) skip `DBRPCOp.CLOSE` cleanly.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/broker/test_transport.py`**:
  - Add `@pytest.mark.parametrize` test mutating `lease_slot` or `lease_generation` between header and msgpack body and asserting `decode_dbrpc_request` raises `ValueError`.
  - Verify `SyncBrokerStream.close()` and `AsyncBrokerStream.aclose()` emit `DBRPCOp.CLOSE` once for started native DBRPC streams and skip when unstarted or already cancelled.
  - Verify `get_or_compile_statement("unknown", ...)` raises `ValueError` instead of caching under `dialect_tag = 0`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/broker/dbrpc.py src/py/vertebra/extensions/broker/_stream.py src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_transport.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/broker/dbrpc.py src/py/vertebra/extensions/broker/_stream.py src/py/vertebra/extensions/broker/transport.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_transport.py -q --tb=short`

## Acceptance Criteria

- `decode_dbrpc_request` enforces `lease_slot` and `lease_generation` parity.
- Started native broker streams emit `DBRPCOp.CLOSE` on `close()`/`aclose()`.
- Unknown dialects fail fast with `ValueError`.

## Notes & Discoveries

- Rejecting unknown dialects before `ShmStatementCache.lookup` prevents unrelated SQL statements from colliding under `dialect_tag = 0`.
- **Rust capsule `DbRpcOp::Close` behavior**: All native Rust broker capsules (`vertebra-duckdb`, `vertebra-sqlite`, `vertebra-postgres`, `vertebra-mysql`, `vertebra-mssql`, `vertebra-oracle`, `vertebra-db2`, `vertebra-sybase`) currently implement `DbRpcOp::Close` by calling `self.close_pool(pool_id)` (removing the entire engine pool) rather than closing a single stream cursor. Consequently, calling `close()` or `aclose()` on a started native `SyncBrokerStream`/`AsyncBrokerStream` tears down `self._engine_pool_id` on the Rust side, so callers sharing one `pool_id` across multiple sequential streams cannot reuse that `pool_id` after closing a started stream until Rust capsules scope `DbRpcOp::Close` to a cursor/request rather than the whole pool.
