---
type: Task
id: "ch03:t08"
chapter_id: ch03-build-codegen-grpc-apex
title: "Issue #548: Persist APEX offline sync to Oracle, preserve handoff roles/workspace_id, and guard empty ORDS bearer tokens"
description: "Execute Oracle SQL inside ApexOfflineSyncEngine.sync_batch, update ETags and bound state, preserve roles and workspace_id in handoff/attach/detach PL/SQL, and omit empty ORDS bearer tokens."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch03:t07"
read_set:
  - "src/py/vertebra/extensions/apex/bridge.py:174-261"
  - "src/py/vertebra/extensions/apex/session.py:57-106"
  - "src/py/vertebra/extensions/apex/session.py:180-262"
  - "src/py/vertebra/extensions/apex/gateway.py:380-425"
  - "src/py/tests/unit/extensions/apex/test_apex.py:122-260"
files:
  - src/py/vertebra/extensions/apex/bridge.py
  - src/py/vertebra/extensions/apex/session.py
  - src/py/vertebra/extensions/apex/gateway.py
tests:
  - src/py/tests/unit/extensions/apex/test_apex.py
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: apex-bridge
    resource: repo:src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine.sync_batch
    title: "APEX offline HLC sync engine"
  - id: apex-session
    resource: repo:src/py/vertebra/extensions/apex/session.py::OracleSessionManager.build_attach_plsql
    title: "APEX handoff claims and PL/SQL session lifecycle"
  - id: apex-gateway
    resource: repo:src/py/vertebra/extensions/apex/gateway.py::ApexGateway.execute_ords_rest
    title: "APEX ORDS REST auth header builder"
tags:
  - apex
  - oracle
  - security
completed_at: 2026-12-16T01:07:30Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#548` across `src/py/vertebra/extensions/apex/bridge.py`, `src/py/vertebra/extensions/apex/session.py`, and `src/py/vertebra/extensions/apex/gateway.py`, with regression tests in `src/py/tests/unit/extensions/apex/test_apex.py`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/bridge.py:174-261` — `ApexOfflineSyncEngine` state maps and `sync_batch`.
- `src/py/vertebra/extensions/apex/session.py:57-106` — `ApexSessionContext` and `ApexHandoffClaims.to_session_context`.
- `src/py/vertebra/extensions/apex/session.py:180-262` — `build_attach_plsql` and `build_detach_plsql`.
- `src/py/vertebra/extensions/apex/gateway.py:380-425` — `execute_ords_rest` `Authorization` header construction.
- `src/py/tests/unit/extensions/apex/test_apex.py:122-260` — handoff auth and offline sync tests.

## Symbol & Signature Contracts

- `src/py/vertebra/extensions/apex/bridge.py` (`ApexOfflineSyncEngine`):
  - Add `max_tracked_entries: int = 10_000` parameter to `__init__` and bound `_item_watermarks` and `_etags` using FIFO/LRU eviction (`collections.OrderedDict` or dict pop-oldest when exceeding `max_tracked_entries`).
  - In `sync_batch`:
    - Enforce strict stale watermark rejection (`mutation.hlc_timestamp <= watermark` -> conflict, not `<`).
    - When `mutation.etag is not None`, check `resource_key = f"{mutation.region_id}:{mutation.item_name or mutation.mutation_id}"` against `_etags`; reject on mismatch (and if `_etags` has an entry or after applying, update `_etags[resource_key]` with the new ETag / bumped version token so subsequent stale ETags are rejected).
    - Require `self._row_handler is not None` for all non-`set_item` mutations: whenever `self._row_handler is None`, reject the mutation into `conflicts` regardless of whether `pool` is provided (`OraclePoolLike` has no row-persistence hook).
    - When `pool is not None` and accepted `set_item` mutations exist, pass the pre-sync `context` (not `new_context`) to `async with OracleSessionManager.acquire_scoped(pool, context, ...) as conn:` so attach does not duplicate item writes. Inside the `async with` body, execute one batched PL/SQL block persisting each accepted `set_item` mutation via `APEX_UTIL.SET_SESSION_STATE(:item_k_N, :item_v_N)` instead of `pass`.
    - Preserve serialized string values consistently while avoiding turning `None` silently into `""` unless explicitly intended (use `""` only if `mutation.value is None` is explicitly deleted/cleared, or store `encode_json` / `str` safely).
- `src/py/vertebra/extensions/apex/session.py`:
  - Add `roles: tuple[str, ...] = ()` to `ApexSessionContext` and copy `roles=self.roles` in `ApexHandoffClaims.to_session_context()`.
  - In `OracleSessionManager.build_attach_plsql`: when `context.workspace_id is not None`, emit `APEX_UTIL.SET_SECURITY_GROUP_ID(p_security_group_id => :workspace_id);` and bind `binds["workspace_id"] = context.workspace_id` before `APEX_SESSION.ATTACH`.
  - In `OracleSessionManager.build_detach_plsql`: when `context_clear_proc is None` and `context is not None` with `context.vpd_context`, emit `DBMS_SESSION.CLEAR_CONTEXT(:vpd_ns_N, NULL, :vpd_attr_N);` for each VPD `(namespace, attr)` and return `(sql, binds)` (keeping `str` return when `context_clear_proc is None` and no VPD attributes exist so existing callers without VPD stay unchanged).
- `src/py/vertebra/extensions/apex/gateway.py`:
  - In `ApexGateway.execute_ords_rest`: strip `bearer_token`; only include `"Authorization": f"Bearer {token}"` in `headers` when `token` is non-empty (and update `bearer_token: str = ""` default or allow empty token safely without emitting malformed `"Bearer "`).

## Edge Cases & Error Semantics

- Update `src/py/tests/unit/extensions/apex/test_apex.py:258` where `assert len(pool.conn.executed) == 2` previously relied on the empty `pass` block inside `acquire_scoped`; assert `len(pool.conn.executed) == 3` and inspect the executed `APEX_UTIL.SET_SESSION_STATE` statement between attach (using pre-sync `context`) and detach so accepted `set_item` mutations are written once.
- `build_detach_plsql(context)` with `vpd_context` returns `(sql, binds)`, which `acquire_scoped` lines 304-311 already unpacks via `isinstance(detach_spec, tuple)`.

## Public-Seam Test Blueprint

- In `src/py/tests/unit/extensions/apex/test_apex.py`:
  - Verify `ApexOfflineSyncEngine.sync_batch` executes Oracle SQL inside `acquire_scoped`, updates `_etags` after applied mutations, rejects `hlc_timestamp == watermark`, and bounds `_item_watermarks`/`_etags` capacity.
  - Verify `ApexHandoffClaims.to_session_context()` preserves `roles` and `workspace_id`.
  - Verify `OracleSessionManager.build_attach_plsql` sets `:workspace_id` via `APEX_UTIL.SET_SECURITY_GROUP_ID`, and `build_detach_plsql` emits `DBMS_SESSION.CLEAR_CONTEXT` when `context_clear_proc is None` and `vpd_context` is non-empty.
  - Verify `ApexGateway.execute_ords_rest(..., bearer_token="")` omits the `Authorization` header instead of sending `"Bearer "`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/apex/bridge.py src/py/vertebra/extensions/apex/session.py src/py/vertebra/extensions/apex/gateway.py src/py/tests/unit/extensions/apex/test_apex.py && uv run --no-sync mypy src/py/vertebra/extensions/apex/bridge.py src/py/vertebra/extensions/apex/session.py src/py/vertebra/extensions/apex/gateway.py src/py/tests/unit/extensions/apex/test_apex.py && uv run --no-sync pytest src/py/tests/unit/extensions/apex/test_apex.py -q --tb=short
```

## Acceptance Criteria

- [ ] `ApexOfflineSyncEngine.sync_batch` executes persistence SQL in Oracle, updates `_etags`, enforces `<= watermark` rejection, and bounds in-memory state.
- [ ] `ApexHandoffClaims.to_session_context()` preserves `roles`, `build_attach_plsql` wires `workspace_id`, and `build_detach_plsql` clears VPD attributes by default.
- [ ] `ApexGateway.execute_ords_rest` never sends `"Authorization: Bearer "` when `bearer_token` is empty.
- [ ] `test_apex.py` passes with zero Ruff/Mypy errors.

## Notes & Discoveries

- Note `src/py/tests/unit/extensions/apex/test_apex.py:258` previously asserted `len(pool.conn.executed) == 2`; updated to assert `len(pool.conn.executed) == 3` with pre-sync `context` on attach and batched `APEX_UTIL.SET_SESSION_STATE` persistence between attach and detach.
- `HybridLogicalClock.receive(hlc)` advances the clock to at least wall-clock milliseconds (`(ms << 16) | counter`), so strict watermark tests must compute `watermark + offset` from `record_server_item_write(...)`'s return value rather than hardcoding small integers.
- In sandboxed execution where `~/.cache/uv` is read-only, `UV_CACHE_DIR=/tmp/uv-cache uv run --no-sync ...` is required for `uv run` commands.
- Verification ran against `FakeOraclePool`, `StubRequester`, and `WireServer` unit fixtures; live Oracle APEX / ORDS execution was not run.
