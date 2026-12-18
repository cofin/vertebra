---
type: Task
id: "ch10:t03"
chapter_id: ch10-framework-server-security-storage
title: "Make KVSessionStore account-index writes atomic (#515)"
description: "Prevent concurrent lost-update races on KVSessionStore and SQLSpecSessionStore account session indexes using atomic store synchronization and compare-and-set locking."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/security/sessions.py:600-745"
  - "src/py/tests/unit/framework/test_server_side_sessions.py:1-160"
files:
  - src/py/vertebra/framework/security/sessions.py
tests:
  - src/py/tests/unit/framework/test_server_side_sessions.py
estimated_loc: 115
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: sessions-kv
    resource: "repo:src/py/vertebra/framework/security/sessions.py::KVSessionStore"
    title: "KVSessionStore account index maintenance"
  - id: session-tests
    resource: "repo:src/py/tests/unit/framework/test_server_side_sessions.py"
    title: "Server-side session unit tests"
tags:
  - security
  - sessions
  - concurrency
  - issue-515
completed_at: 2026-12-17T00:55:13Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the atomic session account-index half of GitHub issue `#515` in `KVSessionStore` (`src/py/vertebra/framework/security/sessions.py`)[^sessions-kv] so concurrent session creates, revocations, and rebinds for the same account never drop sibling sessions.

Scope boundaries:
- Do not modify WebSocket handshake or `AsgiWebSocketRegistry` (owned by `ch10:t04`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/sessions.py:600-745` — `KVSessionStore.create`, `revoke`, `revoke_all_for_account`, `rebind`, `_load_account_index`, `_save_account_index`, `_add_to_account_index`, `_remove_from_account_index`[^sessions-kv]
- `src/py/tests/unit/framework/test_server_side_sessions.py:1-160` — existing `KVSessionStore` tests[^session-tests]

## Contracts & Edge Cases

- **Per-account mutation lock + distributed lease**:
  - Maintain a bounded per-`account_id` `anyio.Lock` (or weak-ref/cleanup lock dict) inside `KVSessionStore` to serialize in-process concurrent index updates.
  - When `isinstance(self._store, AtomicKeyValueStoreProtocol)` (supporting `set_if_absent`), acquire a short-lived per-account lease key (`f"{self._key_prefix}:al:{digest}"`) with bounded exponential backoff retry around `_load_account_index` -> mutate -> `_save_account_index`, releasing the lease key in a `finally` block so multi-worker KV stores (`ValkeyStore`, `RedisStore`, `MemoryStore`, `SQLSpecStore`) do not clobber concurrent index entries.
- **Rebind ordering**: Update the target session and account index inside the atomic account lock before removing the prior session ID so `revoke_all_for_account` never observes an orphaned active session.
- **Error recovery**: If a lease holder dies, bounded TTL on the lease key prevents permanent deadlock; if retries exhaust under extreme contention, raise `RuntimeError` rather than silently overwriting the index.

## Test Matrix

- **`src/py/tests/unit/framework/test_server_side_sessions.py`**:
  - Concurrent `anyio.create_task_group()` test creating N sessions simultaneously for the same `account_id` on an `AtomicKeyValueStoreProtocol` double with artificial `await anyio.sleep(0)` yield points between `get` and `set`, asserting all N session IDs survive in the account index and `revoke_all_for_account` revokes all N.
  - Concurrent `create` + `rebind` + `revoke` test verifying zero lost-update races.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/security/sessions.py src/py/tests/unit/framework/test_server_side_sessions.py`
- `uv run --no-sync mypy src/py/vertebra/framework/security/sessions.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_server_side_sessions.py -q --tb=short`

## Acceptance Criteria

- Concurrent `KVSessionStore` account-index writes serialize atomically across both in-process tasks and `AtomicKeyValueStoreProtocol` multi-worker stores.
- No active session ID is lost from the account index under concurrent `create`/`rebind`/`revoke`.
- Ruff, Mypy, and `test_server_side_sessions.py` pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` line 113 (`KVSessionStore`/`SQLSpecSessionStore` multi-key account index and `rebind` updates are non-transactional across independent KV writes) once this task lands.
- Implemented ref-counted per-account `anyio.Lock` (`_account_locks`) plus optional `set_if_absent` distributed lease (`{key_prefix}:al:{digest}`) with bounded exponential backoff (`lease_ttl_seconds=5`, `lease_max_attempts=40`, `lease_backoff_base=0.002`, `lease_backoff_max=0.05`) and shielded owner-verified lease release in `finally`, unwrapping `NamespacedStore` via `_supports_atomic_claim`.
- Verification ran scoped to owned files (`ruff`, `mypy`, `pyright`, and `pytest` on `test_server_side_sessions.py`, `test_crypto_events_revocation_operations.py`, and `test_security_platform_runtime.py`); repo-wide `make lint` was left to the end-of-chapter coordinator due to concurrent `ch10` workers, and live Redis/Valkey multi-process contention was verified via `_YieldingAtomicKVStore` doubles over `MemoryStore` rather than external Redis/Valkey servers.
