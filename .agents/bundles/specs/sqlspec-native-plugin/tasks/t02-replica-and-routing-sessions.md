---
type: Task
id: sqlspec-native-plugin:t02
chapter_id: null
title: Replica and routing session providers with shared finalization
description: Add per-config replica session, replica connection, and opt-in routing session DI keys to the native SQLSpecPlugin, finalized by the existing per-binding hooks through a secondary bucket that costs one emptiness check when unused.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: [sqlspec-native-plugin:t01]
read_set:
  - .agents/bundles/specs/sqlspec-native-plugin/spec.md
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/vertebra/extensions/sqlspec/plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - .venv/lib/python3.12/site-packages/sqlspec/config.py
  - .venv/lib/python3.12/site-packages/sqlspec/driver/_routing.py
files:
  - src/py/vertebra/extensions/sqlspec/native.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
estimated_loc: 320
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: native-binding
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_resolve_binding
    title: "Per-config key and policy resolution"
  - id: native-session-provider
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_session_provider
    title: "Request-scoped primary session provider"
  - id: native-before-send
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_before_send_hook
    title: "before_send and on_direct_submit finalization"
  - id: native-after-exception
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_after_exception_hook
    title: "after_exception rollback"
  - id: native-plugin
    resource: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
    title: "Plugin buckets, startup, and shutdown"
  - id: proxy-base
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::_BaseProxyConfig
    title: "Proxy replica and routing session delegation"
  - id: upstream-litestar-plugin
    resource: https://github.com/litestar-org/sqlspec/blob/main/sqlspec/extensions/litestar/plugin.py
    title: "Upstream replica and routing key defaults"
tags: [sqlspec, di, read-replicas, transactions, tdd]
---

# t02 — Replica and routing session providers with shared finalization

## Objective & Scope Boundary

Implement R3 through R9 from the spec.
Each DI-enabled binding registers `replica_session_key` and `replica_connection_key`.
A binding that sets `routing_session_key` also registers a routing session.
All new handles finalize through the existing per-binding hooks and at shutdown.

In scope: `_ConfigBinding` and `_ActiveSessionHandle` fields (spec section 2), key resolution and uniqueness, the replica and routing providers, the secondary bucket, and hook and shutdown changes.
Out of scope: routing middleware, replica pool keys, type keys for replica or routing sessions, and proxy driver-type reporting.

## Bounded Read Manifest

- `native.py`: `_ConfigBinding`, `_ActiveSessionHandle`, `SQLSpecPlugin.__init__` / `on_app_init` / `_shutdown` [^native-plugin], `_resolve_binding` [^native-binding], `_validate_multi_config`, `_make_session_provider` [^native-session-provider], `_make_connection_provider`, `_make_before_send_hook` [^native-before-send], `_make_after_exception_hook` [^native-after-exception], `_finalize_async_handle`, `_finalize_sync_handle`.
- `plugin.py`: `_BaseProxyConfig.provide_replica_session` and `provide_routing_session` [^proxy-base] (read only).
- Upstream `sqlspec/config.py`: `provide_replica_session`, `provide_routing_session`, `_provide_read` (primary fallback), `supports_read_routing`.
- Upstream `sqlspec/driver/_routing.py`: `AsyncRoutingSession` / `SyncRoutingSession` context, `commit`, `rollback`.
- Upstream Litestar plugin `_extract_extension_settings` key defaults [^upstream-litestar-plugin].

## Symbol & Signature Contracts

Field additions follow spec section 2 exactly: `_ConfigBinding.replica_session_key`, `replica_connection_key`, `routing_session_key`, the `dependency_keys` property, and `_ActiveSessionHandle.transactional` / `follows_commit_mode`.

New private factories in `native.py`:

```python
def _make_replica_session_provider(
    binding: _ConfigBinding,
    *,
    secondary_sessions: dict[int, list[_ActiveSessionHandle]],
    lock: threading.Lock,
) -> Provider:
    """Create a request-scoped replica session provider that never commits or rolls back.

    Args:
        binding: Resolved binding for one config.
        secondary_sessions: Per-binding bucket of replica and routing handles keyed by request id.
        lock: Plugin lock guarding every bucket.

    Returns:
        A ``Provider`` keyed by ``binding.replica_session_key`` at request scope.
    """


def _make_routing_session_provider(
    binding: _ConfigBinding,
    *,
    secondary_sessions: dict[int, list[_ActiveSessionHandle]],
    lock: threading.Lock,
) -> Provider:
    """Create a request-scoped routing session provider that follows the binding's commit policy.

    Args:
        binding: Resolved binding with a non-null ``routing_session_key``.
        secondary_sessions: Per-binding bucket of replica and routing handles keyed by request id.
        lock: Plugin lock guarding every bucket.

    Returns:
        A ``Provider`` keyed by ``binding.routing_session_key`` at request scope.
    """
```

- Key defaults, read from the merged `litestar` then `vertebra` extension mapping: `replica_session_key` is `"db_replica_session"` when `session_key == "db_session"`, else `f"{session_key}_replica"`. `replica_connection_key` follows the same rule from `connection_key`. `routing_session_key` defaults to `None`.
- `_validate_multi_config` checks that the union of every binding's `dependency_keys` has no duplicates, including duplicates inside one binding. The error names the clashing key.
- The replica connection provider reuses `_make_connection_provider` logic: it depends on `replica_session_key` and returns `session.connection`. Generalize `_make_connection_provider` with a `session_key` / `connection_key` pair rather than copying it.
- Provider shape mirrors `_make_session_provider`: async or sync generator, optional `request: Request | None = None` seed, `__name__ = f"provide_{key}"`, `sync_to_thread=False` for sync.
- Replica handles: `transactional=False`, `follows_commit_mode=False`. Routing handles: `transactional=binding.supports_transactions`, `follows_commit_mode=True`. Primary handles: `transactional=binding.supports_transactions`, `follows_commit_mode=True`.
- `_finalize_async_handle` and `_finalize_sync_handle` read `handle.transactional` instead of a `supports_transactions` argument. Callers pass `should_commit=handle.follows_commit_mode and binding.should_commit(status)`.
- `SQLSpecPlugin.__init__` creates `self._secondary_sessions` with one empty dict per binding. Add it to `__slots__`.
- Hooks keep one closure per binding. `before_send`, `on_direct_submit`, and `after_exception` each pop the primary handle, then check `if secondary_sessions:` without the lock whether or not a primary handle was found. Only when non-empty does the hook pop `secondary_sessions.pop(req_id, None)` under the lock.
- Today each hook returns as soon as the primary pop yields `None`. That early return moves after the secondary check: the hook returns early only when both pops yield nothing. A read-only request that resolves only `db_replica_session` or the routing session must still finalize it at response time.
- Finalization order per request: secondary handles in reverse acquisition order, then the primary handle.
- `_shutdown` drains both buckets per binding, finalizing with `should_commit=False` and logging failures, before closing pools.

## Edge Cases & Error Semantics

| Case | Required behaviour |
| --- | --- |
| Request resolves only the replica or routing session | No primary handle exists; the hook still drains the secondary bucket and finalizes the handle |
| Replica session in a request that returns 200 | `ctx.__aexit__(None, None, None)` only; no `commit()` or `rollback()` call |
| Handler raises after resolving a replica session | `after_exception` exits it with the exception's `exc_info`; still no `rollback()` |
| Routing session, 200, `commit_mode="autocommit"` | `commit()` then exit |
| Routing session, 500 from handler return value | `rollback()` then exit |
| Routing session, `commit_mode="manual"` | `rollback()` then exit, as the primary session does today |
| Routing commit raises | `rollback()` attempted, exit with the commit error, other handles still finalize, commit error re-raised |
| Two handles fail in one request | Both finalize; the first error is re-raised |
| `routing_session_key` equals `session_key` | `ImproperConfigurationError` in `__init__` |
| `extension_config["vertebra"]["replica_session_key"]` overrides the `litestar` value | The `vertebra` value wins |
| `disable_di=True` | No replica or routing providers; no secondary bucket use |
| `ReplicaUnavailableError` from `provide_replica_session()` | Propagates from the provider before a handle is tracked |
| Non-HTTP `DIContext` without a `Request` seed | Generator-mode finalization on scope exit, with the same commit rules |
| Direct submit | `on_direct_submit` finalizes secondary handles with the submitted status code |
| Shutdown with lingering secondary handles | Exited with `should_commit=False`; failures logged at warning level |

## Public-Seam Test Blueprint

Add tests to `test_native_sqlspec_plugin.py` through `Vertebra`, `AsyncTestClient` / `SyncTestClient`, and `DIContext`. Use real SQLite configs; use the file's existing failing-session config doubles only where the test needs a commit or exit failure.

| Test | Setup | Assertion |
| --- | --- | --- |
| `test_replica_session_reads_without_commit_or_rollback` | File-backed `SQLiteAsyncConfig(path=tmp_path / "app.db", replicas=True)` | Handler writes via `db_session` and reads via `db_replica_session`; 200; write persists. A recording config double shows the replica context exited once with no `commit()` / `rollback()` |
| `test_replica_only_request_finalizes_secondary_handle` | Handler takes only `db_replica_session` (no primary session); parametrize over the response path and the direct-submit path | 200; `plugin._secondary_sessions[idx]` is empty after the response, inspected the way existing tests inspect `plugin._active_sessions`; the replica context exited once |
| `test_replica_connection_key_exposes_replica_session_connection` | Same config | `db_replica_connection` resolves to the replica session's `connection` |
| `test_replica_keys_follow_session_key_naming` | `bind_key="analytics"` plus a default binding | Keys `analytics_session_replica`, `analytics_connection_replica`, `db_replica_session`, `db_replica_connection` exist in `app_config.dependencies` |
| `test_routing_session_commits_and_rolls_back_with_commit_mode` | `extension_config={"vertebra": {"routing_session_key": "db_routing"}}` | 200 persists the routing write; a raising handler leaves no row |
| `test_dependency_key_clash_raises_at_construction` | Parametrize: routing key equal to session key; two configs with equal replica keys | `ImproperConfigurationError` matching the key name |
| `test_secondary_handle_failure_still_finalizes_primary` | Routing session whose commit raises, plus a primary session | Primary session is finalized and the commit error surfaces |
| `test_non_http_dicontext_replica_and_routing_lifecycle` | `DIContext` without a request seed | Replica exits without commit; routing commits on clean exit |
| `test_shutdown_drains_lingering_secondary_sessions` | Resolve a routing session in a request scope left open | After `app.shutdown()`, all buckets are empty |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/native.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] Every DI-enabled config registers replica session and replica connection keys with upstream-compatible defaults.
- [ ] `routing_session_key` registers a routing session that follows `commit_mode`.
- [ ] Replica sessions never receive `commit()` or `rollback()`.
- [ ] The number of `before_send` and `after_exception` hooks stays one per DI-enabled binding.
- [ ] A request that resolves no replica or routing session does no bucket work beyond today's primary pop and one emptiness check.
- [ ] A request that resolves only a replica or routing session finalizes it at response time; no handle stays in a bucket until shutdown.
- [ ] Every handle finalizes exactly once, and the first finalization error propagates.
- [ ] Existing native plugin tests pass.

## Notes & Discoveries

- Vertebra adapter configs report `supports_read_routing=True` even without replicas. Upstream `provide_replica_session()` falls back to the primary, so registering replica keys for every config is safe.
- Upstream `create_pool()` / `close_pool()` already manage replica pools, so `_startup` and `_shutdown` need no pool changes.

[^native-binding]: repo:src/py/vertebra/extensions/sqlspec/native.py::_resolve_binding
[^native-session-provider]: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_session_provider
[^native-before-send]: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_before_send_hook
[^native-after-exception]: repo:src/py/vertebra/extensions/sqlspec/native.py::_make_after_exception_hook
[^native-plugin]: repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin
[^proxy-base]: repo:src/py/vertebra/extensions/sqlspec/plugin.py::_BaseProxyConfig
[^upstream-litestar-plugin]: https://github.com/litestar-org/sqlspec/blob/main/sqlspec/extensions/litestar/plugin.py
