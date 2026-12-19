---
type: Task
id: "ch05:t10"
chapter_id: ch05-sqlspec-and-python-db
title: "Optimize RESP drivers: remove per-command closures and Protocol checks, fix attach_broker and _apply_token lock"
description: "Eliminate per-command lambda closures and @runtime_checkable DatabaseTokenProvider checks across db/driver/resp.py, redis/driver.py, and valkey/driver.py, cache _resolve_resp_native, fix attach_broker _broker_kind bug, and lock _apply_token (net ~-320 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/db/driver/resp.py
  - src/py/vertebra/db/adapters/redis/driver.py
  - src/py/vertebra/db/adapters/valkey/driver.py
files:
  - src/py/vertebra/db/driver/resp.py
  - src/py/vertebra/db/adapters/redis/driver.py
  - src/py/vertebra/db/adapters/valkey/driver.py
tests:
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
estimated_loc: 450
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
    title: "Chapter 05 specification and Requirement R5.10"
  - id: db-resp
    resource: repo:src/py/vertebra/db/driver/resp.py
    title: "RESP driver base closures, _resolve_resp_native, attach_broker, and _apply_token"
  - id: db-redis
    resource: repo:src/py/vertebra/db/adapters/redis/driver.py
    title: "Redis driver per-command lambda wrappers"
  - id: db-valkey
    resource: repo:src/py/vertebra/db/adapters/valkey/driver.py
    title: "Valkey driver per-command lambda wrappers"
tags:
  - performance
  - database
  - resp
  - redis
  - valkey
---

# Optimize RESP Drivers, Broker Classification, and Locking

## Objective & Scope Boundary

Eliminate per-command `lambda` allocations and `@runtime_checkable` `DatabaseTokenProvider` checks on every Redis/Valkey operation, cache native module resolution in `_resolve_resp_native`, fix the `attach_broker` `_broker_kind` classification bug, and serialize concurrent `_apply_token` client swaps[^ch-spec][^db-resp].

Changes stay strictly inside `db/driver/resp.py`, `db/adapters/redis/driver.py`, and `db/adapters/valkey/driver.py`. Do not modify `resp_notify.py`, `resp_queue.py`, or `cache/backends.py`.

## Bounded Read Manifest

- `../spec.md` — Requirement R5.10 and free-threaded safety invariants[^ch-spec].
- `src/py/vertebra/db/driver/resp.py` — Inspect `BaseRESPConfig.effective_database_token_provider`, `_resolve_resp_native`, `_RESPDriverBase.attach_broker`, `_SyncRESPDriverBase._apply_token`, and `_AsyncRESPDriverBase._apply_token`[^db-resp].
- `src/py/vertebra/db/adapters/redis/driver.py` & `valkey/driver.py` — Inspect per-command `_run_with_client(lambda client: ...)` wrappers[^db-redis][^db-valkey].

## Contracts & Edge Cases

- **Zero per-command closures & `@runtime_checkable` checks**:
  - Replace runtime `isinstance(provider, DatabaseTokenProvider)` checks inside `effective_database_token_provider` (called on every command!) with lightweight attribute checks (`callable(getattr(provider, "resolve_sync", None))` / `resolve_async`) AND cache `self._token_provider = resolved.effective_database_token_provider` on `_RESPDriverBase.__init__` (updating it whenever `discover_sentinel_master` replaces `self.config`)[^db-resp].
  - On all hot command methods (`get`, `set`, `pttl`, `flushdb`, `scan`, `publish`, `delete`, `unlink`, `eval`, `execute_command`, `spublish`, `hexpire*`, `httl`, `hpttl`, `hpersist`) in `resp.py`, `redis/driver.py`, and `valkey/driver.py`, check `if self._token_provider is None: return self._client.<method>(...)` (or `await self._client.<method>(...)`) directly without allocating a `lambda` closure or entering `_run_with_client`[^db-resp][^db-redis][^db-valkey]. When `_token_provider` is configured, invoke a non-closure method-name/callable retry helper (`_call_with_retry(method_name, *args, **kwargs)`).
- **Cache `_resolve_resp_native` (`src/py/vertebra/db/driver/resp.py::_resolve_resp_native`)**: Cache resolved `(module_name, module)` per `native_module` key (only caching non-`None` imports; never caching missing modules if a test patches `sys.modules` or `import_optional` — invalidate if `sys.modules.get(name) is not cached_mod`) so `crc16_xmodem`, `hash_slot`, and `parse_cluster_redirect` skip repeated `import_optional` lookups[^db-resp].
- **Fix `attach_broker` `_broker_kind` bug (`src/py/vertebra/db/driver/resp.py::_RESPDriverBase.attach_broker`)**: Update `attach_broker(self, broker)` to set BOTH `self._broker = broker` AND `self._broker_kind = self._classify_driver_broker(broker)` so leases attached after `__init__` classify and acquire correctly instead of staying `_BROKER_NONE`[^db-resp].
- **Lock `_apply_token` (`src/py/vertebra/db/driver/resp.py::_SyncRESPDriverBase._apply_token` & `_AsyncRESPDriverBase._apply_token`)**: Guard `_apply_token` / `_ensure_token` on `_SyncRESPDriverBase` with a per-driver `threading.Lock` and on `_AsyncRESPDriverBase` with a lazy per-loop `asyncio.Lock` (re-checking `token == self._client_token` under the lock) so concurrent token rotations never double-close or race `self._client` replacement on 3.14t or asyncio[^db-resp].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Direct command dispatch when `token_provider is None` | `redis_valkey/test_driver.py` | `get`/`set`/`pttl`/`delete`/`eval`/`publish` call `self._client` directly without `_run_with_client` closure overhead or `DatabaseTokenProvider` Protocol reflection |
| Token refresh & auth-retry concurrency | `redis_valkey/test_driver.py` | Concurrent sync threads and async tasks hitting auth rejection serialize `_apply_token` and perform a single client reconnect/swap |
| `attach_broker` post-construction classification | `redis_valkey/test_driver.py` | Calling `driver.attach_broker(broker)` updates `driver._broker_kind` to match `CommonDriverMixin._classify_driver_broker(broker)` and rejects invalid broker types |
| `_resolve_resp_native` caching & `hash_slot`/`parse_cluster_redirect` | `redis_valkey/test_resp3.py` | Cached lookup matches native module and respects monkeypatched modules |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/driver/resp.py src/py/vertebra/db/adapters/redis/driver.py src/py/vertebra/db/adapters/valkey/driver.py && \
uv run --no-sync mypy src/py/vertebra/db/driver/resp.py src/py/vertebra/db/adapters/redis/driver.py src/py/vertebra/db/adapters/valkey/driver.py && \
uv run --no-sync pytest src/py/tests/unit/db/adapters/redis_valkey/test_driver.py src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py -q --tb=short
```

## Acceptance Criteria

- [ ] Hot RESP commands bypass closures and `@runtime_checkable` checks when `self._token_provider is None`.
- [ ] `_resolve_resp_native` caches resolved native modules without breaking monkeypatch tests.
- [ ] `attach_broker` updates `self._broker_kind` via `_classify_driver_broker`.
- [ ] Sync and async `_apply_token` serialize concurrent client updates safely under threading and asyncio.
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0.

[^ch-spec]: `../spec.md`
[^db-resp]: `src/py/vertebra/db/driver/resp.py`
[^db-redis]: `src/py/vertebra/db/adapters/redis/driver.py`
[^db-valkey]: `src/py/vertebra/db/adapters/valkey/driver.py`
