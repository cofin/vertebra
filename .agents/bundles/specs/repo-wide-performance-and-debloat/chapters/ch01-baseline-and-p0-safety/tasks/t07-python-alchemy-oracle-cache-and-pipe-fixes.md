---
type: Task
id: "ch01:t07"
chapter_id: ch01-baseline-and-p0-safety
title: "Fix Alchemy cleanup, Django Oracle fetch=0, cache -2 TTL, and subprocess PIPE deadlocks"
description: "Add finally session cleanup in AlchemyPlugin, fix Django Oracle limit_offset_sql when fetch == 0, return None for PTTL -2 in _SyncRespBackend, and drain Vite/SSR subprocess stdout/stderr pipes."
status: stable
state: pending
priority: P0
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/py/vertebra/extensions/alchemy/native.py
  - src/py/vertebra/extensions/django/db/backends/oracle/base.py
  - src/py/vertebra/cache/backends.py
  - src/py/vertebra/build/_vite.py
  - src/py/vertebra/framework/frontend/ssr/__init__.py
files:
  - src/py/vertebra/extensions/alchemy/native.py
  - src/py/vertebra/extensions/django/db/backends/oracle/base.py
  - src/py/vertebra/cache/backends.py
  - src/py/vertebra/build/_vite.py
  - src/py/vertebra/framework/frontend/ssr/__init__.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py
  - src/py/tests/unit/extensions/django/test_orm.py
  - src/py/tests/unit/cache/test_cache.py
  - src/py/tests/unit/build/test_sidecar_runtime.py
  - src/py/tests/unit/framework/test_vite.py
  - src/py/tests/unit/framework/test_ssr_sidecar_pipes.py
estimated_loc: 220
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch01-spec
    resource: ../spec.md
    title: "Chapter 01 specification"
  - id: py-alchemy
    resource: repo:src/py/vertebra/extensions/alchemy/native.py::_make_session_provider
    title: "AlchemyPlugin request session generator missing finally cleanup"
  - id: py-django-ora
    resource: repo:src/py/vertebra/extensions/django/db/backends/oracle/base.py
    title: "Django Oracle limit_offset_sql falsy fetch == 0 bug"
  - id: py-cache
    resource: repo:src/py/vertebra/cache/backends.py::_SyncRespBackend
    title: "Sync RESP backend turning PTTL -2 into immortal L1 TTL None"
  - id: py-vite
    resource: repo:src/py/vertebra/build/_vite.py
    title: "Vite subprocess stdout=PIPE without continuous reader"
  - id: py-ssr
    resource: repo:src/py/vertebra/framework/frontend/ssr/__init__.py
    title: "SSR sidecar stdout/stderr PIPE without drain threads"
tags:
  - python
  - alchemy
  - django
  - cache
  - subprocess
  - safety
---

# Fix Alchemy cleanup, Django Oracle fetch=0, cache -2 TTL, and subprocess PIPE deadlocks

## Objective & Scope Boundary

Fix four P0 Python resource-leak, data-correctness, and subprocess-deadlock bugs across `AlchemyPlugin`, Django Oracle backend, `_SyncRespBackend`, and the Vite/SSR subprocess managers[^ch01-spec]. Do not migrate `AlchemyPlugin` to ADR-011 teardown or pipeline async `get_many` here (reserved for `ch06` and `ch07`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/native.py` — `_make_session_provider`, `_provide_async_session`, and `_provide_sync_session`[^py-alchemy].
- `src/py/vertebra/extensions/django/db/backends/oracle/base.py` — `DatabaseOperations.limit_offset_sql`[^py-django-ora].
- `src/py/vertebra/cache/backends.py` — `_BaseRespBackend._remaining_pttl`, `_SyncRespBackend.get_with_ttl`, and `_AsyncRespBackend.get_with_ttl`[^py-cache].
- `src/py/vertebra/build/_vite.py` — `Popen` `stdout=subprocess.PIPE` and `_stderr_thread`[^py-vite].
- `src/py/vertebra/framework/frontend/ssr/__init__.py` — `_BaseSidecarSSRClient._start` `stdout=subprocess.PIPE, stderr=subprocess.PIPE`[^py-ssr].

## Contracts & Edge Cases

1. **`AlchemyPlugin` `finally:` session cleanup (`src/py/vertebra/extensions/alchemy/native.py::_make_session_provider`)**:
   - In both `_provide_async_session` and `_provide_sync_session`, add a `finally:` block when `request is not None`: pop `active_sessions.pop(req_id, None)` under `lock`, and if the session is still present (meaning `after_response` never finalized it due to disconnect, early generator close, or bypassed hook), call `finalize_async_session`/`finalize_sync_session(tracked, should_commit=False, logger=logger, close=True)`[^py-alchemy].
   - When `after_response` already popped and finalized the session on normal HTTP completion, `active_sessions.pop(req_id, None)` returns `None` so `finally:` is a no-op (zero double-commit or double-close).
2. **Django Oracle `fetch == 0` (`src/py/vertebra/extensions/django/db/backends/oracle/base.py::DatabaseOperations.limit_offset_sql`)**:
   - Compute `fetch = max(0, high_mark - offset) if high_mark is not None else None`.
   - Emit `f"FETCH FIRST {fetch} ROWS ONLY"` whenever `fetch is not None` (not `if fetch`), so `limit_offset_sql(0, 0)` returns `"FETCH FIRST 0 ROWS ONLY"` and `limit_offset_sql(5, 5)` returns `"OFFSET 5 ROWS FETCH FIRST 0 ROWS ONLY"` instead of returning the entire table[^py-django-ora].
3. **`_SyncRespBackend.get_with_ttl` `-2` sentinel (`src/py/vertebra/cache/backends.py::_SyncRespBackend.get_with_ttl`)**:
   - Check `pttl_ms = self._driver.pttl(dkey)`; when `pttl_ms == -2` (key expired or evicted between `GET` and `PTTL`), return `None` (matching `_AsyncRespBackend.get_with_ttl`) rather than `(raw, None)`[^py-cache].
   - Preserve `(raw, None)` for `pttl_ms == -1` (key exists with no expiration) and `(raw, pttl_ms / 1000.0)` for `pttl_ms > 0`.
4. **Vite & SSR sidecar `stdout=PIPE` / `stderr=PIPE` deadlocks (`src/py/vertebra/build/_vite.py`, `src/py/vertebra/framework/frontend/ssr/__init__.py::_BaseSidecarSSRClient._start`)**:
   - In `build/_vite.py`, whenever `stdout=subprocess.PIPE` is passed (`self._base is None`), spawn a daemon drain thread (`vertebra-vite-stdout`) that continuously consumes `self._process.stdout` into a bounded ring (capturing startup URL lines and continuing until EOF) and join/close it in `stop()`[^py-vite].
   - In `framework/frontend/ssr/__init__.py`, spawn daemon drain threads for both `stdout` and `stderr` (storing bounded tail lines for startup error diagnostics) or redirect unused pipes to `subprocess.DEVNULL`, and join/close pipes in `stop()`, preventing 64 KiB OS pipe-buffer stalls[^py-ssr].

## Test Matrix

| Defect / Area | Test File | Assertion |
|---|---|---|
| `AlchemyPlugin` unfinalized request exit | `src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py` | Closing sync or async session provider generator without invoking `after_response` pops `active_sessions[req_id]` and rolls back + closes the session; normal `after_response` path finalizes once. |
| Django Oracle `qs[:0]` | `src/py/tests/unit/extensions/django/test_orm.py` | `limit_offset_sql(0, 0)` returns `"FETCH FIRST 0 ROWS ONLY"`, `limit_offset_sql(10, 10)` returns `"OFFSET 10 ROWS FETCH FIRST 0 ROWS ONLY"`, and `limit_offset_sql(0, None)` returns `""`. |
| `_SyncRespBackend` `PTTL == -2` | `src/py/tests/unit/cache/test_cache.py` | Fake sync driver returning `get() -> b"val"` and `pttl() -> -2` makes `get_with_ttl` return `None` (never populating an immortal L1 entry); `pttl() -> -1` returns `(b"val", None)`. |
| Vite & SSR >64 KiB pipe output | `test_sidecar_runtime.py`, `test_vite.py`, `test_ssr_sidecar_pipes.py` | Subprocess writing `> 128 KiB` to `stdout` and `stderr` completes cleanly without hanging; `stop()` terminates process and joins drain threads. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/alchemy/native.py src/py/vertebra/extensions/django/db/backends/oracle/base.py src/py/vertebra/cache/backends.py src/py/vertebra/build/_vite.py src/py/vertebra/framework/frontend/ssr/__init__.py
uv run --no-sync mypy src/py/vertebra/extensions/alchemy/native.py src/py/vertebra/extensions/django/db/backends/oracle/base.py src/py/vertebra/cache/backends.py src/py/vertebra/build/_vite.py src/py/vertebra/framework/frontend/ssr/__init__.py
uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py src/py/tests/unit/extensions/django/test_orm.py src/py/tests/unit/cache/test_cache.py src/py/tests/unit/build/test_sidecar_runtime.py src/py/tests/unit/framework/test_vite.py src/py/tests/unit/framework/test_ssr_sidecar_pipes.py -q --tb=short
```

## Acceptance Criteria

- [ ] Both sync and async `AlchemyPlugin` request providers guarantee session removal and closure in `finally:`.
- [ ] Django Oracle `limit_offset_sql` handles `fetch == 0` accurately without returning unbounded rows.
- [ ] `_SyncRespBackend.get_with_ttl` returns `None` when `PTTL == -2` and preserves `(raw, None)` for `-1`.
- [ ] Vite and SSR sidecar managers drain `stdout`/`stderr` pipes continuously without deadlocking past 64 KiB.

[^ch01-spec]: `../spec.md`
[^py-alchemy]: `src/py/vertebra/extensions/alchemy/native.py::_make_session_provider`
[^py-django-ora]: `src/py/vertebra/extensions/django/db/backends/oracle/base.py`
[^py-cache]: `src/py/vertebra/cache/backends.py::_SyncRespBackend`
[^py-vite]: `src/py/vertebra/build/_vite.py`
[^py-ssr]: `src/py/vertebra/framework/frontend/ssr/__init__.py`
