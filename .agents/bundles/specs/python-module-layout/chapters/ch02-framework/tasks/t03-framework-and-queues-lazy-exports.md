---
type: Task
id: "ch02:t03"
chapter_id: ch02-framework
title: "Update lazy-export tables in vertebra, framework, and queues"
description: "Align lazy_exports _EXPORT_MAP, __lazy_modules__, and TYPE_CHECKING imports in vertebra/__init__.py, vertebra/framework/__init__.py, and vertebra/framework/queues/__init__.py with the reorganized framework subpackages."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02:t02"
read_set:
  - "src/py/vertebra/__init__.py:18-110"
  - "src/py/vertebra/__init__.py:423-509"
  - "src/py/vertebra/framework/__init__.py:7-178"
  - "src/py/vertebra/framework/__init__.py:328-512"
  - "src/py/vertebra/framework/queues/__init__.py:1-110"
  - "src/py/vertebra/framework/queues/__init__.py:194-277"
files:
  - src/py/vertebra/__init__.py
  - src/py/vertebra/framework/__init__.py
  - src/py/vertebra/framework/queues/__init__.py
tests: []
estimated_loc: 140
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ed33e760
sources:
  - id: ch02-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch02-framework/spec.md"
    title: "Chapter 02 framework reorganization specification"
  - id: vertebra-init
    resource: "repo:src/py/vertebra/__init__.py"
    title: "Top-level vertebra lazy attribute resolver"
  - id: framework-init
    resource: "repo:src/py/vertebra/framework/__init__.py"
    title: "Framework root lazy-export table"
  - id: queues-init
    resource: "repo:src/py/vertebra/framework/queues/__init__.py"
    title: "Queues root lazy-export table"
tags:
  - python-layout
  - lazy-exports
  - framework
completed_at: 2026-12-15T04:04:28Z
blocked_reason: null
---

# `ch02:t03` — Update lazy-export tables in `vertebra`, `framework`, and `queues`

## Objective & Scope Boundary

Verify and fix all `TYPE_CHECKING` imports, `__lazy_modules__` lists, and `_EXPORT_MAP` / `__getattr__` lookups in `src/py/vertebra/__init__.py`[^vertebra-init], `src/py/vertebra/framework/__init__.py`[^framework-init], and `src/py/vertebra/framework/queues/__init__.py`[^queues-init] after `ch02:t01` and `ch02:t02` moves. Preserve every existing public export name at `vertebra`, `vertebra.framework`, and `vertebra.framework.queues`.

## Bounded Read Manifest

- `src/py/vertebra/__init__.py:18-110` and `src/py/vertebra/__init__.py:423-509` — `TYPE_CHECKING` imports and lazy `__getattr__` branches importing from `vertebra.framework` (`_cache`, `_config`, `_exceptions`, `_plugins`, `_router`, `_websocket`, `procedures`).
- `src/py/vertebra/framework/__init__.py:7-178` and `src/py/vertebra/framework/__init__.py:328-512` — `TYPE_CHECKING` imports, `__lazy_modules__`, and `_EXPORT_MAP`.
- `src/py/vertebra/framework/queues/__init__.py:1-110` and `src/py/vertebra/framework/queues/__init__.py:194-277` — `TYPE_CHECKING` imports and `_EXPORT_MAP` for queue backends, RESP clients, and identity helpers.

## Contracts & Edge Cases

- **`src/py/vertebra/__init__.py`**[^vertebra-init]:
  - Update `__getattr__` branches to import directly from the moved modules: `vertebra.framework.routing` (`response_cache`, `router`, `websocket`, `procedures`) and `vertebra.framework` (`config`, `exceptions`, `plugins`), keeping `__all__` and exported symbol names intact.
- **`src/py/vertebra/framework/__init__.py`**[^framework-init]:
  - Update `TYPE_CHECKING` imports, `__lazy_modules__`, and `_EXPORT_MAP` entries for `_cache` -> `routing.response_cache`, `_config` -> `config`, `_exceptions` -> `exceptions`, `_plugins` -> `plugins`, `_router` -> `routing.router`, `_websocket` -> `routing.websocket`, `procedures` -> `routing.procedures`, `htmx`/`inertia`/`ssr`/`static`/`vite` -> `frontend.*`, and `channels`/`live`/`realtime_auth` -> `realtime.{channels,live,auth}`.
  - Keep root submodule exports (`"channels": ("vertebra.framework.realtime.channels", "")`, `"htmx": ("vertebra.framework.frontend.htmx", "")`, `"inertia": ("vertebra.framework.frontend.inertia", "")`, `"live": ("vertebra.framework.realtime.live", "")`, `"procedures": ("vertebra.framework.routing.procedures", "")`, `"realtime_auth": ("vertebra.framework.realtime.auth", "")`, `"ssr": ("vertebra.framework.frontend.ssr", "")`, `"static": ("vertebra.framework.frontend.static", "")`, `"vite": ("vertebra.framework.frontend.vite", "")`) in `__all__` and `_EXPORT_MAP`, and update `TYPE_CHECKING` with `as` aliases (`from vertebra.framework.realtime import auth as realtime_auth`, etc.) so static type checkers agree with runtime `__getattr__`.
  - Keep `vertebra.framework._welcome` unchanged in `_EXPORT_MAP` and `__lazy_modules__`.
- **`src/py/vertebra/framework/queues/__init__.py`**[^queues-init]:
  - Point `SharedQueueBackend` to `vertebra.framework.queues.backends.core`, engine backends (`memory`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `valkey`) to `vertebra.framework.queues.backends.<engine>`, `AsyncRESPStreamClient`/`SyncRESPStreamClient` to `vertebra.framework.queues.backends.resp`, and `DEFAULT_MAX_IDENTITY_BYTES`/`arguments_identity`/`task_identity` to `vertebra.framework.queues.identity`.
  - Keep `queues._asgi` unchanged in `TYPE_CHECKING` and `_EXPORT_MAP`.

## Test Matrix

- Verify `vertebra`, `vertebra.framework`, and `vertebra.framework.queues` resolve every symbol in `__all__` lazily without `ImportError` or `AttributeError` and pass Ruff + strict Mypy.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/__init__.py src/py/vertebra/framework/__init__.py src/py/vertebra/framework/queues/__init__.py
uv run --no-sync mypy src/py/vertebra/__init__.py src/py/vertebra/framework/__init__.py src/py/vertebra/framework/queues/__init__.py
```

## Acceptance Criteria

- All symbols in `vertebra.__all__`, `vertebra.framework.__all__`, and `vertebra.framework.queues.__all__` resolve to their exact original objects via `getattr`.
- `TYPE_CHECKING` imports in all three `__init__.py` files match `_EXPORT_MAP` targets without unused-import or missing-module errors under Ruff and Mypy.
