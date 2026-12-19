---
type: Task
id: "ch06:t04"
chapter_id: ch06-python-extensions-cli-build
title: "Optimize Django fastpath, fix concurrency bugs, and replace four SQL scanners"
description: "Add static dict routing and single coercion in Django, cache tasks imports, fix channels/cache/db/models concurrency and leak bugs, and consolidate 4 hand-rolled SQL scanners (-1,800 to -2,200 LOC; excludes oracle/base.py)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch06:t01"
read_set:
  - src/py/vertebra/extensions/web/cache_codec.py
  - src/py/vertebra/extensions/web/sync_bridge.py
  - src/py/vertebra/extensions/web/wsgi_offload.py
  - src/py/vertebra/extensions/django/router.py
  - src/py/vertebra/extensions/django/fastpath.py
  - src/py/vertebra/extensions/django/tasks.py
  - src/py/vertebra/extensions/django/cache.py
  - src/py/vertebra/extensions/django/channels.py
  - src/py/vertebra/extensions/django/db/models.py
  - src/py/vertebra/extensions/django/db/backends/__init__.py
  - src/py/vertebra/extensions/django/db/backends/_cursor.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/base.py
  - src/py/vertebra/extensions/django/db/backends/spanner/base.py
  - src/py/vertebra/extensions/django/db/backends/mssql/base.py
files:
  - src/py/vertebra/extensions/django/router.py
  - src/py/vertebra/extensions/django/fastpath.py
  - src/py/vertebra/extensions/django/tasks.py
  - src/py/vertebra/extensions/django/cache.py
  - src/py/vertebra/extensions/django/channels.py
  - src/py/vertebra/extensions/django/offload.py
  - src/py/vertebra/extensions/django/db/models.py
  - src/py/vertebra/extensions/django/db/backends/__init__.py
  - src/py/vertebra/extensions/django/db/backends/_cursor.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/base.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/introspection.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/operations.py
  - src/py/vertebra/extensions/django/db/backends/bigquery/schema.py
  - src/py/vertebra/extensions/django/db/backends/duckdb/base.py
  - src/py/vertebra/extensions/django/db/backends/duckdb/introspection.py
  - src/py/vertebra/extensions/django/db/backends/duckdb/operations.py
  - src/py/vertebra/extensions/django/db/backends/mssql/base.py
  - src/py/vertebra/extensions/django/db/backends/mssql/introspection.py
  - src/py/vertebra/extensions/django/db/backends/mssql/operations.py
  - src/py/vertebra/extensions/django/db/backends/mssql/schema.py
  - src/py/vertebra/extensions/django/db/backends/spanner/base.py
  - src/py/vertebra/extensions/django/db/backends/spanner/introspection.py
  - src/py/vertebra/extensions/django/db/backends/spanner/operations.py
  - src/py/vertebra/extensions/django/db/backends/spanner/schema.py
  - src/py/vertebra/extensions/django/db/backends/mysql/base.py
  - src/py/vertebra/extensions/django/db/backends/postgresql/base.py
tests:
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/django/test_cache.py
  - src/py/tests/unit/extensions/django/test_tasks.py
  - src/py/tests/unit/extensions/django/test_orm.py
  - src/py/tests/unit/extensions/django/test_bigquery_backend.py
  - src/py/tests/unit/extensions/django/test_duckdb_backend.py
  - src/py/tests/unit/extensions/django/test_mssql_backend.py
  - src/py/tests/unit/extensions/django/test_spanner_backend.py
estimated_loc: 740
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: django-router
    resource: repo:src/py/vertebra/extensions/django/router.py
    title: "Django CompiledRouter O(N) regex scan and discarded coercion"
  - id: django-fastpath
    resource: repo:src/py/vertebra/extensions/django/fastpath.py
    title: "Django fastpath second path-param coercion"
  - id: django-tasks
    resource: repo:src/py/vertebra/extensions/django/tasks.py
    title: "Django tasks per-call ensure_module and ThreadPoolExecutor"
  - id: django-cache
    resource: repo:src/py/vertebra/extensions/django/cache.py
    title: "Django CacheBackend incr/aincr TOCTOU race"
  - id: django-channels
    resource: repo:src/py/vertebra/extensions/django/channels.py
    title: "Django ChannelLayer capacity TOCTOU and unbounded _channels leak"
  - id: django-models
    resource: repo:src/py/vertebra/extensions/django/db/models.py
    title: "ArrowModel shared ArrowManager._records list across subclasses"
  - id: django-backends
    resource: repo:src/py/vertebra/extensions/django/db/backends/__init__.py
    title: "DatabaseWrapperMixin lease overwrite, schema_editor mutation, and translate_format_placeholders"
tags:
  - django
  - fastpath
  - concurrency
  - sql-scanner
  - debloat
---

# ch06:t04 — Django Fastpath, Concurrency & Scanners

## Objective & Scope Boundary

Accelerate Django routing, fastpath dispatch, and task execution, fix verified concurrency and state-corruption bugs in `channels.py`, `cache.py`, `db/models.py`, and `db/backends/__init__.py`, and replace 4 hand-rolled SQL placeholder scanners while cutting `1,800-2,200` LOC across `extensions/django/`[^ch06-spec]. Do NOT edit `src/py/vertebra/extensions/django/db/backends/oracle/base.py` (owned by `ch01`).

## Bounded Read Manifest

- Shared primitives from `ch06:t01`: `src/py/vertebra/extensions/web/{cache_codec,sync_bridge,wsgi_offload}.py`
- Django modules listed in `files:` under `src/py/vertebra/extensions/django/`.

## Contracts & Edge Cases

1. **Static dict fast-path & single coercion (`src/py/vertebra/extensions/django/{router,fastpath}.py`)**:
   - In `CompiledRouter`, index unshadowed static routes (zero `param_converters`, non-regex exact paths not preceded by a dynamic pattern) in `_static_by_method: dict[str, dict[str, int]]` for O(1) lookup[^django-router].
   - Coerce matched path parameters once inside `CompiledRouter.match_route` (or expose coerced params on match) so `src/py/vertebra/extensions/django/fastpath.py` does not re-coerce already-validated values[^django-fastpath].
2. **Cached module load & sync bridge (`src/py/vertebra/extensions/django/tasks.py`)**: Cache `_ensure_django_tasks()` once under lock instead of calling `ensure_module` three times per task call, and replace per-call `ThreadPoolExecutor(max_workers=1)` in `run_next()` with `src/py/vertebra/extensions/web/sync_bridge.py::run_coro_sync`[^django-tasks].
3. **Cache codec & atomic `incr`/`aincr` (`src/py/vertebra/extensions/django/cache.py`)**: Reuse `src/py/vertebra/extensions/web/cache_codec.py`; fix `incr()`/`aincr()` TOCTOU race by performing an atomic existence-checked increment (or rejecting missing keys without allowing `incr` to silently synthesize a missing counter when expired between `has()` and `incr()`)[^django-cache].
4. **Channels TOCTOU & slot leak (`src/py/vertebra/extensions/django/channels.py`)**: Enforce capacity atomically during delivery (avoid pre-check TOCTOU in `send`/`publish_sync` and silent drops on cross-loop `call_soon_threadsafe`) and prune idle expired slots from `self._channels` using `slot.last_active` + `self.expiry`[^django-channels].
5. **`ArrowModel` per-subclass manager (`src/py/vertebra/extensions/django/db/models.py`)**: Override `ArrowModel.__init_subclass__` (and clone inside `ArrowManager.contribute_to_class`) so every model subclass owns an independent `ArrowManager` and `_records` list instead of sharing one class-level list[^django-models].
6. **Backend wrapper safety & 4 SQL scanners (`src/py/vertebra/extensions/django/db/backends/`)**:
   - In `DatabaseWrapperMixin.acquire_lease`, use `cached_pid()` and release any previously held `self._active_lease` before overwriting it[^django-backends].
   - In `DatabaseWrapperMixin.schema_editor`, stop mutating `self.settings_dict` / `self.pooler_config` in place across threads; isolate direct-DDL settings on the editor context under lock[^django-backends].
   - Extend `translate_format_placeholders` in `src/py/vertebra/extensions/django/db/backends/__init__.py` to support BigQuery triple-quoted strings, MSSQL `[bracket]` identifiers, and 1-based `$1` Spangres indexing, then replace the 4 duplicated hand-rolled SQL scanners in `src/py/vertebra/extensions/django/db/backends/bigquery/base.py`, `src/py/vertebra/extensions/django/db/backends/spanner/base.py` (both GoogleSQL and Spangres), and `src/py/vertebra/extensions/django/db/backends/mssql/base.py`.
   - Consolidate shared introspection, operations, schema, and offload boilerplate across `bigquery`, `duckdb`, `mssql`, `spanner`, `mysql`, `postgresql`, and `offload.py` (`-1,800` to `-2,200` LOC total).

## Test Matrix

| Scenario | Assertion |
|---|---|
| `CompiledRouter` static route vs preceding dynamic route | O(1) dict hit for unshadowed static route; registration precedence preserved when dynamic precedes static |
| Parameterized Django fastpath view (`int`/`uuid` converter) | `coerce_path_param` runs once per request |
| Two `ArrowModel` subclasses calling `from_arrow()` | Subclass B `_records` never contains records loaded into Subclass A |
| `DatabaseWrapperMixin.acquire_lease()` called twice | First lease is released before overwriting `_active_lease` |
| `ChannelLayer` full queue + expired idle channels | Raises `ChannelFull` consistently; idle expired channels evicted from `_channels` |
| `CacheBackend.incr()` / `aincr()` on missing or concurrently expired key | Raises `ValueError` without creating a phantom counter |
| BigQuery, Spanner, Spangres, MSSQL placeholder translation | Identical outputs on comments, triple quotes, bracket identifiers, `%%`, and `$1`/`@p0`/`?` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/django
uv run --no-sync mypy src/py/vertebra/extensions/django/router.py src/py/vertebra/extensions/django/fastpath.py src/py/vertebra/extensions/django/cache.py src/py/vertebra/extensions/django/channels.py src/py/vertebra/extensions/django/db/models.py src/py/vertebra/extensions/django/db/backends/__init__.py
uv run --no-sync pytest src/py/tests/unit/extensions/django/test_plugin.py src/py/tests/unit/extensions/django/test_cache.py src/py/tests/unit/extensions/django/test_tasks.py src/py/tests/unit/extensions/django/test_orm.py src/py/tests/unit/extensions/django/test_bigquery_backend.py src/py/tests/unit/extensions/django/test_duckdb_backend.py src/py/tests/unit/extensions/django/test_mssql_backend.py src/py/tests/unit/extensions/django/test_spanner_backend.py -q --tb=short
```

## Acceptance Criteria

- [ ] Django static routes hit O(1) dict fast-path and path parameters coerce once.
- [ ] `channels.py`, `cache.py`, `db/models.py`, `tasks.py`, and `db/backends/__init__.py` pass regression tests for every fixed race and leak.
- [ ] All 4 hand-rolled SQL scanners route through `translate_format_placeholders`; `oracle/base.py` is untouched.
- [ ] Net LOC in `extensions/django/` decreases by `1,800-2,200` lines with all Django unit suites passing.

[^ch06-spec]: `../spec.md`
[^django-router]: `src/py/vertebra/extensions/django/router.py`
[^django-fastpath]: `src/py/vertebra/extensions/django/fastpath.py`
[^django-tasks]: `src/py/vertebra/extensions/django/tasks.py`
[^django-cache]: `src/py/vertebra/extensions/django/cache.py`
[^django-channels]: `src/py/vertebra/extensions/django/channels.py`
[^django-models]: `src/py/vertebra/extensions/django/db/models.py`
[^django-backends]: `src/py/vertebra/extensions/django/db/backends/__init__.py`
