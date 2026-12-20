---
type: Task
id: "ch02:t05"
chapter_id: ch02-xdist-isolation-and-runners
title: "Isolate unit Django setup and settings configuration"
description: "Introduce an idempotent Django isolation helper and migrate all 9 unit test files off raw django.setup() and settings.configure() calls."
status: stable
state: completed
priority: medium
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/unit/extensions/django/test_bigquery_backend.py
  - src/py/tests/unit/extensions/django/test_duckdb_backend.py
  - src/py/tests/unit/extensions/django/test_mssql_backend.py
  - src/py/tests/unit/extensions/django/test_orm.py
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/django/test_spanner_backend.py
  - src/py/tests/unit/extensions/django/test_tasks.py
  - src/py/tests/unit/agent/mcp/test_routes.py
  - src/py/tests/unit/cli/test_plugin_registry.py
files:
  - src/py/tests/unit/extensions/django/_isolation.py
  - src/py/tests/unit/extensions/django/test_bigquery_backend.py
  - src/py/tests/unit/extensions/django/test_duckdb_backend.py
  - src/py/tests/unit/extensions/django/test_mssql_backend.py
  - src/py/tests/unit/extensions/django/test_orm.py
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/django/test_spanner_backend.py
  - src/py/tests/unit/extensions/django/test_tasks.py
  - src/py/tests/unit/agent/mcp/test_routes.py
  - src/py/tests/unit/cli/test_plugin_registry.py
tests:
  - src/py/tests/unit/extensions/django/test_django_isolation.py
estimated_loc: 220
plan_revision: 3
plan_commit: f9db7db3
commit: 1a53964e
last_verified_at: "2026-12-20T01:04:30Z"
last_verified_commit: 1a53964e
verification_evidence: "ruff check/format, pytest -n auto 421 passed (0 warnings), adversarial serial order 109 passed"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: django-orm
    resource: repo:src/py/tests/unit/extensions/django/test_orm.py
    title: "Django ORM unit suite invoking global django.setup"
  - id: django-plugin
    resource: repo:src/py/tests/unit/extensions/django/test_plugin.py
    title: "Django plugin unit suite invoking settings.configure"
  - id: mcp-routes
    resource: repo:src/py/tests/unit/agent/mcp/test_routes.py
    title: "MCP routes unit suite invoking Django setup"
  - id: cli-registry
    resource: repo:src/py/tests/unit/cli/test_plugin_registry.py
    title: "CLI plugin registry unit suite invoking Django setup"
tags:
  - pytest
  - xdist
  - django
  - isolation
---

# ch02:t05 — Isolate unit Django setup and settings configuration

## Objective & Scope Boundary

Make all 9 unit test files that invoke `django.setup()` or `settings.configure()` order-independent inside any xdist worker by routing bootstrap and per-test setting overrides through `src/py/tests/unit/extensions/django/_isolation.py`[^django-orm][^django-plugin][^mcp-routes][^cli-registry].

Out of scope: integration Django tests (`test_django_mssql_live.py` and `test_gcp_emulators_live.py`, owned by `ch02:t04`) and `os.environ` / `os.chdir()` isolation (owned by `ch02:t06`).

## Bounded Read Manifest

- `src/py/tests/unit/extensions/django/test_{bigquery_backend,duckdb_backend,mssql_backend,orm,plugin,spanner_backend,tasks}.py` — inspect `settings.configure`, `django.setup`, and mutated `settings.*` attributes[^django-orm][^django-plugin].
- `src/py/tests/unit/agent/mcp/test_routes.py` — inspect Django configuration path[^mcp-routes].
- `src/py/tests/unit/cli/test_plugin_registry.py` — inspect Django configuration path[^cli-registry].

## Contracts & Edge Cases

Implement the contract defined in `chapters/ch02-xdist-isolation-and-runners/spec.md` Section 2:

- **`_isolation.py` helpers**:
  - `ensure_django_configured(**defaults: Any) -> None`: configures `django.conf.settings` with safe minimal defaults (`SECRET_KEY`, `INSTALLED_APPS`, `DATABASES`, `USE_TZ=True`) and calls `django.setup()` once per worker process only when `not settings.configured`.
  - `isolated_django_settings(**overrides: Any) -> Iterator[None]`: calls `ensure_django_configured()`, enters `django.test.override_settings(**overrides)`, and closes/resets touched `django.db.connections` entries in `finally` so backend changes never bleed into subsequent tests on the same worker.
- **Migration across all 9 files**:
  - Replace top-level and in-test `settings.configure(...)` / `django.setup()` calls with `ensure_django_configured()` plus `with isolated_django_settings(...):` around tests requiring custom `DATABASES`, `INSTALLED_APPS`, or middleware/URL settings.
- **Edge cases**:
  - Calling `ensure_django_configured()` after another test module already configured Django must succeed without raising `RuntimeError: Settings already configured`.
  - Setting overrides must restore prior values even when the test body raises an exception.
  - Modules that skip when optional `django` is absent must keep using `pytest.importorskip("django")` before importing Django internals.

## Test Matrix

Add `src/py/tests/unit/extensions/django/test_django_isolation.py` covering:

| Scenario | Input / Setup | Expected Outcome |
|---|---|---|
| Idempotent bootstrap | Call `ensure_django_configured()` twice in one process | Second call is a no-op with zero `RuntimeError` |
| Rollback on exception | Mutate `DATABASES` inside `isolated_django_settings` and raise `RuntimeError` | Prior settings restored and connection cache reset |
| Static AST check | Scan all 9 migrated unit files | Zero direct `settings.configure(` or `django.setup(` calls outside `_isolation.py` |
| Order independence | Run all 9 files together under `-n 2` | Zero cross-file Django configuration errors |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/django src/py/tests/unit/agent/mcp/test_routes.py src/py/tests/unit/cli/test_plugin_registry.py && uv run --no-sync pytest src/py/tests/unit/extensions/django src/py/tests/unit/agent/mcp/test_routes.py src/py/tests/unit/cli/test_plugin_registry.py -n 2 -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/tests/unit/extensions/django/_isolation.py` provides idempotent `ensure_django_configured` and restoring `isolated_django_settings`.
- [ ] All 9 flagged unit test files contain zero unguarded `settings.configure()` or `django.setup()` calls.
- [ ] All 9 unit test files plus `test_django_isolation.py` pass together under `-n 2`.

[^django-orm]: `src/py/tests/unit/extensions/django/test_orm.py`
[^django-plugin]: `src/py/tests/unit/extensions/django/test_plugin.py`
[^mcp-routes]: `src/py/tests/unit/agent/mcp/test_routes.py`
[^cli-registry]: `src/py/tests/unit/cli/test_plugin_registry.py`
