---
type: Task
id: "ch01-naming-sweep:t16"
chapter_id: ch01-naming-sweep
title: "Rename vertebra.testing.TestClient to SyncTestClient across testing, CLI convert, and Vertebra tests"
description: "Rename TestClient to SyncTestClient in vertebra.testing, update vtb convert Litestar import rewriting to map litestar.testing.TestClient to SyncTestClient, and update all 10 Vertebra test suites without touching upstream Litestar/Starlette TestClient imports."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t08"
  - "ch01-naming-sweep:t15"
read_set:
  - "src/py/vertebra/testing/__init__.py:1-38"
  - "src/py/vertebra/testing/_client.py:65-80"
  - "src/py/vertebra/testing/_client.py:1180-1228"
  - "src/py/vertebra/testing/_client.py:1428-1445"
  - "src/py/vertebra/testing/_client.py:1632-1655"
  - "src/py/vertebra/testing/_response.py:55-75"
  - "src/py/vertebra/cli/_convert_litestar.py:418-430"
  - "src/py/vertebra/cli/_convert_litestar.py:1425-1445"
  - "src/py/tests/unit/cli/test_convert_engine.py:315-370"
files:
  - src/py/vertebra/testing/__init__.py
  - src/py/vertebra/testing/_client.py
  - src/py/vertebra/testing/_response.py
  - src/py/vertebra/cli/_convert_litestar.py
tests:
  - src/py/tests/unit/testing/test_client.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
  - src/py/tests/unit/cli/test_convert_engine.py
  - src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py
  - src/py/tests/unit/framework/security/test_security_platform_e2e.py
  - src/py/tests/unit/framework/security/test_security_platform_runtime.py
  - src/py/tests/unit/framework/test_fragments.py
  - src/py/tests/unit/framework/test_inertia_state_and_redirects.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/framework/test_server_side_sessions.py
estimated_loc: 95
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-test-client
    resource: src/py/vertebra/testing/_client.py
    title: "In-process HTTP test clients"
  - id: src-convert
    resource: src/py/vertebra/cli/_convert_litestar.py
    title: "Litestar-to-Vertebra AST converter"
tags:
  - naming
  - python
  - testing
  - cli
---

# Task t16 — Rename vertebra.testing.TestClient to SyncTestClient across testing, CLI convert, and Vertebra tests

## Objective & Scope Boundary

Rename `vertebra.testing.TestClient` -> `SyncTestClient` [^src-test-client] with zero aliases, update `vtb convert` [^src-convert] so `from litestar.testing import TestClient` rewrites to `from vertebra.testing import SyncTestClient`, and update all 10 Vertebra test suites importing `vertebra.testing.TestClient`. Do not modify upstream `litestar.testing.TestClient` or `starlette.testclient.TestClient` imports in the 7 host-framework extension test files.

## Bounded Read Manifest

- `src/py/vertebra/testing/__init__.py:1-38` — package docstring, imports, and `__all__`.
- `src/py/vertebra/testing/_client.py:65-80,1180-1228,1428-1445,1632-1655` — `__all__`, `class TestClient`, event-loop error strings, and `create_test_client` return type.
- `src/py/vertebra/testing/_response.py:55-75` — docstring referencing `TestClient`.
- `src/py/vertebra/cli/_convert_litestar.py:418-430` and `1425-1445` — `_VERTEBRA_TESTING_SYMBOLS` and `_classify_import_symbol` rule.
- `src/py/tests/unit/cli/test_convert_engine.py:315-370` — converter output assertion.

## Contracts & Edge Cases

- Rename `class TestClient(_BaseTestClient)` -> `class SyncTestClient(_BaseTestClient)` in `testing/_client.py`, update `create_test_client(...) -> SyncTestClient`, update `testing/__init__.py` `__all__` (sorted: `"AsyncTestClient"`, `"SyncTestClient"`, ...), and update error messages at `_client.py:1219,1434` to mention `SyncTestClient`.
- In `src/py/vertebra/cli/_convert_litestar.py:1432-1433`, when `module` is `litestar.testing` (or submodule) and `name == "TestClient"`, return `_ImportRule(module="vertebra.testing", target_name="SyncTestClient"), None` so both the import statement and call-site references rewrite to `SyncTestClient`. Update `test_convert_engine.py:362` to assert `SyncTestClient`.
- Update all 10 listed test files that import `vertebra.testing.TestClient`.
- Explicit exclusion: leave `litestar.testing.TestClient` and `starlette.testclient.TestClient` untouched in `agent/mcp/test_skills.py`, `extensions/fastapi/test_plugin.py`, `extensions/litestar/{test_frontend,test_mcp,test_security}.py`, `extensions/sqlspec/test_config_generics.py`, and `extensions/starlette/test_plugin.py`.

## Test Matrix

- Test client and direct-submit suites (`test_client.py`, `test_background_response_and_direct_submit.py`).
- CLI converter test (`test_convert_engine.py`).
- Framework security, fragments, Inertia, middleware, and session tests.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/testing/ src/py/tests/unit/cli/test_convert_engine.py src/py/tests/unit/framework/test_fragments.py src/py/tests/unit/framework/test_inertia_state_and_redirects.py src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/framework/test_server_side_sessions.py src/py/tests/unit/framework/security/test_security_platform_runtime.py src/py/tests/unit/framework/security/test_security_platform_e2e.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/testing/ src/py/vertebra/cli/_convert_litestar.py
```

## Acceptance Criteria

- `vertebra.testing` exports `SyncTestClient` and `AsyncTestClient` with no `TestClient` alias.
- `vtb convert` rewrites `litestar.testing.TestClient` imports and references to `vertebra.testing.SyncTestClient`.
- All 7 upstream Litestar/Starlette `TestClient` test files remain intact.
- All verification commands exit `0`.

[^src-test-client]: `src/py/vertebra/testing/_client.py` — In-process HTTP test clients.
[^src-convert]: `src/py/vertebra/cli/_convert_litestar.py` — Litestar-to-Vertebra AST converter.
