---
type: Task
id: "ch01:t06"
chapter_id: ch01-fixtures-and-test-doubles
title: "Extract Resp3FakeServer into opt-in tests/_support/resp_server.py"
description: "Move the 601-LOC Resp3FakeServer and resp3_server fixture out of src/py/tests/unit/conftest.py into src/py/tests/_support/resp_server.py, delete unit/conftest.py, and migrate all 7 unit test callers."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t01"
  - "ch01:t02"
read_set:
  - src/py/tests/unit/conftest.py
  - src/py/tests/unit/cache/test_cache.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
  - src/py/tests/unit/extensions/alchemy/test_cache.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/framework/test_stores.py
files:
  - src/py/tests/_support/resp_server.py
  - src/py/tests/unit/conftest.py
tests:
  - src/py/tests/unit/cache/test_cache.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
  - src/py/tests/unit/extensions/alchemy/test_cache.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/framework/test_stores.py
estimated_loc: 660
plan_revision: 3
plan_commit: f9db7db3
commit: 2fd0e9f4
last_verified_at: "2026-12-20T00:40:30Z"
last_verified_commit: 2fd0e9f4
verification_evidence: "ruff check/format, mypy _support/resp_server.py, pytest 617 passed across 7 suites"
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
  - id: unit-conftest
    resource: repo:src/py/tests/unit/conftest.py
    title: "Unit conftest containing 601-LOC Resp3FakeServer and resp3_server fixture"
  - id: redis-driver-test
    resource: repo:src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
    title: "Redis/Valkey driver unit suite using resp3_server and settle"
  - id: redis-resp3-test
    resource: repo:src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
    title: "RESP3 protocol unit suite using resp3_server, RecordingBroker, and settle"
  - id: cache-test
    resource: repo:src/py/tests/unit/cache/test_cache.py
    title: "Cache store unit tests using resp3_server"
tags:
  - testing
  - resp3
  - fixtures
  - redis
---

# ch01:t06 — Extract Resp3FakeServer into opt-in tests/_support/resp_server.py

## Objective & Scope Boundary

Extract `WireParseError`, `_parse_wire_frame`, `Resp3FakeServer`, and `@pytest.fixture def resp3_server` from `src/py/tests/unit/conftest.py`[^unit-conftest] into opt-in `src/py/tests/_support/resp_server.py`. Delete `src/py/tests/unit/conftest.py` and migrate all 7 test modules (`cache/test_cache.py`[^cache-test], `alchemy/test_cache.py`, `litestar/test_plugin.py`, `starlette/test_plugin.py`, `framework/test_stores.py`, `db/adapters/redis_valkey/test_driver.py`[^redis-driver-test], and `db/adapters/redis_valkey/test_resp3.py`[^redis-resp3-test]) so unit tests outside those 7 never parse or load the loopback RESP3 server.

In the same pass, migrate `test_driver.py` (`settle` -> `tests._support`) and `test_resp3.py` (`RecordingBroker` -> `tests._support.broker`, `settle` -> `tests._support`) so neither file requires a second edit during SQL double retirement.

## Bounded Read Manifest

- `src/py/tests/unit/conftest.py` (full 601-LOC file)[^unit-conftest]
- Import blocks and `resp3_server` usages in all 7 caller test modules listed in `tests:`[^redis-driver-test][^redis-resp3-test][^cache-test]

## Contracts & Edge Cases

- **`src/py/tests/_support/resp_server.py`**: Export `WireParseError`, `Resp3FakeServer`, `running_resp3_server() -> Iterator[Resp3FakeServer]`, and `@pytest.fixture def resp3_server() -> Iterator[Resp3FakeServer]` with exact RESP3 command dispatch (`HELLO`, `CLIENT`, `PING`, `GET`/`SET`/`DEL`/`UNLINK`/`PTTL`, `H*` hash/field-expiry commands, `SCAN`, `FLUSHDB`, `EVAL`/`EVALSHA`/`SCRIPT`, `SUBSCRIBE`/`PSUBSCRIBE`/`SSUBSCRIBE`/`UNSUBSCRIBE`/`PUBLISH`/`SPUBLISH`), `clock` injection hook, and thread teardown (`join(timeout=2.0)`)[^unit-conftest].
- **Opt-in pytest fixture registration**: Each of the 7 caller modules imports `from tests._support.resp_server import Resp3FakeServer, resp3_server as resp3_server` at module level (outside `if TYPE_CHECKING:`), keeping `resp3_server` discoverable by pytest and Ruff-clean (`F401`).
- **Delete `src/py/tests/unit/conftest.py`**: Remove the file completely so pytest stops importing a unit-level `conftest.py` on every unit run.
- **No dangling `tests.unit.db._doubles` imports in migrated Redis tests**: Update `test_driver.py`[^redis-driver-test] and `test_resp3.py`[^redis-resp3-test] imports to `tests._support` and `tests._support.broker` in this task.

## Test Matrix

| Suite | Observable Assertion |
|---|---|
| `unit/cache/test_cache.py`, `unit/framework/test_stores.py` | Pipelined `GET`, capped log Lua scripts with mocked `clock`, and async Redis stores pass against opt-in `resp3_server` |
| `unit/extensions/{alchemy/test_cache,litestar/test_plugin,starlette/test_plugin}.py` | Prefix-scoped cache invalidation and Valkey/Redis plugin store tests pass |
| `unit/db/adapters/redis_valkey/test_{driver,resp3}.py` | `EVALSHA`->`EVAL` fallback, `SCAN`/`UNLINK`/`PX`, `CLIENT CAPA`, multiplexed pub/sub, and client-side tracking push frames pass |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/_support/resp_server.py src/py/tests/unit/cache/test_cache.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py src/py/tests/unit/extensions/alchemy/test_cache.py src/py/tests/unit/extensions/litestar/test_plugin.py src/py/tests/unit/extensions/starlette/test_plugin.py src/py/tests/unit/framework/test_stores.py
uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py src/py/tests/unit/extensions/alchemy/test_cache.py src/py/tests/unit/extensions/litestar/test_plugin.py src/py/tests/unit/extensions/starlette/test_plugin.py src/py/tests/unit/framework/test_stores.py -n auto -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/tests/_support/resp_server.py` exports `WireParseError`, `Resp3FakeServer`, `running_resp3_server`, and `resp3_server`.
- [ ] `src/py/tests/unit/conftest.py` is deleted and zero references to `tests.unit.conftest` remain in the migrated callers.
- [ ] All 7 test modules pass under `pytest -n auto` with zero skipped or weakened tests.

[^unit-conftest]: `src/py/tests/unit/conftest.py`
[^redis-driver-test]: `src/py/tests/unit/db/adapters/redis_valkey/test_driver.py`
[^redis-resp3-test]: `src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py`
[^cache-test]: `src/py/tests/unit/cache/test_cache.py`
