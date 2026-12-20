---
type: Task
id: "ch04:t03"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Split framework queue, testing client, and ASGI extension monoliths"
description: "Merge the single channel-backend wiring test into existing test_channels.py, split the 63 queue-backend tests into three domain modules under 1,500 LOC, update ci-full.yml Windows queue paths, split unit/testing/test_client.py, and extract shared ASGI extension contracts."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_channels.py
  - .github/workflows/ci-full.yml
  - src/py/tests/unit/testing/test_client.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
  - src/py/tests/_support/http.py
  - src/py/tests/_support/broker.py
files:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_queue_backends_sql.py
  - src/py/tests/unit/framework/test_queue_backends_resp.py
  - src/py/tests/unit/framework/test_queue_backends_shm_memory.py
  - src/py/tests/unit/framework/test_channels.py
  - .github/workflows/ci-full.yml
  - src/py/tests/unit/testing/test_client.py
  - src/py/tests/unit/testing/test_client_http.py
  - src/py/tests/unit/testing/test_client_realtime.py
  - src/py/tests/unit/testing/test_client_di_overrides.py
  - src/py/tests/unit/extensions/_asgi_extension_contract.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_sql.py
  - src/py/tests/unit/framework/test_queue_backends_resp.py
  - src/py/tests/unit/framework/test_queue_backends_shm_memory.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/testing/test_client_http.py
  - src/py/tests/unit/testing/test_client_realtime.py
  - src/py/tests/unit/testing/test_client_di_overrides.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_fastpath.py
estimated_loc: 1200
plan_revision: 3
plan_commit: f9db7db3
commit: c9c2a6eb
last_verified_at: "2026-12-20T01:51:00Z"
last_verified_commit: c9c2a6eb
verification_evidence: "ruff check, mypy 14 files clean, ci-full.yml YAML OK, pytest -n auto 639 passed"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: ch04-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: monolith-queues
    resource: repo:src/py/tests/unit/framework/test_queue_backends_and_channels.py
    title: "Queue backends and channels unit test monolith"
  - id: channels-existing
    resource: repo:src/py/tests/unit/framework/test_channels.py
    title: "Existing framework channels unit suite receiving the channel-backend wiring test"
  - id: ci-full-yml
    resource: repo:.github/workflows/ci-full.yml
    title: "Full CI workflow containing Windows queue backend test invocation"
  - id: monolith-client
    resource: repo:src/py/tests/unit/testing/test_client.py
    title: "Testing client unit test monolith"
  - id: monolith-fastapi
    resource: repo:src/py/tests/unit/extensions/fastapi/test_plugin.py
    title: "FastAPI plugin unit test monolith"
tags:
  - pytest
  - monolith-split
  - framework
  - testing
---

# ch04:t03 — Split framework queue, testing client, and ASGI extension monoliths

## Objective & Scope Boundary

Split the three largest framework, test-client, and ASGI extension monoliths (`C4-R3`) into cohesive, parameterized modules with zero lost assertions[^ch04-spec][^test-audit]:

1. Retire `test_queue_backends_and_channels.py` (`3,339 LOC`, 64 tests) by merging its single channel-backend wiring test (`test_create_channels_backend_postgres_and_oracle_wiring`) into existing `src/py/tests/unit/framework/test_channels.py` (`413 LOC`)[^channels-existing], splitting its 63 queue-backend tests into three focused domain modules under `1,500 LOC` each (`test_queue_backends_sql.py`, `test_queue_backends_resp.py`, and `test_queue_backends_shm_memory.py`)[^monolith-queues], and updating the Windows queue test path in `.github/workflows/ci-full.yml` to target `test_queue_backends_shm_memory.py`[^ci-full-yml].
2. Replace `unit/testing/test_client.py` (`3,234 LOC`, 56 tests) with `test_client_http.py`, `test_client_realtime.py` (`ws`/`sse`), and `test_client_di_overrides.py`[^monolith-client].
3. Extract shared ASGI framework extension contracts into `src/py/tests/unit/extensions/_asgi_extension_contract.py` reused by `fastapi/test_plugin.py` (`2,844 LOC`, 40 tests) and `litestar/test_fastpath.py` (`2,110 LOC`)[^monolith-fastapi][^test-audit].

Do not edit `Makefile` (updated via directory/glob patterns in `ch02:t07` and coverage targets in `ch04:t10`), `test_queue_backends_branches.py` (`ch04:t08`), or `test_coverage_thresholds.py` (`ch04:t10`).

## Bounded Read Manifest

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py` — Source queue and channel monolith (`63` queue tests + `1` channel wiring test)[^monolith-queues].
- `src/py/tests/unit/framework/test_channels.py` — Existing `413`-LOC channels unit suite receiving `test_create_channels_backend_postgres_and_oracle_wiring`[^channels-existing].
- `.github/workflows/ci-full.yml` — Windows SHM/queue step referencing `test_queue_backends_and_channels.py -k "shared_queue or default_kind_by_platform"`[^ci-full-yml].
- `src/py/tests/unit/testing/test_client.py` — Source testing client monolith[^monolith-client].
- `src/py/tests/unit/extensions/fastapi/test_plugin.py` — FastAPI extension monolith[^monolith-fastapi].
- `src/py/tests/unit/extensions/litestar/test_fastpath.py` — Litestar fastpath suite sharing ASGI contract behavior[^test-audit].
- `src/py/tests/_support/http.py` and `src/py/tests/_support/broker.py` — Shared doubles from `ch01`.

## Contracts & Edge Cases

Follow **Shared ASGI Extension Contract Harness** in Chapter 04 `spec.md` Section 2[^ch04-spec]:

- `test_queue_backends_sql.py` covers SQL/DuckDB/Oracle/Postgres/MySQL/MSSQL/SQLite/Spanner/MongoDB store & DDL queue backends, Litestar store backend configs, and SQL fencing/metadata round-trips.
- `test_queue_backends_resp.py` covers Redis/Valkey RESP stream & queue store lifecycle, Lua promotion, fencing, heartbeat, wakeup/BUSYGROUP, and single-pass envelope decode (preserving `redis` and `valkey` test-ID tokens so `make redis-test` and `make valkey-test` select them cleanly).
- `test_queue_backends_shm_memory.py` covers `SharedQueueBackend` bounds/spill/cross-process round-trips, `MemoryQueueBackend`, `QueueBackendSettings` platform defaults (`default_kind_by_platform`), `enqueue_sync_with_options`, and metadata round-trips (preserving `shared_queue` and `default_kind_by_platform` test-ID tokens selected by `.github/workflows/ci-full.yml`).
- `test_channels.py` retains all existing channel tests untouched and absorbs only `test_create_channels_backend_postgres_and_oracle_wiring`.
- `.github/workflows/ci-full.yml` replaces `src/py/tests/unit/framework/test_queue_backends_and_channels.py` with `src/py/tests/unit/framework/test_queue_backends_shm_memory.py` in the Windows test step[^ci-full-yml].
- `test_client_{http,realtime,di_overrides}.py` isolate HTTP request/cookie/streaming, WebSocket/SSE framing, and dependency override teardown without sharing mutable module globals.
- `_asgi_extension_contract.py` provides `AsgiExtensionContractSpec` and reusable assertion helpers for lifespan startup/shutdown, session DI scoping, error-to-status translation, and JSON/streaming responses; FastAPI and Litestar suites retain framework-specific routing, OpenAPI, and fastpath checks.

## Test Matrix

| Target Module | Migrated Test Coverage | Key Negative Paths Preserved |
|---|---|---|
| `test_queue_backends_sql.py` | SQL, DuckDB, Oracle, Postgres, MySQL, MSSQL, SQLite, Spanner, MongoDB store/DDL queue backends | Bare/memory URL rejection, corrupt payload decode, fencing/stale settlement |
| `test_queue_backends_resp.py` | Redis and Valkey RESP stream/store lifecycle, Lua promotion, heartbeat, cancel | Missing host/scheme validation, BUSYGROUP/wakeup error propagation, stale nack |
| `test_queue_backends_shm_memory.py` | SharedQueueBackend bounds/spill/spawn, MemoryQueueBackend, platform defaults, `enqueue_sync_with_options` | Invalid bounds `ValueError`, unbridgeable backend rejection, async error reservation rollback |
| `test_channels.py` | Existing channel suite + `test_create_channels_backend_postgres_and_oracle_wiring` | Postgres/Oracle channel wiring and existing subscriber/error paths |
| `test_client_http.py` | Sync/async HTTP verbs, cookies, redirects, multipart | Oversized payload, malformed headers, timeout |
| `test_client_realtime.py` | WebSocket send/recv/close and SSE event streams | Unexpected close frame, stream cancellation |
| `test_client_di_overrides.py` | Nested DI overrides, lifespan hooks, state cleanup | Exception during override teardown |
| `fastapi/test_plugin.py` & `litestar/test_fastpath.py` | Shared `AsgiExtensionContractSpec` + framework-specific fastpath/plugin wiring | Unhandled exception status mapping, closed pool rejection |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/framework/test_queue_backends_{sql,resp,shm_memory}.py src/py/tests/unit/framework/test_channels.py src/py/tests/unit/testing/test_client_*.py src/py/tests/unit/extensions/_asgi_extension_contract.py src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/litestar/test_fastpath.py \
  && uv run --no-sync mypy src/py/tests/unit/framework/test_queue_backends_{sql,resp,shm_memory}.py src/py/tests/unit/framework/test_channels.py src/py/tests/unit/testing/test_client_*.py src/py/tests/unit/extensions/_asgi_extension_contract.py src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/litestar/test_fastpath.py \
  && uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_{sql,resp,shm_memory}.py src/py/tests/unit/framework/test_channels.py src/py/tests/unit/testing/test_client_*.py src/py/tests/unit/extensions/fastapi/test_plugin.py src/py/tests/unit/extensions/litestar/test_fastpath.py -n auto -q --tb=short \
  && uv run --no-sync python -c 'import yaml; txt = open(".github/workflows/ci-full.yml").read(); yaml.safe_load(txt); assert "test_queue_backends_and_channels.py" not in txt and "test_queue_backends_shm_memory.py" in txt'
```

## Acceptance Criteria

- `test_queue_backends_and_channels.py` and `unit/testing/test_client.py` are deleted and replaced by focused modules under `1,500 LOC` each (`test_queue_backends_{sql,resp,shm_memory}.py`, updated `test_channels.py`, and `test_client_{http,realtime,di_overrides}.py`).
- `.github/workflows/ci-full.yml` parses cleanly and points its Windows queue step to `test_queue_backends_shm_memory.py`.
- `_asgi_extension_contract.py` eliminates duplicated ASGI contract setup across FastAPI and Litestar suites with strict `mypy` compliance.
- Every migrated test passes under `pytest -n auto` with zero lost test behaviors or weakened assertions.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^monolith-queues]: `src/py/tests/unit/framework/test_queue_backends_and_channels.py`
[^channels-existing]: `src/py/tests/unit/framework/test_channels.py`
[^ci-full-yml]: `.github/workflows/ci-full.yml`
[^monolith-client]: `src/py/tests/unit/testing/test_client.py`
[^monolith-fastapi]: `src/py/tests/unit/extensions/fastapi/test_plugin.py`
