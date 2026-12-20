---
type: Task
id: "ch04:t08"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Close blind spots in MCP proxy, queue backends, Postgres Arrow, and SHM fallback"
description: "Add behavioral branch-coverage suites for agent/mcp/proxy.py, framework/queues/backends/, db/adapters/postgres/arrow.py, broker transport error/cache behavior, and Rust ShmRegion /tmp/vtb-* fallback."
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/mcp/proxy.py
  - src/py/vertebra/framework/queues/backends/core.py
  - src/py/vertebra/framework/queues/backends/memory.py
  - src/py/vertebra/framework/queues/backends/resp.py
  - src/py/vertebra/framework/queues/backends/sql.py
  - src/py/vertebra/framework/queues/backends/sqlite.py
  - src/py/vertebra/framework/queues/backends/duckdb.py
  - src/py/vertebra/db/adapters/postgres/arrow.py
  - src/py/vertebra/extensions/broker/transport.py
  - src/rs/vertebra-core/src/shm/unix.rs
  - src/py/tests/_support/broker.py
  - src/py/tests/_support/http.py
files:
  - src/py/tests/unit/agent/mcp/test_proxy_branches.py
  - src/py/tests/unit/framework/test_queue_backends_branches.py
  - src/py/tests/unit/db/adapters/postgres/test_arrow_branches.py
  - src/py/tests/unit/extensions/broker/test_shm_restricted_fallback.py
  - src/rs/vertebra-core/src/shm/unix.rs
tests:
  - src/py/tests/unit/agent/mcp/test_proxy_branches.py
  - src/py/tests/unit/framework/test_queue_backends_branches.py
  - src/py/tests/unit/db/adapters/postgres/test_arrow_branches.py
  - src/py/tests/unit/extensions/broker/test_shm_restricted_fallback.py
  - src/rs/vertebra-core/src/shm/unix.rs
estimated_loc: 760
plan_revision: 3
plan_commit: f9db7db3
commit: 4372fbb6
last_verified_at: "2026-12-20T02:03:00Z"
last_verified_commit: 4372fbb6
verification_evidence: "ruff/mypy clean, pytest 46 passed (PG arrow 99%, MCP proxy 88%, queues/broker branch gates), cargo test shm::unix 5 passed"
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
    title: "Queue backends and channels baseline coverage reference"
tags:
  - coverage
  - mcp
  - queues
  - arrow
  - shm
---

# ch04:t08 — Close blind spots in MCP proxy, queue backends, Postgres Arrow, and SHM fallback

## Objective & Scope Boundary

Close the remaining verified Python coverage blind spots (`C4-R7`) in four isolated branch-coverage test files[^ch04-spec][^test-audit]:

1. `src/py/vertebra/agent/mcp/proxy.py` (`60.4%`) via `unit/agent/mcp/test_proxy_branches.py`.
2. `src/py/vertebra/framework/queues/backends/` (`core.py`, `memory.py`, `resp.py`, `sql.py`, `sqlite.py`, `duckdb.py`) via `unit/framework/test_queue_backends_branches.py` (strictly disjoint from `ch04:t03`'s split of `test_queue_backends_and_channels.py`)[^monolith-queues].
3. `src/py/vertebra/db/adapters/postgres/arrow.py` (`27.5%`) via `unit/db/adapters/postgres/test_arrow_branches.py`.
4. Broker transport error/cache paths and `/tmp/vtb-*` SHM fallback:
   - Python (`unit/extensions/broker/test_shm_restricted_fallback.py`): align against real `src/py/vertebra/extensions/broker/transport.py` production behavior (`BrokerAttachError` / `BrokerSegmentInUseError` mapping in `_attach_named_segment` and `register_partition`, plus local `StatementCache(self._config.statement_cache_capacity)` fallback when `self._native.statement_cache()` returns `None`).
   - Rust (`src/rs/vertebra-core/src/shm/unix.rs` inline `#[cfg(test)]`): test `/tmp/vtb-*` fallback directly against the real `ShmRegion` seam (`ShmRegion::create_file_backed`, `ShmRegion::create_overflow_region` under `VERTEBRA_OVERFLOW_BACKEND=tmp`, `open_named`, `unlink_now`, and `shm_unlink_named`) without adding any Cargo integration binary.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/proxy.py` — MCP upstream proxying, tool/resource forwarding, and error translation.
- `src/py/vertebra/framework/queues/backends/{core,memory,resp,sql,sqlite,duckdb}.py` — Queue backend leasing, retries, dead-letter, and serialization branches.
- `src/py/vertebra/db/adapters/postgres/arrow.py` — Postgres-to-Arrow schema mapping, batch conversion, and null handling.
- `src/py/vertebra/extensions/broker/transport.py` — `_BaseBrokerTransport.__init__` (`colocated_cache` -> `StatementCache` fallback), `_attach_named_segment` (`BrokerSegmentInUseError`/`BrokerAttachError` mapping), and `register_partition` error handling.
- `src/rs/vertebra-core/src/shm/unix.rs` — `ShmRegion::create_file_backed`, `ShmRegion::create_overflow_region` (`VERTEBRA_OVERFLOW_BACKEND=tmp` and constrained `/dev/shm` fallback), `unlink_now`, and `shm_unlink_named`.
- `src/py/tests/_support/broker.py` and `src/py/tests/_support/http.py` — Shared doubles from `ch01`.

## Contracts & Edge Cases

- Use real in-process transports, `pyarrow` / Arrow buffer fixtures (guarded with `pytest.importorskip("pyarrow")` where optional), and controlled fault injection via `monkeypatch` rather than patching internal private helpers unnecessarily.
- Python broker fallback tests (`test_shm_restricted_fallback.py`) must verify real production contracts in `extensions/broker/transport.py`: native attach/permission failures raise `BrokerAttachError`, live-owner collisions raise `BrokerSegmentInUseError` preserving `owner_pid`, worker role without `shm_name`/`socket_path`/FD raises `BrokerAttachError`, and `self._native.statement_cache() is None` cleanly falls back to local `StatementCache(config.statement_cache_capacity)`.
- Rust `/tmp/vtb-*` fallback tests inside `src/rs/vertebra-core/src/shm/unix.rs` (`#[cfg(test)]`, zero new integration binaries) must exercise `ShmRegion::create_file_backed` (including rejecting paths outside `/tmp/vtb-`), `ShmRegion::create_overflow_region` under `VERTEBRA_OVERFLOW_BACKEND=tmp` (guarded by a mutex/env restoration helper), `open_named`, `unlink_now`, and `shm_unlink_named`, leaving zero orphan files in `/tmp` or `/dev/shm`.
- Assert exact error types/codes, fallback behavior, dead-letter payload preservation, and Arrow schema/null-count fidelity.

## Test Matrix

| Target Module | Branch Paths Exercised | Failure / Boundary Cases |
|---|---|---|
| `agent/mcp/proxy.py` | Tool/resource/prompt proxying, header/auth forwarding, upstream reconnect, streaming cancellation | Upstream timeout, malformed JSON-RPC frame, unknown tool error propagation |
| `framework/queues/backends/{core,memory,resp,sql,sqlite,duckdb}.py` | Lease renewal, max-attempt dead-letter transition, delayed enqueue, batch dequeue | Corrupted payload, expired lease race, backend disconnect recovery |
| `db/adapters/postgres/arrow.py` | Primitive/temporal/JSON/array/UUID Arrow builders, empty result schema, multi-batch chunking | Null bitmap boundaries, unsupported OID fallback, truncated buffer error |
| `extensions/broker/transport.py` | `colocated_cache is None` -> local `StatementCache` fallback; owner/worker attach and partition registration | `BrokerSegmentInUseError` (`owner_pid`), `BrokerAttachError` on attach/permission/worker-config failure |
| `src/rs/vertebra-core/src/shm/unix.rs` | `ShmRegion::create_file_backed` and `create_overflow_region` `/tmp/vtb-*` fallback (`VERTEBRA_OVERFLOW_BACKEND=tmp`), `open_named`, `unlink_now`, `shm_unlink_named` | Invalid prefix rejected with `ShmError::InvalidName`; unlinked `/tmp/vtb-*` path absent after drop |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/agent/mcp/test_proxy_branches.py src/py/tests/unit/framework/test_queue_backends_branches.py src/py/tests/unit/db/adapters/postgres/test_arrow_branches.py src/py/tests/unit/extensions/broker/test_shm_restricted_fallback.py \
  && uv run --no-sync mypy src/py/tests/unit/agent/mcp/test_proxy_branches.py src/py/tests/unit/framework/test_queue_backends_branches.py src/py/tests/unit/db/adapters/postgres/test_arrow_branches.py src/py/tests/unit/extensions/broker/test_shm_restricted_fallback.py \
  && uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_proxy_branches.py src/py/tests/unit/framework/test_queue_backends_branches.py src/py/tests/unit/db/adapters/postgres/test_arrow_branches.py src/py/tests/unit/extensions/broker/test_shm_restricted_fallback.py --cov=src/py/vertebra/agent/mcp/proxy --cov=src/py/vertebra/framework/queues/backends --cov=src/py/vertebra/db/adapters/postgres/arrow --cov=src/py/vertebra/extensions/broker/transport --cov-branch --cov-report=term-missing:skip-covered -q --tb=short \
  && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib shm::unix --quiet
```

## Acceptance Criteria

- All four Python branch-coverage suites pass `ruff check`, `mypy`, and `pytest -n auto` deterministically, and `cargo test -p vertebra-core --lib shm::unix` passes cleanly.
- Line and branch coverage of `mcp/proxy.py`, `queues/backends/`, `postgres/arrow.py`, `broker/transport.py`, and Rust `shm::unix` `/tmp/vtb-*` fallback rises significantly with zero orphan `/dev/shm` or `/tmp/vtb-*` artifacts.
- Every test verifies observable state, payload, or exception contracts against real production seams.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^monolith-queues]: `src/py/tests/unit/framework/test_queue_backends_and_channels.py`
