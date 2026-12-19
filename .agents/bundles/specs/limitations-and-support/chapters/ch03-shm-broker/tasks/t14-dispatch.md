---
type: Task
id: "t14"
chapter_id: ch03-shm-broker
title: "Preserve named parameters and typed database failures"
description: "Preserve named parameters and typed database failures for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t03"]
read_set:
  - "src/py/vertebra/extensions/broker/transport.py:761-798"
  - "src/py/vertebra/extensions/broker/transport.py:1029-1052"
  - "src/py/vertebra/extensions/broker/dbrpc.py::DBRPCResponse"
  - "src/py/vertebra/_vertebra.pyi:2126-2172"
  - "src/py/tests/unit/extensions/broker/test_transport.py:808-865"
files: ["src/py/vertebra/extensions/broker/transport.py","src/py/vertebra/extensions/broker/dbrpc.py"]
tests: ["src/py/tests/unit/extensions/broker/test_transport.py"]
estimated_loc: 180
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::_BaseBrokerTransport"
    title: "Preserve named parameters and typed database failures"
tags: [broker, databases]
---
# Preserve named parameters and typed database failures

## Objective & Scope Boundary

Preserve named parameters and typed database failures. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/transport.py:761-798`
- `src/py/vertebra/extensions/broker/transport.py:1029-1052`
- `src/py/vertebra/extensions/broker/dbrpc.py::DBRPCResponse`
- `src/py/vertebra/_vertebra.pyi:2126-2172`
- `src/py/tests/unit/extensions/broker/test_transport.py:808-865`

## Contracts & Edge Cases

Add internal keyword request_id: int | None = None to _execute_dbrpc_impl. Allocate only when absent. Copy dictionaries to named_params with nil params. Keep positional sequences ordered. Add checked_response(frame: bytes, request_id: int) -> DBRPCResponse to dbrpc.py. Use expected_request_id and turn malformed or unmatched frames into DataError before status handling. For nonzero status allow only native DataError, IntegrityError, OperationalError, ProgrammingError, InterfaceError, NotSupportedError, QueryCancelledError and SerializationFailure by name. Default to DatabaseError. Preserve sqlstate and sanitized message. Keep BrokerAttachError for attachment.

Run with mocked `BrokerEngineRegistry.execute` (zero `make dev` rebuild needed here; live SQLite/DuckDB interop runs in `t25`). Include `ConnectionFailure`, `PoolExhaustedError`, `InternalError`, `NotFoundError` in error allowlist; attach `exc.sqlstate` post-construction; fail fast on unsupported broker dialects (`_DIALECT_TAGS` vs 8 capsules).

## Test Matrix

Exercise both public transports with reversed dictionary order and positional tuples. Assert named SQLite results and typed errors, unknown-class fallback, nullable SQLSTATE, mismatched ID and version despite success status.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_transport.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/transport.py src/py/vertebra/extensions/broker/dbrpc.py src/py/tests/unit/extensions/broker/test_transport.py
```

## Acceptance Criteria

- [x] Exercise both public transports with reversed dictionary order and positional tuples.
- [x] The listed checks pass without skipping the changed behavior.
