---
type: Task
id: "t03"
chapter_id: ch03-shm-broker
title: "Validate positional Python frames and correlate replies"
description: "Validate positional Python frames and correlate replies for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/broker/dbrpc.py:20-165"
  - "src/py/tests/unit/extensions/broker/test_transport.py:557-679"
files: ["src/py/vertebra/extensions/broker/dbrpc.py"]
tests: ["src/py/tests/unit/extensions/broker/test_transport.py"]
estimated_loc: 175
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/dbrpc.py::DBRPCRequest"
    title: "Validate positional Python frames and correlate replies"
tags: [broker, databases]
---
# Validate positional Python frames and correlate replies

## Objective & Scope Boundary

Validate positional Python frames and correlate replies. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/dbrpc.py:20-165`
- `src/py/tests/unit/extensions/broker/test_transport.py:557-679`

## Contracts & Edge Cases

Keep array_like structs and <HBQIQ. Set version 2. Preserve operations 1–9 and add RELEASE_SAVEPOINT=10 and ROLLBACK_TO_SAVEPOINT=11. Append named_params: dict[str, Any] | None = None after chunk_rows. Reject simultaneous non-null params and named_params even when empty. Append version: int = 2, has_more: bool = False, sqlstate: str | None = None after error_message. Require exact wire lengths 10 and 12 despite defaults. Add keyword-only expected_request_id: int | None = None to decode_dbrpc_response. Reject malformed non-null SQLSTATE outside [A-Z0-9]{5}. Reject mismatches and non-v2 responses with ValueError before returning data. Keep header comparisons.

Verify raw MsgPack array length prefix (`0x9a`/`0x9c`) before `msgspec` decode so defaults cannot silently accept truncated v1 9-element frames.

## Test Matrix

Use EXECUTE with ID 42, lease (0,1), SQL SELECT ?, params [7], nil savepoint, zero chunk_rows and nil named_params. Expect header hex 0200012a00000000000000000000000100000000000000 and body 9a02012a0001a853454c454354203f9107c000c0. Count success 1 encodes as 9c2a0001c0c0c0c0c0c002c2c0. Reject maps, extra or missing fields, old versions, wrong ID and malformed metadata. Round-trip named-only Unicode keys, errors and all operations.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_transport.py -k dbrpc
uv run --no-sync ruff check src/py/vertebra/extensions/broker/dbrpc.py src/py/tests/unit/extensions/broker/test_transport.py
```

## Acceptance Criteria

- [x] Use EXECUTE with ID 42, lease (0,1), SQL SELECT ?, params [7], nil savepoint, zero chunk_rows and nil named_params.
- [x] The listed checks pass without skipping the changed behavior.
