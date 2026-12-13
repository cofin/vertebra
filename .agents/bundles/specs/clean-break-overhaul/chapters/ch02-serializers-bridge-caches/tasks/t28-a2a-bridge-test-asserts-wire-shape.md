---
type: Task
id: "ch02:t28"
chapter_id: ch02-serializers-bridge-caches
title: "Assert the A2A bridge request by its JSON wire shape"
description: "Make test_remote_a2a_bridge_sends_v03_slash_method compare the request after a JSON encode and decode, because to_json_builtins keeps tuple fields as tuples and the transport double sees the payload before it is encoded."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch02:t16"
read_set:
  - "src/py/tests/unit/agent/bridges/test_a2a.py:105-121"
  - "src/py/vertebra/agent/bridges/mcp.py:427-432"
  - "src/py/vertebra/agent/a2a/service.py:1686-1688"
  - "src/py/vertebra/utils/serializers/_json.py:353-355"
files: []
tests:
  - src/py/tests/unit/agent/bridges/test_a2a.py
estimated_loc: 10
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5c36c8a9
sources:
  - id: json-builtins
    resource: "repo:src/py/vertebra/utils/serializers/_json.py::to_json_builtins"
    title: "JSON-compatible builtins conversion"
  - id: a2a-bridge
    resource: "repo:src/py/vertebra/agent/bridges/mcp.py"
    title: "Remote A2A bridge tools"
tags:
  - tests
  - a2a
  - serializers
---

## Objective & Scope Boundary

`serialize_struct` returns `to_json_builtins(obj)`, which is `msgspec.to_builtins(..., str_keys=True)` and keeps a tuple field as a tuple[^json-builtins]. `send_v03` passes that dictionary to the transport, which encodes it to JSON, where a tuple and a list are the same array[^a2a-bridge]. The test's transport double compares the in-memory payload with a list and fails with `({...},) == [{...}]`.

This task makes the test assert the wire shape. Out of scope: any production file.

## Bounded Read Manifest

Read the ranges in `read_set`.

## Contracts & Edge Cases

In `test_remote_a2a_bridge_sends_v03_slash_method`, the `transport` double binds `wire = decode_json(encode_json_bytes(request))` and asserts `method`, `contextId`, `role`, and `parts` on `wire`. Import `decode_json` and `encode_json_bytes` from `vertebra.utils.serializers` at module level when the module does not already import them.

## Test Matrix

- `src/py/tests/unit/agent/bridges/test_a2a.py::test_remote_a2a_bridge_sends_v03_slash_method` passes.

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/agent/bridges/test_a2a.py
uv run --no-sync pytest src/py/tests/unit/agent/bridges/test_a2a.py -q --tb=short
```

## Acceptance Criteria

- The test asserts the JSON wire form of the request and passes.
