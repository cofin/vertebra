---
type: Task
id: "t02"
chapter_id: ch04-agent-and-apex
title: "Stop continuations and account for every hop"
description: "Stop continuations and account for every hop and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t01"]
read_set:
  - "src/py/vertebra/agent/providers/_http.py::stream_batches"
  - "src/py/vertebra/agent/providers/_http.py:130-232"
  - "src/py/tests/unit/agent/providers/test_http.py:43-82"
files: ["src/py/vertebra/agent/providers/_http.py"]
tests: ["src/py/tests/unit/agent/providers/test_http.py"]
estimated_loc: 161
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 20626e04
sources:
  - id: seam
    resource: "repo:src/py/vertebra/agent/providers/_http.py::stream_batches"
    title: "Stop continuations and account for every hop"
tags: [agents, compatibility]
---
# Stop continuations and account for every hop

## Objective & Scope Boundary

Stop continuations and account for every hop through `stream_batches`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/agent/providers/_http.py::stream_batches`
- `src/py/vertebra/agent/providers/_http.py:130-232`
- `src/py/tests/unit/agent/providers/test_http.py:43-82`

## Contracts & Edge Cases

Add keyword-only `max_hops: int = 16` to stream_batches. Count the first request as one. Reject invalid limits or a further token at the limit with ValueError. Close each opened stream once on replacement, failure, early exit or cancellation. Withhold tool calls until terminal success. Missing usage on any hop makes usage None. Sum cache writes and cost independently only when every hop supplies the field. Preserve zero, final model and finish reason, merged replay and one raw_started marker.

Replace `O(N)` `deltas.insert(0, ...)` (`_http.py:157`) with `[first, *rest]`.

## Test Matrix

Two permitted responses never open a third stream. Drive stream_batches with scripted native batches. Check complete sums, zero, missing middle usage, partial writes, missing cost, cancellation, failed opening and no tools on exhaustion.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/agent/providers/test_http.py
uv run --no-sync ruff check src/py/vertebra/agent/providers/_http.py src/py/tests/unit/agent/providers/test_http.py
```

## Acceptance Criteria

- [ ] Two permitted responses never open a third stream.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
