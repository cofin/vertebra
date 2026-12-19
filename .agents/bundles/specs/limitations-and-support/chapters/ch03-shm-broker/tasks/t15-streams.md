---
type: Task
id: "t15"
chapter_id: ch03-shm-broker
title: "Consume every row and Arrow response in order"
description: "Consume every row and Arrow response in order."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t14"]
read_set:
  - "src/py/vertebra/extensions/broker/_stream.py:36-165"
  - "src/py/vertebra/extensions/broker/_stream.py:179-225"
  - "src/py/vertebra/extensions/broker/_stream.py:246-285"
  - "src/py/tests/unit/extensions/broker/test_transport.py:757-807"
  - "src/py/tests/unit/extensions/broker/test_transport.py:944-992"
  - "src/py/tests/unit/extensions/broker/test_transport.py:1179-1215"
files: ["src/py/vertebra/extensions/broker/_stream.py"]
tests:
  - "src/py/tests/unit/extensions/broker/test_stream.py"
estimated_loc: 205
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/_stream.py::_BaseBrokerStream"
    title: "Consume every row and Arrow response in order"
tags: [broker, databases]
---
# Consume every row and Arrow response in order

## Objective & Scope Boundary

Consume every row and Arrow response in order. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/_stream.py:36-165`
- `src/py/vertebra/extensions/broker/_stream.py:179-225`
- `src/py/vertebra/extensions/broker/_stream.py:246-285`
- `src/py/tests/unit/extensions/broker/test_transport.py:757-807`
- `src/py/tests/unit/extensions/broker/test_transport.py:944-992`
- `src/py/tests/unit/extensions/broker/test_transport.py:1179-1215`

## Contracts & Edge Cases

Preserve mapping keys. Use one stream request ID across EXECUTE, FETCH_CHUNK, CANCEL and CLOSE. Use checked_response for native control replies and correlation for encoded sources. Only has_more=false ends a framed stream after yielding that frame. Iterator exhaustion ends raw string sources. Reject premature EOF after true with DataError. Close once on exhaustion after the final consumer advances, explicit close or context exit. Cancel once, invoke on_cancel even on dispatch failure, quarantine on failure and surface the first error after cleanup. Offload blocking calls on the async path. Cancelling an await does not stop the worker. Retain lease and result ownership until the worker finishes or the backend confirms no more results can arrive. Release any late Arrow region before reuse. Quarantine the lease if cleanup cannot be confirmed. Propagate cancellation after cleanup.

Place new stream tests in `test_stream.py` (decoupled from `test_transport.py`). Lock `chunk_source` correlation onto the first frame's `request_id` and always quarantine on `cancel()`.

## Test Matrix

Exercise both iterators with short and empty intermediate rows, exact final pages, multiple Arrow handles, source failure, failed callback and nonzero cancel. Assert call order, one control operation, lease state and no fetch past false.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_transport.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/_stream.py src/py/tests/unit/extensions/broker/test_transport.py
```

## Acceptance Criteria

- [ ] Pause EXECUTE and FETCH_CHUNK separately at a barrier. Cancel the consumer and verify the lease stays unavailable. Release the worker and verify no late region survives and no second cleanup runs.

- [ ] Exercise both iterators with short and empty intermediate rows, exact final pages, multiple Arrow handles, source failure, failed callback and nonzero cancel.
- [ ] The listed checks pass without skipping the changed behavior.
