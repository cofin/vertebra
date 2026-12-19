---
type: Task
id: "t17"
chapter_id: ch04-agent-and-apex
title: "Reject stale offline updates before writes"
description: "Reject stale offline updates before writes and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t15"]
read_set:
  - "src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine"
  - "src/py/vertebra/extensions/apex/bridge.py:149-178"
  - "src/py/vertebra/extensions/apex/bridge.py:200-289"
  - "src/py/tests/unit/extensions/apex/test_apex.py:216-260"
  - "src/py/tests/unit/extensions/apex/test_apex.py:921-970"
  - "src/py/tests/unit/extensions/apex/test_apex.py:1079-1092"
files: ["src/py/vertebra/extensions/apex/bridge.py"]
tests:
  - "src/py/tests/unit/extensions/apex/test_apex_sync.py"
  - "src/py/tests/unit/extensions/apex/test_apex.py"
estimated_loc: 129
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5fdab9df
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine"
    title: "Reject stale offline updates before writes"
tags: [apex, compatibility]
---
# Reject stale offline updates before writes

## Objective & Scope Boundary

Reject stale offline updates before writes through `ApexOfflineSyncEngine`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/bridge.py::ApexOfflineSyncEngine`
- `src/py/vertebra/extensions/apex/bridge.py:149-178`
- `src/py/vertebra/extensions/apex/bridge.py:200-289`
- `src/py/tests/unit/extensions/apex/test_apex.py:216-260`
- `src/py/tests/unit/extensions/apex/test_apex.py:921-970`
- `src/py/tests/unit/extensions/apex/test_apex.py:1079-1092`

## Contracts & Edge Cases

For registered resource keys require an exact nonblank ETag, including within one batch. Reject supplied tags for unknown keys. Permit untagged untracked set_item under existing HLC rules. Require registered matches for row_upsert, row_delete and duality_patch. Record rejections only in conflict_ids. Rotate tracked tags after acceptance, stage watermarks until successful persistence and retain bounded caches. Serialize concurrent sync_batch calls on one engine with an instance asyncio.Lock. Do not claim distributed concurrency control.

Explicitly migrate `test_apex.py:262-275` (`mut-row-ok`) to the tracked ETag contract.

## Test Matrix

Two concurrent updates with the same registered version produce one write. Check missing, blank, unknown, stale and correct tags. Failed persistence permits retry. Untracked page items reject equal timestamps.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/apex/test_apex.py
uv run --no-sync ruff check src/py/vertebra/extensions/apex/bridge.py src/py/tests/unit/extensions/apex/test_apex.py
```

## Acceptance Criteria

- [x] Two concurrent updates with the same registered version produce one write.
- [x] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
