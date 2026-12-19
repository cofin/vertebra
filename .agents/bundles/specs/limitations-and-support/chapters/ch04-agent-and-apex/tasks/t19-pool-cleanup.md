---
type: Task
id: "t19"
chapter_id: ch04-agent-and-apex
title: "Remove session metadata before pool return"
description: "Remove session metadata before pool return and verify the public behavior offline."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t18"]
read_set:
  - "src/py/vertebra/extensions/apex/session.py::OracleSessionManager"
  - "src/py/vertebra/extensions/apex/session.py:241-340"
  - "src/py/tests/unit/extensions/apex/test_apex.py:44-84"
  - "src/py/tests/unit/extensions/apex/test_apex.py:491-540"
  - "src/py/tests/unit/extensions/apex/test_apex.py:1016-1058"
files: ["src/py/vertebra/extensions/apex/session.py"]
tests:
  - "src/py/tests/unit/extensions/apex/test_apex_session.py"
estimated_loc: 157
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5fdab9df
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/apex/session.py::OracleSessionManager"
    title: "Remove session metadata before pool return"
tags: [apex, compatibility]
---
# Remove session metadata before pool return

## Objective & Scope Boundary

Remove session metadata before pool return through `OracleSessionManager`.[^seam] Change only the listed implementation and tests. Keep unrelated defaults intact.

## Bounded Read Manifest

- `src/py/vertebra/extensions/apex/session.py::OracleSessionManager`
- `src/py/vertebra/extensions/apex/session.py:241-340`
- `src/py/tests/unit/extensions/apex/test_apex.py:44-84`
- `src/py/tests/unit/extensions/apex/test_apex.py:491-540`
- `src/py/tests/unit/extensions/apex/test_apex.py:1016-1058`

## Contracts & Edge Cases

Cover attribute assignment and attach inside the cleanup boundary of acquire_scoped. Clear CLIENT_INFO with DBMS_APPLICATION_INFO.SET_CLIENT_INFO(NULL) in detach SQL alongside existing VPD cleanup. Reset module, action, client_identifier, ecid and optional econtext_id and client_info to None. Mirror resets through set_session_attrs when available. Shield teardown from cancellation. For partial attach, failed detach or reset evict the connection, falling back to close. Preserve the original failure and report secondary cleanup failures through sanitized exception chaining.

Restrict `set_session_attrs` kwargs to `(client_identifier, module, action, ecid)` and clear with empty strings `""` matching `ch02:t22` (`vertebra-oracle/src/client/worker.rs`).

## Test Matrix

No metadata survives success, a body exception or cancellation. Reuse a fake pooled connection across two owners. Inject attach, detach and eviction failures. Verify eviction or close before release and inspect clear SQL.

## Verification

Run the focused suite and lint the changed paths.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/apex/test_apex.py
uv run --no-sync ruff check src/py/vertebra/extensions/apex/session.py src/py/tests/unit/extensions/apex/test_apex.py
```

## Acceptance Criteria

- [ ] No metadata survives success, a body exception or cancellation.
- [ ] The remaining matrix cases pass without skips or external services. Both commands exit successfully.
