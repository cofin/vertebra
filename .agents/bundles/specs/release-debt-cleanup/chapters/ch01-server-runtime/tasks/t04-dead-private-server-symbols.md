---
type: Task
id: "ch01-server-runtime:t04"
chapter_id: ch01-server-runtime
title: "Delete dead private server symbols"
description: "Delete RouteFastPathTable from server/_fastpath_core.py and create_webtransport_dispatcher from server/_webtransport.py, with their tests."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/server/_fastpath_core.py::RouteFastPathTable"
  - "src/py/vertebra/server/_webtransport.py::create_webtransport_dispatcher"
  - "src/py/vertebra/server/_webtransport.py::WebTransportDispatcher"
files:
  - src/py/vertebra/server/_fastpath_core.py
  - src/py/vertebra/server/_webtransport.py
  - src/py/tests/unit/server/test_routing.py
  - src/py/tests/unit/server/test_webtransport.py
tests:
  - src/py/tests/unit/server/test_routing.py
  - src/py/tests/unit/server/test_webtransport.py
estimated_loc: 70
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 3af12431
last_reviewed_commit: null
verification_evidence: "pytest test_routing + test_webtransport 67/67, ruff/mypy exit 0, zero RouteFastPathTable/create_webtransport_dispatcher hits"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 3af12431
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 14, server part"
tags:
  - server
  - dead-code
---

# Delete dead private server symbols

## Objective & Scope Boundary

Two names in private modules have no production caller and no docs entry [^scout]. Delete them and their tests. Class: `behavior_change`, internal.

Not in scope: `_asgi/_runner.py::_InlineAsgiRequest`, which `AsgiRunner.handle_path` uses (`t10` replaces it). `cli/theme.py` block registry (`t14`) is deferred.

## Bounded Read Manifest

- `src/py/vertebra/server/_fastpath_core.py::RouteFastPathTable` and `__all__`.
- `src/py/vertebra/server/_webtransport.py::create_webtransport_dispatcher`, `WebTransportDispatcher`, and `__all__`.
- `test_routing.py` test that builds `RouteFastPathTable()`; `test_webtransport.py` test that calls `create_webtransport_dispatcher`.

## Contracts & Edge Cases

- Prove each deletion first: `git grep -n -F RouteFastPathTable` and `git grep -n -F create_webtransport_dispatcher` must show only the defining module, its `__all__`, and the tests above. Check `docs/`, `.agents/bundles/knowledge/`, and `src/rs/` too.
- If either name appears in docs or knowledge, stop and mark this task blocked on a new register row.
- `WebTransportDispatcher` stays. In `test_webtransport.py`, keep the dispatcher half of the shared test and delete the factory half.
- Delete imports that become unused.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Routing suite | `test_routing.py` without the table test | Passes |
| WebTransport suite | `test_webtransport.py` dispatcher test only | Passes |
| Repo search | `git grep -n -F RouteFastPathTable` | No hits |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_routing.py src/py/tests/unit/server/test_webtransport.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server src/py/tests/unit/server
```

## Acceptance Criteria

- Neither name appears anywhere in the repository except `CHANGELOG.md`.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 14, server part.
