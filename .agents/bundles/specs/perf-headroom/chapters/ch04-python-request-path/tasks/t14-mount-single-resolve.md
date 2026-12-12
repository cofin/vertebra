---
type: Task
id: "perf-headroom:ch04:t14"
chapter_id: ch04-python-request-path
title: Mounted apps resolve each route once
description: MountedAppRunner.handle passes its route resolution to _dispatch_endpoint through a private ContextVar, so 404, 405, discovery, and child-mount requests resolve once per nesting level.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t03"]
read_set:
  - src/py/vertebra/server/_vertebra_mount.py
  - src/py/tests/unit/server/test_vertebra_mount.py
  - src/py/vertebra/server/_route_matcher.py
files:
  - src/py/vertebra/server/_vertebra_mount.py
tests:
  - src/py/tests/unit/server/test_vertebra_mount.py
estimated_loc: 140
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: handle
    resource: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner.handle
    title: "First resolve"
  - id: endpoint
    resource: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner._dispatch_endpoint
    title: "Second resolve"
  - id: precedence
    resource: repo:src/py/vertebra/server/_route_matcher.py::mount_takes_precedence
    title: "Child-mount precedence shared with the test client"
tags: [mounts, routing, performance]
---

# ch04:t14 — Mounted Apps Resolve Each Route Once

## Objective & Scope Boundary

Mounted-app 404, 405, discovery, and child-mount requests resolve their route once per nesting level instead of twice (R4.9) [^handle] [^endpoint].
Route hits already resolve once, because `_dispatch_endpoint` finds their handler id first. At the plan commit `handle` strips the prefix by slicing, resolves the stripped path, and asks `_child_for` whether a child mount takes it; `_child_for` delegates that decision to `mount_takes_precedence` [^precedence]. `_dispatch_endpoint` then resolves the same path again for every request that is not a route hit.

## Bounded Read Manifest

- `src/py/vertebra/server/_vertebra_mount.py` — re-read `MountedAppRunner.__init__`, `handle`, `_dispatch_endpoint`, `_current_matcher`, `_child_for`, and `_dispatch_child`. Stop for `/flow:revise` if `handle` no longer resolves before the pipeline or `_dispatch_endpoint` no longer re-resolves.
- `src/py/vertebra/server/_route_matcher.py` — `RouteMatcher.resolve` and `mount_takes_precedence`, to confirm the stashed resolution is the value `_child_for` reads.

## Contracts & Edge Cases

1. `_vertebra_mount.py` already lacks `from __future__ import annotations`; no annotation step.
2. Add module-level `_MOUNT_RESOLUTION: Final[ContextVar[tuple[Request, RouteResolution] | None]] = ContextVar("_vertebra_mount_resolution", default=None)`.
3. In `handle`, when `handler_id` is `0`, set `token = _MOUNT_RESOLUTION.set((nested, resolution))` before `await self._pipeline(nested)` and call `_MOUNT_RESOLUTION.reset(token)` in a `finally` that wraps the existing `try`/`except`. Route hits set nothing.
4. In `_dispatch_endpoint`, after the handler-id check, read `stash = _MOUNT_RESOLUTION.get()`. Use `stash[1]` when `stash is not None and stash[0] is request`; otherwise call `self._current_matcher().resolve(...)` as today.
5. A nested runner sets and resets its own value inside the parent's `_dispatch_endpoint`, after the parent has read its stash, so levels never see each other's value.
6. Middleware that passes a new request object to the next handler fails the identity check and gets a fresh resolve, as today.
7. A discovery document published between `handle` and `_dispatch_endpoint` is answered from the first resolution. The window is the same one a single request already has between routing and the handler.

## Test Matrix

In `test_vertebra_mount.py`, wrapping the runner's matcher in a delegating object that counts `resolve` calls:

| Test | Assertion |
| --- | --- |
| 404 | One `resolve` call; status and body unchanged |
| 405 | One call; `allow` header unchanged |
| Discovery document | One call; status, headers, and body unchanged |
| Child mount | One call at each level; the child's response is returned |
| Middleware replaces the request | Two calls; the response follows the replacement request |
| Route hit | One call, as before |
| Context isolation | After `handle` returns or raises, `_MOUNT_RESOLUTION.get()` is `None` |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server/_vertebra_mount.py src/py/tests/unit/server/test_vertebra_mount.py
uv run --no-sync mypy src/py/vertebra/server/_vertebra_mount.py
uv run --no-sync pytest src/py/tests/unit/server/test_vertebra_mount.py -q --tb=short
```

Benchmark: `mounted_app_not_found` and `mounted_app_route_hit` with the chapter's measurement protocol. The keep rule applies to `mounted_app_not_found`; `mounted_app_route_hit` must not be slower than its before median by more than the spread.

## Acceptance Criteria

- Every row passes.
- `mounted_app_not_found` improves by more than the spread, or the stash is restored with the result recorded. The commit body records both cases.

[^handle]: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner.handle
[^endpoint]: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner._dispatch_endpoint
[^precedence]: repo:src/py/vertebra/server/_route_matcher.py::mount_takes_precedence
