---
type: Task
id: "ch06-host-frameworks:t26"
chapter_id: ch06-host-frameworks
title: "Drop private names from Litestar __all__ tuples"
description: "Remove underscore-prefixed names from the litestar/offload.py and litestar/router.py __all__ tuples, with no other edits."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t02"
  - "ch06-host-frameworks:t09"
  - "ch06-host-frameworks:t17"
read_set:
  - "src/py/vertebra/extensions/litestar/offload.py::__all__"
  - "src/py/vertebra/extensions/litestar/router.py::__all__"
files:
  - src/py/vertebra/extensions/litestar/offload.py
  - src/py/vertebra/extensions/litestar/router.py
tests:
  - src/py/tests/unit/server/test_litestar_rust_offload.py
  - src/py/tests/unit/server/test_litestar_routing_acceleration.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
estimated_loc: 12
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Rule that underscore names in __all__ are private"
tags:
  - cleanup
  - layout
  - litestar
---

# Drop private names from Litestar `__all__` tuples

## Objective & Scope Boundary

`litestar/offload.py::__all__` lists nine underscore names and `litestar/router.py::__all__` lists `_unpack_route_handler_map_entry` (scout finding 11) [^scout]. Underscore names in a module `__all__` are private, and no user doc under `docs/` names these ten, so removing them needs no register row [^root-spec]. Class: `equivalent`.

Edit only the two `__all__` tuples. The helpers keep their names and stay in their modules. `fastpath.py` and the tests keep importing them by name, which works without `__all__`.

## Bounded Read Manifest

- `litestar/offload.py::__all__`.
- `litestar/router.py::__all__`.

## Contracts & Edge Cases

- Remove `_get_handler_after_response`, `_get_handler_exception_handlers`, `_get_handler_guards`, `_get_handler_middleware`, `_get_handler_opt`, `_get_handler_request_class`, `_is_default_local_filesystem`, `_rebuild_litestar_routing_trie`, and `_supports_v2_layer_resolution` from `offload.__all__`.
- Remove `_unpack_route_handler_map_entry` from `router.__all__`.
- Before editing, confirm with `git grep -n -F <name> -- docs` that no user doc names any of the ten. If one does, stop and record it under Root Spec Issues.
- No `CHANGELOG.md` entry; the names are private.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Handler guard, middleware, and opt reads | `test_litestar_rust_offload.py` | Passes unchanged |
| Route handler map entry unpack | `test_litestar_routing_acceleration.py` | Passes unchanged |
| Direct fast path | `test_litestar_direct_fastpath.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_litestar_rust_offload.py src/py/tests/unit/server/test_litestar_routing_acceleration.py src/py/tests/unit/server/test_litestar_direct_fastpath.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/litestar
```

## Acceptance Criteria

- Neither `__all__` contains an underscore name.
- `git diff` touches only the two `__all__` tuples.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Rule that underscore names in __all__ are private.
