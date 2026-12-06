---
type: Task
id: "ch06-host-frameworks:t08"
chapter_id: ch06-host-frameworks
title: "Convert Litestar modules to the host binder"
description: "Replace the hand-written lazy host-base binding in seven Litestar modules with the _web/host_bind.py helper."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t07"
read_set:
  - "src/py/vertebra/extensions/_web/host_bind.py"
  - "src/py/vertebra/extensions/litestar/store.py::_get_store_class"
  - "src/py/vertebra/extensions/litestar/queues/shm_backend.py::__getattr__"
files:
  - src/py/vertebra/extensions/litestar/store.py
  - src/py/vertebra/extensions/litestar/channels.py
  - src/py/vertebra/extensions/litestar/security/jwt.py
  - src/py/vertebra/extensions/litestar/security/ingress.py
  - src/py/vertebra/extensions/litestar/vite/plugin.py
  - src/py/vertebra/extensions/litestar/email/backend.py
  - src/py/vertebra/extensions/litestar/queues/shm_backend.py
tests:
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_email.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_frontend.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: 4527f2d4
last_reviewed_commit: null
verification_evidence: "7 Litestar modules converted to _web/host_bind.py, 0 _CACHED_*_LOCK locks remain, 373 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: 4527f2d4
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - indirection
  - litestar
---

# Convert Litestar modules to the host binder

## Objective & Scope Boundary

Convert the lazy host-base binding in the seven listed Litestar modules to the helper from task t07 (scout finding 8, class `equivalent`) [^scout]. Delete each module's `_CACHED_*_LOCK`, cache global, `_get_*` builder, `__getattr__`, and `__dir__`, and keep the `TYPE_CHECKING` declarations.

## Bounded Read Manifest

- `_web/host_bind.py` (from t07).
- In each listed module, the block from its `_CACHED_*` globals through `__dir__`. Find them with `git grep -n '^def __getattr__' -- src/py/vertebra/extensions/litestar`.

## Contracts & Edge Cases

- `litestar/store.py::ResponseCacheStore` subclasses the bound `MemoryStore`. Keep that base order.
- Store classes set `__slots__ = ()`; keep that in the built class namespace.
- Module `__all__` lists stay unchanged.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Stores, channels backend, JWT and ingress mechanisms, Vite plugin, SES backend, SHM queue backend resolve | listed ecosystem tests | Passes unchanged |
| `ResponseCacheStore` is a subclass of `MemoryStore` | `test_drop_in_names_and_generics.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py src/py/tests/unit/extensions/test_litestar_ecosystem_security.py src/py/tests/unit/extensions/test_litestar_ecosystem_email.py src/py/tests/unit/extensions/test_litestar_ecosystem_frontend.py src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/extensions/test_litestar_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

## Acceptance Criteria

- `git grep -n '_CACHED_.*_LOCK = threading.Lock()' -- src/py/vertebra/extensions/litestar` returns only `litestar/fastpath.py::_DEFAULT_CODECS_LOCK`.
- The seven modules bind through `_web/host_bind.py`.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
