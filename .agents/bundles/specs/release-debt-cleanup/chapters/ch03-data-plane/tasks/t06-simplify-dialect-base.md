---
type: Task
id: "ch03-data-plane:t06"
chapter_id: ch03-data-plane
title: "Simplify shared SQLAlchemy dialect base"
description: "Read __cause__ directly, keep one SQLAlchemy-boundary except in is_disconnect, inline _is_disconnect_common, and merge the twin import_dbapi binders."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/_base.py
tests:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 7c777fa8
last_reviewed_commit: null
verification_evidence: "direct __cause__, single except Exception in is_disconnect, shared __init_subclass__, 355 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 7c777fa8
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: dialect-base
    resource: src/py/vertebra/extensions/sqlalchemy/dialects/_base.py
    title: "Shared dialect mixins"
tags:
  - sqlalchemy
  - dialects
  - duplication
---

# Simplify shared SQLAlchemy dialect base

## Objective & Scope Boundary

Remove over-checks and copies in the shared dialect module (scout findings 7 and 8)[^scout][^dialect-base]. Class: `equivalent`.

## Bounded Read Manifest

- `_is_grpc_unavailable`, `_extract_sqlstate`, `_extract_vendor_code`: `getattr(x, "__cause__", None)`.
- `_is_disconnect_common`: only caller is `_CommonDialectMixin.is_disconnect`.
- `_CommonDialectMixin.is_disconnect`: second `try/except Exception: return False`.
- `_SyncDialectMixin.__init_subclass__` and `_AsyncDialectMixin.__init_subclass__`: identical bodies apart from the class name.

## Contracts & Edge Cases

- Replace `getattr(exc, "__cause__", None)` with `exc.__cause__` in all five sites. Keep `getattr(e, "orig", None)`; `orig` is a SQLAlchemy attribute that may be absent.
- Move the `_is_disconnect_common` body into `is_disconnect`. Keep exactly one `except Exception: return False`; `is_disconnect` is a SQLAlchemy callback boundary.
- Move `__init_subclass__` to `_CommonDialectMixin`. Each mixin sets a `_dbapi_mixin: ClassVar[type]` naming itself, and the shared hook binds `import_dbapi` from `cls._dbapi_mixin.__dict__`.
- Keep `do_terminate` and its `terminate` probe; it reads third-party objects (keep list).

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| SQLSTATE `08006` on `__cause__` | Wrapped error | `is_disconnect` is `True`. |
| Serialization failure | SQLSTATE `40001` | `False`. |
| Subclass without `import_dbapi` | Sync and async dialect classes | Each binds its own mixin's `import_dbapi`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `grep -n '__cause__", None' src/py/vertebra/extensions/sqlalchemy/dialects/_base.py` returns nothing.
- `_is_disconnect_common` no longer exists, and `_base.py` has one `except Exception`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^dialect-base]: `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py` — Shared dialect mixins.
