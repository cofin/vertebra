---
type: Task
id: "ch02-framework:t18"
chapter_id: ch02-framework
title: "Reorder framework subpackages and trim docstrings"
description: "Apply module and class layout order to the queues, email, di, auth, ssr, and inertia subpackages and realtime_auth.py, move single-class helpers onto their class, and trim restating property docstrings."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch02-framework:t04"
  - "ch02-framework:t13"
  - "ch02-framework:t16"
read_set:
  - "src/py/vertebra/framework/queues/"
  - "src/py/vertebra/framework/email/"
  - "src/py/vertebra/framework/di/"
  - "src/py/vertebra/framework/auth/"
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
files:
  - src/py/vertebra/framework/queues/
  - src/py/vertebra/framework/email/
  - src/py/vertebra/framework/di/
  - src/py/vertebra/framework/auth/
  - src/py/vertebra/framework/ssr/__init__.py
  - src/py/vertebra/framework/inertia/__init__.py
  - src/py/vertebra/framework/realtime_auth.py
tests:
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_email_providers.py
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_di_provider.py
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/framework/test_passkeys.py
  - src/py/tests/unit/framework/test_realtime_auth.py
  - src/py/tests/unit/framework/test_ssr.py
  - src/py/tests/unit/framework/test_inertia_middleware.py
estimated_loc: 400
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: b9e73c65
last_reviewed_commit: null
verification_evidence: "27 subpackage modules reordered, 48 property docstrings trimmed, 404 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: b9e73c65
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - framework
  - layout
  - docstrings
---

# Reorder framework subpackages and trim docstrings

## Objective & Scope Boundary

Class `equivalent`; mechanical. Apply the layout pattern [^layout-pattern] to the files listed in `files:` after all subpackage logic cuts (`t04`, `t05`, `t06`, `t08`, `t09`, `t13`) and the `queues/base.py` split (`t16`) are complete:

- Module order: docstring, imports, `TYPE_CHECKING`, `__all__`, public symbols, then private symbols.
- Class order: slots, `__init__`, properties, public methods, private methods.
- Move a module-level private helper used by one class onto that class as a private method or `staticmethod`.
- Trim property docstrings that restate the name ("Return the ...") to a short noun phrase that adds the unit, range, or meaning.

The scout found 24 of 54 files with a public symbol after a private one and 116 restating property docstrings [^scout-framework], including `queues/base.py`, `auth/oauth.py`, `auth/passkeys.py`, and `realtime_auth.py`.

## Bounded Read Manifest

- Files in `files:`
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md`

## Contracts & Edge Cases

- No logic edits; a diff hunk is a move or a docstring change.
- Moving a helper onto a class must not add an attribute lookup on a per-request path; keep such helpers at module level and record them.
- Keep `__all__` contents unchanged.

## Test Matrix

| Case | Test |
| --- | --- |
| Behavior unchanged | the test files in `tests:` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_oauth_pkce.py src/py/tests/unit/framework/test_passkeys.py src/py/tests/unit/framework/test_realtime_auth.py src/py/tests/unit/framework/test_ssr.py src/py/tests/unit/framework/test_inertia_middleware.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- Every listed file puts public symbols before private ones.
- No property docstring in the listed files starts with "Return the" followed by the property name.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
