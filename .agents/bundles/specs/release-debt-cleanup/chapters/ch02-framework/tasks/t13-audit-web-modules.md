---
type: Task
id: "ch02-framework:t13"
chapter_id: ch02-framework
title: "Cut R1, R2, and R3 sites in stores, dev, and inertia"
description: "Apply concrete R1, R2, and R3 cuts in framework/stores.py, framework/dev.py, and framework/inertia/__init__.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/stores.py"
  - "src/py/vertebra/framework/dev.py"
  - "src/py/vertebra/framework/inertia/__init__.py"
files:
  - src/py/vertebra/framework/stores.py
  - src/py/vertebra/framework/dev.py
  - src/py/vertebra/framework/inertia/__init__.py
tests:
  - src/py/tests/unit/framework/test_cache_store.py
  - src/py/tests/unit/framework/test_dev_middleware.py
  - src/py/tests/unit/framework/test_inertia_middleware.py
estimated_loc: 140
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 09b847c5
last_reviewed_commit: null
verification_evidence: "typed stores drivers, narrowed dev catches, shared _BaseInertiaMiddleware helpers, 82 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 09b847c5
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and requirements R1-R9"
tags:
  - framework
  - frontend
  - audit
---

# Cut R1, R2, and R3 sites in `stores.py`, `dev.py`, and `inertia/__init__.py`

## Objective & Scope Boundary

Class `equivalent` only [^scout-framework] [^root-spec]. Apply the concrete R1, R2, and R3 cuts identified in `framework/stores.py`, `framework/dev.py`, and `framework/inertia/__init__.py`. The other audited web modules (`openapi.py`, `vite.py`, `htmx.py`, `auth/oauth.py`, `auth/passkeys.py`, `realtime_auth.py`) are clean for R1–R4 and stay untouched here (layout moves live in `t17` and `t18`).

## Bounded Read Manifest

- `src/py/vertebra/framework/stores.py` (lines 45–70, 115–170, 230–270, 395–410).
- `src/py/vertebra/framework/dev.py` (lines 205–230, 300–325).
- `src/py/vertebra/framework/inertia/__init__.py` (lines 525–625, 660–755).

## Contracts & Edge Cases

Apply every concrete cut below:

| File | Site | Pattern | Cut |
| --- | --- | --- | --- |
| `framework/stores.py` | `:47,61,65,120,162,235,264,399` | R1 (`Any` driver typing and redundant `hasattr` probes) | Type `driver: AsyncValkeyDriver \| AsyncRedisDriver \| None` and `__aenter__ -> Self`; remove redundant `hasattr` checks for `add_invalidation_listener`, `pttl`, and `close` |
| `framework/dev.py` | `:212-225` | R2 (broad `except` covering `send_response`) | Narrow the `pkgutil.get_data` catch to `except OSError: continue`, keeping `await self.send_response(...)` outside the `try` block |
| `framework/dev.py` | `:306-316` | R2 (broad `except` covering `send`) | Narrow the `decode_json(text)` catch to `except (msgspec.DecodeError, ValueError):`, keeping `await send(...)` outside the `try` block |
| `framework/inertia/__init__.py` | `:530-556,590-616` | R3 (duplicate version-conflict and JSON response logic) | Extract `_check_version_conflict` and `_build_json_response` onto `_BaseInertiaMiddleware` |
| `framework/inertia/__init__.py` | `:668,699,744` | R1 (`getattr` on `ssr_client`) | Replace `getattr(ssr_client, "render", None)` with direct `ssr_client.render` |

Keep:

- `inertia/__init__.py` request query probes (`query_string`, `query`, `raw_query`) for host-framework request objects.
- Public signatures across all three modules.

## Test Matrix

| Case | Test |
| --- | --- |
| Store get, set, expire, invalidation, and close on each backend | `test_cache_store.py` |
| Dev middleware static asset read errors and invalid JSON decode | `test_dev_middleware.py` |
| Inertia version conflict (409), JSON responses, and SSR rendering | `test_inertia_middleware.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_cache_store.py src/py/tests/unit/framework/test_dev_middleware.py src/py/tests/unit/framework/test_inertia_middleware.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- All five concrete rows in the table above are cut as specified.
- `framework/dev.py` keeps `await self.send_response(...)` and `await send(...)` outside the narrowed `try` blocks.
- `framework/inertia/__init__.py` has no `getattr(ssr_client, "render", None)` call.
- No public signature changes; listed tests and Ruff pass.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
