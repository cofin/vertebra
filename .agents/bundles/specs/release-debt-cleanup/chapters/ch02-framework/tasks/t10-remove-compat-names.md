---
type: Task
id: "ch02-framework:t10"
chapter_id: ch02-framework
title: "Remove enable_iap, refill_rate_per_sec, and Native aliases (PA-06)"
description: "Delete SecurityConfig.enable_iap, the RateLimitGuard refill_rate_per_sec argument and property, and the NativeJWTGuard and NativeRateLimiter import aliases from security.py while keeping EmailService.send intact."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-framework:t03"
  - "ch02-framework:t07"
read_set:
  - "src/py/vertebra/framework/security.py::SecurityConfig"
  - "src/py/vertebra/framework/security.py::SecurityPlugin.__init__"
  - "src/py/vertebra/framework/security.py::RateLimitGuard"
  - "src/py/vertebra/framework/security.py::JWTAuthGuard"
  - "src/py/vertebra/extensions/litestar/security/ratelimit.py"
files:
  - src/py/vertebra/framework/security.py
  - src/py/vertebra/extensions/litestar/security/ratelimit.py
  - docs/usage/framework-features.md
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
tests:
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
estimated_loc: 95
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 8286dbdd
last_reviewed_commit: null
verification_evidence: "PA-06 enable_iap/refill_rate_per_sec/Native* removed (EmailService.send kept), 301 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 8286dbdd
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and requirements R1-R9"
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - security
  - public-change
---

# Remove `enable_iap`, `refill_rate_per_sec`, and `Native*` aliases (PA-06)

## Objective & Scope Boundary

Class `behavior_change`, public (approved PA-06) [^root-spec] [^scout-framework]. Runs after `t03` and `t07` (keeping `CHANGELOG.md` serialized) and before `t11` and the `t14` split of `security.py`. **`EmailService.send` is explicitly preserved** because `docs/usage/queues-and-realtime.md:371` and `extensions/django/mail.py:371` use it; `framework/email/base.py` and `extensions/django/mail.py` stay untouched.

- **`enable_iap`:** delete the field from `SecurityConfig`, the `elif self._config.enable_iap` branch in `SecurityPlugin.__init__`, and the "legacy" note on `jwt_audience` in `security.py`. Users pass `iap=IapConfig(...)`.
- **`refill_rate_per_sec`:** delete the keyword and the property from `RateLimitGuard` in `security.py`. In `extensions/litestar/security/ratelimit.py`, keep that class's own public `refill_rate_per_sec` argument and property, and pass it to `RateLimitGuard(capacity, refill_rate)` positionally. Read `self._guard.refill_rate` in its property.
- **`Native*` aliases:** replace `JWTGuard as NativeJWTGuard` and `RateLimiter as NativeRateLimiter` in `security.py` with `from vertebra import _vertebra` and use `_vertebra.JWTGuard` and `_vertebra.RateLimiter`.
- Remove `enable_iap` from `docs/usage/framework-features.md` and show the `iap=IapConfig(...)` form.
- Rewrite or delete the tests in `files:` that use the removed names.
- `CHANGELOG.md`: add one entry naming `SecurityConfig.enable_iap`, `RateLimitGuard(refill_rate_per_sec=...)`, and the `NativeJWTGuard` and `NativeRateLimiter` aliases, with the replacement for each.
- Knowledge: in `subdomains.md`, drop `enable_iap` from the `SecurityPlugin` row and name `iap=IapConfig(...)`, in present tense.
- R10 note: `extensions/litestar/security/ratelimit.py` and `src/py/tests/unit/extensions/test_litestar_ecosystem_security.py` sit outside this chapter. This task edits them only as callers of the removed names.

## Bounded Read Manifest

- Symbols in `read_set`
- `git grep -n 'enable_iap\|refill_rate_per_sec\|NativeJWTGuard\|NativeRateLimiter' -- src/py/vertebra docs .agents/bundles/knowledge`

## Contracts & Edge Cases

- `SecurityConfig(enable_iap=True)` fails at struct construction with msgspec's unknown-field error.
- `EmailService.send` remains untouched on `EmailService` and in `extensions/django/mail.py`.
- The Litestar wrapper's public `refill_rate_per_sec` stays; `ch06-host-frameworks` owns that surface.

## Test Matrix

| Case | Test |
| --- | --- |
| IAP configured through `iap=IapConfig(...)` | `test_framework_subdomains.py`; delete the `enable_iap` case |
| `RateLimitGuard(capacity, refill_rate)` works | `test_security.py` |
| Litestar rate-limit wrapper still exposes `refill_rate_per_sec` | `test_litestar_ecosystem_security.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_framework_subdomains.py src/py/tests/unit/extensions/test_litestar_ecosystem_security.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework src/py/vertebra/extensions/litestar/security/ratelimit.py src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
```

## Acceptance Criteria

- `git grep -n 'enable_iap\|NativeJWTGuard\|NativeRateLimiter' -- src docs` returns no hits outside `CHANGELOG.md`; `git grep -n enable_iap .agents/bundles/knowledge` returns none.
- `EmailService.send` remains intact.
- `CHANGELOG.md` has the PA-06 entry.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
