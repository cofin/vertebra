---
type: Task
id: "ch02-framework:t10"
chapter_id: ch02-framework
title: "Remove enable_iap, refill_rate_per_sec, EmailService.send, and Native aliases (PA-06)"
description: "Delete SecurityConfig.enable_iap, the RateLimitGuard refill_rate_per_sec argument and property, EmailService.send, and the NativeJWTGuard and NativeRateLimiter import aliases, and update their callers and docs."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-framework:t09"
read_set:
  - "src/py/vertebra/framework/security/_config.py::SecurityConfig"
  - "src/py/vertebra/framework/security/plugin.py::SecurityPlugin.__init__"
  - "src/py/vertebra/framework/security/rate_limit.py::RateLimitGuard"
  - "src/py/vertebra/framework/security/jwt.py::JWTAuthGuard"
  - "src/py/vertebra/framework/email/base.py::EmailService"
  - "src/py/vertebra/extensions/litestar/security/ratelimit.py"
  - "src/py/vertebra/extensions/django/mail.py"
files:
  - src/py/vertebra/framework/security/_config.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/framework/security/rate_limit.py
  - src/py/vertebra/framework/security/jwt.py
  - src/py/vertebra/framework/email/base.py
  - src/py/vertebra/extensions/litestar/security/ratelimit.py
  - src/py/vertebra/extensions/django/mail.py
  - docs/usage/framework-features.md
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/framework/test_email_providers.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/subdomains.md
tests:
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/framework/test_email_providers.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
estimated_loc: 120
plan_revision: 1
plan_commit: 83450587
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
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and requirements R1-R9"
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - security
  - email
  - public-change
---

# Remove enable_iap, refill_rate_per_sec, EmailService.send, and Native aliases (PA-06)

## Objective & Scope Boundary

Class `behavior_change`, public (PA-06) [^root-spec]. This task runs after `t09`, on the `security/` package from `t14` and the layout from `t17`.

- **`enable_iap`:** delete the field from `SecurityConfig` in `security/_config.py`, the `elif self._config.enable_iap` branch in `SecurityPlugin.__init__` in `security/plugin.py`, and the "legacy" note on `jwt_audience`. Users pass `iap=IapConfig(...)`.
- **`refill_rate_per_sec`:** delete the keyword and the property from `RateLimitGuard` in `security/rate_limit.py`. In `extensions/litestar/security/ratelimit.py`, keep that class's own public `refill_rate_per_sec` argument and property, and pass it to `RateLimitGuard(capacity, refill_rate)` positionally. Read `self._guard.refill_rate` in its property.
- **`EmailService.send`:** delete it. `extensions/django/mail.py` calls `send_with_receipt(...)` and reads `.message_id`.
- **`Native*` aliases:** `t14` places `JWTGuard as NativeJWTGuard` in `security/jwt.py` and `RateLimiter as NativeRateLimiter` in `security/rate_limit.py`. Replace each with `from vertebra import _vertebra` and use `_vertebra.JWTGuard` and `_vertebra.RateLimiter`.
- Remove `enable_iap` from `docs/usage/framework-features.md` and show the `iap=IapConfig(...)` form.
- Rewrite or delete the tests in `files:` that use the removed names.
- `CHANGELOG.md`: add one entry naming `SecurityConfig.enable_iap`, `RateLimitGuard(refill_rate_per_sec=...)`, `EmailService.send`, and the `NativeJWTGuard` and `NativeRateLimiter` aliases, with the replacement for each.
- Knowledge: in `subdomains.md`, drop `enable_iap` from the `SecurityPlugin` row and name `iap=IapConfig(...)`, in present tense.
- R10 note: `extensions/litestar/security/ratelimit.py`, `extensions/django/mail.py`, and `src/py/tests/unit/extensions/test_litestar_ecosystem_security.py` sit outside this chapter. This task edits them only as callers of the removed names.

## Bounded Read Manifest

- Symbols in `read_set`
- `git grep -n 'enable_iap\|refill_rate_per_sec\|NativeJWTGuard\|NativeRateLimiter\|\.send(' -- src/py/vertebra docs .agents/bundles/knowledge`

## Contracts & Edge Cases

- `SecurityConfig(enable_iap=True)` now fails at struct construction with msgspec's unknown-field error.
- The Litestar wrapper's public `refill_rate_per_sec` stays; `ch06-host-frameworks` owns that surface.

## Test Matrix

| Case | Test |
| --- | --- |
| IAP configured through `iap=IapConfig(...)` | `test_framework_subdomains.py`; delete the `enable_iap` case |
| `RateLimitGuard(capacity, refill_rate)` works | `test_security.py` |
| Litestar rate-limit wrapper still exposes `refill_rate_per_sec` | `test_litestar_ecosystem_security.py` |
| `send_with_receipt` returns the message id | `test_email_providers.py`; move the `service.send` case |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_framework_subdomains.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/extensions/test_litestar_ecosystem_security.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework src/py/vertebra/extensions/litestar/security/ratelimit.py src/py/vertebra/extensions/django/mail.py src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
```

## Acceptance Criteria

- `git grep -n 'enable_iap\|NativeJWTGuard\|NativeRateLimiter' -- src docs` returns no hits outside `CHANGELOG.md`; `git grep -n enable_iap .agents/bundles/knowledge` returns none.
- `EmailService` has no `send` method.
- `CHANGELOG.md` has the PA-06 entry.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
