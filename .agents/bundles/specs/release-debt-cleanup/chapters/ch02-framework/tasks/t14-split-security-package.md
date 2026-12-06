---
type: Task
id: "ch02-framework:t14"
chapter_id: ch02-framework
title: "Split security.py into package security/"
description: "Move security.py into a security/ package along principal, config, csrf, rate_limit, jwt, oidc, and plugin seams, with every public name re-exported from security/__init__.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch02-framework:t03"
read_set:
  - "src/py/vertebra/framework/security.py"
  - "src/py/vertebra/framework/__init__.py"
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
files:
  - src/py/vertebra/framework/security.py
  - src/py/vertebra/framework/security/__init__.py
  - src/py/vertebra/framework/security/_principal.py
  - src/py/vertebra/framework/security/_config.py
  - src/py/vertebra/framework/security/csrf.py
  - src/py/vertebra/framework/security/rate_limit.py
  - src/py/vertebra/framework/security/jwt.py
  - src/py/vertebra/framework/security/oidc.py
  - src/py/vertebra/framework/security/plugin.py
tests:
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/framework/test_typing.py
estimated_loc: 2000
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
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - framework
  - security
  - split
---

# Split security.py into package security/

## Objective & Scope Boundary

Class `equivalent`; pure move. No logic changes in this task [^scout-framework]. It runs on current code after `t03`. Every name that PA-06 and PA-07 later remove moves unchanged: `SecurityConfig.enable_iap`, the `RateLimitGuard` `refill_rate_per_sec` keyword and property, `remaining`, `reset_after`, the Python `RateLimiter`, and the `NativeJWTGuard` and `NativeRateLimiter` aliases. Blocked tasks `t10` and `t11` remove them later at the paths below.

| New module | Contents |
| --- | --- |
| `security/_principal.py` | `Principal`, `AuthenticatedPrincipal`, `Guard`, `SecurityContext`, `requires_*`, error classes, `_principal_from_claims`, claim helpers |
| `security/_config.py` | `CsrfConfig`, `RateLimitConfig`, `RequestPathAudience`, `IapConfig`, `SecurityConfig`, `JWKSConfig` |
| `security/csrf.py` | `CsrfMiddleware` |
| `security/rate_limit.py` | `RateLimiter`, `RateLimitGuard`, the `RateLimiter as NativeRateLimiter` import |
| `security/jwt.py` | `JWTAuthGuard`, `JWKSVerifier`, Bearer parser, the `JWTGuard as NativeJWTGuard` import |
| `security/oidc.py` | `OidcInvokerGuard` |
| `security/plugin.py` | `SecurityPlugin`, `MCPSurfaceMiddleware`, `collect_guard_security_keys`, request path helpers |

`security/__init__.py` re-exports the current `__all__` exactly. Delete `security.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/security.py`
- `src/py/vertebra/framework/__init__.py` lazy map entries for `vertebra.framework.security`
- `git grep -n 'framework.security import\|framework\.security\.' -- src/py docs` for private-name importers

## Contracts & Edge Cases

- Callers that import private names from `vertebra.framework.security` switch to the new submodule path; no alias re-exports private names.
- Type-only cross imports go under `TYPE_CHECKING`; no function-local imports.
- `docs/reference/auth.md` mkdocstrings paths keep resolving through the package `__init__`.

## Test Matrix

| Case | Test |
| --- | --- |
| Every `__all__` name imports from `vertebra.framework.security` | `test_typing.py` or one parametrized import check |
| Existing security behavior | `test_security.py`, `test_framework_subdomains.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_framework_subdomains.py src/py/tests/unit/framework/test_typing.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- `src/py/vertebra/framework/security.py` no longer exists and `vertebra.framework.security.__all__` is unchanged, `RateLimiter` included.
- No module in `security/` exceeds 600 lines.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
