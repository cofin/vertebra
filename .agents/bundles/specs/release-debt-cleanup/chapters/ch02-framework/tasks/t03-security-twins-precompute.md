---
type: Task
id: "ch02-framework:t03"
chapter_id: ch02-framework
title: "Share security twins and precompute per-request data"
description: "Remove the redundant private str check and cache re-check, share Bearer parsing, JWKS sync and async preludes, and context-provider bodies, and precompute normalized exclude patterns in security.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/security.py::JWTAuthGuard"
  - "src/py/vertebra/framework/security.py::JWKSVerifier"
  - "src/py/vertebra/framework/security.py::SecurityPlugin"
  - "src/py/vertebra/framework/security.py::_decode_request_raw_path"
  - "src/py/vertebra/framework/security.py::_normalize_request_path"
files:
  - src/py/vertebra/framework/security.py
tests:
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 04d70ecb
last_reviewed_commit: null
verification_evidence: "di_guard_invoke 114.0k ops/s, shared JWKS/Bearer/exclude helpers, 269 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 04d70ecb
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: native-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native Request, Headers, JWTGuard, and RateLimiter stubs"
tags:
  - framework
  - security
  - hot-path
---

# Share security twins and precompute per-request data

## Objective & Scope Boundary

Class `equivalent`. All edits stay in `src/py/vertebra/framework/security.py` [^scout-framework].

- **Type re-checks:** drop `isinstance(token, str)` only in private `JWKSVerifier._parse_unverified_header`, whose callers already validated the token. Keep `isinstance(token, str)` in `JWTAuthGuard.verify_token` and `isinstance(header_value, str)` in `JWTAuthGuard.verify_header` and `JWKSVerifier.verify_header`: these are documented auth APIs that host extensions call with values from host request objects (chapter keep list). Drop `isinstance(payload_json, str)` when the native `JWTGuard.validate` stub declares one return type.
- **Cache checks:** `JWKSVerifier.verify_token` and `verify_token_sync` call `_is_cache_valid` and then `_lookup_cached_key`, which calls it again. Delete `_lookup_cached_key` and call `_lookup_key` after the first check.
- **Twins:** move the shared non-I/O prelude of `verify_token` and `verify_token_sync` (header parse, clock read, cached lookup) and the post-lookup error into private methods so each twin keeps only its lock and fetch calls. Merge the Bearer parsing in `JWTAuthGuard.verify_header` and `JWKSVerifier.verify_header` into one module function that takes the scheme.
- **Context providers:** `SecurityPlugin._make_sync_context_provider` and `_make_async_context_provider` share their header and client-address reads; move those into one private method.
- **Precompute:** `SecurityPlugin._is_excluded_path` normalizes every pattern on every request. Normalize patterns once at plugin construction and pass the normalized tuple into the guards.
- **Typed reads:** in `JWKSVerifier._lookup_key`, read `jwk_set.keys` and `key.key_id` directly instead of `list(getattr(...))`, if the PyJWT `PyJWKSet` type guarantees them. In `_decode_request_raw_path`, read `request.raw_path` directly; the stub types it as `bytes` [^native-stub].

## Bounded Read Manifest

- `src/py/vertebra/framework/security.py::JWTAuthGuard`
- `src/py/vertebra/framework/security.py::JWKSVerifier`
- `src/py/vertebra/framework/security.py::SecurityPlugin`
- `src/py/vertebra/framework/security.py::_decode_request_raw_path`
- `src/py/vertebra/_vertebra.pyi::Request.raw_path` and `JWTGuard.validate`

## Contracts & Edge Cases

- Keep list items in this file stay: config `__post_init__` checks, `RequestPathAudience`, `OidcInvokerGuard.__init__`, JWT claim checks, `_principal_from_claims`.
- Empty, whitespace, or non-`str` tokens still raise `ValueError`; non-Bearer or non-`str` headers still return `None`.
- The exclude match result is identical for every pattern in `SecurityConfig.exclude_paths`, `CsrfConfig.exclude_paths`, and `RateLimitConfig.exclude_paths`.
- `RateLimitGuard`, `RateLimiter`, `enable_iap`, and `Native*` aliases stay here; `t10` and `t11` remove them next before `t14` splits `security.py`.
- Run `make bench-micro` before the change and after it, and record the `di_guard_invoke` medians in the commit message. `ch01-server-runtime:t20` adds these cases. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the numbers.

## Test Matrix

| Case | Test |
| --- | --- |
| HMAC and JWKS tokens verify through sync and async paths | `test_security.py` |
| Cached JWKS key reused without refetch; unknown `kid` refetches once | `test_security.py` |
| Excluded paths bypass guards with trailing slash and case variants | `test_framework_subdomains.py` |
| `verify_header(b"Bearer x")` and `verify_token(None)` | `test_security.py`: `None` and `ValueError` as today |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_framework_subdomains.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- One Bearer parser exists in `security.py`.
- `_lookup_cached_key` is gone and no request path calls `_is_cache_valid` twice.
- Exclude patterns are normalized once per plugin.
- `verify_token` and both `verify_header` methods still reject non-`str` input.
- `make bench-micro` shows no regression beyond threshold in `di_guard_invoke`.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — Native Request, Headers, JWTGuard, and RateLimiter stubs.
