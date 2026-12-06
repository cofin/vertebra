---
type: Task
id: "ch02-framework:t11"
chapter_id: ch02-framework
title: "Keep only the native rate limiter (PA-07)"
description: "Drop the Python shadow bucket and remaining/reset_after from RateLimitGuard, pass max_keys to the Rust limiter, delete the pure-Python RateLimiter, and build SecurityPlugin rate limiting on RateLimitGuard."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-framework:t10"
read_set:
  - "src/py/vertebra/framework/security/rate_limit.py::RateLimitGuard"
  - "src/py/vertebra/framework/security/rate_limit.py::RateLimiter"
  - "src/py/vertebra/framework/security/_config.py::RateLimitConfig"
  - "src/py/vertebra/framework/security/plugin.py::SecurityPlugin._make_rate_limit_guard"
  - "src/py/vertebra/framework/security/__init__.py"
  - "src/py/vertebra/_vertebra.pyi::RateLimiter"
  - "src/py/vertebra/extensions/flask/security.py"
  - "src/py/vertebra/extensions/starlette/security.py"
files:
  - src/py/vertebra/framework/security/rate_limit.py
  - src/py/vertebra/framework/security/_config.py
  - src/py/vertebra/framework/security/plugin.py
  - src/py/vertebra/framework/security/__init__.py
  - src/py/vertebra/extensions/flask/__init__.py
  - src/py/vertebra/extensions/flask/security.py
  - src/py/vertebra/extensions/starlette/__init__.py
  - src/py/vertebra/extensions/starlette/security.py
  - docs/reference/auth.md
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/framework/test_security.py
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/framework/plugin-limitations.md
tests:
  - src/py/tests/unit/framework/test_security.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
estimated_loc: 220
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
  - id: native-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Native Request, Headers, JWTGuard, and RateLimiter stubs"
tags:
  - framework
  - security
  - rate-limit
  - hot-path
  - public-change
---

# Keep only the native rate limiter (PA-07)

## Objective & Scope Boundary

Class `behavior_change`, public (PA-07). The Rust `RateLimiter(capacity, refill_rate_per_sec, max_keys)` already bounds keys and exposes only `acquire` [^native-stub]. This task runs after `t10`, on the `security/` package from `t14`: `RateLimitGuard` and the Python `RateLimiter` live in `security/rate_limit.py`, `RateLimitConfig` in `security/_config.py`, and `SecurityPlugin` in `security/plugin.py`.

- **`RateLimitGuard`:** delete `_state`, `_lock`, `remaining`, `reset_after`, `_current_tokens_locked`, and `_evict_locked`. `allow` returns `self._limiter.acquire(key, requested)`. Pass `max_keys` to the Rust constructor. Drop `OrderedDict` and `threading` imports if unused.
- **`RateLimiter`:** delete the pure-Python class from `security/rate_limit.py` and its entry in the `security/__init__.py` `__all__`.
- **`SecurityPlugin`:** build `RateLimitGuard(capacity=config.requests_per_window, refill_rate=config.requests_per_window / config.window_seconds, max_keys=config.max_keys)` from `RateLimitConfig`. `rate_limiter` returns `RateLimitGuard | None`. `_make_rate_limit_guard` takes the guard and its `RateLimitConfig`.
- Move the `RateLimitConfig` minimum checks (values below 1 raise `ValueError`) from `RateLimiter.__init__` into `RateLimitConfig.__post_init__` in `security/_config.py`, so config validation stays.
- Remove `RateLimiter` from `extensions/flask/{__init__,security}.py` and `extensions/starlette/{__init__,security}.py` exports and lazy maps.
- Remove `::: vertebra.framework.security.RateLimiter` from `docs/reference/auth.md`.
- `CHANGELOG.md`: add one entry naming the removed `RateLimiter` class (and its Flask and Starlette re-exports) and `RateLimitGuard.remaining` and `reset_after`, stating that `SecurityPlugin.rate_limiter` returns `RateLimitGuard`, and that keys beyond `max_keys` follow the Rust limiter's eviction.
- Knowledge: in `plugin-limitations.md`, rewrite the per-process limit bullet around `RateLimitGuard` and the native limiter, and drop `RateLimiter` from the `src-framework-security-py` source title and footnote. `t19` already points that source at the `security/` package. Present tense only.
- Delete the Python-bucket tests (`remaining`, `reset_after`, `RateLimiter(...)`) in `test_app.py` and `test_framework_subdomains.py`; rewrite `rate_limiter` type assertions to `RateLimitGuard`.

## Bounded Read Manifest

- Symbols in `read_set`
- `git grep -n 'RateLimiter\b\|\.remaining(\|reset_after' -- src/py docs .agents/bundles/knowledge`

## Contracts & Edge Cases

- The `Retry-After` header value stays `ceil(window_seconds / requests_per_window)`, minimum 1.
- Keys beyond `max_keys` follow the Rust limiter's eviction, not the old shared overflow bucket. Record this in this task's changelog entry.
- Tests that injected `now=` into `RateLimiter.allow` move to behavior tests over the guard; time-based refill tests use a small window and real sleeps under 100 ms, or are deleted when they only covered the Python bucket.
- Run `make bench-micro` before the change and after it, and record the `di_guard_invoke` medians in the commit message. `ch01-server-runtime:t20` adds this case. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the numbers.

## Test Matrix

| Case | Test |
| --- | --- |
| Guard allows `capacity` requests, then denies | `test_security.py` |
| Plugin rate limit returns 429 with `Retry-After` | `test_framework_subdomains.py` |
| `remaining`/`reset_after` assertions removed | `test_app.py` |
| Config values below 1 raise `ValueError` | `test_security.py` |
| Flask, Starlette, FastAPI security exports import cleanly | extension plugin tests |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_framework_subdomains.py src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework src/py/vertebra/extensions/flask src/py/vertebra/extensions/starlette
```

## Acceptance Criteria

- One rate limiter implementation remains: the Rust one behind `RateLimitGuard`.
- `git grep -n 'class RateLimiter' -- src/py/vertebra` returns no hits.
- `git grep -n '`RateLimiter`' .agents/bundles/knowledge/domains/framework/plugin-limitations.md` returns no hits, and `CHANGELOG.md` has the PA-07 entry.
- `make bench-micro` shows no regression beyond threshold in `di_guard_invoke`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — Native Request, Headers, JWTGuard, and RateLimiter stubs.
