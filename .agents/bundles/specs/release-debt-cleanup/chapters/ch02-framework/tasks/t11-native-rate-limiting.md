---
type: Task
id: "ch02-framework:t11"
chapter_id: ch02-framework
title: "Keep only the native rate limiter with native remaining/reset_after (PA-07)"
description: "Delete the pure-Python OrderedDict + threading.Lock shadow bucket in RateLimitGuard and the pure-Python RateLimiter class while keeping RateLimitGuard.remaining() and reset_after() backed by native Rust methods from ch08-rust-runtime:t25."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-framework:t10"
read_set:
  - "src/py/vertebra/framework/security.py::RateLimitGuard"
  - "src/py/vertebra/framework/security.py::RateLimiter"
  - "src/py/vertebra/framework/security.py::RateLimitConfig"
  - "src/py/vertebra/framework/security.py::SecurityPlugin._make_rate_limit_guard"
  - "src/py/vertebra/_vertebra.pyi::RateLimiter"
  - "src/py/vertebra/extensions/flask/security.py"
  - "src/py/vertebra/extensions/starlette/security.py"
  - "src/py/vertebra/extensions/fastapi/security.py"
files:
  - src/py/vertebra/framework/security.py
  - src/py/vertebra/extensions/flask/__init__.py
  - src/py/vertebra/extensions/flask/security.py
  - src/py/vertebra/extensions/starlette/__init__.py
  - src/py/vertebra/extensions/starlette/security.py
  - src/py/vertebra/extensions/fastapi/security.py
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
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 9105c898
last_reviewed_commit: null
verification_evidence: "PA-07 native-only RateLimitGuard with Rust remaining/reset_after, di_guard_invoke 115.1k ops/s, 471 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 9105c898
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

# Keep only the native rate limiter with native `remaining`/`reset_after` (PA-07)

## Objective & Scope Boundary

Class `behavior_change`, public (approved PA-07) [^root-spec]. `ch08-rust-runtime:t25` adds `remaining(key)` and `reset_after(key, tokens)` to the native Rust `_vertebra.RateLimiter` [^native-stub], which already bounds `max_keys` and exposes `acquire`. This task runs after `t10` and `ch08-rust-runtime:t25`, and before `t14` splits `security.py` into package `security/` [^scout-framework].

- **`RateLimitGuard`:** delete the pure-Python `OrderedDict` + `threading.Lock` shadow bucket (`_state`, `_lock`, `_current_tokens_locked`, `_evict_locked`). Pass `max_keys` to `_vertebra.RateLimiter(capacity, refill_rate, max_keys)`. `allow` delegates directly to `self._native.acquire(key, requested)`. **Keep `RateLimitGuard.remaining(key)` and `RateLimitGuard.reset_after(key, tokens=1)`** by delegating directly to native Rust `self._native.remaining(key)` and `self._native.reset_after(key, max(1, int(tokens)))`. Drop unused `OrderedDict` and `threading` imports.
- **`RateLimiter`:** delete the pure-Python `RateLimiter` class from `security.py` and its entry in `security.py::__all__`.
- **`SecurityPlugin`:** build `RateLimitGuard(capacity=config.requests_per_window, refill_rate=config.requests_per_window / config.window_seconds, max_keys=config.max_keys)` from `RateLimitConfig`. `rate_limiter` returns `RateLimitGuard | None`. `_make_rate_limit_guard` takes the guard and its `RateLimitConfig`.
- Move the `RateLimitConfig` minimum checks (values below 1 raise `ValueError`) from `RateLimiter.__init__` into `RateLimitConfig.__post_init__`, so config validation stays.
- Remove `RateLimiter` from `extensions/flask/{__init__,security}.py` and `extensions/starlette/{__init__,security}.py` exports and lazy maps, and update the module docstring at `extensions/fastapi/security.py:1` to remove its reference to `RateLimiter`.
- Remove `::: vertebra.framework.security.RateLimiter` from `docs/reference/auth.md`.
- `CHANGELOG.md`: add one entry naming the removed pure-Python `RateLimiter` class (and its Flask and Starlette re-exports), stating that `SecurityPlugin.rate_limiter` returns `RateLimitGuard`, that `RateLimitGuard.remaining()` and `reset_after()` are backed directly by native Rust `_vertebra.RateLimiter`, and that keys beyond `max_keys` follow the Rust limiter's eviction.
- Knowledge: in `plugin-limitations.md`, rewrite the per-process limit bullet around `RateLimitGuard` and the native limiter, and drop `RateLimiter` from the `src-framework-security-py` source title and footnote. Present tense only.
- Update tests in `test_app.py`, `test_framework_subdomains.py`, and `test_security.py`: rewrite `rate_limiter` type assertions to `RateLimitGuard`, keep and verify `RateLimitGuard.remaining()` and `RateLimitGuard.reset_after()` against native Rust, and remove tests targeting only the deleted pure-Python `RateLimiter` class.

## Bounded Read Manifest

- Symbols in `read_set`
- `git grep -n 'RateLimiter\b\|\.remaining(\|reset_after' -- src/py docs .agents/bundles/knowledge`

## Contracts & Edge Cases

- Cross-chapter prerequisite: `ch08-rust-runtime:t25` must land (and `make dev` / `make build` rebuild `_vertebra`) before executing this task so `_vertebra.RateLimiter.remaining(key)` and `reset_after(key, tokens)` are available.
- `RateLimitGuard.remaining(key)` delegates directly to `self._native.remaining(key)` and `RateLimitGuard.reset_after(key, tokens=1)` delegates directly to `self._native.reset_after(key, max(1, int(tokens)))`.
- The `Retry-After` header value stays `ceil(window_seconds / requests_per_window)`, minimum 1.
- Keys beyond `max_keys` follow the Rust limiter's eviction, not the old shared overflow bucket. Record this in this task's changelog entry.
- Tests that injected `now=` into `RateLimiter.allow` move to behavior tests over `RateLimitGuard`; time-based refill tests use a small window and real sleeps under 100 ms.
- Run `make bench-micro` before the change and after it, and record the `di_guard_invoke` medians in `verification_evidence`. A regression beyond the `make bench-check BASELINE=pre-cleanup` threshold reverts the commit and blocks the task with the numbers.

## Test Matrix

| Case | Test |
| --- | --- |
| Guard allows `capacity` requests, then denies | `test_security.py` |
| `RateLimitGuard.remaining(key)` and `reset_after(key, tokens)` reflect native Rust bucket state | `test_security.py`, `test_app.py` |
| Plugin rate limit returns 429 with `Retry-After` | `test_framework_subdomains.py` |
| Config values below 1 raise `ValueError` | `test_security.py` |
| Flask, Starlette, FastAPI security exports import cleanly | extension plugin tests |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/framework/test_security.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_framework_subdomains.py src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework src/py/vertebra/extensions/flask src/py/vertebra/extensions/starlette src/py/vertebra/extensions/fastapi/security.py
make bench-micro
```

## Acceptance Criteria

- One rate limiter implementation remains: the Rust one behind `RateLimitGuard` (with `allow`, `remaining`, and `reset_after` delegating directly to `self._native`).
- `git grep -n 'class RateLimiter' -- src/py/vertebra` returns no hits, and `extensions/fastapi/security.py:1` no longer names `RateLimiter`.
- `git grep -n '`RateLimiter`' .agents/bundles/knowledge/domains/framework/plugin-limitations.md` returns no hits, and `CHANGELOG.md` has the PA-07 entry.
- `make bench-micro` shows no regression beyond threshold in `di_guard_invoke`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^native-stub]: `src/py/vertebra/_vertebra.pyi` — Native Request, Headers, JWTGuard, and RateLimiter stubs.
