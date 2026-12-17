---
type: Task
id: "ch10:t02"
chapter_id: ch10-framework-server-security-storage
title: "Add optional TTL expiry and session-ID binding to CSRF tokens (#514)"
description: "Embed issued-at timestamps and optional session binding in CsrfMiddleware tokens, enforce expiry and binding in verify_tokens, and wire session-bound tokens in SecurityPlugin."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch10:t01"
read_set:
  - "src/py/vertebra/framework/security/config.py:34-106"
  - "src/py/vertebra/framework/security/csrf.py:15-112"
  - "src/py/vertebra/framework/security/plugin/core.py:905-928"
  - "src/py/vertebra/framework/security/plugin/core.py:1075-1117"
  - "src/py/tests/unit/framework/security/test_csrf.py:1-120"
files:
  - src/py/vertebra/framework/security/config.py
  - src/py/vertebra/framework/security/csrf.py
  - src/py/vertebra/framework/security/plugin/core.py
tests:
  - src/py/tests/unit/framework/security/test_csrf.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: csrf-config
    resource: "repo:src/py/vertebra/framework/security/config.py::CsrfConfig"
    title: "CsrfConfig struct and cookie validation"
  - id: csrf-mw
    resource: "repo:src/py/vertebra/framework/security/csrf.py::CsrfMiddleware"
    title: "CsrfMiddleware token signing and verification"
  - id: sec-plugin
    resource: "repo:src/py/vertebra/framework/security/plugin/core.py::SecurityPlugin"
    title: "SecurityPlugin CSRF cookie issuance and guard enforcement"
tags:
  - security
  - csrf
  - sessions
  - issue-514
completed_at: 2026-12-17T00:59:59Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#514` by adding optional TTL expiration and session-ID binding to signed CSRF tokens in `CsrfConfig`, `CsrfMiddleware`, and `SecurityPlugin`[^csrf-config][^csrf-mw][^sec-plugin].

Scope boundaries:
- Do not modify rate-limit config or stores (owned by `ch10:t01`).
- Do not modify multi-app plugin refcounting (owned by `ch10:t06`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/config.py:34-106` — `CsrfConfig` fields and `__post_init__`[^csrf-config]
- `src/py/vertebra/framework/security/csrf.py:15-112` — `CsrfMiddleware` token signing and `verify_tokens`[^csrf-mw]
- `src/py/vertebra/framework/security/plugin/core.py:905-928`, `1075-1117` — `_make_before_send_hook` and `_make_csrf_guard`[^sec-plugin]
- `src/py/tests/unit/framework/security/test_csrf.py:1-120` — existing CSRF unit tests

## Symbol & Signature Contracts

1. **`CsrfConfig` (`src/py/vertebra/framework/security/config.py`)**:
   - Add `ttl_seconds: float | None = None` and `bind_session: bool = False`.
   - Validate `ttl_seconds` (finite positive float/int when not `None`, rejecting `bool`, `<= 0`, or non-finite values with `ValueError`) and `bind_session` (strict `bool`, raising `ImproperConfigurationError` otherwise), and include them in `__repr__`.
2. **`CsrfMiddleware` (`src/py/vertebra/framework/security/csrf.py`)**:
   - Accept optional `clock: Callable[[], float] | None = None` on `__init__`.
   - In `generate_token(self, *, binding: str | None = None) -> str`: embed issued-at epoch seconds (`int(self._clock())`) as `<nonce>.<issued_at>.<signature>` (or `<nonce>.<signature>` when `ttl_seconds is None` if keeping legacy shape, or always `<nonce>.<ts>.<signature>` while supporting `<nonce>.<signature>` only when `ttl_seconds is None`).
   - In `verify_tokens(self, header_token: str | None, cookie_token: str | None, *, binding: str | None = None) -> bool`:
     - Verify constant-time equality of header and cookie tokens.
     - Verify HMAC signature using `binding` (if `self._config.bind_session` is True and `binding` is `None` or empty, return `False`).
     - When `self._config.ttl_seconds is not None`, require a valid integer `<issued_at>` segment, check `0 <= now - issued_at <= ttl_seconds` (rejecting tokens with future timestamps beyond small clock skew or expired age `> ttl_seconds`).
   - Thread `binding` cleanly through `verify_request`.
3. **`SecurityPlugin` (`src/py/vertebra/framework/security/plugin/core.py`)**:
   - Add helper `_resolve_csrf_binding(request: Request) -> str | None` extracting the active session ID from `request.state` (`session_id` / `AuthSession` / session mapping) or configured session cookie when `csrf.bind_session` is True.
   - Pass `binding=_resolve_csrf_binding(request)` in `_make_before_send_hook` (`generate_token`) and `_make_csrf_guard` (`verify_tokens`).

## Edge Cases & Error Semantics

- **Cross-session replay**: A valid token issued for session A must fail verification when presented with session B (`binding="sess-b"`) or with no session when `bind_session=True`.
- **Tampered timestamp**: Because `<issued_at>` is included in the HMAC payload (`f"{nonce}.{issued_at}"` plus `\x00{binding}` when bound), altering the timestamp invalidates the signature immediately.
- **Cookie header `Max-Age`**: When `ttl_seconds` is set, include `Max-Age={int(ttl_seconds)}` in `build_cookie_header` (omitted when `ttl_seconds is None` to preserve existing behavior).

## Public-Seam Test Blueprint

- **`src/py/tests/unit/framework/security/test_csrf.py`**:
  - Add `@pytest.mark.parametrize` tests covering valid unexpired tokens, expired tokens past `ttl_seconds`, tampered timestamps, valid session-bound tokens, cross-session replay rejection, missing binding when `bind_session=True`, and `SecurityPlugin` end-to-end enforcement with `CsrfConfig(ttl_seconds=60, bind_session=True)`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/security/config.py src/py/vertebra/framework/security/csrf.py src/py/vertebra/framework/security/plugin/core.py src/py/tests/unit/framework/security/test_csrf.py`
- `uv run --no-sync mypy src/py/vertebra/framework/security/config.py src/py/vertebra/framework/security/csrf.py src/py/vertebra/framework/security/plugin/core.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/security/test_csrf.py -q --tb=short`

## Acceptance Criteria

- `CsrfMiddleware` rejects expired tokens when `ttl_seconds` is configured and rejects cross-session replays when `binding` or `bind_session=True` is active.
- Existing non-expiring, unbound CSRF usage remains backward-compatible.
- Ruff, Mypy, and `test_csrf.py` pass with zero inline `#` comments.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/framework/plugin-limitations.md` line 102 (`CSRF tokens are signed with CsrfConfig.secret...`) to reflect optional `ttl_seconds` and `bind_session`.
