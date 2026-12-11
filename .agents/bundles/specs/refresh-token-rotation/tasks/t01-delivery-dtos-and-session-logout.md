---
type: Task
id: refresh-token-rotation:t01
chapter_id: null
title: Cookie-safe delivery DTOs, find, deliver, and end_session
description: Add TokenDelivery and the cookie, request, and error DTOs, plus RefreshTokenService.find, TokenPairService.deliver, end_session, and read-only properties.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - src/py/vertebra/framework/security/refresh_tokens.py
  - src/py/vertebra/framework/security/_refresh_stores.py
  - src/py/vertebra/framework/security/__init__.py
  - src/py/tests/unit/framework/security/test_refresh_tokens.py
  - src/py/tests/unit/framework/security/test_principal.py
files:
  - src/py/vertebra/framework/security/refresh_tokens.py
  - src/py/vertebra/framework/security/__init__.py
tests:
  - src/py/tests/unit/framework/security/test_refresh_tokens.py
  - src/py/tests/unit/framework/security/test_principal.py
estimated_loc: 300
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: token-pair-service
    resource: repo:src/py/vertebra/framework/security/refresh_tokens.py::TokenPairService
    title: Token pair coordinator gaining deliver and end_session
  - id: refresh-service
    resource: repo:src/py/vertebra/framework/security/refresh_tokens.py::RefreshTokenService
    title: Refresh service gaining find
  - id: hash-refresh-token
    resource: repo:src/py/vertebra/framework/security/_refresh_stores.py::hash_refresh_token
    title: Digest helper that rejects malformed tokens
  - id: security-exports
    resource: repo:src/py/vertebra/framework/security/__init__.py
    title: Lazy public export map for vertebra.framework.security
tags: [feature, security, refresh-tokens, tdd]
---

## Objective & Scope Boundary

Add the delivery DTOs and service methods from root `spec.md` section 2.2 to `refresh_tokens.py`[^token-pair-service] and export them.
Do not touch `_refresh_stores.py`, `rotate`, `issue_pair`, `refresh_pair`, or `logout` behavior.
Plugin wiring and endpoints belong to `t03`.

## Bounded Read Manifest

- `refresh_tokens.py`: `TokenPair`, `RefreshTokenService`[^refresh-service], `TokenPairService`, `_emit_token_cookie`, `_AccessTokenRevoker`.
- `_refresh_stores.py`: `hash_refresh_token`[^hash-refresh-token], `RefreshTokenRecord`, `RefreshRotationOutcome`.
- `security/__init__.py`[^security-exports]: the `TYPE_CHECKING` import block, `__all__`, and the lazy `_EXPORT_MAP` entries for `refresh_tokens`.
- `test_refresh_tokens.py`: `test_security_package_exports_all_twelve_refresh_token_symbols`, `test_token_pair_service_cookies_refresh_extraction_and_error_guards`, `test_token_pair_service_logout_scoping_jti_revocation_and_readonly_store_rejection`, and the module's pair-building fixtures.
- `test_principal.py`: the expected `vertebra.framework.security.__all__` tuple.

## Symbol & Signature Contracts

Implement exactly the signatures in root `spec.md` section 2.2 for:

- `TokenDelivery`, `CookieTokenResponse`, `RefreshTokenRequest`, `TokenErrorResponse`.
- `RefreshTokenService.find`.
- `TokenPairService.refresh_service` and `revocation_store` properties. `revocation_store` returns `AccessTokenRevocationStore | _AccessTokenRevoker | None`, the union the constructor accepts.
- `TokenPairService.deliver` and `TokenPairService.end_session`.

Implementation notes:

- Place the four DTOs after `TokenPair`, keep classes ordered as attributes, `__init__`, properties, public methods, private methods.
- `find` calls `hash_refresh_token` inside `try`/`except ValueError` and returns `None` on failure, then returns `await self._store.get_by_hash(digest)`.
- `deliver(COOKIE)` calls `self.attach_cookies(pair, request=..., response=...)` and builds `CookieTokenResponse` from `pair.expires_in`, `refresh_expires_in`, `expires_at`, and `refresh_expires_at`.
- `end_session` resolves the record with `self._refresh_service.find`, revokes its family through `self._refresh_service.revoke_family` only when `principal is None` or `record.subject == principal.subject`, then revokes `principal.claims["jti"]` with `expires_at` from the integer `exp` claim when a revocation store exists.
- `end_session` validates `clear_cookies` against `cookie_config` before any store call, matching `logout`.
- Add the four new DTO names to `refresh_tokens.__all__`, the `TYPE_CHECKING` block, `__all__`, and `_EXPORT_MAP` in `security/__init__.py`.
- Google-style docstrings, PEP 604 types, no inline `#` comments.

## Edge Cases & Error Semantics

| Input | Result |
| --- | --- |
| `deliver(pair, TokenDelivery.COOKIE)` with `cookie_config=None` | `ImproperConfigurationError` |
| `deliver(pair, TokenDelivery.BEARER)` | Returns `pair` unchanged; no `Set-Cookie` emitted |
| `find("")`, `find("bad\x00")`, `find("é")` | `None` |
| `find` for a rotated or revoked token | Returns the record with `rotated_at` or `revoked_at` set |
| `end_session(refresh_token=<other subject's token>, principal=p)` | Returns `0`; that family stays active; `p`'s JTI is revoked |
| `end_session(refresh_token=None, principal=None)` | Returns `0` |
| `end_session(principal=p)` where `p.claims` lacks `jti` | Skips access revocation |
| `end_session(..., clear_cookies=True)` with `cookie_config=None` | `ImproperConfigurationError` before any store call |
| Store raises inside `end_session` | Exception propagates to the caller (the endpoint maps it to `503`) |

## Public-Seam Test Blueprint

Add tests to `test_refresh_tokens.py` using `MemoryRefreshTokenStore`, `MemoryAccessTokenRevocationStore`, a real `LocalAccessTokenIssuer`, and `TokenCookieConfig(secure=False, allow_insecure=True)`:

- `test_token_pair_service_deliver_cookie_body_omits_token_values`: encode the `deliver(COOKIE)` result with `encode_json_bytes`; assert the decoded keys exclude `access_token` and `refresh_token`, `delivery == "cookie"`, and two HttpOnly headers land in `request.state` pending cookies.
- `test_token_pair_service_deliver_bearer_returns_pair_without_cookies`: result `is pair`; no pending cookies.
- `test_token_pair_service_deliver_cookie_requires_cookie_config`: `pytest.raises(ImproperConfigurationError)`.
- `test_refresh_service_find_returns_record_or_none` (parametrize malformed tokens): unknown and malformed give `None`; issued token gives the record with matching `family_id`.
- `test_token_pair_service_end_session_revokes_only_presented_family`: issue two pairs for one subject; `end_session` with the first refresh token revokes the first family, the second family still rotates, and the first access JTI reads revoked.
- `test_token_pair_service_end_session_refuses_foreign_refresh_token`: principal for subject A with subject B's token returns `0` and B's family still rotates.
- Update `test_security_package_exports_all_twelve_refresh_token_symbols` (rename to drop the count) and the `test_principal.py` export tuple with the four DTO names.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/security src/py/tests/unit/framework/security/test_refresh_tokens.py src/py/tests/unit/framework/security/test_principal.py
uv run --no-sync mypy src/py/vertebra/framework/security/refresh_tokens.py src/py/vertebra/framework/security/__init__.py
GOOGLE_API_USE_CLIENT_CERTIFICATE=false uv run --no-sync pytest src/py/tests/unit/framework/security/test_refresh_tokens.py src/py/tests/unit/framework/security/test_principal.py -q --tb=short
```

## Acceptance Criteria

- The new DTOs, `find`, `deliver`, `end_session`, and the two properties match root `spec.md` section 2.2.
- Cookie-mode JSON never contains token values.
- `end_session` never revokes a family other than the presented one and never revokes another subject's family.
- Existing `test_refresh_tokens.py` tests pass unchanged apart from the export-list update.
- `vertebra.framework.security` resolves every new name lazily to the `refresh_tokens` object.

## Notes & Discoveries

None yet.

[^token-pair-service]: repo:src/py/vertebra/framework/security/refresh_tokens.py::TokenPairService
[^refresh-service]: repo:src/py/vertebra/framework/security/refresh_tokens.py::RefreshTokenService
[^hash-refresh-token]: repo:src/py/vertebra/framework/security/_refresh_stores.py::hash_refresh_token
[^security-exports]: repo:src/py/vertebra/framework/security/__init__.py
