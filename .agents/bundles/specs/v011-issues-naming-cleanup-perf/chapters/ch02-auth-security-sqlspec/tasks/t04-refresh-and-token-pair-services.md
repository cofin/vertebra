---
type: Task
id: "ch02-auth-security-sqlspec:t04"
chapter_id: ch02-auth-security-sqlspec
title: "RefreshTokenService, TokenCookieConfig, TokenPair, and TokenPairService"
description: "Define RFC 6265bis TokenCookieConfig in _config.py, implement RefreshTokenService, TokenPair, and TokenPairService in refresh_tokens.py, and export all 12 symbols from vertebra.framework.security (#306)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02-auth-security-sqlspec:t02"
  - "ch02-auth-security-sqlspec:t03"
read_set:
  - "src/py/vertebra/framework/security/_config.py:1-106"
  - "src/py/vertebra/framework/security/_config.py:415-419"
  - "src/py/vertebra/framework/security/_refresh_stores.py:1-120"
  - "src/py/vertebra/framework/security/operations.py:60-150"
  - "src/py/vertebra/framework/security/revocation.py:45-120"
  - "src/py/vertebra/framework/security/sessions.py:58-216"
  - "src/py/vertebra/framework/security/sessions.py:1330-1344"
  - "src/py/vertebra/framework/security/__init__.py:1-20"
  - "src/py/vertebra/framework/security/__init__.py:140-166"
  - "src/py/vertebra/framework/security/__init__.py:280-315"
  - "src/py/vertebra/framework/security/__init__.py:350-360"
  - "src/py/vertebra/framework/security/__init__.py:470-500"
  - "src/py/vertebra/framework/auth/local.py:439-545"
files:
  - src/py/vertebra/framework/security/_config.py
  - src/py/vertebra/framework/security/refresh_tokens.py
  - src/py/vertebra/framework/security/__init__.py
tests:
  - src/py/tests/unit/framework/security/test_refresh_tokens.py
estimated_loc: 265
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-security-config
    resource: src/py/vertebra/framework/security/_config.py
    title: "Security config structs and cookie validation constants"
  - id: src-revocation
    resource: src/py/vertebra/framework/security/revocation.py
    title: "AccessTokenRevocationStore, SecurityEpochStore, and revoke contracts"
  - id: src-sessions
    resource: src/py/vertebra/framework/security/sessions.py
    title: "SessionBindingConfig RFC 6265bis validation and SET_COOKIES_STATE_KEY emission"
  - id: src-operations
    resource: src/py/vertebra/framework/security/operations.py
    title: "REFRESH_ROTATE rate-limit operation and OperationRateLimitGuard"
  - id: src-security-init
    resource: src/py/vertebra/framework/security/__init__.py
    title: "Security package lazy export table"
  - id: src-local-auth
    resource: src/py/vertebra/framework/auth/local.py
    title: "LocalAccessTokenIssuer Principal and claims issuance"
tags:
  - security
  - jwt
  - refresh-tokens
  - cookies
completed_at: 2026-12-09T21:24:54Z
blocked_reason: null
---

# Task t04 — RefreshTokenService, TokenCookieConfig, TokenPair, and TokenPairService

## Objective & Scope Boundary

Define `TokenCookieConfig` in `src/py/vertebra/framework/security/_config.py` [^src-security-config] alongside `CsrfConfig` and `SecurityConfig` so `_config.py` stays free of runtime store imports. Create `src/py/vertebra/framework/security/refresh_tokens.py` implementing `RefreshTokenService`, `TokenPair`, and `TokenPairService`, re-exporting all 12 public refresh-token symbols from `refresh_tokens.py` and lazily from `src/py/vertebra/framework/security/__init__.py` [^src-security-init] (`#306`, `REQ-03`).

Out of scope: adding `SecurityConfig.token_cookies` and `SecurityPlugin` cookie JWT verification (`t05`) and `vtb security routes` (`t06`). Keep zero inline `#` comments and redact raw tokens in every `__repr__`.

## Bounded Read Manifest

- `src/py/vertebra/framework/security/_config.py:1-106`, `415-419` — `CsrfConfig` cookie validation and `_COOKIE_TOKEN_FORBIDDEN` / `_COOKIE_ATTR_FORBIDDEN` constants [^src-security-config].
- `src/py/vertebra/framework/security/_refresh_stores.py:1-120` — models, `RefreshTokenStore`, and `hash_refresh_token` created in `t02`.
- `src/py/vertebra/framework/security/operations.py:60-150` — `REFRESH_ROTATE` constant and default policy [^src-operations].
- `src/py/vertebra/framework/security/revocation.py:45-120` — `AccessTokenRevocationStore`, `SecurityEpochStore`, and `MemoryAccessTokenRevocationStore.revoke` signature [^src-revocation].
- `src/py/vertebra/framework/security/sessions.py:58-216`, `1330-1344` — `SET_COOKIES_STATE_KEY`, RFC 6265bis `__Host-`/`__Secure-` cookie validation, and `Set-Cookie` emission helper [^src-sessions].
- `src/py/vertebra/framework/security/__init__.py:1-20`, `140-166`, `280-315`, `350-360`, `470-500` — lazy export wiring pattern.
- `src/py/vertebra/framework/auth/local.py:439-545` — `LocalAccessTokenIssuer.issue` and `issue_claims` updated in `t03` [^src-local-auth].

## Symbol & Signature Contracts

### `src/py/vertebra/framework/security/_config.py`

Define `TokenCookieConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True)` in `_config.py` (exported in `_config.__all__`) with zero imports from `refresh_tokens.py`, `_refresh_stores.py`, `sessions.py`, or `stores.py`:

- Fields:
  - `access_cookie_name: str = "__Host-vtb-access"`
  - `refresh_cookie_name: str = "__Host-vtb-refresh"`
  - `secure: bool = True`
  - `same_site: Literal["lax", "strict", "none"] = "lax"`
  - `path: str = "/"`
  - `refresh_path: str | None = None`
  - `domain: str | None = None`
  - `allow_insecure: bool = False`
- `__post_init__` raises `ImproperConfigurationError` when:
  - `secure` or `allow_insecure` is not a strict `bool`, both are `True`, or both are `False`.
  - `same_site` is not in `("lax", "strict", "none")`, or `same_site == "none"` with `secure=False`.
  - Either cookie name is invalid HTTP cookie token text or both names are identical.
  - `path` or `refresh_path` is not an absolute path without `;`, whitespace, or control chars, or `domain` is invalid.
  - `access_cookie_name` starts with `"__Host-"` while `not secure or path != "/" or domain is not None`.
  - `refresh_cookie_name` starts with `"__Host-"` while `not secure or (refresh_path or path) != "/" or domain is not None`.
  - Either name starts with `"__Secure-"` while `not secure`.
- Properties and methods:
  - `effective_refresh_path -> str`: `self.refresh_path or self.path`.
  - `cookie_names -> tuple[str, str]`: `(self.access_cookie_name, self.refresh_cookie_name)`.
  - `build_access_cookie_header(self, token: str, *, max_age: int) -> str` (always `HttpOnly`).
  - `build_refresh_cookie_header(self, token: str, *, max_age: int) -> str` (always `HttpOnly`, uses `effective_refresh_path`).
  - `build_expired_access_cookie_header(self) -> str` (`Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT`).
  - `build_expired_refresh_cookie_header(self) -> str`.

### `src/py/vertebra/framework/security/refresh_tokens.py`

Import `TokenCookieConfig` from `vertebra.framework.security._config` and export all 12 public symbols in `__all__` (sorted per Ruff `RUF022`): `KVRefreshTokenStore`, `MemoryRefreshTokenStore`, `RefreshRotationOutcome`, `RefreshRotationResult`, `RefreshTokenConfig`, `RefreshTokenRecord`, `RefreshTokenService`, `RefreshTokenStore`, `SQLSpecRefreshTokenStore`, `TokenCookieConfig`, `TokenPair`, `TokenPairService`.

1. Private typed revocation write protocol (avoiding `getattr` probing per `PY-13`):
   ```python
   @runtime_checkable
   class _AccessTokenRevoker(Protocol):
       async def revoke(
           self,
           jti: str,
           *,
           subject: str,
           expires_at: datetime | None = None,
       ) -> None: ...
   ```
2. `TokenPair(msgspec.Struct, frozen=True, gc=False, kw_only=True)`:
   - Core fields: `access_token: str`, `refresh_token: str`, `expires_in: int`, `refresh_expires_in: int`.
   - Metadata defaults: `token_type: Literal["Bearer"] = "Bearer"`, `jti: str = ""`, `family_id: str = ""`, `expires_at: datetime | None = None`, `refresh_expires_at: datetime | None = None`.
   - `__repr__` redacts both `access_token=<redacted>` and `refresh_token=<redacted>`.
3. `RefreshTokenService`:
   ```python
   class RefreshTokenService:
       def __init__(
           self,
           store: RefreshTokenStore,
           config: RefreshTokenConfig | None = None,
           *,
           epoch_store: SecurityEpochStore | None = None,
           rate_limits: OperationRateLimitGuard | None = None,
           events: SecurityEventSink | None = None,
           clock: Callable[[], datetime] | None = None,
           entropy: Callable[[int], bytes] = secrets.token_bytes,
       ) -> None: ...

       @property
       def epoch_store(self) -> SecurityEpochStore | None: ...

       async def issue(
           self,
           *,
           subject: str,
           tenant_id: str | None = None,
           security_epoch: int | None = None,
           scopes: AbstractSet[str] = frozenset(),
           amr: Sequence[str] = (),
           family_id: str | None = None,
           now: datetime | None = None,
       ) -> tuple[str, RefreshTokenRecord]: ...

       async def rotate(
           self,
           raw_token: str,
           *,
           client_key: str | None = None,
           now: datetime | None = None,
       ) -> RefreshRotationResult: ...

       async def revoke_family(self, family_id: str, *, now: datetime | None = None) -> int: ...
       async def revoke_subject(self, subject: str, *, now: datetime | None = None) -> int: ...
   ```
   - `issue`: when `security_epoch is None`, resolve `resolved_epoch = await self._epoch_store.current_epoch(subject)` if `self._epoch_store is not None` else `0`. Persist the hashed record with `security_epoch=resolved_epoch`.
   - `rotate`:
     - Enforce `OperationRateLimitGuard` on `REFRESH_ROTATE` when configured (`RateLimited` -> `RATE_LIMITED`, `RateLimitUnavailable` -> `UNAVAILABLE`).
     - Reject blank or non-ASCII tokens with `INVALID`.
     - Look up `existing = await self._store.get_by_hash(token_hash)`; if absent return `INVALID`.
     - If `existing.rotated_at is not None` or `existing.replaced_by_id is not None`: revoke the family, bump `epoch_store.bump_epoch(existing.subject)` when `config.bump_epoch_on_replay` and `epoch_store is not None`, emit `SecurityEvent(operation=REFRESH_ROTATE, outcome="replay_detected", account_id=existing.subject)`, and return `RefreshRotationResult(outcome=REPLAY_DETECTED, prior_record=existing, family_revoked=True, epoch_bumped=bumped)`.
     - Else if `existing.revoked_at is not None` or `await self._store.is_family_revoked(existing.family_id)`: do not bump `epoch_store`, emit `SecurityEvent(operation=REFRESH_ROTATE, outcome="revoked", account_id=existing.subject)`, and return `RefreshRotationResult(outcome=REVOKED, prior_record=existing, family_revoked=True, epoch_bumped=False)`.
     - Else if `existing.expires_at <= current`: return `EXPIRED`.
     - Else if `epoch_store` is configured and `await epoch_store.current_epoch(existing.subject) != existing.security_epoch`: revoke family and return `EPOCH_MISMATCH`.
     - Call atomic `store.rotate(token_hash, replacement, now=current)`. On concurrent `REPLAY_DETECTED`, bump epoch when configured and emit `"replay_detected"`. On concurrent `REVOKED`, skip epoch bump and emit `"revoked"`.
     - On `ROTATED`, emit `SecurityEvent(operation=REFRESH_ROTATE, outcome="rotated", account_id=existing.subject)` and return the result carrying `raw_token=new_raw_token`.
     - Fail closed with `UNAVAILABLE` on unexpected store or epoch backend exceptions.
4. `TokenPairService`:
   ```python
   class TokenPairService:
       def __init__(
           self,
           access_issuer: LocalAccessTokenIssuer,
           refresh_service: RefreshTokenService,
           *,
           cookie_config: TokenCookieConfig | None = None,
           revocation_store: AccessTokenRevocationStore | _AccessTokenRevoker | None = None,
           clock: Callable[[], datetime] | None = None,
       ) -> None: ...

       async def issue_pair(
           self,
           principal_or_account: LocalAccountState[Any] | Principal[Any],
           *,
           scopes: AbstractSet[str] = frozenset(),
           evidence: AuthenticationEvidence | None = None,
           security_epoch: int | None = None,
           request: Request | None = None,
           response: Response | None = None,
           set_cookies: bool = False,
           now: datetime | None = None,
       ) -> TokenPair | InvalidCredentials | VerificationUnavailable: ...

       async def refresh_pair(
           self,
           raw_refresh_token: str,
           *,
           client_key: str | None = None,
           request: Request | None = None,
           response: Response | None = None,
           set_cookies: bool = False,
           now: datetime | None = None,
       ) -> TokenPair | RefreshRotationResult | InvalidCredentials | VerificationUnavailable: ...

       def attach_cookies(
           self,
           pair: TokenPair,
           *,
           request: Request | None = None,
           response: Response | None = None,
       ) -> tuple[str, str]: ...

       def clear_cookies(
           self,
           *,
           request: Request | None = None,
           response: Response | None = None,
       ) -> tuple[str, str]: ...

       def extract_refresh_token(
           self,
           request: Request,
           *,
           body_token: str | None = None,
       ) -> str | None: ...

       async def logout(
           self,
           *,
           family_id: str | None = None,
           subject: str | None = None,
           access_jti: str | None = None,
           access_expires_at: datetime | None = None,
           request: Request | None = None,
           response: Response | None = None,
           clear_cookies: bool = False,
           now: datetime | None = None,
       ) -> int: ...
   ```
   - `__init__`: when `revocation_store is not None`, verify `isinstance(revocation_store, _AccessTokenRevoker)` and raise `ImproperConfigurationError` if it lacks async `revoke(jti, *, subject, expires_at=None)`. Store narrowed `self._revocation_store: _AccessTokenRevoker | None`.
   - `issue_pair`: resolve `effective_epoch` once before minting either token. Use explicit `security_epoch` when supplied; else query `await self._refresh_service.epoch_store.current_epoch(subject)` when `epoch_store` is configured (returning `VerificationUnavailable()` on backend error); else use `account.security_epoch` for `LocalAccountState` or `claims.get("se")` int `>= 0` (default `0`) for `Principal`. Pass that exact `security_epoch=effective_epoch` to both `access_issuer.issue(...)` and `refresh_service.issue(...)`.
   - `refresh_pair`: pass `security_epoch=result.record.security_epoch` when minting the fresh access token through `access_issuer.issue_claims(...)`.
   - `attach_cookies`: writes to `response.append_header("set-cookie", ...)` or queues onto `request.state[SET_COOKIES_STATE_KEY]`.
   - `logout`:
     - When `family_id is not None`: revoke only that family via `self._refresh_service.revoke_family(family_id, now=current)`.
     - Else when `subject is not None`: revoke all families for `subject` via `self._refresh_service.revoke_subject(subject, now=current)`.
     - When `access_jti is not None` and `self._revocation_store is not None`: require a non-empty `subject` string, raising `ValueError("TokenPairService.logout requires subject when revoking access_jti")` if `subject` is `None` or blank, then call `await self._revocation_store.revoke(access_jti, subject=subject, expires_at=access_expires_at)`.
     - When `self._revocation_store is None` or `access_jti is None`: skip JTI revocation.
     - When `clear_cookies is True`: call `self.clear_cookies(request=request, response=response)`.

### `src/py/vertebra/framework/security/__init__.py`

- Add all 12 symbols to `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP`. Map `"TokenCookieConfig"` to `("vertebra.framework.security._config", "TokenCookieConfig")` and the other 11 symbols to `"vertebra.framework.security.refresh_tokens"`.

## Edge Cases & Error Semantics

- **`__Host-` refresh path trap**: `TokenCookieConfig(refresh_cookie_name="__Host-vtb-refresh", refresh_path="/auth/refresh")` must raise `ImproperConfigurationError` because RFC 6265bis requires `Path=/` on `__Host-` cookies.
- **`set_cookies=True` without `cookie_config`**: Raises `ImproperConfigurationError` immediately before minting tokens.
- **Explicit logout vs replay**: Presenting an unrotated token from an explicitly revoked family returns `REVOKED` without bumping `SecurityEpochStore`, preserving active sessions on the user's other devices.
- **Replay clears browser cookies**: When `refresh_pair(..., set_cookies=True, request=req)` returns `REPLAY_DETECTED`, `REVOKED`, `EXPIRED`, or `EPOCH_MISMATCH`, call `clear_cookies(request=request, response=response)` so browser token cookies expire.
- **JTI revocation requires `subject`**: Calling `logout(family_id=..., access_jti=...)` with `subject=None` while `revocation_store` is configured raises `ValueError`. Providing both `family_id` and `subject` revokes only `family_id` plus `(subject, access_jti)` without revoking other families.
- **Revocation store optional**: `TokenPairService.logout` skips JTI revocation when `revocation_store` or `access_jti` is `None`.

## Public-Seam Test Blueprint

Extend `src/py/tests/unit/framework/security/test_refresh_tokens.py`:

- **`TokenCookieConfig` validation**: Test `__Host-` path/domain/secure rules, `__Secure-` secure rule, `same_site="none"` secure requirement, duplicate cookie name rejection, and `HttpOnly`/`Max-Age`/`Expires` formatting in active and expired headers. Verify `vertebra.framework.security._config.TokenCookieConfig is vertebra.framework.security.refresh_tokens.TokenCookieConfig`.
- **`RefreshTokenService` rotation, replay, and epoch resolution**:
  - Test `issue(..., security_epoch=None)` resolves `epoch_store.current_epoch(subject)` (default `0`).
  - Test `issue` -> `rotate` -> replay of rotated token returns `REPLAY_DETECTED`, sets `family_revoked=True`, bumps `MemorySecurityEpochStore`, and emits `"replay_detected"` `SecurityEvent`.
  - Test presenting an unrotated token after `revoke_family` returns `REVOKED`, sets `epoch_bumped=False`, emits `"revoked"` `SecurityEvent`, and leaves another family for the same subject rotatable.
  - Test `REFRESH_ROTATE` rate limits, epoch mismatch rejection, and fail-closed `UNAVAILABLE` on backend failure.
- **`TokenPairService` dual delivery & logout**:
  - Test `issue_pair` from `Principal` and `LocalAccountState`, verifying `security_epoch=None` resolves via `epoch_store.current_epoch(subject)` and stamps the same epoch on both access JWT (`se` claim) and refresh record.
  - Test `refresh_pair` minting a fresh JWT and rotated refresh token, `attach_cookies` on `SET_COOKIES_STATE_KEY` and `Response`, `clear_cookies` on logout and replay, `extract_refresh_token`, `repr(pair)` redaction, and lazy exports from `vertebra.framework.security`.
  - Test single-device `logout(family_id=..., subject=..., access_jti=...)` revokes only that family plus `(subject, access_jti)`, `logout(subject=...)` revokes all families, `logout(family_id=..., access_jti=...)` without `subject` raises `ValueError`, and a read-only revocation store without `revoke` raises `ImproperConfigurationError`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/security/test_refresh_tokens.py src/py/tests/unit/framework/security/test_config.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/security/_config.py src/py/vertebra/framework/security/refresh_tokens.py src/py/vertebra/framework/security/__init__.py src/py/tests/unit/framework/security/test_refresh_tokens.py
uv run --no-sync mypy src/py/vertebra/framework/security/_config.py src/py/vertebra/framework/security/refresh_tokens.py src/py/vertebra/framework/security/__init__.py src/py/tests/unit/framework/security/test_refresh_tokens.py
uv run --no-sync pyright src/py/vertebra/framework/security/_config.py src/py/vertebra/framework/security/refresh_tokens.py src/py/vertebra/framework/security/__init__.py
```

## Acceptance Criteria

- [ ] `TokenCookieConfig` lives in `vertebra.framework.security._config` (zero store/runtime imports) and all 12 symbols export from both `vertebra.framework.security.refresh_tokens` and `vertebra.framework.security`.
- [ ] `RefreshTokenService` distinguishes `REPLAY_DETECTED` (with optional epoch bump) from `REVOKED` (without epoch bump), resolves `security_epoch=None` from `epoch_store`, and integrates `REFRESH_ROTATE` rate limits and `SecurityEventSink`.
- [ ] `TokenCookieConfig` enforces `__Host-` and `__Secure-` invariants and `TokenPair.__repr__` redacts both tokens.
- [ ] `TokenPairService` shares resolved `security_epoch` across access and refresh issuance, coordinates `SET_COOKIES_STATE_KEY` and `Response` cookie emission, and enforces typed JTI revocation requiring `subject` on `logout`.
- [ ] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- Reuse `_find_cookie` from `vertebra.framework.security._surface` inside `extract_refresh_token` rather than duplicating cookie parsing.

[^src-security-config]: `src/py/vertebra/framework/security/_config.py` — Security config structs and cookie validation constants.
[^src-revocation]: `src/py/vertebra/framework/security/revocation.py` — AccessTokenRevocationStore, SecurityEpochStore, and revoke contracts.
[^src-sessions]: `src/py/vertebra/framework/security/sessions.py` — SessionBindingConfig RFC 6265bis validation and SET_COOKIES_STATE_KEY emission.
[^src-operations]: `src/py/vertebra/framework/security/operations.py` — REFRESH_ROTATE rate-limit operation and OperationRateLimitGuard.
[^src-security-init]: `src/py/vertebra/framework/security/__init__.py` — Security package lazy export table.
[^src-local-auth]: `src/py/vertebra/framework/auth/local.py` — LocalAccessTokenIssuer Principal and claims issuance.
