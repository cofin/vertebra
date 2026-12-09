---
type: Task
id: "ch02-auth-security-sqlspec:t03"
chapter_id: ch02-auth-security-sqlspec
title: "LocalAccessTokenIssuer Principal and explicit claims issuance"
description: "Extend LocalAccessTokenIssuer to issue HS256 access tokens from a Principal or explicit claims alongside LocalAccountState (#306)."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/auth/local.py:408-696"
  - "src/py/vertebra/framework/auth/local.py:1132-1182"
  - "src/py/vertebra/framework/security/_principal.py:286-406"
  - "src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py:455-591"
files:
  - src/py/vertebra/framework/auth/local.py
tests:
  - src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
estimated_loc: 145
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-local-auth
    resource: src/py/vertebra/framework/auth/local.py
    title: "LocalAccessTokenIssuer and LocalBearerIdentityResolver"
  - id: src-principal
    resource: src/py/vertebra/framework/security/_principal.py
    title: "Principal struct and from_jwt conversion"
  - id: src-test-local
    resource: src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
    title: "Local auth and access token issuer tests"
tags:
  - auth
  - security
  - jwt
completed_at: 2026-12-09T21:10:17Z
blocked_reason: null
---

# Task t03 — LocalAccessTokenIssuer Principal and explicit claims issuance

## Objective & Scope Boundary

Extend `LocalAccessTokenIssuer` in `src/py/vertebra/framework/auth/local.py` [^src-local-auth] so callers can issue HS256 access tokens directly from a `Principal` or explicit claims (`subject`, `security_epoch`, `tenant_id`, `scopes`, `amr`, `traits`, `extra_claims`) in addition to `LocalAccountState[Any]` (`#306`, `REQ-03`). Also propagate `tenant_id` in `LocalBearerIdentityResolver.resolve`.

Out of scope: refresh-token services (`t04`), `SecurityPlugin` cookie verification (`t05`), and CLI changes (`t06`). Preserve existing `LocalAccountState` issuance behavior unchanged and keep zero inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/local.py:408-696` — `LocalAccessToken`, `LocalAccessTokenIssuer`, and `LocalBearerIdentityResolver`.
- `src/py/vertebra/framework/auth/local.py:1132-1182` — claim-text, UTC, and lifetime validation helpers.
- `src/py/vertebra/framework/security/_principal.py:286-406` — `Principal` fields and `Principal.from_jwt` claim parsing [^src-principal].
- `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py:455-591` — existing `LocalAccessTokenIssuer` and `LocalBearerIdentityResolver` test coverage [^src-test-local].

## Symbol & Signature Contracts

### `src/py/vertebra/framework/auth/local.py`

1. Extend `LocalAccessTokenIssuer.issue`:
   ```python
   async def issue(
       self,
       account: LocalAccountState[Any] | Principal[Any],
       *,
       security_epoch: int | None = None,
       scopes: AbstractSet[str] = frozenset(),
       evidence: AuthenticationEvidence | None = None,
       now: datetime | None = None,
   ) -> LocalAccessToken | InvalidCredentials | VerificationUnavailable:
   ```
   - When `isinstance(account, Principal)`:
     - Return `InvalidCredentials()` if `not account.is_authenticated` or not `_is_strict_claim_text(account.subject)`.
     - Resolve `effective_epoch`: use explicit `security_epoch` when provided; else read `account.claims.get("se")` when `type is int and >= 0`; else `0`.
     - Resolve `effective_scopes = scopes if scopes else account.scopes`.
     - Delegate to `issue_claims(...)` passing `subject=account.subject`, `security_epoch=effective_epoch`, `tenant_id=account.tenant_id`, `scopes=effective_scopes`, `evidence=evidence`, `extra_claims` holding optional `"email": account.email` and `"roles": sorted(account.roles)` when present, and `now=now`.
   - When `account` is `LocalAccountState[Any]`:
     - Preserve exact existing checks (`if not account.active or not account.verified: return InvalidCredentials()`), using explicit `security_epoch` when supplied or `account.security_epoch` otherwise.
2. Add `LocalAccessTokenIssuer.issue_claims`:
   ```python
   async def issue_claims(
       self,
       *,
       subject: str,
       security_epoch: int = 0,
       tenant_id: str | None = None,
       scopes: AbstractSet[str] = frozenset(),
       amr: Sequence[str] = (),
       traits: AbstractSet[AssuranceTrait] = frozenset(),
       evidence: AuthenticationEvidence | None = None,
       extra_claims: Mapping[str, Any] | None = None,
       now: datetime | None = None,
   ) -> LocalAccessToken | InvalidCredentials | VerificationUnavailable:
   ```
   - Define module constants `_MAX_SECURITY_EPOCH = 9_223_372_036_854_775_807` and `_RESERVED_ACCESS_TOKEN_CLAIMS: frozenset[str] = frozenset({"iss", "aud", "sub", "client_id", "jti", "iat", "exp", "se", "scope", "tenant_id", "auth_time", "amr", "security_traits"})` in `src/py/vertebra/framework/auth/local.py`.
   - Validate `subject`, `security_epoch` (`0 <= security_epoch <= _MAX_SECURITY_EPOCH`), and optional `tenant_id`. Raise `ValueError` on invalid claims or when `extra_claims` overwrites any key in `_RESERVED_ACCESS_TOKEN_CLAIMS`.
   - Merge `amr` (explicit `amr` if non-empty, else `_resolve_amr(evidence)`) and `traits` (explicit `traits` unioned with `evidence.traits` when present).
   - Emit `"tenant_id"` when `tenant_id is not None` and `"scope"` when non-empty.
   - Share one private `_sign_claims_payload(...)` helper across `issue` and `issue_claims` so clock/JTI/signing failures uniformly return `VerificationUnavailable()`.
3. Update `LocalBearerIdentityResolver.resolve`:
   - Read optional `raw_tenant = claims.get("tenant_id")` (strict non-empty string) and pass `tenant_id=tenant_id` when constructing `Principal(...)`.

## Edge Cases & Error Semantics

- **Anonymous `Principal`**: `issue(Principal.anonymous())` returns `InvalidCredentials()` without signing a token.
- **Invalid explicit claims**: Passing blank `subject`, `security_epoch=-1`, or `extra_claims` containing any reserved or security-enforced key (`iss`, `sub`, `scope`, `tenant_id`, `auth_time`, `amr`, `security_traits`) raises `ValueError` at the public API boundary.
- **Scope inheritance**: `issue(Principal(subject="u1", scopes=frozenset({"read"})))` includes `"scope": "read"`; passing explicit `scopes=frozenset({"admin"})` overrides the principal's scopes for least-privilege narrowing.
- **Compatibility with `JWTAuthGuard`**: Tokens minted by `issue(principal)` and `issue_claims(...)` pass `JWTAuthGuard.verify_token` and hydrate `tenant_id`, `roles`, `email`, and `scopes` through `Principal.from_jwt`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py` [^src-test-local]:

- Test `LocalAccessTokenIssuer.issue` with a populated `Principal` (subject, `tenant_id`, `email`, `roles`, `scopes`, `claims={"se": 3}`) and verify decoded claims via `issuer.verify_token` and `JWTAuthGuard.verify_token` + `Principal.from_jwt`.
- Test anonymous `Principal.anonymous()` returns `InvalidCredentials`.
- Test `LocalAccessTokenIssuer.issue_claims` with explicit `subject`, `security_epoch`, `tenant_id`, `scopes`, `amr=("hwk", "uv")`, `traits=frozenset({AssuranceTrait.PHISHING_RESISTANT})`, and non-reserved `extra_claims`.
- Test invalid `subject`, negative `security_epoch`, blank `tenant_id`, and reserved or security-enforced claim overrides (`extra_claims={"iss": "evil"}`, `{"scope": "admin"}`, `{"tenant_id": "other"}`, `{"auth_time": 0}`, `{"amr": ["hwk"]}`, `{"security_traits": ["phishing_resistant"]}`) raise `ValueError`.
- Test `LocalBearerIdentityResolver.resolve` propagates `"tenant_id"` into the returned `Principal.tenant_id`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/auth/local.py src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
uv run --no-sync mypy src/py/vertebra/framework/auth/local.py src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
uv run --no-sync pyright src/py/vertebra/framework/auth/local.py
```

## Acceptance Criteria

- [ ] `LocalAccessTokenIssuer.issue` supports both `LocalAccountState[Any]` and `Principal[Any]` with zero breaking changes to existing callers.
- [ ] `LocalAccessTokenIssuer.issue_claims` mints validated HS256 JWTs and blocks reserved claim overrides.
- [ ] Tokens minted from `Principal` and explicit claims verify through both `LocalAccessTokenIssuer.verify_token` and `JWTAuthGuard.verify_token`.
- [ ] All verification commands pass with zero errors and zero inline `#` comments.

## Notes & Discoveries

- Rust `JWTGuard` validates HS256 tokens signed with header `{"alg": "HS256", "typ": "at+jwt"}` directly against `KeyRing.primary`.

[^src-local-auth]: `src/py/vertebra/framework/auth/local.py` — LocalAccessTokenIssuer and LocalBearerIdentityResolver.
[^src-principal]: `src/py/vertebra/framework/security/_principal.py` — Principal struct and from_jwt conversion.
[^src-test-local]: `src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py` — Local auth and access token issuer tests.
