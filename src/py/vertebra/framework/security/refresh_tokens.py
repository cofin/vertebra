"""Rotating refresh-token service, dual-delivery token-pair coordinator, and cookie helpers."""

import base64
import logging
import secrets
import uuid
from collections.abc import Callable, Sequence
from collections.abc import Set as AbstractSet
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, runtime_checkable

import msgspec

from vertebra.framework.security._config import TokenCookieConfig
from vertebra.framework.security._policy import InvalidCredentials, VerificationUnavailable
from vertebra.framework.security._principal import AssuranceTrait, AuthenticationEvidence, Principal
from vertebra.framework.security._refresh_stores import (
    KVRefreshTokenStore,
    MemoryRefreshTokenStore,
    RefreshRotationOutcome,
    RefreshRotationResult,
    RefreshTokenConfig,
    RefreshTokenRecord,
    RefreshTokenStore,
    SQLSpecRefreshTokenStore,
    hash_refresh_token,
)
from vertebra.framework.security._surface import _find_cookie
from vertebra.framework.security.events import SecurityEvent, SecurityEventSink, emit_security_event
from vertebra.framework.security.operations import (
    REFRESH_ROTATE,
    OperationRateLimitGuard,
    RateLimited,
    RateLimitUnavailable,
)
from vertebra.framework.security.sessions import SET_COOKIES_STATE_KEY
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.validation import contains_control_or_whitespace

if TYPE_CHECKING:
    from vertebra._vertebra import Request, Response
    from vertebra.framework.auth.accounts import LocalAccountState
    from vertebra.framework.auth.local import LocalAccessTokenIssuer
    from vertebra.framework.security.revocation import AccessTokenRevocationStore, SecurityEpochStore

__all__ = (
    "CookieTokenResponse",
    "KVRefreshTokenStore",
    "MemoryRefreshTokenStore",
    "RefreshRotationOutcome",
    "RefreshRotationResult",
    "RefreshTokenConfig",
    "RefreshTokenRecord",
    "RefreshTokenRequest",
    "RefreshTokenService",
    "RefreshTokenStore",
    "SQLSpecRefreshTokenStore",
    "TokenCookieConfig",
    "TokenDelivery",
    "TokenErrorResponse",
    "TokenPair",
    "TokenPairService",
)


@runtime_checkable
class _AccessTokenRevoker(Protocol):
    """Protocol for access-token revocation stores supporting async JTI revocation writes."""

    async def revoke(
        self,
        jti: str,
        *,
        subject: str,
        expires_at: datetime | None = None,
    ) -> None:
        """Persist a revocation record for ``(subject, jti)`` until ``expires_at``."""
        ...


class TokenPair(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Secret-safe access and refresh token pair returned by ``TokenPairService``."""

    access_token: str
    refresh_token: str
    expires_in: int
    refresh_expires_in: int
    token_type: Literal["Bearer"] = "Bearer"
    jti: str = ""
    family_id: str = ""
    expires_at: datetime | None = None
    refresh_expires_at: datetime | None = None

    def __post_init__(self) -> None:
        """Validate token presence, positive whole-second lifetimes, and UTC expiration timestamps."""
        if not self.access_token or not self.refresh_token:
            msg = "TokenPair requires non-empty access_token and refresh_token"
            raise ValueError(msg)
        raw_expires_in: object = self.expires_in
        raw_refresh_expires_in: object = self.refresh_expires_in
        if type(raw_expires_in) is not int or self.expires_in < 1:
            msg = "TokenPair.expires_in must be a positive integer"
            raise ValueError(msg)
        if type(raw_refresh_expires_in) is not int or self.refresh_expires_in < 1:
            msg = "TokenPair.refresh_expires_in must be a positive integer"
            raise ValueError(msg)
        if self.expires_at is not None:
            utc_expires = _aware_utc(self.expires_at)
            if utc_expires is not self.expires_at:
                msgspec.structs.force_setattr(self, "expires_at", utc_expires)
        if self.refresh_expires_at is not None:
            utc_refresh_expires = _aware_utc(self.refresh_expires_at)
            if utc_refresh_expires is not self.refresh_expires_at:
                msgspec.structs.force_setattr(self, "refresh_expires_at", utc_refresh_expires)

    def __repr__(self) -> str:
        """Return a redacted representation omitting both access and refresh tokens."""
        return (
            f"TokenPair(access_token=<redacted>, refresh_token=<redacted>, "
            f"expires_in={self.expires_in!r}, refresh_expires_in={self.refresh_expires_in!r}, "
            f"token_type={self.token_type!r}, jti={self.jti!r}, family_id={self.family_id!r}, "
            f"expires_at={self.expires_at!r}, refresh_expires_at={self.refresh_expires_at!r})"
        )


class TokenDelivery(StrEnum):
    """Transport used to hand a token pair to the client."""

    COOKIE = "cookie"
    BEARER = "bearer"


class CookieTokenResponse(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Secret-free JSON body returned when both tokens travel in HttpOnly cookies."""

    expires_in: int
    refresh_expires_in: int
    expires_at: datetime | None = None
    refresh_expires_at: datetime | None = None
    delivery: Literal["cookie"] = "cookie"


class RefreshTokenRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Optional JSON body carrying a refresh token from a native client."""

    refresh_token: str | None = None


type _TokenErrorCode = Literal["invalid_request", "invalid_grant", "rate_limited", "temporarily_unavailable"]


class TokenErrorResponse(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Error body returned by the built-in refresh and logout endpoints."""

    error: _TokenErrorCode
    outcome: RefreshRotationOutcome | None = None


class RefreshTokenService:
    """High-level refresh-token issuance, single-use rotation, replay detection, and revocation service."""

    __slots__ = ("_clock", "_config", "_entropy", "_epoch_store", "_events", "_rate_limits", "_store")

    def __init__(
        self,
        store: RefreshTokenStore,
        config: RefreshTokenConfig | None = None,
        *,
        epoch_store: "SecurityEpochStore | None" = None,
        rate_limits: OperationRateLimitGuard | None = None,
        events: SecurityEventSink | None = None,
        clock: Callable[[], datetime] | None = None,
        entropy: Callable[[int], bytes] = secrets.token_bytes,
    ) -> None:
        """Initialize the refresh-token lifecycle service.

        Args:
            store: Backing ``RefreshTokenStore`` persisting SHA-256 token digests and families.
            config: Refresh-token lifetime, entropy, prefix, and replay policy configuration.
            epoch_store: Optional ``SecurityEpochStore`` consulted during issuance and rotation.
            rate_limits: Optional ``OperationRateLimitGuard`` enforcing ``REFRESH_ROTATE`` budgets.
            events: Optional ``SecurityEventSink`` receiving secret-free audit events.
            clock: Callable returning timezone-aware UTC ``datetime``.
            entropy: Callable generating ``n`` cryptographically random bytes.
        """
        self._store = store
        self._config = config if config is not None else RefreshTokenConfig()
        self._epoch_store = epoch_store
        self._rate_limits = rate_limits
        self._events = events
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._entropy = entropy

    @property
    def config(self) -> RefreshTokenConfig:
        """Configured ``RefreshTokenConfig`` instance."""
        return self._config

    @property
    def store(self) -> RefreshTokenStore:
        """Backing ``RefreshTokenStore`` instance."""
        return self._store

    @property
    def epoch_store(self) -> "SecurityEpochStore | None":
        """Configured ``SecurityEpochStore``, or ``None`` when epoch checks are disabled."""
        return self._epoch_store

    async def issue(
        self,
        *,
        subject: str,
        tenant_id: str | None = None,
        security_epoch: int | None = None,
        scopes: AbstractSet[str] = frozenset(),
        roles: AbstractSet[str] = frozenset(),
        email: str | None = None,
        auth_time: datetime | None = None,
        amr: Sequence[str] = (),
        security_traits: Sequence[str] = (),
        family_id: str | None = None,
        now: datetime | None = None,
    ) -> tuple[str, RefreshTokenRecord]:
        """Mint and persist a fresh single-use refresh token, returning ``(raw_token, record)``."""
        current = _aware_utc(self._clock() if now is None else now)
        if security_epoch is not None:
            resolved_epoch = security_epoch
        elif self._epoch_store is not None:
            resolved_epoch = await self._epoch_store.current_epoch(subject)
        else:
            resolved_epoch = 0
        raw_token = self._generate_raw_token()
        resolved_family_id = family_id if family_id is not None else _new_id("rf_")
        resolved_auth_time = _aware_utc(auth_time) if auth_time is not None else current
        record = RefreshTokenRecord(
            token_id=_new_id("rt_"),
            token_hash=hash_refresh_token(raw_token),
            family_id=resolved_family_id,
            subject=subject,
            issued_at=current,
            expires_at=current + self._config.lifetime,
            tenant_id=tenant_id,
            security_epoch=resolved_epoch,
            scopes=tuple(sorted(scopes)),
            roles=tuple(sorted(roles)),
            email=email,
            auth_time=resolved_auth_time,
            amr=tuple(amr),
            security_traits=tuple(sorted(set(security_traits))),
        )
        await self._store.create(record)
        return raw_token, record

    async def rotate(
        self,
        raw_token: str,
        *,
        client_key: str | None = None,
        now: datetime | None = None,
    ) -> RefreshRotationResult:
        """Atomically rotate ``raw_token`` with replay containment, epoch checking, and rate limiting."""
        if self._rate_limits is not None:
            decision = await self._rate_limits.check(
                REFRESH_ROTATE,
                client_key=client_key,
                identifier=None,
            )
            if isinstance(decision, RateLimited):
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.RATE_LIMITED,
                    retry_after=decision.retry_after,
                )
            if isinstance(decision, RateLimitUnavailable):
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.UNAVAILABLE,
                    retry_after=decision.retry_after,
                )

        try:
            token_hash = hash_refresh_token(raw_token)
        except ValueError:
            return RefreshRotationResult(outcome=RefreshRotationOutcome.INVALID)

        explicit_now = _aware_utc(now) if now is not None else None
        try:
            current = explicit_now if explicit_now is not None else _aware_utc(self._clock())
            existing = await self._store.get_by_hash(token_hash)
            if existing is None:
                return RefreshRotationResult(outcome=RefreshRotationOutcome.INVALID)

            if existing.revoked_at is not None or await self._store.is_family_revoked(existing.family_id):
                return await self._handle_revoked(existing, current=current)

            if existing.rotated_at is not None or existing.replaced_by_id is not None:
                return await self._handle_replay(existing, current=current)

            if existing.expires_at <= current:
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.EXPIRED,
                    prior_record=existing,
                )

            if self._epoch_store is not None:
                current_epoch = await self._epoch_store.current_epoch(existing.subject)
                if current_epoch != existing.security_epoch:
                    await self._store.revoke_family(existing.family_id, now=current)
                    return RefreshRotationResult(
                        outcome=RefreshRotationOutcome.EPOCH_MISMATCH,
                        prior_record=existing,
                        family_revoked=True,
                        epoch_bumped=False,
                    )

            new_raw_token = self._generate_raw_token()
            replacement = RefreshTokenRecord(
                token_id=_new_id("rt_"),
                token_hash=hash_refresh_token(new_raw_token),
                family_id=existing.family_id,
                subject=existing.subject,
                issued_at=current,
                expires_at=current + self._config.lifetime,
                tenant_id=existing.tenant_id,
                security_epoch=existing.security_epoch,
                scopes=existing.scopes,
                roles=existing.roles,
                email=existing.email,
                auth_time=existing.auth_time if existing.auth_time is not None else existing.issued_at,
                amr=existing.amr,
                security_traits=existing.security_traits,
            )
            store_result = await self._store.rotate(token_hash, replacement, now=current)
            if store_result.outcome is RefreshRotationOutcome.ROTATED:
                await self._emit_event(
                    outcome=_OUTCOME_ROTATED,
                    subject=existing.subject,
                    family_id=existing.family_id,
                    occurred_at=current,
                )
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.ROTATED,
                    raw_token=new_raw_token,
                    record=store_result.record if store_result.record is not None else replacement,
                    prior_record=store_result.prior_record if store_result.prior_record is not None else existing,
                    family_revoked=False,
                    epoch_bumped=False,
                )
            if store_result.outcome is RefreshRotationOutcome.REPLAY_DETECTED:
                prior = store_result.prior_record if store_result.prior_record is not None else existing
                bumped = await self._maybe_bump_epoch(prior.subject)
                await self._emit_event(
                    outcome=_OUTCOME_REPLAY_DETECTED,
                    subject=prior.subject,
                    family_id=prior.family_id,
                    occurred_at=current,
                )
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.REPLAY_DETECTED,
                    prior_record=prior,
                    family_revoked=True,
                    epoch_bumped=bumped,
                )
            if store_result.outcome is RefreshRotationOutcome.REVOKED:
                prior = store_result.prior_record if store_result.prior_record is not None else existing
                await self._emit_event(
                    outcome=_OUTCOME_REVOKED,
                    subject=prior.subject,
                    family_id=prior.family_id,
                    occurred_at=current,
                )
                return RefreshRotationResult(
                    outcome=RefreshRotationOutcome.REVOKED,
                    prior_record=prior,
                    family_revoked=True,
                    epoch_bumped=False,
                )
        except Exception:
            _logger.exception("Refresh-token rotation failed closed due to backend error")
            return RefreshRotationResult(outcome=RefreshRotationOutcome.UNAVAILABLE)
        else:
            return store_result

    async def revoke_family(self, family_id: str, *, now: datetime | None = None) -> int:
        """Revoke all refresh tokens belonging to ``family_id`` and return the newly revoked count."""
        current = _aware_utc(self._clock() if now is None else now)
        return await self._store.revoke_family(family_id, now=current)

    async def revoke_subject(self, subject: str, *, now: datetime | None = None) -> int:
        """Revoke all refresh-token families belonging to ``subject`` and return the newly revoked count."""
        current = _aware_utc(self._clock() if now is None else now)
        return await self._store.revoke_subject(subject, now=current)

    async def _find_record(self, raw_token: str) -> RefreshTokenRecord | None:
        """Return the stored record for ``raw_token``, or ``None`` when it is malformed or unknown."""
        try:
            digest = hash_refresh_token(raw_token)
        except ValueError:
            return None
        return await self._store.get_by_hash(digest)

    def _generate_raw_token(self) -> str:
        raw_bytes = self._entropy(self._config.token_bytes)
        return f"{self._config.token_prefix}{_urlsafe_segment(raw_bytes)}"

    async def _handle_replay(
        self,
        existing: RefreshTokenRecord,
        *,
        current: datetime,
    ) -> RefreshRotationResult:
        await self._store.revoke_family(existing.family_id, now=current)
        bumped = await self._maybe_bump_epoch(existing.subject)
        await self._emit_event(
            outcome=_OUTCOME_REPLAY_DETECTED,
            subject=existing.subject,
            family_id=existing.family_id,
            occurred_at=current,
        )
        return RefreshRotationResult(
            outcome=RefreshRotationOutcome.REPLAY_DETECTED,
            prior_record=existing,
            family_revoked=True,
            epoch_bumped=bumped,
        )

    async def _handle_revoked(
        self,
        existing: RefreshTokenRecord,
        *,
        current: datetime,
    ) -> RefreshRotationResult:
        await self._emit_event(
            outcome=_OUTCOME_REVOKED,
            subject=existing.subject,
            family_id=existing.family_id,
            occurred_at=current,
        )
        return RefreshRotationResult(
            outcome=RefreshRotationOutcome.REVOKED,
            prior_record=existing,
            family_revoked=True,
            epoch_bumped=False,
        )

    async def _maybe_bump_epoch(self, subject: str) -> bool:
        if self._config.bump_epoch_on_replay and self._epoch_store is not None:
            await self._epoch_store.bump_epoch(subject)
            return True
        return False

    async def _emit_event(
        self,
        *,
        outcome: str,
        subject: str,
        family_id: str,
        occurred_at: datetime,
    ) -> None:
        if self._events is None:
            return
        event = SecurityEvent(
            event_id=_new_event_id(),
            occurred_at=occurred_at,
            operation=REFRESH_ROTATE,
            outcome=outcome,
            account_id=subject,
            family_id=family_id,
        )
        await emit_security_event(self._events, event)


class TokenPairService:
    """Coordinator pairing short-lived local access JWTs with rotating refresh tokens and cookies."""

    __slots__ = ("_access_issuer", "_clock", "_cookie_config", "_refresh_service", "_revocation_store")

    def __init__(
        self,
        access_issuer: "LocalAccessTokenIssuer",
        refresh_service: RefreshTokenService,
        *,
        cookie_config: TokenCookieConfig | None = None,
        revocation_store: "AccessTokenRevocationStore | _AccessTokenRevoker | None" = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Initialize the access and refresh token-pair service.

        Args:
            access_issuer: ``LocalAccessTokenIssuer`` signing short-lived HS256 access tokens.
            refresh_service: ``RefreshTokenService`` managing rotating refresh-token families.
            cookie_config: Optional ``TokenCookieConfig`` enabling HttpOnly cookie delivery.
            revocation_store: Optional writable revocation store supporting async ``revoke(...)``.
            clock: Callable returning timezone-aware UTC ``datetime``.

        Raises:
            ImproperConfigurationError: When ``revocation_store`` is supplied without an async ``revoke`` method.
        """
        if revocation_store is not None and not isinstance(revocation_store, _AccessTokenRevoker):
            msg = "TokenPairService.revocation_store must implement async revoke(jti, *, subject, expires_at=None)"
            raise ImproperConfigurationError(msg)
        self._access_issuer = access_issuer
        self._refresh_service = refresh_service
        self._cookie_config = cookie_config
        self._revocation_store: _AccessTokenRevoker | None = revocation_store
        self._clock: Callable[[], datetime] = clock or _utc_now

    @property
    def cookie_config(self) -> TokenCookieConfig | None:
        """Configured ``TokenCookieConfig``, or ``None`` when cookie delivery is disabled."""
        return self._cookie_config

    @property
    def refresh_service(self) -> RefreshTokenService:
        """Configured ``RefreshTokenService``."""
        return self._refresh_service

    async def issue_pair(
        self,
        principal_or_account: "LocalAccountState[Any] | Principal[Any]",
        *,
        scopes: AbstractSet[str] = frozenset(),
        evidence: AuthenticationEvidence | None = None,
        security_epoch: int | None = None,
        request: "Request | None" = None,
        response: "Response | None" = None,
        set_cookies: bool = False,
        now: datetime | None = None,
    ) -> TokenPair | InvalidCredentials | VerificationUnavailable:
        """Issue a synchronized access and refresh token pair sharing a single resolved security epoch."""
        if set_cookies and self._cookie_config is None:
            msg = "TokenPairService requires cookie_config when set_cookies=True"
            raise ImproperConfigurationError(msg)

        current = _aware_utc(self._clock() if now is None else now)
        if isinstance(principal_or_account, Principal):
            if not principal_or_account.is_authenticated or not _is_strict_claim_text(principal_or_account.subject):
                return InvalidCredentials()
            subject = principal_or_account.subject
            tenant_id = principal_or_account.tenant_id
            effective_scopes: AbstractSet[str] = scopes or principal_or_account.scopes
            effective_roles: AbstractSet[str] = principal_or_account.roles
            effective_email: str | None = principal_or_account.email or None
        else:
            if not principal_or_account.active or not principal_or_account.verified:
                return InvalidCredentials()
            subject = principal_or_account.account_id
            tenant_id = None
            effective_scopes = scopes
            effective_roles = frozenset()
            effective_email = None

        if security_epoch is not None:
            effective_epoch = security_epoch
        elif self._refresh_service.epoch_store is not None:
            try:
                effective_epoch = await self._refresh_service.epoch_store.current_epoch(subject)
            except Exception:
                _logger.exception("Security epoch lookup failed during token-pair issuance")
                return VerificationUnavailable()
        elif isinstance(principal_or_account, Principal):
            raw_epoch = principal_or_account.claims.get("se")
            effective_epoch = raw_epoch if type(raw_epoch) is int and 0 <= raw_epoch <= _MAX_SECURITY_EPOCH else 0
        else:
            effective_epoch = principal_or_account.security_epoch

        access_result = await self._access_issuer.issue(
            principal_or_account,
            security_epoch=effective_epoch,
            scopes=effective_scopes,
            evidence=evidence,
            now=current,
        )
        if isinstance(access_result, (InvalidCredentials, VerificationUnavailable)):
            return access_result

        auth_time = _resolve_auth_time(evidence, fallback=current)
        security_traits = tuple(sorted(trait.value for trait in evidence.traits)) if evidence is not None else ()
        try:
            raw_refresh, refresh_record = await self._refresh_service.issue(
                subject=subject,
                tenant_id=tenant_id,
                security_epoch=effective_epoch,
                scopes=effective_scopes,
                roles=effective_roles,
                email=effective_email,
                auth_time=auth_time,
                amr=_resolve_amr(evidence),
                security_traits=security_traits,
                now=current,
            )
        except Exception:
            _logger.exception("Refresh-token issuance failed during token-pair issuance")
            return VerificationUnavailable()

        refresh_expires_in = max(1, int((refresh_record.expires_at - current).total_seconds()))
        pair = TokenPair(
            access_token=access_result.access_token,
            refresh_token=raw_refresh,
            expires_in=access_result.expires_in,
            refresh_expires_in=refresh_expires_in,
            token_type=access_result.token_type,
            jti=access_result.jti,
            family_id=refresh_record.family_id,
            expires_at=access_result.expires_at,
            refresh_expires_at=refresh_record.expires_at,
        )
        if set_cookies:
            self.attach_cookies(pair, request=request, response=response)
        return pair

    async def refresh_pair(
        self,
        raw_refresh_token: str,
        *,
        client_key: str | None = None,
        request: "Request | None" = None,
        response: "Response | None" = None,
        set_cookies: bool = False,
        now: datetime | None = None,
    ) -> TokenPair | RefreshRotationResult | InvalidCredentials | VerificationUnavailable:
        """Rotate ``raw_refresh_token`` and mint a fresh access token, clearing cookies on terminal failures."""
        if set_cookies and self._cookie_config is None:
            msg = "TokenPairService requires cookie_config when set_cookies=True"
            raise ImproperConfigurationError(msg)

        current = _aware_utc(self._clock() if now is None else now)
        rotation = await self._refresh_service.rotate(
            raw_refresh_token,
            client_key=client_key,
            now=current,
        )
        if rotation.outcome is not RefreshRotationOutcome.ROTATED:
            if set_cookies and _clears_token_cookies(rotation):
                self.clear_cookies(request=request, response=response)
            return rotation

        record = rotation.record
        raw_token = rotation.raw_token
        if record is None or raw_token is None:
            return VerificationUnavailable()

        extra_claims: dict[str, Any] = {}
        if record.email:
            extra_claims["email"] = record.email
        if record.roles:
            extra_claims["roles"] = list(record.roles)
        traits = _parse_assurance_traits(record.security_traits)
        effective_auth_time = record.auth_time if record.auth_time is not None else record.issued_at
        refresh_evidence = AuthenticationEvidence(
            mechanism="refresh_token",
            authenticated_at=effective_auth_time,
            amr=record.amr,
            traits=traits,
        )
        access_result = await self._access_issuer.issue_claims(
            subject=record.subject,
            security_epoch=record.security_epoch,
            tenant_id=record.tenant_id,
            scopes=frozenset(record.scopes),
            amr=record.amr,
            traits=traits,
            evidence=refresh_evidence,
            extra_claims=extra_claims or None,
            now=current,
        )
        if isinstance(access_result, (InvalidCredentials, VerificationUnavailable)):
            try:
                await self._refresh_service.revoke_family(record.family_id, now=current)
            except Exception:
                _logger.exception(
                    "Failed to revoke refresh-token family %r after access-token issuance failure",
                    record.family_id,
                )
            if set_cookies and _clears_token_cookies(access_result):
                self.clear_cookies(request=request, response=response)
            return access_result

        refresh_expires_in = max(1, int((record.expires_at - current).total_seconds()))
        pair = TokenPair(
            access_token=access_result.access_token,
            refresh_token=raw_token,
            expires_in=access_result.expires_in,
            refresh_expires_in=refresh_expires_in,
            token_type=access_result.token_type,
            jti=access_result.jti,
            family_id=record.family_id,
            expires_at=access_result.expires_at,
            refresh_expires_at=record.expires_at,
        )
        if set_cookies:
            self.attach_cookies(pair, request=request, response=response)
        return pair

    def attach_cookies(
        self,
        pair: TokenPair,
        *,
        request: "Request | None" = None,
        response: "Response | None" = None,
    ) -> tuple[str, str]:
        """Build and emit active HttpOnly access and refresh ``Set-Cookie`` headers for ``pair``."""
        if self._cookie_config is None:
            msg = "TokenPairService requires cookie_config to attach cookies"
            raise ImproperConfigurationError(msg)
        access_header = self._cookie_config.build_access_cookie_header(
            pair.access_token,
            max_age=pair.expires_in,
        )
        refresh_header = self._cookie_config.build_refresh_cookie_header(
            pair.refresh_token,
            max_age=pair.refresh_expires_in,
        )
        for header_value in (access_header, refresh_header):
            _emit_token_cookie(request=request, response=response, header_value=header_value)
        return (access_header, refresh_header)

    def deliver(
        self,
        pair: TokenPair,
        delivery: TokenDelivery,
        *,
        request: "Request | None" = None,
        response: "Response | None" = None,
    ) -> TokenPair | CookieTokenResponse:
        """Return the client body for ``pair`` and attach cookies for cookie delivery.

        Args:
            pair: Token pair from ``issue_pair`` or ``refresh_pair``.
            delivery: ``TokenDelivery.COOKIE`` for browsers or ``TokenDelivery.BEARER`` for native clients.
            request: Request whose pending ``Set-Cookie`` list receives the cookies.
            response: Response receiving ``Set-Cookie`` headers directly.

        Returns:
            ``CookieTokenResponse`` for cookie delivery, or ``pair`` for Bearer delivery.

        Raises:
            ImproperConfigurationError: When cookie delivery is requested without ``cookie_config``.
        """
        if delivery is TokenDelivery.BEARER:
            return pair
        self.attach_cookies(pair, request=request, response=response)
        return CookieTokenResponse(
            expires_in=pair.expires_in,
            refresh_expires_in=pair.refresh_expires_in,
            expires_at=pair.expires_at,
            refresh_expires_at=pair.refresh_expires_at,
        )

    def clear_cookies(
        self,
        *,
        request: "Request | None" = None,
        response: "Response | None" = None,
    ) -> tuple[str, str]:
        """Build and emit expired ``Set-Cookie`` headers clearing access and refresh cookies."""
        if self._cookie_config is None:
            msg = "TokenPairService requires cookie_config to clear cookies"
            raise ImproperConfigurationError(msg)
        access_header = self._cookie_config.build_expired_access_cookie_header()
        refresh_header = self._cookie_config.build_expired_refresh_cookie_header()
        for header_value in (access_header, refresh_header):
            _emit_token_cookie(request=request, response=response, header_value=header_value)
        return (access_header, refresh_header)

    def extract_refresh_token(
        self,
        request: "Request",
        *,
        body_token: str | None = None,
    ) -> str | None:
        """Extract a refresh token from ``body_token`` or the configured refresh cookie on ``request``."""
        if body_token is not None:
            cleaned = body_token.strip()
            if cleaned:
                return cleaned
        if self._cookie_config is None:
            return None
        cookie_value = _find_cookie(
            request.headers.get_all("cookie"),
            self._cookie_config.refresh_cookie_name,
        )
        return cookie_value or None

    async def logout(
        self,
        *,
        family_id: str | None = None,
        subject: str | None = None,
        access_jti: str | None = None,
        access_expires_at: datetime | None = None,
        request: "Request | None" = None,
        response: "Response | None" = None,
        clear_cookies: bool = False,
        now: datetime | None = None,
    ) -> int:
        """Revoke refresh tokens, optionally revoke an active access JTI, and optionally clear browser cookies."""
        if clear_cookies and self._cookie_config is None:
            msg = "TokenPairService requires cookie_config when clear_cookies=True"
            raise ImproperConfigurationError(msg)
        should_revoke_jti = access_jti is not None and self._revocation_store is not None
        if should_revoke_jti and (subject is None or not subject.strip()):
            msg = "TokenPairService.logout requires subject when revoking access_jti"
            raise ValueError(msg)

        current = _aware_utc(self._clock() if now is None else now)
        revoked_count = 0
        if family_id is not None:
            revoked_count = await self._refresh_service.revoke_family(family_id, now=current)
        elif subject is not None:
            revoked_count = await self._refresh_service.revoke_subject(subject, now=current)

        if should_revoke_jti and self._revocation_store is not None and access_jti is not None and subject is not None:
            await self._revocation_store.revoke(
                access_jti,
                subject=subject,
                expires_at=access_expires_at,
            )

        if clear_cookies:
            self.clear_cookies(request=request, response=response)
        return revoked_count

    async def end_session(
        self,
        *,
        refresh_token: str | None = None,
        principal: Principal[Any] | None = None,
        request: "Request | None" = None,
        response: "Response | None" = None,
        clear_cookies: bool = False,
        now: datetime | None = None,
    ) -> int:
        """Revoke one session's refresh family and access token.

        Args:
            refresh_token: Raw refresh token identifying the family to revoke.
            principal: Verified caller; its ``jti`` and ``exp`` claims drive access revocation.
            request: Request whose pending ``Set-Cookie`` list receives cleared cookies.
            response: Response receiving cleared ``Set-Cookie`` headers directly.
            clear_cookies: Emit expired access and refresh cookies.
            now: Timezone-aware override for the revocation timestamp.

        Returns:
            Number of refresh tokens newly revoked.

        Raises:
            ImproperConfigurationError: When ``clear_cookies`` is set without ``cookie_config``.
        """
        if clear_cookies and self._cookie_config is None:
            msg = "TokenPairService requires cookie_config when clear_cookies=True"
            raise ImproperConfigurationError(msg)

        current = _aware_utc(self._clock() if now is None else now)
        revoked_count = 0
        if refresh_token is not None:
            record = await self._refresh_service._find_record(refresh_token)
            if record is not None and (principal is None or record.subject == principal.subject):
                revoked_count = await self._refresh_service.revoke_family(record.family_id, now=current)

        if principal is not None and self._revocation_store is not None:
            access_jti = principal.claims.get("jti")
            if isinstance(access_jti, str) and access_jti:
                raw_exp = principal.claims.get("exp")
                access_expires_at = datetime.fromtimestamp(raw_exp, tz=UTC) if type(raw_exp) is int else None
                await self._revocation_store.revoke(
                    access_jti,
                    subject=principal.subject,
                    expires_at=access_expires_at,
                )

        if clear_cookies:
            self.clear_cookies(request=request, response=response)
        return revoked_count


_MAX_SECURITY_EPOCH: Final[int] = 9_223_372_036_854_775_807
_OUTCOME_ROTATED: Final[str] = "rotated"
_OUTCOME_REPLAY_DETECTED: Final[str] = "replay_detected"
_OUTCOME_REVOKED: Final[str] = "revoked"
_CLEAR_COOKIE_OUTCOMES: Final[frozenset[RefreshRotationOutcome]] = frozenset(
    {
        RefreshRotationOutcome.REPLAY_DETECTED,
        RefreshRotationOutcome.REVOKED,
        RefreshRotationOutcome.EXPIRED,
        RefreshRotationOutcome.EPOCH_MISMATCH,
    }
)
_logger = logging.getLogger(__name__)


def _clears_token_cookies(result: RefreshRotationResult | InvalidCredentials | VerificationUnavailable) -> bool:
    """Return True when a failed refresh ``result`` leaves the presented token permanently unusable.

    Access-token issuance failures arrive only after a successful rotation whose family is then revoked.
    """
    return not isinstance(result, RefreshRotationResult) or result.outcome in _CLEAR_COOKIE_OUTCOMES


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "Timestamp must be timezone-aware"
        raise ValueError(msg)
    return value.astimezone(UTC)


def _urlsafe_segment(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _new_id(prefix: str) -> str:
    return f"{prefix}{uuid.uuid4().hex}"


def _new_event_id() -> str:
    return uuid.uuid4().hex


def _is_strict_claim_text(value: str) -> bool:
    return bool(value) and not contains_control_or_whitespace(value)


def _resolve_amr(evidence: AuthenticationEvidence | None) -> tuple[str, ...]:
    if evidence is None:
        return ()
    if evidence.amr:
        return evidence.amr
    return tuple(sorted(evidence.methods))


def _resolve_auth_time(evidence: AuthenticationEvidence | None, *, fallback: datetime) -> datetime:
    if evidence is None or evidence.authenticated_at is None:
        return fallback
    if isinstance(evidence.authenticated_at, datetime):
        return _aware_utc(evidence.authenticated_at)
    return datetime.fromtimestamp(float(evidence.authenticated_at), tz=UTC)


def _parse_assurance_traits(raw: Sequence[str]) -> frozenset[AssuranceTrait]:
    parsed: set[AssuranceTrait] = set()
    for item in raw:
        try:
            parsed.add(AssuranceTrait(item))
        except ValueError:
            continue
    return frozenset(parsed)


def _emit_token_cookie(
    *,
    request: "Request | None",
    response: "Response | None",
    header_value: str,
) -> None:
    if response is not None:
        response.append_header("set-cookie", header_value)
        return
    if request is None:
        return
    pending = request.state.get(SET_COOKIES_STATE_KEY)
    if isinstance(pending, list):
        pending.append(header_value)
    else:
        request.state[SET_COOKIES_STATE_KEY] = [header_value]
