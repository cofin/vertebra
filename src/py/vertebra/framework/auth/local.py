"""Local password authentication, Scrypt/Argon2 hashers, HS256 local access tokens, and DI plugin."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import inspect
import logging
import secrets
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, cast

import anyio
import msgspec

from vertebra.framework._plugins import InitPlugin
from vertebra.framework.auth.accounts import (
    DEFAULT_REAUTHENTICATION_TTL,
    AccountLookup,
    InvalidInvitation,
    LifecycleAccepted,
    LifecycleRejected,
    LocalAccountState,
    PasswordChangeOutcome,
    PasswordChangeService,
    PasswordCredentialStore,
    PasswordHasher,
    PasswordHashingUnavailableError,
    PasswordPolicy,
    PasswordPolicyDecision,
    PasswordPolicyViolation,
    PasswordReauthenticationProof,
    PasswordResetOutcome,
    PasswordVerificationResult,
    RecoveryTokenService,
    RegistrationMode,
    RegistrationService,
    VerificationTokenService,
    normalize_identifier,
)
from vertebra.framework.di import Provider
from vertebra.framework.security._crypto import KeyRing
from vertebra.framework.security._policy import Authenticated, InvalidCredentials, VerificationUnavailable
from vertebra.framework.security._principal import AssuranceTrait, AuthenticationEvidence, Principal
from vertebra.framework.security.events import (
    NoOpSecurityEventSink,
    SecurityEvent,
    SecurityEventSink,
    emit_security_event,
)
from vertebra.framework.security.operations import (
    LOGIN,
    PASSWORD_RESET,
    PASSWORD_VERIFY,
    REGISTRATION,
    OperationRateLimitGuard,
    RateLimited,
    RateLimitUnavailable,
)
from vertebra.framework.security.revocation import (
    AccessTokenRevocationStore,
    RevocationUnavailable,
    SecurityEpochStore,
)
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import import_string
from vertebra.utils.serializers import decode_json, encode_json_sorted

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig

__all__ = (
    "Argon2PasswordHasher",
    "LocalAccessToken",
    "LocalAccessTokenIssuer",
    "LocalAuthConfig",
    "LocalAuthPlugin",
    "LocalAuthService",
    "LocalBearerIdentityResolver",
    "PasswordHasher",
    "PasswordHashingUnavailableError",
    "PasswordPolicy",
    "PasswordPolicyDecision",
    "PasswordPolicyViolation",
    "PasswordVerificationResult",
    "ScryptPasswordHasher",
)


class ScryptPasswordHasher:
    """Pure-stdlib memory-hard Scrypt password hasher with constant-work dummy verification and auto-rehash."""

    __slots__ = ("_dklen", "_dummy_hash", "_limiter", "_n", "_p", "_r", "_salt_len")

    def __init__(
        self,
        *,
        n: int = 16_384,
        r: int = 8,
        p: int = 1,
        salt_len: int = 16,
        dklen: int = 32,
        max_workers: int = 4,
        dummy_hash: str | None = None,
    ) -> None:
        """Initialize a Scrypt password hasher and precompute a policy-matched dummy hash.

        Args:
            n: CPU/memory cost factor (power of two between 1024 and 1048576).
            r: Block size factor (1 to 64).
            p: Parallelization factor (1 to 16).
            salt_len: Salt length in bytes (16 to 64).
            dklen: Derived key length in bytes (32 to 64).
            max_workers: Concurrency cap for async ``ahash`` / ``averify`` worker threads.
            dummy_hash: Optional precomputed PHC scrypt hash matching ``(n, r, p, salt_len, dklen)``.

        Raises:
            ImproperConfigurationError: When parameters are out of safe bounds or ``dummy_hash`` mismatches.
        """
        _validate_scrypt_params(n=n, r=r, p=p, salt_len=salt_len, dklen=dklen, max_workers=max_workers)
        self._n = n
        self._r = r
        self._p = p
        self._salt_len = salt_len
        self._dklen = dklen
        self._limiter = anyio.CapacityLimiter(max_workers)
        if dummy_hash is not None:
            parsed = _parse_scrypt_hash(dummy_hash)
            if parsed is None or not self._matches_params(parsed):
                msg = "ScryptPasswordHasher dummy_hash must exactly match configured parameters"
                raise ImproperConfigurationError(msg)
            self._dummy_hash = dummy_hash
        else:
            self._dummy_hash = self._hash_bytes(_DUMMY_PASSWORD)

    @property
    def n(self) -> int:
        """Configured Scrypt CPU/memory cost factor."""
        return self._n

    @property
    def r(self) -> int:
        """Configured Scrypt block size factor."""
        return self._r

    @property
    def p(self) -> int:
        """Configured Scrypt parallelization factor."""
        return self._p

    @property
    def dummy_hash(self) -> str:
        """Precomputed policy-matched PHC hash verified during missing/malformed password checks."""
        return self._dummy_hash

    def hash(self, password: str) -> str:
        """Compute a PHC-encoded Scrypt hash for ``password``.

        Args:
            password: Plaintext password (<= 1024 UTF-8 bytes).

        Returns:
            Encoded string of the form ``$scrypt$n=...,r=...,p=...$<b64salt>$<b64hash>``.

        Raises:
            ValueError: When ``password`` is not valid UTF-8 text or exceeds 1024 UTF-8 bytes.
            PasswordHashingUnavailableError: When the underlying crypto primitive fails.
        """
        password_bytes = _encode_password_bytes(password)
        return self._hash_bytes(password_bytes)

    def verify(self, password: str, stored_hash: str | None) -> PasswordVerificationResult:
        """Verify ``password`` against ``stored_hash`` with constant work on absent or malformed hashes.

        Returns a ``PasswordVerificationResult`` carrying a fresh ``replacement_hash`` when the
        password matches a stored hash whose parameters differ from the active configuration.
        """
        password_bytes = _try_encode_password_bytes(password)
        if password_bytes is None:
            self._verify_dummy(_DUMMY_PASSWORD)
            return PasswordVerificationResult(verified=False)
        if stored_hash is None:
            self._verify_dummy(password_bytes)
            return PasswordVerificationResult(verified=False)
        parsed = _parse_scrypt_hash(stored_hash)
        if parsed is None:
            self._verify_dummy(password_bytes)
            return PasswordVerificationResult(verified=False)
        derived = self._derive(
            password_bytes,
            salt=parsed.salt,
            n=parsed.n,
            r=parsed.r,
            p=parsed.p,
            dklen=len(parsed.digest),
        )
        if not hmac.compare_digest(derived, parsed.digest):
            return PasswordVerificationResult(verified=False)
        replacement = self._hash_bytes(password_bytes) if not self._matches_params(parsed) else None
        return PasswordVerificationResult(verified=True, replacement_hash=replacement)

    async def ahash(self, password: str) -> str:
        """Compute a PHC-encoded Scrypt hash inside the bounded worker thread pool."""
        return await anyio.to_thread.run_sync(self.hash, password, abandon_on_cancel=False, limiter=self._limiter)

    async def averify(self, password: str, stored_hash: str | None) -> PasswordVerificationResult:
        """Verify ``password`` against ``stored_hash`` inside the bounded worker thread pool."""
        return await anyio.to_thread.run_sync(
            self.verify,
            password,
            stored_hash,
            abandon_on_cancel=False,
            limiter=self._limiter,
        )

    def __repr__(self) -> str:
        """Return parameter summary without exposing the dummy hash."""
        return (
            f"ScryptPasswordHasher(n={self._n}, r={self._r}, p={self._p}, "
            f"salt_len={self._salt_len}, dklen={self._dklen})"
        )

    def _matches_params(self, parsed: _ParsedScryptHash) -> bool:
        return (
            parsed.n == self._n
            and parsed.r == self._r
            and parsed.p == self._p
            and len(parsed.salt) == self._salt_len
            and len(parsed.digest) == self._dklen
        )

    def _hash_bytes(self, password_bytes: bytes) -> str:
        salt = secrets.token_bytes(self._salt_len)
        derived = self._derive(password_bytes, salt=salt, n=self._n, r=self._r, p=self._p, dklen=self._dklen)
        salt_b64 = _b64_no_pad(salt)
        hash_b64 = _b64_no_pad(derived)
        return f"$scrypt$n={self._n},r={self._r},p={self._p}${salt_b64}${hash_b64}"

    def _verify_dummy(self, password_bytes: bytes) -> None:
        parsed = _parse_scrypt_hash(self._dummy_hash)
        if parsed is None:
            raise PasswordHashingUnavailableError
        self._derive(
            password_bytes,
            salt=parsed.salt,
            n=parsed.n,
            r=parsed.r,
            p=parsed.p,
            dklen=len(parsed.digest),
        )

    @staticmethod
    def _derive(
        password_bytes: bytes,
        *,
        salt: bytes,
        n: int,
        r: int,
        p: int,
        dklen: int,
    ) -> bytes:
        maxmem = max(_SCRYPT_MIN_MAXMEM, 128 * r * n * 2)
        try:
            return hashlib.scrypt(password_bytes, salt=salt, n=n, r=r, p=p, maxmem=maxmem, dklen=dklen)
        except Exception:
            _logger.exception("Scrypt key derivation failed")
            raise PasswordHashingUnavailableError from None


class Argon2PasswordHasher:
    """Optional Argon2id password hasher lazily backed by ``argon2-cffi``."""

    __slots__ = (
        "_argon2_exceptions",
        "_dummy_hash",
        "_engine",
        "_hash_len",
        "_limiter",
        "_memory_cost",
        "_parallelism",
        "_salt_len",
        "_time_cost",
    )

    def __init__(
        self,
        *,
        memory_cost: int = 19_456,
        time_cost: int = 2,
        parallelism: int = 1,
        salt_len: int = 16,
        hash_len: int = 32,
        max_workers: int = 4,
        dummy_hash: str | None = None,
    ) -> None:
        """Initialize an Argon2id password hasher by lazily importing ``argon2``.

        Raises:
            MissingDependencyError: When ``argon2-cffi`` is not installed.
            ImproperConfigurationError: When parameters are outside safe bounds.
        """
        argon2_mod = _load_argon2_module()
        _validate_argon2_params(
            memory_cost=memory_cost,
            time_cost=time_cost,
            parallelism=parallelism,
            salt_len=salt_len,
            hash_len=hash_len,
            max_workers=max_workers,
        )
        self._memory_cost = memory_cost
        self._time_cost = time_cost
        self._parallelism = parallelism
        self._salt_len = salt_len
        self._hash_len = hash_len
        self._limiter = anyio.CapacityLimiter(max_workers)
        self._argon2_exceptions = argon2_mod.exceptions
        self._engine: Any = argon2_mod.PasswordHasher(
            time_cost=time_cost,
            memory_cost=memory_cost,
            parallelism=parallelism,
            hash_len=hash_len,
            salt_len=salt_len,
            type=argon2_mod.Type.ID,
        )
        if dummy_hash is not None:
            if not dummy_hash.startswith("$argon2id$") or self._engine.check_needs_rehash(dummy_hash):
                msg = "Argon2PasswordHasher dummy_hash must match configured Argon2id parameters"
                raise ImproperConfigurationError(msg)
            self._dummy_hash = dummy_hash
        else:
            self._dummy_hash = cast("str", self._engine.hash(_DUMMY_PASSWORD))

    @property
    def dummy_hash(self) -> str:
        """Precomputed Argon2id dummy hash verified on missing or malformed stored hashes."""
        return self._dummy_hash

    def hash(self, password: str) -> str:
        """Compute an Argon2id encoded hash for ``password``."""
        password_bytes = _encode_password_bytes(password)
        try:
            return cast("str", self._engine.hash(password_bytes))
        except Exception:
            _logger.exception("Argon2 password hashing failed")
            raise PasswordHashingUnavailableError from None

    def verify(self, password: str, stored_hash: str | None) -> PasswordVerificationResult:
        """Verify ``password`` against ``stored_hash`` with constant work on absent or malformed hashes."""
        password_bytes = _try_encode_password_bytes(password)
        if password_bytes is None:
            self._verify_dummy(_DUMMY_PASSWORD)
            return PasswordVerificationResult(verified=False)
        if stored_hash is None or not stored_hash.startswith("$argon2id$") or len(stored_hash) > _MAX_ENCODED_HASH_LEN:
            self._verify_dummy(password_bytes)
            return PasswordVerificationResult(verified=False)
        try:
            self._engine.verify(stored_hash, password_bytes)
        except self._argon2_exceptions.VerifyMismatchError:
            return PasswordVerificationResult(verified=False)
        except (self._argon2_exceptions.InvalidHashError, self._argon2_exceptions.VerificationError):
            self._verify_dummy(password_bytes)
            return PasswordVerificationResult(verified=False)
        except Exception:
            _logger.exception("Argon2 password verification failed")
            raise PasswordHashingUnavailableError from None
        replacement: str | None = None
        if self._engine.check_needs_rehash(stored_hash):
            replacement = self.hash(password)
        return PasswordVerificationResult(verified=True, replacement_hash=replacement)

    async def ahash(self, password: str) -> str:
        """Compute an Argon2id hash inside the bounded worker thread pool."""
        return await anyio.to_thread.run_sync(self.hash, password, abandon_on_cancel=False, limiter=self._limiter)

    async def averify(self, password: str, stored_hash: str | None) -> PasswordVerificationResult:
        """Verify an Argon2id hash inside the bounded worker thread pool."""
        return await anyio.to_thread.run_sync(
            self.verify,
            password,
            stored_hash,
            abandon_on_cancel=False,
            limiter=self._limiter,
        )

    def __repr__(self) -> str:
        """Return parameter summary without exposing the dummy hash."""
        return (
            f"Argon2PasswordHasher(memory_cost={self._memory_cost}, time_cost={self._time_cost}, "
            f"parallelism={self._parallelism}, salt_len={self._salt_len}, hash_len={self._hash_len})"
        )

    def _verify_dummy(self, password_bytes: bytes) -> None:
        try:
            self._engine.verify(self._dummy_hash, password_bytes)
        except self._argon2_exceptions.VerifyMismatchError:
            return
        except Exception:
            _logger.exception("Argon2 dummy verification failed")
            raise PasswordHashingUnavailableError from None


class LocalAccessToken(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Secret-safe local access-token issuance response."""

    access_token: str
    expires_in: int
    token_type: Literal["Bearer"] = "Bearer"
    jti: str = ""
    expires_at: datetime | None = None

    def __post_init__(self) -> None:
        """Validate compact JWT shape and bounded whole-second expiry."""
        if (
            not _is_compact_jwt(self.access_token)
            or type(self.expires_in) is not int
            or not _MIN_TOKEN_LIFETIME_SECONDS <= self.expires_in <= _MAX_TOKEN_LIFETIME_SECONDS
        ):
            msg = "LocalAccessToken requires a compact JWT and expires_in between 30 and 3600 seconds"
            raise ValueError(msg)
        if self.expires_at is not None:
            utc_expiry = _aware_utc(self.expires_at)
            if utc_expiry is not self.expires_at:
                msgspec.structs.force_setattr(self, "expires_at", utc_expiry)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``access_token``."""
        return (
            f"LocalAccessToken(access_token=<redacted>, expires_in={self.expires_in!r}, "
            f"token_type={self.token_type!r}, jti={self.jti!r})"
        )


class LocalAccessTokenIssuer:
    """Issue and verify HS256 epoch-bound local access tokens using a rotatable ``KeyRing``."""

    __slots__ = ("_audience", "_client_id", "_clock", "_issuer", "_key_ring", "_lifetime", "_token_ids")

    def __init__(
        self,
        key_ring: KeyRing,
        *,
        issuer: str,
        audience: str,
        client_id: str = "local",
        lifetime: timedelta = timedelta(minutes=10),
        clock: Callable[[], datetime] | None = None,
        token_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the local access-token issuer.

        Args:
            key_ring: Symmetric ``KeyRing`` used to sign with the primary key and verify across all keys.
            issuer: Non-empty ``iss`` claim identifying this server.
            audience: Non-empty ``aud`` claim identifying the intended recipient.
            client_id: Local client identifier recorded in ``client_id``.
            lifetime: Whole-second token lifetime between 30 seconds and 1 hour.
            clock: Callable returning timezone-aware UTC ``datetime``.
            token_ids: Callable minting unique ``jti`` values.
        """
        for label, value in (("issuer", issuer), ("audience", audience), ("client_id", client_id)):
            if not _is_strict_claim_text(value):
                msg = f"LocalAccessTokenIssuer.{label} must be non-empty whitespace-free text"
                raise ImproperConfigurationError(msg)
        _validate_access_token_lifetime(lifetime)
        self._key_ring = key_ring
        self._issuer = issuer
        self._audience = audience
        self._client_id = client_id
        self._lifetime = lifetime
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._token_ids: Callable[[], str] = token_ids or _new_token_id

    @property
    def issuer(self) -> str:
        """Configured ``iss`` claim value."""
        return self._issuer

    @property
    def audience(self) -> str:
        """Configured ``aud`` claim value."""
        return self._audience

    @property
    def lifetime(self) -> timedelta:
        """Configured token validity duration."""
        return self._lifetime

    async def issue(
        self,
        account: LocalAccountState[Any] | Principal[Any],
        *,
        security_epoch: int | None = None,
        scopes: AbstractSet[str] = frozenset(),
        evidence: AuthenticationEvidence | None = None,
        now: datetime | None = None,
    ) -> LocalAccessToken | InvalidCredentials | VerificationUnavailable:
        """Sign and return a short-lived HS256 access token for an account state or authenticated principal."""
        if isinstance(account, Principal):
            if not account.is_authenticated or not _is_strict_claim_text(account.subject):
                return InvalidCredentials()
            if security_epoch is not None:
                effective_epoch = security_epoch
            else:
                raw_epoch = account.claims.get("se")
                effective_epoch = raw_epoch if type(raw_epoch) is int and 0 <= raw_epoch <= _MAX_SECURITY_EPOCH else 0
            effective_scopes = scopes or account.scopes
            extra_claims: dict[str, Any] = {}
            if account.email:
                extra_claims["email"] = account.email
            if account.roles:
                extra_claims["roles"] = sorted(account.roles)
            return await self.issue_claims(
                subject=account.subject,
                security_epoch=effective_epoch,
                tenant_id=account.tenant_id,
                scopes=effective_scopes,
                evidence=evidence,
                extra_claims=extra_claims or None,
                now=now,
            )
        if not account.active or not account.verified:
            return InvalidCredentials()
        effective_epoch = account.security_epoch if security_epoch is None else security_epoch
        _validate_security_epoch(effective_epoch)
        amr_values = _resolve_amr(evidence)
        trait_values = sorted(trait.value for trait in evidence.traits) if evidence is not None else []
        return self._sign_claims_payload(
            subject=account.account_id,
            security_epoch=effective_epoch,
            tenant_id=None,
            scopes=scopes,
            amr_values=amr_values,
            trait_values=trait_values,
            evidence=evidence,
            extra_claims=None,
            now=now,
        )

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
        """Sign and return a short-lived HS256 access token from explicit validated claims."""
        if not _is_strict_claim_text(subject):
            msg = "LocalAccessTokenIssuer.issue_claims requires a non-empty whitespace-free subject"
            raise ValueError(msg)
        _validate_security_epoch(security_epoch)
        if tenant_id is not None and not _is_strict_claim_text(tenant_id):
            msg = "LocalAccessTokenIssuer.issue_claims requires a non-empty whitespace-free tenant_id"
            raise ValueError(msg)
        validated_extra = _validate_extra_claims(extra_claims)
        amr_values = _normalize_amr(amr, evidence)
        trait_values = _merge_traits(traits, evidence)
        return self._sign_claims_payload(
            subject=subject,
            security_epoch=security_epoch,
            tenant_id=tenant_id,
            scopes=scopes,
            amr_values=amr_values,
            trait_values=trait_values,
            evidence=evidence,
            extra_claims=validated_extra,
            now=now,
        )

    def _sign_claims_payload(
        self,
        *,
        subject: str,
        security_epoch: int,
        tenant_id: str | None,
        scopes: AbstractSet[str],
        amr_values: tuple[str, ...],
        trait_values: list[str],
        evidence: AuthenticationEvidence | None,
        extra_claims: dict[str, Any] | None,
        now: datetime | None,
    ) -> LocalAccessToken | VerificationUnavailable:
        try:
            issued_at = _aware_utc(self._clock() if now is None else now)
            jti = self._token_ids()
        except Exception:
            _logger.exception("Clock or token ID generator failed during access-token issuance")
            return VerificationUnavailable()
        if not _is_strict_claim_text(jti):
            return VerificationUnavailable()
        expires_at = issued_at + self._lifetime
        auth_time = _resolve_auth_time(evidence, fallback=issued_at)
        payload: dict[str, Any] = {
            "iss": self._issuer,
            "aud": self._audience,
            "sub": subject,
            "client_id": self._client_id,
            "jti": jti,
            "iat": int(issued_at.timestamp()),
            "exp": int(expires_at.timestamp()),
            "se": security_epoch,
            "auth_time": int(auth_time.timestamp()),
            "amr": list(amr_values),
            "security_traits": trait_values,
        }
        if tenant_id is not None:
            payload["tenant_id"] = tenant_id
        normalized_scopes = sorted(str(scope) for scope in scopes if str(scope).strip())
        if normalized_scopes:
            payload["scope"] = " ".join(normalized_scopes)
        if extra_claims:
            payload.update(extra_claims)
        try:
            token = self._sign_hs256(payload)
        except Exception:
            _logger.exception("HS256 signing failed during access-token issuance")
            return VerificationUnavailable()
        return LocalAccessToken(
            access_token=token,
            expires_in=int(self._lifetime.total_seconds()),
            jti=jti,
            expires_at=expires_at,
        )

    def verify_token(self, token: str, *, now: datetime | None = None) -> dict[str, Any] | None:
        """Verify an HS256 token across ``key_ring.all_keys`` and validate standard and epoch claims."""
        if not _is_compact_jwt(token):
            return None
        header_b64, payload_b64, sig_b64 = token.split(".")
        header_bytes = _decode_b64url_any(header_b64)
        payload_bytes = _decode_b64url_any(payload_b64)
        sig_bytes = _decode_b64url_any(sig_b64)
        if header_bytes is None or payload_bytes is None or sig_bytes is None or len(sig_bytes) != 32:
            return None
        signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
        matched = False
        for key in self._key_ring.all_keys:
            expected_sig = hmac.digest(key, signing_input, hashlib.sha256)
            if hmac.compare_digest(expected_sig, sig_bytes):
                matched = True
        if not matched:
            return None
        try:
            header = decode_json(header_bytes)
            claims = decode_json(payload_bytes)
        except msgspec.DecodeError:
            return None
        if not isinstance(header, dict) or header.get("alg") != "HS256":
            return None
        if not isinstance(claims, dict):
            return None
        current_ts = int(_aware_utc(self._clock() if now is None else now).timestamp())
        exp = claims.get("exp")
        iat = claims.get("iat")
        se = claims.get("se")
        if (
            claims.get("iss") != self._issuer
            or claims.get("aud") != self._audience
            or not _is_strict_claim_text(claims.get("sub"))
            or not _is_strict_claim_text(claims.get("jti"))
            or type(exp) is not int
            or type(iat) is not int
            or type(se) is not int
            or se < 0
            or current_ts >= exp
            or iat > current_ts + 60
        ):
            return None
        return claims

    def _sign_hs256(self, payload: dict[str, Any]) -> str:
        header_bytes = encode_json_sorted({"alg": "HS256", "typ": "at+jwt"})
        payload_bytes = encode_json_sorted(payload)
        header_b64 = _encode_b64url(header_bytes)
        payload_b64 = _encode_b64url(payload_bytes)
        signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
        signature = hmac.digest(self._key_ring.primary, signing_input, hashlib.sha256)
        return f"{header_b64}.{payload_b64}.{_encode_b64url(signature)}"


class LocalBearerIdentityResolver:
    """Resolve local bearer JWTs against active account state, security epoch, and fail-closed revocation."""

    __slots__ = ("_accounts", "_clock", "_epoch_store", "_issuer", "_revocation_store")

    def __init__(
        self,
        issuer: LocalAccessTokenIssuer,
        accounts: AccountLookup,
        *,
        epoch_store: SecurityEpochStore | None = None,
        revocation_store: AccessTokenRevocationStore | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Initialize the local bearer identity resolver."""
        self._issuer = issuer
        self._accounts = accounts
        self._epoch_store: SecurityEpochStore | None = (
            epoch_store if epoch_store is not None else (accounts if isinstance(accounts, SecurityEpochStore) else None)
        )
        self._revocation_store = revocation_store
        self._clock: Callable[[], datetime] = clock or _utc_now

    async def resolve(
        self,
        token: str,
        *,
        now: datetime | None = None,
    ) -> Authenticated[Principal[Any]] | InvalidCredentials | VerificationUnavailable:
        """Verify ``token`` and resolve an active principal matching exact security epoch and revocation status."""
        current = _aware_utc(self._clock() if now is None else now)
        claims = self._issuer.verify_token(token, now=current)
        if claims is None:
            return InvalidCredentials()
        subject = cast("str", claims["sub"])
        jti = cast("str", claims["jti"])
        token_epoch = cast("int", claims["se"])
        try:
            account = await self._accounts.get_by_id(subject)
        except Exception:
            _logger.exception("Account lookup failed while resolving bearer token")
            return VerificationUnavailable()
        if (
            account is None
            or account.account_id != subject
            or not account.active
            or not account.verified
            or account.security_epoch != token_epoch
        ):
            return InvalidCredentials()
        if self._epoch_store is not None:
            try:
                authoritative_epoch = await self._epoch_store.current_epoch(subject)
            except Exception:
                _logger.exception("Security epoch lookup failed for subject %r", subject)
                return VerificationUnavailable()
            if authoritative_epoch != token_epoch:
                return InvalidCredentials()
        if self._revocation_store is not None:
            try:
                revoked = await self._revocation_store.is_access_token_revoked(jti, subject=subject)
            except Exception:
                _logger.exception("Access-token revocation check failed for subject %r", subject)
                return VerificationUnavailable()
            if isinstance(revoked, (RevocationUnavailable, VerificationUnavailable)):
                return VerificationUnavailable(retry_after=revoked.retry_after)
            if revoked is True:
                return InvalidCredentials()
            if revoked is not False:
                return VerificationUnavailable()
        raw_scope = claims.get("scope", "")
        scopes = frozenset(raw_scope.split()) if isinstance(raw_scope, str) and raw_scope else frozenset()
        raw_tenant = claims.get("tenant_id")
        tenant_id = raw_tenant if isinstance(raw_tenant, str) and _is_strict_claim_text(raw_tenant) else None
        raw_amr = claims.get("amr")
        amr = tuple(str(item) for item in raw_amr) if isinstance(raw_amr, list) else ()
        raw_traits = claims.get("security_traits")
        traits = _parse_traits(raw_traits)
        auth_ts = claims.get("auth_time", claims["iat"])
        authenticated_at = datetime.fromtimestamp(int(auth_ts), tz=UTC)
        expires_at = datetime.fromtimestamp(int(claims["exp"]), tz=UTC)
        principal = Principal(
            subject=account.account_id,
            display_name=account.display_name,
            tenant_id=tenant_id,
            scopes=scopes,
            claims=dict(claims),
            user=account.user,
        )
        evidence = AuthenticationEvidence(
            mechanism="local_bearer",
            slot="authorization",
            authenticated_at=authenticated_at,
            expires_at=expires_at,
            methods=frozenset(amr) if amr else frozenset({"bearer"}),
            traits=traits,
            amr=amr,
        )
        return Authenticated(principal=principal, evidence=evidence)


class LocalAuthConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Aggregate configuration for first-party local authentication."""

    issuer: str = "vertebra"
    audience: str = "vertebra"
    client_id: str = "local"
    access_token_lifetime: timedelta = timedelta(minutes=10)
    registration_mode: RegistrationMode = RegistrationMode.OPEN
    require_verification: bool = True
    password_policy: PasswordPolicy = msgspec.field(default_factory=PasswordPolicy)
    reauthentication_ttl: timedelta = DEFAULT_REAUTHENTICATION_TTL
    verification_lifetime: timedelta = timedelta(hours=24)
    recovery_lifetime: timedelta = timedelta(minutes=30)

    def __post_init__(self) -> None:
        """Validate issuer, audience, client_id, and bounded durations."""
        for label, value in (
            ("issuer", self.issuer),
            ("audience", self.audience),
            ("client_id", self.client_id),
        ):
            if not _is_strict_claim_text(value):
                msg = f"LocalAuthConfig.{label} must be non-empty whitespace-free text"
                raise ImproperConfigurationError(msg)
        _validate_access_token_lifetime(self.access_token_lifetime)
        if self.reauthentication_ttl <= timedelta(0) or self.reauthentication_ttl > DEFAULT_REAUTHENTICATION_TTL:
            msg = "LocalAuthConfig.reauthentication_ttl must be positive and at most 5 minutes"
            raise ImproperConfigurationError(msg)


class LocalAuthService:
    """High-level first-party local authentication service coordinating login, password flows, and logout."""

    __slots__ = (
        "_accounts",
        "_clock",
        "_config",
        "_credentials",
        "_event_ids",
        "_events",
        "_hasher",
        "_normalizer",
        "_on_logout_session",
        "_password_changes",
        "_rate_limits",
        "_recovery",
        "_registration",
        "_revocation_store",
        "_token_issuer",
        "_verification",
    )

    def __init__(
        self,
        config: LocalAuthConfig,
        *,
        accounts: AccountLookup,
        credentials: PasswordCredentialStore,
        hasher: PasswordHasher,
        token_issuer: LocalAccessTokenIssuer | None = None,
        revocation_store: AccessTokenRevocationStore | None = None,
        rate_limits: OperationRateLimitGuard | None = None,
        events: SecurityEventSink | None = None,
        registration: RegistrationService | None = None,
        verification: VerificationTokenService | None = None,
        recovery: RecoveryTokenService | None = None,
        password_changes: PasswordChangeService | None = None,
        on_logout_session: Callable[[str, str | None], Awaitable[None]] | None = None,
        clock: Callable[[], datetime] | None = None,
        normalizer: Callable[[str], str] = normalize_identifier,
        event_ids: Callable[[], str] | None = None,
    ) -> None:
        """Initialize the local authentication service with stores, hasher, and optional sub-services."""
        self._config = config
        self._accounts = accounts
        self._credentials = credentials
        self._hasher = hasher
        self._token_issuer = token_issuer
        self._revocation_store = revocation_store
        self._rate_limits = rate_limits
        self._events: SecurityEventSink = events if events is not None else NoOpSecurityEventSink()
        self._registration = registration
        self._verification = verification
        self._recovery = recovery
        self._password_changes = password_changes
        self._on_logout_session = on_logout_session
        self._clock: Callable[[], datetime] = clock or _utc_now
        self._normalizer = normalizer
        self._event_ids: Callable[[], str] = event_ids or _new_token_id

    @property
    def config(self) -> LocalAuthConfig:
        """Active ``LocalAuthConfig``."""
        return self._config

    @property
    def hasher(self) -> PasswordHasher:
        """Configured ``PasswordHasher``."""
        return self._hasher

    async def authenticate_password(
        self,
        identifier: str,
        password: str,
        *,
        client_key: str | None = None,
        now: datetime | None = None,
    ) -> (
        tuple[LocalAccountState[Any], AuthenticationEvidence]
        | InvalidCredentials
        | RateLimited
        | VerificationUnavailable
    ):
        """Verify local password credentials using constant-work dummy hashing on unknown accounts."""
        occurred_at = _aware_utc(self._clock() if now is None else now)
        try:
            normalized = self._normalizer(identifier)
        except (TypeError, UnicodeError, ValueError):
            limited = await _check_rate_limit(self._rate_limits, LOGIN, client_key=client_key, identifier=None)
            if limited is not None:
                return limited
            await _verify_password(self._hasher, password, None)
            return InvalidCredentials()
        if not normalized:
            limited = await _check_rate_limit(self._rate_limits, LOGIN, client_key=client_key, identifier=None)
            if limited is not None:
                return limited
            await _verify_password(self._hasher, password, None)
            return InvalidCredentials()
        limited = await _check_rate_limit(self._rate_limits, LOGIN, client_key=client_key, identifier=normalized)
        if limited is not None:
            return limited
        try:
            account = await self._accounts.find_for_login(normalized)
            credential_state = (
                await self._credentials.get_password_state(account.account_id) if account is not None else None
            )
            stored_hash = credential_state.password_hash if credential_state is not None else None
            verification = await _verify_password(self._hasher, password, stored_hash)
        except Exception:
            _logger.exception("Password authentication failed due to dependency outage")
            return VerificationUnavailable()
        eligible = (
            account is not None
            and credential_state is not None
            and account.active
            and account.verified
            and credential_state.active
            and credential_state.verified
            and verification.verified
        )
        if not eligible or account is None or credential_state is None:
            await emit_security_event(
                self._events,
                SecurityEvent(
                    event_id=self._event_ids(),
                    occurred_at=occurred_at,
                    operation=LOGIN,
                    outcome="invalid_credentials",
                    account_id=account.account_id if account is not None else None,
                    mechanism="password",
                ),
            )
            return InvalidCredentials()
        if verification.replacement_hash is not None:
            rehash_event = SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation="local.password.rehash",
                outcome="updated",
                account_id=account.account_id,
                mechanism="password",
            )
            try:
                await self._credentials.compare_and_replace_password(
                    account.account_id,
                    credential_state.password_hash,
                    verification.replacement_hash,
                    event=rehash_event,
                )
            except Exception:
                _logger.exception("Best-effort password rehash failed for account %r", account.account_id)
        await emit_security_event(
            self._events,
            SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation=LOGIN,
                outcome="authenticated",
                account_id=account.account_id,
                mechanism="password",
            ),
        )
        evidence = AuthenticationEvidence(
            mechanism="password",
            slot="local",
            authenticated_at=occurred_at,
            methods=frozenset({"pwd"}),
            amr=("pwd",),
        )
        return account, evidence

    async def login(
        self,
        identifier: str,
        password: str,
        *,
        scopes: AbstractSet[str] = frozenset(),
        client_key: str | None = None,
        now: datetime | None = None,
    ) -> (
        LocalAccessToken
        | tuple[LocalAccountState[Any], AuthenticationEvidence]
        | InvalidCredentials
        | RateLimited
        | VerificationUnavailable
    ):
        """Authenticate with password and issue a ``LocalAccessToken`` when a token issuer is configured."""
        outcome = await self.authenticate_password(identifier, password, client_key=client_key, now=now)
        if not isinstance(outcome, tuple):
            return outcome
        account, evidence = outcome
        if self._token_issuer is None:
            return account, evidence
        return await self._token_issuer.issue(account, scopes=scopes, evidence=evidence, now=now)

    async def reauthenticate(
        self,
        account_id: str,
        password: str,
        *,
        client_key: str | None = None,
        now: datetime | None = None,
    ) -> PasswordReauthenticationProof | InvalidCredentials | RateLimited | VerificationUnavailable:
        """Verify the current password for ``account_id`` and issue a short-lived reauthentication proof."""
        occurred_at = _aware_utc(self._clock() if now is None else now)
        limited = await _check_rate_limit(
            self._rate_limits, PASSWORD_VERIFY, client_key=client_key, identifier=account_id
        )
        if limited is not None:
            return limited
        try:
            credential_state = await self._credentials.get_password_state(account_id)
            stored_hash = credential_state.password_hash if credential_state is not None else None
            verification = await _verify_password(self._hasher, password, stored_hash)
        except Exception:
            _logger.exception("Password reauthentication failed for account %r", account_id)
            return VerificationUnavailable()
        if (
            credential_state is None
            or not credential_state.active
            or not credential_state.verified
            or not verification.verified
        ):
            return InvalidCredentials()
        return PasswordReauthenticationProof(
            account_id=account_id,
            security_epoch=credential_state.security_epoch,
            authenticated_at=occurred_at,
            expires_at=occurred_at + self._config.reauthentication_ttl,
        )

    async def register(
        self,
        identifier: str,
        password: str,
        *,
        display_name: str | None = None,
        invitation_token: str | None = None,
        client_key: str | None = None,
        now: datetime | None = None,
    ) -> (
        LifecycleAccepted
        | InvalidInvitation
        | LifecycleRejected
        | PasswordPolicyDecision
        | RateLimited
        | VerificationUnavailable
    ):
        """Delegate registration to the configured ``RegistrationService``."""
        if self._registration is None:
            msg = f"LocalAuthService does not have a RegistrationService configured for {REGISTRATION}"
            raise ImproperConfigurationError(msg)
        return await self._registration.register(
            identifier,
            password,
            display_name=display_name,
            invitation_token=invitation_token,
            client_key=client_key,
            now=now,
        )

    async def change_password(
        self,
        account_id: str,
        new_password: str,
        *,
        proof: PasswordReauthenticationProof,
        normalized_identifier: str | None = None,
        now: datetime | None = None,
    ) -> (
        PasswordChangeOutcome
        | PasswordPolicyDecision
        | InvalidCredentials
        | LifecycleRejected
        | VerificationUnavailable
    ):
        """Delegate password change to the configured ``PasswordChangeService``."""
        if self._password_changes is None:
            msg = "LocalAuthService does not have a PasswordChangeService configured"
            raise ImproperConfigurationError(msg)
        return await self._password_changes.change(
            account_id,
            new_password,
            proof=proof,
            normalized_identifier=normalized_identifier,
            now=now,
        )

    async def reset_password(
        self,
        token: str,
        new_password: str,
        *,
        normalized_identifier: str | None = None,
        client_key: str | None = None,
        now: datetime | None = None,
    ) -> PasswordResetOutcome | PasswordPolicyDecision | RateLimited | VerificationUnavailable:
        """Delegate password reset to the configured ``RecoveryTokenService``."""
        if self._recovery is None:
            msg = f"LocalAuthService does not have a RecoveryTokenService configured for {PASSWORD_RESET}"
            raise ImproperConfigurationError(msg)
        return await self._recovery.reset_password(
            token,
            new_password,
            normalized_identifier=normalized_identifier,
            client_key=client_key,
            now=now,
        )

    async def logout(
        self,
        *,
        account_id: str,
        access_token_jti: str | None = None,
        access_token_expires_at: datetime | None = None,
        session_id: str | None = None,
        now: datetime | None = None,
    ) -> None:
        """Revoke an active access token and/or invoke session revocation on logout."""
        occurred_at = _aware_utc(self._clock() if now is None else now)
        if access_token_jti is not None and self._revocation_store is not None:
            revoke_fn = getattr(self._revocation_store, "revoke", None)
            if callable(revoke_fn):
                result = revoke_fn(
                    access_token_jti,
                    subject=account_id,
                    expires_at=access_token_expires_at,
                )
                if inspect.isawaitable(result):
                    await result
        if self._on_logout_session is not None:
            await self._on_logout_session(account_id, session_id)
        await emit_security_event(
            self._events,
            SecurityEvent(
                event_id=self._event_ids(),
                occurred_at=occurred_at,
                operation="local.logout",
                outcome="revoked",
                account_id=account_id,
                session_id=session_id,
                mechanism="password",
            ),
        )


class LocalAuthPlugin(InitPlugin):
    """Init plugin registering ``LocalAuthService``, ``LocalAuthConfig``, and ``PasswordHasher`` in DI."""

    __slots__ = ("_dependency_key", "_service", "_state_key")

    def __init__(
        self,
        service: LocalAuthService,
        *,
        dependency_key: str = "local_auth",
        state_key: str = "local_auth",
    ) -> None:
        """Initialize the plugin around a configured ``LocalAuthService``."""
        self._service = service
        self._dependency_key = dependency_key
        self._state_key = state_key

    @property
    def service(self) -> LocalAuthService:
        """Managed ``LocalAuthService`` instance."""
        return self._service

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Register ``LocalAuthService``, ``LocalAuthConfig``, and ``PasswordHasher`` in app state and DI."""
        app_config.state[self._state_key] = self._service
        app_config.state[f"{self._state_key}_config"] = self._service.config
        app_config.state[f"{self._state_key}_hasher"] = self._service.hasher
        app_config.dependencies.setdefault(
            LocalAuthService,
            Provider.value(self._service, key=LocalAuthService, scope="app"),
        )
        app_config.dependencies.setdefault(
            LocalAuthConfig,
            Provider.value(self._service.config, key=LocalAuthConfig, scope="app"),
        )
        app_config.dependencies.setdefault(
            PasswordHasher,
            Provider.value(self._service.hasher, key=PasswordHasher, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._dependency_key,
            Provider.value(self._service, key=self._dependency_key, scope="app"),
        )
        return app_config


_ARGON2_MODULE = "argon2"
_ARGON2_INSTALL_PACKAGE = "argon2-cffi"
_DUMMY_PASSWORD = b"vertebra-constant-work-password"
_MAXIMUM_PASSWORD_BYTES = 1024
_MAX_ENCODED_HASH_LEN = 1024
_SCRYPT_MIN_N = 1024
_SCRYPT_MAX_N = 1 << 20
_SCRYPT_MAX_R = 64
_SCRYPT_MAX_P = 16
_SCRYPT_MAX_MEMORY_BYTES = 256 * 1024 * 1024
_SCRYPT_MIN_MAXMEM = 32 * 1024 * 1024
_MIN_TOKEN_LIFETIME_SECONDS = 30
_MAX_TOKEN_LIFETIME_SECONDS = 3600
_MAX_SECURITY_EPOCH = 9_223_372_036_854_775_807
_RESERVED_ACCESS_TOKEN_CLAIMS: frozenset[str] = frozenset(
    {
        "iss",
        "aud",
        "sub",
        "client_id",
        "jti",
        "iat",
        "exp",
        "se",
        "scope",
        "tenant_id",
        "auth_time",
        "amr",
        "security_traits",
    }
)
_ASCII_CONTROL_LIMIT = 32
_ASCII_DELETE = 127
_logger = logging.getLogger(__name__)


class _ParsedScryptHash(msgspec.Struct, frozen=True, gc=False):
    n: int
    r: int
    p: int
    salt: bytes
    digest: bytes


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _new_token_id() -> str:
    return uuid.uuid4().hex


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = "Timestamp must be timezone-aware"
        raise ValueError(msg)
    return value.astimezone(UTC)


def _is_strict_claim_text(value: object) -> bool:
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and all(not ch.isspace() and ord(ch) >= _ASCII_CONTROL_LIMIT and ord(ch) != _ASCII_DELETE for ch in value)
    )


def _validate_access_token_lifetime(lifetime: timedelta) -> None:
    if (
        type(lifetime) is not timedelta
        or lifetime.microseconds != 0
        or not timedelta(seconds=_MIN_TOKEN_LIFETIME_SECONDS)
        <= lifetime
        <= timedelta(seconds=_MAX_TOKEN_LIFETIME_SECONDS)
    ):
        msg = "Local access token lifetime must be whole seconds between 30s and 1h"
        raise ImproperConfigurationError(msg)


def _validate_security_epoch(value: int) -> None:
    if type(value) is not int or not 0 <= value <= _MAX_SECURITY_EPOCH:
        msg = f"security_epoch must be an integer between 0 and {_MAX_SECURITY_EPOCH}"
        raise ValueError(msg)


def _validate_extra_claims(extra_claims: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if extra_claims is None:
        return None
    validated: dict[str, Any] = {}
    for key, value in extra_claims.items():
        if not _is_strict_claim_text(key):
            msg = "extra_claims keys must be non-empty whitespace-free text"
            raise ValueError(msg)
        if key in _RESERVED_ACCESS_TOKEN_CLAIMS:
            msg = f"extra_claims cannot override reserved claim {key!r}"
            raise ValueError(msg)
        validated[key] = value
    return validated


def _normalize_amr(amr: Sequence[str], evidence: AuthenticationEvidence | None) -> tuple[str, ...]:
    if isinstance(amr, str):
        msg = "amr must be a sequence of non-empty claim strings"
        raise ValueError(msg)
    if amr:
        items = tuple(amr)
        if any(not _is_strict_claim_text(item) for item in items):
            msg = "amr entries must be non-empty whitespace-free text"
            raise ValueError(msg)
        return items
    return _resolve_amr(evidence)


def _merge_traits(traits: AbstractSet[AssuranceTrait], evidence: AuthenticationEvidence | None) -> list[str]:
    merged: set[AssuranceTrait] = set(traits)
    if evidence is not None:
        merged.update(evidence.traits)
    return sorted(trait.value for trait in merged)


def _validate_scrypt_params(
    *,
    n: int,
    r: int,
    p: int,
    salt_len: int,
    dklen: int,
    max_workers: int,
) -> None:
    is_power_of_two = type(n) is int and n >= _SCRYPT_MIN_N and n <= _SCRYPT_MAX_N and (n & (n - 1)) == 0
    if (
        not is_power_of_two
        or type(r) is not int
        or not 1 <= r <= _SCRYPT_MAX_R
        or type(p) is not int
        or not 1 <= p <= _SCRYPT_MAX_P
        or type(salt_len) is not int
        or not 16 <= salt_len <= 64
        or type(dklen) is not int
        or not 32 <= dklen <= 64
        or type(max_workers) is not int
        or max_workers < 1
        or 128 * r * n > _SCRYPT_MAX_MEMORY_BYTES
    ):
        msg = "ScryptPasswordHasher parameters are outside safe bounds"
        raise ImproperConfigurationError(msg)


def _validate_argon2_params(
    *,
    memory_cost: int,
    time_cost: int,
    parallelism: int,
    salt_len: int,
    hash_len: int,
    max_workers: int,
) -> None:
    if (
        type(memory_cost) is not int
        or not 19_456 <= memory_cost <= 262_144
        or type(time_cost) is not int
        or not 2 <= time_cost <= 10
        or type(parallelism) is not int
        or not 1 <= parallelism <= 8
        or type(salt_len) is not int
        or not 16 <= salt_len <= 64
        or type(hash_len) is not int
        or not 32 <= hash_len <= 64
        or type(max_workers) is not int
        or max_workers < 1
    ):
        msg = "Argon2PasswordHasher parameters are outside safe bounds"
        raise ImproperConfigurationError(msg)


def _load_argon2_module() -> Any:
    try:
        return import_string(_ARGON2_MODULE)
    except (ImportError, ModuleNotFoundError):
        raise MissingDependencyError(_ARGON2_MODULE, install_package=_ARGON2_INSTALL_PACKAGE) from None


def _encode_password_bytes(password: str) -> bytes:
    raw: object = password
    if type(raw) is not str:
        msg = "Password must be text"
        raise ValueError(msg)
    try:
        encoded = password.encode("utf-8")
    except UnicodeEncodeError as exc:
        msg = "Password must contain valid UTF-8 text"
        raise ValueError(msg) from exc
    if len(encoded) > _MAXIMUM_PASSWORD_BYTES:
        msg = f"Password must not exceed {_MAXIMUM_PASSWORD_BYTES} UTF-8 bytes"
        raise ValueError(msg)
    return encoded


def _try_encode_password_bytes(password: str) -> bytes | None:
    try:
        return _encode_password_bytes(password)
    except ValueError:
        return None


def _b64_no_pad(data: bytes) -> str:
    return base64.b64encode(data).rstrip(b"=").decode("ascii")


def _b64_decode_no_pad(value: str) -> bytes | None:
    if not value:
        return None
    try:
        raw = value.encode("ascii")
        return base64.b64decode(raw + b"=" * (-len(raw) % 4), validate=True)
    except (binascii.Error, UnicodeError, ValueError):
        return None


def _parse_scrypt_hash(encoded: str) -> _ParsedScryptHash | None:
    if type(encoded) is not str or len(encoded) > _MAX_ENCODED_HASH_LEN:
        return None
    parts = encoded.split("$")
    if len(parts) != 5 or parts[0] != "" or parts[1] != "scrypt":
        return None
    params_part, salt_part, digest_part = parts[2], parts[3], parts[4]
    parsed_params: dict[str, int] = {}
    for item in params_part.split(","):
        key, sep, raw_val = item.partition("=")
        if sep != "=" or key not in {"n", "r", "p"} or key in parsed_params or not raw_val.isdigit():
            return None
        parsed_params[key] = int(raw_val)
    if set(parsed_params.keys()) != {"n", "r", "p"}:
        return None
    n, r, p = parsed_params["n"], parsed_params["r"], parsed_params["p"]
    if (
        n < _SCRYPT_MIN_N
        or n > _SCRYPT_MAX_N
        or (n & (n - 1)) != 0
        or not 1 <= r <= _SCRYPT_MAX_R
        or not 1 <= p <= _SCRYPT_MAX_P
        or 128 * r * n > _SCRYPT_MAX_MEMORY_BYTES
    ):
        return None
    salt = _b64_decode_no_pad(salt_part)
    digest = _b64_decode_no_pad(digest_part)
    if salt is None or digest is None or not 8 <= len(salt) <= 64 or not 16 <= len(digest) <= 64:
        return None
    return _ParsedScryptHash(n=n, r=r, p=p, salt=salt, digest=digest)


def _encode_b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _decode_b64url_any(segment: str) -> bytes | None:
    if not segment:
        return None
    try:
        raw = segment.encode("ascii")
        decoded = base64.urlsafe_b64decode(raw + b"=" * (-len(raw) % 4))
    except (binascii.Error, UnicodeError, ValueError):
        return None
    return decoded if _encode_b64url(decoded) == segment else None


def _is_compact_jwt(value: object) -> bool:
    if type(value) is not str or not value or len(value) > 8192:
        return False
    parts = value.split(".")
    return len(parts) == 3 and all(bool(part) and part.isascii() for part in parts)


def _resolve_auth_time(evidence: AuthenticationEvidence | None, *, fallback: datetime) -> datetime:
    if evidence is None or evidence.authenticated_at is None:
        return fallback
    if isinstance(evidence.authenticated_at, datetime):
        return _aware_utc(evidence.authenticated_at)
    return datetime.fromtimestamp(float(evidence.authenticated_at), tz=UTC)


def _resolve_amr(evidence: AuthenticationEvidence | None) -> tuple[str, ...]:
    if evidence is None:
        return ()
    if evidence.amr:
        return evidence.amr
    return tuple(sorted(evidence.methods))


def _parse_traits(raw: object) -> frozenset[AssuranceTrait]:
    if not isinstance(raw, list):
        return frozenset()
    parsed: set[AssuranceTrait] = set()
    for item in raw:
        if isinstance(item, str):
            try:
                parsed.add(AssuranceTrait(item))
            except ValueError:
                continue
    return frozenset(parsed)


async def _verify_password(
    hasher: PasswordHasher,
    password: str,
    stored_hash: str | None,
) -> PasswordVerificationResult:
    averify = getattr(hasher, "averify", None)
    if callable(averify):
        async_result: Any = averify(password, stored_hash)
        if inspect.isawaitable(async_result):
            return cast("PasswordVerificationResult", await async_result)
        return cast("PasswordVerificationResult", async_result)
    sync_result: Any = await anyio.to_thread.run_sync(hasher.verify, password, stored_hash)
    if inspect.isawaitable(sync_result):
        return cast("PasswordVerificationResult", await sync_result)
    return cast("PasswordVerificationResult", sync_result)


async def _check_rate_limit(
    guard: OperationRateLimitGuard | None,
    operation: str,
    *,
    client_key: str | None,
    identifier: str | None,
) -> RateLimited | VerificationUnavailable | None:
    if guard is None:
        return None
    decision = await guard.check(operation, client_key=client_key, identifier=identifier)
    if isinstance(decision, RateLimitUnavailable):
        return VerificationUnavailable(retry_after=decision.retry_after)
    return decision
