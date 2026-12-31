"""Unit tests for account lifecycle flows, purpose tokens, local password auth, RFC 6238 TOTP MFA, and API keys."""

import asyncio
import base64
import hashlib
import threading
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.async_helpers import wait_all_tasks_blocked
from vertebra._vertebra import Request
from vertebra.framework.auth.accounts import (
    InvalidInvitation,
    LifecycleAccepted,
    LifecycleRejected,
    LocalAccountState,
    LoginMethod,
    MemoryAccountStore,
    MemoryPurposeTokenStore,
    NotificationCommand,
    PasswordChangeOutcome,
    PasswordChangeService,
    PasswordChangeStatus,
    PasswordPolicy,
    PasswordPolicyDecision,
    PasswordPolicyViolation,
    PasswordReauthenticationProof,
    PasswordResetOutcome,
    PasswordResetStatus,
    PurposeTokenCodec,
    RecoveryTokenService,
    RegistrationMode,
    RegistrationService,
    RegistrationStatus,
    RevokeLoginMethodStatus,
    TokenPurpose,
    VerificationOutcome,
    VerificationStatus,
    VerificationTokenService,
)
from vertebra.framework.auth.api_keys import (
    APIKeyCodec,
    APIKeyConfig,
    APIKeyService,
    APIKeyState,
    BufferedAPIKeyUsage,
    MemoryAPIKeyStore,
    create_api_key_mechanism,
)
from vertebra.framework.auth.local import (
    Argon2PasswordHasher,
    LocalAccessToken,
    LocalAccessTokenIssuer,
    LocalAuthConfig,
    LocalAuthPlugin,
    LocalAuthService,
    LocalBearerIdentityResolver,
    PasswordHasher,
    ScryptPasswordHasher,
)
from vertebra.framework.auth.mfa import (
    MemoryMFALoginChallengeStore,
    MemoryMFAStore,
    MFALoginChallenge,
    MFALoginService,
    MFARequired,
    MFAService,
    PendingTOTPEnrollment,
    RecoveryCodePepper,
    TOTPMethod,
    TOTPPolicy,
    TOTPProvisioningGrant,
    generate_totp_secret,
    provisioning_uri,
    totp_code,
)
from vertebra.framework.config import AppConfig
from vertebra.framework.email.base import EmailConfig, EmailService
from vertebra.framework.security.crypto import AESGCMSecretProtector, KeyRing, SecretProtectorKey
from vertebra.framework.security.events import MemorySecurityEventSink, SecurityEvent
from vertebra.framework.security.jwt import JWTAuthGuard
from vertebra.framework.security.operations import (
    LOGIN,
    MFA_TOTP_REMOVE,
    FixedWindowOperationRateLimiter,
    OperationRateLimitGuard,
    RateLimited,
    RateLimitPolicy,
)
from vertebra.framework.security.policy import (
    Authenticated,
    InvalidCredentials,
    VerificationUnavailable,
)
from vertebra.framework.security.principal import (
    AssuranceTrait,
    AuthenticationEvidence,
    CredentialRestrictions,
    NoCredentials,
    Principal,
)
from vertebra.framework.security.revocation import (
    MemoryAccessTokenRevocationStore,
    RevocationUnavailable,
)
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.concurrency import run_async

_PEPPER = b"0123456789abcdef0123456789abcdef"
_ALT_PEPPER = b"fedcba9876543210fedcba9876543210"
_BASE_TIME = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


class _MutableClock:
    def __init__(self, current: datetime = _BASE_TIME) -> None:
        self.current = current

    def __call__(self) -> datetime:
        return self.current

    def advance(self, delta: timedelta) -> datetime:
        self.current = self.current + delta
        return self.current


class _RecordingUsageSink:
    def __init__(self, *, fail: bool = False) -> None:
        self.records: list[tuple[str, datetime]] = []
        self.fail = fail

    async def record(self, *, key_id: str, used_at: datetime) -> None:
        if self.fail:
            raise RuntimeError("sink down")
        self.records.append((key_id, used_at))


class _FailingRevocationStore:
    def __init__(self, *, mode: str = "raise") -> None:
        self._mode = mode

    async def is_access_token_revoked(self, jti: str, *, subject: str) -> bool | RevocationUnavailable:
        _ = (jti, subject)
        if self._mode == "raise":
            raise RuntimeError("redis unreachable")
        return RevocationUnavailable(retry_after=15)


class _FailingAPIKeyStore(MemoryAPIKeyStore):
    async def get(self, key_id: str) -> Any:
        _ = key_id
        raise RuntimeError("database offline")


def _fast_scrypt(*, n: int = 1024, r: int = 8, p: int = 1) -> ScryptPasswordHasher:
    return ScryptPasswordHasher(n=n, r=r, p=p)


def _req(headers: dict[str, str] | None = None) -> Request:
    pairs = list(headers.items()) if headers else None
    return Request.from_parts("GET", "/protected", headers=pairs)


async def test_purpose_token_codec_and_notification_email_bridge() -> None:
    """Verify PurposeTokenCodec digest binding, cross-purpose rejection, and EmailService bridge."""
    codec = PurposeTokenCodec(_PEPPER)
    delivery = codec.issue(
        TokenPurpose.VERIFICATION,
        now=_BASE_TIME,
        lifetime=timedelta(hours=1),
        template="local.verify",
        destination="alice@example.com",
        return_url="https://app.example.com/verify",
    )

    assert delivery.issue.token_id.startswith("verification_")
    assert len(delivery.issue.digest) == 32
    assert delivery.notification.token not in repr(delivery.notification)
    assert "<redacted>" in repr(delivery.issue)

    valid_proof = codec.proof(delivery.notification.token, expected_purpose=TokenPurpose.VERIFICATION)
    assert valid_proof is not None
    assert valid_proof.token_id == delivery.issue.token_id
    assert valid_proof.digest == delivery.issue.digest

    assert codec.proof(delivery.notification.token, expected_purpose=TokenPurpose.RECOVERY) is None
    assert codec.proof("not-a-valid-token", expected_purpose=TokenPurpose.VERIFICATION) is None
    assert codec.proof(12345, expected_purpose=TokenPurpose.VERIFICATION) is None

    email_msg = delivery.notification.to_email_message()
    email_service = EmailService(EmailConfig(backend="memory", default_from="auth@example.com"))
    receipt = await email_service.send(email_msg)
    assert receipt.provider == "memory"
    assert len(email_service.outbox) == 1
    sent = email_service.outbox[0]
    assert sent.to == ("alice@example.com",)
    assert sent.from_email == "auth@example.com"
    assert sent.subject == "Verify your account"
    assert delivery.notification.token in sent.text_body
    assert "https://app.example.com/verify?token=" in sent.text_body
    assert sent.tags["template"] == "local.verify"


async def test_registration_modes_and_enumeration_resistance() -> None:
    """Verify OPEN, INVITATION_ONLY, and CLOSED registration flows plus duplicate enumeration resistance."""
    clock = _MutableClock()
    store = MemoryAccountStore()
    hasher = _fast_scrypt()
    codec = PurposeTokenCodec(_PEPPER)
    events = MemorySecurityEventSink()
    notifications: list[NotificationCommand] = []

    async def on_notification(cmd: NotificationCommand) -> None:
        notifications.append(cmd)

    open_service = RegistrationService(
        store,
        hasher,
        codec,
        mode=RegistrationMode.OPEN,
        events=events,
        on_notification=on_notification,
        clock=clock,
    )

    weak = await open_service.register("alice@example.com", "short")
    assert isinstance(weak, PasswordPolicyDecision)
    assert PasswordPolicyViolation.TOO_SHORT in weak.violations

    first = await open_service.register("Alice@Example.com", "correct-horse-battery-staple", display_name="Alice")
    assert isinstance(first, LifecycleAccepted)
    assert len(notifications) == 1
    assert notifications[0].template == "local.verify"

    duplicate = await open_service.register("alice@example.com", "another-strong-password-123")
    assert isinstance(duplicate, LifecycleAccepted)
    assert duplicate.detail == first.detail
    assert len(notifications) == 1

    invite_service = RegistrationService(
        store,
        hasher,
        codec,
        mode=RegistrationMode.INVITATION_ONLY,
        events=events,
        clock=clock,
    )
    missing_invite = await invite_service.register("bob@example.com", "correct-horse-battery-staple")
    assert isinstance(missing_invite, InvalidInvitation)

    wrong_purpose_delivery = codec.issue(
        TokenPurpose.RECOVERY,
        now=clock(),
        lifetime=timedelta(hours=1),
        template="local.recovery",
        destination="bob@example.com",
    )
    wrong_purpose = await invite_service.register(
        "bob@example.com",
        "correct-horse-battery-staple",
        invitation_token=wrong_purpose_delivery.notification.token,
    )
    assert isinstance(wrong_purpose, InvalidInvitation)

    invite_delivery = codec.issue(
        TokenPurpose.INVITATION,
        now=clock(),
        lifetime=timedelta(hours=1),
        template="local.invitation",
        destination="bob@example.com",
    )
    store.add_invitation(invite_delivery.issue)
    invited = await invite_service.register(
        "bob@example.com",
        "correct-horse-battery-staple",
        invitation_token=invite_delivery.notification.token,
    )
    assert isinstance(invited, LifecycleAccepted)
    replayed_invite = await invite_service.register(
        "carol@example.com",
        "correct-horse-battery-staple",
        invitation_token=invite_delivery.notification.token,
    )
    assert isinstance(replayed_invite, InvalidInvitation)

    closed_service = RegistrationService(
        store,
        hasher,
        codec,
        mode=RegistrationMode.CLOSED,
        events=events,
        clock=clock,
    )
    closed_outcome = await closed_service.register("dave@example.com", "correct-horse-battery-staple")
    assert isinstance(closed_outcome, LifecycleRejected)
    assert any(ev.outcome == "closed" for ev in events.events)


async def test_verification_recovery_and_password_change_lifecycle() -> None:
    """Verify verification confirm/resend, recovery epoch bump + session callback, and password change."""
    clock = _MutableClock()
    store = MemoryAccountStore()
    hasher = _fast_scrypt()
    codec = PurposeTokenCodec(_PEPPER)
    events = MemorySecurityEventSink()
    revoked_sessions: list[tuple[str, int]] = []

    async def on_sessions_revoked(account_id: str, new_epoch: int) -> None:
        revoked_sessions.append((account_id, new_epoch))

    reg = RegistrationService(store, hasher, codec, mode=RegistrationMode.OPEN, events=events, clock=clock)
    assert isinstance(await reg.register("alice@example.com", "initial-strong-password"), LifecycleAccepted)
    account = await store.find_for_login("alice@example.com")
    assert account is not None
    assert account.verified is False
    assert account.security_epoch == 0

    verify_svc = VerificationTokenService(store, store, codec, events=events, clock=clock)
    assert isinstance(await verify_svc.resend("unknown@example.com"), LifecycleAccepted)
    initial_outbox = store.outbox
    assert len(initial_outbox) == 1

    assert isinstance(await verify_svc.resend("alice@example.com"), LifecycleAccepted)
    resent_outbox = store.outbox
    assert len(resent_outbox) == 2
    verify_token = resent_outbox[-1].token

    confirmed = await verify_svc.confirm(verify_token)
    assert isinstance(confirmed, VerificationOutcome)
    assert confirmed.status is VerificationStatus.CONSUMED
    assert confirmed.account_id == account.account_id
    reused = await verify_svc.confirm(verify_token)
    assert isinstance(reused, VerificationOutcome)
    assert reused.status is VerificationStatus.USED
    updated = await store.get_by_id(account.account_id)
    assert updated is not None and updated.verified is True

    recovery_svc = RecoveryTokenService(
        store,
        store,
        hasher,
        codec,
        events=events,
        on_sessions_revoked=on_sessions_revoked,
        clock=clock,
    )
    assert isinstance(await recovery_svc.request_recovery("nobody@example.com"), LifecycleAccepted)
    outbox_before = len(store.outbox)
    assert isinstance(await recovery_svc.request_recovery("alice@example.com"), LifecycleAccepted)
    recovery_outbox = store.outbox
    assert len(recovery_outbox) == outbox_before + 1
    recovery_token = recovery_outbox[-1].token

    reset = await recovery_svc.reset_password(recovery_token, "brand-new-strong-password")
    assert isinstance(reset, PasswordResetOutcome)
    assert reset.status is PasswordResetStatus.RESET
    assert reset.security_epoch == 1
    assert revoked_sessions == [(account.account_id, 1)]
    replayed_reset = await recovery_svc.reset_password(recovery_token, "third-strong-password-here")
    assert isinstance(replayed_reset, PasswordResetOutcome)
    assert replayed_reset.status is PasswordResetStatus.USED

    pw_change_svc = PasswordChangeService(
        store,
        hasher,
        events=events,
        on_sessions_revoked=on_sessions_revoked,
        clock=clock,
    )
    stale_proof = PasswordReauthenticationProof(
        account_id=account.account_id,
        security_epoch=1,
        authenticated_at=clock() - timedelta(minutes=4),
        expires_at=clock() - timedelta(seconds=1),
    )
    assert isinstance(
        await pw_change_svc.change(account.account_id, "fourth-strong-password-here", proof=stale_proof),
        InvalidCredentials,
    )

    fresh_proof = PasswordReauthenticationProof(
        account_id=account.account_id,
        security_epoch=1,
        authenticated_at=clock(),
        expires_at=clock() + timedelta(minutes=5),
    )
    changed = await pw_change_svc.change(
        account.account_id,
        "fourth-strong-password-here",
        proof=fresh_proof,
        normalized_identifier="alice@example.com",
    )
    assert isinstance(changed, PasswordChangeOutcome)
    assert changed.status is PasswordChangeStatus.CHANGED
    assert changed.security_epoch == 2
    assert revoked_sessions[-1] == (account.account_id, 2)


async def test_password_policy_scrypt_hasher_and_argon2_missing_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PasswordPolicy checks, Scrypt dummy-hash & upgrade rehash, and Argon2 MissingDependencyError."""
    compromised_set = {"correct-horse-battery-staple"}
    policy = PasswordPolicy(compromised=lambda candidate: candidate in compromised_set)
    assert PasswordPolicyViolation.TOO_SHORT in policy.check("tiny").violations
    assert PasswordPolicyViolation.TOO_LONG in policy.check("a" * 129).violations
    assert PasswordPolicyViolation.TOO_MANY_BYTES in policy.check("é" * 600).violations
    assert (
        PasswordPolicyViolation.MATCHES_IDENTIFIER
        in policy.check("Alice@Example.com", normalized_identifier="alice@example.com").violations
    )
    assert PasswordPolicyViolation.COMPROMISED in policy.check("correct-horse-battery-staple").violations
    assert policy.check("unique-long-passphrase-2026").accepted

    low_cost = _fast_scrypt(n=1024, r=8, p=1)
    encoded = await low_cost.ahash("unique-long-passphrase-2026")
    assert encoded.startswith("$scrypt$n=1024,r=8,p=1$")
    ok = await low_cost.averify("unique-long-passphrase-2026", encoded)
    assert ok.verified is True
    assert ok.replacement_hash is None
    bad = await low_cost.averify("wrong-password-attempt", encoded)
    assert bad.verified is False

    derive_calls: list[int] = []
    original_derive = ScryptPasswordHasher._derive

    def spy_derive(password_bytes: bytes, *, salt: bytes, n: int, r: int, p: int, dklen: int) -> bytes:
        derive_calls.append(n)
        return original_derive(password_bytes, salt=salt, n=n, r=r, p=p, dklen=dklen)

    monkeypatch.setattr(ScryptPasswordHasher, "_derive", staticmethod(spy_derive))
    missing_res = low_cost.verify("any-password-here", None)
    malformed_res = low_cost.verify("any-password-here", "$not-scrypt$bad")
    assert missing_res.verified is False
    assert malformed_res.verified is False
    assert derive_calls == [1024, 1024]
    monkeypatch.undo()

    upgraded = _fast_scrypt(n=2048, r=8, p=1)
    upgraded_res = await upgraded.averify("unique-long-passphrase-2026", encoded)
    assert upgraded_res.verified is True
    assert upgraded_res.replacement_hash is not None
    assert upgraded_res.replacement_hash.startswith("$scrypt$n=2048,r=8,p=1$")
    assert "<redacted>" in repr(upgraded_res)

    def missing_argon2(path: str) -> Any:
        raise ModuleNotFoundError(f"No module named {path!r}")

    monkeypatch.setattr("vertebra.framework.auth.local.import_string", missing_argon2)
    with pytest.raises(MissingDependencyError) as exc_info:
        Argon2PasswordHasher()
    assert exc_info.value.package == "argon2"
    assert exc_info.value.install_package == "argon2-cffi"


async def test_local_access_token_issuer_bearer_resolver_and_local_auth_service() -> None:
    """Verify HS256 token issuance, key rotation, epoch/revocation fail-closed checks, login, logout, and plugin DI."""
    clock = _MutableClock()
    store = MemoryAccountStore()
    hasher = _fast_scrypt(n=1024)
    account = store.add_account(
        identifier="alice@example.com",
        password_hash=hasher.hash("strong-password-1234"),
        display_name="Alice",
        verified=True,
        security_epoch=0,
    )

    ring_v1 = KeyRing(_PEPPER)
    issuer_v1 = LocalAccessTokenIssuer(ring_v1, issuer="https://auth.example.com", audience="api", clock=clock)
    revocation_store = MemoryAccessTokenRevocationStore(clock=clock)

    evidence = AuthenticationEvidence(
        mechanism="mfa_login",
        slot="mfa",
        authenticated_at=clock(),
        methods=frozenset({"pwd", "totp"}),
        traits=frozenset({AssuranceTrait.USER_VERIFIED}),
        amr=("pwd", "otp"),
    )
    issued = await issuer_v1.issue(account, scopes=frozenset({"read", "write"}), evidence=evidence)
    assert isinstance(issued, LocalAccessToken)
    assert issued.token_type == "Bearer"
    assert "<redacted>" in repr(issued)

    ring_v2 = KeyRing(_ALT_PEPPER, fallback_keys=(_PEPPER,))
    issuer_v2 = LocalAccessTokenIssuer(ring_v2, issuer="https://auth.example.com", audience="api", clock=clock)
    resolver = LocalBearerIdentityResolver(
        issuer_v2,
        store,
        epoch_store=store,
        revocation_store=revocation_store,
        clock=clock,
    )

    resolved = await resolver.resolve(issued.access_token)
    assert isinstance(resolved, Authenticated)
    assert resolved.principal.subject == account.account_id
    assert resolved.principal.scopes == frozenset({"read", "write"})
    assert resolved.evidence is not None
    assert resolved.evidence.amr == ("pwd", "otp")
    assert AssuranceTrait.USER_VERIFIED in resolved.evidence.traits

    await revocation_store.revoke(issued.jti, subject=account.account_id, expires_at=issued.expires_at)
    assert isinstance(await resolver.resolve(issued.access_token), InvalidCredentials)

    fresh_token = await issuer_v2.issue(account, evidence=evidence)
    assert isinstance(fresh_token, LocalAccessToken)
    assert isinstance(await resolver.resolve(fresh_token.access_token), Authenticated)

    await store.bump_epoch(account.account_id)
    assert isinstance(await resolver.resolve(fresh_token.access_token), InvalidCredentials)

    reissued = await issuer_v2.issue(
        (await store.get_by_id(account.account_id)) or account,
        evidence=evidence,
    )
    assert isinstance(reissued, LocalAccessToken)

    outage_raise_resolver = LocalBearerIdentityResolver(
        issuer_v2,
        store,
        epoch_store=store,
        revocation_store=_FailingRevocationStore(mode="raise"),
        clock=clock,
    )
    assert isinstance(await outage_raise_resolver.resolve(reissued.access_token), VerificationUnavailable)

    outage_sentinel_resolver = LocalBearerIdentityResolver(
        issuer_v2,
        store,
        epoch_store=store,
        revocation_store=_FailingRevocationStore(mode="sentinel"),
        clock=clock,
    )
    sentinel_res = await outage_sentinel_resolver.resolve(reissued.access_token)
    assert isinstance(sentinel_res, VerificationUnavailable)
    assert sentinel_res.retry_after == 15

    limiter = FixedWindowOperationRateLimiter(
        policies={LOGIN: RateLimitPolicy(limit=2, window=timedelta(minutes=5))},
        clock=clock,
    )
    rate_guard = OperationRateLimitGuard(limiter, pepper=_PEPPER, clock=clock)
    logout_calls: list[tuple[str, str | None]] = []

    async def on_logout(account_id: str, session_id: str | None) -> None:
        logout_calls.append((account_id, session_id))

    upgraded_hasher = _fast_scrypt(n=2048)
    auth_service = LocalAuthService(
        LocalAuthConfig(),
        accounts=store,
        credentials=store,
        hasher=upgraded_hasher,
        token_issuer=issuer_v2,
        revocation_store=revocation_store,
        rate_limits=rate_guard,
        on_logout_session=on_logout,
        clock=clock,
    )

    unknown = await auth_service.login("ghost@example.com", "strong-password-1234", client_key="198.51.100.1")
    assert isinstance(unknown, InvalidCredentials)

    login_token = await auth_service.login("alice@example.com", "strong-password-1234", client_key="198.51.100.1")
    assert isinstance(login_token, LocalAccessToken)
    state_after_login = await store.get_password_state(account.account_id)
    assert state_after_login is not None
    assert state_after_login.password_hash.startswith("$scrypt$n=2048,r=8,p=1$")

    rate_limited = await auth_service.login("alice@example.com", "strong-password-1234", client_key="198.51.100.1")
    assert isinstance(rate_limited, RateLimited)

    await auth_service.logout(
        account_id=account.account_id,
        access_token_jti=login_token.jti,
        access_token_expires_at=login_token.expires_at,
        session_id="sess-1",
    )
    assert logout_calls == [(account.account_id, "sess-1")]
    assert isinstance(await resolver.resolve(login_token.access_token), InvalidCredentials)

    plugin = LocalAuthPlugin(auth_service)
    app_config = AppConfig()
    plugin.on_app_init(app_config)
    assert app_config.state["local_auth"] is auth_service
    assert LocalAuthService in app_config.dependencies
    assert PasswordHasher in app_config.dependencies
    assert LocalAuthConfig in app_config.dependencies


def test_rfc6238_totp_test_vectors_and_provisioning_uri() -> None:
    """Verify pure-stdlib RFC 6238 TOTP against official Appendix B SHA1/SHA256/SHA512 test vectors."""
    sha1_secret = b"12345678901234567890"
    sha256_secret = b"12345678901234567890123456789012"
    sha512_secret = b"1234567890123456789012345678901234567890123456789012345678901234"

    assert totp_code(sha1_secret, for_time=59, period=30, digits=8, algorithm="sha1") == "94287082"
    assert totp_code(sha256_secret, for_time=59, period=30, digits=8, algorithm="sha256") == "46119246"
    assert totp_code(sha512_secret, for_time=59, period=30, digits=8, algorithm="sha512") == "90693936"

    assert totp_code(sha1_secret, for_time=1111111109, period=30, digits=8, algorithm="sha1") == "07081804"
    assert totp_code(sha256_secret, for_time=1111111109, period=30, digits=8, algorithm="sha256") == "68084774"
    assert totp_code(sha512_secret, for_time=1111111109, period=30, digits=8, algorithm="sha512") == "25091201"

    assert totp_code(sha1_secret, for_time=1234567890, period=30, digits=8, algorithm="sha1") == "89005924"
    assert totp_code(sha256_secret, for_time=1234567890, period=30, digits=8, algorithm="sha256") == "91819424"
    assert totp_code(sha512_secret, for_time=1234567890, period=30, digits=8, algorithm="sha512") == "93441116"

    b32_secret = base64.b32encode(sha1_secret).decode("ascii").rstrip("=")
    assert totp_code(b32_secret, for_time=59, period=30, digits=8, algorithm="sha1") == "94287082"

    generated = generate_totp_secret()
    uri = provisioning_uri(generated, account_name="alice@example.com", issuer="Vertebra")
    assert uri.startswith("otpauth://totp/Vertebra:alice%40example.com?")
    query = parse_qs(urlsplit(uri).query)
    assert query["secret"] == [generated]
    assert query["issuer"] == ["Vertebra"]
    assert query["digits"] == ["6"]
    assert query["period"] == ["30"]


async def test_mfa_service_replay_protection_recovery_codes_and_mfa_login_flow() -> None:
    """Verify TOTP enroll/confirm/verify replay rejection, recovery code single-use & replace, and 2-step MFA login."""
    clock = _MutableClock()
    mfa_store = MemoryMFAStore()
    account_store = MemoryAccountStore()
    protector = AESGCMSecretProtector(SecretProtectorKey(key_version="k1", key=_PEPPER))
    events = MemorySecurityEventSink()
    recovery_pepper = RecoveryCodePepper(key_version="v1", key=_ALT_PEPPER)

    mfa_service = MFAService(
        mfa_store,
        protector,
        policy=TOTPPolicy(issuer="Vertebra", digits=6, period=30, algorithm="sha1", skew_steps=1),
        recovery_peppers=(recovery_pepper,),
        recovery_code_count=4,
        login_methods=account_store,
        events=events,
        clock=clock,
    )

    account = account_store.add_account(
        identifier="alice@example.com",
        password_hash=_fast_scrypt().hash("strong-password-1234"),
        verified=True,
    )

    grant = await mfa_service.enroll_totp(account.account_id, account_name="alice@example.com")
    assert isinstance(grant, TOTPProvisioningGrant)
    assert grant.provisioning_uri not in repr(grant)
    secret = parse_qs(urlsplit(grant.provisioning_uri).query)["secret"][0]

    assert isinstance(
        await mfa_service.confirm_totp_enrollment(account.account_id, grant.enrollment_id, "000000"),
        InvalidCredentials,
    )
    enroll_code = totp_code(secret, for_time=clock())
    method = await mfa_service.confirm_totp_enrollment(account.account_id, grant.enrollment_id, enroll_code)
    assert isinstance(method, TOTPMethod)

    replay_same_step = await mfa_service.verify_totp(account.account_id, enroll_code, method_id=method.method_id)
    assert isinstance(replay_same_step, InvalidCredentials)

    clock.advance(timedelta(seconds=30))
    next_code = totp_code(secret, for_time=clock())
    verified = await mfa_service.verify_totp(account.account_id, next_code, method_id=method.method_id)
    assert isinstance(verified, AuthenticationEvidence)
    assert AssuranceTrait.USER_VERIFIED in verified.traits
    assert isinstance(
        await mfa_service.verify_totp(account.account_id, next_code, method_id=method.method_id),
        InvalidCredentials,
    )
    assert isinstance(
        await mfa_service.verify_totp(account.account_id, enroll_code, method_id=method.method_id),
        InvalidCredentials,
    )

    recovery_grant = await mfa_service.generate_recovery_codes(account.account_id)
    assert not isinstance(recovery_grant, VerificationUnavailable)
    assert len(recovery_grant.codes) == 4
    assert recovery_grant.codes[0] not in repr(recovery_grant)

    first_code = recovery_grant.codes[0]
    consumed = await mfa_service.consume_recovery_code(account.account_id, first_code)
    assert isinstance(consumed, AuthenticationEvidence)
    assert isinstance(await mfa_service.consume_recovery_code(account.account_id, first_code), InvalidCredentials)

    replaced = await mfa_service.replace_recovery_codes(account.account_id)
    assert not isinstance(replaced, VerificationUnavailable)
    assert isinstance(
        await mfa_service.consume_recovery_code(account.account_id, recovery_grant.codes[1]),
        InvalidCredentials,
    )

    challenge_store = MemoryMFALoginChallengeStore()
    mfa_login = MFALoginService(challenge_store, mfa_service, pepper=_PEPPER, events=events, clock=clock)

    mfa_required = await mfa_login.create_challenge(account, client_key="198.51.100.10")
    assert isinstance(mfa_required, MFARequired)
    assert mfa_required.challenge not in repr(mfa_required)
    assert method.method_id in mfa_required.totp_method_ids

    clock.advance(timedelta(seconds=30))
    login_totp = totp_code(secret, for_time=clock())
    login_evidence = await mfa_login.complete_challenge(
        mfa_required.challenge,
        account_id=account.account_id,
        security_epoch=account.security_epoch,
        method="totp",
        code=login_totp,
        client_key="198.51.100.10",
    )
    assert isinstance(login_evidence, AuthenticationEvidence)
    assert AssuranceTrait.USER_VERIFIED in login_evidence.traits
    assert login_evidence.amr == ("pwd", "otp")

    assert isinstance(
        await mfa_login.complete_challenge(
            mfa_required.challenge,
            account_id=account.account_id,
            security_epoch=account.security_epoch,
            method="totp",
            code=login_totp,
            client_key="198.51.100.10",
        ),
        InvalidCredentials,
    )

    mfa_required_recovery = await mfa_login.create_challenge(account, client_key="198.51.100.10")
    assert isinstance(mfa_required_recovery, MFARequired)
    recovery_evidence = await mfa_login.complete_challenge(
        mfa_required_recovery.challenge,
        account_id=account.account_id,
        security_epoch=account.security_epoch,
        method="recovery-code",
        code=replaced.codes[0],
        client_key="198.51.100.10",
    )
    assert isinstance(recovery_evidence, AuthenticationEvidence)
    assert AssuranceTrait.USER_VERIFIED in recovery_evidence.traits
    assert recovery_evidence.amr == ("pwd", "otp")

    removed = await mfa_service.remove_totp_method(account.account_id, method.method_id, require_remaining=True)
    assert not isinstance(removed, VerificationUnavailable)
    assert removed.status is RevokeLoginMethodStatus.REVOKED
    assert any(ev.operation == MFA_TOTP_REMOVE for ev in events.events)


async def test_api_key_lifecycle_usage_buffer_and_authentication_mechanism() -> None:
    """Verify APIKeyService issue/verify/rotate-with-overlap/revoke, BufferedAPIKeyUsage, and mechanism."""
    clock = _MutableClock()
    store = MemoryAPIKeyStore()
    usage_sink = _RecordingUsageSink()
    events = MemorySecurityEventSink()

    codec = APIKeyCodec(_PEPPER, prefix="vtb")
    restrictions = CredentialRestrictions(scopes=frozenset({"orders:read"}))
    config = APIKeyConfig(
        store=store,
        pepper=_PEPPER,
        prefix="vtb",
        header_name="X-API-Key",
        accept_authorization_bearer=True,
        usage_sink=usage_sink,
        usage_write_interval=timedelta(minutes=5),
        usage_buffer_capacity=2,
    )
    service = APIKeyService(config, clock=clock, events=events)

    issued = await service.issue(
        subject_id="svc-billing",
        restrictions=restrictions,
        expires_at=clock() + timedelta(hours=1),
    )
    assert issued.value.startswith(f"vtb_{issued.key_id}_")
    assert len(issued.key_id) == 16
    assert len(issued.value.removeprefix(f"vtb_{issued.key_id}_")) == 43
    assert issued.value not in repr(issued)
    assert issued.value not in str(issued)
    assert codec.proof(issued.value) is not None

    verified = await service.verify(issued.value)
    assert isinstance(verified, tuple)
    claims, record = verified
    assert claims.subject_id == "svc-billing"
    assert claims.restrictions == restrictions
    assert record.key_id == issued.key_id

    assert await service.flush_usage() == 1
    assert usage_sink.records == [(issued.key_id, _BASE_TIME)]

    clock.advance(timedelta(minutes=1))
    assert isinstance(await service.verify(issued.value), tuple)
    assert await service.flush_usage() == 0
    clock.advance(timedelta(minutes=5))
    assert isinstance(await service.verify(issued.value), tuple)
    assert await service.flush_usage() == 1
    assert len(usage_sink.records) == 2

    rotated = await service.rotate(
        current_key_id=issued.key_id,
        subject_id="svc-billing",
        restrictions=restrictions,
        expires_at=clock() + timedelta(hours=2),
        overlap=timedelta(minutes=10),
    )
    assert rotated.key_id != issued.key_id
    assert isinstance(await service.verify(issued.value), tuple)
    assert isinstance(await service.verify(rotated.value), tuple)

    clock.advance(timedelta(minutes=11))
    assert isinstance(await service.verify(issued.value), InvalidCredentials)
    assert isinstance(await service.verify(rotated.value), tuple)

    mechanism = create_api_key_mechanism(service)
    assert mechanism.header_credential is True
    assert mechanism.session_capable is False
    assert mechanism.security_scheme == {"type": "apiKey", "in": "header", "name": "X-API-Key"}
    assert mechanism.security_scheme_in == "header"

    assert isinstance(await mechanism.authenticate(_req()), NoCredentials)
    assert isinstance(await mechanism.authenticate(_req({"X-API-Key": "vtb_invalid"})), InvalidCredentials)

    auth_header_res = await mechanism.authenticate(_req({"X-API-Key": rotated.value}))
    assert isinstance(auth_header_res, Authenticated)
    assert isinstance(auth_header_res.principal, Principal)
    assert auth_header_res.principal.subject == "svc-billing"
    assert auth_header_res.restrictions == (restrictions,)

    auth_bearer_res = await mechanism.authenticate(_req({"Authorization": f"Bearer {rotated.value}"}))
    assert isinstance(auth_bearer_res, Authenticated)
    assert auth_bearer_res.principal.subject == "svc-billing"

    await service.revoke(rotated.key_id)
    assert isinstance(await mechanism.authenticate(_req({"X-API-Key": rotated.value})), InvalidCredentials)

    failing_usage = BufferedAPIKeyUsage(_RecordingUsageSink(fail=True), interval=timedelta(minutes=1), capacity=1)
    failing_usage.observe("k1", clock())
    failing_usage.observe("k2", clock())
    assert failing_usage.pending_count == 1
    assert await failing_usage.flush(force=True) == 0

    failing_service = APIKeyService(APIKeyConfig(store=_FailingAPIKeyStore(), pepper=_PEPPER), clock=clock)
    failing_mech = create_api_key_mechanism(failing_service)
    assert isinstance(await failing_mech.authenticate(_req({"X-API-Key": rotated.value})), VerificationUnavailable)


async def test_non_ascii_tokens_and_account_ids_do_not_raise_type_error() -> None:
    """Non-ASCII purpose tokens and account IDs are handled via UTF-8 constant-time comparison without TypeError."""
    codec = PurposeTokenCodec(_PEPPER)
    assert codec.proof("vérification_abc.def", expected_purpose=TokenPurpose.VERIFICATION) is None
    assert codec.proof("🔑_abc.def", expected_purpose=TokenPurpose.RECOVERY) is None
    assert codec.proof("\ud800_abc.def", expected_purpose=TokenPurpose.INVITATION) is None

    clock = _MutableClock()
    store = MemoryAccountStore()
    hasher = _fast_scrypt()
    account = store.add_account(
        identifier="renée@example.com",
        password_hash=hasher.hash("initial-strong-password"),
        account_id="acc_renée_01",
    )
    pw_change = PasswordChangeService(store, hasher, clock=clock)

    mismatched_proof = PasswordReauthenticationProof(
        account_id="acc_other_ascii",
        security_epoch=0,
        authenticated_at=clock(),
        expires_at=clock() + timedelta(minutes=5),
    )
    assert isinstance(
        await pw_change.change(account.account_id, "updated-strong-password-1", proof=mismatched_proof),
        InvalidCredentials,
    )

    matching_proof = PasswordReauthenticationProof(
        account_id=account.account_id,
        security_epoch=0,
        authenticated_at=clock(),
        expires_at=clock() + timedelta(minutes=5),
    )
    changed = await pw_change.change(account.account_id, "updated-strong-password-2", proof=matching_proof)
    assert isinstance(changed, PasswordChangeOutcome)
    assert changed.status is PasswordChangeStatus.CHANGED
    assert changed.security_epoch == 1


def test_memory_account_and_token_store_concurrent_register_and_reset_no_deadlock() -> None:
    """Shared RLock prevents AB-BA deadlock between concurrent register(invitation) and recovery reset."""
    default_store = MemoryAccountStore()
    assert default_store._lock is default_store.token_store._lock

    external_tokens = MemoryPurposeTokenStore()
    store = MemoryAccountStore(token_store=external_tokens)
    assert store._lock is external_tokens._lock

    codec = PurposeTokenCodec(_PEPPER)
    iterations = 40
    invitation_proofs = []
    recovery_proofs = []

    async def _seed() -> None:
        for idx in range(iterations):
            inv_delivery = codec.issue(
                TokenPurpose.INVITATION,
                now=_BASE_TIME,
                lifetime=timedelta(hours=1),
                template="local.invitation",
                destination=f"invitee-{idx}@example.com",
            )
            store.add_invitation(inv_delivery.issue)
            inv_proof = codec.proof(inv_delivery.notification.token, expected_purpose=TokenPurpose.INVITATION)
            assert inv_proof is not None
            invitation_proofs.append(inv_proof)

            account = store.add_account(
                identifier=f"existing-{idx}@example.com",
                password_hash=f"$scrypt$n=1024,r=8,p=1$salt{idx}$hash{idx}",
            )
            rec_delivery = codec.issue(
                TokenPurpose.RECOVERY,
                now=_BASE_TIME,
                lifetime=timedelta(hours=1),
                template="local.recovery",
                destination=account.normalized_identifier,
            )
            rec_issue, rec_notification = rec_delivery.bind(account.account_id, security_epoch=account.security_epoch)
            await store.issue_recovery_token(
                rec_issue,
                notification=rec_notification,
                event=SecurityEvent(
                    event_id=f"ev-issue-{idx}",
                    occurred_at=_BASE_TIME,
                    operation="recovery",
                    outcome="issued",
                    account_id=account.account_id,
                    mechanism="password",
                ),
                now=_BASE_TIME,
            )
            rec_proof = codec.proof(rec_notification.token, expected_purpose=TokenPurpose.RECOVERY)
            assert rec_proof is not None
            recovery_proofs.append(rec_proof)

    run_async(_seed())

    barrier = threading.Barrier(2)
    errors: list[Exception] = []
    reg_statuses: list[RegistrationStatus] = []
    reset_statuses: list[PasswordResetStatus] = []

    def _register_worker() -> None:
        async def _run() -> None:
            for idx, proof in enumerate(invitation_proofs):
                barrier.wait(timeout=3.0)
                outcome = await store.register(
                    normalized_identifier=f"new-user-{idx}@example.com",
                    password_hash=f"$scrypt$n=1024,r=8,p=1$newsalt{idx}$newhash{idx}",
                    invitation_proof=proof,
                    verified=True,
                    now=_BASE_TIME,
                    event=SecurityEvent(
                        event_id=f"ev-reg-{idx}",
                        occurred_at=_BASE_TIME,
                        operation="registration",
                        outcome="created",
                        mechanism="password",
                    ),
                )
                reg_statuses.append(outcome.status)

        try:
            run_async(_run())
        except (threading.BrokenBarrierError, AssertionError, RuntimeError, ValueError, TypeError) as exc:
            errors.append(exc)

    def _recovery_worker() -> None:
        async def _run() -> None:
            for idx, proof in enumerate(recovery_proofs):
                barrier.wait(timeout=3.0)
                outcome = await store.consume_recovery_token_and_reset_password(
                    proof,
                    password_hash=f"$scrypt$n=1024,r=8,p=1$resetsalt{idx}$resethash{idx}",
                    now=_BASE_TIME,
                    event=SecurityEvent(
                        event_id=f"ev-reset-{idx}",
                        occurred_at=_BASE_TIME,
                        operation="password_reset",
                        outcome="reset",
                        mechanism="password",
                    ),
                )
                reset_statuses.append(outcome.status)

        try:
            run_async(_run())
        except (threading.BrokenBarrierError, AssertionError, RuntimeError, ValueError, TypeError) as exc:
            errors.append(exc)

    t1 = threading.Thread(target=_register_worker, daemon=True)
    t2 = threading.Thread(target=_recovery_worker, daemon=True)
    t1.start()
    t2.start()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)

    assert not t1.is_alive()
    assert not t2.is_alive()
    assert errors == []
    assert reg_statuses == [RegistrationStatus.CREATED] * iterations
    assert reset_statuses == [PasswordResetStatus.RESET] * iterations


def test_approved_return_url_and_del_control_char_rejection() -> None:
    """Return URLs enforce HTTPS or loopback HTTP without control chars/whitespace/backslashes; DEL is uniformly rejected."""
    for valid_url in (
        "https://app.example.com/verify",
        "http://localhost/verify",
        "http://localhost:8000/verify",
        "http://127.0.0.1:8080/verify",
        "http://[::1]:8080/verify",
    ):
        cmd = NotificationCommand(
            template="local.verify",
            destination="alice@example.com",
            token="verification_token",
            expires_at=_BASE_TIME + timedelta(hours=1),
            return_url=valid_url,
        )
        assert cmd.return_url == valid_url

    store = MemoryAccountStore()
    hasher = _fast_scrypt()
    codec = PurposeTokenCodec(_PEPPER)
    for invalid_url in (
        "http://app.example.com/verify",
        "http://192.0.2.1/verify",
        "https://app.example.com/verify\x7f",
        "https://app.example.com/verify\x00",
        "https://app.example.com/verify\r\n",
        "https://app.example.com/verify path",
        "https://app.example.com/verify\t",
        "https://app.example.com\\@evil.example/verify",
    ):
        with pytest.raises(ValueError):
            NotificationCommand(
                template="local.verify",
                destination="alice@example.com",
                token="verification_token",
                expires_at=_BASE_TIME + timedelta(hours=1),
                return_url=invalid_url,
            )
        with pytest.raises(ImproperConfigurationError):
            RegistrationService(store, hasher, codec, verification_return_url=invalid_url)

    with pytest.raises(ValueError):
        LocalAccountState(account_id="acc\x7f1", normalized_identifier="alice@example.com")
    with pytest.raises(ValueError):
        APIKeyState(key_id="AAAAAAAAAAAAAAAA", subject_id="svc\x7f1", digest=b"\x01" * 32)
    with pytest.raises(ImproperConfigurationError):
        LocalAccessTokenIssuer(KeyRing(_PEPPER), issuer="vertebra\x7f", audience="api")


@pytest.mark.parametrize(
    "invalid_ttl",
    [
        pytest.param(timedelta(seconds=-1), id="negative"),
        pytest.param(timedelta(0), id="zero"),
        pytest.param(timedelta(minutes=6), id="above_max"),
    ],
)
def test_local_auth_config_rejects_invalid_reauthentication_ttl(invalid_ttl: timedelta) -> None:
    """LocalAuthConfig rejects non-positive and above-limit reauthentication TTL values."""
    with pytest.raises(ImproperConfigurationError, match="reauthentication_ttl"):
        LocalAuthConfig(reauthentication_ttl=invalid_ttl)


async def test_buffered_api_key_usage_prunes_expired_and_caps_last_written() -> None:
    """BufferedAPIKeyUsage.flush() prunes expired _last_written entries and caps size to capacity."""
    sink = _RecordingUsageSink()
    capacity = 3
    interval = timedelta(minutes=5)
    usage = BufferedAPIKeyUsage(sink, interval=interval, capacity=capacity)

    t0 = _BASE_TIME
    for idx in range(capacity):
        usage.observe(f"key-a-{idx}", t0)
    assert await usage.flush() == capacity
    assert len(usage._last_written) == capacity

    t1 = t0 + timedelta(minutes=6)
    for idx in range(capacity):
        usage.observe(f"key-b-{idx}", t1)
    assert await usage.flush() == capacity
    assert len(usage._last_written) == capacity
    assert all(key.startswith("key-b-") for key in usage._last_written)

    t2 = t1 + timedelta(minutes=1)
    for idx in range(capacity):
        usage.observe(f"key-c-{idx}", t2)
    assert await usage.flush() == capacity
    assert len(usage._last_written) <= capacity
    assert all(key.startswith("key-c-") for key in usage._last_written)


async def test_api_key_mechanism_uses_service_deterministic_clock() -> None:
    """create_api_key_mechanism populates AuthenticationEvidence.authenticated_at from APIKeyService.clock."""
    fixed_now = datetime(2026, 6, 1, 15, 30, 0, tzinfo=UTC)
    store = MemoryAPIKeyStore()
    service = APIKeyService(
        APIKeyConfig(store=store, pepper=_PEPPER),
        clock=lambda: fixed_now,
    )
    assert service.clock() == fixed_now

    issued = await service.issue(subject_id="svc-clock-test")
    mechanism = create_api_key_mechanism(service)
    result = await mechanism.authenticate(_req({"X-API-Key": issued.value}))
    assert isinstance(result, Authenticated)
    assert result.evidence is not None
    assert result.evidence.authenticated_at == fixed_now


async def test_local_access_token_issuer_from_principal_and_jwt_guard_roundtrip() -> None:
    """Issue HS256 access tokens from a populated Principal and verify via issuer and JWTAuthGuard."""
    now = datetime.now(UTC).replace(microsecond=0)
    ring = KeyRing(_PEPPER)
    issuer = LocalAccessTokenIssuer(
        ring,
        issuer="https://auth.example.com",
        audience="api",
        clock=lambda: now,
    )
    principal: Principal[Any] = Principal(
        subject="user-42",
        email="alice@example.com",
        tenant_id="tenant-acme",
        roles=frozenset({"editor", "admin"}),
        scopes=frozenset({"read", "write"}),
        claims={"se": 3},
    )

    issued = await issuer.issue(principal)
    assert isinstance(issued, LocalAccessToken)
    claims = issuer.verify_token(issued.access_token, now=now)
    assert claims is not None
    assert claims["sub"] == "user-42"
    assert claims["se"] == 3
    assert claims["tenant_id"] == "tenant-acme"
    assert claims["email"] == "alice@example.com"
    assert claims["roles"] == ["admin", "editor"]
    assert claims["scope"] == "read write"

    guard = JWTAuthGuard(
        _PEPPER,
        issuer="https://auth.example.com",
        audience="api",
        require_jti=True,
    )
    authenticated = guard.verify_token(issued.access_token)
    hydrated = Principal.from_jwt(authenticated)
    assert hydrated.subject == "user-42"
    assert hydrated.tenant_id == "tenant-acme"
    assert hydrated.email == "alice@example.com"
    assert hydrated.roles == frozenset({"admin", "editor"})
    assert hydrated.scopes == frozenset({"read", "write"})

    narrowed = await issuer.issue(
        principal,
        security_epoch=7,
        scopes=frozenset({"admin"}),
    )
    assert isinstance(narrowed, LocalAccessToken)
    narrowed_claims = issuer.verify_token(narrowed.access_token, now=now)
    assert narrowed_claims is not None
    assert narrowed_claims["se"] == 7
    assert narrowed_claims["scope"] == "admin"


@pytest.mark.parametrize(
    "principal",
    [
        Principal.anonymous(),
        Principal(subject="   "),
        Principal(subject="bad subject"),
    ],
)
async def test_local_access_token_issuer_rejects_anonymous_or_invalid_principal(
    principal: Principal[Any],
) -> None:
    """Anonymous or whitespace-subject Principals return InvalidCredentials without signing."""
    issuer = LocalAccessTokenIssuer(
        KeyRing(_PEPPER),
        issuer="https://auth.example.com",
        audience="api",
        clock=lambda: _BASE_TIME,
    )
    result = await issuer.issue(principal)
    assert isinstance(result, InvalidCredentials)


async def test_local_access_token_issuer_issue_claims_and_jwt_guard_roundtrip() -> None:
    """issue_claims mints HS256 JWTs with explicit claims, merged traits, and JWTAuthGuard compatibility."""
    now = datetime.now(UTC).replace(microsecond=0)
    issuer = LocalAccessTokenIssuer(
        KeyRing(_PEPPER),
        issuer="https://auth.example.com",
        audience="api",
        clock=lambda: now,
    )
    evidence = AuthenticationEvidence(
        mechanism="passkey",
        slot="primary",
        authenticated_at=now - timedelta(seconds=10),
        methods=frozenset({"webauthn"}),
        traits=frozenset({AssuranceTrait.USER_VERIFIED}),
        amr=("pwd",),
    )

    issued = await issuer.issue_claims(
        subject="user-99",
        security_epoch=4,
        tenant_id="tenant-globex",
        scopes=frozenset({"billing:read", "profile:read"}),
        amr=("hwk", "uv"),
        traits=frozenset({AssuranceTrait.PHISHING_RESISTANT}),
        evidence=evidence,
        extra_claims={"email": "bob@example.com", "roles": ["owner"], "plan": "enterprise"},
    )
    assert isinstance(issued, LocalAccessToken)
    claims = issuer.verify_token(issued.access_token, now=now)
    assert claims is not None
    assert claims["sub"] == "user-99"
    assert claims["se"] == 4
    assert claims["tenant_id"] == "tenant-globex"
    assert claims["scope"] == "billing:read profile:read"
    assert claims["amr"] == ["hwk", "uv"]
    assert claims["security_traits"] == [
        AssuranceTrait.PHISHING_RESISTANT.value,
        AssuranceTrait.USER_VERIFIED.value,
    ]
    assert claims["email"] == "bob@example.com"
    assert claims["roles"] == ["owner"]
    assert claims["plan"] == "enterprise"

    guard = JWTAuthGuard(_PEPPER, issuer="https://auth.example.com", audience="api", require_jti=True)
    hydrated = Principal.from_jwt(guard.verify_token(issued.access_token))
    assert hydrated.subject == "user-99"
    assert hydrated.tenant_id == "tenant-globex"
    assert hydrated.email == "bob@example.com"
    assert hydrated.roles == frozenset({"owner"})
    assert hydrated.scopes == frozenset({"billing:read", "profile:read"})


@pytest.mark.parametrize(
    "kwargs",
    [
        {"subject": ""},
        {"subject": "   "},
        {"subject": "user 1"},
        {"subject": "user-1", "security_epoch": -1},
        {"subject": "user-1", "security_epoch": 9_223_372_036_854_775_808},
        {"subject": "user-1", "security_epoch": True},
        {"subject": "user-1", "tenant_id": ""},
        {"subject": "user-1", "tenant_id": "   "},
        {"subject": "user-1", "tenant_id": "tenant 1"},
        {"subject": "user-1", "amr": "hwk"},
        {"subject": "user-1", "amr": ("",)},
        {"subject": "user-1", "extra_claims": {"iss": "evil"}},
        {"subject": "user-1", "extra_claims": {"aud": "other"}},
        {"subject": "user-1", "extra_claims": {"sub": "other"}},
        {"subject": "user-1", "extra_claims": {"client_id": "other"}},
        {"subject": "user-1", "extra_claims": {"jti": "forged"}},
        {"subject": "user-1", "extra_claims": {"iat": 0}},
        {"subject": "user-1", "extra_claims": {"exp": 0}},
        {"subject": "user-1", "extra_claims": {"se": 99}},
        {"subject": "user-1", "extra_claims": {"scope": "admin"}},
        {"subject": "user-1", "extra_claims": {"tenant_id": "other"}},
        {"subject": "user-1", "extra_claims": {"auth_time": 0}},
        {"subject": "user-1", "extra_claims": {"amr": ["hwk"]}},
        {"subject": "user-1", "extra_claims": {"security_traits": ["phishing_resistant"]}},
    ],
)
async def test_local_access_token_issuer_issue_claims_rejects_invalid_and_reserved(
    kwargs: dict[str, Any],
) -> None:
    """issue_claims raises ValueError on invalid claim inputs or reserved claim overrides."""
    issuer = LocalAccessTokenIssuer(
        KeyRing(_PEPPER),
        issuer="https://auth.example.com",
        audience="api",
        clock=lambda: _BASE_TIME,
    )
    with pytest.raises(ValueError):
        await issuer.issue_claims(**kwargs)


async def test_local_bearer_identity_resolver_propagates_tenant_id() -> None:
    """LocalBearerIdentityResolver propagates tenant_id from verified claims onto Principal."""
    clock = _MutableClock()
    store = MemoryAccountStore()
    hasher = _fast_scrypt(n=1024)
    account = store.add_account(
        identifier="tenant-user@example.com",
        password_hash=hasher.hash("strong-password-1234"),
        display_name="Tenant User",
        verified=True,
        security_epoch=2,
    )
    issuer = LocalAccessTokenIssuer(
        KeyRing(_PEPPER),
        issuer="https://auth.example.com",
        audience="api",
        clock=clock,
    )
    resolver = LocalBearerIdentityResolver(issuer, store, epoch_store=store, clock=clock)

    token_with_tenant = await issuer.issue_claims(
        subject=account.account_id,
        security_epoch=2,
        tenant_id="tenant-north",
        scopes=frozenset({"read"}),
    )
    assert isinstance(token_with_tenant, LocalAccessToken)
    resolved = await resolver.resolve(token_with_tenant.access_token)
    assert isinstance(resolved, Authenticated)
    assert resolved.principal.subject == account.account_id
    assert resolved.principal.tenant_id == "tenant-north"
    assert resolved.principal.scopes == frozenset({"read"})

    token_without_tenant = await issuer.issue(account, security_epoch=2)
    assert isinstance(token_without_tenant, LocalAccessToken)
    resolved_plain = await resolver.resolve(token_without_tenant.access_token)
    assert isinstance(resolved_plain, Authenticated)
    assert resolved_plain.principal.tenant_id is None


async def test_local_bearer_identity_resolver_skips_duplicate_epoch_rtt_when_same_store() -> None:
    """LocalBearerIdentityResolver skips current_epoch when epoch_store is accounts, but calls separate stores."""
    clock = _MutableClock()

    class _SpyAccountStore(MemoryAccountStore):
        def __init__(self) -> None:
            super().__init__()
            self.epoch_calls = 0

        async def current_epoch(self, subject: str) -> int:
            self.epoch_calls += 1
            return await super().current_epoch(subject)

    class _SeparateEpochStore:
        def __init__(self, epoch: int, *, fail: bool = False) -> None:
            self.epoch = epoch
            self.fail = fail
            self.calls = 0

        async def current_epoch(self, subject: str) -> int:
            _ = subject
            self.calls += 1
            if self.fail:
                raise RuntimeError("epoch store down")
            return self.epoch

        async def bump_epoch(self, subject: str) -> int:
            _ = subject
            self.epoch += 1
            return self.epoch

    store = _SpyAccountStore()
    hasher = _fast_scrypt(n=1024)
    account = store.add_account(
        identifier="single-rtt@example.com",
        password_hash=hasher.hash("strong-password-1234"),
        verified=True,
        security_epoch=3,
    )
    issuer = LocalAccessTokenIssuer(KeyRing(_PEPPER), issuer="https://auth.example.com", audience="api", clock=clock)
    token = await issuer.issue(account)
    assert isinstance(token, LocalAccessToken)

    same_store_resolver = LocalBearerIdentityResolver(issuer, store, clock=clock)
    resolved = await same_store_resolver.resolve(token.access_token)
    assert isinstance(resolved, Authenticated)
    assert store.epoch_calls == 0

    explicit_same_resolver = LocalBearerIdentityResolver(issuer, store, epoch_store=store, clock=clock)
    assert isinstance(await explicit_same_resolver.resolve(token.access_token), Authenticated)
    assert store.epoch_calls == 0

    separate_store = _SeparateEpochStore(3)
    separate_resolver = LocalBearerIdentityResolver(issuer, store, epoch_store=separate_store, clock=clock)
    assert isinstance(await separate_resolver.resolve(token.access_token), Authenticated)
    assert separate_store.calls == 1

    failing_epoch_store = _SeparateEpochStore(3, fail=True)
    failing_resolver = LocalBearerIdentityResolver(issuer, store, epoch_store=failing_epoch_store, clock=clock)
    assert isinstance(await failing_resolver.resolve(token.access_token), VerificationUnavailable)
    assert failing_epoch_store.calls == 1


async def test_indexed_mfa_stores_and_bounded_challenge_expiration() -> None:
    """MemoryMFAStore and MemoryMFALoginChallengeStore index lookups in O(1) and prune expired entries."""
    clock = _MutableClock()
    mfa_store = MemoryMFAStore(max_enrollments=50)
    protector = AESGCMSecretProtector(SecretProtectorKey(key_version="v1", key=_PEPPER))
    policy = TOTPPolicy()
    now = clock()
    event = SecurityEvent(
        event_id="evt-mfa-index",
        occurred_at=now,
        operation="mfa.totp.enroll",
        outcome="activated",
        account_id="acc-0",
        mechanism="totp",
    )

    for idx in range(100):
        enrollment = PendingTOTPEnrollment(
            enrollment_id=f"exp-{idx}",
            method_id=f"m-exp-{idx}",
            account_id=f"acc-{idx}",
            protected_secret=protector.protect(b"JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP", associated_data=b"aad"),
            policy=policy,
            created_at=now,
            expires_at=now + timedelta(minutes=1),
        )
        await mfa_store.create_totp_enrollment(enrollment)
    assert len(mfa_store._enrollments) <= 50

    clock.advance(timedelta(minutes=2))
    later = clock()
    for idx in range(1000):
        account_id = f"acc-{idx}"
        enrollment = PendingTOTPEnrollment(
            enrollment_id=f"enr-{idx}",
            method_id=f"m-{idx}",
            account_id=account_id,
            protected_secret=protector.protect(b"JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP", associated_data=b"aad"),
            policy=policy,
            created_at=later,
            expires_at=later + timedelta(minutes=5),
        )
        await mfa_store.create_totp_enrollment(enrollment)
        method = await mfa_store.activate_totp(
            account_id,
            f"enr-{idx}",
            accepted_counter=1,
            login_method=LoginMethod(method_id=f"m-{idx}", kind="totp", created_at=later),
            event=event,
            now=later,
        )
        assert method is not None

    assert len(mfa_store._enrollments) == 0
    listed = await mfa_store.list_totp_methods("acc-500")
    assert len(listed) == 1
    assert listed[0].method_id == "m-500"
    assert await mfa_store.remove_totp_method("acc-500", "m-500", now=later, event=event) is True
    assert await mfa_store.list_totp_methods("acc-500") == ()

    challenge_store = MemoryMFALoginChallengeStore(max_challenges=1000)
    digests: list[bytes] = []
    for idx in range(1000):
        digest = hashlib.sha256(f"challenge-{idx}".encode()).digest()
        digests.append(digest)
        await challenge_store.put(
            MFALoginChallenge(
                challenge_digest=digest,
                account_id=f"acc-{idx}",
                security_epoch=0,
                client_key=None,
                issued_at=later,
                expires_at=later + timedelta(minutes=2),
            )
        )
    consumed = await challenge_store.consume(digests[500], account_id="acc-500", security_epoch=0, now=later)
    assert consumed is not None
    assert consumed.account_id == "acc-500"
    assert await challenge_store.consume(digests[500], account_id="acc-500", security_epoch=0, now=later) is None

    clock.advance(timedelta(minutes=3))
    expired_now = clock()
    fresh_digest = hashlib.sha256(b"fresh-challenge").digest()
    await challenge_store.put(
        MFALoginChallenge(
            challenge_digest=fresh_digest,
            account_id="acc-fresh",
            security_epoch=0,
            client_key=None,
            issued_at=expired_now,
            expires_at=expired_now + timedelta(minutes=5),
        )
    )
    assert len(challenge_store._challenges) == 1


async def test_buffered_api_key_usage_flush_concurrency_failure_and_observe_race() -> None:
    """BufferedAPIKeyUsage.flush serializes concurrent flushes, retains failures, and keeps newer observations."""
    t0 = _BASE_TIME
    t1 = t0 + timedelta(seconds=10)
    gate = asyncio.Event()
    entered = asyncio.Event()
    recorded: list[tuple[str, datetime]] = []
    fail_once = True

    class _ControlledSink:
        async def record(self, *, key_id: str, used_at: datetime) -> None:
            nonlocal fail_once
            entered.set()
            await gate.wait()
            if fail_once:
                fail_once = False
                raise RuntimeError("transient sink failure")
            recorded.append((key_id, used_at))

    usage = BufferedAPIKeyUsage(_ControlledSink(), interval=timedelta(minutes=1), capacity=16)
    usage.observe("k-race", t0)

    first_flush = asyncio.create_task(usage.flush(force=True))
    second_flush = asyncio.create_task(usage.flush(force=True))
    await entered.wait()
    gate.set()
    results = await asyncio.gather(first_flush, second_flush)
    assert list(results) == [0, 1]
    assert recorded == [("k-race", t0)]
    assert usage.pending_count == 0

    recorded.clear()
    gate.clear()
    entered.clear()
    usage.observe("k-newer", t0)
    in_flight = asyncio.create_task(usage.flush(force=True))
    await entered.wait()
    usage.observe("k-newer", t1)
    gate.set()
    assert await in_flight == 1
    assert recorded == [("k-newer", t0)]
    assert usage.pending_count == 1
    assert await usage.flush(force=True) == 1
    assert recorded == [("k-newer", t0), ("k-newer", t1)]
    assert usage.pending_count == 0


def test_buffered_api_key_usage_serializes_cross_loop_flush() -> None:
    """BufferedAPIKeyUsage serializes concurrent flush() calls running on separate event loops."""
    t0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    recorded: list[tuple[str, datetime]] = []
    entered = threading.Event()
    release = threading.Event()
    second_started = threading.Event()

    class _CrossLoopSink:
        async def record(self, *, key_id: str, used_at: datetime) -> None:
            entered.set()
            await asyncio.to_thread(release.wait, 5.0)
            recorded.append((key_id, used_at))

    usage = BufferedAPIKeyUsage(_CrossLoopSink(), interval=timedelta(minutes=1), capacity=16)
    usage.observe("k-cross", t0)
    results: dict[str, int] = {}

    def _run_first() -> None:
        results["first"] = asyncio.run(usage.flush(force=True))

    def _run_second() -> None:
        async def _wait_and_flush() -> int:
            task = asyncio.create_task(usage.flush(force=True))
            await wait_all_tasks_blocked()
            second_started.set()
            return await task

        results["second"] = asyncio.run(_wait_and_flush())

    th1 = threading.Thread(target=_run_first)
    th2 = threading.Thread(target=_run_second)
    th2_started = False
    th1.start()
    try:
        assert entered.wait(timeout=5.0)
        th2.start()
        th2_started = True
        assert second_started.wait(timeout=5.0)
    finally:
        release.set()
        th1.join(timeout=5.0)
        if th2_started:
            th2.join(timeout=5.0)
    assert not th1.is_alive()
    assert not th2.is_alive()
    assert results == {"first": 1, "second": 0}
    assert recorded == [("k-cross", t0)]
    assert usage.pending_count == 0


async def test_memory_mfa_login_challenge_store_compacts_expiry_heap_under_churn() -> None:
    """MemoryMFALoginChallengeStore bounds its expiry heap as live challenges are repeatedly consumed."""
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    store = MemoryMFALoginChallengeStore(max_challenges=1000)
    anchor_digest = hashlib.sha256(b"anchor").digest()
    await store.put(
        MFALoginChallenge(
            challenge_digest=anchor_digest,
            account_id="acct-1",
            security_epoch=0,
            client_key=None,
            issued_at=now,
            expires_at=now + timedelta(minutes=10),
        )
    )
    for idx in range(300):
        digest = hashlib.sha256(f"c-{idx}".encode()).digest()
        await store.put(
            MFALoginChallenge(
                challenge_digest=digest,
                account_id="acct-1",
                security_epoch=0,
                client_key=None,
                issued_at=now,
                expires_at=now + timedelta(minutes=1, seconds=idx),
            )
        )
        consumed = await store.consume(digest, account_id="acct-1", security_epoch=0, now=now)
        assert consumed is not None
        assert len(store._expiry_heap) <= 2 * len(store._challenges) + 64

    assert await store.consume(anchor_digest, account_id="acct-1", security_epoch=0, now=now) is not None
    assert len(store._expiry_heap) == 0
