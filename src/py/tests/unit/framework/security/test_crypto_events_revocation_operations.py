"""Unit tests for security crypto, events, revocation, rate-limit operations, and step-up primitives."""

import logging
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from cryptography.exceptions import InvalidTag
from litestar_security.accounts import operations as litestar_operations
from sqlspec.adapters.aiosqlite import AiosqliteConfig

from vertebra.framework.security import crypto as crypto_mod
from vertebra.framework.security.crypto import (
    AESGCMSecretProtector,
    KeyRing,
    ProtectedSecret,
    SecretProtector,
    SecretProtectorKey,
    hkdf_sha256,
)
from vertebra.framework.security.events import (
    MemorySecurityEventSink,
    NoOpSecurityEventSink,
    SecurityEvent,
    SecurityEventSink,
    emit_security_event,
)
from vertebra.framework.security.operations import (
    DEFAULT_RATE_LIMIT_POLICIES,
    LOGIN,
    LOGIN_MFA,
    MFA_RECOVERY_CONSUME,
    MFA_RECOVERY_REPLACE,
    MFA_TOTP_ENROLL,
    MFA_TOTP_REMOVE,
    MFA_TOTP_VERIFY,
    PASSKEY_ASSERT,
    PASSKEY_AUTH_OPTIONS,
    PASSKEY_REGISTER_OPTIONS,
    PASSKEY_REGISTER_VERIFY,
    PASSKEY_REMOVE,
    PASSWORD_RESET,
    PASSWORD_VERIFY,
    RATE_LIMITED_OPERATIONS,
    RECOVERY,
    REFRESH_ROTATE,
    REGISTRATION,
    VERIFICATION_CONSUME,
    VERIFICATION_RESEND,
    FixedWindowOperationRateLimiter,
    OperationRateLimiter,
    OperationRateLimitGuard,
    RateLimitAttempt,
    RateLimitDecision,
    RateLimited,
    RateLimitPolicy,
    RateLimitUnavailable,
    UnlimitedRateLimiter,
)
from vertebra.framework.security.revocation import (
    AccessTokenRevocationStore,
    KVAccessTokenRevocationStore,
    MemoryAccessTokenRevocationStore,
    MemorySecurityEpochStore,
    RevocationUnavailable,
    SecurityEpochStore,
    SQLSpecAccessTokenRevocationStore,
)
from vertebra.framework.security.sessions import (
    AuthSession,
    KVSessionStore,
    MemorySessionStore,
    SessionAuthMechanism,
    SessionBindingConfig,
    SQLSpecSessionStore,
)
from vertebra.framework.security.step_up import (
    MAX_STEP_UP_TTL,
    MemoryStepUpStore,
    StepUpCredential,
    StepUpGrantState,
    StepUpService,
    StepUpStore,
)
from vertebra.framework.stores import MemoryStore
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.serializers import encode_json_bytes
from vertebra.utils.validation import FrozenDict


class _MutableClock:
    """Deterministic UTC test clock supporting manual advancement."""

    def __init__(self, current: datetime) -> None:
        self.current = current

    def __call__(self) -> datetime:
        return self.current

    def advance(self, delta: timedelta) -> None:
        self.current = self.current + delta


class _FailingKVStore:
    """KeyValueStoreProtocol test double that raises on every operation."""

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        _ = (key, renew_for)
        raise ConnectionError("backend offline")

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        _ = (key, value, expires_in)
        raise ConnectionError("backend offline")

    async def delete(self, key: str) -> None:
        _ = key
        raise ConnectionError("backend offline")

    async def delete_all(self) -> None:
        raise ConnectionError("backend offline")

    async def exists(self, key: str) -> bool:
        _ = key
        raise ConnectionError("backend offline")

    async def expires_in(self, key: str) -> int | None:
        _ = key
        raise ConnectionError("backend offline")


class _FailingEventSink:
    """SecurityEventSink test double raising on emit to verify fail-safe isolation."""

    async def emit(self, event: SecurityEvent) -> None:
        _ = event
        raise RuntimeError("audit sink unreachable")


class _RecordingLimiter:
    """OperationRateLimiter test double recording received attempts."""

    def __init__(self, decision: RateLimitDecision) -> None:
        self.decision = decision
        self.attempts: list[RateLimitAttempt] = []

    async def acquire(self, request: RateLimitAttempt) -> RateLimitDecision:
        self.attempts.append(request)
        return self.decision


def test_hkdf_sha256_rfc_5869_vectors() -> None:
    """Verify RFC 5869 Appendix A test cases 1, 2, and 3 for HKDF-SHA256."""
    okm_1 = hkdf_sha256(
        bytes.fromhex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b"),
        salt=bytes.fromhex("000102030405060708090a0b0c"),
        info=bytes.fromhex("f0f1f2f3f4f5f6f7f8f9"),
        length=42,
    )
    assert okm_1 == bytes.fromhex(
        "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865"
    )

    okm_2 = hkdf_sha256(
        bytes(range(0x50)),
        salt=bytes(range(0x60, 0xB0)),
        info=bytes(range(0xB0, 0x100)),
        length=82,
    )
    assert okm_2 == bytes.fromhex(
        "b11e398dc80327a1c8e7f78c596a49344f012eda2d4efad8a050cc4c19afa97c"
        "59045a99cac7827271cb41c65e590e09da3275600c2f09b8367793a9aca3db71"
        "cc30c58179ec3e87c14c01d5c1f3434f1d87"
    )

    okm_3 = hkdf_sha256(
        bytes.fromhex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b"),
        salt=b"",
        info=b"",
        length=42,
    )
    assert okm_3 == bytes.fromhex(
        "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d9d201395faa4b61a96c8"
    )

    with pytest.raises(ValueError, match="length"):
        hkdf_sha256(b"key", info=b"ctx", length=0)
    with pytest.raises(ValueError, match="length"):
        hkdf_sha256(b"key", info=b"ctx", length=255 * 32 + 1)
    with pytest.raises(ValueError, match="length"):
        hkdf_sha256(b"key", info=b"ctx", length=True)


def test_keyring_domain_separation_rotation_and_redaction() -> None:
    """Verify KeyRing validation, HKDF domain separation, fallback verification, and repr redaction."""
    old_secret = b"o" * 32
    new_secret = b"n" * 32
    old_ring = KeyRing(old_secret)
    rotated_ring = KeyRing(new_secret, (old_secret,))

    assert repr(rotated_ring) == "KeyRing(primary=<redacted>, fallbacks=1)"
    assert new_secret.decode("ascii") not in repr(rotated_ring)
    assert old_secret.decode("ascii") not in repr(rotated_ring)

    old_sig = old_ring.sign(b"session-payload")
    new_sig = rotated_ring.sign(b"session-payload")
    assert rotated_ring.verify(b"session-payload", new_sig) is True
    assert rotated_ring.verify(b"session-payload", old_sig) is True
    assert rotated_ring.needs_rotation(b"session-payload", old_sig) is True
    assert rotated_ring.needs_rotation(b"session-payload", new_sig) is False
    assert rotated_ring.verify(b"tampered-payload", new_sig) is False
    assert rotated_ring.verify(b"session-payload", "") is False

    session_ring = rotated_ring.derive(b"vertebra:sessions:v1")
    csrf_ring = rotated_ring.derive(b"vertebra:csrf:v1")
    assert session_ring.primary != csrf_ring.primary
    assert session_ring.primary != rotated_ring.primary
    assert len(session_ring.fallback_keys) == 1
    assert session_ring.fallback_keys[0] != csrf_ring.fallback_keys[0]

    with pytest.raises(ImproperConfigurationError):
        KeyRing(b"too-short")
    with pytest.raises(ImproperConfigurationError):
        KeyRing(new_secret, (b"short",))
    with pytest.raises(ImproperConfigurationError):
        KeyRing(new_secret, min_length=0)


def test_aes_gcm_secret_protector_roundtrip_rotation_and_aad_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AESGCMSecretProtector encrypt/decrypt, rotation, AAD tamper rejection, and missing dependency error."""
    key_v1 = SecretProtectorKey(key_version="v1", key=b"1" * 32)
    key_v2 = SecretProtectorKey(key_version="v2", key=b"2" * 32)
    assert "<redacted>" in repr(key_v1)
    assert "1111" not in repr(key_v1)

    protector_v1 = AESGCMSecretProtector(key_v1)
    assert isinstance(protector_v1, SecretProtector)
    assert protector_v1.active_key_version == "v1"
    assert "v1" in repr(protector_v1)

    aad = b"acct-42\x00totp\x00mfa"
    envelope_v1 = protector_v1.protect(b"JBSWY3DPEHPK3PXP", associated_data=aad)
    assert envelope_v1.key_version == "v1"
    assert len(envelope_v1.nonce) == 12
    assert "<redacted>" in repr(envelope_v1)
    assert protector_v1.unprotect(envelope_v1, associated_data=aad) == b"JBSWY3DPEHPK3PXP"
    assert protector_v1.needs_rotation(envelope_v1) is False

    protector_v2 = AESGCMSecretProtector(key_v2, retained_keys=(key_v1,))
    assert protector_v2.needs_rotation(envelope_v1) is True
    assert protector_v2.unprotect(envelope_v1, associated_data=aad) == b"JBSWY3DPEHPK3PXP"

    envelope_v2 = protector_v2.protect(b"JBSWY3DPEHPK3PXP", associated_data=aad)
    assert envelope_v2.key_version == "v2"
    assert protector_v2.needs_rotation(envelope_v2) is False
    assert protector_v2.unprotect(envelope_v2, associated_data=aad) == b"JBSWY3DPEHPK3PXP"

    with pytest.raises(InvalidTag):
        protector_v2.unprotect(envelope_v2, associated_data=b"acct-99\x00totp\x00mfa")

    tampered = ProtectedSecret(
        key_version=envelope_v2.key_version,
        nonce=envelope_v2.nonce,
        ciphertext=bytes([envelope_v2.ciphertext[0] ^ 0xFF]) + envelope_v2.ciphertext[1:],
    )
    with pytest.raises(InvalidTag):
        protector_v2.unprotect(tampered, associated_data=aad)

    with pytest.raises(ValueError, match="Unknown"):
        protector_v1.unprotect(envelope_v2, associated_data=aad)

    with pytest.raises(ImproperConfigurationError):
        SecretProtectorKey(key_version="bad", key=b"short")
    with pytest.raises(ImproperConfigurationError):
        AESGCMSecretProtector(key_v1, retained_keys=(key_v1,))

    def _missing_cryptography(*_args: Any, **_kwargs: Any) -> Any:
        raise MissingDependencyError("cryptography", install_package="cryptography")

    monkeypatch.setattr(crypto_mod, "ensure_module", _missing_cryptography)
    with pytest.raises(MissingDependencyError) as exc_info:
        AESGCMSecretProtector(key_v1)
    assert exc_info.value.package == "cryptography"
    assert exc_info.value.install_package == "cryptography"


async def test_security_events_immutability_and_failsafe_emission(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify SecurityEvent validation, FrozenDict immutability, sinks, and fail-safe emit_security_event."""
    offset_tz = timezone(timedelta(hours=2))
    event = SecurityEvent(
        event_id="evt-1",
        occurred_at=datetime(2026, 6, 1, 14, 0, tzinfo=offset_tz),
        operation=LOGIN,
        outcome="verified",
        account_id="acct-1",
        principal_id="user-1",
        mechanism="password",
        correlation=FrozenDict({"request_id": "req-1"}),
    )
    assert event.occurred_at == datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    assert isinstance(event.correlation, FrozenDict)
    with pytest.raises(TypeError):
        event.correlation["injected"] = "bad"

    with pytest.raises(ValueError, match="timezone-aware"):
        SecurityEvent(
            event_id="evt-naive",
            occurred_at=datetime(2026, 6, 1, 12, 0),
            operation=LOGIN,
            outcome="verified",
        )

    noop = NoOpSecurityEventSink()
    memory = MemorySecurityEventSink(max_events=2)
    assert isinstance(noop, SecurityEventSink)
    assert isinstance(memory, SecurityEventSink)

    await emit_security_event(None, event)
    await emit_security_event(noop, event)
    await emit_security_event(memory, event)
    assert len(memory) == 1
    assert memory.events == (event,)

    with caplog.at_level(logging.ERROR):
        await emit_security_event(_FailingEventSink(), event)
    assert any("Security event sink failed" in record.getMessage() for record in caplog.records)


async def test_revocation_stores_and_security_epoch_store() -> None:
    """Verify memory and KV revocation stores (including fail-closed outage) and security epoch increments."""
    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    mem_store = MemoryAccessTokenRevocationStore(clock=clock)
    assert isinstance(mem_store, AccessTokenRevocationStore)

    assert await mem_store.is_access_token_revoked("jti-1", subject="user-1") is False
    await mem_store.revoke("jti-1", subject="user-1", expires_at=clock.current + timedelta(minutes=5))
    assert await mem_store.is_access_token_revoked("jti-1", subject="user-1") is True
    assert await mem_store.is_access_token_revoked("jti-1", subject="user-2") is False

    clock.advance(timedelta(minutes=6))
    assert await mem_store.is_access_token_revoked("jti-1", subject="user-1") is False
    assert len(mem_store) == 0

    await mem_store.revoke("jti-2", subject="user-1", expires_at=clock.current + timedelta(seconds=30))
    clock.advance(timedelta(seconds=31))
    assert await mem_store.purge_expired() == 1

    kv_backend = MemoryStore()
    kv_revocation = KVAccessTokenRevocationStore(kv_backend, clock=clock)
    assert isinstance(kv_revocation, AccessTokenRevocationStore)
    assert await kv_revocation.is_access_token_revoked("jti-kv", subject="user-9") is False
    await kv_revocation.revoke("jti-kv", subject="user-9", expires_at=clock.current + timedelta(minutes=10))
    assert await kv_revocation.is_access_token_revoked("jti-kv", subject="user-9") is True
    assert await kv_revocation.is_access_token_revoked("jti-kv", subject="other") is False

    failing_revocation = KVAccessTokenRevocationStore(_FailingKVStore(), clock=clock)
    outage_result = await failing_revocation.is_access_token_revoked("jti-kv", subject="user-9")
    assert isinstance(outage_result, RevocationUnavailable)
    assert outage_result.code == "verification_unavailable"

    epochs = MemorySecurityEpochStore({"user-1": 2})
    assert isinstance(epochs, SecurityEpochStore)
    assert await epochs.current_epoch("user-1") == 2
    assert await epochs.current_epoch("user-new") == 0
    assert await epochs.bump_epoch("user-1") == 3
    assert await epochs.current_epoch("user-1") == 3
    assert await epochs.bump_epoch("user-new") == 1


async def test_operation_constants_parity_and_dual_bucket_rate_limit_guard() -> None:
    """Verify exact 19-operation litestar-security 0.10.0 parity, dual-bucket limits, peppering, and fail-closed."""
    expected_constants = {
        "LOGIN": LOGIN,
        "LOGIN_MFA": LOGIN_MFA,
        "REGISTRATION": REGISTRATION,
        "RECOVERY": RECOVERY,
        "PASSWORD_RESET": PASSWORD_RESET,
        "PASSWORD_VERIFY": PASSWORD_VERIFY,
        "VERIFICATION_RESEND": VERIFICATION_RESEND,
        "VERIFICATION_CONSUME": VERIFICATION_CONSUME,
        "REFRESH_ROTATE": REFRESH_ROTATE,
        "MFA_TOTP_ENROLL": MFA_TOTP_ENROLL,
        "MFA_TOTP_VERIFY": MFA_TOTP_VERIFY,
        "MFA_TOTP_REMOVE": MFA_TOTP_REMOVE,
        "MFA_RECOVERY_CONSUME": MFA_RECOVERY_CONSUME,
        "MFA_RECOVERY_REPLACE": MFA_RECOVERY_REPLACE,
        "PASSKEY_REGISTER_OPTIONS": PASSKEY_REGISTER_OPTIONS,
        "PASSKEY_REGISTER_VERIFY": PASSKEY_REGISTER_VERIFY,
        "PASSKEY_AUTH_OPTIONS": PASSKEY_AUTH_OPTIONS,
        "PASSKEY_ASSERT": PASSKEY_ASSERT,
        "PASSKEY_REMOVE": PASSKEY_REMOVE,
    }
    assert len(expected_constants) == 19
    for name, value in expected_constants.items():
        assert value == getattr(litestar_operations, name)
    assert RATE_LIMITED_OPERATIONS == litestar_operations.RATE_LIMITED_OPERATIONS
    assert set(DEFAULT_RATE_LIMIT_POLICIES.keys()) == RATE_LIMITED_OPERATIONS

    pepper = b"p" * 32
    with pytest.raises(ImproperConfigurationError):
        OperationRateLimitGuard(UnlimitedRateLimiter(), pepper=b"too-short")

    unlimited = UnlimitedRateLimiter()
    assert isinstance(unlimited, OperationRateLimiter)
    unlimited_guard = OperationRateLimitGuard(unlimited, pepper=pepper)
    assert "<redacted>" in repr(unlimited_guard)
    assert await unlimited_guard.check(LOGIN, client_key="1.2.3.4", identifier="alice@example.com") is None

    recorder = _RecordingLimiter(RateLimitDecision(allowed=True))
    recording_guard = OperationRateLimitGuard(recorder, pepper=pepper)
    await recording_guard.check(LOGIN, client_key="10.0.0.1", identifier="alice@example.com")
    assert len(recorder.attempts) == 1
    recorded_attempt = recorder.attempts[0]
    assert recorded_attempt.client_key == "10.0.0.1"
    assert recorded_attempt.subject_digest is not None
    assert "alice@example.com" not in recorded_attempt.subject_digest
    assert recorded_attempt.subject_digest == recording_guard.subject_digest("alice@example.com")

    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    sink = MemorySecurityEventSink()
    limiter = FixedWindowOperationRateLimiter(
        MemoryStore(),
        policies={LOGIN: RateLimitPolicy(limit=2, window=timedelta(minutes=5))},
        clock=clock,
    )
    guard = OperationRateLimitGuard(limiter, pepper=pepper, events=sink, clock=clock)

    assert await guard.check(LOGIN, client_key="ip-1", identifier="alice@example.com") is None
    assert await guard.check(LOGIN, client_key="ip-2", identifier="alice@example.com") is None
    subject_denied = await guard.check(LOGIN, client_key="ip-3", identifier="alice@example.com")
    assert isinstance(subject_denied, RateLimited)
    assert subject_denied.code == "rate_limited"
    assert subject_denied.retry_after is not None and subject_denied.retry_after >= 1
    assert len(sink) == 1
    assert sink.events[0].operation == LOGIN
    assert sink.events[0].outcome == "rate_limited"

    assert await guard.check(LOGIN, client_key="ip-1", identifier="bob@example.com") is None
    client_denied = await guard.check(LOGIN, client_key="ip-1", identifier="carol@example.com")
    assert isinstance(client_denied, RateLimited)

    failing_limiter = FixedWindowOperationRateLimiter(_FailingKVStore(), clock=clock)
    failing_guard = OperationRateLimitGuard(failing_limiter, pepper=pepper, clock=clock)
    outage = await failing_guard.check(LOGIN, client_key="ip-1", identifier="alice@example.com")
    assert isinstance(outage, RateLimitUnavailable)
    assert outage.code == "verification_unavailable"


async def test_step_up_service_bindings_single_use_ttl_and_key_rotation() -> None:
    """Verify StepUpService enforces digest-only storage, single-use, purpose, epoch, transport, and 15m TTL."""
    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    store = MemoryStepUpStore(clock=clock)
    assert isinstance(store, StepUpStore)

    key_v1 = b"k" * 32
    key_v2 = b"m" * 32
    service = StepUpService(store, secret=key_v1, ttl=timedelta(minutes=5), clock=clock)

    cred = await service.issue(
        principal_id="user-42",
        security_epoch=3,
        purpose="billing.payout",
        transport_binding=b"session-id-abc",
        methods=frozenset({"totp"}),
        traits=frozenset({"phishing_resistant"}),
    )
    assert isinstance(cred, StepUpCredential)
    assert cred.purpose == "billing.payout"
    assert cred.expires_at == clock.current + timedelta(minutes=5)
    assert "<redacted>" in repr(cred)
    assert cred.token not in repr(cred)
    assert len(store) == 1

    assert (
        await service.verify(
            cred.token,
            principal_id="user-42",
            security_epoch=3,
            purpose="billing.refund",
            transport_binding=b"session-id-abc",
        )
        is None
    )
    assert (
        await service.verify(
            cred.token,
            principal_id="user-42",
            security_epoch=4,
            purpose="billing.payout",
            transport_binding=b"session-id-abc",
        )
        is None
    )
    assert (
        await service.verify(
            cred.token,
            principal_id="user-42",
            security_epoch=3,
            purpose="billing.payout",
            transport_binding=b"different-session",
        )
        is None
    )
    assert (
        await service.verify(
            cred.token,
            principal_id="user-99",
            security_epoch=3,
            purpose="billing.payout",
            transport_binding=b"session-id-abc",
        )
        is None
    )
    assert len(store) == 1

    rotated_service = StepUpService(store, secret=KeyRing(key_v2, (key_v1,)), ttl=timedelta(minutes=5), clock=clock)
    grant = await rotated_service.verify(
        cred.token,
        principal_id="user-42",
        security_epoch=3,
        purpose="billing.payout",
        transport_binding=b"session-id-abc",
    )
    assert isinstance(grant, StepUpGrantState)
    assert grant.principal_id == "user-42"
    assert grant.security_epoch == 3
    assert grant.purpose == "billing.payout"
    assert grant.methods == frozenset({"totp"})
    assert grant.evidence_traits() == frozenset({"phishing_resistant", "purpose:billing.payout"})
    assert "<redacted>" in repr(grant)
    assert len(store) == 0

    assert (
        await rotated_service.verify(
            cred.token,
            principal_id="user-42",
            security_epoch=3,
            purpose="billing.payout",
            transport_binding=b"session-id-abc",
        )
        is None
    )

    expiring_cred = await service.issue(
        principal_id="user-42",
        security_epoch=3,
        purpose="account.delete",
        transport_binding=b"session-id-xyz",
        ttl=MAX_STEP_UP_TTL,
    )
    clock.advance(MAX_STEP_UP_TTL + timedelta(seconds=1))
    assert (
        await service.verify(
            expiring_cred.token,
            principal_id="user-42",
            security_epoch=3,
            purpose="account.delete",
            transport_binding=b"session-id-xyz",
        )
        is None
    )

    with pytest.raises(ImproperConfigurationError):
        StepUpService(store, secret=key_v1, ttl=MAX_STEP_UP_TTL + timedelta(seconds=1))
    with pytest.raises(ValueError, match="15 minutes"):
        await service.issue(
            principal_id="user-42",
            security_epoch=3,
            purpose="account.delete",
            transport_binding=b"session-id-xyz",
            ttl=timedelta(minutes=16),
        )
    with pytest.raises(ValueError, match="stale"):
        await service.issue(
            principal_id="user-42",
            security_epoch=3,
            purpose="account.delete",
            transport_binding=b"session-id-xyz",
            authenticated_at=clock.current - timedelta(minutes=10),
        )


def test_keyring_non_ascii_signatures_return_false_without_type_error() -> None:
    """KeyRing.verify and needs_rotation handle untrusted non-ASCII inputs cleanly."""
    ring = KeyRing(b"a" * 32, (b"b" * 32,))
    for bad_sig in ("caf\u00e9", "\U0001f512" * 16, "deadbeef\u00e9", "\u2603"):
        assert ring.verify(b"payload", bad_sig) is False
        assert ring.needs_rotation(b"payload", bad_sig) is False

    with pytest.raises(ValueError, match="key_version"):
        ProtectedSecret(key_version="v1\x7f", ciphertext=b"abc", nonce=b"0" * 12)
    with pytest.raises(ImproperConfigurationError, match="key_version"):
        SecretProtectorKey(key_version="v1\x7f", key=b"1" * 32)


async def test_step_up_issue_preserves_factor_recency_and_bounds_expiry() -> None:
    """StepUpService.issue preserves authenticated_at and bounds expires_at to auth_utc + ttl."""
    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    store = MemoryStepUpStore(clock=clock)
    service = StepUpService(store, secret=b"s" * 32, ttl=timedelta(minutes=5), clock=clock)

    verified_three_minutes_ago = clock.current - timedelta(minutes=3)
    cred = await service.issue(
        principal_id="user-42",
        security_epoch=1,
        purpose="billing.payout",
        transport_binding=b"session-abc",
        authenticated_at=verified_three_minutes_ago,
    )
    expected_expiry = verified_three_minutes_ago + timedelta(minutes=5)
    assert cred.expires_at == expected_expiry

    clock.advance(timedelta(minutes=1, seconds=59))
    grant = await service.verify(
        cred.token,
        principal_id="user-42",
        security_epoch=1,
        purpose="billing.payout",
        transport_binding=b"session-abc",
    )
    assert grant is not None
    assert grant.authenticated_at == verified_three_minutes_ago
    assert grant.expires_at == expected_expiry

    second_auth_time = clock.current - timedelta(minutes=3)
    second_cred = await service.issue(
        principal_id="user-42",
        security_epoch=1,
        purpose="billing.payout",
        transport_binding=b"session-abc",
        authenticated_at=second_auth_time,
    )
    clock.advance(timedelta(minutes=2))
    assert (
        await service.verify(
            second_cred.token,
            principal_id="user-42",
            security_epoch=1,
            purpose="billing.payout",
            transport_binding=b"session-abc",
        )
        is None
    )

    with pytest.raises(ValueError, match="stale"):
        await service.issue(
            principal_id="user-42",
            security_epoch=1,
            purpose="billing.payout",
            transport_binding=b"session-abc",
            authenticated_at=clock.current - timedelta(minutes=5),
        )


class _RecordingKVStore:
    """MemoryStore wrapper recording set TTLs for account index verification."""

    def __init__(self) -> None:
        self._inner = MemoryStore()
        self.set_ttls: dict[str, list[int | timedelta | None]] = {}

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        return await self._inner.get(key, renew_for=renew_for)

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        self.set_ttls.setdefault(key, []).append(expires_in)
        await self._inner.set(key, value, expires_in=expires_in)

    async def delete(self, key: str) -> None:
        await self._inner.delete(key)

    async def delete_all(self) -> None:
        await self._inner.delete_all()

    async def exists(self, key: str) -> bool:
        return await self._inner.exists(key)

    async def expires_in(self, key: str) -> int | None:
        return await self._inner.expires_in(key)


async def test_kv_session_store_same_id_rebind_mixed_ttls_and_index_ttl_preservation() -> None:
    """KVSessionStore preserves same-ID rebind, mixed-TTL account index bounds, and legacy index compatibility."""
    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    backend = _RecordingKVStore()
    store = KVSessionStore(backend, clock=clock)

    long_session = AuthSession(
        session_id="sid-long",
        account_id="acct-1",
        security_epoch=1,
        created_at=clock.current,
        authenticated_at=clock.current,
        last_seen_at=clock.current,
        expires_at=clock.current + timedelta(days=30),
    )
    short_session = AuthSession(
        session_id="sid-short",
        account_id="acct-1",
        security_epoch=1,
        created_at=clock.current,
        authenticated_at=clock.current,
        last_seen_at=clock.current,
        expires_at=clock.current + timedelta(minutes=5),
    )
    await store.create(long_session)
    await store.create(short_session)

    account_key = store._account_key("acct-1")
    recorded_ttls = backend.set_ttls[account_key]
    assert len(recorded_ttls) == 2
    assert recorded_ttls[0] == 30 * 86400
    assert recorded_ttls[1] == 30 * 86400

    same_id_replacement = AuthSession(
        session_id="sid-long",
        account_id="acct-1",
        security_epoch=2,
        created_at=clock.current,
        authenticated_at=clock.current,
        last_seen_at=clock.current,
        expires_at=clock.current + timedelta(days=30),
    )
    rebound = await store.rebind("sid-long", same_id_replacement)
    assert rebound == same_id_replacement
    loaded = await store.get("sid-long")
    assert loaded == same_id_replacement

    assert await store.revoke("sid-short") is True
    after_revoke_ttl = backend.set_ttls[account_key][-1]
    assert after_revoke_ttl == 30 * 86400

    ephemeral_session = AuthSession(
        session_id="sid-ephemeral",
        account_id="acct-1",
        security_epoch=2,
        created_at=clock.current,
        authenticated_at=clock.current,
        last_seen_at=clock.current,
        expires_at=clock.current + timedelta(minutes=2),
    )
    await store.create(ephemeral_session)
    clock.advance(timedelta(minutes=3))
    remaining_sessions = await store.list_for_account("acct-1")
    assert [item.session_id for item in remaining_sessions] == ["sid-long"]
    after_prune_ttl = backend.set_ttls[account_key][-1]
    assert isinstance(after_prune_ttl, int)
    assert after_prune_ttl == 30 * 86400 - 180

    keep_short = AuthSession(
        session_id="sid-keep-short",
        account_id="acct-1",
        security_epoch=2,
        created_at=clock.current,
        authenticated_at=clock.current,
        last_seen_at=clock.current,
        expires_at=clock.current + timedelta(minutes=10),
    )
    await store.create(keep_short)
    assert await store.revoke_others("acct-1", "sid-keep-short") == 1
    after_revoke_others_ttl = backend.set_ttls[account_key][-1]
    assert after_revoke_others_ttl == 600

    assert await store.revoke("sid-keep-short") is True
    assert await backend.exists(account_key) is False

    legacy_session = AuthSession(
        session_id="sid-legacy",
        account_id="acct-legacy",
        security_epoch=1,
        created_at=clock.current,
        authenticated_at=clock.current,
        last_seen_at=clock.current,
        expires_at=clock.current + timedelta(hours=2),
    )
    await store.create(legacy_session)
    legacy_account_key = store._account_key("acct-legacy")
    await backend.set(legacy_account_key, encode_json_bytes(["sid-legacy"]), expires_in=7200)
    listed_legacy = await store.list_for_account("acct-legacy")
    assert listed_legacy == (legacy_session,)


def test_session_auth_mechanism_exposes_session_and_binding_cookie_metadata() -> None:
    """SessionAuthMechanism exposes both session and binding cookie names without breaking OpenAPI scheme."""
    binding = SessionBindingConfig(pepper=b"b" * 32, cookie_name="__Host-vtb-binding")
    mech_with_binding = SessionAuthMechanism(
        MemorySessionStore(),
        binding=binding,
        session_cookie="__Host-app-session",
    )
    assert mech_with_binding.session_cookie_name == "__Host-app-session"
    assert mech_with_binding.cookie_name == "__Host-app-session"
    assert mech_with_binding.binding_cookie_name == "__Host-vtb-binding"
    assert mech_with_binding.cookie_names == ("__Host-app-session", "__Host-vtb-binding")

    descriptor = mech_with_binding.as_mechanism()
    assert descriptor.security_scheme is not None
    assert descriptor.security_scheme["type"] == "apiKey"
    assert descriptor.security_scheme["in"] == "cookie"
    assert descriptor.security_scheme["name"] == "__Host-vtb-binding"
    assert descriptor.security_scheme["x-session-cookie"] == "__Host-app-session"

    mech_without_binding = SessionAuthMechanism(MemorySessionStore())
    assert mech_without_binding.session_cookie_name == "__Host-session"
    assert mech_without_binding.binding_cookie_name is None
    assert mech_without_binding.cookie_names == ("__Host-session",)
    plain_descriptor = mech_without_binding.as_mechanism()
    assert plain_descriptor.security_scheme is not None
    assert plain_descriptor.security_scheme["name"] == "__Host-session"
    assert "x-session-cookie" not in plain_descriptor.security_scheme


async def test_sqlspec_revocation_and_session_store_direct_table_and_purge(tmp_path: Any) -> None:
    """SQLSpecAccessTokenRevocationStore and SQLSpecSessionStore directly create tables and purge expired rows."""
    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    sqlite_cfg = AiosqliteConfig(connection_config={"database": str(tmp_path / "security_stores.db")})
    try:
        revocation = SQLSpecAccessTokenRevocationStore(sqlite_cfg, clock=clock)
        await revocation.create_table()
        await revocation.revoke("jti-1", subject="user-1", expires_at=clock.current + timedelta(minutes=5))
        assert await revocation.is_access_token_revoked("jti-1", subject="user-1") is True
        assert await revocation.purge_expired() == 0

        sessions = SQLSpecSessionStore(sqlite_cfg, clock=clock)
        await sessions.create_table()
        record = AuthSession(
            session_id="sqlspec-sid",
            account_id="acct-1",
            security_epoch=1,
            created_at=clock.current,
            authenticated_at=clock.current,
            last_seen_at=clock.current,
            expires_at=clock.current + timedelta(minutes=5),
        )
        await sessions.create(record)
        assert await sessions.get("sqlspec-sid") == record
        assert await sessions.purge_expired() == 0
    finally:
        await sqlite_cfg.close_pool()


@pytest.mark.parametrize("bad_char", ["\x00", "\n", "\x1f", "\x7f"])
async def test_uniform_control_char_rejection_across_security_primitives(bad_char: str) -> None:
    """Revocation, rate-limit operations, step-up, and session primitives reject ASCII control and DEL chars."""
    bad_value = f"abc{bad_char}def"
    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))

    mem_rev = MemoryAccessTokenRevocationStore(clock=clock)
    with pytest.raises(ValueError, match="control"):
        await mem_rev.revoke(bad_value, subject="user-1")
    with pytest.raises(ValueError, match="control"):
        await mem_rev.revoke("jti-1", subject=bad_value)
    assert await mem_rev.is_access_token_revoked(bad_value, subject="user-1") is False

    with pytest.raises(ImproperConfigurationError, match="control"):
        KVAccessTokenRevocationStore(MemoryStore(), key_prefix=bad_value)
    kv_rev = KVAccessTokenRevocationStore(MemoryStore(), clock=clock)
    with pytest.raises(ValueError, match="control"):
        await kv_rev.revoke(bad_value, subject="user-1")

    with pytest.raises(ImproperConfigurationError, match="control"):
        MemorySecurityEpochStore({bad_value: 1})
    epochs = MemorySecurityEpochStore()
    with pytest.raises(ValueError, match="control"):
        await epochs.bump_epoch(bad_value)

    with pytest.raises(ValueError, match="control"):
        RateLimitAttempt(operation=bad_value)
    with pytest.raises(ValueError, match="control"):
        RateLimitAttempt(operation=LOGIN, client_key=bad_value)
    with pytest.raises(ImproperConfigurationError, match="control"):
        FixedWindowOperationRateLimiter(MemoryStore(), key_prefix=bad_value)
    guard = OperationRateLimitGuard(UnlimitedRateLimiter(), pepper=b"p" * 32)
    with pytest.raises(ValueError, match="control"):
        guard.subject_digest(bad_value)

    step_up = StepUpService(MemoryStepUpStore(clock=clock), secret=b"s" * 32, clock=clock)
    with pytest.raises(ValueError, match="strict text"):
        await step_up.issue(
            principal_id=bad_value,
            security_epoch=1,
            purpose="billing.payout",
            transport_binding=b"session",
        )
    with pytest.raises(ValueError, match="strict text"):
        await step_up.issue(
            principal_id="user-1",
            security_epoch=1,
            purpose=bad_value,
            transport_binding=b"session",
        )

    with pytest.raises(ImproperConfigurationError, match="control"):
        KVSessionStore(MemoryStore(), key_prefix=bad_value)
    with pytest.raises(ValueError, match="strict text"):
        AuthSession(
            session_id=bad_value,
            account_id="acct-1",
            security_epoch=1,
            created_at=clock.current,
            authenticated_at=clock.current,
            last_seen_at=clock.current,
            expires_at=clock.current + timedelta(minutes=5),
        )


def test_aes_gcm_secret_protector_caches_ciphers_per_key_version(monkeypatch: pytest.MonkeyPatch) -> None:
    """AESGCMSecretProtector constructs AESGCM once per key version at __init__ across 100 protect/unprotect calls."""
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    constructed_keys: list[bytes] = []

    class _SpyAESGCM:
        def __init__(self, key: bytes) -> None:
            constructed_keys.append(key)
            self._inner = AESGCM(key)

        def encrypt(self, nonce: bytes, data: bytes, associated_data: bytes | None) -> bytes:
            return self._inner.encrypt(nonce, data, associated_data)

        def decrypt(self, nonce: bytes, data: bytes, associated_data: bytes | None) -> bytes:
            return self._inner.decrypt(nonce, data, associated_data)

    monkeypatch.setattr(crypto_mod, "_load_aesgcm_class", lambda: _SpyAESGCM)
    key_v1 = SecretProtectorKey(key_version="v1", key=b"a" * 32)
    key_v2 = SecretProtectorKey(key_version="v2", key=b"b" * 32)
    protector = AESGCMSecretProtector(key_v2, retained_keys=(key_v1,))
    assert len(constructed_keys) == 2

    aad = b"tenant:1:secret"
    for idx in range(100):
        payload = f"secret-{idx}".encode()
        env = protector.protect(payload, associated_data=aad)
        assert protector.unprotect(env, associated_data=aad) == payload
    assert len(constructed_keys) == 2

    env_final = protector.protect(b"final", associated_data=aad)
    with pytest.raises(InvalidTag):
        protector.unprotect(env_final, associated_data=b"wrong-aad")


async def test_fixed_window_operation_limiter_runs_disjoint_buckets_concurrently() -> None:
    """FixedWindowOperationRateLimiter overlaps disjoint buckets, serializes identical ones, and supports multiple loops."""
    import asyncio

    class _BarrierStore:
        def __init__(self) -> None:
            self._inner = MemoryStore()
            self._entered = 0
            self._gate = asyncio.Event()
            self.gate_enabled = True

        async def get(self, key: str, renew_for: Any = None) -> bytes | None:
            if self.gate_enabled:
                self._entered += 1
                if self._entered >= 2:
                    self._gate.set()
                await asyncio.wait_for(self._gate.wait(), timeout=2.0)
            return await self._inner.get(key, renew_for=renew_for)

        async def set(self, key: str, value: str | bytes, expires_in: Any = None) -> None:
            await self._inner.set(key, value, expires_in=expires_in)

        async def delete(self, key: str) -> None:
            await self._inner.delete(key)

        async def delete_all(self) -> None:
            await self._inner.delete_all()

        async def exists(self, key: str) -> bool:
            return await self._inner.exists(key)

        async def expires_in(self, key: str) -> int | None:
            return await self._inner.expires_in(key)

    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    backend = _BarrierStore()
    limiter = FixedWindowOperationRateLimiter(
        backend,
        policies={LOGIN: RateLimitPolicy(limit=2, window=timedelta(minutes=5))},
        clock=clock,
    )
    a1, a2 = await asyncio.gather(
        limiter.acquire(RateLimitAttempt(operation=LOGIN, client_key="ip-a", subject_digest="sub-a")),
        limiter.acquire(RateLimitAttempt(operation=LOGIN, client_key="ip-b", subject_digest="sub-b")),
    )
    assert a1.allowed is True
    assert a2.allowed is True

    backend.gate_enabled = False
    same_results = await asyncio.gather(
        limiter.acquire(RateLimitAttempt(operation=LOGIN, client_key="ip-same", subject_digest="sub-same")),
        limiter.acquire(RateLimitAttempt(operation=LOGIN, client_key="ip-same", subject_digest="sub-same")),
        limiter.acquire(RateLimitAttempt(operation=LOGIN, client_key="ip-same", subject_digest="sub-same")),
    )
    assert sum(1 for item in same_results if item.allowed) == 2
    assert sum(1 for item in same_results if not item.allowed) == 1

    multiloop = FixedWindowOperationRateLimiter(
        MemoryStore(),
        policies={LOGIN: RateLimitPolicy(limit=1, window=timedelta(minutes=5))},
        clock=clock,
    )
    first = await asyncio.to_thread(
        asyncio.run,
        multiloop.acquire(RateLimitAttempt(operation=LOGIN, client_key="ml-ip", subject_digest="ml-sub")),
    )
    second = await asyncio.to_thread(
        asyncio.run,
        multiloop.acquire(RateLimitAttempt(operation=LOGIN, client_key="ml-ip", subject_digest="ml-sub")),
    )
    assert (first.allowed, second.allowed) == (True, False)


async def test_memory_revocation_and_step_up_stores_bounded_heap_pruning() -> None:
    """MemoryAccessTokenRevocationStore and MemoryStepUpStore prune via heap heads and honor max_entries."""
    clock = _MutableClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    rev_store = MemoryAccessTokenRevocationStore(clock=clock)
    for idx in range(5000):
        await rev_store.revoke(
            f"live-{idx}",
            subject="u",
            expires_at=clock.current + timedelta(hours=1),
        )
    for idx in range(5):
        await rev_store.revoke(
            f"exp-{idx}",
            subject="u",
            expires_at=clock.current + timedelta(seconds=10),
        )
    clock.advance(timedelta(seconds=20))
    assert await rev_store.purge_expired() == 5
    assert len(rev_store) == 5000

    capped_rev = MemoryAccessTokenRevocationStore(clock=clock, max_entries=2)
    await capped_rev.revoke("r1", subject="u", expires_at=clock.current + timedelta(seconds=5))
    await capped_rev.revoke("r2", subject="u", expires_at=clock.current + timedelta(seconds=5))
    with pytest.raises(RuntimeError, match="capacity"):
        await capped_rev.revoke("r3", subject="u", expires_at=clock.current + timedelta(seconds=60))
    clock.advance(timedelta(seconds=10))
    await capped_rev.revoke("r3", subject="u", expires_at=clock.current + timedelta(seconds=60))
    assert len(capped_rev) == 1

    step_store = MemoryStepUpStore(clock=clock)
    for idx in range(5000):
        digest = idx.to_bytes(32, "big")
        await step_store.put(
            StepUpGrantState(
                grant_digest=digest,
                transport_digest=b"t" * 32,
                principal_id="u",
                security_epoch=1,
                purpose="delete",
                authenticated_at=clock.current,
                expires_at=clock.current + timedelta(minutes=10),
            )
        )
    for idx in range(5000, 5007):
        digest = idx.to_bytes(32, "big")
        await step_store.put(
            StepUpGrantState(
                grant_digest=digest,
                transport_digest=b"t" * 32,
                principal_id="u",
                security_epoch=1,
                purpose="delete",
                authenticated_at=clock.current,
                expires_at=clock.current + timedelta(seconds=15),
            )
        )
    clock.advance(timedelta(seconds=20))
    assert await step_store.purge_expired() == 7
    assert len(step_store) == 5000
