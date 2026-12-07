"""Unit tests for security crypto, events, revocation, rate-limit operations, and step-up primitives."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from cryptography.exceptions import InvalidTag
from litestar_security.accounts import operations as litestar_operations

from vertebra.framework.security import _crypto as crypto_mod
from vertebra.framework.security._crypto import (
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
        bytes(range(0x00, 0x50)),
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
        raise MissingDependencyError("cryptography", extra="iap", install_package="cryptography")

    monkeypatch.setattr(crypto_mod, "ensure_module", _missing_cryptography)
    with pytest.raises(MissingDependencyError) as exc_info:
        AESGCMSecretProtector(key_v1)
    assert exc_info.value.package == "cryptography"
    assert exc_info.value.install_package == "cryptography"


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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
