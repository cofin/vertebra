"""Exercise real WebAuthn key creation, assertions, and atomic replay protection."""

import asyncio
import base64
import contextlib
import hashlib
import logging
import threading
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any, Literal

import anyio
import cbor2
import msgspec
import opentelemetry.metrics
import pytest
import webauthn
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.x509.oid import NameOID
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from webauthn.helpers.structs import (
    AuthenticatorSelectionCriteria,
    ResidentKeyRequirement,
    UserVerificationRequirement,
)

from vertebra._vertebra import Request
from vertebra.framework import Vertebra
from vertebra.framework.app import _make_handler_id
from vertebra.framework.auth import PasskeyPlugin, PasskeySignupResult
from vertebra.framework.auth.passkeys import (
    MemoryPasskeyStore,
    PasskeyAssertion,
    PasskeyAssertionResponse,
    PasskeyConfig,
    PasskeyCredential,
    PasskeyError,
    PasskeyRegistrationCredential,
    PasskeyRegistrationResponse,
    PasskeyRegistrationStart,
    PasskeyService,
)
from vertebra.framework.auth.passkeys import PasskeySignupResult as DirectPasskeySignupResult
from vertebra.framework.di import TypeDependency
from vertebra.framework.security import Principal
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.utils.serializers import decode_json, encode_json_bytes

RP_ID = "signin.example.test"
ORIGIN = f"https://{RP_ID}"
CREDENTIAL = b"native-passkey-fixture-id"
PRINCIPAL = Principal(subject="account-42", tenant_id="company")


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _bytes(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def _client_data(challenge: str, operation: str, origin: str = ORIGIN, *, cross_origin: bool = False) -> bytes:
    return encode_json_bytes({"type": operation, "challenge": challenge, "origin": origin, "crossOrigin": cross_origin})


def _registration(
    key: ec.EllipticCurvePrivateKey,
    challenge: str,
    *,
    credential_id: bytes = CREDENTIAL,
    origin: str = ORIGIN,
    verified: bool = True,
    cross_origin: bool = False,
    corrupt_attestation: bool = False,
) -> PasskeyRegistrationCredential:
    coordinates = key.public_key().public_numbers()
    public_key = cbor2.dumps(
        {1: 2, 3: -7, -1: 1, -2: coordinates.x.to_bytes(32, "big"), -3: coordinates.y.to_bytes(32, "big")}
    )
    auth_data = (
        hashlib.sha256(RP_ID.encode()).digest()
        + bytes([0x45 if verified else 0x41])
        + bytes(4)
        + bytes(16)
        + len(credential_id).to_bytes(2, "big")
        + credential_id
        + public_key
    )
    attestation = (
        b"not-valid-cbor" if corrupt_attestation else cbor2.dumps({"fmt": "none", "attStmt": {}, "authData": auth_data})
    )
    return PasskeyRegistrationCredential(
        id=_b64(credential_id),
        raw_id=_b64(credential_id),
        response=PasskeyRegistrationResponse(
            client_data_json=_b64(_client_data(challenge, "webauthn.create", origin, cross_origin=cross_origin)),
            attestation_object=_b64(attestation),
            transports=("internal",),
        ),
    )


def _stored_credential(
    credential_id: bytes, subject: str, user_handle: bytes, *, tenant_id: str = "company"
) -> PasskeyCredential:
    return PasskeyCredential(
        id=credential_id,
        rp_id=RP_ID,
        tenant_id=tenant_id,
        subject=subject,
        user_handle=user_handle,
        public_key=b"public-key",
        sign_count=0,
        device_type="single_device",
        backed_up=False,
    )


def _assertion(
    key: ec.EllipticCurvePrivateKey,
    challenge: str,
    user_handle: str,
    sign_count: int,
    *,
    origin: str = ORIGIN,
    verified: bool = True,
    cross_origin: bool = False,
) -> PasskeyAssertion:
    client_data = _client_data(challenge, "webauthn.get", origin, cross_origin=cross_origin)
    auth_data = hashlib.sha256(RP_ID.encode()).digest() + bytes([0x05 if verified else 0x01])
    auth_data += sign_count.to_bytes(4, "big")
    signature = key.sign(auth_data + hashlib.sha256(client_data).digest(), ec.ECDSA(hashes.SHA256()))
    return PasskeyAssertion(
        id=_b64(CREDENTIAL),
        raw_id=_b64(CREDENTIAL),
        response=PasskeyAssertionResponse(
            client_data_json=_b64(client_data),
            authenticator_data=_b64(auth_data),
            signature=_b64(signature),
            user_handle=user_handle,
        ),
    )


@pytest.mark.anyio
async def test_register_discoverable_passkey_and_verify_assertion_and_counter() -> None:
    """A valid authenticator registers and signs in once under its configured relying party."""
    first = MemoryPasskeyStore()
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), first)
    key = ec.generate_private_key(ec.SECP256R1())
    options = await service.begin_registration(PRINCIPAL, ORIGIN, binding="session", user_name="alice")
    assert options.public_key.authenticator_selection.user_verification == "required"
    assert options.public_key.authenticator_selection.resident_key == "required"
    saved = await service.finish_registration(
        options.challenge_id, _registration(key, options.public_key.challenge), PRINCIPAL, binding="session"
    )
    assert saved.subject == "account-42" and saved.sign_count == 0

    request = await service.begin_authentication(ORIGIN, binding="login", tenant_id="company")
    proof = _assertion(key, request.public_key.challenge, options.public_key.user.id, 1)
    result = await service.finish_authentication(request.challenge_id, proof, binding="login", tenant_id="company")
    assert result == Principal(subject="account-42", tenant_id="company")
    with pytest.raises(PasskeyError):
        await service.finish_authentication(request.challenge_id, proof, binding="login", tenant_id="company")

    clone = await service.begin_authentication(ORIGIN, binding="clone", tenant_id="company")
    with pytest.raises(PasskeyError):
        await service.finish_authentication(
            clone.challenge_id,
            _assertion(key, clone.public_key.challenge, options.public_key.user.id, 1),
            binding="clone",
            tenant_id="company",
        )


@pytest.mark.anyio
async def test_authentication_checks_binding_origin_user_verification_and_expiry() -> None:
    """Challenge ownership failures leave the owner able to use their grant."""
    time = 100.0
    config = PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), challenge_ttl_seconds=10)
    service = PasskeyService(config, MemoryPasskeyStore(), clock=lambda: time)
    key = ec.generate_private_key(ec.SECP256R1())
    options = await service.begin_registration(PRINCIPAL, ORIGIN, binding="session", user_name="alice")
    credential = _registration(key, options.public_key.challenge)
    other = Principal(subject="someone-else", tenant_id="company")
    with pytest.raises(PasskeyError):
        await service.finish_registration(options.challenge_id, credential, other, binding="session")
    await service.finish_registration(options.challenge_id, credential, PRINCIPAL, binding="session")

    for origin, verified, frame in (
        ("https://other.example.test", True, False),
        (ORIGIN, False, False),
        (ORIGIN, True, True),
    ):
        request = await service.begin_authentication(ORIGIN, binding="login", tenant_id="company")
        proof = _assertion(
            key,
            request.public_key.challenge,
            options.public_key.user.id,
            0,
            origin=origin,
            verified=verified,
            cross_origin=frame,
        )
        with pytest.raises(PasskeyError):
            await service.finish_authentication(request.challenge_id, proof, binding="login", tenant_id="company")

    expired = await service.begin_authentication(ORIGIN, binding="login", tenant_id="company")
    proof = _assertion(key, expired.public_key.challenge, options.public_key.user.id, 0)
    time += 10
    with pytest.raises(PasskeyError):
        await service.finish_authentication(expired.challenge_id, proof, binding="login", tenant_id="company")


@pytest.mark.anyio
async def test_single_use_android_assertion_with_synced_zero_counter() -> None:
    """A configured native caller uses a stable opaque account handle and consumes its grant once."""
    android_origin = "android:apk-key-hash:" + _b64(hashlib.sha256(b"certificate").digest())
    store = MemoryPasskeyStore()
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN, android_origin)), store)
    key = ec.generate_private_key(ec.SECP256R1())
    created = await service.begin_registration(PRINCIPAL, ORIGIN, binding="account", user_name="alice")
    await service.finish_registration(
        created.challenge_id, _registration(key, created.public_key.challenge), PRINCIPAL, binding="account"
    )
    repeat = await service.begin_registration(PRINCIPAL, ORIGIN, binding="account", user_name="new-display")
    isolated = await service.begin_registration(
        msgspec.structs.replace(PRINCIPAL, tenant_id="other"), ORIGIN, binding="account", user_name="alice"
    )
    assert created.public_key.user.id == repeat.public_key.user.id != isolated.public_key.user.id
    request = await service.begin_authentication(android_origin, binding="login", tenant_id="company")
    proof = _assertion(key, request.public_key.challenge, created.public_key.user.id, 0, origin=android_origin)
    rejected = False
    with pytest.raises(PasskeyError):
        await service.finish_authentication(request.challenge_id, proof, binding="login", tenant_id="other")

    owners: list[str] = []

    async def verify() -> None:
        nonlocal rejected
        try:
            principal = await service.finish_authentication(
                request.challenge_id, proof, binding="login", tenant_id="company"
            )
        except PasskeyError:
            rejected = True
        else:
            owners.append(principal.subject)

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(verify)
        tasks.start_soon(verify)
    assert rejected and owners == ["account-42"]
    saved = await store.get_credential(RP_ID, CREDENTIAL)
    assert saved is not None and saved.sign_count == 0 and saved.revision == 1


@pytest.mark.anyio
async def test_challenge_capacity_evicts_expired_and_rejects_when_full() -> None:
    """A full challenge store refuses new ceremonies until outstanding grants expire."""
    time = 100.0
    config = PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), challenge_ttl_seconds=10)
    service = PasskeyService(config, MemoryPasskeyStore(max_pending=2), clock=lambda: time)
    await service.begin_authentication(ORIGIN, binding="login")
    time += 5
    await service.begin_authentication(ORIGIN, binding="login")
    with pytest.raises(PasskeyError, match="could not be created"):
        await service.begin_authentication(ORIGIN, binding="login")

    time += 5
    await service.begin_authentication(ORIGIN, binding="login")
    with pytest.raises(PasskeyError, match="could not be created"):
        await service.begin_registration(PRINCIPAL, ORIGIN, binding="session", user_name="alice")

    time += 10
    await service.begin_registration(PRINCIPAL, ORIGIN, binding="session", user_name="alice")
    await service.begin_authentication(ORIGIN, binding="login")


@pytest.mark.anyio
async def test_options_match_webauthn_json_encoding() -> None:
    """Issued options carry the fields and encodings of the WebAuthn library's own JSON form."""
    config = PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), challenge_ttl_seconds=120)
    service = PasskeyService(config, MemoryPasskeyStore())

    created = await service.begin_registration(
        PRINCIPAL, ORIGIN, binding="session", user_name="alice", display_name="Alice Example"
    )
    creation = decode_json(
        webauthn.options_to_json(
            webauthn.generate_registration_options(
                rp_id=RP_ID,
                rp_name="Inventory",
                user_name="alice",
                user_display_name="Alice Example",
                user_id=_bytes(created.public_key.user.id),
                challenge=_bytes(created.public_key.challenge),
                timeout=120_000,
                authenticator_selection=AuthenticatorSelectionCriteria(
                    resident_key=ResidentKeyRequirement.REQUIRED,
                    require_resident_key=True,
                    user_verification=UserVerificationRequirement.REQUIRED,
                ),
            )
        )
    )
    assert creation.pop("excludeCredentials") == []
    assert decode_json(encode_json_bytes(created.public_key)) == creation

    requested = await service.begin_authentication(ORIGIN, binding="login")
    request = decode_json(
        webauthn.options_to_json(
            webauthn.generate_authentication_options(
                rp_id=RP_ID,
                challenge=_bytes(requested.public_key.challenge),
                timeout=120_000,
                user_verification=UserVerificationRequirement.REQUIRED,
            )
        )
    )
    assert request.pop("allowCredentials") == []
    assert decode_json(encode_json_bytes(requested.public_key)) == request


class _CountingPasskeyStore(MemoryPasskeyStore):
    """Passkey store that counts `aclose` calls."""

    def __init__(self) -> None:
        super().__init__()
        self.closes = 0

    async def aclose(self) -> None:
        self.closes += 1


@pytest.mark.anyio
async def test_passkey_plugin_wires_service_config_di_and_leaves_caller_store_open() -> None:
    """Handlers receive the plugin service and config, and a caller-supplied store survives app shutdown."""
    config = PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,))
    store = _CountingPasskeyStore()
    plugin = PasskeyPlugin(config, store)
    app = Vertebra(plugins=[plugin])

    @app.get("/passkeys/rp")
    def read_rp(svc: TypeDependency[PasskeyService], cfg: TypeDependency[PasskeyConfig]) -> dict[str, str]:
        return {"rp_id": svc.config.rp_id, "rp_name": cfg.rp_name}

    assert app.plugins.get(PasskeyPlugin) is plugin
    assert app.state["passkeys"] is plugin.service
    assert plugin.service.config is config
    assert plugin.service.store is store
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("passkeys") is plugin.service
    spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/passkeys/rp")])
    assert spec.invoker(Request.from_parts("GET", "/passkeys/rp", b"")) == {"rp_id": RP_ID, "rp_name": "Inventory"}

    key = ec.generate_private_key(ec.SECP256R1())
    options = await plugin.service.begin_registration(PRINCIPAL, ORIGIN, binding="session", user_name="alice")
    saved = await plugin.service.finish_registration(
        options.challenge_id,
        _registration(key, options.public_key.challenge),
        PRINCIPAL,
        binding="session",
    )
    assert saved.subject == "account-42"

    await app.shutdown()
    assert store.closes == 0


def test_passkey_plugin_rejects_service_combined_with_store() -> None:
    """A prebuilt PasskeyService already has its store, so passing a second one is refused."""
    config = PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,))
    service = PasskeyService(config, MemoryPasskeyStore())
    with pytest.raises(ValueError, match="not both"):
        PasskeyPlugin(service, MemoryPasskeyStore())


@pytest.mark.anyio
@pytest.mark.parametrize("use_async", [False, True])
async def test_passkey_signup_lifecycle_and_handle_reuse(use_async: bool) -> None:
    """Passwordless signup creates an account, authenticates with it, and reuses the signup user handle."""
    store = MemoryPasskeyStore()
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), store)
    key = ec.generate_private_key(ec.SECP256R1())
    started = await service.begin_signup(
        ORIGIN,
        binding="signup-session",
        user_name="new-user",
        display_name="New User",
        tenant_id="company",
    )
    assert started.public_key.authenticator_selection.user_verification == "required"
    assert started.public_key.authenticator_selection.resident_key == "required"
    expected_handle = _bytes(started.public_key.user.id)
    assert len(expected_handle) == 32

    seen: list[tuple[bytes, PasskeyCredential]] = []

    def create_sync(user_handle: bytes, provisional: PasskeyCredential) -> Principal:
        seen.append((user_handle, provisional))
        return Principal(subject="new-account-1", tenant_id="company")

    async def create_async(user_handle: bytes, provisional: PasskeyCredential) -> Principal:
        seen.append((user_handle, provisional))
        return Principal(subject="new-account-1", tenant_id="company")

    result = await service.finish_signup(
        started.challenge_id,
        _registration(key, started.public_key.challenge),
        binding="signup-session",
        create_account=create_async if use_async else create_sync,
        tenant_id="company",
    )
    assert isinstance(result, PasskeySignupResult)
    assert len(seen) == 1
    assert seen[0][0] == expected_handle
    assert seen[0][1].subject == ""
    assert seen[0][1].tenant_id == "company"
    assert seen[0][1].id == CREDENTIAL
    assert result.principal == Principal(subject="new-account-1", tenant_id="company")
    assert result.credential.subject == "new-account-1"
    assert result.credential.tenant_id == "company"
    assert result.credential.user_handle == expected_handle

    auth_start = await service.begin_authentication(ORIGIN, binding="login", tenant_id="company")
    proof = _assertion(key, auth_start.public_key.challenge, started.public_key.user.id, 1)
    authenticated = await service.finish_authentication(
        auth_start.challenge_id, proof, binding="login", tenant_id="company"
    )
    assert authenticated == Principal(subject="new-account-1", tenant_id="company")

    second_device = await service.begin_registration(
        result.principal, ORIGIN, binding="second-device", user_name="new-user"
    )
    assert second_device.public_key.user.id == started.public_key.user.id


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("origin", "binding", "user_name"),
    [
        (ORIGIN, "signup-session", ""),
        (ORIGIN, "signup-session", "   "),
        ("https://other.example.test", "signup-session", "alice"),
        (ORIGIN, "", "alice"),
    ],
)
async def test_begin_signup_rejects_invalid_inputs(origin: str, binding: str, user_name: str) -> None:
    """Signup option issuance requires a configured origin, session binding, and non-blank user name."""
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), MemoryPasskeyStore())
    with pytest.raises(PasskeyError):
        await service.begin_signup(origin, binding=binding, user_name=user_name)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "failure_mode",
    ["invalid_attestation", "unverified_user", "wrong_origin", "cross_origin", "expired", "duplicate_credential"],
)
async def test_signup_rejects_invalid_proof_without_creating_account(failure_mode: str) -> None:
    """Attestation, origin, expiry, or duplicate credential failures never invoke create_account."""
    now = 100.0
    store = MemoryPasskeyStore()
    config = PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), challenge_ttl_seconds=10)
    service = PasskeyService(config, store, clock=lambda: now)
    key = ec.generate_private_key(ec.SECP256R1())

    if failure_mode == "duplicate_credential":
        existing = await service.begin_registration(PRINCIPAL, ORIGIN, binding="existing", user_name="alice")
        await service.finish_registration(
            existing.challenge_id, _registration(key, existing.public_key.challenge), PRINCIPAL, binding="existing"
        )

    started = await service.begin_signup(ORIGIN, binding="signup-session", user_name="bob", tenant_id="company")
    credential = _registration(
        key,
        started.public_key.challenge,
        origin="https://other.example.test" if failure_mode == "wrong_origin" else ORIGIN,
        verified=failure_mode != "unverified_user",
        cross_origin=failure_mode == "cross_origin",
        corrupt_attestation=failure_mode == "invalid_attestation",
    )
    if failure_mode == "expired":
        now += 10.0

    calls = 0

    def create_account(_handle: bytes, _credential: PasskeyCredential) -> Principal:
        nonlocal calls
        calls += 1
        return Principal(subject="orphan-account", tenant_id="company")

    with pytest.raises(PasskeyError):
        await service.finish_signup(
            started.challenge_id,
            credential,
            binding="signup-session",
            create_account=create_account,
            tenant_id="company",
        )
    assert calls == 0

    if failure_mode == "invalid_attestation":
        with pytest.raises(PasskeyError):
            await service.finish_signup(
                started.challenge_id,
                _registration(key, started.public_key.challenge),
                binding="signup-session",
                create_account=create_account,
                tenant_id="company",
            )
        assert calls == 0


@pytest.mark.anyio
async def test_signup_challenge_is_single_use_under_concurrency() -> None:
    """Two concurrent finish_signup calls on one challenge let exactly one succeed."""
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), MemoryPasskeyStore())
    key = ec.generate_private_key(ec.SECP256R1())
    started = await service.begin_signup(ORIGIN, binding="signup-session", user_name="alice", tenant_id="company")
    credential = _registration(key, started.public_key.challenge)

    created_count = 0
    succeeded: list[PasskeySignupResult] = []
    rejected = 0

    async def create_account(_handle: bytes, _credential: PasskeyCredential) -> Principal:
        nonlocal created_count
        created_count += 1
        return Principal(subject=f"acct-{created_count}", tenant_id="company")

    async def attempt() -> None:
        nonlocal rejected
        try:
            outcome = await service.finish_signup(
                started.challenge_id,
                credential,
                binding="signup-session",
                create_account=create_account,
                tenant_id="company",
            )
        except PasskeyError:
            rejected += 1
        else:
            succeeded.append(outcome)

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(attempt)
        tasks.start_soon(attempt)

    assert len(succeeded) == 1
    assert rejected == 1
    assert created_count == 1


async def _lose_signup_credential_race(
    service: PasskeyService,
    key: ec.EllipticCurvePrivateKey,
    discard_account: Callable[[Principal], Awaitable[None] | None],
) -> None:
    """Fail a signup for ``bob-racer`` because its credential ID is registered during create_account."""
    reg_start = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg-session", user_name="alice")
    signup_start = await service.begin_signup(ORIGIN, binding="signup-session", user_name="bob", tenant_id="company")

    async def racing_create(_handle: bytes, _credential: PasskeyCredential) -> Principal:
        await service.finish_registration(
            reg_start.challenge_id,
            _registration(key, reg_start.public_key.challenge),
            PRINCIPAL,
            binding="reg-session",
        )
        return Principal(subject="bob-racer", tenant_id="company")

    with pytest.raises(PasskeyError, match="proof is invalid"):
        await service.finish_signup(
            signup_start.challenge_id,
            _registration(key, signup_start.public_key.challenge),
            binding="signup-session",
            create_account=racing_create,
            discard_account=discard_account,
            tenant_id="company",
        )


@pytest.mark.anyio
@pytest.mark.parametrize("async_discard", [False, True], ids=["sync-discard", "async-discard"])
async def test_signup_rejects_concurrent_duplicate_credential_race(async_discard: bool) -> None:
    """A credential ID stored during create_account makes add_signup_credential reject the signup and discard it."""
    store = MemoryPasskeyStore()
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), store)
    discarded: list[Principal] = []

    def discard_sync(principal: Principal) -> None:
        discarded.append(principal)

    async def discard_async(principal: Principal) -> None:
        discarded.append(principal)

    await _lose_signup_credential_race(
        service, ec.generate_private_key(ec.SECP256R1()), discard_async if async_discard else discard_sync
    )

    assert discarded == [Principal(subject="bob-racer", tenant_id="company")]
    stored = await store.get_credential(RP_ID, CREDENTIAL)
    assert stored is not None and stored.subject == PRINCIPAL.subject


@pytest.mark.anyio
async def test_signup_retry_after_lost_credential_race_reuses_subject() -> None:
    """A signup that lost a credential race leaves no handle binding, so a retry for the same subject succeeds."""
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), MemoryPasskeyStore())
    await _lose_signup_credential_race(service, ec.generate_private_key(ec.SECP256R1()), lambda _principal: None)
    retry_start = await service.begin_signup(ORIGIN, binding="retry-session", user_name="bob", tenant_id="company")

    def retry_create(_handle: bytes, _credential: PasskeyCredential) -> Principal:
        return Principal(subject="bob-racer", tenant_id="company")

    result = await service.finish_signup(
        retry_start.challenge_id,
        _registration(
            ec.generate_private_key(ec.SECP256R1()), retry_start.public_key.challenge, credential_id=b"retry-cred"
        ),
        binding="retry-session",
        create_account=retry_create,
        tenant_id="company",
    )
    assert result.principal == Principal(subject="bob-racer", tenant_id="company")
    assert result.credential.user_handle == _bytes(retry_start.public_key.user.id)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("failure_stage", "expected_match", "expect_discard"),
    [
        pytest.param("mismatched_tenant", "account creation failed", True, id="invalid-principal"),
        pytest.param("handle_conflict", "conflict", True, id="user-handle-conflict"),
        pytest.param("discard_raises", "account creation failed", True, id="discard-error-logged-not-masked"),
        pytest.param("create_raises", "account insert failed", False, id="create-account-exception"),
    ],
)
async def test_signup_discard_account_compensation_and_error_isolation(
    caplog: pytest.LogCaptureFixture,
    failure_stage: str,
    expected_match: str,
    expect_discard: bool,
) -> None:
    """finish_signup invokes discard_account on post-creation failures without masking the original PasskeyError."""
    store = MemoryPasskeyStore()
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), store)
    key = ec.generate_private_key(ec.SECP256R1())
    started = await service.begin_signup(ORIGIN, binding="signup-session", user_name="carol", tenant_id="company")

    if failure_stage == "handle_conflict":
        await store.get_or_create_user_handle(RP_ID, "company", "carol-1")

    discarded: list[Principal] = []

    def create_account(_handle: bytes, _credential: PasskeyCredential) -> Principal:
        if failure_stage == "create_raises":
            msg = "account insert failed"
            raise RuntimeError(msg)
        if failure_stage in {"mismatched_tenant", "discard_raises"}:
            return Principal(subject="carol-1", tenant_id="other")
        return Principal(subject="carol-1", tenant_id="company")

    async def discard_account(principal: Principal) -> None:
        discarded.append(principal)
        if failure_stage == "discard_raises":
            msg = "compensation backend unavailable"
            raise RuntimeError(msg)

    expected_exc: type[Exception] = RuntimeError if failure_stage == "create_raises" else PasskeyError
    with (
        caplog.at_level(logging.WARNING, logger="vertebra.framework.auth.passkeys"),
        pytest.raises(expected_exc, match=expected_match),
    ):
        await service.finish_signup(
            started.challenge_id,
            _registration(key, started.public_key.challenge),
            binding="signup-session",
            create_account=create_account,
            discard_account=discard_account,
            tenant_id="company",
        )

    if expect_discard:
        assert len(discarded) == 1
        assert discarded[0].subject == "carol-1"
    else:
        assert discarded == []

    if failure_stage == "discard_raises":
        warnings = [rec for rec in caplog.records if "Passkey signup account discard failed" in rec.getMessage()]
        assert len(warnings) == 1
        assert warnings[0].exc_info is not None


@pytest.mark.anyio
async def test_signup_cross_operation_and_ownership_guards() -> None:
    """Wrong ceremony type, binding, or tenant fails without consuming the real owner's challenge."""
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), MemoryPasskeyStore())
    reg_key = ec.generate_private_key(ec.SECP256R1())
    signup_key = ec.generate_private_key(ec.SECP256R1())

    reg_start = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg-session", user_name="alice")
    signup_start = await service.begin_signup(ORIGIN, binding="signup-session", user_name="bob", tenant_id="company")

    calls = 0

    def create_account(_handle: bytes, _credential: PasskeyCredential) -> Principal:
        nonlocal calls
        calls += 1
        return Principal(subject="bob-account", tenant_id="company")

    with pytest.raises(PasskeyError):
        await service.finish_signup(
            reg_start.challenge_id,
            _registration(reg_key, reg_start.public_key.challenge, credential_id=b"reg-cred-id"),
            binding="reg-session",
            create_account=create_account,
            tenant_id="company",
        )
    assert calls == 0

    with pytest.raises(PasskeyError):
        await service.finish_registration(
            signup_start.challenge_id,
            _registration(signup_key, signup_start.public_key.challenge, credential_id=b"signup-cred-id"),
            PRINCIPAL,
            binding="signup-session",
        )

    for bad_binding, bad_tenant in (("wrong-session", "company"), ("signup-session", "other")):
        with pytest.raises(PasskeyError):
            await service.finish_signup(
                signup_start.challenge_id,
                _registration(signup_key, signup_start.public_key.challenge, credential_id=b"signup-cred-id"),
                binding=bad_binding,
                create_account=create_account,
                tenant_id=bad_tenant,
            )
    assert calls == 0

    reg_saved = await service.finish_registration(
        reg_start.challenge_id,
        _registration(reg_key, reg_start.public_key.challenge, credential_id=b"reg-cred-id"),
        PRINCIPAL,
        binding="reg-session",
    )
    assert reg_saved.subject == PRINCIPAL.subject

    signup_result = await service.finish_signup(
        signup_start.challenge_id,
        _registration(signup_key, signup_start.public_key.challenge, credential_id=b"signup-cred-id"),
        binding="signup-session",
        create_account=create_account,
        tenant_id="company",
    )
    assert calls == 1
    assert signup_result.principal == Principal(subject="bob-account", tenant_id="company")


@pytest.mark.anyio
@pytest.mark.parametrize("case", ["anonymous_principal", "mismatched_tenant", "callback_exception"])
async def test_signup_callback_errors_and_invalid_principals_do_not_persist(case: str) -> None:
    """Failed or invalid account creation leaves no stored credential or bound user handle."""
    store = MemoryPasskeyStore()
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), store)
    key = ec.generate_private_key(ec.SECP256R1())
    started = await service.begin_signup(ORIGIN, binding="signup-session", user_name="carol", tenant_id="company")
    signup_handle = _bytes(started.public_key.user.id)

    def create_account(_handle: bytes, _credential: PasskeyCredential) -> Principal:
        if case == "anonymous_principal":
            return Principal.anonymous()
        if case == "mismatched_tenant":
            return Principal(subject="carol-1", tenant_id="other")
        msg = "database write failed"
        raise RuntimeError(msg)

    if case == "callback_exception":
        with pytest.raises(RuntimeError, match="database write failed"):
            await service.finish_signup(
                started.challenge_id,
                _registration(key, started.public_key.challenge),
                binding="signup-session",
                create_account=create_account,
                tenant_id="company",
            )
    else:
        with pytest.raises(PasskeyError, match="account creation failed"):
            await service.finish_signup(
                started.challenge_id,
                _registration(key, started.public_key.challenge),
                binding="signup-session",
                create_account=create_account,
                tenant_id="company",
            )

    assert await store.get_credential(RP_ID, CREDENTIAL) is None
    assert await store.add_signup_credential(_stored_credential(b"unrelated-cred", "unrelated-subject", signup_handle))


@pytest.mark.anyio
async def test_memory_passkey_store_add_signup_credential_invariants() -> None:
    """add_signup_credential binds the handle with the credential and enforces handle ownership per tenant."""
    store = MemoryPasskeyStore()
    handle_a = b"a" * 32
    handle_b = b"b" * 32
    handle_d = b"d" * 32

    assert await store.add_signup_credential(_stored_credential(b"alice-1", "alice", handle_a))
    assert await store.add_signup_credential(_stored_credential(b"alice-2", "alice", handle_a))
    assert await store.get_or_create_user_handle(RP_ID, "company", "alice") == handle_a

    assert not await store.add_signup_credential(_stored_credential(b"alice-1", "dave", handle_d))
    original = await store.get_credential(RP_ID, b"alice-1")
    assert original is not None and original.subject == "alice"
    assert await store.add_signup_credential(_stored_credential(b"erin-1", "erin", handle_d))

    with pytest.raises(PasskeyError, match="conflict"):
        await store.add_signup_credential(_stored_credential(b"alice-3", "alice", handle_b))
    assert await store.get_credential(RP_ID, b"alice-3") is None
    assert await store.get_or_create_user_handle(RP_ID, "company", "alice") == handle_a

    with pytest.raises(PasskeyError, match="conflict"):
        await store.add_signup_credential(_stored_credential(b"bob-1", "bob", handle_a))
    assert await store.get_credential(RP_ID, b"bob-1") is None

    assert await store.add_signup_credential(_stored_credential(b"bob-2", "bob", handle_a, tenant_id="other-tenant"))

    issued = await store.get_or_create_user_handle(RP_ID, "company", "frank")
    with pytest.raises(PasskeyError, match="conflict"):
        await store.add_signup_credential(_stored_credential(b"grace-1", "grace", issued))
    assert await store.get_credential(RP_ID, b"grace-1") is None


class _GatedSignupStore(MemoryPasskeyStore):
    """Memory store whose signup write waits for the test to release it."""

    def __init__(self) -> None:
        super().__init__()
        self.entered = anyio.Event()
        self.release = anyio.Event()

    async def add_signup_credential(self, credential: PasskeyCredential) -> bool:
        self.entered.set()
        await self.release.wait()
        return await super().add_signup_credential(credential)


class _GatedSignup:
    """Signup whose store write, or whose discard after an invalid principal, waits for the test."""

    def __init__(self, *, invalid_principal: bool, started: PasskeyRegistrationStart, service: PasskeyService) -> None:
        self.invalid_principal = invalid_principal
        self.started = started
        self.service = service
        self.key = ec.generate_private_key(ec.SECP256R1())
        self.created = Principal(subject="dana-1", tenant_id="other" if invalid_principal else "company")
        self.discard_entered = anyio.Event()
        self.discard_release = anyio.Event()
        self.discarded: list[Principal] = []

    @classmethod
    async def begin(cls, *, invalid_principal: bool, drain_timeout: float = 10.0) -> "_GatedSignup":
        config = PasskeyConfig(
            rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), signup_drain_timeout_seconds=drain_timeout
        )
        service = PasskeyService(config, _GatedSignupStore())
        started = await service.begin_signup(ORIGIN, binding="signup-session", user_name="dana", tenant_id="company")
        return cls(invalid_principal=invalid_principal, started=started, service=service)

    @property
    def store(self) -> _GatedSignupStore:
        store = self.service.store
        assert isinstance(store, _GatedSignupStore)
        return store

    @property
    def entered(self) -> anyio.Event:
        return self.discard_entered if self.invalid_principal else self.store.entered

    def release(self) -> None:
        self.store.release.set()
        self.discard_release.set()

    async def finish(self) -> PasskeySignupResult:
        def create_account(_handle: bytes, _credential: PasskeyCredential) -> Principal:
            return self.created

        async def discard_account(principal: Principal) -> None:
            self.discard_entered.set()
            await self.discard_release.wait()
            self.discarded.append(principal)

        return await self.service.finish_signup(
            self.started.challenge_id,
            _registration(self.key, self.started.public_key.challenge),
            binding="signup-session",
            create_account=create_account,
            discard_account=discard_account,
            tenant_id="company",
        )

    async def assert_completed(self) -> None:
        stored = await self.store.get_credential(RP_ID, CREDENTIAL)
        if self.invalid_principal:
            assert self.discarded == [self.created]
            assert stored is None
            return
        assert stored is not None and stored.subject == "dana-1"
        auth_start = await self.service.begin_authentication(ORIGIN, binding="login", tenant_id="company")
        proof = _assertion(self.key, auth_start.public_key.challenge, self.started.public_key.user.id, 1)
        authenticated = await self.service.finish_authentication(
            auth_start.challenge_id, proof, binding="login", tenant_id="company"
        )
        assert authenticated == self.created


@pytest.mark.anyio
@pytest.mark.parametrize("stage", ["persist", "discard"])
@pytest.mark.parametrize("cancels", [1, 2])
async def test_signup_survives_task_cancel(stage: str, cancels: int) -> None:
    """Task.cancel() after create_account waits for the store write or discard, then raises CancelledError."""
    signup = await _GatedSignup.begin(invalid_principal=stage == "discard")
    task = asyncio.create_task(signup.finish())
    with anyio.fail_after(5):
        await signup.entered.wait()
        try:
            for _ in range(cancels):
                task.cancel()
                await anyio.wait_all_tasks_blocked()
            assert not task.done()
        finally:
            signup.release()
        with pytest.raises(asyncio.CancelledError):
            await task
    await signup.assert_completed()


@pytest.mark.anyio
@pytest.mark.parametrize("stage", ["persist", "discard"])
async def test_signup_survives_scope_cancel(stage: str) -> None:
    """Cancelling an anyio scope after create_account waits for the store write or discard."""
    signup = await _GatedSignup.begin(invalid_principal=stage == "discard")
    finish_exited = False

    async def finish_ignoring_rejection() -> None:
        nonlocal finish_exited
        try:
            with contextlib.suppress(PasskeyError):
                await signup.finish()
        finally:
            finish_exited = True

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(finish_ignoring_rejection)
            await signup.entered.wait()
            tasks.cancel_scope.cancel()
            try:
                with anyio.CancelScope(shield=True):
                    await anyio.wait_all_tasks_blocked()
                    assert not finish_exited
            finally:
                signup.release()
    await signup.assert_completed()


def _drain_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.getMessage().startswith("Passkey signup save")]


@pytest.mark.anyio
async def test_app_shutdown_waits_for_in_flight_signup_save(caplog: pytest.LogCaptureFixture) -> None:
    """Application shutdown waits for a signup save that started before it and then stops tracking it."""
    signup = await _GatedSignup.begin(invalid_principal=False)
    app = Vertebra(plugins=[PasskeyPlugin(signup.service)])
    request = asyncio.create_task(signup.finish())
    with caplog.at_level(logging.WARNING, logger="vertebra.framework.auth.passkeys"), anyio.fail_after(5):
        await signup.entered.wait()
        assert signup.service.pending_signup_count == 1
        shutdown = asyncio.create_task(app.shutdown())
        try:
            await anyio.wait_all_tasks_blocked()
            assert not shutdown.done()
        finally:
            signup.release()
        await shutdown
        result = await request

    assert result.principal == signup.created
    assert signup.service.pending_signup_count == 0
    assert _drain_warnings(caplog) == []
    await signup.assert_completed()


@pytest.mark.anyio
async def test_app_shutdown_cancels_and_logs_signup_save_past_drain_timeout(caplog: pytest.LogCaptureFixture) -> None:
    """A signup save that outlasts the drain timeout is logged, cancelled, and compensated by discard_account."""
    signup = await _GatedSignup.begin(invalid_principal=False, drain_timeout=0.05)
    signup.discard_release.set()
    app = Vertebra(plugins=[PasskeyPlugin(signup.service)])
    request = asyncio.create_task(signup.finish())
    try:
        with caplog.at_level(logging.WARNING, logger="vertebra.framework.auth.passkeys"), anyio.fail_after(5):
            await signup.entered.wait()
            await app.shutdown()
            await anyio.wait_all_tasks_blocked()
            assert request.done()
    finally:
        signup.release()
    with anyio.fail_after(5), pytest.raises(asyncio.CancelledError):
        await request

    warnings = _drain_warnings(caplog)
    assert len(warnings) == 1
    assert "passkey-signup:dana-1" in warnings[0].getMessage()
    assert signup.discarded == [signup.created]
    assert await signup.store.get_credential(RP_ID, CREDENTIAL) is None
    assert signup.service.pending_signup_count == 0


@pytest.mark.anyio
async def test_completed_signup_save_leaves_no_tracked_task(caplog: pytest.LogCaptureFixture) -> None:
    """A signup save that finished is no longer tracked, so draining has nothing to wait for or log."""
    signup = await _GatedSignup.begin(invalid_principal=False)
    signup.release()
    with caplog.at_level(logging.WARNING, logger="vertebra.framework.auth.passkeys"), anyio.fail_after(5):
        result = await signup.finish()
        assert signup.service.pending_signup_count == 0
        await signup.service.drain_signups()

    assert result.credential.subject == "dana-1"
    assert _drain_warnings(caplog) == []


class _ThreadGatedSignupStore(MemoryPasskeyStore):
    """Memory store whose signup write waits on thread-safe events, for saves on another event loop."""

    def __init__(self) -> None:
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()

    async def add_signup_credential(self, credential: PasskeyCredential) -> bool:
        self.entered.set()
        while not self.release.is_set():
            await asyncio.sleep(0.001)
        return await super().add_signup_credential(credential)


@pytest.mark.anyio
async def test_drain_signups_waits_for_save_on_another_event_loop() -> None:
    """drain_signups awaits a signup save running on another loop thread, as with sharded server loops."""
    store = _ThreadGatedSignupStore()
    service = PasskeyService(PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), store)
    key = ec.generate_private_key(ec.SECP256R1())
    started = await service.begin_signup(ORIGIN, binding="signup-session", user_name="erin", tenant_id="company")

    async def save_signup() -> PasskeySignupResult:
        return await service.finish_signup(
            started.challenge_id,
            _registration(key, started.public_key.challenge),
            binding="signup-session",
            create_account=lambda _handle, _credential: Principal(subject="erin-1", tenant_id="company"),
            tenant_id="company",
        )

    shard = asyncio.new_event_loop()
    thread = threading.Thread(target=shard.run_forever, daemon=True)
    thread.start()
    try:
        save = asyncio.run_coroutine_threadsafe(save_signup(), shard)
        with anyio.fail_after(10):
            assert await anyio.to_thread.run_sync(partial(store.entered.wait, 5))
            assert service.pending_signup_count == 1
            drain = asyncio.create_task(service.drain_signups())
            try:
                await asyncio.sleep(0.05)
                assert not drain.done()
            finally:
                store.release.set()
            await drain
            result = await asyncio.wrap_future(save)
        assert result.principal == Principal(subject="erin-1", tenant_id="company")
        assert service.pending_signup_count == 0
    finally:
        store.release.set()
        shard.call_soon_threadsafe(shard.stop)
        await anyio.to_thread.run_sync(partial(thread.join, 5))
        shard.close()


@pytest.mark.anyio
async def test_signup_telemetry_and_lazy_export(monkeypatch: pytest.MonkeyPatch) -> None:
    """Signup ceremonies emit OpenTelemetry counter data and PasskeySignupResult lazily re-exports from auth."""
    assert PasskeySignupResult is DirectPasskeySignupResult

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr(opentelemetry.metrics, "get_meter", provider.get_meter)
    try:
        service = PasskeyService(
            PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,)), MemoryPasskeyStore()
        )
        key = ec.generate_private_key(ec.SECP256R1())

        with pytest.raises(PasskeyError):
            await service.begin_signup(ORIGIN, binding="signup-session", user_name="   ")

        started_ok = await service.begin_signup(ORIGIN, binding="signup-session", user_name="alice")
        await service.finish_signup(
            started_ok.challenge_id,
            _registration(key, started_ok.public_key.challenge, credential_id=b"telemetry-ok"),
            binding="signup-session",
            create_account=lambda _handle, _cred: Principal(subject="alice-1"),
        )

        started_bad = await service.begin_signup(ORIGIN, binding="signup-session", user_name="bob")
        with pytest.raises(PasskeyError):
            await service.finish_signup(
                started_bad.challenge_id,
                _registration(key, started_bad.public_key.challenge, corrupt_attestation=True),
                binding="signup-session",
                create_account=lambda _handle, _cred: Principal(subject="bob-1"),
            )

        started_err = await service.begin_signup(ORIGIN, binding="signup-session", user_name="carol")

        def fail_create(_handle: bytes, _cred: PasskeyCredential) -> Principal:
            msg = "storage unavailable"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError, match="storage unavailable"):
            await service.finish_signup(
                started_err.challenge_id,
                _registration(key, started_err.public_key.challenge, credential_id=b"telemetry-err"),
                binding="signup-session",
                create_account=fail_create,
            )

        metrics_data = reader.get_metrics_data()
        assert metrics_data is not None
        counts: dict[tuple[str, str], int | float] = {}
        for resource_metrics in metrics_data.resource_metrics:
            for scope_metrics in resource_metrics.scope_metrics:
                for metric in scope_metrics.metrics:
                    if metric.name == "vertebra.auth.passkeys.ceremonies":
                        for point in metric.data.data_points:
                            assert isinstance(point, NumberDataPoint)
                            assert point.attributes is not None
                            ceremony = str(point.attributes.get("ceremony"))
                            outcome = str(point.attributes.get("outcome"))
                            counts[(ceremony, outcome)] = point.value

        assert counts == {
            ("signup_options", "rejected"): 1,
            ("signup_options", "success"): 3,
            ("signup_verify", "success"): 1,
            ("signup_verify", "rejected"): 1,
            ("signup_verify", "error"): 1,
        }
    finally:
        provider.shutdown()


def _cose_ec2_key(key: ec.EllipticCurvePrivateKey) -> bytes:
    coordinates = key.public_key().public_numbers()
    return cbor2.dumps(
        {1: 2, 3: -7, -1: 1, -2: coordinates.x.to_bytes(32, "big"), -3: coordinates.y.to_bytes(32, "big")}
    )


def _build_auth_data(
    credential_id: bytes,
    public_key_cbor: bytes,
    *,
    verified: bool = True,
    aaguid: bytes = b"\x00" * 16,
) -> bytes:
    return (
        hashlib.sha256(RP_ID.encode()).digest()
        + bytes([0x45 if verified else 0x41])
        + bytes(4)
        + aaguid
        + len(credential_id).to_bytes(2, "big")
        + credential_id
        + public_key_cbor
    )


def _registration_from_attestation(
    challenge: str,
    attestation_obj: dict[str, Any],
    *,
    credential_id: bytes = CREDENTIAL,
    origin: str = ORIGIN,
) -> PasskeyRegistrationCredential:
    client_data = _client_data(challenge, "webauthn.create", origin)
    return PasskeyRegistrationCredential(
        id=_b64(credential_id),
        raw_id=_b64(credential_id),
        response=PasskeyRegistrationResponse(
            client_data_json=_b64(client_data),
            attestation_object=_b64(cbor2.dumps(attestation_obj)),
            transports=("internal",),
        ),
    )


def _issue_cert(
    subject_cn: str,
    subject_public_key: Any,
    issuer_name: x509.Name,
    issuer_key: Any,
    *,
    now: datetime,
    valid_from_offset: timedelta = timedelta(days=-1),
    valid_to_offset: timedelta = timedelta(days=30),
    is_ca: bool = False,
    extensions: tuple[tuple[x509.ExtensionType, bool], ...] = (),
) -> x509.Certificate:
    builder = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subject_cn)]))
        .issuer_name(issuer_name)
        .public_key(subject_public_key)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now + valid_from_offset)
        .not_valid_after(now + valid_to_offset)
        .add_extension(x509.BasicConstraints(ca=is_ca, path_length=None), critical=True)
    )
    for ext, critical in extensions:
        builder = builder.add_extension(ext, critical=critical)
    return builder.sign(issuer_key, hashes.SHA256())


def _apple_nonce_extension(auth_data: bytes, client_data_bytes: bytes) -> x509.UnrecognizedExtension:
    nonce = hashlib.sha256(auth_data + hashlib.sha256(client_data_bytes).digest()).digest()
    der_value = b"\x30\x24\xa1\x22\x04\x20" + nonce
    return x509.UnrecognizedExtension(x509.ObjectIdentifier("1.2.840.113635.100.8.2"), der_value)


def _generate_ca_pair(
    now: datetime,
) -> tuple[ec.EllipticCurvePrivateKey, x509.Certificate, bytes]:
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Vertebra Test Root CA")])
    ca_cert = _issue_cert("Vertebra Test Root CA", ca_key.public_key(), ca_name, ca_key, now=now, is_ca=True)
    return ca_key, ca_cert, ca_cert.public_bytes(serialization.Encoding.PEM)


def test_passkey_config_defaults_and_validation() -> None:
    """PasskeyConfig preserves strict defaults and rejects malformed policy inputs."""
    default_cfg = PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,))
    assert default_cfg.resident_key == "required"
    assert default_cfg.user_verification == "required"
    assert default_cfg.attestation == "none"
    assert default_cfg.allowed_attestation_formats == ()
    assert default_cfg.trusted_attestation_roots_pem == ()
    assert default_cfg.allow_self_attestation is True

    default_cred = _stored_credential(CREDENTIAL, "alice", b"handle")
    assert default_cred.attestation_format == "none"
    assert default_cred.attestation_type == "none"

    invalid_cases: tuple[dict[str, Any], ...] = (
        {"resident_key": "always"},
        {"user_verification": "always"},
        {"attestation": "strict"},
        {"allowed_attestation_formats": ("",)},
        {"allowed_attestation_formats": (" packed",)},
        {"trusted_attestation_roots_pem": ("   ",)},
    )
    for invalid_kwargs in invalid_cases:
        with pytest.raises(ValueError):
            PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), **invalid_kwargs)

    with pytest.raises(ValueError, match="valid PEM"):
        PasskeyService(
            PasskeyConfig(
                rp_id=RP_ID,
                rp_name="Inventory",
                origins=(ORIGIN,),
                trusted_attestation_roots_pem=(b"not-a-pem-cert",),
            ),
            MemoryPasskeyStore(),
        )


@pytest.mark.anyio
@pytest.mark.parametrize("resident_key", ["required", "preferred", "discouraged"])
@pytest.mark.parametrize("user_verification", ["required", "preferred", "discouraged"])
@pytest.mark.parametrize("attestation", ["none", "indirect", "direct", "enterprise"])
async def test_passkey_policy_option_generation(
    resident_key: Literal["required", "preferred", "discouraged"],
    user_verification: Literal["required", "preferred", "discouraged"],
    attestation: Literal["none", "indirect", "direct", "enterprise"],
) -> None:
    """begin_registration, begin_signup, and begin_authentication emit configured policies."""
    config = PasskeyConfig(
        rp_id=RP_ID,
        rp_name="Inventory",
        origins=(ORIGIN,),
        resident_key=resident_key,
        user_verification=user_verification,
        attestation=attestation,
    )
    service = PasskeyService(config, MemoryPasskeyStore())

    reg = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    signup = await service.begin_signup(ORIGIN, binding="signup", user_name="bob")
    auth = await service.begin_authentication(ORIGIN, binding="auth")

    for creation in (reg, signup):
        sel = creation.public_key.authenticator_selection
        assert sel.resident_key == resident_key
        assert sel.require_resident_key is (resident_key == "required")
        assert sel.user_verification == user_verification
        assert creation.public_key.attestation == attestation
    assert auth.public_key.user_verification == user_verification


@pytest.mark.anyio
@pytest.mark.parametrize("user_verification", ["required", "preferred", "discouraged"])
async def test_user_verification_policy_enforcement(
    user_verification: Literal["required", "preferred", "discouraged"],
) -> None:
    """Registration and assertion allow uv=False only when user_verification is not required."""
    config = PasskeyConfig(
        rp_id=RP_ID,
        rp_name="Inventory",
        origins=(ORIGIN,),
        user_verification=user_verification,
    )
    service = PasskeyService(config, MemoryPasskeyStore())
    key = ec.generate_private_key(ec.SECP256R1())
    reg = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    proof = _registration(key, reg.public_key.challenge, verified=False)

    if user_verification == "required":
        with pytest.raises(PasskeyError):
            await service.finish_registration(reg.challenge_id, proof, PRINCIPAL, binding="reg")
        return

    saved = await service.finish_registration(reg.challenge_id, proof, PRINCIPAL, binding="reg")
    assert saved.attestation_format == "none"
    auth = await service.begin_authentication(ORIGIN, binding="auth", tenant_id="company")
    principal = await service.finish_authentication(
        auth.challenge_id,
        _assertion(key, auth.public_key.challenge, reg.public_key.user.id, 1, verified=False),
        binding="auth",
        tenant_id="company",
    )
    assert principal == PRINCIPAL


@pytest.mark.anyio
@pytest.mark.parametrize("attestation_policy", ["indirect", "direct", "enterprise"])
async def test_non_none_attestation_rejects_none_format(
    attestation_policy: Literal["indirect", "direct", "enterprise"],
) -> None:
    """Indirect, direct, and enterprise attestation policies reject fmt='none' registrations."""
    service = PasskeyService(
        PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), attestation=attestation_policy),
        MemoryPasskeyStore(),
    )
    key = ec.generate_private_key(ec.SECP256R1())

    reg = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    with pytest.raises(PasskeyError, match="attestation is required"):
        await service.finish_registration(
            reg.challenge_id,
            _registration(key, reg.public_key.challenge),
            PRINCIPAL,
            binding="reg",
        )

    signup = await service.begin_signup(ORIGIN, binding="signup", user_name="bob")
    calls = 0

    def create_account(_handle: bytes, _cred: PasskeyCredential) -> Principal:
        nonlocal calls
        calls += 1
        return PRINCIPAL

    with pytest.raises(PasskeyError, match="attestation is required"):
        await service.finish_signup(
            signup.challenge_id,
            _registration(key, signup.public_key.challenge),
            binding="signup",
            create_account=create_account,
        )
    assert calls == 0


@pytest.mark.anyio
async def test_none_attestation_accepts_allowed_non_none_and_enforces_allowlist() -> None:
    """Policy attestation='none' ignores non-none statements unless excluded by allowed_attestation_formats."""
    key = ec.generate_private_key(ec.SECP256R1())
    auth_data = _build_auth_data(CREDENTIAL, _cose_ec2_key(key))
    packed_obj = {"fmt": "packed", "attStmt": {"alg": -7, "sig": b"unverified"}, "authData": auth_data}

    permissive = PasskeyService(
        PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), attestation="none"),
        MemoryPasskeyStore(),
    )
    reg = await permissive.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    saved = await permissive.finish_registration(
        reg.challenge_id,
        _registration_from_attestation(reg.public_key.challenge, packed_obj),
        PRINCIPAL,
        binding="reg",
    )
    assert saved.attestation_format == "none"
    assert saved.attestation_type == "none"

    strict = PasskeyService(
        PasskeyConfig(
            rp_id=RP_ID,
            rp_name="Inventory",
            origins=(ORIGIN,),
            attestation="none",
            allowed_attestation_formats=("none",),
        ),
        MemoryPasskeyStore(),
    )
    reg_strict = await strict.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    with pytest.raises(PasskeyError, match="not allowed"):
        await strict.finish_registration(
            reg_strict.challenge_id,
            _registration_from_attestation(reg_strict.public_key.challenge, packed_obj),
            PRINCIPAL,
            binding="reg",
        )


@pytest.mark.anyio
@pytest.mark.parametrize("tamper_mode", ["valid", "bad_sig", "wrong_alg", "disallowed_self", "ecdaa"])
async def test_packed_self_attestation(tamper_mode: str) -> None:
    """Packed self-attestation verifies signatures, COSE algorithm parity, and allow_self_attestation."""
    config = PasskeyConfig(
        rp_id=RP_ID,
        rp_name="Inventory",
        origins=(ORIGIN,),
        attestation="direct",
        allow_self_attestation=tamper_mode != "disallowed_self",
    )
    service = PasskeyService(config, MemoryPasskeyStore())
    key = ec.generate_private_key(ec.SECP256R1())
    reg = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    auth_data = _build_auth_data(CREDENTIAL, _cose_ec2_key(key))
    client_data = _client_data(reg.public_key.challenge, "webauthn.create")
    sig_input = auth_data + hashlib.sha256(client_data).digest()
    sig = key.sign(sig_input, ec.ECDSA(hashes.SHA256()))
    if tamper_mode == "bad_sig":
        sig = bytes([sig[0] ^ 0xFF]) + sig[1:]
    att_stmt: dict[str, Any] = {"alg": -35 if tamper_mode == "wrong_alg" else -7, "sig": sig}
    if tamper_mode == "ecdaa":
        att_stmt["ecdaaKeyId"] = b"ecdaa-key"
    cred = _registration_from_attestation(
        reg.public_key.challenge,
        {"fmt": "packed", "attStmt": att_stmt, "authData": auth_data},
    )

    if tamper_mode != "valid":
        with pytest.raises(PasskeyError):
            await service.finish_registration(reg.challenge_id, cred, PRINCIPAL, binding="reg")
        return

    saved = await service.finish_registration(reg.challenge_id, cred, PRINCIPAL, binding="reg")
    assert saved.attestation_format == "packed"
    assert saved.attestation_type == "self"


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["valid", "tampered_sig", "untrusted_ca", "expired_cert", "bad_intermediate"])
async def test_packed_x5c_attestation_and_root_chain(mode: str) -> None:
    """Packed x5c attestation validates signatures, certificate validity windows, and root chains."""
    now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    ca_key, ca_cert, ca_pem = _generate_ca_pair(now)
    other_key, other_cert, _ = _generate_ca_pair(now)
    inter_key = ec.generate_private_key(ec.SECP256R1())
    inter_cert = _issue_cert(
        "Vertebra Intermediate",
        inter_key.public_key(),
        ca_cert.subject,
        ca_key,
        now=now,
        is_ca=mode != "bad_intermediate",
    )
    att_key = ec.generate_private_key(ec.SECP256R1())
    att_cert = _issue_cert(
        "Authenticator Leaf",
        att_key.public_key(),
        other_cert.subject if mode == "untrusted_ca" else inter_cert.subject,
        other_key if mode == "untrusted_ca" else inter_key,
        now=now,
        valid_to_offset=timedelta(hours=-1) if mode == "expired_cert" else timedelta(days=30),
    )

    config = PasskeyConfig(
        rp_id=RP_ID,
        rp_name="Inventory",
        origins=(ORIGIN,),
        attestation="enterprise",
        allowed_attestation_formats=("packed",),
        trusted_attestation_roots_pem=(ca_pem,),
    )
    service = PasskeyService(config, MemoryPasskeyStore(), clock=now.timestamp)
    cred_key = ec.generate_private_key(ec.SECP256R1())
    signup = await service.begin_signup(ORIGIN, binding="signup", user_name="alice", tenant_id="company")
    auth_data = _build_auth_data(CREDENTIAL, _cose_ec2_key(cred_key))
    client_data = _client_data(signup.public_key.challenge, "webauthn.create")
    sig = att_key.sign(auth_data + hashlib.sha256(client_data).digest(), ec.ECDSA(hashes.SHA256()))
    if mode == "tampered_sig":
        sig = sig[:-1] + bytes([sig[-1] ^ 0xFF])
    x5c = (
        [att_cert.public_bytes(serialization.Encoding.DER)]
        if mode == "untrusted_ca"
        else [att_cert.public_bytes(serialization.Encoding.DER), inter_cert.public_bytes(serialization.Encoding.DER)]
    )
    cred = _registration_from_attestation(
        signup.public_key.challenge,
        {"fmt": "packed", "attStmt": {"alg": -7, "sig": sig, "x5c": x5c}, "authData": auth_data},
    )

    if mode != "valid":
        with pytest.raises(PasskeyError):
            await service.finish_signup(
                signup.challenge_id,
                cred,
                binding="signup",
                create_account=lambda _handle, _c: PRINCIPAL,
                tenant_id="company",
            )
        return

    result = await service.finish_signup(
        signup.challenge_id,
        cred,
        binding="signup",
        create_account=lambda _handle, _c: PRINCIPAL,
        tenant_id="company",
    )
    assert result.credential.attestation_format == "packed"
    assert result.credential.attestation_type == "basic"


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["valid", "tampered_sig", "untrusted_ca", "extra_cert", "non_p256_cert"])
async def test_fido_u2f_attestation(mode: str) -> None:
    """FIDO-U2F attestation checks single P-256 certificate, signature base, and root trust."""
    now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    ca_key, ca_cert, ca_pem = _generate_ca_pair(now)
    other_key, other_cert, _ = _generate_ca_pair(now)
    if mode == "non_p256_cert":
        att_key: Any = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    else:
        att_key = ec.generate_private_key(ec.SECP256R1())
    att_cert = _issue_cert(
        "U2F Leaf",
        att_key.public_key(),
        other_cert.subject if mode == "untrusted_ca" else ca_cert.subject,
        other_key if mode == "untrusted_ca" else ca_key,
        now=now,
    )

    config = PasskeyConfig(
        rp_id=RP_ID,
        rp_name="Inventory",
        origins=(ORIGIN,),
        attestation="direct",
        trusted_attestation_roots_pem=(ca_pem,),
    )
    service = PasskeyService(config, MemoryPasskeyStore(), clock=now.timestamp)
    cred_key = ec.generate_private_key(ec.SECP256R1())
    reg = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    auth_data = _build_auth_data(CREDENTIAL, _cose_ec2_key(cred_key))
    client_data = _client_data(reg.public_key.challenge, "webauthn.create")
    coords = cred_key.public_key().public_numbers()
    u2f_pub = b"\x04" + coords.x.to_bytes(32, "big") + coords.y.to_bytes(32, "big")
    sig_base = b"\x00" + auth_data[:32] + hashlib.sha256(client_data).digest() + CREDENTIAL + u2f_pub
    sig = b"not-ecdsa-sig" if mode == "non_p256_cert" else att_key.sign(sig_base, ec.ECDSA(hashes.SHA256()))
    if mode == "tampered_sig":
        sig = sig[:-1] + bytes([sig[-1] ^ 0xFF])
    x5c = [att_cert.public_bytes(serialization.Encoding.DER)]
    if mode == "extra_cert":
        x5c.append(ca_cert.public_bytes(serialization.Encoding.DER))
    cred = _registration_from_attestation(
        reg.public_key.challenge,
        {"fmt": "fido-u2f", "attStmt": {"sig": sig, "x5c": x5c}, "authData": auth_data},
    )

    if mode != "valid":
        with pytest.raises(PasskeyError):
            await service.finish_registration(reg.challenge_id, cred, PRINCIPAL, binding="reg")
        return

    saved = await service.finish_registration(reg.challenge_id, cred, PRINCIPAL, binding="reg")
    assert saved.attestation_format == "fido-u2f"
    assert saved.attestation_type == "basic"


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["valid", "tampered_nonce", "missing_oid", "pubkey_mismatch", "untrusted_ca"])
async def test_apple_anonymous_attestation(mode: str) -> None:
    """Apple attestation validates OID 1.2.840.113635.100.8.2 nonce, key equality, and root trust."""
    now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    ca_key, ca_cert, ca_pem = _generate_ca_pair(now)
    other_key, other_cert, _ = _generate_ca_pair(now)
    cred_key = ec.generate_private_key(ec.SECP256R1())
    cert_pub_key = (
        ec.generate_private_key(ec.SECP256R1()).public_key() if mode == "pubkey_mismatch" else cred_key.public_key()
    )

    config = PasskeyConfig(
        rp_id=RP_ID,
        rp_name="Inventory",
        origins=(ORIGIN,),
        attestation="indirect",
        trusted_attestation_roots_pem=(ca_pem,),
    )
    service = PasskeyService(config, MemoryPasskeyStore(), clock=now.timestamp)
    reg = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    auth_data = _build_auth_data(CREDENTIAL, _cose_ec2_key(cred_key))
    client_data = _client_data(reg.public_key.challenge, "webauthn.create")
    ext_list: tuple[tuple[x509.ExtensionType, bool], ...] = ()
    if mode != "missing_oid":
        nonce_client_data = b"tampered" if mode == "tampered_nonce" else client_data
        ext_list = ((_apple_nonce_extension(auth_data, nonce_client_data), False),)

    leaf_cert = _issue_cert(
        "Apple Anonymous Leaf",
        cert_pub_key,
        other_cert.subject if mode == "untrusted_ca" else ca_cert.subject,
        other_key if mode == "untrusted_ca" else ca_key,
        now=now,
        extensions=ext_list,
    )
    cred = _registration_from_attestation(
        reg.public_key.challenge,
        {
            "fmt": "apple",
            "attStmt": {"x5c": [leaf_cert.public_bytes(serialization.Encoding.DER)]},
            "authData": auth_data,
        },
    )

    if mode != "valid":
        with pytest.raises(PasskeyError):
            await service.finish_registration(reg.challenge_id, cred, PRINCIPAL, binding="reg")
        return

    saved = await service.finish_registration(reg.challenge_id, cred, PRINCIPAL, binding="reg")
    assert saved.attestation_format == "apple"
    assert saved.attestation_type == "anonca"


@pytest.mark.anyio
async def test_allowed_attestation_formats_and_unsupported_format_rejection() -> None:
    """Registration rejects unsupported formats and formats omitted from allowed_attestation_formats."""
    now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    ca_key, ca_cert, _ = _generate_ca_pair(now)
    cred_key = ec.generate_private_key(ec.SECP256R1())
    auth_data = _build_auth_data(CREDENTIAL, _cose_ec2_key(cred_key))

    service = PasskeyService(
        PasskeyConfig(
            rp_id=RP_ID,
            rp_name="Inventory",
            origins=(ORIGIN,),
            attestation="direct",
            allowed_attestation_formats=("packed", "tpm"),
        ),
        MemoryPasskeyStore(),
        clock=now.timestamp,
    )

    reg_u2f = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    u2f_cert = _issue_cert(
        "U2F", ec.generate_private_key(ec.SECP256R1()).public_key(), ca_cert.subject, ca_key, now=now
    )
    with pytest.raises(PasskeyError, match="not allowed"):
        await service.finish_registration(
            reg_u2f.challenge_id,
            _registration_from_attestation(
                reg_u2f.public_key.challenge,
                {
                    "fmt": "fido-u2f",
                    "attStmt": {"sig": b"sig", "x5c": [u2f_cert.public_bytes(serialization.Encoding.DER)]},
                    "authData": auth_data,
                },
            ),
            PRINCIPAL,
            binding="reg",
        )

    reg_tpm = await service.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    with pytest.raises(PasskeyError, match="Unsupported passkey attestation format"):
        await service.finish_registration(
            reg_tpm.challenge_id,
            _registration_from_attestation(
                reg_tpm.public_key.challenge,
                {"fmt": "tpm", "attStmt": {"ver": "2.0"}, "authData": auth_data},
            ),
            PRINCIPAL,
            binding="reg",
        )

    apple_no_roots = PasskeyService(
        PasskeyConfig(rp_id=RP_ID, rp_name="Inventory", origins=(ORIGIN,), attestation="direct"),
        MemoryPasskeyStore(),
        clock=now.timestamp,
    )
    reg_apple = await apple_no_roots.begin_registration(PRINCIPAL, ORIGIN, binding="reg", user_name="alice")
    apple_client_data = _client_data(reg_apple.public_key.challenge, "webauthn.create")
    apple_leaf = _issue_cert(
        "Apple Leaf No Root",
        cred_key.public_key(),
        ca_cert.subject,
        ca_key,
        now=now,
        extensions=((_apple_nonce_extension(auth_data, apple_client_data), False),),
    )
    saved_apple = await apple_no_roots.finish_registration(
        reg_apple.challenge_id,
        _registration_from_attestation(
            reg_apple.public_key.challenge,
            {
                "fmt": "apple",
                "attStmt": {"x5c": [apple_leaf.public_bytes(serialization.Encoding.DER)]},
                "authData": auth_data,
            },
        ),
        PRINCIPAL,
        binding="reg",
    )
    assert saved_apple.attestation_format == "apple"
    assert saved_apple.attestation_type == "anonca"
