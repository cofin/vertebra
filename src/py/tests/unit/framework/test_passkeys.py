"""Exercise real WebAuthn key creation, assertions, and atomic replay protection."""

import base64
import hashlib

import anyio
import cbor2
import msgspec
import pytest
import webauthn
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from webauthn.helpers.structs import (
    AuthenticatorSelectionCriteria,
    ResidentKeyRequirement,
    UserVerificationRequirement,
)

from vertebra._vertebra import Request
from vertebra.framework import Vertebra
from vertebra.framework._app import _make_handler_id
from vertebra.framework.auth import PasskeyPlugin
from vertebra.framework.auth.passkeys import (
    PasskeyAssertion,
    PasskeyAssertionResponse,
    PasskeyConfig,
    PasskeyError,
    PasskeyMemoryStore,
    PasskeyRegistrationCredential,
    PasskeyRegistrationResponse,
    PasskeyService,
)
from vertebra.framework.di import TypeDependency
from vertebra.framework.security import Principal
from vertebra.server._handler_spec import compile_handler_spec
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


def _registration(key: ec.EllipticCurvePrivateKey, challenge: str) -> PasskeyRegistrationCredential:
    coordinates = key.public_key().public_numbers()
    public_key = cbor2.dumps(
        {1: 2, 3: -7, -1: 1, -2: coordinates.x.to_bytes(32, "big"), -3: coordinates.y.to_bytes(32, "big")}
    )
    auth_data = (
        hashlib.sha256(RP_ID.encode()).digest()
        + bytes([0x45])
        + bytes(4)
        + bytes(16)
        + len(CREDENTIAL).to_bytes(2, "big")
        + CREDENTIAL
        + public_key
    )
    attestation = cbor2.dumps({"fmt": "none", "attStmt": {}, "authData": auth_data})
    return PasskeyRegistrationCredential(
        id=_b64(CREDENTIAL),
        raw_id=_b64(CREDENTIAL),
        response=PasskeyRegistrationResponse(
            client_data_json=_b64(_client_data(challenge, "webauthn.create")),
            attestation_object=_b64(attestation),
            transports=("internal",),
        ),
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
    first = PasskeyMemoryStore()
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
    service = PasskeyService(config, PasskeyMemoryStore(), clock=lambda: time)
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
    store = PasskeyMemoryStore()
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
    service = PasskeyService(config, PasskeyMemoryStore(max_pending=2), clock=lambda: time)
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
    service = PasskeyService(config, PasskeyMemoryStore())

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


class _CountingPasskeyStore(PasskeyMemoryStore):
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
    service = PasskeyService(config, PasskeyMemoryStore())
    with pytest.raises(ValueError, match="not both"):
        PasskeyPlugin(service, PasskeyMemoryStore())
