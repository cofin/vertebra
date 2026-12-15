"""WebAuthn ceremonies with application-owned challenge and credential storage."""

import asyncio
import base64
import hashlib
import hmac
import inspect
import logging
import math
import re
import secrets
import threading
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from functools import partial, wraps
from typing import TYPE_CHECKING, Annotated, Any, Concatenate, Literal, Protocol
from urllib.parse import urlsplit

import msgspec
from anyio import CancelScope, to_thread

from vertebra.framework.di import Provider
from vertebra.framework.expiring_store import ExpiringStore
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.security import Principal
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.framework.config import AppConfig

__all__ = (
    "MemoryPasskeyStore",
    "PasskeyAssertion",
    "PasskeyAssertionResponse",
    "PasskeyAuthenticationStart",
    "PasskeyChallenge",
    "PasskeyConfig",
    "PasskeyCredential",
    "PasskeyError",
    "PasskeyPlugin",
    "PasskeyRegistrationCredential",
    "PasskeyRegistrationResponse",
    "PasskeyRegistrationStart",
    "PasskeyService",
    "PasskeySignupResult",
    "PasskeyStore",
)


class PasskeyError(ValueError):
    """Raised when a WebAuthn ceremony cannot be completed."""


class PasskeyConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configure a relying party, exact browser or Android origins, and challenge lifetime."""

    rp_id: str
    rp_name: str
    origins: tuple[str, ...]
    challenge_ttl_seconds: int = 300
    signup_drain_timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        """Reject an invalid relying party, origin, or drain timeout before serving ceremonies."""
        if not self.rp_name.strip() or len(self.rp_id) > 253 or not _RP_ID.fullmatch(self.rp_id):
            raise ValueError("Passkeys require a relying party name and canonical domain")
        if self.challenge_ttl_seconds <= 0 or not self.origins or len(set(self.origins)) != len(self.origins):
            raise ValueError("Passkeys require a positive challenge lifetime and unique origins")
        if not math.isfinite(self.signup_drain_timeout_seconds) or self.signup_drain_timeout_seconds <= 0:
            raise ValueError("Passkey signup drain timeout must be a positive number of seconds")
        for origin in self.origins:
            if _ANDROID_ORIGIN.fullmatch(origin):
                continue
            parts = urlsplit(origin)
            host = parts.hostname
            authority = host if parts.port is None else f"{host}:{parts.port}"
            if (
                host is None
                or (host != self.rp_id and not host.endswith(f".{self.rp_id}"))
                or (parts.scheme != "https" and (parts.scheme, host) != ("http", "localhost"))
                or origin != f"{parts.scheme}://{authority}"
            ):
                raise ValueError("Passkey origins must be exact origins under the relying party domain")


class PasskeyRegistrationResponse(
    msgspec.Struct, frozen=True, gc=False, kw_only=True, rename="camel", omit_defaults=True
):
    """Browser or native registration response bytes encoded as base64url."""

    client_data_json: "_ClientData" = msgspec.field(name="clientDataJSON")
    attestation_object: Annotated[str, msgspec.Meta(min_length=2, max_length=131072)]
    transports: tuple[str, ...] = ()


class PasskeyRegistrationCredential(msgspec.Struct, frozen=True, gc=False, kw_only=True, rename="camel"):
    """Registration credential returned by a platform authenticator."""

    id: "_CredentialID"
    raw_id: "_CredentialID"
    response: PasskeyRegistrationResponse
    type: Literal["public-key"] = "public-key"


class PasskeyAssertionResponse(msgspec.Struct, frozen=True, gc=False, kw_only=True, rename="camel", omit_defaults=True):
    """Authenticator assertion with the discoverable credential's opaque user handle."""

    client_data_json: "_ClientData" = msgspec.field(name="clientDataJSON")
    authenticator_data: Annotated[str, msgspec.Meta(min_length=2, max_length=16384)]
    signature: Annotated[str, msgspec.Meta(min_length=2, max_length=4096)]
    user_handle: Annotated[str, msgspec.Meta(min_length=2, max_length=86)] | None = None


class PasskeyAssertion(msgspec.Struct, frozen=True, gc=False, kw_only=True, rename="camel"):
    """Assertion credential returned by a platform authenticator."""

    id: "_CredentialID"
    raw_id: "_CredentialID"
    response: PasskeyAssertionResponse
    type: Literal["public-key"] = "public-key"


class PasskeyRegistrationStart(msgspec.Struct, frozen=True, gc=False, rename="camel"):
    """Opaque registration transaction ID and platform WebAuthn creation options."""

    challenge_id: str
    public_key: "_CreationOptions"


class PasskeyAuthenticationStart(msgspec.Struct, frozen=True, gc=False, rename="camel"):
    """Opaque authentication transaction ID and platform WebAuthn assertion options."""

    challenge_id: str
    public_key: "_RequestOptions"


class PasskeyChallenge(msgspec.Struct, frozen=True, gc=False, kw_only=True, repr_omit_defaults=True):
    """Server-side challenge and the trusted context allowed to finish the ceremony."""

    challenge_id: str
    operation: "_Operation"
    challenge: bytes
    origin: str
    rp_id: str
    binding_digest: bytes
    tenant_id: str | None
    subject: str | None
    expires_at: float
    user_handle: bytes | None = None


class PasskeyCredential(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Verified credential and the owner, public key, and counter state to persist."""

    id: bytes
    rp_id: str
    tenant_id: str | None
    subject: str
    user_handle: bytes
    public_key: bytes
    sign_count: int
    device_type: str
    backed_up: bool
    revision: int = 0


class PasskeySignupResult(msgspec.Struct, frozen=True, kw_only=True):
    """Verified account principal and persisted passkey credential produced by signup."""

    principal: Principal
    credential: PasskeyCredential


class PasskeyStore(Protocol):
    """Persistence contract for shareable challenge and credential storage."""

    async def get_or_create_user_handle(self, rp_id: str, tenant_id: str | None, subject: str) -> bytes:
        """Atomically return the stable random handle for an account in this relying party."""
        ...

    async def put_challenge(self, challenge: PasskeyChallenge, *, now: float) -> None:
        """Store a grant without replacing an existing challenge ID."""

    async def consume_challenge(
        self,
        challenge_id: str,
        *,
        operation: "_Operation",
        rp_id: str,
        binding_digest: bytes,
        tenant_id: str | None,
        subject: str | None,
        now: float,
    ) -> PasskeyChallenge | None:
        """Atomically return and remove an unexpired grant matching every supplied field."""

    async def add_credential(self, credential: PasskeyCredential) -> bool:
        """Insert a credential only if its relying party and ID are unused."""
        ...

    async def add_signup_credential(self, credential: PasskeyCredential) -> bool:
        """Bind a new account's user handle and insert its first credential in one atomic step.

        Args:
            credential: Verified credential whose subject, tenant, and user handle name the new account.

        Returns:
            ``True`` when the binding and credential are stored, or ``False`` without writing anything
            when the relying party already stores the credential ID.

        Raises:
            PasskeyError: Without writing anything, when the subject already holds a different user
                handle or another subject in the same relying party and tenant owns this handle.
        """
        ...

    async def get_credential(self, rp_id: str, credential_id: bytes) -> PasskeyCredential | None:
        """Look up a credential by relying party and ID."""

    async def update_credential(self, previous: PasskeyCredential, credential: PasskeyCredential) -> bool:
        """Atomically replace the credential if its current revision matches the previous record."""
        ...


class MemoryPasskeyStore:
    """Process-local passkey storage for testing and single-process applications."""

    def __init__(self, *, max_pending: int = 4096) -> None:
        """Limit the number of outstanding challenges."""
        if max_pending <= 0:
            raise ValueError("Passkey challenge capacity must be positive")
        self._lock = threading.Lock()
        self._challenges = ExpiringStore[str, PasskeyChallenge](max_entries=max_pending)
        self._credentials: dict[tuple[str, bytes], PasskeyCredential] = {}
        self._user_handles: dict[tuple[str, str | None, str], bytes] = {}
        self._handle_owners: dict[tuple[str, str | None, bytes], str] = {}

    async def get_or_create_user_handle(self, rp_id: str, tenant_id: str | None, subject: str) -> bytes:
        """Create a random handle once for each account and reuse it across credentials."""
        key = (rp_id, tenant_id, subject)
        with self._lock:
            handle = self._user_handles.get(key)
            if handle is None:
                handle = secrets.token_bytes(32)
                self._user_handles[key] = handle
                self._handle_owners[(rp_id, tenant_id, handle)] = subject
            return handle

    async def put_challenge(self, challenge: PasskeyChallenge, *, now: float) -> None:
        """Reserve a slot after expired grants leave in expiry order."""
        if not self._challenges.put(challenge.challenge_id, challenge, expires_at=challenge.expires_at, now=now):
            raise PasskeyError("Passkey challenge could not be created")

    async def consume_challenge(
        self,
        challenge_id: str,
        *,
        operation: "_Operation",
        rp_id: str,
        binding_digest: bytes,
        tenant_id: str | None,
        subject: str | None,
        now: float,
    ) -> PasskeyChallenge | None:
        """Consume the grant under a lock after validating all trusted context."""

        def matches(grant: PasskeyChallenge) -> bool:
            return (grant.operation, grant.rp_id, grant.tenant_id, grant.subject) == (
                operation,
                rp_id,
                tenant_id,
                subject,
            ) and hmac.compare_digest(grant.binding_digest, binding_digest)

        return self._challenges.take(challenge_id, now=now, match=matches)

    async def add_credential(self, credential: PasskeyCredential) -> bool:
        """Reject duplicate credentials across subjects and tenants of a relying party."""
        key = (credential.rp_id, credential.id)
        with self._lock:
            if key in self._credentials:
                return False
            self._credentials[key] = credential
            return True

    async def add_signup_credential(self, credential: PasskeyCredential) -> bool:
        """Bind the handle and insert the credential atomically within this process."""
        credential_key = (credential.rp_id, credential.id)
        subject_key = (credential.rp_id, credential.tenant_id, credential.subject)
        owner_key = (credential.rp_id, credential.tenant_id, credential.user_handle)
        with self._lock:
            if credential_key in self._credentials:
                return False
            existing = self._user_handles.get(subject_key)
            owner = self._handle_owners.get(owner_key)
            if (existing is not None and not hmac.compare_digest(existing, credential.user_handle)) or (
                owner is not None and owner != credential.subject
            ):
                raise PasskeyError("Passkey user handle conflict")
            self._user_handles[subject_key] = credential.user_handle
            self._handle_owners[owner_key] = credential.subject
            self._credentials[credential_key] = credential
            return True

    async def get_credential(self, rp_id: str, credential_id: bytes) -> PasskeyCredential | None:
        """Return the current stored record."""
        with self._lock:
            return self._credentials.get((rp_id, credential_id))

    async def update_credential(self, previous: PasskeyCredential, credential: PasskeyCredential) -> bool:
        """Persist authenticator state if no verification changed it concurrently."""
        key = (previous.rp_id, previous.id)
        with self._lock:
            if self._credentials.get(key) != previous:
                return False
            self._credentials[key] = credential
            return True


class PasskeyPlugin(InitPlugin):
    """Init plugin registering PasskeyService in application state and dependency injection.

    On application shutdown the plugin awaits in-flight signup saves through
    ``PasskeyService.drain_signups``. The plugin never closes the store. A caller that passes a store with a close method closes it
    after the applications that share it have shut down.
    """

    __slots__ = ("_dependency_key", "_service", "_state_key")

    def __init__(
        self,
        service_or_config: "PasskeyService | PasskeyConfig",
        store: PasskeyStore | None = None,
        *,
        clock: Callable[[], float] = time.time,
        dependency_key: str = "passkeys",
        state_key: str = "passkeys",
    ) -> None:
        """Initialize the passkey plugin from a PasskeyService or PasskeyConfig and optional store."""
        if isinstance(service_or_config, PasskeyService):
            if store is not None:
                msg = "PasskeyPlugin accepts either a PasskeyService instance or (PasskeyConfig, store), not both"
                raise ValueError(msg)
            self._service = service_or_config
        else:
            resolved_store = store if store is not None else MemoryPasskeyStore()
            self._service = PasskeyService(service_or_config, resolved_store, clock=clock)
        self._dependency_key = dependency_key
        self._state_key = state_key

    @property
    def service(self) -> "PasskeyService":
        """Managed PasskeyService instance."""
        return self._service

    @property
    def config(self) -> PasskeyConfig:
        """Relying party and origin configuration bound to the service."""
        return self._service.config

    @property
    def store(self) -> PasskeyStore:
        """Backing passkey challenge and credential store."""
        return self._service.store

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register PasskeyService and PasskeyConfig in application state and DI."""
        app_config.state[self._state_key] = self._service
        app_config.state[f"{self._state_key}_config"] = self._service.config
        app_config.dependencies.setdefault(
            PasskeyService,
            Provider.value(self._service, key=PasskeyService, scope="app"),
        )
        app_config.dependencies.setdefault(
            PasskeyConfig,
            Provider.value(self._service.config, key=PasskeyConfig, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._dependency_key,
            Provider.value(self._service, key=self._dependency_key, scope="app"),
        )
        app_config.on_shutdown.append(self._service.drain_signups)
        return app_config


def _record_ceremony[**P, T](
    name: str,
) -> Callable[
    [Callable[Concatenate["PasskeyService", P], Awaitable[T]]],
    Callable[Concatenate["PasskeyService", P], Awaitable[T]],
]:
    def decorate(
        operation: Callable[Concatenate["PasskeyService", P], Awaitable[T]],
    ) -> Callable[Concatenate["PasskeyService", P], Awaitable[T]]:
        @wraps(operation)
        async def measured(service: "PasskeyService", /, *args: P.args, **kwargs: P.kwargs) -> T:
            try:
                result = await operation(service, *args, **kwargs)
            except PasskeyError:
                service._count(name, "rejected")
                raise
            except Exception:
                service._count(name, "error")
                raise
            service._count(name, "success")
            return result

        return measured

    return decorate


class PasskeyService:
    """Generate discoverable passkeys and verify one-time registration and sign-in proofs."""

    def __init__(self, config: PasskeyConfig, store: PasskeyStore, *, clock: Callable[[], float] = time.time) -> None:
        """Use the optional WebAuthn verifier and the caller's persistence backend."""
        self._webauthn = ensure_module("webauthn", extra="passkeys", install_package="webauthn")
        self._webauthn_types = ensure_module("webauthn.helpers.structs", extra="passkeys", install_package="webauthn")
        self._invalid_proof: type[Exception] = ensure_module(
            "webauthn.helpers.exceptions", extra="passkeys", install_package="webauthn"
        ).WebAuthnException
        self._config = config
        self._store = store
        self._clock = clock
        self._signup_tasks: set[asyncio.Task[PasskeyCredential]] = set()
        self._signup_tasks_lock = threading.Lock()
        metrics = import_optional("opentelemetry.metrics")
        self._counter = None
        if metrics is not None:
            with suppress(Exception):
                self._counter = metrics.get_meter("vertebra.auth").create_counter(
                    "vertebra.auth.passkeys.ceremonies", unit="{ceremony}"
                )

    @property
    def config(self) -> PasskeyConfig:
        """Relying party, origin, and challenge lifetime configuration."""
        return self._config

    @property
    def store(self) -> PasskeyStore:
        """Backing passkey challenge and credential persistence store."""
        return self._store

    @property
    def pending_signup_count(self) -> int:
        """Number of signup saves that ``finish_signup`` started and that are still running."""
        with self._signup_tasks_lock:
            return len(self._signup_tasks)

    @_record_ceremony("registration_options")
    async def begin_registration(
        self, principal: Principal, origin: str, *, binding: str, user_name: str, display_name: str | None = None
    ) -> PasskeyRegistrationStart:
        """Issue creation options to an already authenticated account."""
        if not principal.subject or not user_name.strip():
            raise PasskeyError("Passkey registration requires an authenticated account and user name")
        grant = self._challenge("registration", origin, binding, principal.tenant_id, principal.subject)
        user_handle = await self._store.get_or_create_user_handle(grant.rp_id, principal.tenant_id, principal.subject)
        grant = msgspec.structs.replace(grant, user_handle=user_handle)
        result = self._build_creation_options(grant, user_handle, user_name, display_name)
        await self._store.put_challenge(grant, now=self._clock())
        return PasskeyRegistrationStart(grant.challenge_id, result)

    @_record_ceremony("registration_verify")
    async def finish_registration(
        self, challenge_id: str, credential: PasskeyRegistrationCredential, principal: Principal, *, binding: str
    ) -> PasskeyCredential:
        """Consume a registration grant, verify attestation, then insert the credential."""
        grant = await self._consume(challenge_id, "registration", binding, principal.tenant_id, principal.subject)
        if grant.user_handle is None:
            raise PasskeyError("Passkey challenge is invalid or expired")
        verified = await self._verify_registration_proof(grant, credential)
        saved = PasskeyCredential(
            id=verified.credential_id,
            rp_id=grant.rp_id,
            tenant_id=principal.tenant_id,
            subject=principal.subject,
            user_handle=grant.user_handle,
            public_key=verified.credential_public_key,
            sign_count=verified.sign_count,
            device_type=verified.credential_device_type.value,
            backed_up=verified.credential_backed_up,
        )
        if not await self._store.add_credential(saved):
            raise PasskeyError("Passkey registration proof is invalid")
        return saved

    @_record_ceremony("signup_options")
    async def begin_signup(
        self,
        origin: str,
        *,
        binding: str,
        user_name: str,
        display_name: str | None = None,
        tenant_id: str | None = None,
    ) -> PasskeyRegistrationStart:
        """Issue creation options to start a passwordless account signup ceremony."""
        if not user_name.strip():
            raise PasskeyError("Passkey signup requires a user name")
        grant = self._challenge("signup", origin, binding, tenant_id, None)
        user_handle = secrets.token_bytes(32)
        grant = msgspec.structs.replace(grant, user_handle=user_handle)
        result = self._build_creation_options(grant, user_handle, user_name, display_name)
        await self._store.put_challenge(grant, now=self._clock())
        return PasskeyRegistrationStart(grant.challenge_id, result)

    @_record_ceremony("signup_verify")
    async def finish_signup(
        self,
        challenge_id: str,
        credential: PasskeyRegistrationCredential,
        *,
        binding: str,
        create_account: Callable[[bytes, PasskeyCredential], Awaitable[Principal] | Principal],
        discard_account: Callable[[Principal], Awaitable[None] | None] | None = None,
        tenant_id: str | None = None,
    ) -> PasskeySignupResult:
        """Consume a signup grant, verify attestation, create the account, and persist the credential.

        After ``create_account`` returns a ``Principal``, the service validates it and calls
        ``PasskeyStore.add_signup_credential`` once to bind the user handle and insert the
        credential. If either step fails, ``discard_account(principal)`` is invoked (awaiting if
        awaitable) as a compensating cleanup action. Exceptions raised by ``discard_account`` are
        logged and never mask the original signup error.

        Once ``create_account`` returns, cancelling the calling task does not interrupt the store
        write or ``discard_account``: both run to completion, and the cancellation is then
        re-raised. A loop-wide cancellation that cancels every task, such as a forced shutdown
        drain, can still interrupt the store write, so the store's own atomicity decides the outcome.
        The store write and ``discard_account`` run in a separate task that receives a copy of the
        caller's context. Pass a shared transaction to the store as an object or through
        a context variable, never through state keyed on the current task, such as
        ``async_scoped_session(scopefunc=asyncio.current_task)``.

        For SQL-backed stores sharing a database with the application's account table, run account
        creation and ``add_signup_credential`` in one database transaction so partial failures roll
        back atomically; use ``discard_account`` when account and passkey storage span separate
        backends.

        Args:
            challenge_id: Single-use signup transaction identifier returned by ``begin_signup``.
            credential: Browser or platform attestation credential payload.
            binding: Session binding value matching the original ``begin_signup`` call.
            create_account: Sync or async callback creating the application account and returning its ``Principal``.
            discard_account: Optional sync or async compensating callback invoked to remove an orphaned account if
                principal validation or ``add_signup_credential`` fails after ``create_account`` returns.
            tenant_id: Optional tenant scope matching the original ``begin_signup`` call.

        Returns:
            ``PasskeySignupResult`` pairing the created ``Principal`` with the persisted ``PasskeyCredential``.

        Raises:
            PasskeyError: When the signup challenge, attestation, principal, handle binding, or credential fails.
        """
        grant = await self._consume(challenge_id, "signup", binding, tenant_id, None)
        if grant.user_handle is None:
            raise PasskeyError("Passkey challenge is invalid or expired")
        verified = await self._verify_registration_proof(grant, credential)
        if await self._store.get_credential(grant.rp_id, verified.credential_id) is not None:
            raise PasskeyError("Passkey registration proof is invalid")
        provisional = PasskeyCredential(
            id=verified.credential_id,
            rp_id=grant.rp_id,
            tenant_id=grant.tenant_id,
            subject="",
            user_handle=grant.user_handle,
            public_key=verified.credential_public_key,
            sign_count=verified.sign_count,
            device_type=verified.credential_device_type.value,
            backed_up=verified.credential_backed_up,
        )
        created = create_account(grant.user_handle, provisional)
        principal = await created if inspect.isawaitable(created) else created
        saved = await self._persist_signup_to_completion(provisional, principal, discard_account)
        return PasskeySignupResult(principal=principal, credential=saved)

    @_record_ceremony("authentication_options")
    async def begin_authentication(
        self, origin: str, *, binding: str, tenant_id: str | None = None, subject: str | None = None
    ) -> PasskeyAuthenticationStart:
        """Issue assertion options for discoverable sign-in within the selected tenant."""
        grant = self._challenge("authentication", origin, binding, tenant_id, subject)
        options = self._webauthn.generate_authentication_options(
            rp_id=grant.rp_id,
            challenge=grant.challenge,
            timeout=self._config.challenge_ttl_seconds * 1000,
            user_verification=self._webauthn_types.UserVerificationRequirement.REQUIRED,
        )
        result = self._request_options(options)
        await self._store.put_challenge(grant, now=self._clock())
        return PasskeyAuthenticationStart(grant.challenge_id, result)

    @_record_ceremony("authentication_verify")
    async def finish_authentication(
        self,
        challenge_id: str,
        assertion: PasskeyAssertion,
        *,
        binding: str,
        tenant_id: str | None = None,
        subject: str | None = None,
    ) -> Principal:
        """Verify a single-use assertion and return the stored subject and tenant."""
        grant = await self._consume(challenge_id, "authentication", binding, tenant_id, subject)
        try:
            self._validate_client_data(assertion.response.client_data_json)
            credential_id = self._decode_base64url(assertion.raw_id, max_length=1364)
            user_handle = self._decode_base64url(assertion.response.user_handle, max_length=86)
        except (ValueError, TypeError):
            raise PasskeyError("Passkey assertion is invalid") from None
        saved = await self._store.get_credential(grant.rp_id, credential_id)
        if (
            saved is None
            or saved.tenant_id != grant.tenant_id
            or (subject is not None and saved.subject != subject)
            or not hmac.compare_digest(user_handle, saved.user_handle)
        ):
            raise PasskeyError("Passkey assertion is invalid")
        try:
            verified = await to_thread.run_sync(
                partial(
                    self._webauthn.verify_authentication_response,
                    credential=msgspec.to_builtins(assertion),
                    expected_challenge=grant.challenge,
                    expected_rp_id=grant.rp_id,
                    expected_origin=grant.origin,
                    credential_public_key=saved.public_key,
                    credential_current_sign_count=saved.sign_count,
                    require_user_verification=True,
                )
            )
        except (self._invalid_proof, ValueError, TypeError):
            raise PasskeyError("Passkey assertion is invalid") from None
        if verified.credential_device_type.value != saved.device_type:
            raise PasskeyError("Passkey assertion is invalid")
        updated = msgspec.structs.replace(
            saved,
            sign_count=verified.new_sign_count,
            backed_up=verified.credential_backed_up,
            revision=saved.revision + 1,
        )
        if not await self._store.update_credential(saved, updated):
            raise PasskeyError("Passkey assertion is invalid")
        return Principal(subject=saved.subject, tenant_id=saved.tenant_id)

    async def drain_signups(self) -> None:
        """Wait for in-flight signup saves, then cancel and log any that outlast the drain timeout.

        ``PasskeyPlugin`` registers this method as an application shutdown hook. Call it from your
        own shutdown hook when you build ``PasskeyService`` without the plugin. Each save is awaited
        on the event loop that runs it, so saves started on other loop shards are drained too. A
        save still running after ``PasskeyConfig.signup_drain_timeout_seconds`` is logged at WARNING
        and cancelled, which runs ``discard_account`` as for any other failed store write.
        """
        with self._signup_tasks_lock:
            pending = list(self._signup_tasks)
        if not pending:
            return
        timeout = self._config.signup_drain_timeout_seconds
        current = asyncio.get_running_loop()
        by_loop: dict[asyncio.AbstractEventLoop, list[asyncio.Task[PasskeyCredential]]] = {}
        for task in pending:
            by_loop.setdefault(task.get_loop(), []).append(task)
        settles: list[Awaitable[None]] = []
        for loop, tasks in by_loop.items():
            if loop is current:
                settles.append(self._settle_signups(tasks, timeout))
            elif loop.is_running():
                settles.append(self._settle_signups_on(loop, tasks, timeout))
            else:
                self._abandon_signups(tasks, "its event loop is not running")
        await asyncio.gather(*settles)

    async def _persist_signup_to_completion(
        self,
        provisional: PasskeyCredential,
        principal: Principal,
        discard_account: Callable[[Principal], Awaitable[None] | None] | None,
    ) -> PasskeyCredential:
        """Run signup persistence and compensation to completion, then re-raise any caller cancellation."""
        task = asyncio.create_task(
            self._store_or_discard_signup(provisional, principal, discard_account),
            name=f"passkey-signup:{principal.subject}",
        )
        with self._signup_tasks_lock:
            self._signup_tasks.add(task)
        task.add_done_callback(self._forget_signup_task)
        cancelled: asyncio.CancelledError | None = None
        with CancelScope(shield=True):
            while not task.done():
                try:
                    await asyncio.wait((task,))
                except asyncio.CancelledError as error:
                    cancelled = error
        if cancelled is not None:
            if not task.cancelled():
                task.exception()
            raise cancelled
        return task.result()

    async def _store_or_discard_signup(
        self,
        provisional: PasskeyCredential,
        principal: Principal,
        discard_account: Callable[[Principal], Awaitable[None] | None] | None,
    ) -> PasskeyCredential:
        """Store the signup credential, or discard the new account when storing fails."""
        try:
            return await self._store_signup_credential(provisional, principal)
        except BaseException:
            if discard_account is not None:
                try:
                    cleanup = discard_account(principal)
                    if inspect.isawaitable(cleanup):
                        await cleanup
                except Exception:
                    _logger.warning(
                        "Passkey signup account discard failed for subject %r", principal.subject, exc_info=True
                    )
            raise

    def _forget_signup_task(self, task: asyncio.Task[PasskeyCredential]) -> None:
        """Stop tracking a signup save that finished or was abandoned."""
        with self._signup_tasks_lock:
            self._signup_tasks.discard(task)

    async def _settle_signups(self, tasks: list[asyncio.Task[PasskeyCredential]], timeout: float) -> None:
        """Wait on the owning loop for signup saves, then cancel and log those still running.

        Cancelled saves get a short grace period to run ``discard_account`` before shutdown moves on
        to close databases and other resources.
        """
        _, unfinished = await asyncio.wait(tasks, timeout=timeout)
        if not unfinished:
            return
        for task in unfinished:
            _logger.warning(
                "Passkey signup save %s did not finish within %.1f seconds of shutdown and is cancelled",
                task.get_name(),
                timeout,
            )
            task.cancel()
            self._forget_signup_task(task)
        await asyncio.wait(unfinished, timeout=_SIGNUP_DRAIN_GRACE_SECONDS)

    async def _settle_signups_on(
        self, loop: asyncio.AbstractEventLoop, tasks: list[asyncio.Task[PasskeyCredential]], timeout: float
    ) -> None:
        """Settle signup saves on another running loop, bounded by the drain timeout plus a grace period."""
        future = asyncio.run_coroutine_threadsafe(self._settle_signups(tasks, timeout), loop)
        try:
            await asyncio.wait_for(asyncio.wrap_future(future), timeout + 2 * _SIGNUP_DRAIN_GRACE_SECONDS)
        except TimeoutError:
            self._abandon_signups(tasks, "its event loop did not respond")

    def _abandon_signups(self, tasks: list[asyncio.Task[PasskeyCredential]], reason: str) -> None:
        """Log and stop tracking signup saves that this loop cannot await."""
        for task in tasks:
            _logger.warning("Passkey signup save %s is not awaited at shutdown because %s", task.get_name(), reason)
            self._forget_signup_task(task)

    async def _store_signup_credential(self, provisional: PasskeyCredential, principal: Principal) -> PasskeyCredential:
        """Validate the created principal, then bind its handle and store its credential in one write."""
        if not principal.subject or principal.tenant_id != provisional.tenant_id:
            raise PasskeyError("Passkey signup account creation failed")
        saved = msgspec.structs.replace(provisional, subject=principal.subject, tenant_id=principal.tenant_id)
        if not await self._store.add_signup_credential(saved):
            raise PasskeyError("Passkey registration proof is invalid")
        return saved

    def _build_creation_options(
        self, grant: PasskeyChallenge, user_handle: bytes, user_name: str, display_name: str | None
    ) -> "_CreationOptions":
        options = self._webauthn.generate_registration_options(
            rp_id=grant.rp_id,
            rp_name=self._config.rp_name,
            user_name=user_name,
            user_display_name=display_name,
            user_id=user_handle,
            challenge=grant.challenge,
            timeout=self._config.challenge_ttl_seconds * 1000,
            authenticator_selection=self._webauthn_types.AuthenticatorSelectionCriteria(
                resident_key=self._webauthn_types.ResidentKeyRequirement.REQUIRED,
                require_resident_key=True,
                user_verification=self._webauthn_types.UserVerificationRequirement.REQUIRED,
            ),
        )
        return self._creation_options(options)

    async def _verify_registration_proof(
        self, grant: PasskeyChallenge, credential: PasskeyRegistrationCredential
    ) -> Any:
        try:
            self._validate_client_data(credential.response.client_data_json)
            credential_id = self._decode_base64url(credential.raw_id, max_length=1364)
            verified = await to_thread.run_sync(
                partial(
                    self._webauthn.verify_registration_response,
                    credential=msgspec.to_builtins(credential),
                    expected_challenge=grant.challenge,
                    expected_rp_id=grant.rp_id,
                    expected_origin=grant.origin,
                    require_user_verification=True,
                )
            )
        except (self._invalid_proof, ValueError, TypeError):
            raise PasskeyError("Passkey registration proof is invalid") from None
        if verified.credential_id != credential_id:
            raise PasskeyError("Passkey registration proof is invalid")
        return verified

    def _count(self, ceremony: str, outcome: str) -> None:
        if self._counter is not None:
            with suppress(Exception):
                self._counter.add(1, {"ceremony": ceremony, "outcome": outcome})

    def _challenge(
        self, operation: "_Operation", origin: str, binding: str, tenant_id: str | None, subject: str | None
    ) -> PasskeyChallenge:
        if origin not in self._config.origins:
            raise PasskeyError("Passkey origin is not configured")
        return PasskeyChallenge(
            challenge_id=secrets.token_urlsafe(32),
            operation=operation,
            challenge=secrets.token_bytes(32),
            origin=origin,
            rp_id=self._config.rp_id,
            binding_digest=self._binding_digest(binding),
            tenant_id=tenant_id,
            subject=subject,
            expires_at=self._clock() + self._config.challenge_ttl_seconds,
        )

    async def _consume(
        self, challenge_id: str, operation: "_Operation", binding: str, tenant_id: str | None, subject: str | None
    ) -> PasskeyChallenge:
        grant = await self._store.consume_challenge(
            challenge_id,
            operation=operation,
            rp_id=self._config.rp_id,
            binding_digest=self._binding_digest(binding),
            tenant_id=tenant_id,
            subject=subject,
            now=self._clock(),
        )
        if grant is None or grant.origin not in self._config.origins:
            raise PasskeyError("Passkey challenge is invalid or expired")
        return grant

    @staticmethod
    def _binding_digest(binding: str) -> bytes:
        if not binding:
            raise PasskeyError("Passkey ceremonies require a session binding")
        return hashlib.sha256(binding.encode()).digest()

    @staticmethod
    def _encode_base64url(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

    @staticmethod
    def _decode_base64url(value: str | None, *, max_length: int) -> bytes:
        if value is None or len(value) > max_length or not _BASE64URL.fullmatch(value):
            raise ValueError("Invalid base64url field")
        data = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
        if PasskeyService._encode_base64url(data) != value:
            raise ValueError("Invalid base64url field")
        return data

    @staticmethod
    def _creation_options(options: Any) -> "_CreationOptions":
        """Build browser creation options from the WebAuthn library's registration options.

        Args:
            options: Object returned by ``webauthn.generate_registration_options``.

        Returns:
            Creation options with byte fields encoded as unpadded URL-safe base64.

        Raises:
            PasskeyError: If a field holds a value outside the discoverable, user-verified ceremony.
        """
        selection = options.authenticator_selection
        parameters = options.pub_key_cred_params
        if (
            selection is None
            or selection.resident_key is None
            or selection.resident_key.value != "required"
            or selection.require_resident_key is not True
            or selection.user_verification is None
            or selection.user_verification.value != "required"
            or options.attestation is None
            or options.attestation.value != "none"
            or any(parameter.type != "public-key" for parameter in parameters)
        ):
            raise PasskeyError("Passkey options are unsupported")
        return _CreationOptions(
            rp=_RelyingParty(options.rp.id, options.rp.name),
            user=_User(PasskeyService._encode_base64url(options.user.id), options.user.name, options.user.display_name),
            challenge=PasskeyService._encode_base64url(options.challenge),
            pub_key_cred_params=tuple(_Algorithm("public-key", int(parameter.alg)) for parameter in parameters),
            timeout=options.timeout,
            authenticator_selection=_Selection("required", True, "required"),
            attestation="none",
        )

    @staticmethod
    def _request_options(options: Any) -> "_RequestOptions":
        """Build browser assertion options from the WebAuthn library's authentication options.

        Args:
            options: Object returned by ``webauthn.generate_authentication_options``.

        Returns:
            Assertion options with the challenge encoded as unpadded URL-safe base64.

        Raises:
            PasskeyError: If the options do not require user verification.
        """
        if options.user_verification is None or options.user_verification.value != "required":
            raise PasskeyError("Passkey options are unsupported")
        return _RequestOptions(
            challenge=PasskeyService._encode_base64url(options.challenge),
            timeout=options.timeout,
            rp_id=options.rp_id,
            user_verification="required",
        )

    @staticmethod
    def _validate_client_data(value: str) -> None:
        client_data = decode_json(PasskeyService._decode_base64url(value, max_length=8192), type=dict[str, object])
        if client_data.get("crossOrigin", False) is not False:
            raise ValueError("Cross-origin frames are not eligible for this passkey ceremony")


_logger = logging.getLogger(__name__)
_SIGNUP_DRAIN_GRACE_SECONDS = 1.0
_RP_ID = re.compile(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)*[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_ANDROID_ORIGIN = re.compile(r"android:apk-key-hash:[A-Za-z0-9_-]{43}")
_BASE64URL = re.compile(r"[A-Za-z0-9_-]+")

type _Operation = Literal["registration", "authentication", "signup"]
_ClientData = Annotated[str, msgspec.Meta(min_length=2, max_length=8192)]
_CredentialID = Annotated[str, msgspec.Meta(min_length=2, max_length=1364)]


class _RelyingParty(msgspec.Struct, frozen=True, gc=False):
    id: str
    name: str


class _User(msgspec.Struct, frozen=True, gc=False, rename="camel"):
    id: str
    name: str
    display_name: str


class _Algorithm(msgspec.Struct, frozen=True, gc=False):
    type: Literal["public-key"]
    alg: int


class _Selection(msgspec.Struct, frozen=True, gc=False, rename="camel"):
    resident_key: Literal["required"]
    require_resident_key: Literal[True]
    user_verification: Literal["required"]


class _CreationOptions(msgspec.Struct, frozen=True, gc=False, rename="camel", kw_only=True):
    rp: _RelyingParty
    user: _User
    challenge: str
    pub_key_cred_params: tuple[_Algorithm, ...]
    timeout: int
    authenticator_selection: _Selection
    attestation: Literal["none"]


class _RequestOptions(msgspec.Struct, frozen=True, gc=False, rename="camel", kw_only=True):
    challenge: str
    timeout: int
    rp_id: str
    user_verification: Literal["required"]
