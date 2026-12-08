"""Execution context, caller identity extraction, cancellation, and progress reporting.

This module unifies caller identities from mTLS client certificates, Google Cloud IAP,
JWT claims, and ASGI/Litestar connections into an immutable CallerIdentity passed across
all agentic operations via AgentContext.
"""

import asyncio
import contextvars
from collections.abc import Callable, Coroutine, Iterable, Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, Self
from urllib.parse import quote

import anyio
import msgspec

from vertebra.agent.core.identity import IdentityRequest
from vertebra.utils.validation import FrozenDict

if TYPE_CHECKING:
    from vertebra.agent.core.identity import IdentitySource

__all__ = [
    "AgentContext",
    "CallerIdentity",
    "CancellationToken",
    "LoweredHeaders",
    "ProgressCallback",
    "ProgressReporter",
    "bind_agent_context",
    "current_agent_context",
    "enter_request_task",
    "freeze_request_meta",
    "reset_agent_context",
    "sanitize_user_snapshot",
]


class LoweredHeaders(dict[str, str]):
    """Header mapping whose names are lower case, built once at the request edge.

    Attributes:
        duplicates: Lower-case names that arrived more than once; the mapping keeps the last value.
    """

    duplicates: frozenset[str] = frozenset()

    @classmethod
    def from_pairs(cls, pairs: Iterable[tuple[str, str]], *, lowered: bool = False) -> Self:
        """Build the mapping from header pairs.

        Args:
            pairs: Header name and value pairs in arrival order.
            lowered: Whether the names are already lower case, as native request headers are.

        Returns:
            The mapping, keeping the last value per name and recording repeated names.
        """
        headers = cls()
        repeated: set[str] = set()
        for name, value in pairs:
            key = name if lowered else name.lower()
            if key in headers:
                repeated.add(key)
            headers[key] = value
        headers.duplicates = frozenset(repeated)
        return headers

    def without(self, name: str) -> Self:
        """Return a copy without ``name``, keeping the recorded duplicates."""
        copy = type(self)((key, value) for key, value in self.items() if key != name)
        copy.duplicates = self.duplicates
        return copy


async def enter_request_task() -> None:
    """Yield once when a native handler runs outside an asyncio task.

    The native ingress steps each handler coroutine with ``PyIter_Send`` outside any task and
    in the shared ambient ``contextvars`` context. The yield moves the rest of the request into
    a task for two reasons: ``anyio`` primitives (thread offload, task groups, timeouts) need a
    current task, and ``bind_agent_context`` before the first suspension would set the
    caller's context in the ambient context, where the next stepped request would read it
    through ``AgentContext.current()``. Code already running in a task returns at once.
    """
    try:
        if asyncio.current_task() is not None:
            return
    except RuntimeError:
        pass
    await asyncio.sleep(0)


class CallerIdentity(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized caller identity extracted from mTLS, IAP, JWT, or ASGI connection state."""

    user_id: str | None = None
    """Primary subject identifier from the verified token or user record."""
    email: str | None = None
    """Verified caller email address when present."""
    tenant_id: str = "default"
    """Tenant isolation identifier."""
    roles: tuple[str, ...] = ()
    """Assigned authorization roles."""
    scopes: tuple[str, ...] = ()
    """Granted OAuth or OIDC scopes."""
    auth_scheme: Literal["mtls", "iap", "jwt", "connection", "anonymous"] = "anonymous"
    """Authentication mechanism that established this identity."""
    client_cert_subject: str | None = None
    """Verified client certificate subject when authenticated via mTLS."""
    identity_source: str | None = None
    """Upstream federated identity provider or sign-in source identifier."""
    workforce_identity: str | None = None
    """Federated workforce pool identity claim when present."""
    iam_principal: str | None = None
    """Explicit IAM or workload principal URI claim when present."""
    hd: str | None = None
    """Hosted domain claim when present."""
    azp: str | None = None
    """Authorized party claim when present."""
    additional_claims: dict[str, Any] = msgspec.field(default_factory=FrozenDict)
    """Immutable mapping of configured additional claims extracted from the token."""

    @property
    def is_authenticated(self) -> bool:
        """Return True when the caller identity carries a non-blank authenticated principal."""
        return (
            self._non_blank(self.user_id) is not None
            or self._non_blank(self.iam_principal) is not None
            or self._non_blank(self.client_cert_subject) is not None
            or self._non_blank(self.email) is not None
        )

    def owner_key(self) -> str | None:
        """Derive a canonical percent-encoded storage isolation key for the authenticated principal."""
        principal = (
            self._non_blank(self.user_id)
            or self._non_blank(self.iam_principal)
            or self._non_blank(self.email)
            or self._non_blank(self.client_cert_subject)
        )
        if principal is None:
            return None
        tenant = self._non_blank(self.tenant_id) or "default"
        return f"{quote(tenant, safe='')}:{quote(principal, safe='')}"

    @staticmethod
    def _non_blank(value: str | None) -> str | None:
        if isinstance(value, str):
            stripped = value.strip()
            if stripped:
                return stripped
        return None


class CancellationToken:
    """Cooperative cancellation token backed by an anyio Event.

    The event is created by the first ``wait_cancelled`` call, so a request that never
    waits on cancellation does not pay for one.
    """

    def __init__(self) -> None:
        self._event: anyio.Event | None = None
        self._cancelled = False
        self._reason: str = ""

    @property
    def is_cancelled(self) -> bool:
        """Return True if cancellation has been signalled."""
        return self._cancelled

    @property
    def reason(self) -> str:
        """Return the cancellation reason message."""
        return self._reason

    def cancel(self, reason: str = "") -> None:
        """Signal cancellation to all listeners."""
        self._reason = reason
        self._cancelled = True
        event = self._event
        if event is not None:
            event.set()

    def raise_if_cancelled(self) -> None:
        """Raise an anyio cancellation exception if cancellation was requested."""
        if self._cancelled:
            cancelled_exc = anyio.get_cancelled_exc_class()
            raise cancelled_exc()

    def _read_cancelled(self) -> bool:
        return self._cancelled

    async def wait_cancelled(self) -> None:
        """Wait asynchronously until cancellation is signalled.

        The event is published before the flag is read again, so a ``cancel`` that lands
        between the two either sees the event and sets it or is seen here.
        """
        if self._read_cancelled():
            return
        event = self._event
        if event is None:
            event = self._event = anyio.Event()
            if self._read_cancelled():
                return
        await event.wait()


type ProgressCallback = Callable[[dict[str, Any]], Coroutine[Any, Any, None]]


class ProgressReporter:
    """Emits notifications/progress payloads to an active SSE stream or callback."""

    def __init__(
        self,
        callback: ProgressCallback | None = None,
        progress_token: str | int | None = None,
    ) -> None:
        self.callback = callback
        self.progress_token = progress_token

    async def report(
        self,
        progress: float,
        total: float | None = None,
        message: str | None = None,
    ) -> None:
        """Emit a progress update if a progress_token and callback are present."""
        if self.callback is None or self.progress_token is None:
            return

        payload: dict[str, Any] = {
            "progressToken": self.progress_token,
            "progress": progress,
        }
        if total is not None:
            payload["total"] = total
        if message is not None:
            payload["message"] = message

        await self.callback(payload)


class AgentContext:
    """Execution context carrying caller identity, cancellation token, and progress reporter."""

    def __init__(
        self,
        identity: CallerIdentity | None = None,
        *,
        session_id: str | None = None,
        turn_id: str | None = None,
        cancellation_token: CancellationToken | None = None,
        progress_reporter: ProgressReporter | None = None,
        trace_context: Any = None,
        metadata: dict[str, Any] | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> None:
        self.identity = identity if identity is not None else _ANONYMOUS_IDENTITY
        self.session_id = session_id
        self.turn_id = turn_id
        self.cancellation_token = cancellation_token if cancellation_token is not None else CancellationToken()
        self.progress_reporter = progress_reporter if progress_reporter is not None else ProgressReporter()
        self.trace_context = trace_context
        self.metadata = metadata if metadata is not None else {}
        self.meta: Mapping[str, Any] | None = meta

    @classmethod
    def current(cls) -> "AgentContext | None":
        """Return the currently bound AgentContext for this task, or None."""
        return current_agent_context()

    @classmethod
    def from_headers(
        cls,
        headers: Mapping[str, str],
        *,
        identity_source: "IdentitySource | None" = None,
        peer: str | None = None,
        raw_path: str | None = None,
        user: Any = None,
        auth: Any = None,
        session_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> "AgentContext":
        """Construct context using trusted application identity and an optional proxy policy.

        Args:
            headers: Request headers; a :class:`LoweredHeaders` is used without lowering again.
            identity_source: Application identity resolver.
            peer: Immediate peer address.
            raw_path: Raw ASCII request target path without consulting Host or forwarded headers.
            user: Authenticated framework user.
            auth: Framework authentication state carrying roles and scopes.
            session_id: Session identifier.
            metadata: Initial request metadata.

        Returns:
            The request context.
        """
        lowered: Mapping[str, str] = (
            headers
            if type(headers) is LoweredHeaders
            else LoweredHeaders.from_pairs((str(key), str(value)) for key, value in headers.items())
        )
        if identity_source is None and user is None and auth is None:
            bearer = lowered.get("authorization", "").lower().startswith("bearer ")
            return cls(
                identity=_BEARER_IDENTITY if bearer else _ANONYMOUS_IDENTITY,
                session_id=session_id,
                metadata=metadata,
            )
        identity = CallerIdentity()
        if identity_source is not None:
            identity = (
                identity_source.resolve(IdentityRequest(headers=lowered, peer=peer, raw_path=raw_path)) or identity
            )
        user_id = CallerIdentity._non_blank(identity.user_id)
        email = CallerIdentity._non_blank(identity.email)
        roles = list(_coerce_str_items(identity.roles))
        scopes = list(_coerce_str_items(identity.scopes))
        scheme = identity.auth_scheme
        if scheme == "anonymous" and lowered.get("authorization", "").lower().startswith("bearer "):
            scheme = "jwt"
        if user is not None:
            user_map = sanitize_user_snapshot(user) if isinstance(user, Mapping) else None
            raw_id = (
                user_map.get("id")
                if user_map is not None
                else getattr(user, "id", user if isinstance(user, str) else None)
            )
            if raw_id is not None:
                candidate_id = str(raw_id).strip()
                if candidate_id:
                    user_id = candidate_id
            raw_email = user_map.get("email") if user_map is not None else getattr(user, "email", None)
            if email is None and raw_email is not None:
                candidate_email = str(raw_email).strip()
                if candidate_email:
                    email = candidate_email
            raw_user_roles = user_map.get("roles") if user_map is not None else getattr(user, "roles", None)
            roles.extend(_coerce_str_items(raw_user_roles))
            raw_user_scopes = user_map.get("scopes") if user_map is not None else getattr(user, "scopes", None)
            scopes.extend(_coerce_str_items(raw_user_scopes))
            if scheme == "anonymous" and (user_id is not None or email is not None):
                scheme = "connection"
        if auth is not None:
            auth_map = sanitize_user_snapshot(auth) if isinstance(auth, Mapping) else None
            raw_auth_roles = auth_map.get("roles") if auth_map is not None else getattr(auth, "roles", None)
            raw_auth_scopes = auth_map.get("scopes") if auth_map is not None else getattr(auth, "scopes", None)
            roles.extend(_coerce_str_items(raw_auth_roles))
            scopes.extend(_coerce_str_items(raw_auth_scopes))
        sanitized_claims = FrozenDict.from_mapping(sanitize_user_snapshot(identity.additional_claims))
        return cls(
            identity=msgspec.structs.replace(
                identity,
                user_id=user_id,
                email=email,
                roles=tuple(sorted(set(roles))),
                scopes=tuple(sorted(set(scopes))),
                auth_scheme=scheme,
                additional_claims=sanitized_claims,
            ),
            session_id=session_id,
            metadata=metadata,
        )

    @classmethod
    def from_scope(cls, scope: Mapping[str, Any], *, identity_source: "IdentitySource | None" = None) -> "AgentContext":
        """Construct context from authenticated ASGI scope state and its immediate peer."""
        client = scope.get("client")
        raw_path = cls._decode_raw_path(scope.get("raw_path"))
        if raw_path is None and isinstance(scope.get("path"), str):
            raw_path = scope["path"]
        return cls.from_headers(
            cls._headers(scope.get("headers", {})),
            identity_source=identity_source,
            peer=client[0] if client else None,
            raw_path=raw_path,
            user=scope.get("user"),
            auth=scope.get("auth"),
        )

    @classmethod
    def from_wsgi_environ(
        cls, environ: Mapping[str, Any], *, identity_source: "IdentitySource | None" = None
    ) -> "AgentContext":
        """Construct context from WSGI authentication state and its immediate peer."""
        headers = {
            key[5:].replace("_", "-").lower(): str(value) for key, value in environ.items() if key.startswith("HTTP_")
        }
        if "CONTENT_TYPE" in environ:
            headers["content-type"] = str(environ["CONTENT_TYPE"])
        return cls.from_headers(
            headers, identity_source=identity_source, peer=environ.get("REMOTE_ADDR"), user=environ.get("REMOTE_USER")
        )

    @classmethod
    def from_request(
        cls,
        request_or_connection: Any,
        *,
        identity_source: "IdentitySource | None" = None,
        session_id: str | None = None,
        turn_id: str | None = None,
        progress_token: str | int | None = None,
        progress_callback: ProgressCallback | None = None,
    ) -> "AgentContext":
        """Construct context without evaluating framework authentication properties."""
        scope = getattr(request_or_connection, "scope", None)
        context = (
            cls.from_scope(scope, identity_source=identity_source)
            if isinstance(scope, Mapping)
            else cls.from_headers(
                cls._headers(getattr(request_or_connection, "headers", {})),
                identity_source=identity_source,
                raw_path=cls._decode_raw_path(getattr(request_or_connection, "raw_path", None)),
            )
        )
        context.session_id = session_id
        context.turn_id = turn_id
        context.progress_reporter = ProgressReporter(callback=progress_callback, progress_token=progress_token)
        return context

    def fork(self) -> "AgentContext":
        """Copy request state with independent cancellation and mutable metadata."""
        return type(self)(
            identity=self.identity,
            session_id=self.session_id,
            turn_id=self.turn_id,
            progress_reporter=self.progress_reporter,
            trace_context=self.trace_context,
            metadata=dict(self.metadata),
            meta=self.meta,
        )

    @staticmethod
    def _headers(raw: Any) -> LoweredHeaders:
        """Normalize mappings and ASGI header pairs using latin-1 decoding while recording duplicates."""
        pairs = raw.items() if isinstance(raw, Mapping) else raw
        return LoweredHeaders.from_pairs(
            (
                key.decode("latin-1") if isinstance(key, bytes) else str(key),
                value.decode("latin-1") if isinstance(value, bytes) else str(value),
            )
            for key, value in pairs
        )

    @staticmethod
    def _decode_raw_path(raw: Any) -> str | None:
        """Decode a raw ASCII path value from bytes or str, returning None when absent or non-ASCII."""
        if isinstance(raw, bytes):
            try:
                return raw.decode("ascii")
            except UnicodeDecodeError:
                return None
        if isinstance(raw, str):
            return raw
        return None


def current_agent_context() -> AgentContext | None:
    """Return the currently bound AgentContext for this task, or None."""
    return _CURRENT_AGENT_CONTEXT.get()


def bind_agent_context(ctx: AgentContext) -> contextvars.Token[AgentContext | None]:
    """Bind an AgentContext to the current execution task."""
    return _CURRENT_AGENT_CONTEXT.set(ctx)


_FREEZABLE_CONTAINERS = (Mapping, list, tuple, set)
type _FreezeKind = Literal["mapping", "sequence", "set"]


def freeze_request_meta(value: Any) -> Any:
    """Iteratively freeze nested mappings, lists, tuples, and sets while rejecting cyclic containers."""
    if not isinstance(value, _FREEZABLE_CONTAINERS):
        return value
    root: dict[str, Any] = {"v": value}
    seen: set[int] = set()
    stack: list[tuple[Any, Any, Any, _FreezeKind | None, int]] = [(root, "v", value, None, 0)]
    while stack:
        parent, key, current, kind, source_id = stack.pop()
        if kind is not None:
            seen.discard(source_id)
            if kind == "mapping":
                parent[key] = FrozenDict(current)
            elif kind == "set":
                parent[key] = frozenset(current)
            else:
                parent[key] = tuple(current)
            continue
        obj_id = id(current)
        if obj_id in seen:
            msg = "Cyclic reference in request metadata"
            raise ValueError(msg)
        seen.add(obj_id)
        if isinstance(current, Mapping):
            copied: dict[Any, Any] = {}
            stack.append((parent, key, copied, "mapping", obj_id))
            for child_key, item in current.items():
                copied[child_key] = item
                if isinstance(item, _FREEZABLE_CONTAINERS):
                    stack.append((copied, child_key, item, None, 0))
        elif isinstance(current, (list, tuple)):
            copied_seq = list(current)
            stack.append((parent, key, copied_seq, "sequence", obj_id))
            for idx, item in enumerate(copied_seq):
                if isinstance(item, _FREEZABLE_CONTAINERS):
                    stack.append((copied_seq, idx, item, None, 0))
        elif isinstance(current, set):
            copied_set = list(current)
            stack.append((parent, key, copied_set, "set", obj_id))
            for idx, item in enumerate(copied_set):
                if isinstance(item, _FREEZABLE_CONTAINERS):
                    stack.append((copied_set, idx, item, None, 0))
    return root["v"]


def sanitize_user_snapshot(mapping: Mapping[Any, Any]) -> dict[str, Any]:
    """Return a shallow mapping copy with ``__``-prefixed keys removed."""
    return {str(key): value for key, value in mapping.items() if not (isinstance(key, str) and key.startswith("__"))}


def reset_agent_context(token: contextvars.Token[AgentContext | None]) -> None:
    """Restore the context value preceding a binding."""
    _CURRENT_AGENT_CONTEXT.reset(token)


_ANONYMOUS_IDENTITY: Final = CallerIdentity()
_BEARER_IDENTITY: Final = CallerIdentity(auth_scheme="jwt")
_CURRENT_AGENT_CONTEXT: contextvars.ContextVar[AgentContext | None] = contextvars.ContextVar(
    "current_agent_context",
    default=None,
)


def _coerce_str_items(raw: Any) -> tuple[str, ...]:
    """Normalize role or scope fields across None, strings, bytes, iterables, and non-iterables."""
    if raw is None or isinstance(raw, (bytes, bytearray, memoryview, Mapping)):
        return ()
    if isinstance(raw, str):
        stripped = raw.strip()
        return (stripped,) if stripped else ()
    if not isinstance(raw, Iterable):
        return ()
    items: list[str] = []
    for entry in raw:
        if entry is None or isinstance(entry, (bytes, bytearray, memoryview)):
            continue
        text = str(entry).strip()
        if text:
            items.append(text)
    return tuple(items)
