"""Opt-in stat and conditional writes for the Filesystems WG strawman."""

import base64
import binascii
import re
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from secrets import token_urlsafe
from threading import Lock
from typing import Any, Literal, Protocol
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.mcp.extensions import ExtensionBinding

__all__ = [
    "RESOURCE_OPERATIONS_EXTENSION",
    "RESOURCE_OPERATIONS_REVISION",
    "RESOURCE_OPERATIONS_SOURCE",
    "MemoryResourceOperations",
    "ResourceOperationAuthorizer",
    "ResourceOperationsBinding",
    "ResourceOperationsStore",
    "ResourceRevision",
]

RESOURCE_OPERATIONS_EXTENSION = "io.modelcontextprotocol/resource-operations"
RESOURCE_OPERATIONS_REVISION = "80238acb936513e74cb82359585215fe6299dd59"
RESOURCE_OPERATIONS_SOURCE = (
    "https://github.com/modelcontextprotocol/experimental-ext-filesystems/blob/"
    f"{RESOURCE_OPERATIONS_REVISION}/docs/proposals/resource-operations.md"
)

type ResourceOperation = Literal["stat", "create", "update", "delete"]
type ResourceScope = tuple[str, str]
type ResourceOperationAuthorizer = Callable[[ResourceOperation, str, AgentContext], bool | Awaitable[bool]]


class ResourceRevision(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Store one immutable revision and its inline bytes."""

    revision: str
    mime_type: str
    data: bytes
    last_modified: datetime


class ResourceOperationsStore(Protocol):
    """Provide one atomic compare-and-exchange for each caller and URI."""

    def get(self, scope: ResourceScope, uri: str) -> ResourceRevision | None:
        """Return the current record."""
        ...

    def compare_exchange(
        self, scope: ResourceScope, uri: str, revision: str | None, replacement: ResourceRevision | None
    ) -> tuple[bool, ResourceRevision | None]:
        """Apply a write on exact revision match, returning outcome and prior state."""
        ...


class MemoryResourceOperations:
    """Keep caller-scoped revisions in process with atomic conditional writes."""

    def __init__(self) -> None:
        self._records: dict[tuple[ResourceScope, str], ResourceRevision] = {}
        self._lock = Lock()

    def get(self, scope: ResourceScope, uri: str) -> ResourceRevision | None:
        """Read a caller-scoped resource."""
        with self._lock:
            return self._records.get((scope, uri))

    def compare_exchange(
        self, scope: ResourceScope, uri: str, revision: str | None, replacement: ResourceRevision | None
    ) -> tuple[bool, ResourceRevision | None]:
        """Compare and apply the replacement in one critical section."""
        key = (scope, uri)
        with self._lock:
            current = self._records.get(key)
            if (current.revision if current is not None else None) != revision:
                return False, current
            if replacement is None:
                self._records.pop(key, None)
            else:
                self._records[key] = replacement
            return True, current


class ResourceOperationsBinding:
    """Expose a registration-owned URI namespace and private resource revisions.

    Enable writes explicitly and provide application policy for every operation.
    Use read() to attach the same scoped data to an application's resources/read
    template. Directory reads and dynamic resource listings are outside this subset.
    """

    def __init__(
        self,
        namespace: str,
        store: ResourceOperationsStore,
        *,
        authorize: ResourceOperationAuthorizer,
        write: bool = False,
        max_bytes: int = 1024 * 1024,
    ) -> None:
        if not namespace.endswith("/") or not _canonical_resource_uri(namespace + "resource"):
            msg = "Resource operations require a canonical URI namespace with a trailing slash"
            raise ValueError(msg)
        if max_bytes <= 0 or not callable(authorize):
            msg = "Resource operations require an authorizer and a positive content limit"
            raise ValueError(msg)
        self._namespace = namespace
        self._store = store
        self._authorize = authorize
        self._write = write
        self._max_bytes = max_bytes

    def binding(self) -> ExtensionBinding:
        """Expose the four pinned draft methods under an exact opt-in revision."""
        return ExtensionBinding(
            identifier=RESOURCE_OPERATIONS_EXTENSION,
            revision=RESOURCE_OPERATIONS_REVISION,
            source=RESOURCE_OPERATIONS_SOURCE,
            methods={
                "resources/stat": self.stat,
                "resources/create": self.create,
                "resources/update": self.update,
                "resources/delete": self.delete,
            },
            routing_targets={f"resources/{method}": "uri" for method in _METHODS},
            experimental=True,
        )

    async def read(self, uri: str, context: AgentContext) -> ResourceRevision:
        """Read data under the same scope and authorization used by stat."""
        scope, uri = await self._authorize_target("stat", {"uri": uri}, context)
        resource = self._store.get(scope, uri)
        if resource is None:
            raise _resource_error(INVALID_PARAMS, "notFound", uri)
        return resource

    async def stat(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Return current metadata and its optimistic concurrency revision."""
        uri = params.get("uri")
        if not isinstance(uri, str):
            raise _resource_error(INVALID_PARAMS, "invalidUri", "")
        current = await self.read(uri, context)
        return {**_resource_metadata(uri, current), "ttlMs": 0, "cacheScope": "private"}

    async def create(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Create a resource only when no record exists at that URI."""
        return await self._mutate("create", params, context)

    async def update(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Replace a resource only when its revision matches."""
        return await self._mutate("update", params, context)

    async def delete(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Delete a resource only when its revision matches."""
        return await self._mutate("delete", params, context)

    async def _mutate(
        self, operation: ResourceOperation, params: Mapping[str, Any], context: AgentContext
    ) -> dict[str, Any]:
        scope, uri = await self._authorize_target(operation, params, context)
        expected = params.get("ifMatch")
        if operation == "create":
            expected = None
        elif not isinstance(expected, str) or not expected:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="ifMatch must be a non-empty revision"))
        latest = self._parse_contents(params.get("contents")) if operation != "delete" else None
        success, prior = self._store.compare_exchange(scope, uri, expected, latest)
        if not success:
            if prior is None:
                raise _resource_error(INVALID_PARAMS, "notFound", uri)
            reason = "alreadyExists" if operation == "create" else "revisionMismatch"
            raise _resource_error(-32010, reason, uri, prior.revision)
        change: dict[str, Any] = {
            "uri": uri,
            "effect": {"create": "created", "update": "updated", "delete": "deleted"}[operation],
        }
        result: dict[str, Any] = {"changes": [change]}
        if prior is not None:
            change["previousRevision"] = prior.revision
        if latest is not None:
            change["revision"] = latest.revision
            result.update(_resource_metadata(uri, latest))
        return result

    async def _authorize_target(
        self, operation: ResourceOperation, params: Mapping[str, Any], context: AgentContext
    ) -> tuple[ResourceScope, str]:
        uri = params.get("uri")
        if not isinstance(uri, str) or not _canonical_resource_uri(uri):
            raise _resource_error(INVALID_PARAMS, "invalidUri", uri if isinstance(uri, str) else "")
        if not uri.startswith(self._namespace) or (operation != "stat" and not self._write):
            raise _resource_error(-32011, "notSupported", uri)
        identity = context.identity
        principal = identity.user_id or identity.email or identity.client_cert_subject
        if principal is None:
            raise _resource_error(INVALID_PARAMS, "notFound", uri)
        if not await maybe_await(self._authorize(operation, uri, context)):
            raise _resource_error(INVALID_PARAMS, "notFound", uri)
        return (identity.tenant_id, principal), uri

    def _parse_contents(self, contents: Any) -> ResourceRevision:
        if not isinstance(contents, Mapping) or "uri" in contents or ("text" in contents) == ("blob" in contents):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="contents requires text or blob"))
        mime_type = contents.get("mimeType")
        if not isinstance(mime_type, str) or not mime_type:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="contents requires a MIME type"))
        if "text" in contents:
            text = contents["text"]
            if not isinstance(text, str) or len(text) > self._max_bytes:
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Invalid or oversized resource contents")
                )
            data = text.encode()
        else:
            blob = contents["blob"]
            if not isinstance(blob, str) or len(blob) > 4 * ((self._max_bytes + 2) // 3):
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Invalid or oversized resource contents")
                )
            try:
                data = base64.b64decode(blob, validate=True)
            except (ValueError, binascii.Error) as exc:
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Invalid or oversized resource contents")
                ) from exc
        if len(data) > self._max_bytes:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid or oversized resource contents"))
        return ResourceRevision(
            revision=token_urlsafe(18), mime_type=mime_type, data=data, last_modified=datetime.now(UTC)
        )


_SEGMENT = re.compile(r"[A-Za-z0-9_.~-]+")
_METHODS = ("stat", "create", "update", "delete")


def _canonical_resource_uri(uri: str) -> bool:
    try:
        parsed = urlsplit(uri)
    except ValueError:
        return False
    return (
        bool(parsed.scheme and _SEGMENT.fullmatch(parsed.netloc))
        and all(_SEGMENT.fullmatch(item) and item not in (".", "..") for item in parsed.path[1:].split("/"))
        and uri == f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
    )


def _resource_metadata(uri: str, current: ResourceRevision) -> dict[str, Any]:
    return {
        "resource": {
            "uri": uri,
            "name": uri.rsplit("/", 1)[-1],
            "mimeType": current.mime_type,
            "size": len(current.data),
            "annotations": {"lastModified": current.last_modified.isoformat().replace("+00:00", "Z")},
        },
        "revision": current.revision,
    }


def _resource_error(code: int, reason: str, uri: str, revision: str | None = None) -> JSONRPCException:
    data = {"reason": reason, "uri": uri}
    if revision is not None:
        data["currentRevision"] = revision
    return JSONRPCException(JSONRPCError(code=code, message="Resource operation failed", data=data))
