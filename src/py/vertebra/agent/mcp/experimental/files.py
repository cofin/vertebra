"""Pinned file draft subset for verified inline and staged MCP tool transfers."""

import base64
import binascii
import hashlib
import hmac
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from secrets import token_bytes, token_urlsafe
from threading import Lock
from types import MappingProxyType
from typing import Any, Protocol
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.mcp.extensions import ExtensionBinding, ExtensionToolStep
from vertebra.agent.mcp.middleware import _clone_json

__all__ = [
    "FILES_EXTENSION",
    "FILES_REVISION",
    "FILES_SOURCE",
    "DownloadFile",
    "FileArgument",
    "FileInput",
    "FileTransferStore",
    "FilesBinding",
    "MemoryFileTransferStore",
    "UploadRecord",
    "verified_files",
    "yield_download",
]

FILES_EXTENSION = "io.modelcontextprotocol/files"
FILES_REVISION = "8a859b8f268926fe4beb84d78565e7cc6f9fa617"
FILES_SOURCE = (
    "https://github.com/modelcontextprotocol/experimental-ext-file-uploads/blob/"
    f"{FILES_REVISION}/specification/draft/file-uploads.md"
)

type FileTransferAuthorizer = Callable[[str, Mapping[str, Any], AgentContext], bool | Awaitable[bool]]
type MimeDetector = Callable[[bytes], str]


class FileArgument(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Describe one required top-level FileInput argument on a registered tool."""

    max_size: int
    accept: tuple[str, ...] = ()
    digest_required: bool = False

    def __post_init__(self) -> None:
        """Validate limits supplied by the application at registration."""
        if self.max_size <= 0 or any(not entry for entry in self.accept):
            msg = "File arguments require a positive limit and non-empty accept values"
            raise ValueError(msg)

    def schema(self) -> dict[str, Any]:
        """Return the corresponding JSON Schema with the pinned x-mcp-file annotation."""
        fields: dict[str, Any] = {
            "id": {"type": "string", "minLength": 1, "maxLength": 128},
            "name": {"type": "string"},
            "mimeType": {"type": "string"},
            "size": {"type": "integer", "minimum": 0, "maximum": self.max_size},
            "digest": {
                "type": "object",
                "properties": {"algorithm": {"const": "sha-256"}, "value": {"type": "string"}},
                "required": ["algorithm", "value"],
            },
            "data": {"type": "string"},
        }
        descriptor: dict[str, Any] = {"maxSize": self.max_size}
        if self.accept:
            descriptor["accept"] = list(self.accept)
        return {
            "type": "object",
            "x-mcp-file": descriptor,
            "properties": fields,
            "required": ["id", "mimeType", "size"] + (["digest"] if self.digest_required else []),
        }


class FileInput(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Metadata for a single file requiring verification."""

    file_id: str
    mime_type: str
    size: int
    digest: str | None = None
    name: str | None = None


class DownloadFile(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Application-produced data to make available through a download grant."""

    data: bytes
    mime_type: str
    name: str | None = None


class UploadRecord(msgspec.Struct, frozen=True, kw_only=True):
    """Bind a staged grant to the original and effective arguments and caller."""

    identifier: str
    owner: tuple[str, str]
    tool: str
    arguments: dict[str, Any]
    effective_arguments: dict[str, Any]
    settings: dict[str, Any]
    files: tuple[FileInput, ...]
    expires_at: float


class FileTransferStore(Protocol):
    """Supply server-owned transfer targets, verified bytes and a shared atomic claim."""

    def issue_uploads(self, record: UploadRecord) -> list[dict[str, Any]]:
        """Store a grant and issue an upload URL for every pending file."""
        ...

    def get_upload(self, identifier: str) -> UploadRecord | None:
        """Return an unexpired, unconsumed upload grant."""
        ...

    def staged(self, identifier: str, file_id: str) -> bytes | None:
        """Return the committed bytes for this grant and file."""
        ...

    def consume(self, identifier: str) -> bool:
        """Consume an available upload grant exactly once."""
        ...

    def issue_download(self, file: DownloadFile, expiration: float) -> dict[str, Any]:
        """Make bytes available and return a server-owned download target."""
        ...


class MemoryFileTransferStore:
    """Bounded local transfer backend with signed URL grants and immutable staging.

    Mount the configured URL prefix on an HTTPS endpoint. Its PUT handler passes
    the final upload token and bounded request body to stage(), and its GET
    handler passes a download token to download(). Shared deployments provide
    their own FileTransferStore with atomic grants across workers.
    """

    def __init__(
        self,
        base_url: str,
        *,
        capacity: int = 64,
        max_bytes: int = 16 * 1024 * 1024,
        secret: bytes | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not _https_url(base_url) or "?" in base_url or capacity <= 0 or max_bytes <= 0:
            msg = "File transfer storage requires an HTTPS prefix and positive storage limits"
            raise ValueError(msg)
        self._url = base_url.rstrip("/")
        self._capacity = capacity
        self._max_bytes = max_bytes
        self._secret = _secret(secret)
        self._clock = clock
        self._lock = Lock()
        self._records: dict[str, UploadRecord] = {}
        self._targets: dict[str, tuple[str, FileInput]] = {}
        self._staged: dict[tuple[str, str], bytes] = {}
        self._downloads: dict[str, tuple[float, bytes]] = {}
        self._bytes_reserved = 0

    def issue_uploads(self, record: UploadRecord) -> list[dict[str, Any]]:
        """Reserve storage and issue one signed HTTPS PUT target per file."""
        with self._lock:
            self._prune()
            size = sum(item.size for item in record.files)
            if not self._available(size) or record.identifier in self._records:
                msg = "File storage capacity is exhausted"
                raise ValueError(msg)
            self._records[record.identifier] = _clone_upload_record(record)
            self._bytes_reserved += size
            result: list[dict[str, Any]] = []
            for item in record.files:
                identifier = token_urlsafe(18)
                self._targets[identifier] = (record.identifier, item)
                token = _seal(self._secret, "upload", identifier)
                result.append(
                    {
                        "fileId": item.file_id,
                        "url": f"{self._url}/upload/{token}",
                        "credentials": "omit",
                        "headers": {"Content-Type": item.mime_type},
                        "expiresAt": _date(record.expires_at),
                    }
                )
            return result

    def stage(self, token: str, data: bytes) -> bool:
        """Accept the expected byte length exactly once for a valid upload token."""
        identifier = _unseal(self._secret, "upload", token)
        if identifier is None:
            return False
        with self._lock:
            target = self._targets.get(identifier)
            if target is None:
                return False
            session, item = target
            record = self._records.get(session)
            if record is None or record.expires_at <= self._clock() or len(data) != item.size:
                return False
            self._targets.pop(identifier)
            self._staged[session, item.file_id] = bytes(data)
        return True

    def get_upload(self, identifier: str) -> UploadRecord | None:
        """Read a caller-bound state snapshot for verification."""
        with self._lock:
            record = self._records.get(identifier)
            return _clone_upload_record(record) if record is not None and record.expires_at > self._clock() else None

    def staged(self, identifier: str, file_id: str) -> bytes | None:
        """Read immutable staged bytes under the file's granter record."""
        with self._lock:
            return self._staged.get((identifier, file_id))

    def consume(self, identifier: str) -> bool:
        """Remove the grant and its staging data in one atomic step."""
        with self._lock:
            record = self._records.pop(identifier, None)
            if record is None:
                return False
            self._clear_record(record)
            return record.expires_at > self._clock()

    def issue_download(self, file: DownloadFile, expiration: float) -> dict[str, Any]:
        """Pin file data under an expiring signed GET target."""
        identifier = token_urlsafe(18)
        with self._lock:
            self._prune()
            if not self._available(len(file.data)):
                msg = "File storage capacity is exhausted"
                raise ValueError(msg)
            self._downloads[identifier] = (expiration, file.data)
            self._bytes_reserved += len(file.data)
        token = _seal(self._secret, "download", identifier)
        return {"url": f"{self._url}/download/{token}", "credentials": "omit", "expiresAt": _date(expiration)}

    def download(self, token: str) -> bytes | None:
        """Redeem a signed downloadable file while the grant is current."""
        identifier = _unseal(self._secret, "download", token)
        if identifier is None:
            return None
        with self._lock:
            item = self._downloads.get(identifier)
            return item[1] if item is not None and item[0] > self._clock() else None

    def _available(self, size: int) -> bool:
        return (
            len(self._records) + len(self._downloads) < self._capacity
            and self._bytes_reserved + size <= self._max_bytes
        )

    def _prune(self) -> None:
        now = self._clock()
        for identifier in [key for key, record in self._records.items() if record.expires_at <= now]:
            self._clear_record(self._records.pop(identifier))
        for identifier in [key for key, item in self._downloads.items() if item[0] <= now]:
            self._bytes_reserved -= len(self._downloads.pop(identifier)[1])

    def _clear_record(self, record: UploadRecord) -> None:
        for item in record.files:
            self._staged.pop((record.identifier, item.file_id), None)
            self._bytes_reserved -= item.size
        for identifier in [key for key, target in self._targets.items() if target[0] == record.identifier]:
            self._targets.pop(identifier)


class FilesBinding:
    """Verify bounded file arguments before dispatch and project explicit downloads.

    This subset covers top-level authenticated tools, inline transfer, a single
    out-of-band upload round, and completed tool download results. It accepts
    HTTPS PUT/GET targets through a configured store. File-enabled tools execute
    synchronously with their verified bytes in the request context.
    """

    def __init__(
        self,
        tools: Mapping[str, Mapping[str, FileArgument]],
        store: FileTransferStore,
        *,
        authorize: FileTransferAuthorizer,
        downloads: frozenset[str] = frozenset(),
        uploads: bool = True,
        max_inline_bytes: int = 0,
        max_total_bytes: int = 8 * 1024 * 1024,
        grant_ttl_seconds: int = 300,
        secret: bytes | None = None,
        detect_mime: MimeDetector | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not (tools or downloads) or not callable(authorize):
            msg = "Files requires configured tools and an application transfer authorizer"
            raise ValueError(msg)
        if grant_ttl_seconds <= 0 or max_total_bytes <= 0 or not 0 <= max_inline_bytes <= max_total_bytes:
            msg = "File transfer limits and expiry must be positive and consistent"
            raise ValueError(msg)
        if detect_mime is None and any(rule.accept for args in tools.values() for rule in args.values()):
            msg = "Restricted file arguments require a byte-based MIME detector"
            raise ValueError(msg)
        self._tools = {tool: dict(args) for tool, args in tools.items()}
        self._downloads = frozenset(downloads)
        self._store = store
        self._authorize = authorize
        self._uploads = bool(uploads and tools)
        self._max_inline_bytes = max_inline_bytes
        self._max_total_bytes = max_total_bytes
        self._ttl = grant_ttl_seconds
        self._secret = _secret(secret)
        self._detect_mime = detect_mime
        self._clock = clock

    def binding(self) -> ExtensionBinding:
        """Register only configured file modes and the exact draft revision."""
        settings: dict[str, Any] = {}
        if self._uploads:
            settings["upload"] = {}
        if self._max_inline_bytes:
            settings["maxInlineBytes"] = self._max_inline_bytes
        return ExtensionBinding(
            identifier=FILES_EXTENSION,
            revision=FILES_REVISION,
            source=FILES_SOURCE,
            advertised_settings=settings,
            project_tool=self._project_tool,
            prepare_tool_call=self._prepare_tool,
            project_tool_result=self._project_result,
            experimental=True,
        )

    def _project_tool(self, tool: dict[str, Any], context: AgentContext) -> dict[str, Any]:
        rules = self._tools.get(tool["name"])
        if not rules:
            return tool
        schema = tool.get("inputSchema", {})
        properties = {**schema.get("properties", {}), **{key: rule.schema() for key, rule in rules.items()}}
        required = list(dict.fromkeys([*schema.get("required", ()), *rules]))
        return {**tool, "inputSchema": {**schema, "properties": properties, "required": required}}

    async def _prepare_tool(
        self,
        tool: str,
        arguments: Mapping[str, Any],
        params: Mapping[str, Any],
        context: AgentContext,
        negotiated: bool,
    ) -> ExtensionToolStep | None:
        raw_state = params.get("requestState")
        own_state = isinstance(raw_state, str) and raw_state.startswith(_STATE_PREFIX)
        rules = self._tools.get(tool)
        wants_download = tool in self._downloads
        if not (rules or wants_download):
            if own_state:
                raise _invalid_grant()
            return None
        settings = _settings(context)
        if not negotiated or (wants_download and not isinstance(settings.get("download"), Mapping)):
            raise _missing_capability("download" if wants_download else None)
        identity = context.identity
        principal = identity.user_id or identity.email or identity.client_cert_subject
        if principal is None:
            return _failure("File transfer requires an authorized caller")
        if not await maybe_await(self._authorize(tool, arguments, context)):
            return _failure("File transfer was denied")
        owner = (identity.tenant_id, principal)
        original = params.get("arguments", {})
        record: UploadRecord | None = None
        if raw_state is not None or "inputResponses" in params:
            if not own_state or not isinstance(raw_state, str) or "inputResponses" in params:
                raise _invalid_grant()
            identifier = _unseal(self._secret, "state", raw_state[len(_STATE_PREFIX) :])
            record = self._store.get_upload(identifier) if identifier is not None else None
            if (
                record is None
                or record.expires_at <= self._clock()
                or record.owner != owner
                or record.tool != tool
                or not _equal_json(record.arguments, original)
                or not _equal_json(record.effective_arguments, arguments)
                or not _equal_json(record.settings, settings)
            ):
                raise _invalid_grant()

        try:
            inputs, verified = self._collect(arguments, rules or {})
            pending = tuple(item for item in inputs if item.file_id not in verified)
            if pending and record is None:
                if self._uploads and not isinstance(settings.get("upload"), Mapping):
                    raise _missing_capability("upload")
                if not self._uploads:
                    return _failure("This file requires an unsupported out-of-band upload")
                record = UploadRecord(
                    identifier=token_urlsafe(24),
                    owner=owner,
                    tool=tool,
                    arguments=_clone_json(dict(original)),
                    effective_arguments=_clone_json(dict(arguments)),
                    settings=_clone_json(dict(settings)),
                    files=pending,
                    expires_at=self._clock() + self._ttl,
                )
                uploads = self._store.issue_uploads(record)
                if len(uploads) != len(pending) or {target.get("fileId") for target in uploads} != {
                    item.file_id for item in pending
                }:
                    return _failure("File targets could not be issued")
                if any(not _valid_target(target) for target in uploads):
                    return _failure("File targets could not be issued")
                return ExtensionToolStep(
                    result={
                        "resultType": "upload_required",
                        "uploads": uploads,
                        "requestState": _STATE_PREFIX + _seal(self._secret, "state", record.identifier),
                    }
                )
            if record is not None:
                if pending != record.files:
                    raise _invalid_grant()
                for item in pending:
                    data = self._store.staged(record.identifier, item.file_id)
                    if data is None:
                        return _failure("Staged files could not be confirmed")
                    verified[item.file_id] = data
            for field, item in zip(rules or {}, inputs, strict=True):
                self._verify(item, verified[item.file_id], (rules or {})[field])
            if record is not None and not self._store.consume(record.identifier):
                raise _invalid_grant()
        except (ValueError, binascii.Error):
            return _failure("File length, digest, media type, or storage validation failed")

        context.metadata[_FILES_CONTEXT] = MappingProxyType(verified)
        return ExtensionToolStep(
            consumed_request_state=record is not None,
            allow_background=False,
            allow_continuation=False,
        )

    def _collect(
        self, arguments: Mapping[str, Any], rules: Mapping[str, FileArgument]
    ) -> tuple[list[FileInput], dict[str, bytes]]:
        inputs: list[FileInput] = []
        verified: dict[str, bytes] = {}
        ids: set[str] = set()
        file_size = 0
        inline_size = 0
        for field, rule in rules.items():
            raw = arguments.get(field)
            if not isinstance(raw, Mapping):
                raise ValueError
            item = _file_input(raw, rule)
            file_size += item.size
            if item.file_id in ids or file_size > self._max_total_bytes:
                raise ValueError
            ids.add(item.file_id)
            inputs.append(item)
            if "data" in raw:
                encoded = raw["data"]
                inline_size += item.size
                if (
                    not isinstance(encoded, str)
                    or inline_size > self._max_inline_bytes
                    or len(encoded) > 4 * ((item.size + 2) // 3)
                ):
                    raise ValueError
                verified[item.file_id] = base64.b64decode(encoded, validate=True)
            elif item.size == 0:
                verified[item.file_id] = b""
        return inputs, verified

    def _verify(self, item: FileInput, data: bytes, rule: FileArgument) -> None:
        if len(data) != item.size or (item.digest is not None and not hmac.compare_digest(item.digest, _digest(data))):
            raise ValueError
        if rule.accept and self._detect_mime is not None:
            actual_mime = self._detect_mime(data)
            if actual_mime != item.mime_type or not _accepted(rule, item.mime_type, item.name):
                raise ValueError

    def _project_result(self, tool: str, result: dict[str, Any], context: AgentContext) -> dict[str, Any]:
        files = context.metadata.get(_DOWNLOAD_CONTEXT, ())
        if tool not in self._downloads or not files or not isinstance(_settings(context).get("download"), Mapping):
            return result
        if sum(len(item.data) for item in files) > self._max_total_bytes:
            return _failure("Download exceeds the configured file limit").result or result
        grants = []
        for item in files:
            try:
                target = self._store.issue_download(item, self._clock() + self._ttl)
            except ValueError:
                return _failure("Download target could not be issued").result or result
            if not _valid_target(target):
                return _failure("Download target could not be issued").result or result
            grants.append(
                {
                    **target,
                    "mimeType": item.mime_type,
                    "size": len(item.data),
                    "digest": {"algorithm": "sha-256", "value": _digest(item.data)},
                    **({"name": item.name} if item.name is not None else {}),
                }
            )
        return {**result, "_meta": {**result.get("_meta", {}), FILES_EXTENSION: {"downloads": grants}}}


def verified_files(context: AgentContext) -> Mapping[str, bytes]:
    """Return the verified file inputs available to the authorized tool call."""
    result = context.metadata.get(_FILES_CONTEXT)
    return result if isinstance(result, Mapping) else {}


def yield_download(context: AgentContext, file: DownloadFile) -> None:
    """Attach an explicit download to a file-enabled tool result."""
    if not file.mime_type:
        msg = "Downloads require bytes and a MIME type"
        raise ValueError(msg)
    context.metadata.setdefault(_DOWNLOAD_CONTEXT, []).append(file)


_FILES_CONTEXT = "mcp.files.verified"
_DOWNLOAD_CONTEXT = "mcp.files.downloads"
_CAPABILITIES = "mcp_client_capabilities"
_STATE_PREFIX = "files.v1."
_MEDIA_TYPE = re.compile(r"[A-Za-z0-9!#$%&'*+.^_`|~-]+/[A-Za-z0-9!#$%&'*+.^_`|~-]+")


def _clone_upload_record(record: UploadRecord) -> UploadRecord:
    return msgspec.structs.replace(
        record,
        arguments=_clone_json(record.arguments),
        effective_arguments=_clone_json(record.effective_arguments),
        settings=_clone_json(record.settings),
    )


def _settings(context: AgentContext) -> Mapping[str, Any]:
    caps = context.metadata.get(_CAPABILITIES)
    extensions = caps.get("extensions") if isinstance(caps, Mapping) else None
    settings = extensions.get(FILES_EXTENSION) if isinstance(extensions, Mapping) else None
    return settings if isinstance(settings, Mapping) else {}


def _file_input(value: Mapping[str, Any], rule: FileArgument) -> FileInput:
    identifier = value.get("id")
    size = value.get("size")
    mime = value.get("mimeType")
    name = value.get("name")
    if (
        not isinstance(identifier, str)
        or not 1 <= len(identifier) <= 128
        or type(size) is not int
        or not 0 <= size <= rule.max_size
        or not isinstance(mime, str)
        or _MEDIA_TYPE.fullmatch(mime) is None
        or ("name" in value and not isinstance(name, str))
        or not _accepted(rule, mime, name)
    ):
        raise ValueError
    raw_digest = value.get("digest")
    digest: str | None = None
    if "digest" in value:
        if not isinstance(raw_digest, Mapping) or raw_digest.get("algorithm") != "sha-256":
            raise ValueError
        digest = raw_digest.get("value")
        if not isinstance(digest, str) or len(digest) != 43:
            raise ValueError
        decoded = base64.b64decode(digest + "=", altchars=b"-_", validate=True)
        if len(decoded) != 32 or _b64url(decoded) != digest:
            raise ValueError
    elif rule.digest_required:
        raise ValueError
    return FileInput(file_id=identifier, mime_type=mime, size=size, digest=digest, name=name)


def _accepted(rule: FileArgument, mime: str, file_name: str | None) -> bool:
    return not rule.accept or any(
        (entry.startswith(".") and file_name is not None and file_name.lower().endswith(entry.lower()))
        or entry == mime
        or (entry.endswith("/*") and mime.startswith(entry[:-1]))
        for entry in rule.accept
    )


def _secret(value: bytes | None) -> bytes:
    if value is not None and len(value) < 32:
        msg = "File grant secrets must contain at least 32 bytes"
        raise ValueError(msg)
    return value if value is not None else token_bytes(32)


def _b64url(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _digest(value: bytes) -> str:
    return _b64url(hashlib.sha256(value).digest())


def _seal(secret: bytes, purpose: str, identifier: str) -> str:
    signature = hmac.digest(secret, f"{purpose}:{identifier}".encode(), "sha256")
    return f"{identifier}.{_b64url(signature)}"


def _unseal(secret: bytes, purpose: str, token: str) -> str | None:
    if len(token) > 100 or not token.isascii():
        return None
    identifier, _, _ = token.partition(".")
    return identifier if hmac.compare_digest(_seal(secret, purpose, identifier), token) else None


def _https_url(value: Any) -> bool:
    if (
        not isinstance(value, str)
        or not value.startswith("https://")
        or any(char.isspace() or ord(char) < 32 for char in value)
    ):
        return False
    try:
        parsed = urlsplit(value)
        return bool(parsed.hostname) and parsed.username is None and parsed.password is None and not parsed.fragment
    except ValueError:
        return False


def _valid_target(target: Mapping[str, Any]) -> bool:
    return _https_url(target.get("url")) and "path" not in target and target.get("credentials") == "omit"


def _date(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, UTC).isoformat().replace("+00:00", "Z")


def _equal_json(first: Any, second: Any) -> bool:
    if isinstance(first, Mapping):
        return (
            isinstance(second, Mapping)
            and first.keys() == second.keys()
            and all(_equal_json(value, second[key]) for key, value in first.items())
        )
    if isinstance(first, list):
        return (
            isinstance(second, list)
            and len(first) == len(second)
            and all(_equal_json(a, b) for a, b in zip(first, second, strict=True))
        )
    if isinstance(first, bool) or isinstance(second, bool):
        return first is second
    return bool(first == second)


def _missing_capability(mode: str | None) -> JSONRPCException:
    settings: dict[str, Any] = {"revision": FILES_REVISION}
    if mode is not None:
        settings[mode] = {}
    return JSONRPCException(
        JSONRPCError(
            code=-32021,
            message="Missing required client capability",
            data={"requiredCapabilities": {"extensions": {FILES_EXTENSION: settings}}},
        )
    )


def _invalid_grant() -> JSONRPCException:
    return JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid or consumed file requestState"))


def _failure(message: str) -> ExtensionToolStep:
    return ExtensionToolStep(result={"content": [{"type": "text", "text": message}], "isError": True})
