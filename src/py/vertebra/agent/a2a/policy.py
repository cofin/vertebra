"""Fail-closed external file URI policy and recursive payload sanitization for A2A."""

import ipaddress
import socket
import urllib.parse
from collections.abc import Mapping
from enum import StrEnum
from typing import Any, Self

import msgspec

from vertebra.agent.a2a.models import Artifact, DataPart, FilePart, Message, Part, Task, TaskStatus, TextPart
from vertebra.agent.core.validation import parse_literal_ip
from vertebra.agent.providers.types import FileUriPart
from vertebra.agent.providers.types import TextPart as ProviderTextPart
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = (
    "DisallowedAction",
    "FileUriPolicy",
    "FileUriPolicyError",
)

_ALLOWED_SCHEMES: frozenset[str] = frozenset({"http", "https", "gs", "s3"})
_FORBIDDEN_SCHEMES: frozenset[str] = frozenset({"file", "data", "javascript", "ftp", "jar"})
_METADATA_AND_LOOPBACK_HOSTS: frozenset[str] = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "metadata",
        "metadata.goog",
        "metadata.google.internal",
        "instance-data",
    }
)
_INTERNAL_SUFFIXES: tuple[str, ...] = (".localhost", ".local", ".internal")
_URI_BEARING_KEYS: frozenset[str] = frozenset({"uri", "file_uri", "fileUri", "url", "file_url", "fileUrl"})
_DROPPED = object()


class DisallowedAction(StrEnum):
    """Action taken when a file URI violates ``FileUriPolicy``."""

    PLACEHOLDER = "placeholder"
    DROP = "drop"
    REJECT = "reject"


class FileUriPolicyError(ValueError):
    """Raised when a disallowed file URI triggers rejection or empties a message."""


class FileUriPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Fail-closed URI policy blocking unsafe schemes, SSRF hosts, and path traversal."""

    allowed_prefixes: tuple[str, ...] = ()
    allow_all_uris: bool = False
    disallowed_action: DisallowedAction = DisallowedAction.PLACEHOLDER
    placeholder_text: str = "[File URI blocked by policy]"

    def __post_init__(self) -> None:
        """Validate every configured allowlist prefix against unconditional security rules."""
        for prefix in self.allowed_prefixes:
            reason = _check_unconditional_uri(prefix)
            if reason is not None:
                raise ValueError(reason)

    @classmethod
    def allow_prefixes(
        cls,
        *prefixes: str,
        disallowed_action: DisallowedAction = DisallowedAction.PLACEHOLDER,
    ) -> Self:
        """Construct a policy allowing only URIs matching one of the validated prefixes."""
        if not prefixes:
            msg = "FileUriPolicy.allow_prefixes requires at least one URI prefix"
            raise ValueError(msg)
        return cls(allowed_prefixes=tuple(prefixes), disallowed_action=disallowed_action)

    @classmethod
    def allow_all(
        cls,
        *,
        disallowed_action: DisallowedAction = DisallowedAction.PLACEHOLDER,
    ) -> Self:
        """Construct a policy permitting any scheme-safe public URI outside unconditional blocks."""
        return cls(allow_all_uris=True, disallowed_action=disallowed_action)

    def check_uri(self, uri: str) -> tuple[bool, str | None]:
        """Evaluate ``uri`` against unconditional blocks and configured allowlists."""
        reason = _check_unconditional_uri(uri)
        if reason is not None:
            return False, reason
        if self.allow_all_uris:
            return True, None
        if not self.allowed_prefixes:
            return False, "File URI is blocked by default fail-closed policy"
        for prefix in self.allowed_prefixes:
            if _matches_prefix(uri, prefix):
                return True, None
        return False, "File URI is outside configured allowed_prefixes"

    def sanitize_parts(self, parts: tuple[Part, ...]) -> tuple[Part, ...]:
        """Sanitize A2A ``Part`` entries according to ``disallowed_action``."""
        sanitized: list[Part] = []
        for part in parts:
            result = self._sanitize_part(part)
            if result is not None:
                sanitized.append(result)
        return tuple(sanitized)

    def sanitize_message(self, message: Message) -> Message:
        """Sanitize all message parts and metadata, raising if dropping parts empties the message."""
        parts = self.sanitize_parts(message.parts)
        if not parts:
            msg = "Message has no remaining parts after FileUriPolicy sanitization"
            raise FileUriPolicyError(msg)
        metadata = self._sanitize_metadata(message.metadata)
        return msgspec.structs.replace(message, parts=parts, metadata=metadata)

    def sanitize_artifact(self, artifact: Artifact) -> Artifact:
        """Sanitize all artifact parts and metadata."""
        parts = self.sanitize_parts(artifact.parts)
        metadata = self._sanitize_metadata(artifact.metadata)
        return msgspec.structs.replace(artifact, parts=parts, metadata=metadata)

    def sanitize_task(self, task: Task) -> Task:
        """Sanitize status message, history messages, artifacts, and task metadata."""
        status_message = self.sanitize_message(task.status.message) if task.status.message is not None else None
        status: TaskStatus = (
            msgspec.structs.replace(task.status, message=status_message)
            if status_message is not task.status.message
            else task.status
        )
        artifacts = tuple(self.sanitize_artifact(artifact) for artifact in task.artifacts)
        history = tuple(self.sanitize_message(item) for item in task.history)
        metadata = self._sanitize_metadata(task.metadata)
        return msgspec.structs.replace(
            task,
            status=status,
            artifacts=artifacts,
            history=history,
            metadata=metadata,
        )

    def sanitize_value(self, value: Any, *, max_depth: int = 32) -> Any:
        """Recursively sanitize structured payloads, tool results, and embedded file references."""
        if max_depth < 0:
            msg = "Maximum FileUriPolicy sanitization depth exceeded"
            raise FileUriPolicyError(msg)
        result = self._sanitize_value(value, depth=0, max_depth=max_depth)
        return None if result is _DROPPED else result

    def _sanitize_metadata(
        self,
        metadata: dict[str, Any] | None,
        *,
        depth: int = 0,
        max_depth: int = 32,
    ) -> dict[str, Any] | None:
        if metadata is None:
            return None
        sanitized = self._sanitize_value(metadata, depth=depth + 1, max_depth=max_depth)
        return sanitized if isinstance(sanitized, dict) else {}

    def _sanitize_part(self, part: Part) -> Part | None:
        if isinstance(part, TextPart):
            metadata = self._sanitize_metadata(part.metadata)
            return msgspec.structs.replace(part, metadata=metadata) if metadata is not part.metadata else part
        if isinstance(part, DataPart):
            data = self.sanitize_value(part.data)
            metadata = self._sanitize_metadata(part.metadata)
            return msgspec.structs.replace(part, data=data, metadata=metadata)
        uri = part.file.uri
        if uri is not None:
            allowed, reason = self.check_uri(uri)
            if not allowed:
                if self.disallowed_action == DisallowedAction.REJECT:
                    raise FileUriPolicyError(reason or "Disallowed file URI")
                if self.disallowed_action == DisallowedAction.DROP:
                    return None
                return TextPart(text=self.placeholder_text)
        metadata = self._sanitize_metadata(part.metadata)
        return msgspec.structs.replace(part, metadata=metadata) if metadata is not part.metadata else part

    def _sanitize_value(self, value: Any, *, depth: int, max_depth: int) -> Any:
        if depth > max_depth:
            msg = "Maximum FileUriPolicy sanitization depth exceeded"
            raise FileUriPolicyError(msg)
        if value is None or isinstance(value, (bool, int, float, str, bytes)):
            return value
        if isinstance(value, FilePart):
            uri = value.file.uri
            if uri is not None:
                allowed, reason = self.check_uri(uri)
                if not allowed:
                    if self.disallowed_action == DisallowedAction.REJECT:
                        raise FileUriPolicyError(reason or "Disallowed file URI")
                    if self.disallowed_action == DisallowedAction.DROP:
                        return _DROPPED
                    return TextPart(text=self.placeholder_text)
            metadata = self._sanitize_metadata(value.metadata, depth=depth, max_depth=max_depth)
            return msgspec.structs.replace(value, metadata=metadata) if metadata is not value.metadata else value
        if isinstance(value, FileUriPart):
            allowed, reason = self.check_uri(value.uri)
            if not allowed:
                if self.disallowed_action == DisallowedAction.REJECT:
                    raise FileUriPolicyError(reason or "Disallowed file URI")
                if self.disallowed_action == DisallowedAction.DROP:
                    return _DROPPED
                return ProviderTextPart(text=self.placeholder_text)
            return value
        if isinstance(value, DataPart):
            data = self._sanitize_value(value.data, depth=depth + 1, max_depth=max_depth)
            metadata = self._sanitize_metadata(value.metadata, depth=depth, max_depth=max_depth)
            return msgspec.structs.replace(value, data={} if data is _DROPPED else data, metadata=metadata)
        if isinstance(value, TextPart):
            metadata = self._sanitize_metadata(value.metadata, depth=depth, max_depth=max_depth)
            return msgspec.structs.replace(value, metadata=metadata) if metadata is not value.metadata else value
        if isinstance(value, Mapping):
            return self._sanitize_mapping(value, depth=depth, max_depth=max_depth)
        if isinstance(value, list):
            items: list[Any] = []
            for item in value:
                sanitized_item = self._sanitize_value(item, depth=depth + 1, max_depth=max_depth)
                if sanitized_item is not _DROPPED:
                    items.append(sanitized_item)
            return items
        if isinstance(value, tuple):
            tuple_items: list[Any] = []
            for item in value:
                sanitized_item = self._sanitize_value(item, depth=depth + 1, max_depth=max_depth)
                if sanitized_item is not _DROPPED:
                    tuple_items.append(sanitized_item)
            return tuple(tuple_items)
        return value

    def _sanitize_mapping(self, mapping: Mapping[str, Any], *, depth: int, max_depth: int) -> Any:
        if mapping.get("kind") == "file":
            file_obj = mapping.get("file")
            if isinstance(file_obj, Mapping) and isinstance(file_obj.get("uri"), str):
                allowed, reason = self.check_uri(file_obj["uri"])
                if not allowed:
                    if self.disallowed_action == DisallowedAction.REJECT:
                        raise FileUriPolicyError(reason or "Disallowed file URI")
                    if self.disallowed_action == DisallowedAction.DROP:
                        return _DROPPED
                    return {"kind": "text", "text": self.placeholder_text}
        if mapping.get("type") == "file_uri" and isinstance(mapping.get("uri"), str):
            allowed, reason = self.check_uri(mapping["uri"])
            if not allowed:
                if self.disallowed_action == DisallowedAction.REJECT:
                    raise FileUriPolicyError(reason or "Disallowed file URI")
                if self.disallowed_action == DisallowedAction.DROP:
                    return _DROPPED
                return {"type": "text", "text": self.placeholder_text}

        sanitized: dict[str, Any] = {}
        for key, item in mapping.items():
            if key in _URI_BEARING_KEYS and isinstance(item, str) and item:
                allowed, reason = self.check_uri(item)
                if not allowed:
                    if self.disallowed_action == DisallowedAction.REJECT:
                        raise FileUriPolicyError(reason or "Disallowed file URI")
                    if self.disallowed_action == DisallowedAction.DROP:
                        continue
                    sanitized[key] = self.placeholder_text
                else:
                    sanitized[key] = item
            else:
                sanitized_item = self._sanitize_value(item, depth=depth + 1, max_depth=max_depth)
                if sanitized_item is not _DROPPED:
                    sanitized[key] = sanitized_item
        return sanitized


def _matches_prefix(uri: str, prefix: str) -> bool:
    if uri == prefix:
        return True
    if not uri.startswith(prefix):
        return False
    if prefix.endswith("/"):
        return True
    return len(uri) > len(prefix) and uri[len(prefix)] in ("/", "?", "#")


def _is_ip_literal(host: str) -> bool:
    if parse_literal_ip(host) is not None:
        return True
    bare = host.partition("%")[0]
    try:
        ipaddress.ip_address(bare)
    except ValueError:
        pass
    else:
        return True
    try:
        socket.inet_aton(bare)
    except OSError:
        return False
    else:
        return True


def _has_dot_segment(path: str) -> bool:
    current = path
    for _ in range(6):
        normalized = current.replace("\\", "/")
        for segment in normalized.split("/"):
            if segment in (".", ".."):
                return True
        unquoted = urllib.parse.unquote(current)
        if unquoted == current:
            break
        current = unquoted
    return False


def _check_unconditional_uri(uri: str) -> str | None:
    if not uri or contains_control_or_whitespace(uri):
        return "File URI must be a non-empty string without control or whitespace characters"
    try:
        parsed = urllib.parse.urlsplit(uri)
        _ = parsed.port
    except ValueError:
        return "File URI is malformed"
    scheme = parsed.scheme.lower()
    if scheme in _FORBIDDEN_SCHEMES or scheme not in _ALLOWED_SCHEMES:
        return f"Disallowed file URI scheme: {parsed.scheme or '<empty>'}"
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc or "\\" in parsed.netloc:
        return "File URI must not contain userinfo or authority escape characters"
    hostname = (parsed.hostname or "").rstrip(".").lower()
    if not parsed.netloc or not hostname:
        return "File URI must include a host"
    if hostname in _METADATA_AND_LOOPBACK_HOSTS or hostname.endswith(_INTERNAL_SUFFIXES):
        return f"Disallowed loopback, internal, or metadata host: {hostname}"
    if _is_ip_literal(hostname):
        return f"IP literal hosts are disallowed in file URIs: {hostname}"
    if _has_dot_segment(parsed.path):
        return "Path traversal dot-segments are disallowed in file URIs"
    return None
