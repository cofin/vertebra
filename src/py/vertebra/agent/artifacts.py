"""Native multi-cloud agent artifact service backed by Vertebra AsyncObjectStore."""

import contextlib
import hashlib
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Final, Self
from urllib.parse import quote, unquote, urlsplit

import msgspec

from vertebra._vertebra import AsyncGcpTokenCache
from vertebra.agent.core.validation import require_non_negative_int, require_positive_int
from vertebra.storage import AsyncObjectStore
from vertebra.storage.config import ObjectMeta, StorageConfig
from vertebra.storage.signing import SigningConfig
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "DEFAULT_ARTIFACT_PREFIX",
    "USER_ARTIFACT_PREFIX",
    "AgentArtifactService",
    "ArtifactMetadata",
    "ArtifactPayload",
)

USER_ARTIFACT_PREFIX: Final[str] = "user:"
DEFAULT_ARTIFACT_PREFIX: Final[str] = "artifacts"

_MAX_RESERVATION_RETRIES: Final[int] = 8
_META_SUFFIX: Final[str] = ".meta.json"
_RESERVED_APP_NAME: Final[str] = "_reservations"
_VERSION_NAME_RE: Final[re.Pattern[str]] = re.compile(r"^v(0|[1-9][0-9]*)$")
_S3_SCHEMES: Final[frozenset[str]] = frozenset({"s3", "s3a"})
_GCS_SCHEMES: Final[frozenset[str]] = frozenset({"gs", "gcs"})
_AZURE_SCHEMES: Final[frozenset[str]] = frozenset({"az", "azure", "abfs", "abfss"})
_LOCAL_SCHEMES: Final[frozenset[str]] = frozenset({"file", "local"})


class ArtifactMetadata(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable metadata describing one stored version of an agent artifact."""

    key: str
    """Logical artifact key, preserving the ``user:`` prefix for user-scoped artifacts."""
    version: int
    """Zero-based monotonic version number assigned to this artifact revision."""
    size: int
    """Payload byte length of this artifact version."""
    content_type: str = "application/octet-stream"
    """MIME content type associated with the artifact payload."""
    storage_key: str
    """Normalized object key under which the payload is stored in AsyncObjectStore."""
    created_at: str
    """RFC 3339 UTC timestamp string recording when this version was saved."""
    etag: str | None = None
    """Optional backend entity tag returned when the payload was written."""
    sha256: str
    """Lowercase hexadecimal SHA-256 digest of the artifact payload bytes."""
    metadata: dict[str, str] = msgspec.field(default_factory=dict)
    """Custom string key-value attributes persisted alongside the artifact."""


class ArtifactPayload(msgspec.Struct, frozen=True, kw_only=True):
    """Artifact bytes paired with their persisted version metadata."""

    data: bytes
    """Raw artifact payload bytes."""
    metadata: ArtifactMetadata
    """Metadata describing the loaded artifact version."""


class AgentArtifactService:
    """Versioned, scope-isolated agent artifact service over native AsyncObjectStore."""

    def __init__(
        self,
        store: AsyncObjectStore,
        *,
        prefix: str = DEFAULT_ARTIFACT_PREFIX,
        owns_store: bool = False,
        public_base_url: str | None = None,
    ) -> None:
        """Initialize an artifact service over an existing AsyncObjectStore.

        Args:
            store: Backing asynchronous object store.
            prefix: Optional root key prefix inside the object store.
            owns_store: Whether ``aclose()`` closes ``store``.
            public_base_url: Optional public HTTPS base URL overriding scheme URL formatting.
        """
        self.store = store
        self._prefix = _normalize_prefix(prefix)
        self._owns_store = owns_store
        cleaned_base = public_base_url.strip().rstrip("/") if public_base_url is not None else ""
        self._public_base_url: str | None = cleaned_base or None

    @classmethod
    def from_target(
        cls,
        target: str | StorageConfig,
        *,
        prefix: str = DEFAULT_ARTIFACT_PREFIX,
        options: dict[str, str] | None = None,
        signing: SigningConfig | None = None,
        token_cache: AsyncGcpTokenCache | None = None,
        public_base_url: str | None = None,
    ) -> Self:
        """Construct an AgentArtifactService owning a new AsyncObjectStore from a URI or StorageConfig."""
        _normalize_prefix(prefix)
        store = AsyncObjectStore(
            target,
            options=options,
            signing=signing,
            token_cache=token_cache,
        )
        return cls(
            store,
            prefix=prefix,
            owns_store=True,
            public_base_url=public_base_url,
        )

    async def save_artifact(
        self,
        key: str,
        data: bytes | bytearray | memoryview | str,
        *,
        app_name: str,
        owner: str,
        session_id: str | None = None,
        content_type: str = "application/octet-stream",
        metadata: Mapping[str, str] | None = None,
    ) -> ArtifactMetadata:
        """Persist a new immutable artifact version and return its ArtifactMetadata."""
        logical_key, artifact_dir, reservation_dir, _ = self._resolve_paths(
            key,
            app_name=app_name,
            owner=owner,
            session_id=session_id,
        )
        payload_bytes = _snapshot_payload_bytes(data)
        sha256_hex = hashlib.sha256(payload_bytes).hexdigest()
        size = len(payload_bytes)
        normalized_metadata = {str(k): str(v) for k, v in metadata.items()} if metadata is not None else {}

        reserved_items = await self.store.list(f"{reservation_dir}/")
        existing_items = await self.store.list(f"{artifact_dir}/")
        reserved_versions = _extract_direct_versions(reserved_items, reservation_dir, require_metadata=False)
        existing_versions = _extract_direct_versions(existing_items, artifact_dir, require_metadata=False)
        next_version = max([*reserved_versions, *existing_versions], default=-1) + 1

        version = next_version
        for attempt in range(_MAX_RESERVATION_RETRIES + 1):
            marker_key = f"{reservation_dir}/v{version}"
            try:
                await self.store.put(
                    marker_key,
                    b"",
                    content_type="application/octet-stream",
                    if_not_exists=True,
                )
                break
            except FileExistsError:
                if attempt >= _MAX_RESERVATION_RETRIES:
                    raise
                version += 1

        payload_key = f"{artifact_dir}/v{version}"
        meta_key = f"{payload_key}{_META_SUFFIX}"
        payload_written = False
        try:
            put_result = await self.store.put(
                payload_key,
                payload_bytes,
                content_type=content_type,
                if_not_exists=True,
            )
            payload_written = True
            created_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
            artifact_meta = ArtifactMetadata(
                key=logical_key,
                version=version,
                size=size,
                content_type=content_type,
                storage_key=payload_key,
                created_at=created_at,
                etag=put_result.etag,
                sha256=sha256_hex,
                metadata=normalized_metadata,
            )
            meta_bytes = bytes(encode_json_bytes(artifact_meta))
            await self.store.put(
                meta_key,
                meta_bytes,
                content_type="application/json",
                if_not_exists=True,
            )
        except BaseException:
            if payload_written:
                with contextlib.suppress(Exception):
                    await shield_cleanup(self.store.delete(payload_key))
            raise
        return artifact_meta

    async def load_artifact(
        self,
        key: str,
        *,
        app_name: str,
        owner: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> ArtifactPayload | None:
        """Load an artifact version and verify its SHA-256 digest, or return ``None`` if absent."""
        _, artifact_dir, _, _ = self._resolve_paths(
            key,
            app_name=app_name,
            owner=owner,
            session_id=session_id,
        )
        if version is not None:
            target_version = require_non_negative_int(version, "version")
        else:
            versions = await self.list_versions(
                key,
                app_name=app_name,
                owner=owner,
                session_id=session_id,
            )
            if not versions:
                return None
            target_version = versions[-1]

        payload_key = f"{artifact_dir}/v{target_version}"
        meta_key = f"{payload_key}{_META_SUFFIX}"
        try:
            raw_meta = await self.store.get(meta_key)
        except FileNotFoundError:
            return None
        artifact_meta: ArtifactMetadata = decode_json(raw_meta, type=ArtifactMetadata)
        try:
            data = await self.store.get(payload_key, expected_sha256=artifact_meta.sha256)
        except FileNotFoundError:
            return None
        return ArtifactPayload(data=data, metadata=artifact_meta)

    async def list_artifact_keys(
        self,
        *,
        app_name: str,
        owner: str,
        session_id: str | None = None,
        include_user_scope: bool = True,
    ) -> list[str]:
        """List sorted logical artifact keys across session and optional ``user:`` scopes."""
        _encode_scope(app_name, "app_name")
        _encode_scope(owner, "owner")
        keys: set[str] = set()
        if session_id is not None:
            session_root = self._scope_root(
                app_name=app_name,
                owner=owner,
                session_id=session_id,
                user_scoped=False,
            )
            keys.update(await self._scan_scope_keys(session_root))
        if include_user_scope:
            user_root = self._scope_root(
                app_name=app_name,
                owner=owner,
                session_id=None,
                user_scoped=True,
            )
            keys.update(await self._scan_scope_keys(user_root, key_prefix=USER_ARTIFACT_PREFIX))
        return sorted(keys)

    async def list_versions(
        self,
        key: str,
        *,
        app_name: str,
        owner: str,
        session_id: str | None = None,
    ) -> list[int]:
        """Return ascending published version numbers for one artifact key."""
        _, artifact_dir, _, _ = self._resolve_paths(
            key,
            app_name=app_name,
            owner=owner,
            session_id=session_id,
        )
        items = await self.store.list(f"{artifact_dir}/")
        return _extract_direct_versions(items, artifact_dir, require_metadata=True)

    async def delete_artifact(
        self,
        key: str,
        *,
        app_name: str,
        owner: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> int:
        """Delete one version or all direct versions of an artifact while preserving reservation markers."""
        _, artifact_dir, _, _ = self._resolve_paths(
            key,
            app_name=app_name,
            owner=owner,
            session_id=session_id,
        )
        if version is not None:
            target_version = require_non_negative_int(version, "version")
            payload_key = f"{artifact_dir}/v{target_version}"
            meta_key = f"{payload_key}{_META_SUFFIX}"
            has_meta = await self.store.exists(meta_key)
            has_payload = await self.store.exists(payload_key)
            if not has_meta and not has_payload:
                return 0
            await self.store.delete_many([meta_key, payload_key])
            return 1 if has_meta else 0

        prefix_slash = f"{artifact_dir}/"
        items = await self.store.list(prefix_slash)
        direct_names: set[str] = set()
        for item in items:
            if not item.path.startswith(prefix_slash):
                continue
            remainder = item.path[len(prefix_slash) :]
            if "/" in remainder:
                continue
            direct_names.add(remainder)

        published_versions: set[int] = set()
        meta_keys_to_delete: list[str] = []
        payload_keys_to_delete: list[str] = []
        for name in direct_names:
            if name.endswith(_META_SUFFIX):
                stem = name[: -len(_META_SUFFIX)]
                matched = _VERSION_NAME_RE.match(stem)
                if matched is not None:
                    meta_keys_to_delete.append(f"{prefix_slash}{name}")
                    if stem in direct_names:
                        published_versions.add(int(matched.group(1)))
            else:
                matched = _VERSION_NAME_RE.match(name)
                if matched is not None:
                    payload_keys_to_delete.append(f"{prefix_slash}{name}")

        if meta_keys_to_delete or payload_keys_to_delete:
            await self.store.delete_many([*meta_keys_to_delete, *payload_keys_to_delete])
        return len(published_versions)

    async def get_signed_url(
        self,
        key: str,
        *,
        app_name: str,
        owner: str,
        session_id: str | None = None,
        version: int | None = None,
        expires_in: int = 3600,
        timestamp: int | None = None,
    ) -> str:
        """Generate a presigned GET URL for an existing artifact version via ``AsyncObjectStore.presign_get``."""
        validated_expiry = require_positive_int(expires_in, "expires_in")
        payload_key, _ = await self._resolve_existing_version(
            key,
            app_name=app_name,
            owner=owner,
            session_id=session_id,
            version=version,
        )
        return await self.store.presign_get(
            payload_key,
            expires_in_secs=validated_expiry,
            timestamp=timestamp,
        )

    async def get_authenticated_url(
        self,
        key: str,
        *,
        app_name: str,
        owner: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> str:
        """Return the canonical authenticated object URL for an existing artifact version."""
        payload_key, encoded_payload_key = await self._resolve_existing_version(
            key,
            app_name=app_name,
            owner=owner,
            session_id=session_id,
            version=version,
        )
        return self._format_authenticated_url(payload_key, encoded_payload_key)

    async def aclose(self) -> None:
        """Close the backing object store if owned by this service."""
        if self._owns_store:
            await self.store.aclose()

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return self."""
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Exit the async context manager and close owned storage resources."""
        _ = (exc_type, exc_val, exc_tb)
        await self.aclose()

    def _join_prefix(self, *parts: str) -> str:
        if self._prefix:
            return "/".join((self._prefix, *parts))
        return "/".join(parts)

    def _scope_root(self, *, app_name: str, owner: str, session_id: str | None, user_scoped: bool) -> str:
        app_seg = _encode_scope(app_name, "app_name")
        owner_seg = _encode_scope(owner, "owner")
        if user_scoped:
            return self._join_prefix(app_seg, owner_seg, "user")
        if session_id is None:
            msg = "session_id is required for session-scoped artifacts"
            raise ValueError(msg)
        session_seg = _encode_scope(session_id, "session_id")
        return self._join_prefix(app_seg, owner_seg, "sessions", session_seg)

    def _reservation_root(self, *, app_name: str, owner: str, session_id: str | None, user_scoped: bool) -> str:
        app_seg = _encode_scope(app_name, "app_name")
        owner_seg = _encode_scope(owner, "owner")
        if user_scoped:
            return self._join_prefix(_RESERVED_APP_NAME, app_seg, owner_seg, "user")
        if session_id is None:
            msg = "session_id is required for session-scoped artifacts"
            raise ValueError(msg)
        session_seg = _encode_scope(session_id, "session_id")
        return self._join_prefix(_RESERVED_APP_NAME, app_seg, owner_seg, "sessions", session_seg)

    def _resolve_paths(
        self,
        key: str,
        *,
        app_name: str,
        owner: str,
        session_id: str | None,
    ) -> tuple[str, str, str, str]:
        user_scoped, rel_key = _parse_artifact_key(key)
        logical_key = f"{USER_ARTIFACT_PREFIX}{rel_key}" if user_scoped else rel_key
        scope_root = self._scope_root(
            app_name=app_name,
            owner=owner,
            session_id=session_id,
            user_scoped=user_scoped,
        )
        res_root = self._reservation_root(
            app_name=app_name,
            owner=owner,
            session_id=session_id,
            user_scoped=user_scoped,
        )
        artifact_dir = f"{scope_root}/{rel_key}"
        reservation_dir = f"{res_root}/{rel_key}"
        encoded_scope_root = _encode_url_segments(scope_root)
        encoded_rel_key = _encode_url_segments(rel_key)
        encoded_artifact_dir = f"{encoded_scope_root}/{encoded_rel_key}"
        return logical_key, artifact_dir, reservation_dir, encoded_artifact_dir

    async def _scan_scope_keys(self, scope_root: str, *, key_prefix: str = "") -> set[str]:
        scope_slash = f"{scope_root}/"
        items = await self.store.list(scope_slash)
        paths = {item.path for item in items}
        keys: set[str] = set()
        for path in paths:
            if not path.startswith(scope_slash):
                continue
            rel = path[len(scope_slash) :]
            if "/" not in rel:
                continue
            logical_rel, leaf = rel.rsplit("/", 1)
            if _VERSION_NAME_RE.match(leaf) is None:
                continue
            if f"{path}{_META_SUFFIX}" in paths:
                keys.add(f"{key_prefix}{logical_rel}")
        return keys

    async def _resolve_existing_version(
        self,
        key: str,
        *,
        app_name: str,
        owner: str,
        session_id: str | None,
        version: int | None,
    ) -> tuple[str, str]:
        _, artifact_dir, _, encoded_artifact_dir = self._resolve_paths(
            key,
            app_name=app_name,
            owner=owner,
            session_id=session_id,
        )
        if version is not None:
            target_version = require_non_negative_int(version, "version")
        else:
            versions = await self.list_versions(
                key,
                app_name=app_name,
                owner=owner,
                session_id=session_id,
            )
            if not versions:
                msg = f"Artifact not found: {key!r}"
                raise FileNotFoundError(msg)
            target_version = versions[-1]

        payload_key = f"{artifact_dir}/v{target_version}"
        meta_key = f"{payload_key}{_META_SUFFIX}"
        if not await self.store.exists(meta_key) or not await self.store.exists(payload_key):
            msg = f"Artifact version not found: {payload_key!r}"
            raise FileNotFoundError(msg)
        encoded_payload_key = f"{encoded_artifact_dir}/v{target_version}"
        return payload_key, encoded_payload_key

    def _format_authenticated_url(self, payload_key: str, encoded_key: str) -> str:
        if self._public_base_url is not None:
            return f"{self._public_base_url}/{encoded_key}"
        parsed = urlsplit(self.store.url)
        scheme = self.store.scheme.lower()
        opts = self.store.options
        endpoint = opts.get("endpoint", "").strip().rstrip("/")

        if scheme in _GCS_SCHEMES:
            bucket = parsed.netloc
            if endpoint:
                return f"{endpoint}/{bucket}/{encoded_key}"
            return f"https://storage.googleapis.com/{bucket}/{encoded_key}"

        if scheme in _S3_SCHEMES:
            bucket = parsed.netloc
            if endpoint:
                return f"{endpoint}/{bucket}/{encoded_key}"
            region = opts.get("region", "us-east-1")
            return f"https://{bucket}.s3.{region}.amazonaws.com/{encoded_key}"

        if scheme in _AZURE_SCHEMES:
            container = unquote(parsed.username) if parsed.username else parsed.netloc
            account = opts.get("account", "")
            if not account and parsed.hostname:
                account = parsed.hostname.split(".", 1)[0]
            if endpoint:
                return f"{endpoint}/{container}/{encoded_key}"
            return f"https://{account}.blob.core.windows.net/{container}/{encoded_key}"

        if scheme == "oci":
            bucket = unquote(parsed.username) if parsed.username else parsed.netloc
            namespace = opts.get("namespace", "")
            if not namespace and parsed.username and parsed.hostname:
                namespace = parsed.hostname
            region = opts.get("region", "us-ashburn-1")
            if endpoint:
                return f"{endpoint}/n/{namespace}/b/{bucket}/o/{encoded_key}"
            return f"https://objectstorage.{region}.oraclecloud.com/n/{namespace}/b/{bucket}/o/{encoded_key}"

        if scheme == "r2":
            custom_domain = opts.get("custom_domain", "").strip().rstrip("/")
            if custom_domain:
                origin = (
                    custom_domain if custom_domain.startswith(("http://", "https://")) else f"https://{custom_domain}"
                )
                return f"{origin}/{encoded_key}"
            bucket = parsed.netloc
            if endpoint:
                return f"{endpoint}/{bucket}/{encoded_key}"
            account_id = opts.get("account_id", "")
            return f"https://{account_id}.r2.cloudflarestorage.com/{bucket}/{encoded_key}"

        if scheme in _LOCAL_SCHEMES:
            local_root = unquote(parsed.path).rstrip("/")
            return f"file://{local_root}/{payload_key}"

        if scheme == "memory":
            return f"memory://{payload_key}"

        base = self.store.url.rstrip("/")
        return f"{base}/{encoded_key}"


def _encode_url_segments(path: str) -> str:
    return "/".join(quote(segment, safe="") for segment in path.split("/"))


def _normalize_prefix(prefix: str) -> str:
    """Validate and normalize the configured object-key prefix."""
    if "\\" in prefix or "\x00" in prefix:
        msg = f"Invalid artifact storage prefix: {prefix!r}"
        raise ValueError(msg)
    cleaned = prefix.strip().strip("/")
    if not cleaned:
        return ""
    segments = cleaned.split("/")
    if any(segment in {"", ".", ".."} for segment in segments):
        msg = f"Invalid artifact storage prefix: {prefix!r}"
        raise ValueError(msg)
    return cleaned


def _validate_relative_key(rel_key: str, *, raw_key: str) -> None:
    """Validate a relative artifact key against empty, traversal, reserved version, and separator hazards."""
    if not rel_key or not rel_key.strip():
        msg = f"Artifact key must not be empty: {raw_key!r}"
        raise ValueError(msg)
    if rel_key.startswith("/") or rel_key.endswith("/") or "\\" in rel_key or "\x00" in rel_key:
        msg = f"Invalid artifact key: {raw_key!r}"
        raise ValueError(msg)
    segments = rel_key.split("/")
    if any(segment in {"", ".", ".."} for segment in segments):
        msg = f"Invalid path segment in artifact key: {raw_key!r}"
        raise ValueError(msg)
    if any(_VERSION_NAME_RE.match(segment) is not None or segment.endswith(_META_SUFFIX) for segment in segments):
        msg = f"Artifact key uses a reserved version or metadata path segment: {raw_key!r}"
        raise ValueError(msg)


def _parse_artifact_key(key: str) -> tuple[bool, str]:
    """Parse an artifact key into ``(user_scoped, relative_key)`` with strict path validation."""
    if not key or not key.strip():
        msg = f"Artifact key must be a non-empty string: {key!r}"
        raise ValueError(msg)
    if key.startswith("/") or key.endswith("/") or "\\" in key or "\x00" in key:
        msg = f"Invalid artifact key: {key!r}"
        raise ValueError(msg)
    if key.startswith(USER_ARTIFACT_PREFIX):
        rel_key = key[len(USER_ARTIFACT_PREFIX) :]
        _validate_relative_key(rel_key, raw_key=key)
        return True, rel_key
    _validate_relative_key(key, raw_key=key)
    return False, key


def _encode_scope(value: str, field_name: str) -> str:
    """Validate and percent-encode an isolation scope identifier."""
    cleaned = value.strip()
    if not cleaned or cleaned in {".", ".."} or "\x00" in cleaned:
        msg = f"{field_name} must be a valid non-empty identifier"
        raise ValueError(msg)
    if field_name == "app_name" and cleaned == _RESERVED_APP_NAME:
        msg = f"{field_name} value {_RESERVED_APP_NAME!r} is reserved"
        raise ValueError(msg)
    return quote(cleaned, safe="")


def _snapshot_payload_bytes(data: bytes | bytearray | memoryview | str) -> bytes:
    """Materialize input artifact content into immutable bytes before any async storage I/O."""
    if isinstance(data, str):
        return data.encode("utf-8")
    if isinstance(data, bytes):
        return data
    return bytes(data)


def _extract_direct_versions(items: Sequence[ObjectMeta], directory: str, *, require_metadata: bool) -> list[int]:
    """Extract sorted direct ``v<int>`` version numbers under ``directory``."""
    prefix_slash = f"{directory}/"
    direct_names: set[str] = set()
    for item in items:
        if not item.path.startswith(prefix_slash):
            continue
        remainder = item.path[len(prefix_slash) :]
        if "/" in remainder:
            continue
        direct_names.add(remainder)

    versions: list[int] = []
    for name in direct_names:
        matched = _VERSION_NAME_RE.match(name)
        if matched is None:
            continue
        if require_metadata and f"{name}{_META_SUFFIX}" not in direct_names:
            continue
        versions.append(int(matched.group(1)))
    versions.sort()
    return versions
