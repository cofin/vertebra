"""Django Storage backend over Vertebra Rust ObjectStore with sync and async methods."""

import io
import posixpath
from collections.abc import AsyncIterable, Buffer, Iterator
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, BinaryIO, Self, TypedDict, cast, get_args
from urllib.parse import quote, unquote, urlparse

from msgspec.structs import fields

from vertebra.framework.storage import AsyncStorageRegistry, SyncStorageRegistry
from vertebra.storage import AsyncObjectStore, StorageConfig, SyncObjectStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from django.core.files.base import File
    from django.core.files.storage import Storage as _StorageBase
    from django.db.migrations.serializer import BaseSerializer as _SerializerBase

    _ReadableFile = File[bytes]

__all__ = (
    "AsyncStorageRegistry",
    "DjangoStorage",
    "SyncStorageRegistry",
)

_storage_module = import_optional("django.core.files.storage")
_file_module = import_optional("django.core.files.base")
_deconstruct_module = import_optional("django.utils.deconstruct")
_utils_module = import_optional("django.core.files.utils")
_exceptions_module = import_optional("django.core.exceptions")
_serializer_module = import_optional("django.db.migrations.serializer")
_writer_module = import_optional("django.db.migrations.writer")

if not TYPE_CHECKING:
    _StorageBase = _storage_module.Storage if _storage_module is not None else object
    File = _file_module.File if _file_module is not None else None
    _ReadableFile = File if File is not None else object
    _SerializerBase = _serializer_module.BaseSerializer if _serializer_module is not None else object

_deconstructible = _deconstruct_module.deconstructible if _deconstruct_module is not None else lambda cls: cls
_validate_file_name = _utils_module.validate_file_name if _utils_module is not None else None
_SuspiciousFileOperation = _exceptions_module.SuspiciousFileOperation if _exceptions_module is not None else ValueError


@_deconstructible
class DjangoStorage(_StorageBase):
    """Deconstructible Django storage backed by paired native object stores."""

    def __init__(
        self,
        config: StorageConfig | str | SyncObjectStore | AsyncObjectStore | None = None,
        *,
        store: SyncObjectStore | AsyncObjectStore | None = None,
        async_store: AsyncObjectStore | None = None,
        base_url: str | None = None,
        location: str = "",
        file_overwrite: bool = False,
        expires_in: int = 3600,
        querystring_auth: bool = True,
    ) -> None:
        if _storage_module is None:
            ensure_module("django.core.files.storage", package="django")
        target = store if store is not None else async_store if async_store is not None else config
        if target is None or isinstance(target, str) and not target.strip():
            msg = "Django storage requires an explicit store, configuration, or URI"
            raise ImproperConfigurationError(msg)
        if isinstance(target, AsyncObjectStore):
            self._async_store = target
            self._store = target.to_sync()
        else:
            self._store = (
                target
                if isinstance(target, SyncObjectStore)
                else SyncObjectStore(target)
                if isinstance(target, str)
                else SyncObjectStore.from_config(target)
            )
            self._async_store = self._store.to_async()
        self._base_url = base_url.rstrip("/") + "/" if base_url else None
        self._location = self._validate_name(location.rstrip("/"), allow_empty=True)
        self._file_overwrite = file_overwrite
        self._expires_in = expires_in
        self._querystring_auth = querystring_auth

    @property
    def store(self) -> SyncObjectStore:
        """Synchronous handle sharing the native storage engine."""
        return self._store

    @property
    def async_store(self) -> AsyncObjectStore:
        """Asynchronous handle sharing the native storage engine."""
        return self._async_store

    async def aopen(self, name: str, mode: str = "rb") -> _ReadableFile:
        """Await metadata before constructing a synchronous Django file handle."""
        self._validate_mode(mode)
        key = self._qualified_name(name)
        metadata = await self._async_store.head(key)
        return _StoredFile(self._store, key, name=name, size=metadata.size, mode=mode)

    def save(self, name: str | None, content: Any, max_length: int | None = None) -> str:
        """Save content through Django's validation and available-name allocation.

        Buffer and text payloads skip Django's ``File`` wrapping and write directly through ``put``
        without an intermediate ``bytes`` copy; file objects stream through ``_save``.

        Raises:
            ValueError: If ``name`` is ``None`` for a buffer or text payload.
        """
        if not isinstance(content, (Buffer, str)):
            return super().save(name, content, max_length=max_length)
        if name is None:
            msg = "A file name is required"
            raise ValueError(msg)
        name = self.get_available_name(self._validate_name(name), max_length=max_length)
        self._store.put(self._qualified_name(name), self._encode_payload(content), **self._digest_options(content))
        return name

    async def asave(self, name: str | None, content: Any, max_length: int | None = None) -> str:
        """Allocate a Django filename and stream content through the async store.

        Raises:
            ValueError: If ``name`` is ``None`` for a buffer or text payload.
        """
        if name is None and isinstance(content, (Buffer, str)):
            msg = "A file name is required"
            raise ValueError(msg)
        name = self._validate_name(name if name is not None else content.name)
        name = await self._aget_available_name(name, max_length)
        key = self._qualified_name(name)
        digests = self._digest_options(content)
        if isinstance(content, (Buffer, str)):
            await self._async_store.put(key, self._encode_payload(content), **digests)
        elif isinstance(content, AsyncIterable):
            await self._async_store.put_stream(key, content, **digests)
        else:
            file = content if hasattr(content, "chunks") else File(content, name=name)
            await self._async_store.put_stream(key, self._file_chunks(file), **digests)
        return name

    def is_name_available(self, name: str, max_length: int | None = None) -> bool:
        """Honor overwrite while retaining Django's length and path constraints."""
        self._validate_name(name)
        return not (max_length and len(name) > max_length) and (self._file_overwrite or not self.exists(name))

    def delete(self, name: str) -> None:
        """Delete a file under the configured location."""
        self._store.delete(self._qualified_name(name))

    async def adelete(self, name: str) -> None:
        """Delete a file through the native asynchronous handle."""
        await self._async_store.delete(self._qualified_name(name))

    def exists(self, name: str) -> bool:
        """Return whether the qualified file exists."""
        return self._store.exists(self._qualified_name(name))

    async def aexists(self, name: str) -> bool:
        """Return whether the qualified file exists asynchronously."""
        return await self._async_store.exists(self._qualified_name(name))

    def size(self, name: str) -> int:
        """Return the file size from native object metadata."""
        return self._store.head(self._qualified_name(name)).size

    async def asize(self, name: str) -> int:
        """Return the file size from asynchronous object metadata."""
        return (await self._async_store.head(self._qualified_name(name))).size

    def listdir(self, path: str) -> tuple[list[str], list[str]]:
        """Return sorted direct directory and file names under a relative path."""
        prefix = self._qualified_name(path.rstrip("/"), allow_empty=True)
        prefix = prefix + "/" if prefix else ""
        objects, prefixes = self._store.list_with_delimiter(prefix)
        directories = sorted(item.removeprefix(prefix).rstrip("/") for item in prefixes if item.startswith(prefix))
        files = sorted(item.path.removeprefix(prefix) for item in objects if item.path.startswith(prefix))
        return directories, files

    def url(self, name: str | None, *, expire: int | None = None) -> str:
        """Sign a qualified key or join it to the configured public base URL."""
        key = self._qualified_name(name)
        if self._querystring_auth and self._store.supports_signing:
            return self._store.sign(key, expires_in=self._expires_in if expire is None else expire)
        return self._public_url(key)

    async def aurl(self, name: str | None, *, expire: int | None = None) -> str:
        """Sign through the asynchronous store or return a public URL."""
        key = self._qualified_name(name)
        if self._querystring_auth and self._async_store.supports_signing:
            return await self._async_store.sign(key, expires_in=self._expires_in if expire is None else expire)
        return self._public_url(key)

    def path(self, name: str) -> str:
        """Return a resolved local path, refusing stores without a local root."""
        key = self._qualified_name(name)
        if self._store.scheme not in {"file", "local"}:
            msg = "This backend does not support local filesystem paths"
            raise NotImplementedError(msg)
        parsed = urlparse(self._store.url)
        raw_root = (
            parsed.path if not parsed.netloc or parsed.netloc.lower() == "localhost" else parsed.netloc + parsed.path
        )
        root = Path(unquote(raw_root)).resolve()
        resolved = (root / key).resolve()
        if not resolved.is_relative_to(root):
            msg = "Detected path traversal outside the storage root"
            raise _SuspiciousFileOperation(msg)
        return str(resolved)

    def get_modified_time(self, name: str) -> datetime:
        """Return the native modification timestamp as an aware UTC datetime."""
        key = self._qualified_name(name)
        raw = self._store.head(key).last_modified
        if not raw and self._store.scheme in {"file", "local"}:
            return datetime.fromtimestamp(Path(self.path(name)).stat().st_mtime, tz=UTC)
        return self._parse_utc_timestamp(raw, label="modification")

    def get_created_time(self, name: str) -> datetime:
        """Return the file creation timestamp as an aware UTC datetime."""
        return self._resolve_timestamp(
            name,
            stat_attr="st_birthtime",
            attr_keys=("created_at", "creation_time"),
            label="creation",
        )

    def get_accessed_time(self, name: str) -> datetime:
        """Return the file access timestamp as an aware UTC datetime."""
        return self._resolve_timestamp(
            name,
            stat_attr="st_atime",
            attr_keys=("accessed_at", "access_time"),
            label="access",
        )

    def _open(self, name: str, mode: str = "rb") -> _ReadableFile:
        """Return a seekable Django file over the native synchronous reader."""
        self._validate_mode(mode)
        return _StoredFile(self._store, self._qualified_name(name), name=name, mode=mode)

    def _save(self, name: str, content: Any) -> str:
        """Stream Django's already allocated file chunk by chunk into a native multipart upload."""
        self._store.put_stream(self._qualified_name(name), self._file_chunks(content), **self._digest_options(content))
        return name

    @staticmethod
    def _digest_options(content: Any) -> "_DigestOptions":
        """Extract optional string integrity digest attributes from a Django content object."""
        options: _DigestOptions = {}
        if isinstance(sha256 := getattr(content, "sha256", None), str):
            options["expected_sha256"] = sha256
        if isinstance(crc32c := getattr(content, "crc32c", None), str):
            options["expected_crc32c"] = crc32c
        if isinstance(md5 := getattr(content, "md5", None), str):
            options["expected_md5"] = md5
        return options

    async def _aget_available_name(self, name: str, max_length: int | None) -> str:
        """Apply Django's alternative-name and truncation rules with async probes."""
        directory, filename = posixpath.split(name)
        extension = "".join(PurePosixPath(filename).suffixes)
        root = filename.removesuffix(extension)
        while (max_length and len(name) > max_length) or (not self._file_overwrite and await self.aexists(name)):
            name = posixpath.join(directory, self.get_alternative_name(root, extension))
            if max_length is None:
                continue
            truncation = len(name) - max_length
            if truncation > 0:
                root = root[:-truncation]
                if not root:
                    msg = f'Storage can not find an available filename for "{name}" within max_length={max_length}'
                    raise _SuspiciousFileOperation(msg)
                name = posixpath.join(directory, self.get_alternative_name(root, extension))
        return self._validate_name(name)

    def _qualified_name(self, name: str | None, *, allow_empty: bool = False) -> str:
        if name is None:
            msg = "A file name is required"
            raise ValueError(msg)
        relative = self._validate_name(name, allow_empty=allow_empty)
        return "/".join(part for part in (self._location, relative) if part)

    def _public_url(self, key: str) -> str:
        if self._base_url is None:
            msg = "A base URL or signing configuration is required"
            raise ValueError(msg)
        return self._base_url + quote(key, safe="/")

    def _resolve_timestamp(
        self,
        name: str,
        *,
        stat_attr: str,
        attr_keys: tuple[str, ...],
        label: str,
    ) -> datetime:
        """Resolve a creation or access timestamp from local stat or object metadata attributes."""
        if self._store.scheme in {"file", "local"}:
            stat_result = Path(self.path(name)).stat()
            timestamp = (
                getattr(stat_result, "st_birthtime", stat_result.st_ctime)
                if stat_attr == "st_birthtime"
                else getattr(stat_result, stat_attr)
            )
            return datetime.fromtimestamp(timestamp, tz=UTC)
        key = self._qualified_name(name)
        attributes = self._store.head(key).attributes
        raw = next((attributes[attr_key] for attr_key in attr_keys if attributes.get(attr_key)), None)
        if raw is None:
            msg = f"The storage backend does not expose {label} timestamps"
            raise NotImplementedError(msg)
        return self._parse_utc_timestamp(raw, label=label)

    @staticmethod
    def _parse_utc_timestamp(raw: str | None, *, label: str) -> datetime:
        """Parse an ISO-8601 timestamp string into an aware UTC datetime."""
        if raw is None:
            msg = f"The storage backend does not expose a {label} timestamp"
            raise NotImplementedError(msg)
        try:
            parsed = datetime.fromisoformat(raw)
        except (ValueError, TypeError) as exc:
            msg = f"The storage backend does not expose a {label} timestamp"
            raise NotImplementedError(msg) from exc
        if parsed.tzinfo is None:
            msg = "The storage backend does not expose a timezone-aware timestamp"
            raise NotImplementedError(msg)
        return parsed.astimezone(UTC)

    @staticmethod
    def _encode_payload(content: Buffer | str) -> Buffer:
        """Encode text as UTF-8 and pass buffers through without copying."""
        return content.encode("utf-8") if isinstance(content, str) else content

    @staticmethod
    def _file_chunks(file: Any) -> Iterator[Buffer]:
        """Encode text file chunks without buffering the entire upload."""
        for chunk in file.chunks():
            yield chunk.encode("utf-8") if isinstance(chunk, str) else chunk

    @staticmethod
    def _validate_name(name: str, *, allow_empty: bool = False) -> str:
        normalized = str(name).replace("\\", "/")
        if not normalized and allow_empty:
            return ""
        if _validate_file_name is None:
            msg = "django.core.files.utils.validate_file_name is unavailable"
            raise RuntimeError(msg)
        _validate_file_name(normalized, allow_relative_path=True)
        return str(PurePosixPath(normalized))

    @staticmethod
    def _validate_mode(mode: str) -> None:
        if mode not in {"r", "rb"}:
            msg = "Django storage supports read-only file handles"
            raise ValueError(msg)


class _DigestOptions(TypedDict, total=False):
    """Typed integrity kwargs forwarded to object store upload methods."""

    expected_sha256: str
    expected_crc32c: str
    expected_md5: str


class _StoredFile(_ReadableFile):
    """Django file whose reopen operation remains bound to its native store."""

    def __init__(
        self,
        store: SyncObjectStore,
        key: str,
        *,
        name: str,
        size: int | None = None,
        mode: str = "rb",
    ) -> None:
        self._store = store
        self._key = key
        self._byte_size = size
        self.mode = mode
        handle = self._open_handle(store, key, size=size, mode=mode)
        super().__init__(handle, name=name)

    def open(self, mode: str | None = None, *args: Any, **kwargs: Any) -> Self:
        """Reset the reader or reopen the native key after the handle closes or mode changes."""
        resolved_mode = mode or self.mode
        DjangoStorage._validate_mode(resolved_mode)
        if args or kwargs:
            msg = "Native storage files do not accept local filesystem open options"
            raise TypeError(msg)
        if self.closed or resolved_mode != self.mode:
            if not self.closed:
                self.close()
            self.file = self._open_handle(self._store, self._key, mode=resolved_mode)
            self.__dict__.pop("size", None)
        else:
            self.seek(0)
        self.mode = resolved_mode
        return self

    @staticmethod
    def _open_handle(
        store: SyncObjectStore,
        key: str,
        *,
        size: int | None = None,
        mode: str = "rb",
    ) -> BinaryIO:
        """Open a binary native reader or wrap it in UTF-8 ``io.TextIOWrapper`` for text mode."""
        reader = store.open_reader(key, size=size)
        if mode == "r":
            return cast("BinaryIO", io.TextIOWrapper(cast("Any", reader), encoding="utf-8"))
        return cast("BinaryIO", reader)


class _StorageConfigSerializer(_SerializerBase):
    """Serialize Vertebra storage configs through public Django migration hooks."""

    def serialize(self) -> tuple[str, set[str]]:
        if _writer_module is None:
            msg = "django.db.migrations.writer is unavailable"
            raise RuntimeError(msg)
        imports = {"import vertebra.storage"}
        arguments = []
        for field in fields(self.value):
            value, value_imports = _writer_module.MigrationWriter.serialize(getattr(self.value, field.name))
            imports.update(value_imports)
            arguments.append(f"{field.name}={value}")
        return f"vertebra.storage.{type(self.value).__name__}({', '.join(arguments)})", imports


if _writer_module is not None:
    for _config_type in get_args(StorageConfig.__value__):
        _writer_module.MigrationWriter.register_serializer(_config_type, _StorageConfigSerializer)
