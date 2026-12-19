"""Advanced Alchemy StorageBackend implementation backed by SyncObjectStore and AsyncObjectStore."""

import builtins
import datetime as dt
import inspect
import os
import threading
import types
import weakref
from collections.abc import AsyncIterable, AsyncIterator, Buffer, Callable, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Self, cast

from vertebra.extensions.storage_common import normalize_storage_uri, resolve_object_store_pair
from vertebra.storage import (
    AsyncGcpTokenCache,
    AsyncObjectStore,
    ObjectMeta,
    PutResult,
    SigningConfig,
    StorageConfig,
    SyncGcpTokenCache,
    SyncObjectStore,
)
from vertebra.storage.arrow import normalize_arrow_format, write_batches_async, write_batches_sync
from vertebra.typing import ImproperConfigurationError, MissingDependencyError

try:
    from advanced_alchemy.types.file_object import StorageBackend as AAStorageBackend
    from advanced_alchemy.types.file_object import storages
except ImportError as exc:
    raise MissingDependencyError(
        "advanced-alchemy",
        install_package="advanced-alchemy",
    ) from exc

if TYPE_CHECKING:
    from advanced_alchemy.types.file_object.base import AsyncDataLike, DataLike, PathLike
    from advanced_alchemy.types.file_object.file import FileObject
    from advanced_alchemy.types.file_object.registry import StorageRegistry

__all__ = (
    "ObjectStoreBackend",
    "register_storage_backend",
)

_READER_BOUNDED_LOCK: Final[threading.Lock] = threading.Lock()
_READER_BOUNDED_CACHE: dict[tuple[int, str], tuple[weakref.ref[Any], bool]] = {}


def _reader_cache_target(reader: Callable[..., object]) -> tuple[Any, str]:
    """Return a weakref-friendly cache target and binding tag for a stream ``read`` callable."""
    if isinstance(reader, types.MethodType):
        return reader.__func__, "bound"
    if isinstance(reader, types.BuiltinMethodType):
        owner = reader.__self__
        if owner is not None and not isinstance(owner, types.ModuleType):
            target = owner if isinstance(owner, type) else type(owner)
            kind = "builtin_cls" if isinstance(owner, type) else "builtin"
            return target, f"{kind}:{reader.__name__}"
    return reader, "direct"


def _reader_accepts_size(reader: Callable[..., object]) -> bool:
    """Return whether ``reader`` accepts one positional ``chunk_size`` argument, caching by identity."""
    target, tag = _reader_cache_target(reader)
    key = (id(target), tag)
    with _READER_BOUNDED_LOCK:
        entry = _READER_BOUNDED_CACHE.get(key)
        if entry is not None and entry[0]() is target:
            return entry[1]

    bounded = True
    try:
        inspect.signature(reader).bind(0)
    except TypeError:
        bounded = False
    except ValueError:
        pass

    entry_box: list[tuple[weakref.ref[Any], bool]] = []

    def _evict(_ref: weakref.ref[Any]) -> None:
        with _READER_BOUNDED_LOCK:
            if entry_box and _READER_BOUNDED_CACHE.get(key) is entry_box[0]:
                del _READER_BOUNDED_CACHE[key]

    try:
        ref = weakref.ref(target, _evict)
    except TypeError:
        return bounded
    entry = (ref, bounded)
    entry_box.append(entry)
    with _READER_BOUNDED_LOCK:
        _READER_BOUNDED_CACHE[key] = entry
    return bounded


class ObjectStoreBackend(AAStorageBackend):
    """Advanced Alchemy StorageBackend delegating zero-copy and async I/O to ObjectStore instances."""

    driver = "vertebra"

    def __init__(
        self,
        key: str = "default",
        fs: SyncObjectStore | AsyncObjectStore | str | Path | StorageConfig | None = None,
        *,
        store: SyncObjectStore | AsyncObjectStore | str | Path | StorageConfig | None = None,
        prefix: str = "",
        signing: SigningConfig | None = None,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
        **kwargs: object,
    ) -> None:
        """Initialize the storage backend for Advanced Alchemy FileObject and StoredObject columns.

        Args:
            key: Logical storage backend key registered in Advanced Alchemy's `storages` registry.
            fs: Either an `ObjectStore` instance, a `StorageConfig`, a local `Path`, or a storage URI string.
            store: Explicit `ObjectStore`, `StorageConfig`, `Path`, or URI keyword taking precedence over `fs`.
            prefix: Optional key namespace prefix prepended to all stored object paths.
            signing: Optional `SigningConfig` for presigned GET/PUT URLs when building a store from a config or URI.
            token_cache: Optional shared GCS OAuth2 token cache when building a store from a config or URI.
            **kwargs: Optional scalar string options applied when the target is a URI string.

        Raises:
            ImproperConfigurationError: When no target is supplied, or `signing` / `token_cache` accompany a
                prebuilt object store whose authentication is already fixed.
            TypeError: When the target is not an object store, storage config, Path, or URI string.
        """
        string_options: dict[str, str] = {
            str(k): str(v) for k, v in kwargs.items() if isinstance(v, (str, int, float, bool))
        }
        target = store if store is not None else fs
        explicit_prefix = self._clean_key(prefix).strip("/")
        extracted_prefix = ""
        resolved_target: SyncObjectStore | AsyncObjectStore | str | Path | StorageConfig | None = target
        if isinstance(target, Path) or (isinstance(target, str) and target.strip()):
            store_url, extracted_prefix, extracted_options = normalize_storage_uri(target)
            resolved_target = store_url
            string_options = {**extracted_options, **string_options}
        self._prefix = "/".join(part for part in (extracted_prefix.strip("/"), explicit_prefix) if part)
        sync_store, async_store = resolve_object_store_pair(
            resolved_target,
            options=string_options or None,
            signing=signing,
            token_cache=token_cache,
            missing_message="An explicit object store, storage config, or URI is required",
            strict_uri_type=True,
            already_normalized=isinstance(target, Path) or (isinstance(target, str) and bool(target.strip())),
        )

        super().__init__(key=key, fs=sync_store, **kwargs)
        self._sync_store = sync_store
        self._async_store = async_store
        self._owns_store = not isinstance(target, (SyncObjectStore, AsyncObjectStore))
        self._closed = False
        self.protocol = self._normalize_protocol(sync_store.scheme)

    @property
    def closed(self) -> bool:
        """Return True after `close()` or `aclose()` has been called."""
        return self._closed

    def close(self) -> None:
        """Close owned underlying object stores; no-op on injected external stores or repeated calls."""
        if self._closed:
            return
        self._closed = True
        if self._owns_store:
            self._sync_store.close()
            self._async_store.close()

    async def aclose(self) -> None:
        """Asynchronously close owned underlying object stores; no-op on injected external stores."""
        if self._closed:
            return
        self._closed = True
        if self._owns_store:
            await self._async_store.aclose()
            self._sync_store.close()

    def __enter__(self) -> Self:
        """Enter the synchronous context manager and return self."""
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Close owned stores when exiting the synchronous context manager."""
        _ = (exc_type, exc_val, exc_tb)
        self.close()

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context manager and return self."""
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Close owned stores when exiting the asynchronous context manager."""
        _ = (exc_type, exc_val, exc_tb)
        await self.aclose()

    @property
    def store(self) -> SyncObjectStore:
        """Return the underlying SyncObjectStore instance."""
        return self._sync_store

    @property
    def sync_store(self) -> SyncObjectStore:
        """Return the underlying SyncObjectStore instance."""
        return self._sync_store

    @property
    def async_store(self) -> AsyncObjectStore:
        """Return the underlying AsyncObjectStore instance."""
        return self._async_store

    @property
    def prefix(self) -> str:
        """Return the configured object key prefix."""
        return self._prefix

    @property
    def supports_signing(self) -> bool:
        """Return True when presigned URL generation is configured on the underlying store."""
        return self._sync_store.supports_signing

    def get_content(self, path: "PathLike", *, options: Mapping[str, object] | None = None) -> bytes:
        """Read full object bytes synchronously."""
        _ = options
        return self._sync_store.get(self._qualify(path))

    async def get_content_async(self, path: "PathLike", *, options: Mapping[str, object] | None = None) -> bytes:
        """Read full object bytes asynchronously."""
        _ = options
        return await self._async_store.get(self._qualify(path))

    def get_range(self, path: "PathLike", start: int, end: int) -> bytes:
        """Read a byte range [start, end) synchronously."""
        length = max(0, end - start)
        return self._sync_store.get_range(self._qualify(path), start, length)

    async def get_range_async(self, path: "PathLike", start: int, end: int) -> bytes:
        """Read a byte range [start, end) asynchronously."""
        length = max(0, end - start)
        return await self._async_store.get_range(self._qualify(path), start, length)

    def get_metadata(self, path: "PathLike") -> ObjectMeta:
        """Read stored object metadata synchronously."""
        return self._sync_store.head(self._qualify(path))

    async def get_metadata_async(self, path: "PathLike") -> ObjectMeta:
        """Read stored object metadata asynchronously."""
        return await self._async_store.head(self._qualify(path))

    def exists(self, path: "PathLike") -> bool:
        """Return True if the object path exists synchronously."""
        return self._sync_store.exists(self._qualify(path))

    async def exists_async(self, path: "PathLike") -> bool:
        """Return True if the object path exists asynchronously."""
        return await self._async_store.exists(self._qualify(path))

    def save_object(
        self,
        file_object: "FileObject",
        data: "DataLike",
        *,
        use_multipart: bool | None = None,
        chunk_size: int = 5 * 1024 * 1024,
        max_concurrency: int = 12,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
    ) -> "FileObject":
        """Persist a FileObject payload synchronously and populate size, etag, and last_modified."""
        _ = max_concurrency
        if chunk_size < 1:
            msg = "chunk_size must be >= 1"
            raise ValueError(msg)
        qualified = self._qualify(file_object.path)
        content_type, attributes = self._resolve_upload_headers(file_object)
        if isinstance(data, Path):
            if use_multipart is False and data.stat().st_size <= chunk_size:
                put_res = self._sync_store.put(
                    qualified,
                    data.read_bytes(),
                    content_type=content_type,
                    attributes=attributes,
                    checksum=checksum,
                    expected_sha256=expected_sha256,
                    expected_crc32c=expected_crc32c,
                    expected_md5=expected_md5,
                )
            else:
                put_res = self._sync_store.put_stream(
                    qualified,
                    self._iter_path_chunks(data, chunk_size),
                    content_type=content_type,
                    attributes=attributes,
                    checksum=checksum,
                    expected_sha256=expected_sha256,
                    expected_crc32c=expected_crc32c,
                    expected_md5=expected_md5,
                )
        elif isinstance(data, Buffer) and not use_multipart:
            put_res = self._sync_store.put(
                qualified,
                data,
                content_type=content_type,
                attributes=attributes,
                checksum=checksum,
                expected_sha256=expected_sha256,
                expected_crc32c=expected_crc32c,
                expected_md5=expected_md5,
            )
        else:
            put_res = self._sync_store.put_stream(
                qualified,
                self._iter_sync_data(data, chunk_size),
                content_type=content_type,
                attributes=attributes,
                checksum=checksum,
                expected_sha256=expected_sha256,
                expected_crc32c=expected_crc32c,
                expected_md5=expected_md5,
            )
        self._apply_put_metadata(file_object, put_res.size, put_res.etag)
        return file_object

    async def save_object_async(
        self,
        file_object: "FileObject",
        data: "AsyncDataLike",
        *,
        use_multipart: bool | None = None,
        chunk_size: int = 5 * 1024 * 1024,
        max_concurrency: int = 12,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
    ) -> "FileObject":
        """Persist a FileObject payload asynchronously and populate size, etag, and last_modified."""
        _ = max_concurrency
        if chunk_size < 1:
            msg = "chunk_size must be >= 1"
            raise ValueError(msg)
        qualified = self._qualify(file_object.path)
        content_type, attributes = self._resolve_upload_headers(file_object)
        if isinstance(data, Path):
            if use_multipart is False and data.stat().st_size <= chunk_size:
                put_res = await self._async_store.put(
                    qualified,
                    data.read_bytes(),
                    content_type=content_type,
                    attributes=attributes,
                    checksum=checksum,
                    expected_sha256=expected_sha256,
                    expected_crc32c=expected_crc32c,
                    expected_md5=expected_md5,
                )
            else:
                put_res = await self._async_store.put_stream(
                    qualified,
                    self._iter_path_chunks_async(data, chunk_size),
                    content_type=content_type,
                    attributes=attributes,
                    checksum=checksum,
                    expected_sha256=expected_sha256,
                    expected_crc32c=expected_crc32c,
                    expected_md5=expected_md5,
                )
        elif isinstance(data, Buffer) and not use_multipart:
            put_res = await self._async_store.put(
                qualified,
                data,
                content_type=content_type,
                attributes=attributes,
                checksum=checksum,
                expected_sha256=expected_sha256,
                expected_crc32c=expected_crc32c,
                expected_md5=expected_md5,
            )
        else:
            put_res = await self._async_store.put_stream(
                qualified,
                self._iter_async_data(data, chunk_size),
                content_type=content_type,
                attributes=attributes,
                checksum=checksum,
                expected_sha256=expected_sha256,
                expected_crc32c=expected_crc32c,
                expected_md5=expected_md5,
            )
        self._apply_put_metadata(file_object, put_res.size, put_res.etag)
        return file_object

    def save_arrow(
        self,
        path: "PathLike",
        data: object,
        *,
        format: str | None = None,
        file_format: str | None = None,
        batch_size: int = 65536,
        schema: object = None,
        options: Mapping[str, object] | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        **codec_options: object,
    ) -> PutResult:
        """Stream an Arrow Table, RecordBatch, or batch iterable directly to storage synchronously."""
        qualified, resolved_format, merged_options = self._prepare_arrow_write(
            path,
            file_format=file_format,
            format=format,
            options=options,
            codec_options=codec_options,
        )
        return write_batches_sync(
            self._sync_store,
            qualified,
            data,
            file_format=resolved_format,
            batch_size=batch_size,
            schema=schema,
            options=merged_options,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
        )

    async def save_arrow_async(
        self,
        path: "PathLike",
        data: object,
        *,
        format: str | None = None,
        file_format: str | None = None,
        batch_size: int = 65536,
        schema: object = None,
        options: Mapping[str, object] | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        **codec_options: object,
    ) -> PutResult:
        """Stream an Arrow Table, RecordBatch, or batch iterable directly to storage asynchronously."""
        qualified, resolved_format, merged_options = self._prepare_arrow_write(
            path,
            file_format=file_format,
            format=format,
            options=options,
            codec_options=codec_options,
        )
        return await write_batches_async(
            self._async_store,
            qualified,
            data,
            file_format=resolved_format,
            batch_size=batch_size,
            schema=schema,
            options=merged_options,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
        )

    def copy_object(self, src: "PathLike", dst: "PathLike") -> None:
        """Copy an object synchronously within the storage backend."""
        self._sync_store.copy(self._qualify(src), self._qualify(dst))

    async def copy_object_async(self, src: "PathLike", dst: "PathLike") -> None:
        """Copy an object asynchronously within the storage backend."""
        await self._async_store.copy(self._qualify(src), self._qualify(dst))

    def list_objects(self, prefix: "PathLike" = "") -> builtins.list[ObjectMeta]:
        """List stored object metadata under the given prefix synchronously."""
        qualified_prefix = self._qualify(prefix) if prefix else self._prefix
        return self._sync_store.list(qualified_prefix)

    async def list_objects_async(self, prefix: "PathLike" = "") -> builtins.list[ObjectMeta]:
        """List stored object metadata under the given prefix asynchronously."""
        qualified_prefix = self._qualify(prefix) if prefix else self._prefix
        return await self._async_store.list(qualified_prefix)

    def delete_object(self, paths: "PathLike | Sequence[PathLike]") -> None:
        """Delete one or more stored objects synchronously."""
        if isinstance(paths, (str, Path, os.PathLike)):
            self._sync_store.delete(self._qualify(paths))
            return
        qualified = [self._qualify(item) for item in paths]
        if qualified:
            self._sync_store.delete_many(qualified)

    async def delete_object_async(self, paths: "PathLike | Sequence[PathLike]") -> None:
        """Delete one or more stored objects asynchronously."""
        if isinstance(paths, (str, Path, os.PathLike)):
            await self._async_store.delete(self._qualify(paths))
            return
        qualified = [self._qualify(item) for item in paths]
        if qualified:
            await self._async_store.delete_many(qualified)

    def sign(
        self,
        paths: "PathLike | Sequence[PathLike]",
        *,
        expires_in: int | None = None,
        for_upload: bool = False,
    ) -> str | list[str]:
        """Generate presigned GET or PUT URLs for one or more object paths.

        Raises:
            NotImplementedError: When the underlying store has no `SigningConfig`.
            ValueError: When the native signer rejects the expiry or credentials.
        """
        ttl = 3600 if expires_in is None else expires_in
        if isinstance(paths, (str, Path, os.PathLike)):
            return self._sign_one(paths, expires_in=ttl, for_upload=for_upload)
        return [self._sign_one(item, expires_in=ttl, for_upload=for_upload) for item in paths]

    async def sign_async(
        self,
        paths: "PathLike | Sequence[PathLike]",
        *,
        expires_in: int | None = None,
        for_upload: bool = False,
    ) -> str | list[str]:
        """Generate presigned GET or PUT URLs asynchronously.

        Raises:
            NotImplementedError: When the underlying store has no `SigningConfig`.
            ValueError: When the native signer rejects the expiry or credentials.
        """
        ttl = 3600 if expires_in is None else expires_in
        if isinstance(paths, (str, Path, os.PathLike)):
            return await self._sign_one_async(paths, expires_in=ttl, for_upload=for_upload)
        return [await self._sign_one_async(item, expires_in=ttl, for_upload=for_upload) for item in paths]

    def _prepare_arrow_write(
        self,
        path: "PathLike",
        *,
        file_format: str | None,
        format: str | None,
        options: Mapping[str, object] | None,
        codec_options: dict[str, object],
    ) -> tuple[str, str, dict[str, object]]:
        """Qualify an Arrow object key, resolve its target format, and merge codec options."""
        qualified = self._qualify(path)
        raw_format = file_format if file_format is not None else format
        resolved_format = normalize_arrow_format(raw_format, qualified)
        merged = {**(options or {}), **codec_options}
        return qualified, resolved_format, merged

    def _require_signing(self) -> None:
        """Reject signing requests when the underlying store has no `SigningConfig`."""
        if not self.supports_signing:
            msg = f"URL signing is not configured for backend {self.key!r}: no SigningConfig is attached"
            raise NotImplementedError(msg)

    def _sign_one(self, path: "PathLike", *, expires_in: int, for_upload: bool) -> str:
        """Sign a single path using the underlying SyncObjectStore presigner."""
        qualified = self._qualify(path)
        self._require_signing()
        if for_upload:
            return self._sync_store.presign_put(qualified, expires_in_secs=expires_in)
        return self._sync_store.presign_get(qualified, expires_in_secs=expires_in)

    async def _sign_one_async(self, path: "PathLike", *, expires_in: int, for_upload: bool) -> str:
        """Sign a single path using the underlying AsyncObjectStore presigner."""
        qualified = self._qualify(path)
        self._require_signing()
        if for_upload:
            return await self._async_store.presign_put(qualified, expires_in_secs=expires_in)
        return await self._async_store.presign_get(qualified, expires_in_secs=expires_in)

    def _qualify(self, path: "PathLike") -> str:
        """Normalize a PathLike key and prepend any configured namespace prefix."""
        cleaned = self._clean_key(path)
        if not self._prefix:
            return cleaned
        if cleaned == self._prefix or cleaned.startswith(f"{self._prefix}/"):
            return cleaned
        return f"{self._prefix}/{cleaned}" if cleaned else self._prefix

    @staticmethod
    def _clean_key(path: "PathLike") -> str:
        """Reject parent traversal before a key reaches native storage."""
        cleaned = os.fspath(path).replace("\\", "/").strip().lstrip("/")
        if ".." in cleaned.split("/"):
            msg = f"Parent traversal is not permitted in storage keys: {path}"
            raise ValueError(msg)
        return cleaned

    @staticmethod
    def _normalize_protocol(scheme: str) -> str:
        """Normalize scheme aliases to canonical Advanced Alchemy protocol identifiers."""
        lowered = scheme.lower()
        if lowered == "gs":
            return "gcs"
        if lowered in {"az", "abfs", "abfss", "wasb", "wasbs", "adl"}:
            return "azure"
        if lowered == "s3a":
            return "s3"
        if lowered == "local":
            return "file"
        return lowered

    @staticmethod
    def _resolve_upload_headers(file_object: "FileObject") -> tuple[str | None, dict[str, str] | None]:
        """Extract normalized content type and string attributes from a FileObject."""
        content_type = file_object.content_type
        raw_metadata = file_object.metadata
        attributes = {str(k): str(v) for k, v in raw_metadata.items()} if raw_metadata else None
        return content_type, attributes

    @staticmethod
    def _iter_path_chunks(path: Path, chunk_size: int) -> Iterator[bytes]:
        """Yield bounded byte slices from a local file path."""
        with path.open("rb") as handle:
            while chunk := handle.read(chunk_size):
                yield chunk

    @classmethod
    async def _iter_path_chunks_async(cls, path: Path, chunk_size: int) -> AsyncIterator[bytes]:
        """Asynchronously yield bounded byte slices from a local file path."""
        for chunk in cls._iter_path_chunks(path, chunk_size):
            yield chunk

    @staticmethod
    def _apply_put_metadata(file_object: "FileObject", size: int, etag: str | None) -> None:
        """Populate size, etag, and UTC last_modified timestamp on a saved FileObject."""
        file_object.size = size
        file_object.last_modified = dt.datetime.now(tz=dt.UTC).timestamp()
        if etag:
            file_object.etag = etag

    @classmethod
    def _iter_sync_data(cls, data: "DataLike", chunk_size: int) -> Iterator[Buffer]:
        """Yield buffers or bounded file reads without collecting the source."""
        if isinstance(data, Buffer):
            view = memoryview(data).cast("B")
            for start in range(0, len(view), chunk_size):
                yield view[start : start + chunk_size]
        elif (reader := cls._get_reader(data)) is not None:
            while chunk := reader(chunk_size):
                yield cast("Buffer", chunk)
        else:
            yield from cast("Iterable[Buffer]", data)

    @classmethod
    async def _iter_async_data(cls, data: "AsyncDataLike", chunk_size: int) -> AsyncIterator[Buffer]:
        """Yield async chunks and bounded reads, retaining legacy one-read objects."""
        if isinstance(data, Buffer):
            for chunk in cls._iter_sync_data(data, chunk_size):
                yield chunk
        elif (reader := cls._get_reader(data)) is not None:
            bounded = _reader_accepts_size(reader)
            while True:
                result = reader(chunk_size) if bounded else reader()
                raw_chunk = await result if inspect.isawaitable(result) else result
                if not raw_chunk:
                    break
                yield cast("Buffer", raw_chunk)
                if not bounded:
                    break
        elif isinstance(data, AsyncIterable):
            async for chunk in data:
                yield chunk
        else:
            for chunk in cast("Iterable[Buffer]", data):
                yield chunk

    @staticmethod
    def _get_reader(data: object) -> Callable[..., object] | None:
        """Resolve direct and upload-wrapper file readers."""
        reader: object = getattr(data, "read", None)
        if callable(reader):
            return reader
        for attr in ("file", "stream"):
            nested_reader: object = getattr(getattr(data, attr, None), "read", None)
            if callable(nested_reader):
                return nested_reader
        return None


def register_storage_backend(
    store_or_key: SyncObjectStore | AsyncObjectStore | str | Path | StorageConfig,
    *,
    store: SyncObjectStore | AsyncObjectStore | str | Path | StorageConfig | None = None,
    key: str = "default",
    prefix: str = "",
    set_default: bool = False,
    registry: "StorageRegistry | None" = None,
    signing: SigningConfig | None = None,
    token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
) -> ObjectStoreBackend:
    """Register an ObjectStoreBackend into Advanced Alchemy's `storages` registry.

    Args:
        store_or_key: Either a configured ObjectStore, storage URI string, or backend key name.
        store: Optional explicit ObjectStore or storage URI string when first argument is key name.
        key: Backend key referenced by `FileObject(backend=key)` and `StoredObject(backend=key)`.
        prefix: Optional object key prefix applied to all operations on this backend.
        set_default: When True, configure `ObjectStoreBackend` as the registry's default URI backend class.
        registry: Optional custom StorageRegistry instance (defaults to advanced_alchemy.types.file_object.storages).
        signing: Optional `SigningConfig` forwarded when the store is built from a config or URI.
        token_cache: Optional shared GCS OAuth2 token cache forwarded when the store is built from a config or URI.

    Returns:
        The registered `ObjectStoreBackend` instance.
    """
    target_registry = storages if registry is None else registry
    if store is not None:
        resolved_key = str(store_or_key) if key == "default" else key
        resolved_store = store
    elif isinstance(store_or_key, str) and ("://" not in store_or_key and not store_or_key.startswith("/")):
        msg = "A backend key requires an explicit object store, storage config, or URI"
        raise ImproperConfigurationError(msg)
    else:
        resolved_key = key
        resolved_store = store_or_key
    backend = ObjectStoreBackend(
        key=resolved_key, fs=resolved_store, prefix=prefix, signing=signing, token_cache=token_cache
    )
    target_registry.register_backend(backend)
    if set_default:
        target_registry.set_default_backend("vertebra.extensions.alchemy.storage.ObjectStoreBackend")
    return backend
