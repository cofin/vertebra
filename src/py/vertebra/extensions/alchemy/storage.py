"""Advanced Alchemy StorageBackend implementation backed by SyncObjectStore and AsyncObjectStore."""

import builtins
import datetime as dt
import inspect
import io
import os
from collections.abc import (
    AsyncIterable,
    AsyncIterator,
    Buffer,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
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
from vertebra.utils._weak_cache import WeakIdentityCache, callable_cache_target
from vertebra.utils.concurrency import run_sync, shield_cleanup
from vertebra.utils.type_guards import is_coroutine_callable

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

_READER_BOUNDED_CACHE: Final[WeakIdentityCache[str, bool]] = WeakIdentityCache()
_PROTOCOL_ALIASES: Final[dict[str, str]] = {
    "gs": "gcs",
    "az": "azure",
    "abfs": "azure",
    "abfss": "azure",
    "wasb": "azure",
    "wasbs": "azure",
    "adl": "azure",
    "s3a": "s3",
    "local": "file",
}


def _inspect_reader_accepts_size(reader: Callable[..., object]) -> bool:
    """Inspect whether ``reader`` accepts one positional ``chunk_size`` argument."""
    try:
        inspect.signature(reader).bind(0)
    except TypeError:
        return False
    except ValueError:
        return True
    return True


def _reader_accepts_size(reader: Callable[..., object]) -> bool:
    """Return whether ``reader`` accepts one positional ``chunk_size`` argument, caching by identity."""
    target, tag = callable_cache_target(reader)
    return _READER_BOUNDED_CACHE.get_or_compute(
        target,
        tag,
        lambda: _inspect_reader_accepts_size(reader),
    )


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
        """Initialize the storage backend for Advanced Alchemy FileObject and StoredObject columns."""
        string_options: dict[str, str] = {
            str(k): str(v) for k, v in kwargs.items() if isinstance(v, (str, int, float, bool))
        }
        target = store if store is not None else fs
        explicit_prefix = self._clean_key(prefix).strip("/")
        extracted_prefix = ""
        resolved_target: SyncObjectStore | AsyncObjectStore | str | Path | StorageConfig | None = target
        is_path_or_uri = isinstance(target, Path) or (isinstance(target, str) and bool(target.strip()))
        if is_path_or_uri:
            store_url, extracted_prefix, extracted_options = normalize_storage_uri(cast("str | Path", target))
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
            already_normalized=is_path_or_uri,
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
        return self._sync_store.get_range(self._qualify(path), start, max(0, end - start))

    async def get_range_async(self, path: "PathLike", start: int, end: int) -> bytes:
        """Read a byte range [start, end) asynchronously."""
        return await self._async_store.get_range(self._qualify(path), start, max(0, end - start))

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
        qualified, put_kwargs = self._prepare_put(
            file_object,
            chunk_size=chunk_size,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
        )
        if isinstance(data, Path):
            if use_multipart is False and data.stat().st_size <= chunk_size:
                put_res = self._sync_store.put(qualified, data.read_bytes(), **put_kwargs)
            else:
                put_res = self._sync_store.put_stream(qualified, self._iter_path_chunks(data, chunk_size), **put_kwargs)
        elif isinstance(data, Buffer) and not use_multipart:
            put_res = self._sync_store.put(qualified, data, **put_kwargs)
        else:
            put_res = self._sync_store.put_stream(qualified, self._iter_sync_data(data, chunk_size), **put_kwargs)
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
        qualified, put_kwargs = self._prepare_put(
            file_object,
            chunk_size=chunk_size,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
        )
        if isinstance(data, Path):
            if use_multipart is False and (await run_sync(data.stat)).st_size <= chunk_size:
                put_res = await self._async_store.put(qualified, await run_sync(data.read_bytes), **put_kwargs)
            else:
                put_res = await self._async_store.put_stream(
                    qualified,
                    self._iter_path_chunks_async(data, chunk_size),
                    **put_kwargs,
                )
        elif isinstance(data, Buffer) and not use_multipart:
            put_res = await self._async_store.put(qualified, data, **put_kwargs)
        else:
            put_res = await self._async_store.put_stream(
                qualified,
                self._iter_async_data(data, chunk_size),
                **put_kwargs,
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
        qualified, arrow_kwargs = self._prepare_arrow_kwargs(
            path,
            file_format=file_format,
            format=format,
            batch_size=batch_size,
            schema=schema,
            options=options,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            codec_options=codec_options,
        )
        return write_batches_sync(self._sync_store, qualified, data, **arrow_kwargs)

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
        qualified, arrow_kwargs = self._prepare_arrow_kwargs(
            path,
            file_format=file_format,
            format=format,
            batch_size=batch_size,
            schema=schema,
            options=options,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            codec_options=codec_options,
        )
        return await write_batches_async(self._async_store, qualified, data, **arrow_kwargs)

    def copy_object(self, src: "PathLike", dst: "PathLike") -> None:
        """Copy an object synchronously within the storage backend."""
        self._sync_store.copy(self._qualify(src), self._qualify(dst))

    async def copy_object_async(self, src: "PathLike", dst: "PathLike") -> None:
        """Copy an object asynchronously within the storage backend."""
        await self._async_store.copy(self._qualify(src), self._qualify(dst))

    def list_objects(self, prefix: "PathLike" = "") -> builtins.list[ObjectMeta]:
        """List stored object metadata under the given prefix synchronously."""
        return self._sync_store.list(self._qualify(prefix) if prefix else self._prefix)

    async def list_objects_async(self, prefix: "PathLike" = "") -> builtins.list[ObjectMeta]:
        """List stored object metadata under the given prefix asynchronously."""
        return await self._async_store.list(self._qualify(prefix) if prefix else self._prefix)

    def delete_object(self, paths: "PathLike | Sequence[PathLike]") -> None:
        """Delete one or more stored objects synchronously."""
        if isinstance(paths, (str, Path, os.PathLike)):
            self._sync_store.delete(self._qualify(paths))
            return
        if qualified := [self._qualify(item) for item in paths]:
            self._sync_store.delete_many(qualified)

    async def delete_object_async(self, paths: "PathLike | Sequence[PathLike]") -> None:
        """Delete one or more stored objects asynchronously."""
        if isinstance(paths, (str, Path, os.PathLike)):
            await self._async_store.delete(self._qualify(paths))
            return
        if qualified := [self._qualify(item) for item in paths]:
            await self._async_store.delete_many(qualified)

    def sign(
        self,
        paths: "PathLike | Sequence[PathLike]",
        *,
        expires_in: int | None = None,
        for_upload: bool = False,
    ) -> str | list[str]:
        """Generate presigned GET or PUT URLs for one or more object paths."""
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
        """Generate presigned GET or PUT URLs asynchronously."""
        ttl = 3600 if expires_in is None else expires_in
        if isinstance(paths, (str, Path, os.PathLike)):
            return await self._sign_one_async(paths, expires_in=ttl, for_upload=for_upload)
        return [await self._sign_one_async(item, expires_in=ttl, for_upload=for_upload) for item in paths]

    def _prepare_put(
        self,
        file_object: "FileObject",
        *,
        chunk_size: int,
        checksum: bool,
        expected_sha256: str | None,
        expected_crc32c: str | None,
        expected_md5: str | None,
    ) -> tuple[str, dict[str, Any]]:
        """Validate chunk size and resolve qualified key plus common store upload keyword arguments."""
        if chunk_size < 1:
            msg = "chunk_size must be >= 1"
            raise ValueError(msg)
        content_type, attributes = self._resolve_upload_headers(file_object)
        return self._qualify(file_object.path), {
            "content_type": content_type,
            "attributes": attributes,
            "checksum": checksum,
            "expected_sha256": expected_sha256,
            "expected_crc32c": expected_crc32c,
            "expected_md5": expected_md5,
        }

    def _prepare_arrow_kwargs(
        self,
        path: "PathLike",
        *,
        file_format: str | None,
        format: str | None,
        batch_size: int,
        schema: object,
        options: Mapping[str, object] | None,
        checksum: bool,
        expected_sha256: str | None,
        expected_crc32c: str | None,
        expected_md5: str | None,
        codec_options: dict[str, object],
    ) -> tuple[str, dict[str, Any]]:
        """Qualify an Arrow object key and build shared ``write_batches_*`` keyword arguments."""
        qualified = self._qualify(path)
        return qualified, {
            "file_format": normalize_arrow_format(file_format if file_format is not None else format, qualified),
            "batch_size": batch_size,
            "schema": schema,
            "options": {**(options or {}), **codec_options},
            "checksum": checksum,
            "expected_sha256": expected_sha256,
            "expected_crc32c": expected_crc32c,
            "expected_md5": expected_md5,
        }

    def _sign_one(self, path: "PathLike", *, expires_in: int, for_upload: bool) -> str:
        """Sign a single path using the underlying SyncObjectStore presigner."""
        qualified = self._qualify(path)
        if not self.supports_signing:
            msg = f"URL signing is not configured for backend {self.key!r}: no SigningConfig is attached"
            raise NotImplementedError(msg)
        signer = self._sync_store.presign_put if for_upload else self._sync_store.presign_get
        return signer(qualified, expires_in_secs=expires_in)

    async def _sign_one_async(self, path: "PathLike", *, expires_in: int, for_upload: bool) -> str:
        """Sign a single path using the underlying AsyncObjectStore presigner."""
        qualified = self._qualify(path)
        if not self.supports_signing:
            msg = f"URL signing is not configured for backend {self.key!r}: no SigningConfig is attached"
            raise NotImplementedError(msg)
        signer = self._async_store.presign_put if for_upload else self._async_store.presign_get
        return await signer(qualified, expires_in_secs=expires_in)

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
        return _PROTOCOL_ALIASES.get(lowered, lowered)

    @staticmethod
    def _resolve_upload_headers(file_object: "FileObject") -> tuple[str | None, dict[str, str] | None]:
        """Extract normalized content type and string attributes from a FileObject."""
        raw_metadata = file_object.metadata
        return file_object.content_type, ({str(k): str(v) for k, v in raw_metadata.items()} if raw_metadata else None)

    @staticmethod
    def _iter_path_chunks(path: Path, chunk_size: int) -> Iterator[bytes]:
        """Yield bounded byte slices from a local file path."""
        with path.open("rb") as handle:
            while chunk := handle.read(chunk_size):
                yield chunk

    @classmethod
    async def _iter_path_chunks_async(cls, path: Path, chunk_size: int) -> AsyncIterator[bytes]:
        """Asynchronously yield bounded byte slices from a local file path off the event loop."""
        handle = await run_sync(path.open, "rb")
        try:
            while chunk := await run_sync(handle.read, chunk_size):
                yield chunk
        finally:
            await shield_cleanup(run_sync(handle.close))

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
        """Yield async chunks and bounded reads, offloading ``io.IOBase`` readers via ``run_sync``.

        Non-``io.IOBase`` readers (including coroutine functions, PyO3 native async handles, and
        synchronous wrappers returning an ``Awaitable``) run on the active event loop so they never
        execute in a worker thread lacking a running loop.
        """
        if isinstance(data, Buffer):
            for chunk in cls._iter_sync_data(data, chunk_size):
                yield chunk
        elif (reader := cls._get_reader(data)) is not None:
            bounded = _reader_accepts_size(reader)
            owner = getattr(reader, "__self__", None)
            offload_sync = isinstance(owner, io.IOBase) and not is_coroutine_callable(reader)
            while True:
                if offload_sync:
                    raw_chunk = await (run_sync(reader, chunk_size) if bounded else run_sync(reader))
                else:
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
    """Register an ObjectStoreBackend into Advanced Alchemy's `storages` registry."""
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
