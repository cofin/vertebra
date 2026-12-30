"""SQLSpec ObjectStoreProtocol backend and Arrow Flight codec."""

import contextlib
import threading
from collections.abc import AsyncIterable, AsyncIterator, Buffer, Iterable, Iterator, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast, overload
from urllib.parse import unquote, urlparse

from vertebra.extensions.storage_common import normalize_storage_uri, resolve_object_store_pair
from vertebra.storage import (
    AsyncGcpTokenCache,
    AsyncObjectStore,
    AsyncReadableFile,
    ObjectMeta,
    PutResult,
    SigningConfig,
    StorageConfig,
    StreamingStorageResponse,
    SyncGcpTokenCache,
    SyncObjectStore,
    SyncReadableFile,
)
from vertebra.storage.arrow import (
    iter_batches_async,
    iter_batches_sync,
    normalize_arrow_format,
    read_table_async,
    read_table_sync,
    write_batches_async,
    write_batches_sync,
)
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

try:
    from sqlspec.exceptions import MissingDependencyError as SQLSpecMissingDependencyError
    from sqlspec.protocols import ObjectStoreProtocol
    from sqlspec.storage.backends.base import ObjectStoreBase
    from sqlspec.storage.pipeline import AsyncStoragePipeline, SyncStoragePipeline
    from sqlspec.storage.registry import StorageRegistry
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager, AbstractContextManager

    from sqlspec.storage.pipeline import StorageFormat
    from sqlspec.storage.registry import StorageBackendFactory
    from sqlspec.typing import ArrowRecordBatch, ArrowTable

    from vertebra.db.arrow import ArrowCursor
    from vertebra.storage._native import StorageBuffer

__all__ = (
    "ArrowFlightSerializer",
    "ObjectStoreBackend",
    "ObjectStoreRegistry",
    "get_object_store_registry",
    "register_storage_alias",
)


class ArrowFlightSerializer:
    """Serializer converting Arrow Flight descriptors to and from MessagePack."""

    __slots__ = ()

    @staticmethod
    def serialize_descriptor(descriptor: Any) -> bytes:
        """Serialize a flight descriptor to MessagePack bytes."""
        return encode_msgpack_bytes(descriptor)

    @staticmethod
    def deserialize_descriptor(payload: bytes) -> Any:
        """Deserialize a flight descriptor from MessagePack bytes."""
        return decode_msgpack(payload)


class ObjectStoreBackend(ObjectStoreBase):
    """SQLSpec ObjectStoreBase implementation backed by Vertebra's native ObjectStore."""

    __slots__ = (
        "_async_store",
        "_base_path",
        "_closed",
        "_local_root",
        "_owns_store",
        "_parsed_store_uri",
        "_store_prefix",
        "_sync_store",
        "protocol",
        "store_uri",
    )

    backend_type: ClassVar[str] = "vertebra"

    def __init__(
        self,
        uri: str | Path | SyncObjectStore | AsyncObjectStore | StorageConfig | None = None,
        *,
        store: SyncObjectStore | AsyncObjectStore | StorageConfig | None = None,
        base_path: str = "",
        prefix: str = "",
        options: dict[str, str] | None = None,
        signing: SigningConfig | None = None,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the SQLSpec storage backend from a URI, local path, config, or pre-configured ObjectStore.

        Args:
            uri: A storage URI (`memory://`, `file://`, `local://`, `s3://`, `s3a://`, `gs://`, `gcs://`,
                `az://`, `azure://`, `abfs://`, `abfss://`, `wasb://`, `wasbs://`, `adl://`, `oci://`, `r2://`,
                `b2://`), a local filesystem path, a `StorageConfig`, or a pre-configured `ObjectStore`.
            store: Optional explicit `ObjectStore` instance taking precedence over `uri`.
            base_path: Base path prefix prepended to relative object paths.
            prefix: Alias for `base_path` when configuring key namespaces directly.
            options: Optional string options passed to `ObjectStore` when constructed from a URI. For
                `file://` and `local://` targets, `create_dirs="false"` raises instead of creating a
                missing root directory.
            signing: Optional `SigningConfig` for presigned GET/PUT URL generation.
            token_cache: Optional shared `GcpTokenCache` for GCS OAuth2 bearer token refresh when building a store
                from a config or URI.
            **kwargs: Additional scalar backend options merged into `options`.

        Raises:
            ImproperConfigurationError: When no target is supplied, or `signing` / `token_cache` accompany a
                prebuilt object store whose authentication is already fixed.
        """
        self._reject_traversal(base_path)
        self._reject_traversal(prefix)
        merged_options: dict[str, str] = dict(options or {})
        for key, value in kwargs.items():
            if isinstance(value, (str, int, float, bool)):
                merged_options.setdefault(str(key), str(value))

        target: str | Path | SyncObjectStore | AsyncObjectStore | StorageConfig | None = (
            store if store is not None else uri
        )
        extracted_prefix = ""
        resolved_target: str | Path | SyncObjectStore | AsyncObjectStore | StorageConfig | None = target
        if store is None and (isinstance(uri, Path) or (isinstance(uri, str) and uri.strip())):
            store_url, extracted_prefix, extracted_options = normalize_storage_uri(uri)
            resolved_target = store_url
            merged_options = {**extracted_options, **merged_options}

        sync_store, async_store = resolve_object_store_pair(
            resolved_target,
            options=merged_options or None,
            signing=signing,
            token_cache=token_cache,
            missing_message="SQLSpec storage requires an explicit store, configuration, or URI",
            already_normalized=store is None
            and (isinstance(uri, Path) or (isinstance(uri, str) and bool(uri.strip()))),
        )

        explicit_prefix = (base_path or prefix).strip("/")
        combined_prefix = "/".join(part for part in (extracted_prefix.strip("/"), explicit_prefix) if part)
        self._sync_store = sync_store
        self._async_store = async_store
        self._base_path = combined_prefix
        self._owns_store = not isinstance(target, (SyncObjectStore, AsyncObjectStore))
        self._closed = False
        self.store_uri = uri if store is not None and isinstance(uri, str) and uri.strip() else sync_store.url
        parsed = self._parsed_store_uri = urlparse(self.store_uri)
        self.protocol = self._normalize_protocol(parsed.scheme or sync_store.scheme)
        self._store_prefix = parsed.path.strip("/")
        self._local_root: Path | None = None
        if self.protocol == "file":
            authority = parsed.netloc if parsed.netloc.lower() != "localhost" else ""
            self._local_root = Path(unquote(authority + parsed.path)).resolve()

    @property
    def closed(self) -> bool:
        """Return True after `close()` or `aclose()` has been called."""
        return self._closed

    @property
    def sync_store(self) -> SyncObjectStore:
        """Return the underlying SyncObjectStore instance."""
        return self._sync_store

    @property
    def async_store(self) -> AsyncObjectStore:
        """Return the underlying AsyncObjectStore instance."""
        return self._async_store

    @property
    def base_path(self) -> str:
        """Return the configured base path prefix."""
        return self._base_path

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
        self.close()

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context manager and return self."""
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Close owned stores when exiting the asynchronous context manager."""
        await self.aclose()

    def resolve_uri(self, path: str | Path) -> str:
        """Resolve a backend-relative path to its unsigned canonical address."""
        resolved = self._qualify(path)
        parsed = self._parsed_store_uri
        if self._local_root is not None:
            candidate = (self._local_root / resolved).resolve()
            if not candidate.is_relative_to(self._local_root):
                msg = f"Path traversal outside storage root rejected: {path}"
                raise ValueError(msg)
            return str(candidate)
        joined = "/".join(part for part in (self._store_prefix, resolved.strip("/")) if part)
        authority = f"{parsed.scheme}://{parsed.netloc}"
        if parsed.netloc:
            return f"{authority}/{joined}" if joined else authority
        return f"{authority}{joined}"

    def supports_direct_arrow_write(self, file_format: "StorageFormat", *, overwrite: bool = True) -> bool:
        """Return True when the backend supports direct streaming writes for `file_format`."""
        lowered = str(file_format).strip().lower()
        return lowered in {"parquet", "arrow", "ipc", "arrow-ipc", "feather", "csv"}

    def read_bytes_sync(self, path: str | Path, **kwargs: Any) -> bytes:
        """Read full object bytes synchronously."""
        return self._sync_store.get(self._qualify(path), expected_sha256=kwargs.get("expected_sha256"))

    def write_bytes_sync(self, path: str | Path, data: bytes, *, overwrite: bool = True, **kwargs: Any) -> None:
        """Write full object bytes synchronously."""
        self._sync_store.put(self._qualify(path), data, **self._write_options(kwargs, overwrite=overwrite))

    def read_text_sync(self, path: str | Path, encoding: str = "utf-8", **kwargs: Any) -> str:
        """Read and decode UTF-8 text from an object synchronously."""
        return self.read_bytes_sync(path, **kwargs).decode(encoding)

    def write_text_sync(
        self, path: str | Path, data: str, encoding: str = "utf-8", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Encode and write text to an object synchronously."""
        self.write_bytes_sync(path, data.encode(encoding), overwrite=overwrite, **kwargs)

    def exists_sync(self, path: str | Path, **kwargs: Any) -> bool:
        """Return True if the object exists synchronously."""
        return self._sync_store.exists(self._qualify(path))

    def delete_sync(self, path: str | Path, *, recursive: bool = False, **kwargs: Any) -> None:
        """Delete an object or key prefix synchronously."""
        qualified = self._qualify(path).rstrip("/")
        dir_prefix = f"{qualified}/" if qualified else ""
        if recursive:
            try:
                items = self._sync_store.list(dir_prefix)
            except NotADirectoryError:
                items = []
            keys = [item.path for item in items if not dir_prefix or item.path.startswith(dir_prefix)]
            if qualified and self._sync_store.exists(qualified):
                keys.append(qualified)
            if keys:
                self._sync_store.delete_many(keys)
            return
        is_exact = bool(qualified) and self._sync_store.exists(qualified)
        if not is_exact and self._has_prefix_sync(dir_prefix):
            msg = f"Cannot delete directory without recursive=True: {path}"
            raise IsADirectoryError(msg)
        if qualified:
            self._sync_store.delete(qualified)

    def delete_many_sync(
        self,
        paths: Iterable[str | Path],
        *,
        missing_ok: bool = True,
        batch_size: int = 1000,
        **kwargs: Any,
    ) -> None:
        """Delete multiple qualified object keys in batches synchronously."""
        _ = kwargs
        if isinstance(paths, (str, bytes, bytearray, Path)):
            msg = "delete_many_sync paths must be a sequence of object keys, not a single str, bytes, or Path"
            raise TypeError(msg)
        qualified = [self._qualify(path) for path in paths]
        if not qualified:
            return
        if not missing_ok:
            for key in qualified:
                if not self._sync_store.exists(key):
                    raise FileNotFoundError(key)
        self._sync_store.delete_many(qualified, batch_size=batch_size)

    def delete_prefix_sync(self, prefix: str | Path, *, batch_size: int = 1000) -> int:
        """Delete objects under a qualified segment-aligned prefix in batches synchronously."""
        qualified = self._qualify(prefix).rstrip("/")
        boundary = f"{qualified}/" if qualified else ""
        return self._sync_store.delete_prefix(boundary, batch_size=batch_size)

    def copy_sync(self, source: str | Path, destination: str | Path, **kwargs: Any) -> None:
        """Copy an object within the store synchronously."""
        self._sync_store.copy(self._qualify(source), self._qualify(destination))

    def move_sync(self, source: str | Path, destination: str | Path, **kwargs: Any) -> None:
        """Move an object within the store synchronously."""
        self._sync_store.rename(self._qualify(source), self._qualify(destination))

    def list_objects_sync(self, prefix: str = "", recursive: bool = True, **kwargs: Any) -> list[str]:
        """List relative object keys matching the optional prefix synchronously."""
        try:
            items = self._sync_store.list(self._list_prefix(prefix))
        except NotADirectoryError:
            return []
        return self._format_listed_objects(items, prefix=prefix, recursive=recursive)

    def glob_sync(self, pattern: str, **kwargs: Any) -> list[str]:
        """Match relative object keys against a shell-style or URI-qualified glob pattern synchronously.

        The pattern is qualified with `base_path` and matched against full keys by `SyncObjectStore.glob`;
        returned keys are relative to `base_path`. An empty pattern matches nothing.
        """
        if not pattern.strip():
            return []
        try:
            matches = self._sync_store.glob(self._qualify(pattern))
        except NotADirectoryError:
            return []
        return [self._unqualify(meta.path) for meta in matches]

    def is_object_sync(self, path: str | Path) -> bool:
        """Return True when `path` points to a stored object."""
        return self.exists_sync(path)

    def is_path_sync(self, path: str | Path) -> bool:
        """Return True when `path` acts as a non-empty key prefix."""
        prefix_str = (path.as_posix() if isinstance(path, Path) else str(path)).strip("/")
        if not prefix_str:
            return self._has_prefix_sync(self._base_path)
        qualified = self._qualify(prefix_str).rstrip("/")
        if not qualified:
            return self._has_prefix_sync(self._base_path)
        return self._has_prefix_sync(f"{qualified}/")

    def get_metadata_sync(self, path: str | Path, **kwargs: Any) -> dict[str, object]:
        """Return metadata dictionary for a stored object synchronously."""
        return self._format_metadata(self._sync_store.head(self._qualify(path)))

    def read_arrow_sync(self, path: str | Path, **kwargs: Any) -> "ArrowTable":
        """Read a Parquet, Arrow IPC, or CSV object into a `pyarrow.Table` synchronously."""
        file_format = self._resolve_arrow_format(path, kwargs)
        return read_table_sync(self._sync_store, self._qualify(path), file_format=file_format, options=kwargs)

    def write_arrow_sync(self, path: str | Path, table: "ArrowTable", **kwargs: Any) -> None:
        """Write a Table through bounded native multipart codec output."""
        qualified, file_format, integrity, codec_options = self._prepare_arrow_write(path, kwargs)
        write_batches_sync(
            self._sync_store, qualified, table, file_format=file_format, options=codec_options, **integrity
        )

    def write_arrow_cursor_sync(self, path: str | Path, cursor: "ArrowCursor | Any", **kwargs: Any) -> None:
        """Write IPC cursor buffers through a persistent batch codec reader."""
        qualified, file_format, integrity, codec_options = self._prepare_arrow_write(path, kwargs)
        write_batches_sync(
            self._sync_store, qualified, cursor, file_format=file_format, options=codec_options, **integrity
        )

    def stream_arrow_sync(
        self,
        pattern: str,
        *,
        file_format: str = "parquet",
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> "Iterator[ArrowRecordBatch]":
        """Yield projected batches on demand from each matching native object."""
        resolved_format = normalize_arrow_format(file_format, pattern)
        for rel_path in self._resolve_pattern_matches_sync(pattern):
            yield from iter_batches_sync(
                self._sync_store,
                self._qualify(rel_path),
                file_format=resolved_format,
                batch_size=batch_size,
                options=kwargs,
            )

    def stream_read_sync(
        self,
        path: str | Path,
        chunk_size: int | None = None,
        **kwargs: Any,
    ) -> Iterator[bytes]:
        """Stream fixed-size byte chunks from a stored object synchronously."""
        for chunk in self.get_stream_sync(path, chunk_size=self._normalize_chunk_size(chunk_size)):
            yield bytes(chunk)

    def get_stream_sync(self, path: str | Path, *, chunk_size: int | None = None) -> "Iterator[StorageBuffer]":
        """Return native buffer chunks without buffering the object."""
        return self._sync_store.get_stream(self._qualify(path), chunk_size=chunk_size)

    def put_stream_sync(self, path: str | Path, chunks: Iterable[Buffer], **kwargs: Any) -> PutResult:
        """Upload buffer chunks incrementally with native write options."""
        return self._sync_store.put_stream(self._qualify(path), chunks, **self._write_options(kwargs))

    def open_write_stream_sync(
        self, path: str | Path, *, overwrite: bool = True, **kwargs: Any
    ) -> "AbstractContextManager[Any]":
        """Open a synchronous streaming byte writer backed by native multipart uploads."""
        return self._sync_store.open_writer(
            self._qualify(path),
            **self._write_options(kwargs, overwrite=overwrite, allow_part_size=True),
        )

    def list_page_sync(
        self, prefix: str = "", *, cursor: str | None = None, limit: int = 1000
    ) -> tuple[list[str], str | None]:
        """List a page of relative keys while preserving the native cursor."""
        items, next_cursor = self._sync_store.list_page(self._qualify(prefix), cursor=cursor, limit=limit)
        return [self._unqualify(item.path) for item in items], next_cursor

    def open_sync(self, path: str | Path, *, size: int | None = None, chunk_size: int = 65536) -> SyncReadableFile:
        """Create a seekable reader, resolving metadata unless its size is supplied."""
        return self._sync_store.open_reader(self._qualify(path), size=size, chunk_size=chunk_size)

    def stream_response(
        self,
        path: str | Path,
        *,
        chunk_size: int = 65_536,
        media_type: str = "application/octet-stream",
        filename: str | None = None,
    ) -> StreamingStorageResponse:
        """Construct a zero-copy `StreamingStorageResponse` descriptor for HTTP streaming."""
        key = self._qualify(path)
        meta = self._sync_store.head(key)
        headers: dict[str, str] = {"Content-Length": str(meta.size)}
        if meta.etag:
            headers["ETag"] = meta.etag
        if filename:
            headers["Content-Disposition"] = f'attachment; filename="{filename}"'
        return StreamingStorageResponse(
            store=self._sync_store,
            key=key,
            total_size=meta.size,
            chunk_size=chunk_size,
            media_type=media_type,
            headers=headers,
        )

    @overload
    def sign_sync(self, paths: str, expires_in: int = 3600, for_upload: bool = False) -> str: ...

    @overload
    def sign_sync(self, paths: list[str], expires_in: int = 3600, for_upload: bool = False) -> list[str]: ...

    def sign_sync(
        self,
        paths: str | list[str],
        expires_in: int = 3600,
        for_upload: bool = False,
    ) -> str | list[str]:
        """Generate presigned GET or PUT URLs synchronously.

        Raises:
            NotImplementedError: When the underlying store has no `SigningConfig`.
            ValueError: When the native signer rejects the expiry or credentials.
        """
        if isinstance(paths, str):
            return self._sign_single(paths, expires_in=expires_in, for_upload=for_upload)
        return [self._sign_single(item, expires_in=expires_in, for_upload=for_upload) for item in paths]

    async def read_bytes_async(self, path: str | Path, **kwargs: Any) -> bytes:
        """Read full object bytes asynchronously."""
        return await self._async_store.get(self._qualify(path), expected_sha256=kwargs.get("expected_sha256"))

    async def write_bytes_async(self, path: str | Path, data: bytes, *, overwrite: bool = True, **kwargs: Any) -> None:
        """Write full object bytes asynchronously."""
        await self._async_store.put(self._qualify(path), data, **self._write_options(kwargs, overwrite=overwrite))

    async def read_text_async(self, path: str | Path, encoding: str = "utf-8", **kwargs: Any) -> str:
        """Read and decode UTF-8 text from an object asynchronously."""
        raw = await self.read_bytes_async(path, **kwargs)
        return raw.decode(encoding)

    async def write_text_async(
        self, path: str | Path, data: str, encoding: str = "utf-8", *, overwrite: bool = True, **kwargs: Any
    ) -> None:
        """Encode and write text to an object asynchronously."""
        await self.write_bytes_async(path, data.encode(encoding), overwrite=overwrite, **kwargs)

    async def stream_read_async(
        self,
        path: str | Path,
        chunk_size: int | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[bytes]:
        """Return an asynchronous byte chunk iterator over a stored object."""
        return self._iter_bytes_async(self._qualify(path), self._normalize_chunk_size(chunk_size))

    async def exists_async(self, path: str | Path, **kwargs: Any) -> bool:
        """Return True if the object exists asynchronously."""
        return await self._async_store.exists(self._qualify(path))

    async def delete_async(self, path: str | Path, *, recursive: bool = False, **kwargs: Any) -> None:
        """Delete an object or key prefix asynchronously."""
        qualified = self._qualify(path).rstrip("/")
        dir_prefix = f"{qualified}/" if qualified else ""
        if recursive:
            try:
                items = await self._async_store.list(dir_prefix)
            except NotADirectoryError:
                items = []
            keys = [item.path for item in items if not dir_prefix or item.path.startswith(dir_prefix)]
            if qualified and await self._async_store.exists(qualified):
                keys.append(qualified)
            if keys:
                await self._async_store.delete_many(keys)
            return
        is_exact = bool(qualified) and await self._async_store.exists(qualified)
        if not is_exact and await self._has_prefix_async(dir_prefix):
            msg = f"Cannot delete directory without recursive=True: {path}"
            raise IsADirectoryError(msg)
        if qualified:
            await self._async_store.delete(qualified)

    async def delete_many_async(
        self,
        paths: Iterable[str | Path],
        *,
        missing_ok: bool = True,
        batch_size: int = 1000,
        **kwargs: Any,
    ) -> None:
        """Delete multiple qualified object keys in batches asynchronously."""
        _ = kwargs
        if isinstance(paths, (str, bytes, bytearray, Path)):
            msg = "delete_many_async paths must be a sequence of object keys, not a single str, bytes, or Path"
            raise TypeError(msg)
        qualified = [self._qualify(path) for path in paths]
        if not qualified:
            return
        if not missing_ok:
            for key in qualified:
                if not await self._async_store.exists(key):
                    raise FileNotFoundError(key)
        await self._async_store.delete_many(qualified, batch_size=batch_size)

    async def delete_prefix_async(self, prefix: str | Path, *, batch_size: int = 1000) -> int:
        """Delete objects under a qualified segment-aligned prefix in batches asynchronously."""
        qualified = self._qualify(prefix).rstrip("/")
        boundary = f"{qualified}/" if qualified else ""
        return await self._async_store.delete_prefix(boundary, batch_size=batch_size)

    async def list_objects_async(self, prefix: str = "", recursive: bool = True, **kwargs: Any) -> list[str]:
        """List relative object keys matching the optional prefix asynchronously."""
        try:
            items = await self._async_store.list(self._list_prefix(prefix))
        except NotADirectoryError:
            return []
        return self._format_listed_objects(items, prefix=prefix, recursive=recursive)

    async def copy_async(self, source: str | Path, destination: str | Path, **kwargs: Any) -> None:
        """Copy an object within the store asynchronously."""
        await self._async_store.copy(self._qualify(source), self._qualify(destination))

    async def move_async(self, source: str | Path, destination: str | Path, **kwargs: Any) -> None:
        """Move an object within the store asynchronously."""
        await self._async_store.rename(self._qualify(source), self._qualify(destination))

    async def get_metadata_async(self, path: str | Path, **kwargs: Any) -> dict[str, object]:
        """Return metadata dictionary for a stored object asynchronously."""
        return self._format_metadata(await self._async_store.head(self._qualify(path)))

    async def read_arrow_async(self, path: str | Path, **kwargs: Any) -> "ArrowTable":
        """Read a Parquet, Arrow IPC, or CSV object into a `pyarrow.Table` asynchronously."""
        file_format = self._resolve_arrow_format(path, kwargs)
        return await read_table_async(self._async_store, self._qualify(path), file_format=file_format, options=kwargs)

    async def write_arrow_async(self, path: str | Path, table: "ArrowTable", **kwargs: Any) -> None:
        """Encode off-loop and upload incrementally using native asynchronous I/O."""
        qualified, file_format, integrity, codec_options = self._prepare_arrow_write(path, kwargs)
        await write_batches_async(
            self._async_store, qualified, table, file_format=file_format, options=codec_options, **integrity
        )

    async def write_arrow_cursor_async(self, path: str | Path, cursor: "ArrowCursor | Any", **kwargs: Any) -> None:
        """Write cursor or buffer IPC through the shared off-loop batch encoder."""
        qualified, file_format, integrity, codec_options = self._prepare_arrow_write(path, kwargs)
        await write_batches_async(
            self._async_store, qualified, cursor, file_format=file_format, options=codec_options, **integrity
        )

    def stream_arrow_async(
        self,
        pattern: str,
        *,
        file_format: str = "parquet",
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> "AsyncIterator[ArrowRecordBatch]":
        """Return an `AsyncIterator[ArrowRecordBatch]` streaming matching Parquet, IPC, or CSV objects."""
        resolved_format = normalize_arrow_format(file_format, pattern)
        return self._iter_arrow_async(
            pattern,
            file_format=resolved_format,
            batch_size=batch_size,
            **kwargs,
        )

    async def glob_async(self, pattern: str, **kwargs: Any) -> list[str]:
        """Match relative object keys against a shell-style or URI-qualified glob pattern asynchronously.

        The pattern is qualified with `base_path` and matched against full keys by `AsyncObjectStore.glob`;
        returned keys are relative to `base_path`. An empty pattern matches nothing.
        """
        if not pattern.strip():
            return []
        try:
            matches = await self._async_store.glob(self._qualify(pattern))
        except NotADirectoryError:
            return []
        return [self._unqualify(meta.path) for meta in matches]

    def get_stream_async(self, path: str | Path, *, chunk_size: int | None = None) -> "AsyncIterator[StorageBuffer]":
        """Return an asynchronous native buffer iterator."""
        return self._async_store.get_stream(self._qualify(path), chunk_size=chunk_size)

    async def put_stream_async(
        self, path: str | Path, chunks: AsyncIterable[Buffer] | Iterable[Buffer], **kwargs: Any
    ) -> PutResult:
        """Upload synchronous or asynchronous chunks incrementally."""
        return await self._async_store.put_stream(self._qualify(path), chunks, **self._write_options(kwargs))

    def open_write_stream_async(
        self, path: str | Path, *, overwrite: bool = True, **kwargs: Any
    ) -> "AbstractAsyncContextManager[Any]":
        """Open an asynchronous streaming byte writer backed by native multipart uploads."""
        return self._async_store.open_writer(
            self._qualify(path),
            **self._write_options(kwargs, overwrite=overwrite, allow_part_size=True),
        )

    async def list_page_async(
        self, prefix: str = "", *, cursor: str | None = None, limit: int = 1000
    ) -> tuple[list[str], str | None]:
        """List an asynchronous page of relative keys with a native cursor."""
        items, next_cursor = await self._async_store.list_page(self._qualify(prefix), cursor=cursor, limit=limit)
        return [self._unqualify(item.path) for item in items], next_cursor

    def open_async(self, path: str | Path, *, size: int | None = None, chunk_size: int = 65536) -> AsyncReadableFile:
        """Create a seekable asynchronous reader without performing storage I/O."""
        return self._async_store.open_reader(self._qualify(path), size=size, chunk_size=chunk_size)

    @overload
    async def sign_async(self, paths: str, expires_in: int = 3600, for_upload: bool = False) -> str: ...

    @overload
    async def sign_async(self, paths: list[str], expires_in: int = 3600, for_upload: bool = False) -> list[str]: ...

    async def sign_async(
        self,
        paths: str | list[str],
        expires_in: int = 3600,
        for_upload: bool = False,
    ) -> str | list[str]:
        """Generate presigned GET or PUT URLs asynchronously.

        Raises:
            NotImplementedError: When the underlying store has no `SigningConfig`.
            ValueError: When the native signer rejects the expiry or credentials.
        """
        if isinstance(paths, str):
            return await self._sign_single_async(paths, expires_in=expires_in, for_upload=for_upload)
        return [await self._sign_single_async(item, expires_in=expires_in, for_upload=for_upload) for item in paths]

    async def _iter_bytes_async(self, key: str, chunk_size: int) -> AsyncIterator[bytes]:
        """Yield byte chunks asynchronously from the native storage stream."""
        async for chunk in self._async_store.get_stream(key, chunk_size=chunk_size):
            yield bytes(chunk)

    async def _iter_arrow_async(
        self,
        pattern: str,
        *,
        file_format: str = "parquet",
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> "AsyncIterator[ArrowRecordBatch]":
        """Yield Arrow record batches asynchronously."""
        for rel_path in await self._resolve_pattern_matches_async(pattern):
            batches = iter_batches_async(
                self._async_store,
                self._qualify(rel_path),
                file_format=file_format,
                batch_size=batch_size,
                options=kwargs,
            )
            async with contextlib.aclosing(batches):
                async for batch in batches:
                    yield batch

    def _require_signing(self) -> None:
        """Reject signing requests when the underlying store has no `SigningConfig`."""
        if not self.supports_signing:
            msg = f"URL signing not supported by backend ({self.protocol}): no SigningConfig is configured"
            raise NotImplementedError(msg)

    def _sign_single(self, path: str, *, expires_in: int, for_upload: bool) -> str:
        """Sign a single object key using the underlying ObjectStore."""
        qualified = self._qualify(path)
        self._require_signing()
        if for_upload:
            return self._sync_store.presign_put(qualified, expires_in_secs=expires_in)
        return self._sync_store.presign_get(qualified, expires_in_secs=expires_in)

    async def _sign_single_async(self, path: str, *, expires_in: int, for_upload: bool) -> str:
        """Sign a single object key asynchronously using the underlying AsyncObjectStore."""
        qualified = self._qualify(path)
        self._require_signing()
        if for_upload:
            return await self._async_store.presign_put(qualified, expires_in_secs=expires_in)
        return await self._async_store.presign_get(qualified, expires_in_secs=expires_in)

    def _strip_matching_uri_prefix(self, raw_path_or_pattern: str) -> tuple[str, bool]:
        """Strip a matching store URI prefix and report whether one was removed."""
        self._reject_traversal(raw_path_or_pattern)
        stripped = raw_path_or_pattern.strip()
        if "://" not in stripped:
            return stripped, False
        parsed_in = urlparse(stripped)
        parsed_store = self._parsed_store_uri
        in_proto = self._normalize_protocol(parsed_in.scheme)
        if in_proto != self.protocol:
            msg = f"URI scheme {parsed_in.scheme!r} does not match store URI {self.store_uri!r}"
            raise ValueError(msg)
        if in_proto == "file":
            authority = parsed_in.netloc if parsed_in.netloc.lower() != "localhost" else ""
            local_path = unquote(authority + parsed_in.path)
            self._reject_traversal(local_path)
            return local_path, True
        if in_proto == "memory":
            if parsed_store.netloc and parsed_in.netloc and parsed_in.netloc != parsed_store.netloc:
                msg = f"Memory store authority {parsed_in.netloc!r} does not match {self.store_uri!r}"
                raise ValueError(msg)
            return parsed_in.path.lstrip("/"), True
        if parsed_in.netloc != parsed_store.netloc:
            msg = f"URI bucket {parsed_in.netloc!r} does not match store URI {self.store_uri!r}"
            raise ValueError(msg)
        rel_path = parsed_in.path.lstrip("/")
        store_prefix = self._store_prefix
        if store_prefix and rel_path.startswith(f"{store_prefix}/"):
            rel_path = rel_path[len(store_prefix) + 1 :]
        elif store_prefix and rel_path == store_prefix:
            rel_path = ""
        return rel_path, True

    def _has_prefix_sync(self, prefix: str) -> bool:
        """Return True when at least one object exists under `prefix` using single-item paging."""
        dir_prefix = f"{prefix.rstrip('/')}/" if prefix.strip("/") else ""
        try:
            items, _ = self._sync_store.list_page(dir_prefix, limit=1)
        except NotADirectoryError:
            return False
        return bool(items)

    async def _has_prefix_async(self, prefix: str) -> bool:
        """Return True when at least one object exists under `prefix` asynchronously using single-item paging."""
        dir_prefix = f"{prefix.rstrip('/')}/" if prefix.strip("/") else ""
        try:
            items, _ = await self._async_store.list_page(dir_prefix, limit=1)
        except NotADirectoryError:
            return False
        return bool(items)

    def _list_prefix(self, prefix: str) -> str:
        """Resolve a listing prefix against `base_path`."""
        return self._qualify(prefix) if prefix else self._base_path

    def _format_listed_objects(self, items: Iterable[ObjectMeta], *, prefix: str, recursive: bool) -> list[str]:
        """Unqualify listed object metadata entries and apply optional non-recursive filtering."""
        rel_paths = [self._unqualify(item.path) for item in items]
        return self._filter_recursive(rel_paths, prefix=prefix, recursive=recursive)

    def _format_metadata(self, meta: ObjectMeta) -> dict[str, object]:
        """Build the public SQLSpec metadata dictionary from native `ObjectMeta`."""
        return {
            "path": self._unqualify(meta.path),
            "size": meta.size,
            "last_modified": meta.last_modified,
            "etag": meta.etag,
            "version": meta.version,
        }

    @staticmethod
    def _normalize_chunk_size(chunk_size: int | None) -> int:
        """Return a positive stream chunk size defaulting to 64 KiB."""
        return chunk_size if chunk_size is not None and chunk_size > 0 else 65_536

    @staticmethod
    def _is_glob_pattern(normalized: str) -> bool:
        """Return True when `normalized` contains shell-style wildcard metacharacters."""
        return any(ch in normalized for ch in ("*", "?", "["))

    def _resolve_pattern_matches_sync(self, pattern: str) -> list[str]:
        """Resolve either a glob wildcard pattern or an exact object key."""
        normalized, _ = self._strip_matching_uri_prefix(pattern)
        if self._is_glob_pattern(normalized):
            return self.glob_sync(pattern)
        return [self._unqualify(self._qualify(pattern))] if self.exists_sync(pattern) else []

    async def _resolve_pattern_matches_async(self, pattern: str) -> list[str]:
        """Resolve URI-aware patterns through native asynchronous listing and metadata."""
        normalized, _ = self._strip_matching_uri_prefix(pattern)
        if self._is_glob_pattern(normalized):
            return await self.glob_async(pattern)
        return [self._unqualify(self._qualify(pattern))] if await self.exists_async(pattern) else []

    def _qualify(self, path: str | Path) -> str:
        """Normalize a relative, URI-qualified, or local-root-qualified path into an ObjectStore key."""
        raw_str = path.as_posix() if isinstance(path, Path) else str(path)
        raw_str, uri_prefix_stripped = self._strip_matching_uri_prefix(raw_str)
        local_root = self._local_root
        if local_root is not None:
            candidate = Path(raw_str)
            if candidate.is_absolute():
                resolved_candidate = candidate.resolve()
                try:
                    rel_to_root = resolved_candidate.relative_to(local_root)
                except ValueError as exc:
                    msg = f"Path traversal outside storage root rejected: {raw_str}"
                    raise ValueError(msg) from exc
                return rel_to_root.as_posix()

        cleaned = raw_str.strip().lstrip("/")
        if not self._base_path:
            return cleaned
        if not cleaned:
            return self._base_path
        if uri_prefix_stripped and (cleaned == self._base_path or cleaned.startswith(f"{self._base_path}/")):
            return cleaned
        return f"{self._base_path}/{cleaned}"

    def _unqualify(self, qualified_path: str) -> str:
        """Strip any configured `base_path` prefix from a returned store key."""
        if self._base_path and qualified_path.startswith(f"{self._base_path}/"):
            return qualified_path[len(self._base_path) + 1 :]
        if self._base_path and qualified_path == self._base_path:
            return ""
        return qualified_path

    @staticmethod
    def _reject_traversal(path: str) -> None:
        """Reject parent segments before resolving a key or configured namespace."""
        if ".." in path.split("/"):
            msg = f"Path traversal rejected: {path}"
            raise ValueError(msg)

    @staticmethod
    def _write_options(
        kwargs: dict[str, Any], *, overwrite: bool = True, allow_part_size: bool = False
    ) -> dict[str, Any]:
        """Select supported native conditional, metadata, encryption, and integrity write options."""
        options: dict[str, Any] = {
            key: kwargs[key]
            for key in (
                "content_type",
                "attributes",
                "if_not_exists",
                "if_match",
                "if_none_match",
                "checksum",
                "expected_sha256",
                "expected_crc32c",
                "expected_md5",
                "kms_key_name",
            )
            if key in kwargs
        }
        if allow_part_size and "part_size" in kwargs:
            options["part_size"] = kwargs["part_size"]
        if not overwrite:
            options["if_not_exists"] = True
        return options

    @staticmethod
    def _filter_recursive(paths: list[str], *, prefix: str, recursive: bool) -> list[str]:
        """Filter listed relative paths when `recursive=False`."""
        if recursive:
            return paths
        norm_prefix = prefix.strip("/")
        base_prefix = f"{norm_prefix}/" if norm_prefix else ""
        filtered: list[str] = []
        for item in paths:
            if base_prefix and not item.startswith(base_prefix):
                continue
            remainder = item[len(base_prefix) :] if base_prefix else item
            if "/" not in remainder:
                filtered.append(item)
        return filtered

    def _prepare_arrow_write(
        self, path: str | Path, kwargs: dict[str, Any]
    ) -> tuple[str, str, dict[str, Any], dict[str, Any]]:
        """Resolve key, format, conditional/integrity arguments, and normalized Arrow codec options.

        `overwrite=None` selects the default (`True`). `file_format` and `format_hint` may both be
        given when they name the same format.

        Raises:
            ValueError: When `file_format` and `format_hint` name different formats.
        """
        raw_overwrite = kwargs.pop("overwrite", None)
        overwrite = True if raw_overwrite is None else bool(raw_overwrite)
        explicit_if_not_exists = bool(kwargs.pop("if_not_exists", False))
        file_format = self._resolve_arrow_format(path, kwargs)
        self._normalize_arrow_write_options(file_format, kwargs)
        integrity: dict[str, Any] = {
            key: kwargs.pop(key)
            for key in ("checksum", "expected_sha256", "expected_crc32c", "expected_md5")
            if key in kwargs
        }
        if not overwrite or explicit_if_not_exists:
            integrity["if_not_exists"] = True
        return self._qualify(path), file_format, integrity, kwargs

    @staticmethod
    def _resolve_arrow_format(path: str | Path, kwargs: dict[str, Any]) -> str:
        """Pop `file_format` and `format_hint` from `kwargs` and resolve the single Arrow format they name.

        Raises:
            ValueError: When both are given and normalize to different formats, or either is unsupported.
        """
        file_format = kwargs.pop("file_format", None)
        format_hint = kwargs.pop("format_hint", None)
        if not file_format or not format_hint:
            return normalize_arrow_format(file_format or format_hint, path)
        resolved = normalize_arrow_format(file_format, path)
        if normalize_arrow_format(format_hint, path) != resolved:
            msg = f"Conflicting Arrow formats: file_format={file_format!r} and format_hint={format_hint!r}"
            raise ValueError(msg)
        return resolved

    @staticmethod
    def _normalize_arrow_write_options(file_format: str, options: dict[str, Any]) -> None:
        """Normalize SQLSpec Arrow options while preserving PyArrow default settings."""
        extra_options = options.pop("write_options", None)
        if isinstance(extra_options, Mapping):
            for key, value in extra_options.items():
                options.setdefault(key, value)
        if "compression" in options and options["compression"] is None:
            options.pop("compression", None)
        if file_format == "parquet" and options.get("row_group_size") in (None, -1):
            options["row_group_size"] = 1024 * 1024

    @staticmethod
    def _normalize_protocol(scheme: str) -> str:
        """Normalize scheme names to SQLSpec protocol strings."""
        lowered = scheme.lower()
        if lowered == "gcs":
            return "gs"
        if lowered in {"azure", "abfs", "abfss", "wasb", "wasbs", "adl"}:
            return "az"
        if lowered == "s3a":
            return "s3"
        if lowered == "local":
            return "file"
        return lowered


class _DestinationCache(dict[str, Any]):
    """Leave destination caching to the registry so alias changes take effect immediately."""

    __slots__ = ()

    def __setitem__(self, key: str, value: Any) -> None:
        return


_REGISTRY_LOCK = threading.Lock()


class ObjectStoreRegistry(StorageRegistry):
    """SQLSpec `StorageRegistry` resolving `memory://` and cloud URIs through `ObjectStoreBackend`."""

    __slots__ = ("_async_pipeline", "_fallback_registry", "_sync_pipeline")

    def __init__(self, *, fallback_registry: StorageRegistry | None = None) -> None:
        super().__init__()
        self._sync_pipeline: SyncStoragePipeline | None = None
        self._async_pipeline: AsyncStoragePipeline | None = None
        self._fallback_registry = fallback_registry
        self._register_native_backend(self)

    def async_pipeline(self) -> AsyncStoragePipeline:
        """Reuse a pipeline for the lifetime of this registry."""
        with _REGISTRY_LOCK:
            if self._async_pipeline is None:
                pipeline = AsyncStoragePipeline(registry=self)
                pipeline._resolved_backend_cache = _DestinationCache()
                self._async_pipeline = pipeline
            return self._async_pipeline

    def sync_pipeline(self) -> SyncStoragePipeline:
        """Reuse a pipeline for the lifetime of this registry."""
        with _REGISTRY_LOCK:
            if self._sync_pipeline is None:
                pipeline = SyncStoragePipeline(registry=self)
                pipeline._resolved_backend_cache = _DestinationCache()
                self._sync_pipeline = pipeline
            return self._sync_pipeline

    def clear(self) -> None:
        """Clear registered aliases, cached instances, and custom backends, keeping `"vertebra"`."""
        with _REGISTRY_LOCK:
            super().clear()
            self._register_native_backend(self)

    def get(
        self,
        uri_or_alias: str | Path,
        *,
        backend: "str | type[ObjectStoreProtocol] | StorageBackendFactory | None" = None,
        **kwargs: Any,
    ) -> ObjectStoreProtocol:
        """Resolve a storage URI or named alias using native `ObjectStoreBackend` fallback."""
        path_str = str(uri_or_alias)
        if path_str:
            potential_alias = path_str.split("/", 1)[0]
            if (
                not self.is_alias_registered(potential_alias)
                and self._fallback_registry is not None
                and self._fallback_registry.is_alias_registered(potential_alias)
            ):
                return self._fallback_registry.get(uri_or_alias, backend=backend, **kwargs)
            scheme = self._scheme(path_str)
            if scheme == "memory" and (
                backend is None or (isinstance(backend, str) and backend.strip().lower() == "vertebra")
            ):
                uri_or_alias = "memory://"
        return super().get(uri_or_alias, backend=backend, **kwargs)

    @staticmethod
    def _register_native_backend(registry: StorageRegistry) -> None:
        """Register the native `"vertebra"` storage backend on `registry` when absent."""
        if not registry.is_backend_registered("vertebra"):
            registry.register_backend("vertebra", cast("type[ObjectStoreProtocol]", ObjectStoreBackend))

    def _backend_from_uri(
        self,
        uri: str,
        *,
        backend_override: "str | type[ObjectStoreProtocol] | StorageBackendFactory | None" = None,
        **kwargs: Any,
    ) -> ObjectStoreProtocol:
        """Instantiate a backend for `uri`, preferring `ObjectStoreBackend` when third-party stores are absent."""
        scheme = self._scheme(uri)
        if backend_override is None and scheme in _NATIVE_ONLY_SCHEMES:
            return cast("ObjectStoreProtocol", ObjectStoreBackend(uri, **kwargs))
        try:
            return super()._backend_from_uri(uri, backend_override=backend_override, **kwargs)
        except SQLSpecMissingDependencyError:
            return cast("ObjectStoreProtocol", ObjectStoreBackend(uri, **kwargs))

    def _determine_backend_class(self, uri: str) -> "StorageBackendFactory":
        """Select the backend factory for `uri`, falling back to `ObjectStoreBackend`."""
        scheme = self._scheme(uri)
        if scheme in _NATIVE_ONLY_SCHEMES:
            return cast("StorageBackendFactory", ObjectStoreBackend)
        try:
            return super()._determine_backend_class(uri)
        except SQLSpecMissingDependencyError:
            return cast("StorageBackendFactory", ObjectStoreBackend)


def _get_object_store_registry_locked(reg_mod: Any) -> ObjectStoreRegistry:
    """Return or initialize the shared `ObjectStoreRegistry` while holding `_REGISTRY_LOCK`."""
    global _OBJECT_STORE_REGISTRY
    ObjectStoreRegistry._register_native_backend(reg_mod.storage_registry)
    if _OBJECT_STORE_REGISTRY is None:
        _OBJECT_STORE_REGISTRY = ObjectStoreRegistry(fallback_registry=reg_mod.storage_registry)
    return _OBJECT_STORE_REGISTRY


def get_object_store_registry() -> ObjectStoreRegistry:
    """Return the shared `ObjectStoreRegistry` delegating global aliases to SQLSpec's `storage_registry`."""
    reg_mod = ensure_module("sqlspec.storage.registry", package="sqlspec")
    with _REGISTRY_LOCK:
        return _get_object_store_registry_locked(reg_mod)


def register_storage_alias(
    alias: str,
    uri_or_store: str | SyncObjectStore | AsyncObjectStore | ObjectStoreBackend,
    *,
    registry: StorageRegistry | None = None,
    backend: "str | type[ObjectStoreProtocol] | StorageBackendFactory | ObjectStoreProtocol | None" = None,
    base_path: str = "",
    **kwargs: Any,
) -> None:
    """Register a storage URI, native ObjectStore, or pre-configured `ObjectStoreBackend` under `alias`.

    When `uri_or_store` is a pre-configured `SyncObjectStore`, `AsyncObjectStore`, or `ObjectStoreBackend`
    instance (and no non-`"vertebra"` backend override is specified), registers it directly as a live
    instance alias via SQLSpec's public `StorageRegistry.register_alias(..., backend=instance)` contract
    so signing keys, credentials, endpoints, and in-memory state are preserved.
    """
    reg_mod = ensure_module("sqlspec.storage.registry", package="sqlspec")
    with _REGISTRY_LOCK:
        ObjectStoreRegistry._register_native_backend(reg_mod.storage_registry)

        targets = (
            [registry]
            if registry is not None
            else [_get_object_store_registry_locked(reg_mod), reg_mod.storage_registry]
        )

        if isinstance(uri_or_store, ObjectStoreBackend):
            if backend is not None and backend is not uri_or_store:
                msg = "Cannot supply a conflicting `backend` alongside a pre-configured `ObjectStoreBackend` instance."
                raise ImproperConfigurationError(msg)
            if base_path or kwargs:
                msg = (
                    f"Storage alias {alias!r} is registered as a pre-configured instance "
                    "and does not accept base_path or keyword arguments."
                )
                raise ImproperConfigurationError(msg)
            instance = cast("ObjectStoreProtocol", uri_or_store)
            for target in targets:
                target.register_alias(alias, backend=instance)
            return

        if isinstance(uri_or_store, (SyncObjectStore, AsyncObjectStore)):
            if backend is None or (isinstance(backend, str) and backend.strip().lower() == "vertebra"):
                wrapped = cast(
                    "ObjectStoreProtocol", ObjectStoreBackend(store=uri_or_store, base_path=base_path, **kwargs)
                )
                for target in targets:
                    target.register_alias(alias, uri_or_store.url, backend=wrapped)
                return
            uri = uri_or_store.url
        else:
            uri = uri_or_store

        if registry is not None:
            if isinstance(backend, str) and backend.strip().lower() == "vertebra":
                ObjectStoreRegistry._register_native_backend(registry)
            registry.register_alias(alias, uri, backend=cast("Any", backend), base_path=base_path, **kwargs)
            return
        targets[0].register_alias(alias, uri, backend=cast("Any", backend), base_path=base_path, **kwargs)
        with contextlib.suppress(SQLSpecMissingDependencyError):
            reg_mod.storage_registry.register_alias(
                alias, uri, backend=cast("Any", backend), base_path=base_path, **kwargs
            )


_NATIVE_ONLY_SCHEMES: frozenset[str] = frozenset({"memory", "oci", "r2"})
_OBJECT_STORE_REGISTRY: ObjectStoreRegistry | None = None
