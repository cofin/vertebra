"""Asynchronous object storage operations."""

import contextlib
import functools
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Buffer, Iterable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Self, cast

import vertebra.storage as storage_pkg
from vertebra._vertebra import AsyncGcpTokenCache, SyncGcpTokenCache
from vertebra.storage._common import BaseObjectStore, arrow
from vertebra.storage.config import ObjectMeta, PutResult, StorageConfig
from vertebra.storage.files import AsyncReadableFile, AsyncWritableFile
from vertebra.storage.signing import OciParResult
from vertebra.utils.concurrency import checkpoint, run_sync, shield_cleanup

if TYPE_CHECKING:
    from vertebra.storage._native import AsyncObjectStore as NativeAsyncObjectStore
    from vertebra.storage._native import StorageBuffer
    from vertebra.storage._native import SyncObjectStore as NativeSyncObjectStore
    from vertebra.storage._sync import SyncObjectStore
    from vertebra.storage.signing import SigningConfig

__all__ = ("AsyncObjectStore",)


class AsyncObjectStore(BaseObjectStore["NativeAsyncObjectStore"]):
    """Asynchronous object store supporting zero-copy buffers, Tokio awaitables, and multi-cloud URL signing."""

    __slots__ = ("_sync_native", "_sync_native_source")

    def __init__(
        self,
        target: str | StorageConfig,
        *,
        options: dict[str, str] | None = None,
        signing: "SigningConfig | None" = None,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
        _native_instance: "NativeAsyncObjectStore | None" = None,
    ) -> None:
        self._sync_native: NativeSyncObjectStore | None = None
        self._sync_native_source: NativeAsyncObjectStore | None = None
        self._init_native_store(
            target,
            options=options,
            signing=signing,
            token_cache=token_cache,
            native_instance=_native_instance,
            asynchronous=True,
        )

    def close(self) -> None:
        """Close the object store handle and release resources."""
        self._sync_native = None
        self._sync_native_source = None
        super().close()

    async def aclose(self) -> None:
        """Asynchronously close the object store handle and release resources."""
        self.close()

    async def __aenter__(self) -> Self:
        """Enter the async context manager and return self."""
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Close the object store when exiting the async context manager."""
        _ = (exc_type, exc_val, exc_tb)
        await self.aclose()

    def to_sync(self) -> "SyncObjectStore":
        """Return an equivalent SyncObjectStore instance sharing the underlying storage engine."""
        native = self._require_native()
        return storage_pkg.SyncObjectStore(
            self._source_config_or_uri,
            options=self._source_options,
            signing=self._signer.config if self._signer is not None else None,
            token_cache=self._coerce_token_cache(self._gcp_token_cache, asynchronous=False),
            _native_instance=native.to_sync(),
        )

    async def put(
        self,
        path: str,
        data: Buffer,
        *,
        content_type: str | None = None,
        attributes: Mapping[str, str] | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> PutResult:
        """Asynchronously write any Buffer to the given object key."""
        key = self._key(path)
        native = self._native
        if native is None:
            native = self._require_native()
        payload = self._native_payload(data)
        if (
            content_type is None
            and attributes is None
            and not if_not_exists
            and if_match is None
            and if_none_match is None
            and not checksum
            and expected_sha256 is None
            and expected_crc32c is None
            and expected_md5 is None
            and kms_key_name is None
        ):
            if self._scheme == "memory" and type(payload) is bytes:
                await checkpoint()
                return self._native_to_put_result(self._require_sync_native().put(key, payload))
            return self._native_to_put_result(await native.put(key, payload))
        return self._native_to_put_result(
            await native.put(
                key,
                payload,
                content_type=content_type,
                attributes=self._normalize_attributes(attributes),
                if_not_exists=if_not_exists,
                if_match=if_match,
                if_none_match=if_none_match,
                checksum=checksum,
                expected_sha256=expected_sha256,
                expected_crc32c=expected_crc32c,
                expected_md5=expected_md5,
                kms_key_name=kms_key_name,
            )
        )

    async def put_file(
        self,
        path: str,
        file_path: str | Path,
        *,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> PutResult:
        """Asynchronously read a local file and upload it to the given object key."""
        return self._native_to_put_result(
            await self._require_native().put_file(
                self._key(path),
                str(Path(file_path)),
                checksum=checksum,
                expected_sha256=expected_sha256,
                expected_crc32c=expected_crc32c,
                expected_md5=expected_md5,
                kms_key_name=kms_key_name,
            )
        )

    async def upload_many(
        self, paths: Sequence[str | Path], destination_prefix: str = "", *, concurrency: int = 16
    ) -> list[PutResult]:
        """Asynchronously upload local files to keys formed from `destination_prefix` and each file name.

        Raises:
            ValueError: If two files map to the same key; raised before any transfer starts.
            FileNotFoundError: If a local source file does not exist.
        """
        sources = await run_sync(self._upload_sources, paths, destination_prefix)
        if not sources:
            return []
        native_metas = await self._require_native().put_files(
            [(key, str(local)) for key, local in sources], concurrency=concurrency
        )
        return [self._native_to_put_result(meta) for meta in native_metas]

    async def put_multipart(
        self,
        path: str,
        parts: Iterable[Buffer],
        *,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> PutResult:
        """Upload `parts` in order as one object through the incremental multipart path."""
        return await self.put_stream(
            path,
            parts,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            kms_key_name=kms_key_name,
        )

    async def compose(self, sources: Sequence[str], dst: str, *, content_type: str | None = None) -> PutResult:
        """Asynchronously concatenate `sources` in order into `dst` through the backend's native compose path.

        Raises:
            ValueError: If `sources` is empty.
        """
        source_keys, dst_key = self._compose_keys(sources, dst)
        return self._native_to_put_result(
            await self._require_native().compose(source_keys, dst_key, content_type=content_type)
        )

    async def put_stream(
        self,
        path: str,
        chunks: AsyncIterable[Buffer] | Iterable[Buffer],
        *,
        content_type: str | None = None,
        attributes: Mapping[str, str] | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> PutResult:
        """Asynchronously stream sync or async buffer chunks into an incremental multipart upload.

        Each chunk passes through the same buffer normalization as `put`, so typed buffers such as
        `array("I")`, NumPy arrays, and `pyarrow.Buffer` upload as their raw bytes.
        """
        upload = await self._require_native().create_multipart(
            self._key(path),
            content_type=content_type,
            attributes=self._normalize_attributes(attributes),
            if_not_exists=if_not_exists,
            if_match=if_match,
            if_none_match=if_none_match,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            kms_key_name=kms_key_name,
        )
        try:
            if isinstance(chunks, AsyncIterable):
                async for chunk in chunks:
                    await upload.write_part(self._native_payload(chunk))
            else:
                for chunk in chunks:
                    await upload.write_part(self._native_payload(chunk))
            native_meta = await upload.complete()
        except BaseException:
            with contextlib.suppress(Exception):
                await upload.abort()
            raise
        return self._native_to_put_result(native_meta)

    async def get(self, path: str, *, expected_sha256: str | None = None) -> bytes:
        """Read in-memory objects after a cancellation checkpoint and await I/O through Tokio."""
        key = self._key(path)
        native = self._native
        if native is None:
            native = self._require_native()
        if self._scheme == "memory" and expected_sha256 is None:
            await checkpoint()
            raw = self._require_sync_native().get(key)
            return raw if type(raw) is bytes else bytes(raw)
        raw = await (native.get(key) if expected_sha256 is None else native.get(key, expected_sha256=expected_sha256))
        return raw if type(raw) is bytes else bytes(raw)

    async def get_file(self, path: str, file_path: str | Path, *, expected_sha256: str | None = None) -> ObjectMeta:
        """Asynchronously stream the object at the given key into a local file and return its metadata."""
        return self._native_to_object_meta(
            await self._require_native().get_file(
                self._key(path), str(Path(file_path)), expected_sha256=expected_sha256
            )
        )

    async def download_many(self, keys: Sequence[str], destination: str | Path, *, concurrency: int = 16) -> list[Path]:
        """Asynchronously download objects into `destination`, naming each file after its key basename.

        Raises:
            ValueError: If two keys share a basename; raised before any transfer starts.
        """
        targets = self._download_targets(keys)
        if not targets:
            return []
        root = Path(destination)
        local_paths = [root / name for _, name in targets]
        await run_sync(functools.partial(root.mkdir, parents=True, exist_ok=True))
        await self._require_native().get_files(
            [(key, str(local)) for (key, _), local in zip(targets, local_paths, strict=True)], concurrency=concurrency
        )
        return local_paths

    @contextlib.asynccontextmanager
    async def staged_download(
        self, keys: Sequence[str], destination: str | Path | None = None, *, concurrency: int = 16
    ) -> AsyncGenerator[list[Path]]:
        """Asynchronously download objects into a staging directory and remove the staged files on exit.

        Without `destination`, files stage in a unique directory under `/dev/shm` (when writable) or the
        system temporary directory, and that directory is removed on exit. With `destination`, the
        directory is kept and only staged paths that did not exist before the call are unlinked on exit,
        so pre-existing files with the same names survive. Cleanup is shielded from cancellation and
        runs on a worker thread.

        Raises:
            ValueError: If two keys share a basename; raised before any transfer starts.
        """
        targets = self._download_targets(keys)
        owned_dir, staging_dir, staged, created = await run_sync(self._prepare_staged_download, targets, destination)
        try:
            if targets:
                await self.download_many([key for key, _ in targets], staging_dir, concurrency=concurrency)
            yield staged
        finally:
            await shield_cleanup(run_sync(self._discard_staged, created, owned_dir))

    async def get_view(self, path: str) -> memoryview:
        """Asynchronously read a zero-copy memoryview over an object payload."""
        return memoryview(await self._require_native().get_buffer(self._key(path)))

    async def get_stream(
        self, path: str, *, chunk_size: int | None = None, expected_sha256: str | None = None
    ) -> "AsyncIterator[StorageBuffer]":
        """Asynchronously stream object payload chunks as zero-copy StorageBuffer instances.

        If an unclosed generator is garbage-collected after event-loop shutdown, ``reader.close()``
        detaches the native stream synchronously without requiring a running asyncio loop.
        """
        reader = self._require_native().get_stream(
            self._key(path), chunk_size=chunk_size, expected_sha256=expected_sha256
        )
        try:
            async for chunk in reader:
                yield chunk
        finally:
            try:
                await reader.aclose()
            except RuntimeError:
                reader.close()

    async def get_range(self, path: str, offset: int, length: int, *, expected_sha256: str | None = None) -> bytes:
        """Asynchronously read a byte range from the store via Rust Tokio awaitable."""
        native = self._require_native()
        key = self._key(path)
        if self._scheme == "memory" and expected_sha256 is None:
            await checkpoint()
            return self._require_sync_native().get_range(key, offset, length)
        return bytes(await native.get_range(key, offset, length, expected_sha256=expected_sha256))

    async def head(self, path: str) -> ObjectMeta:
        """Asynchronously read object metadata via Rust Tokio awaitable."""
        key = self._key(path)
        native = self._native
        if native is None:
            native = self._require_native()
        if self._scheme == "memory":
            await checkpoint()
            return self._native_to_object_meta(self._require_sync_native().head(key))
        return self._native_to_object_meta(await native.head(key))

    async def exists(self, path: str) -> bool:
        """Asynchronously check whether an object exists via Rust Tokio awaitable."""
        key = self._key(path)
        native = self._native
        if native is None:
            native = self._require_native()
        if self._scheme == "memory":
            await checkpoint()
            return bool(self._require_sync_native().exists(key))
        return bool(await native.exists(key))

    async def delete(self, path: str) -> None:
        """Asynchronously delete an object via Rust Tokio awaitable."""
        key = self._key(path)
        with contextlib.suppress(FileNotFoundError):
            await self._require_native().delete(key)

    async def delete_many(self, paths: Sequence[str], *, batch_size: int = 1000) -> int:
        """Asynchronously delete multiple object keys in batches and return the unique count processed."""
        normalized = self._prepare_delete_many(paths, batch_size)
        if not normalized:
            return 0
        return int(await self._require_native().delete_many(normalized, batch_size=batch_size))

    async def delete_prefix(self, prefix: str, *, batch_size: int = 1000) -> int:
        """Asynchronously delete objects under a segment-aligned prefix in batches and return the count processed."""
        if batch_size < 1:
            msg = "batch_size must be >= 1"
            raise ValueError(msg)
        trimmed = self._key(prefix).rstrip("/")
        boundary = f"{trimmed}/" if trimmed else ""
        return int(await self._require_native().delete_prefix(boundary, batch_size=batch_size))

    async def copy(self, src: str, dst: str, *, overwrite: bool = True) -> None:
        """Asynchronously copy an object within the store via Rust Tokio awaitable.

        Raises:
            FileExistsError: If `overwrite` is False and `dst` already exists.
        """
        await self._require_native().copy(self._key(src), self._key(dst), if_not_exists=not overwrite)

    async def rename(self, src: str, dst: str, *, overwrite: bool = True, atomic_only: bool = False) -> None:
        """Asynchronously rename or move an object from src to dst within the store."""
        await self._require_native().rename(
            self._key(src), self._key(dst), if_not_exists=not overwrite, atomic_only=atomic_only
        )

    async def list_page(
        self, prefix: str = "", *, cursor: str | None = None, limit: int = 1000
    ) -> tuple[list[ObjectMeta], str | None]:
        """Asynchronously return up to limit objects under prefix starting after cursor."""
        if limit < 1:
            msg = "limit must be >= 1"
            raise ValueError(msg)
        norm_prefix = self._normalize_key(prefix) if prefix else None
        items, next_cursor = await self._require_native().list_page(norm_prefix, cursor, limit)
        return [self._native_to_object_meta(item) for item in items], next_cursor

    async def list_with_delimiter(self, prefix: str = "") -> tuple[list[ObjectMeta], list[str]]:
        """Asynchronously list direct child objects and `/` common sub-prefixes beneath prefix."""
        norm_prefix = self._normalize_key(prefix) if prefix else ""
        items, prefixes = await self._require_native().list_with_delimiter(norm_prefix or None)
        return [self._native_to_object_meta(item) for item in items], [str(p) for p in prefixes]

    async def glob(self, pattern: str) -> list[ObjectMeta]:
        """Asynchronously return objects whose keys match a shell-style `*`, `?`, or `[...]` pattern.

        Literal patterns resolve with a single `head` call; wildcard patterns list the segment-aligned
        literal prefix and filter full keys with `fnmatch.fnmatchcase`. Matching is not segment-aware:
        `*` and `?` also match `/`, so `runs/*` matches nested keys such as `runs/a/b.json`. Narrow a
        match with explicit literal segments (`runs/2024/part-*.json` lists only `runs/2024/` and
        requires the `part-` and `.json` anchors), and use `list_with_delimiter` when exactly one level
        is required. Keys ending in `/` are never returned.
        """
        key_pattern, list_prefix = self._glob_query(pattern)
        if list_prefix is not None:
            return self._glob_matches(await self.list(list_prefix), key_pattern)
        if key_pattern.endswith("/"):
            return []
        try:
            return [await self.head(key_pattern)]
        except FileNotFoundError:
            return []

    async def list(self, prefix: str = "") -> list[ObjectMeta]:
        """Asynchronously list objects matching prefix via Rust Tokio awaitable."""
        norm_prefix = self._normalize_key(prefix) if prefix else ""
        return self._filter_listed(await self._require_native().list(norm_prefix or None), norm_prefix)

    async def write_arrow(
        self, key: str, data: Any, *, batch_size: int = 65536, options: Mapping[str, Any] | None = None
    ) -> PutResult:
        """Write batch-bounded Arrow IPC through native multipart upload.

        ``options`` keys such as ``compression`` build ``pyarrow.ipc.IpcWriteOptions``;
        a prebuilt ``options`` entry passes through unchanged.
        """
        return cast(
            "PutResult",
            await arrow().write_batches_async(
                self, key, data, file_format="arrow-ipc", batch_size=batch_size, options=options
            ),
        )

    async def write_parquet(
        self,
        key: str,
        batches: Any,
        *,
        schema: Any = None,
        compression: str = "zstd",
        row_group_size: int = 65536,
        use_dictionary: bool | Sequence[str] = True,
        use_byte_stream_split: bool | Sequence[str] = False,
        options: Mapping[str, Any] | None = None,
    ) -> PutResult:
        """Write batch-bounded Parquet rowgroups through native multipart upload.

        ``options`` is forwarded to ``pyarrow.parquet.ParquetWriter`` and overrides
        ``compression``, ``row_group_size``, ``use_dictionary``, and ``use_byte_stream_split``.
        """
        return cast(
            "PutResult",
            await arrow().write_batches_async(
                self,
                key,
                batches,
                file_format="parquet",
                batch_size=row_group_size,
                schema=schema,
                options=self._parquet_writer_options(compression, use_dictionary, use_byte_stream_split, options),
            ),
        )

    def iter_arrow_batches(
        self, key: str, *, batch_size: int = 65536, options: Mapping[str, Any] | None = None
    ) -> AsyncGenerator[Any, None]:
        """Yield Arrow IPC RecordBatch objects through native asynchronous streaming reads.

        ``options`` keys such as ``use_threads`` build ``pyarrow.ipc.IpcReadOptions``.
        """
        return cast(
            "AsyncGenerator[Any, None]",
            arrow().iter_batches_async(self, key, file_format="arrow-ipc", batch_size=batch_size, options=options),
        )

    def iter_parquet_batches(
        self,
        key: str,
        *,
        batch_size: int = 65536,
        columns: Sequence[str] | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> AsyncGenerator[Any, None]:
        """Yield projected Parquet batches through bounded native range reads.

        ``options`` is forwarded to ``pyarrow.parquet.ParquetFile``, except ``row_groups``
        and ``use_threads``, which select and decode rowgroups in ``iter_batches``.
        """
        return cast(
            "AsyncGenerator[Any, None]",
            arrow().iter_batches_async(
                self, key, file_format="parquet", batch_size=batch_size, columns=columns, options=options
            ),
        )

    def open_reader(
        self,
        path: str,
        *,
        size: int | None = None,
        chunk_size: int = 65536,
        read_ahead: int = 4_194_304,
        expected_sha256: str | None = None,
    ) -> AsyncReadableFile:
        """Open a seekable read-only AsyncReadableFile stream over the given object key.

        Reads shorter than ``read_ahead`` are served from one cached ``read_ahead``-byte range window;
        ``read_ahead=0`` issues one range request per read. When ``expected_sha256`` is supplied, full
        sequential reads verify the SHA-256 digest at EOF and raise ``IntegrityError`` on mismatch.
        """
        return AsyncReadableFile(
            self, path, size=size, chunk_size=chunk_size, read_ahead=read_ahead, expected_sha256=expected_sha256
        )

    def open_writer(
        self,
        path: str,
        *,
        content_type: str | None = None,
        attributes: Mapping[str, str] | None = None,
        part_size: int = 8_388_608,
        if_not_exists: bool = False,
        if_match: str | None = None,
        if_none_match: str | None = None,
        checksum: bool = False,
        expected_sha256: str | None = None,
        expected_crc32c: str | None = None,
        expected_md5: str | None = None,
        kms_key_name: str | None = None,
    ) -> AsyncWritableFile:
        """Open a write-only AsyncWritableFile that streams buffered ``part_size`` slices into a multipart upload.

        The upload is created lazily on the first full part or on close, completed by closing the
        writer, and aborted by ``abort()`` or an exception escaping the context manager.
        """
        return AsyncWritableFile(
            self,
            path,
            content_type=content_type,
            attributes=attributes,
            part_size=part_size,
            if_not_exists=if_not_exists,
            if_match=if_match,
            if_none_match=if_none_match,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            kms_key_name=kms_key_name,
        )

    async def sign(self, key: str, *, expires_in: int = 3600, method: str = "GET", timestamp: int | None = None) -> str:
        """Asynchronously generate a presigned URL for `key` without blocking the event loop."""
        return await self._presign_async(key, method=method, expires_in_secs=expires_in, timestamp=timestamp)

    async def presign_get(self, path: str, *, expires_in_secs: int = 3600, timestamp: int | None = None) -> str:
        """Asynchronously generate a presigned GET URL via Rust Tokio awaitable without blocking the GIL."""
        return await self._presign_async(path, method="GET", expires_in_secs=expires_in_secs, timestamp=timestamp)

    async def presign_put(self, path: str, *, expires_in_secs: int = 3600, timestamp: int | None = None) -> str:
        """Asynchronously generate a presigned PUT URL via Rust Tokio awaitable without blocking the GIL."""
        return await self._presign_async(path, method="PUT", expires_in_secs=expires_in_secs, timestamp=timestamp)

    async def create_oci_par(
        self,
        path: str,
        *,
        access_type: Literal["ObjectRead", "ObjectWrite", "ObjectReadWrite"] = "ObjectRead",
        expires_in_secs: int = 3600,
        timestamp: int | None = None,
        name: str | None = None,
    ) -> OciParResult:
        """Asynchronously create a dynamic object-scoped, time-bounded OCI Pre-Authenticated Request."""
        (
            url,
            par_id,
            par_name,
            access_uri,
            object_name,
            resolved_access,
            time_created,
            time_expires,
        ) = await self._require_native().create_oci_par(
            self._key(path),
            access_type=access_type,
            expires_in_secs=expires_in_secs,
            timestamp=timestamp,
            name=name,
        )
        return OciParResult(
            url=url,
            id=par_id,
            name=par_name,
            access_uri=access_uri,
            object_name=object_name,
            access_type=resolved_access,
            time_created=time_created,
            time_expires=time_expires,
        )

    def _require_sync_native(self) -> "NativeSyncObjectStore":
        """Return a cached synchronous native handle for the currently open store."""
        native = self._require_native()
        sync_native = self._sync_native
        if sync_native is None or self._sync_native_source is not native:
            sync_native = native.to_sync()
            if self._native is native:
                self._sync_native = sync_native
                self._sync_native_source = native
        return sync_native
