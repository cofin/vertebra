"""Synchronous object storage operations."""

import contextlib
import tempfile
from collections.abc import Buffer, Generator, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

import vertebra.storage as _storage
from vertebra._vertebra import AsyncGcpTokenCache, GoogleCloudAuthError, SyncGcpTokenCache
from vertebra.storage import arrow
from vertebra.storage._common import _BaseObjectStore
from vertebra.storage.config import GCS_DEFAULT_SCOPES, ObjectMeta, PutResult, StorageConfig
from vertebra.storage.files import SyncReadableFile, SyncWritableFile
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.storage._async import AsyncObjectStore
    from vertebra.storage._native import StorageBuffer
    from vertebra.storage._native import SyncObjectStore as NativeSyncObjectStore
    from vertebra.storage.signing import SigningConfig

__all__ = ("SyncObjectStore",)


class SyncObjectStore(_BaseObjectStore["NativeSyncObjectStore"]):
    """Synchronous object store supporting zero-copy buffers, blocking I/O, and multi-cloud URL signing."""

    __slots__ = ()

    def __init__(
        self,
        target: str | StorageConfig,
        *,
        options: dict[str, str] | None = None,
        signing: "SigningConfig | None" = None,
        token_cache: SyncGcpTokenCache | AsyncGcpTokenCache | None = None,
        _native_instance: "NativeSyncObjectStore | None" = None,
    ) -> None:
        raw_cache: Any = token_cache
        if raw_cache is not None and not isinstance(raw_cache, (SyncGcpTokenCache, AsyncGcpTokenCache)):
            msg = f"token_cache must be a SyncGcpTokenCache or AsyncGcpTokenCache, got {type(raw_cache).__name__}"
            raise ImproperConfigurationError(msg)
        resolved_cache = (
            raw_cache
            if isinstance(raw_cache, SyncGcpTokenCache)
            else (raw_cache.to_sync() if isinstance(raw_cache, AsyncGcpTokenCache) else None)
        )
        super().__init__(target, options=options, signing=signing, token_cache=resolved_cache)
        native_mod = self._ensure_native_module()
        if _native_instance is not None:
            self._native = _native_instance
            return
        if self._gcp_token_cache is None:
            cache_opts = self._auto_build_gcs_token_cache_options()
            if cache_opts is not None:
                allow_ambient = self._allow_ambient_adc()
                if self._has_explicit_gcs_credentials():
                    self._validate_explicit_gcs_credentials()
                    try:
                        self._gcp_token_cache = SyncGcpTokenCache(
                            cache_opts,
                            list(GCS_DEFAULT_SCOPES),
                            allow_ambient_adc=allow_ambient,
                        )
                    except (ValueError, GoogleCloudAuthError, OSError) as exc:
                        raise ImproperConfigurationError(str(exc)) from exc
                else:
                    with contextlib.suppress(ValueError, GoogleCloudAuthError, OSError):
                        self._gcp_token_cache = SyncGcpTokenCache(
                            cache_opts,
                            list(GCS_DEFAULT_SCOPES),
                            allow_ambient_adc=allow_ambient,
                        )
        capsule = self._gcp_token_cache._capsule() if self._gcp_token_cache is not None else None
        try:
            self._native = native_mod.SyncObjectStore(self._url, self._options or None, capsule)
        except ValueError as exc:
            raise ImproperConfigurationError(str(exc)) from exc

    def __enter__(self) -> Self:
        """Enter the context manager and return self."""
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        """Close the object store when exiting the context manager."""
        _ = (exc_type, exc_val, exc_tb)
        self.close()

    def to_async(self) -> "AsyncObjectStore":
        """Return an equivalent AsyncObjectStore instance sharing the underlying storage engine."""
        native = self._require_native()
        async_token_cache = (
            self._gcp_token_cache.to_async()
            if isinstance(self._gcp_token_cache, SyncGcpTokenCache)
            else (self._gcp_token_cache if isinstance(self._gcp_token_cache, AsyncGcpTokenCache) else None)
        )
        return _storage.AsyncObjectStore(
            self._source_config_or_uri,
            options=self._source_options,
            signing=self._signer.config if self._signer is not None else None,
            token_cache=async_token_cache,
            _native_instance=native.to_async(),
        )

    def put(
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
        """Write any Buffer (bytes, bytearray, memoryview) to the given object key."""
        key = self._key(path)
        native = self._native
        if native is None:
            native = self._require_native()
        payload = data if type(data) is bytes or type(data) is bytearray else self._native_payload(data)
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
            native_meta = native.put(key, payload)
        else:
            norm_attrs = {str(k): str(v) for k, v in attributes.items()} if attributes is not None else None
            native_meta = native.put(
                key,
                payload,
                content_type=content_type,
                attributes=norm_attrs,
                if_not_exists=if_not_exists,
                if_match=if_match,
                if_none_match=if_none_match,
                checksum=checksum,
                expected_sha256=expected_sha256,
                expected_crc32c=expected_crc32c,
                expected_md5=expected_md5,
                kms_key_name=kms_key_name,
            )
        return self._native_to_put_result(native_meta)

    def put_file(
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
        """Read a local file and upload it to the given object key."""
        key = self._key(path)
        native = self._require_native()
        native_meta = native.put_file(
            key,
            str(Path(file_path)),
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            kms_key_name=kms_key_name,
        )
        return self._native_to_put_result(native_meta)

    def upload_many(
        self,
        paths: Sequence[str | Path],
        destination_prefix: str = "",
        *,
        concurrency: int = 16,
    ) -> list[PutResult]:
        """Upload local files concurrently to keys formed from `destination_prefix` and each file name.

        Raises:
            ValueError: If two files map to the same key; raised before any transfer starts.
            FileNotFoundError: If a local source file does not exist.
        """
        sources = self._upload_sources(paths, destination_prefix)
        if not sources:
            return []
        native_metas = self._require_native().put_files(
            [(key, str(local)) for key, local in sources], concurrency=concurrency
        )
        return [self._native_to_put_result(meta) for meta in native_metas]

    def put_multipart(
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
        return self.put_stream(
            path,
            parts,
            checksum=checksum,
            expected_sha256=expected_sha256,
            expected_crc32c=expected_crc32c,
            expected_md5=expected_md5,
            kms_key_name=kms_key_name,
        )

    def compose(self, sources: Sequence[str], dst: str, *, content_type: str | None = None) -> PutResult:
        """Concatenate `sources` in order into `dst` through the backend's native compose path.

        Raises:
            ValueError: If `sources` is empty.
        """
        source_keys, dst_key = self._compose_keys(sources, dst)
        native_meta = self._require_native().compose(source_keys, dst_key, content_type=content_type)
        return self._native_to_put_result(native_meta)

    def put_stream(
        self,
        path: str,
        chunks: Iterable[Buffer],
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
        """Stream an iterable of buffer chunks into an incremental multipart upload.

        Each chunk passes through the same buffer normalization as `put`, so typed buffers such as
        `array("I")`, NumPy arrays, and `pyarrow.Buffer` upload as their raw bytes.
        """
        key = self._key(path)
        norm_attrs = {str(k): str(v) for k, v in attributes.items()} if attributes is not None else None
        native = self._require_native()
        upload = native.create_multipart(
            key,
            content_type=content_type,
            attributes=norm_attrs,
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
            for chunk in chunks:
                upload.write_part(self._native_payload(chunk))
            native_meta = upload.complete()
        except BaseException:
            with contextlib.suppress(Exception):
                upload.abort()
            raise
        return self._native_to_put_result(native_meta)

    def get(self, path: str, *, expected_sha256: str | None = None) -> bytes:
        """Read full object bytes for the given key."""
        key = self._key(path)
        native = self._native
        if native is None:
            native = self._require_native()
        raw = native.get(key) if expected_sha256 is None else native.get(key, expected_sha256=expected_sha256)
        return raw if type(raw) is bytes else bytes(raw)

    def get_file(
        self,
        path: str,
        file_path: str | Path,
        *,
        expected_sha256: str | None = None,
    ) -> ObjectMeta:
        """Stream the object at the given key into a local file and return its metadata."""
        key = self._key(path)
        return self._native_to_object_meta(
            self._require_native().get_file(key, str(Path(file_path)), expected_sha256=expected_sha256)
        )

    def download_many(self, keys: Sequence[str], destination: str | Path, *, concurrency: int = 16) -> list[Path]:
        """Download objects concurrently into `destination`, naming each file after its key basename.

        Raises:
            ValueError: If two keys share a basename; raised before any transfer starts.
        """
        targets = self._download_targets(keys)
        if not targets:
            return []
        root = Path(destination)
        local_paths = [root / name for _, name in targets]
        root.mkdir(parents=True, exist_ok=True)
        self._require_native().get_files(
            [(key, str(local)) for (key, _), local in zip(targets, local_paths, strict=True)],
            concurrency=concurrency,
        )
        return local_paths

    @contextlib.contextmanager
    def staged_download(
        self,
        keys: Sequence[str],
        destination: str | Path | None = None,
        *,
        concurrency: int = 16,
    ) -> Generator[list[Path]]:
        """Download objects into a staging directory and remove the staged files when the context exits.

        Without `destination`, files stage in a unique directory under `/dev/shm` (when writable) or the
        system temporary directory, and that directory is removed on exit. With `destination`, the
        directory is kept and only staged paths that did not exist before the call are unlinked on exit,
        so pre-existing files with the same names survive.

        Raises:
            ValueError: If two keys share a basename; raised before any transfer starts.
        """
        targets = self._download_targets(keys)
        owned_dir = (
            Path(tempfile.mkdtemp(prefix="vertebra-staged-", dir=self._staging_base_dir()))
            if destination is None
            else None
        )
        staging_dir = owned_dir if owned_dir is not None else Path(str(destination))
        staged = [staging_dir / name for _, name in targets]
        created = [path for path in staged if not path.exists(follow_symlinks=False)]
        try:
            if targets:
                self.download_many([key for key, _ in targets], staging_dir, concurrency=concurrency)
            yield staged
        finally:
            self._discard_staged(created, owned_dir)

    def get_view(self, path: str) -> memoryview:
        """Return a zero-copy memoryview over the object payload."""
        key = self._key(path)
        return memoryview(self._require_native().get_buffer(key))

    def get_stream(
        self,
        path: str,
        *,
        chunk_size: int | None = None,
        expected_sha256: str | None = None,
    ) -> "Iterator[StorageBuffer]":
        """Stream object payload chunks as zero-copy StorageBuffer instances."""
        key = self._key(path)
        reader = self._require_native().get_stream(key, chunk_size=chunk_size, expected_sha256=expected_sha256)
        try:
            yield from reader
        finally:
            reader.close()

    def get_range(
        self,
        path: str,
        offset: int,
        length: int,
        *,
        expected_sha256: str | None = None,
    ) -> bytes:
        """Read a byte slice of length bytes starting at offset, optionally verifying its SHA-256 digest."""
        key = self._key(path)
        return bytes(self._require_native().get_range(key, offset, length, expected_sha256=expected_sha256))

    def head(self, path: str) -> ObjectMeta:
        """Return object metadata without transferring the full payload."""
        key = self._key(path)
        return self._native_to_object_meta(self._require_native().head(key))

    def exists(self, path: str) -> bool:
        """Return True if the object key exists."""
        key = self._key(path)
        return bool(self._require_native().exists(key))

    def delete(self, path: str) -> None:
        """Delete the object at the given key."""
        key = self._key(path)
        with contextlib.suppress(FileNotFoundError):
            self._require_native().delete(key)

    def delete_many(self, paths: Sequence[str], *, batch_size: int = 1000) -> int:
        """Delete multiple object keys in batches and return the unique count processed."""
        if isinstance(paths, (str, bytes, bytearray, Path)):
            msg = "delete_many paths must be a sequence of object keys, not a single str, bytes, or Path"
            raise TypeError(msg)
        if batch_size < 1:
            msg = "batch_size must be >= 1"
            raise ValueError(msg)
        native = self._require_native()
        normalized = [self._key(path) for path in paths]
        if not normalized:
            return 0
        return int(native.delete_many(normalized, batch_size=batch_size))

    def copy(self, src: str, dst: str, *, overwrite: bool = True) -> None:
        """Copy an object within the store from src to dst.

        Raises:
            FileExistsError: If `overwrite` is False and `dst` already exists.
        """
        src_key = self._key(src)
        dst_key = self._key(dst)
        self._require_native().copy(src_key, dst_key, if_not_exists=not overwrite)

    def rename(self, src: str, dst: str, *, overwrite: bool = True, atomic_only: bool = False) -> None:
        """Atomically rename or move an object from src to dst within the store."""
        src_key = self._key(src)
        dst_key = self._key(dst)
        self._require_native().rename(src_key, dst_key, if_not_exists=not overwrite, atomic_only=atomic_only)

    def list_page(
        self,
        prefix: str = "",
        *,
        cursor: str | None = None,
        limit: int = 1000,
    ) -> tuple[list[ObjectMeta], str | None]:
        """Return up to limit objects under prefix starting after cursor, with the next cursor."""
        if limit < 1:
            msg = "limit must be >= 1"
            raise ValueError(msg)
        norm_prefix = self._normalize_key(prefix) if prefix else None
        items, next_cursor = self._require_native().list_page(norm_prefix, cursor, limit)
        return [self._native_to_object_meta(item) for item in items], next_cursor

    def list_with_delimiter(self, prefix: str = "") -> tuple[list[ObjectMeta], list[str]]:
        """List direct child objects and `/` common sub-prefixes immediately beneath prefix."""
        norm_prefix = self._normalize_key(prefix) if prefix else ""
        items, prefixes = self._require_native().list_with_delimiter(norm_prefix or None)
        return [self._native_to_object_meta(item) for item in items], [str(p) for p in prefixes]

    def glob(self, pattern: str) -> list[ObjectMeta]:
        """Return objects whose keys match a shell-style `*`, `?`, or `[...]` pattern.

        Literal patterns resolve with a single `head` call; wildcard patterns list the segment-aligned
        literal prefix and filter full keys with `fnmatch.fnmatchcase`. Matching is not segment-aware:
        `*` and `?` also match `/`, so `runs/*` matches nested keys such as `runs/a/b.json`. Narrow a
        match with explicit literal segments (`runs/2024/part-*.json` lists only `runs/2024/` and
        requires the `part-` and `.json` anchors), and use `list_with_delimiter` when exactly one level
        is required. Keys ending in `/` are never returned.
        """
        key_pattern, list_prefix = self._glob_query(pattern)
        if list_prefix is not None:
            return self._glob_matches(self.list(list_prefix), key_pattern)
        if key_pattern.endswith("/"):
            return []
        try:
            return [self.head(key_pattern)]
        except FileNotFoundError:
            return []

    def list(self, prefix: str = "") -> list[ObjectMeta]:
        """List objects matching prefix."""
        norm_prefix = self._normalize_key(prefix) if prefix else ""
        items = self._require_native().list(norm_prefix or None)
        return [
            self._native_to_object_meta(item)
            for item in items
            if not norm_prefix or str(item.path).startswith(norm_prefix)
        ]

    def write_arrow(
        self, key: str, data: Any, *, batch_size: int = 65536, options: Mapping[str, Any] | None = None
    ) -> PutResult:
        """Write batch-bounded Arrow IPC through native multipart upload.

        ``options`` keys such as ``compression`` build ``pyarrow.ipc.IpcWriteOptions``;
        a prebuilt ``options`` entry passes through unchanged.
        """
        return arrow.write_batches_sync(
            self, key, data, file_format="arrow-ipc", batch_size=batch_size, options=options
        )

    def write_parquet(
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
        return arrow.write_batches_sync(
            self,
            key,
            batches,
            file_format="parquet",
            batch_size=row_group_size,
            schema=schema,
            options=self._parquet_writer_options(compression, use_dictionary, use_byte_stream_split, options),
        )

    def iter_arrow_batches(
        self, key: str, *, batch_size: int = 65536, options: Mapping[str, Any] | None = None
    ) -> Generator[Any, None, None]:
        """Yield Arrow IPC RecordBatch objects through native streaming reads.

        ``options`` keys such as ``use_threads`` build ``pyarrow.ipc.IpcReadOptions``.
        """
        return arrow.iter_batches_sync(self, key, file_format="arrow-ipc", batch_size=batch_size, options=options)

    def iter_parquet_batches(
        self,
        key: str,
        *,
        batch_size: int = 65536,
        columns: Sequence[str] | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> Generator[Any, None, None]:
        """Yield projected Parquet batches through bounded native range reads.

        ``options`` is forwarded to ``pyarrow.parquet.ParquetFile``, except ``row_groups``
        and ``use_threads``, which select and decode rowgroups in ``iter_batches``.
        """
        return arrow.iter_batches_sync(
            self, key, file_format="parquet", batch_size=batch_size, columns=columns, options=options
        )

    def open_reader(
        self,
        path: str,
        *,
        size: int | None = None,
        chunk_size: int = 65536,
        read_ahead: int = 4_194_304,
        expected_sha256: str | None = None,
    ) -> SyncReadableFile:
        """Open a seekable read-only SyncReadableFile stream over the given object key.

        Reads shorter than ``read_ahead`` are served from one cached ``read_ahead``-byte range window;
        ``read_ahead=0`` issues one range request per read. When ``expected_sha256`` is supplied, full
        sequential reads verify the SHA-256 digest at EOF and raise ``IntegrityError`` on mismatch.
        """
        return SyncReadableFile(
            self,
            path,
            size=size,
            chunk_size=chunk_size,
            read_ahead=read_ahead,
            expected_sha256=expected_sha256,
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
    ) -> SyncWritableFile:
        """Open a write-only SyncWritableFile that streams buffered ``part_size`` slices into a multipart upload.

        The upload is created lazily on the first full part or on close, completed by closing the
        writer, and aborted by ``abort()`` or an exception escaping the context manager.
        """
        return SyncWritableFile(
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

    def sign(
        self,
        key: str,
        *,
        expires_in: int = 3600,
        method: str = "GET",
        timestamp: int | None = None,
    ) -> str:
        """Generate a presigned URL for `key` using the store's configured provider credentials."""
        return self._presign(key, method=method, expires_in_secs=expires_in, timestamp=timestamp)

    def presign_get(
        self,
        path: str,
        *,
        expires_in_secs: int = 3600,
        timestamp: int | None = None,
    ) -> str:
        """Generate a presigned GET URL for the given object key."""
        return self._presign(path, method="GET", expires_in_secs=expires_in_secs, timestamp=timestamp)

    def presign_put(
        self,
        path: str,
        *,
        expires_in_secs: int = 3600,
        timestamp: int | None = None,
    ) -> str:
        """Generate a presigned PUT URL for the given object key."""
        return self._presign(path, method="PUT", expires_in_secs=expires_in_secs, timestamp=timestamp)
