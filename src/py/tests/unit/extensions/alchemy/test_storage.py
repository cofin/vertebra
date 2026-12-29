"""Unit tests for Advanced Alchemy ObjectStoreBackend storage integration."""

import asyncio
import hashlib
import io
import subprocess
import sys
import threading
from asyncio import CancelledError
from collections.abc import AsyncIterator, Iterator
from io import BytesIO
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest
from advanced_alchemy.types.file_object import FileObject, StorageBackend, StoredObject, storages
from advanced_alchemy.types.file_object.registry import StorageRegistry as AlchemyStorageRegistry
from advanced_alchemy.types.file_object.session_tracker import FileObjectSessionTracker

import vertebra.extensions.alchemy.storage as storage_mod
from vertebra.extensions.alchemy.plugin import create_async_alchemy_config
from vertebra.extensions.alchemy.storage import ObjectStoreBackend as AlchemyObjectStoreBackend
from vertebra.extensions.alchemy.storage import register_storage_backend
from vertebra.storage import (
    AsyncGcpTokenCache,
    AsyncObjectStore,
    GCSConfig,
    LocalConfig,
    MemoryConfig,
    SigningConfig,
    SyncGcpTokenCache,
    SyncObjectStore,
)
from vertebra.typing import ImproperConfigurationError, IntegrityError

_RFC3720_SEQ32 = bytes(range(32))
_RFC3720_SEQ32_CRC32C = "46dd794e"


def test_alchemy_import_preserves_registry_api() -> None:
    """Importing the adapter preserves Advanced Alchemy's registry API."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from advanced_alchemy.types.file_object import storages; "
                "before = hasattr(storages, 'get'); "
                "import vertebra.extensions.alchemy.storage; "
                "assert hasattr(storages, 'get') == before"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("target", [None, "", "  "])
def test_alchemy_requires_explicit_target(target: str | None) -> None:
    """Missing targets fail before changing the singleton registry or its default."""
    registry = AlchemyStorageRegistry()
    registered = registry.registered_backends()
    default = registry.default_backend
    with pytest.raises(ImproperConfigurationError):
        AlchemyObjectStoreBackend(fs=target)
    with pytest.raises(ImproperConfigurationError):
        register_storage_backend("alchemy_missing_target", store=target, set_default=True)
    with pytest.raises(ImproperConfigurationError):
        AlchemyObjectStoreBackend()
    assert registry.registered_backends() == registered
    assert registry.default_backend == default


@pytest.mark.parametrize("path", ["../escape.bin", "folder/../escape.bin", "folder\\..\\escape.bin"])
def test_alchemy_rejects_traversal_in_keys_and_prefixes(tmp_path: Path, path: str) -> None:
    """Namespaces reject traversal before storage or registry changes."""
    store = SyncObjectStore.from_local(tmp_path)
    backend = AlchemyObjectStoreBackend(fs=store, prefix="uploads")
    with pytest.raises(ValueError):
        backend.get_content(path)
    registry = AlchemyStorageRegistry()
    registered = registry.registered_backends()
    default = registry.default_backend
    with pytest.raises(ValueError, match="traversal"):
        register_storage_backend(store, key="alchemy_bad_prefix", prefix=path, set_default=True)
    assert registry.registered_backends() == registered
    assert registry.default_backend == default
    assert store.list() == []


@pytest.mark.parametrize("mode", ["sync", "async", "async-reader"])
async def test_alchemy_file_upload_reads_bounded_chunks(tmp_path: Path, mode: str) -> None:
    """File-like uploads request bounded chunks and populate actual native metadata."""
    reads: list[int] = []

    class BoundedReader(BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            assert size == 4
            reads.append(size)
            return super().read(size)

    reader = BoundedReader(b"chunk1-chunk2")

    class AsyncReader:
        async def read(self, size: int = -1) -> bytes:
            return reader.read(size)

    backend = AlchemyObjectStoreBackend(fs=SyncObjectStore.from_local(tmp_path), prefix="uploads")
    obj = FileObject(backend=backend, filename="chunks.bin")
    if mode == "sync":
        assert obj.save(reader, use_multipart=True, chunk_size=4) is obj
    else:
        upload_src: Any = AsyncReader() if mode == "async-reader" else reader
        assert await obj.save_async(upload_src, use_multipart=True, chunk_size=4) is obj
    assert reads == [4, 4, 4, 4, 4]
    assert obj.size == 13
    assert obj.etag is not None
    assert obj.get_content() == b"chunk1-chunk2"
    assert await obj.get_content_async() == b"chunk1-chunk2"


@pytest.mark.parametrize("chunk_size", [0, -1])
async def test_alchemy_invalid_chunk_size_preserves_source(tmp_path: Path, chunk_size: int) -> None:
    """Invalid sizes fail before consuming either upload source."""
    backend = AlchemyObjectStoreBackend(fs=SyncObjectStore.from_local(tmp_path))
    reader = BytesIO(b"unread")
    obj = FileObject(backend=backend, filename="invalid.bin")
    with pytest.raises(ValueError, match="chunk_size"):
        obj.save(reader, chunk_size=chunk_size)
    with pytest.raises(ValueError, match="chunk_size"):
        await obj.save_async(reader, chunk_size=chunk_size)
    assert reader.tell() == 0
    assert not backend.exists("invalid.bin")


@pytest.mark.parametrize("async_handle", [False, True])
async def test_alchemy_explicit_registration_and_shared_handles(tmp_path: Path, async_handle: bool) -> None:
    """Explicit forms resolve real registry keys and share one native engine."""
    registry = AlchemyStorageRegistry()
    default = registry.default_backend
    sync_store = SyncObjectStore.from_local(tmp_path)
    store = sync_store.to_async() if async_handle else sync_store
    try:
        backend = register_storage_backend("alchemy_explicit", store=store, prefix="uploads", set_default=True)
        assert registry.get_backend("alchemy_explicit") is backend
        assert registry.default_backend == "vertebra.extensions.alchemy.storage.ObjectStoreBackend"
        obj = FileObject(backend="alchemy_explicit", filename="uploads/one.bin")
        assert obj.save(b"one") is obj
        assert sync_store.get("uploads/one.bin") == b"one"
        await obj.save_async(b"two2")
        assert obj.size == 4
        assert obj.get_content() == b"two2"
        configured = register_storage_backend(LocalConfig(root=tmp_path), key="alchemy_config")
        assert registry.get_backend("alchemy_config") is configured
        assert configured.get_content("uploads/one.bin") == b"two2"
        assert AlchemyObjectStoreBackend(fs="", store=store).store.get("uploads/one.bin") == b"two2"
        memory = AlchemyObjectStoreBackend(fs=MemoryConfig())
        FileObject(backend=memory, filename="explicit.bin").save(b"explicit")
        assert await memory.get_content_async("explicit.bin") == b"explicit"
        await backend.delete_object_async("one.bin")
        assert not sync_store.exists("uploads/one.bin")
    finally:
        registry.unregister_backend("alchemy_explicit")
        registry.unregister_backend("alchemy_config")
        registry.set_default_backend(default)


async def test_alchemy_stream_sources_and_failure_cleanup(tmp_path: Path) -> None:
    """Iterable sources stream to native storage and failures leave no partial objects."""
    backend = AlchemyObjectStoreBackend(fs=LocalConfig(root=tmp_path), prefix="uploads")

    def chunks() -> Iterator[bytes]:
        yield b"chunk1-"
        yield b"chunk2"

    async def async_chunks() -> AsyncIterator[bytes]:
        yield b"chunk1-"
        yield b"chunk2"

    sync_obj = FileObject(backend=backend, filename="sync.bin")
    sync_obj.save(chunks(), use_multipart=True, chunk_size=4)
    assert sync_obj.size == 13
    assert sync_obj.get_content() == b"chunk1-chunk2"
    async_obj = FileObject(backend=backend, filename="async.bin")
    await async_obj.save_async(async_chunks(), use_multipart=True, chunk_size=4)
    assert async_obj.size == 13
    assert await async_obj.get_content_async() == b"chunk1-chunk2"
    await async_obj.save_async(chunks())
    assert await async_obj.get_content_async() == b"chunk1-chunk2"
    failure = RuntimeError("source failed")

    def failed_chunks() -> Iterator[bytes]:
        yield b"partial"
        raise failure

    async def failed_async_chunks() -> AsyncIterator[bytes]:
        yield b"partial"
        raise failure

    with pytest.raises(RuntimeError) as sync_error:
        FileObject(backend=backend, filename="failed-sync.bin").save(failed_chunks())
    with pytest.raises(RuntimeError) as async_error:
        await FileObject(backend=backend, filename="failed-async.bin").save_async(failed_async_chunks())
    assert sync_error.value is failure
    assert async_error.value is failure
    assert not backend.exists("failed-sync.bin")
    assert not await backend.exists_async("failed-async.bin")

    async def cancelled_chunks() -> AsyncIterator[bytes]:
        yield b"partial"
        raise CancelledError

    with pytest.raises(CancelledError):
        await FileObject(backend=backend, filename="cancelled.bin").save_async(cancelled_chunks())
    assert not await backend.exists_async("cancelled.bin")


async def test_alchemy_unconfigured_signing() -> None:
    """Unsupported native signing reports the capability and retains the upstream backend error contract."""
    backend = AlchemyObjectStoreBackend(fs=MemoryConfig())
    assert backend.supports_signing is False
    with pytest.raises(NotImplementedError, match="not configured"):
        backend.sign("one.bin")
    with pytest.raises(NotImplementedError, match="not configured"):
        await backend.sign_async(["one.bin"], for_upload=True)


@pytest.mark.parametrize("for_upload", [False, True], ids=["get", "put"])
async def test_alchemy_signing_propagates_native_argument_errors(for_upload: bool) -> None:
    """Configured Advanced Alchemy signing surfaces the native expiry error unchanged."""
    signing = SigningConfig(provider="hmac", hmac_secret="alchemy-native-error", endpoint="https://signed.example.com")
    backend = AlchemyObjectStoreBackend(fs="memory://", signing=signing)
    assert backend.supports_signing is True
    with pytest.raises(ValueError, match="expires_in_secs"):
        backend.sign("k", expires_in=0, for_upload=for_upload)
    with pytest.raises(ValueError, match="expires_in_secs"):
        await backend.sign_async("k", expires_in=0, for_upload=for_upload)


@pytest.mark.parametrize("target", [GCSConfig(bucket="lakehouse"), "gs://lakehouse"], ids=["config", "uri"])
@pytest.mark.parametrize("via_registry", [False, True], ids=["direct", "registered"])
async def test_alchemy_forwards_signing_and_token_cache(target: GCSConfig | str, via_registry: bool) -> None:
    """StorageConfig and URI targets build both stores with the forwarded SigningConfig and token cache."""
    signing = SigningConfig(provider="hmac", hmac_secret="alchemy-forward", endpoint="https://signed.example.com")
    token_cache = SyncGcpTokenCache({"access_token": "forwarded-token"}, allow_ambient_adc=False)
    registry = AlchemyStorageRegistry()
    if via_registry:
        backend = register_storage_backend(
            target, key="alchemy_forwarded", signing=signing, token_cache=token_cache, registry=registry
        )
    else:
        backend = AlchemyObjectStoreBackend("alchemy_forwarded", target, signing=signing, token_cache=token_cache)
    try:
        assert backend.sync_store.token_cache is token_cache
        assert isinstance(backend.async_store.token_cache, AsyncGcpTokenCache)
        assert backend.supports_signing is True
        assert backend.sync_store.supports_signing is True
        assert backend.async_store.supports_signing is True
        sync_url = backend.sign("one.bin")
        async_urls = await backend.sign_async(["one.bin"], for_upload=True)
        assert isinstance(sync_url, str)
        assert sync_url.startswith("https://signed.example.com/one.bin?")
        assert isinstance(async_urls, list)
        assert async_urls[0].startswith("https://signed.example.com/one.bin?")
    finally:
        if via_registry:
            registry.unregister_backend("alchemy_forwarded")


@pytest.mark.parametrize("async_handle", [False, True])
@pytest.mark.parametrize(
    "auth_kwargs",
    [
        {"signing": SigningConfig(provider="hmac", hmac_secret="ignored", endpoint="https://ignored.example.com")},
        {"token_cache": SyncGcpTokenCache({"access_token": "ignored"}, allow_ambient_adc=False)},
    ],
    ids=["signing", "token-cache"],
)
def test_alchemy_rejects_auth_options_with_prebuilt_store(async_handle: bool, auth_kwargs: dict[str, Any]) -> None:
    """Auth options for a prebuilt store fail loudly instead of being silently discarded."""
    sync_store = SyncObjectStore("memory://")
    store = sync_store.to_async() if async_handle else sync_store
    with pytest.raises(ImproperConfigurationError, match="StorageConfig or URI"):
        AlchemyObjectStoreBackend(fs=store, **auth_kwargs)


async def test_alchemy_storage_backend_file_object_and_session_tracker_rollback(tmp_path: Path) -> None:
    """ObjectStoreBackend integrates with Advanced Alchemy FileObject, StoredObject, and FileObjectSessionTracker."""
    store = SyncObjectStore(
        f"file://{tmp_path}",
        signing=SigningConfig(
            provider="hmac",
            hmac_secret="alchemy-attachment-secret",
            endpoint="https://attachments.example.com",
        ),
    )
    registry = AlchemyStorageRegistry()
    backend = register_storage_backend(
        store,
        key="vtb_attachments",
        prefix="uploads",
        set_default=True,
        registry=registry,
    )
    assert isinstance(backend, StorageBackend)
    assert isinstance(backend, AlchemyObjectStoreBackend)
    assert registry.get_backend("vtb_attachments") is backend

    col_type = StoredObject(backend=backend)
    assert col_type is not None

    avatar = FileObject(
        backend=backend,
        filename="users/42/avatar.png",
        content_type="image/png",
    )
    saved = avatar.save(b"\x89PNG\r\n\x1a\nfake-image")
    assert saved.size == 18
    assert saved.etag is not None
    assert avatar.get_content() == b"\x89PNG\r\n\x1a\nfake-image"

    signed_url = avatar.sign(expires_in=1200)
    assert "X-Vtb-Signature=" in signed_url
    signed_batch = backend.sign(["users/42/avatar.png"], expires_in=600, for_upload=True)
    assert len(signed_batch) == 1
    assert "X-Vtb-Method=PUT" in signed_batch[0]

    report = FileObject(
        backend=backend,
        filename="users/42/report.pdf",
        content_type="application/pdf",
    )
    await report.save_async(memoryview(b"%PDF-1.7-async-content"))
    assert report.size == 22
    assert await report.get_content_async() == b"%PDF-1.7-async-content"

    source_file = tmp_path / "source_doc.txt"
    source_file.write_bytes(b"path-based-async-upload")
    path_obj = FileObject(backend=backend, filename="users/42/source_doc.txt")
    await backend.save_object_async(path_obj, source_file)
    assert path_obj.size == 23
    assert await backend.get_content_async("users/42/source_doc.txt") == b"path-based-async-upload"

    class _AsyncReadable:
        __slots__ = ()

        async def read(self) -> bytes:
            return b"awaitable-read-stream"

    stream_obj = FileObject(backend=backend, filename="users/42/stream.bin")
    await backend.save_object_async(stream_obj, cast("Any", _AsyncReadable()))
    assert stream_obj.size == 21
    assert await backend.get_content_async("users/42/stream.bin") == b"awaitable-read-stream"
    assert backend.get_range("users/42/stream.bin", 0, 9) == b"awaitable"
    assert await backend.get_range_async("users/42/stream.bin", 10, 14) == b"read"
    assert backend.exists("users/42/stream.bin") is True
    assert await backend.exists_async("users/42/stream.bin") is True

    backend.copy_object("users/42/stream.bin", "users/42/stream_copy.bin")
    await backend.copy_object_async("users/42/stream_copy.bin", "users/42/stream_copy_async.bin")
    listed_sync = backend.list_objects("users/42")
    listed_async = await backend.list_objects_async("users/42")
    assert len(listed_sync) >= 5
    assert [m.path for m in listed_sync] == [m.path for m in listed_async]

    multipart_obj = FileObject(backend=backend, filename="users/42/multipart.bin")
    await backend.save_object_async(multipart_obj, b"0123456789abcdef", use_multipart=True, chunk_size=4)
    assert multipart_obj.size == 16
    assert await backend.get_content_async("users/42/multipart.bin") == b"0123456789abcdef"

    tracker = FileObjectSessionTracker(raise_on_error=True)
    staged_obj = FileObject(backend=backend, filename="users/42/tx_orphan.bin")
    tracker.add_pending_save(staged_obj, b"staged-in-tx")
    await tracker.commit_async()
    assert await backend.get_content_async("users/42/tx_orphan.bin") == b"staged-in-tx"

    rollback_tracker = FileObjectSessionTracker(raise_on_error=True)
    rollback_tracker._saved_in_transaction.add(staged_obj)
    await rollback_tracker.rollback_async()
    assert not store.exists("uploads/users/42/tx_orphan.bin")

    backend.delete_object("users/42/avatar.png")
    await backend.delete_object_async(
        [
            "users/42/report.pdf",
            "users/42/source_doc.txt",
            "users/42/stream.bin",
            "users/42/stream_copy.bin",
            "users/42/stream_copy_async.bin",
            "users/42/multipart.bin",
        ]
    )


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("mode", ["buffer", "file", "stream"])
async def test_alchemy_save_object_integrity_options(tmp_path: Path, asynchronous: bool, mode: str) -> None:
    """Advanced Alchemy ObjectStoreBackend enforces checksum and expected digests across input modes."""
    backend = AlchemyObjectStoreBackend(key="alchemy-int", fs="memory://")
    payload = _RFC3720_SEQ32
    exp_sha = hashlib.sha256(payload).hexdigest()
    exp_crc = _RFC3720_SEQ32_CRC32C
    exp_md5 = hashlib.md5(payload).hexdigest()
    key = f"alchemy/{mode}.bin"

    def make_source(raw: bytes) -> Any:
        if mode == "buffer":
            return raw
        if mode == "file":
            src = tmp_path / f"{mode}-{len(raw)}.bin"
            src.write_bytes(raw)
            return src
        return iter((raw[:16], raw[16:]))

    file_obj = FileObject(backend="alchemy-int", filename=key, content_type="application/octet-stream")
    if asynchronous:
        saved = await backend.save_object_async(
            file_obj,
            make_source(payload),
            checksum=True,
            expected_sha256=exp_sha,
            expected_crc32c=exp_crc,
            expected_md5=exp_md5,
        )
    else:
        saved = backend.save_object(
            file_obj,
            make_source(payload),
            checksum=True,
            expected_sha256=exp_sha,
            expected_crc32c=exp_crc,
            expected_md5=exp_md5,
        )

    assert saved.size == len(payload)
    assert bytes(backend.sync_store.get(key)) == payload

    with pytest.raises(IntegrityError):
        if asynchronous:
            await backend.save_object_async(file_obj, make_source(payload), expected_sha256="0" * 64)
        else:
            backend.save_object(file_obj, make_source(payload), expected_sha256="0" * 64)

    assert bytes(backend.sync_store.get(key)) == payload


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("mode", ["buffer", "file", "stream"])
@pytest.mark.parametrize("use_multipart", [None, False])
async def test_alchemy_save_object_forwards_content_type_and_metadata(
    tmp_path: Path, asynchronous: bool, mode: str, use_multipart: bool | None
) -> None:
    """ObjectStoreBackend forwards content_type and metadata attributes across sync and async upload modes."""
    backend = AlchemyObjectStoreBackend(key="alchemy-meta", fs="memory://")
    payload = b"id,name\n1,alice\n2,bob\n"
    key = f"exports/{mode}-{use_multipart}.csv"
    chunk_size = 64 if use_multipart is False else 8

    def make_source(raw: bytes) -> Any:
        if mode == "buffer":
            return raw
        if mode == "file":
            src = tmp_path / f"{mode}-{use_multipart}.csv"
            src.write_bytes(raw)
            return src
        return iter((raw[:8], raw[8:]))

    file_obj = FileObject(
        backend="alchemy-meta",
        filename=key,
        content_type="text/csv",
        metadata={"owner": "team-a", "trace": "123"},
    )
    if asynchronous:
        saved = await backend.save_object_async(
            file_obj,
            make_source(payload),
            use_multipart=use_multipart,
            chunk_size=chunk_size,
        )
        meta = await backend.get_metadata_async(key)
    else:
        saved = backend.save_object(
            file_obj,
            make_source(payload),
            use_multipart=use_multipart,
            chunk_size=chunk_size,
        )
        meta = backend.get_metadata(key)

    assert saved.size == len(payload)
    assert bytes(backend.sync_store.get(key)) == payload
    assert meta.content_type == "text/csv"
    assert meta.attributes == {"owner": "team-a", "trace": "123"}


def test_alchemy_plugin_storage_key_override_for_unregistered_backend() -> None:
    """Passing an unregistered ObjectStoreBackend applies storage_key before registering in storages."""
    backend = AlchemyObjectStoreBackend(fs="memory://")
    try:
        create_async_alchemy_config(
            "sqlite+aiosqlite:///:memory:",
            storage_backend=backend,
            storage_key="reports",
        )
        assert backend.key == "reports"
        assert storages.get_backend("reports") is backend
    finally:
        storages.unregister_backend("reports")


def test_alchemy_plugin_storage_key_enforcement_for_registered_backend() -> None:
    """Re-registering an ObjectStoreBackend with the same key succeeds and a mismatched key raises ValueError."""
    backend = AlchemyObjectStoreBackend(key="primary", fs="memory://")
    storages.register_backend(backend)
    try:
        create_async_alchemy_config(
            "sqlite+aiosqlite:///:memory:",
            storage_backend=backend,
            storage_key="primary",
        )
        assert storages.get_backend("primary") is backend

        with pytest.raises(ValueError, match="already registered"):
            create_async_alchemy_config(
                "sqlite+aiosqlite:///:memory:",
                storage_backend=backend,
                storage_key="secondary",
            )
        assert backend.key == "primary"
        assert storages.get_backend("primary") is backend
        assert not storages.is_registered("secondary")
    finally:
        storages.unregister_backend("primary")
        storages.unregister_backend("secondary")


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("file_format", ["parquet", "arrow-ipc"])
async def test_alchemy_save_arrow_streaming_and_checksum(
    asynchronous: bool, file_format: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Alchemy save_arrow and save_arrow_async stream batches natively without asyncio.to_thread."""
    if asynchronous:

        async def reject_to_thread(*args: object, **kwargs: object) -> Any:
            raise AssertionError("asyncio.to_thread is forbidden on the async storage path")

        monkeypatch.setattr(asyncio, "to_thread", reject_to_thread)

    backend = AlchemyObjectStoreBackend(key="alchemy-arrow", fs="memory://")
    table = pa.table({"id": [10, 20, 30], "kind": ["a", "b", "c"]})
    ext = "parquet" if file_format == "parquet" else "arrow"
    key = f"datasets/sample.{ext}"

    if asynchronous:
        res = await backend.save_arrow_async(key, table, format=file_format, checksum=True)
    else:
        res = backend.save_arrow(key, table, format=file_format, checksum=True)

    stored = bytes(backend.sync_store.get(key))
    assert res.sha256 == hashlib.sha256(stored).hexdigest()
    assert res.md5 == hashlib.md5(stored).hexdigest()
    assert res.crc32c is not None and len(res.crc32c) == 8
    assert backend.sync_store.put("datasets/verify-crc.bin", stored, expected_crc32c=res.crc32c).crc32c == res.crc32c

    with pytest.raises(IntegrityError):
        if asynchronous:
            await backend.save_arrow_async(key, table, format=file_format, expected_sha256="0" * 64)
        else:
            backend.save_arrow(key, table, format=file_format, expected_sha256="0" * 64)

    assert bytes(backend.sync_store.get(key)) == stored


def test_alchemy_object_store_backend_lifecycle_and_uri_prefix(tmp_path: Path) -> None:
    """Verify Alchemy ObjectStoreBackend extracts URI prefixes, accepts Path, and scopes close to owned stores."""
    with pytest.raises(TypeError):
        AlchemyObjectStoreBackend(fs=cast("Any", 123))

    prefixed = AlchemyObjectStoreBackend(key="prefixed", fs="memory://ns/uploads/v1", prefix="sub")
    assert prefixed.prefix == "uploads/v1/sub"
    with prefixed:
        prefixed.sync_store.put("uploads/v1/sub/file.bin", b"abc")
        assert prefixed.get_content("file.bin") == b"abc"
    assert prefixed.closed is True
    prefixed.close()
    with pytest.raises(RuntimeError, match="closed"):
        prefixed.get_content("file.bin")

    path_backend = AlchemyObjectStoreBackend(key="local-path", fs=tmp_path)
    assert path_backend.protocol == "file"
    path_backend.close()

    external_store = SyncObjectStore("memory://")
    external_store.put("keep.bin", b"ok")
    injected = AlchemyObjectStoreBackend(key="injected", store=external_store)
    with injected:
        assert injected.get_content("keep.bin") == b"ok"
    assert injected.closed is True
    assert external_store.get("keep.bin") == b"ok"

    async def _run_async() -> None:
        async with AlchemyObjectStoreBackend(key="async-owned", fs="memory://ns/a") as owned_async:
            await owned_async.async_store.put("a/one.bin", b"1")
            await owned_async.async_store.put("a/two.bin", b"2")
            await owned_async.delete_object_async(["one.bin", "two.bin"])
            assert await owned_async.exists_async("one.bin") is False
            assert await owned_async.exists_async("two.bin") is False
        assert owned_async.closed is True
        await owned_async.aclose()
        with pytest.raises(RuntimeError, match="closed"):
            await owned_async.exists_async("one.bin")

    asyncio.run(_run_async())


async def test_alchemy_storage_save_object_async_offloads_path_and_sync_reader_io(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify save_object_async offloads Path stat/read/chunk I/O and sync readers via run_sync."""
    main_tid = threading.get_ident()
    offloaded_tids: list[int] = []
    orig_run_sync = cast("Any", storage_mod).run_sync

    async def _tracking_run_sync(fn: Any, *args: Any) -> Any:
        def _wrapped(*inner_args: Any) -> Any:
            offloaded_tids.append(threading.get_ident())
            return fn(*inner_args)

        return await orig_run_sync(_wrapped, *args)

    monkeypatch.setattr(storage_mod, "run_sync", _tracking_run_sync)

    src_file = tmp_path / "payload.bin"
    payload = b"vertebra-async-offload-bytes" * 4
    src_file.write_bytes(payload)

    async with AlchemyObjectStoreBackend(key="offload", fs="memory://") as backend:
        small_obj = FileObject(backend="offload", filename="small.bin", content_type="application/octet-stream")
        saved_small = await backend.save_object_async(small_obj, src_file, use_multipart=False, chunk_size=1024)
        assert saved_small.size == len(payload)
        assert saved_small.etag is not None
        assert await backend.get_content_async(saved_small.path) == payload

        stream_obj = FileObject(backend="offload", filename="stream.bin", content_type="application/octet-stream")
        saved_stream = await backend.save_object_async(stream_obj, src_file, use_multipart=True, chunk_size=32)
        assert saved_stream.size == len(payload)
        assert await backend.get_content_async(saved_stream.path) == payload

        reader_obj = FileObject(backend="offload", filename="reader.bin", content_type="application/octet-stream")
        saved_reader = await backend.save_object_async(reader_obj, io.BytesIO(payload), chunk_size=32)
        assert saved_reader.size == len(payload)
        assert await backend.get_content_async(saved_reader.path) == payload

    assert offloaded_tids
    assert all(tid != main_tid for tid in offloaded_tids)


async def test_alchemy_storage_save_object_async_runs_future_reader_on_event_loop() -> None:
    """Non-io.IOBase readers returning a Future execute on the active event loop without offloading."""
    loop = asyncio.get_running_loop()
    main_tid = threading.get_ident()
    read_tids: list[int] = []
    chunks = [b"alpha-", b"beta", b""]

    class _FutureReader:
        def __init__(self) -> None:
            self._idx = 0

        def read(self, _size: int = -1) -> asyncio.Future[bytes]:
            assert asyncio.get_running_loop() is loop
            read_tids.append(threading.get_ident())
            fut: asyncio.Future[bytes] = loop.create_future()
            fut.set_result(chunks[self._idx])
            self._idx += 1
            return fut

    reader = _FutureReader()
    assert not isinstance(reader, io.IOBase)
    async with AlchemyObjectStoreBackend(key="fut-reader", fs="memory://") as backend:
        obj = FileObject(backend="fut-reader", filename="fut.bin", content_type="application/octet-stream")
        saved = await backend.save_object_async(obj, cast("Any", reader), chunk_size=6)
        assert saved.size == len(b"alpha-beta")
        assert await backend.get_content_async(saved.path) == b"alpha-beta"
    assert read_tids == [main_tid, main_tid, main_tid]


async def test_storage_and_alchemy_native_async_roundtrip(tmp_path: Path) -> None:
    """AsyncObjectStore and the Advanced Alchemy ObjectStoreBackend round-trip file payloads through native async I/O."""
    store = AsyncObjectStore("memory://")
    sample_file = tmp_path / "sample.bin"
    sample_file.write_bytes(b"zero-copy-payload-12345")

    put_res = await store.put_file("uploads/sample.bin", sample_file)
    assert put_res.size == 23

    view = await store.get_view("uploads/sample.bin")
    assert isinstance(view, memoryview)
    assert bytes(view) == b"zero-copy-payload-12345"

    backend = AlchemyObjectStoreBackend(key="stage1_hotpath", store=store, prefix="attachments")
    attachment = FileObject(backend=backend, filename="doc.bin")
    saved = await backend.save_object_async(attachment, sample_file)
    assert saved.size == 23
    assert await backend.get_content_async("doc.bin") == b"zero-copy-payload-12345"
