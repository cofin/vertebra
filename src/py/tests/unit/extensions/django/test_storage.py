"""Unit tests for DjangoStorage integrity digests, file operations, and migrations."""

import hashlib
import io
import os
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast, get_type_hints
from urllib.parse import parse_qs, urlparse

import pytest
from django.core.exceptions import SuspiciousFileOperation
from django.core.files.base import ContentFile, File
from django.core.files.storage import Storage
from django.core.files.uploadedfile import UploadedFile
from django.db.migrations.writer import MigrationWriter
from django.db.models import FileField
from django.db.models.fields.files import FieldFile

from vertebra.extensions.django import DjangoStorage
from vertebra.storage import LocalConfig, MemoryConfig, ObjectMeta, S3Config, SigningConfig, SyncObjectStore
from vertebra.typing import ImproperConfigurationError, IntegrityError

if TYPE_CHECKING:
    from collections.abc import Iterator

    _UploadedFileBase = UploadedFile[bytes]
else:
    _UploadedFileBase = UploadedFile


class _ChunkRecordingUpload(_UploadedFileBase):
    """Uploaded file with a tiny chunk size that records every chunk handed to storage."""

    DEFAULT_CHUNK_SIZE = 4

    def __init__(self, payload: bytes) -> None:
        super().__init__(io.BytesIO(payload), name="upload.bin", size=len(payload))
        self.consumed: list[bytes] = []

    def chunks(self, chunk_size: int | None = None) -> "Iterator[bytes]":
        """Yield the parent chunks while recording each one."""
        for chunk in super().chunks(chunk_size):
            self.consumed.append(chunk)
            yield chunk


_RFC3720_DIGITS = b"123456789"
_RFC3720_DIGITS_CRC32C = "e3069283"


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("digest_attr", ["sha256", "crc32c", "md5"])
async def test_django_storage_forwards_content_digests(asynchronous: bool, digest_attr: str) -> None:
    """DjangoStorage forwards optional string sha256/crc32c/md5 attributes and ignores non-string attributes."""
    store = SyncObjectStore("memory://")
    storage = DjangoStorage(store=store, file_overwrite=True)
    payload = _RFC3720_DIGITS
    digests = {
        "sha256": hashlib.sha256(payload).hexdigest(),
        "crc32c": _RFC3720_DIGITS_CRC32C,
        "md5": hashlib.md5(payload).hexdigest(),
    }

    valid = ContentFile(payload, name="verified.bin")
    setattr(valid, digest_attr, digests[digest_attr])
    saved_name = await storage.asave("verified.bin", valid) if asynchronous else storage.save("verified.bin", valid)
    assert bytes(store.get(saved_name)) == payload

    callable_attr = ContentFile(payload, name="callable.bin")
    setattr(callable_attr, digest_attr, lambda: "callable-method-not-a-digest")
    callable_saved = (
        await storage.asave("callable.bin", callable_attr)
        if asynchronous
        else storage.save("callable.bin", callable_attr)
    )
    assert bytes(store.get(callable_saved)) == payload

    tampered = ContentFile(b"tampered-payload", name="verified.bin")
    setattr(tampered, digest_attr, digests[digest_attr])
    with pytest.raises(IntegrityError) as exc_info:
        if asynchronous:
            await storage.asave("verified.bin", tampered)
        else:
            storage.save("verified.bin", tampered)
    assert type(exc_info.value) is IntegrityError
    assert bytes(store.get(saved_name)) == payload


def test_django_storage_deconstructs_and_requires_configuration(tmp_path: Path) -> None:
    """Django storage reconstructs through its public migration constructor."""
    with pytest.raises(ImproperConfigurationError):
        DjangoStorage()
    storage = DjangoStorage(LocalConfig(root=tmp_path), base_url="/media/")
    assert isinstance(storage, Storage)
    path, args, kwargs = cast("Any", storage).deconstruct()
    module, _, name = path.rpartition(".")
    restored = getattr(import_module(module), name)(*args, **kwargs)
    saved = restored.save("readme.txt", ContentFile(b"hello"))
    with restored.open(saved) as handle:
        assert isinstance(handle, File)
        assert handle.read() == b"hello"


@pytest.mark.parametrize("method", [DjangoStorage.aopen, DjangoStorage._open])
def test_django_storage_file_annotations_support_runtime_introspection(method: Any) -> None:
    """Runtime annotation resolution uses Django's concrete unsubscriptable File."""
    assert get_type_hints(method)["return"] is File


@pytest.mark.anyio
@pytest.mark.parametrize("backend", ["memory", "local"])
@pytest.mark.parametrize("consumer", ["field", "async"])
@pytest.mark.parametrize("name", ["pyproject.toml", "missing-from-cwd.txt"])
async def test_django_storage_reopens_through_native_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, backend: str, consumer: str, name: str
) -> None:
    """Closed Django files reopen their native key, including cwd name collisions."""
    directory = tmp_path / "cwd"
    directory.mkdir()
    (directory / "pyproject.toml").write_bytes(b"unrelated local file")
    monkeypatch.chdir(directory)
    config = MemoryConfig(namespace="field-reopen") if backend == "memory" else LocalConfig(root=tmp_path / "objects")
    storage = DjangoStorage(config, location="uploads")
    storage.save(name, b"native payload")
    handle = (
        FieldFile(cast("Any", None), FileField(storage=storage), name)
        if consumer == "field"
        else await storage.aopen(name)
    )
    handle.open("rb")
    assert handle.read() == b"native payload"
    handle.close()
    handle.open("rb")
    assert handle.read() == b"native payload"
    handle.close()


@pytest.mark.parametrize("backend", ["memory", "local"])
def test_django_storage_migration_writer_round_trips_configuration(tmp_path: Path, backend: str) -> None:
    """Django's migration serializer preserves config fields and storage options."""
    config = (
        MemoryConfig(namespace="migration-namespace")
        if backend == "memory"
        else LocalConfig(root=tmp_path, create_dirs=False)
    )
    storage = DjangoStorage(config, location="uploads", base_url="/media/", file_overwrite=True, expires_in=71)
    expression, imports = MigrationWriter.serialize(storage)
    namespace: dict[str, Any] = {}
    exec("\n".join(sorted(imports)), namespace)
    restored = eval(expression, namespace)
    assert isinstance(restored, Storage)
    assert isinstance(restored, DjangoStorage)
    _, args, kwargs = cast("Any", restored).deconstruct()
    assert args == (config,)
    assert kwargs == {"location": "uploads", "base_url": "/media/", "file_overwrite": True, "expires_in": 71}
    assert restored.store.options == storage.store.options
    saved = restored.save("migration.txt", ContentFile(b"migrated"))
    with restored.open(saved) as handle:
        assert handle.read() == b"migrated"
    assert restored.url(saved) == "/media/uploads/migration.txt"


def test_django_storage_migration_writer_preserves_provider_options() -> None:
    """Public config serialization retains provider options without contacting a cloud."""
    config = S3Config(
        bucket="migration-tests",
        region="eu-west-2",
        endpoint="http://storage.test:9000",
        access_key_id="fixture-access-key",
        secret_access_key="fixture-secret-key",
        session_token="fixture-session-token",
        virtual_hosted_style=True,
        allow_http=True,
    )
    expression, imports = MigrationWriter.serialize(config)
    namespace: dict[str, Any] = {}
    exec("\n".join(sorted(imports)), namespace)
    restored = eval(expression, namespace)
    assert restored == config
    assert restored.to_url_and_options() == config.to_url_and_options()


@pytest.mark.parametrize("config", [None, "", "   "])
def test_django_storage_rejects_empty_configuration(config: str | None) -> None:
    """Missing or blank configuration never creates an implicit memory store."""
    with pytest.raises(ImproperConfigurationError):
        DjangoStorage(config)


@pytest.mark.parametrize("target", ["uri", "sync", "async", "async_keyword", "precedence"])
def test_django_storage_explicit_targets_share_native_data(tmp_path: Path, target: str) -> None:
    """URI and explicit handle constructor forms use the selected native engine."""
    native = SyncObjectStore.from_local(tmp_path)
    if target == "uri":
        storage = DjangoStorage(native.url)
    elif target == "sync":
        storage = DjangoStorage(native)
    elif target == "async":
        storage = DjangoStorage(native.to_async())
    elif target == "async_keyword":
        storage = DjangoStorage(async_store=native.to_async())
    else:
        storage = DjangoStorage("", store=native, async_store=SyncObjectStore("memory://").to_async())
    assert storage.save("empty.bin", b"") == "empty.bin"
    assert native.exists("empty.bin")
    with storage.open("empty.bin") as handle:
        assert handle.read() == b""


def test_django_storage_named_text_content_file() -> None:
    """Django text files retain named-content saving and UTF-8 payloads."""
    storage = DjangoStorage(MemoryConfig())
    name = storage.save(None, ContentFile("héllo", name="named.txt"))
    assert name == "named.txt"
    with storage.open(name) as handle:
        assert handle.read() == "héllo".encode()


@pytest.mark.parametrize("module_name", ["vertebra.extensions.django", "vertebra.extensions.django.storage"])
def test_django_extension_modules_export_storage_adapter(module_name: str) -> None:
    """Django extension modules export the storage adapter and its registries."""
    exported = set(import_module(module_name).__all__)
    assert {"DjangoStorage", "SyncStorageRegistry", "AsyncStorageRegistry"} <= exported


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (b"raw-bytes", b"raw-bytes"),
        (bytearray(b"mutable-buffer"), b"mutable-buffer"),
        (memoryview(b"zero-copy-view"), b"zero-copy-view"),
        ("text-é", "text-é".encode()),
    ],
    ids=["bytes", "bytearray", "memoryview", "str"],
)
def test_django_storage_save_writes_buffers_and_text_directly(content: Any, expected: bytes) -> None:
    """Buffer and text payloads allocate a Django name and land in the store byte-for-byte."""
    storage = DjangoStorage(MemoryConfig(), location="uploads")
    first = storage.save("payload.bin", content)
    second = storage.save("payload.bin", content)
    assert first == "payload.bin"
    assert second != first
    assert storage.store.get("uploads/payload.bin") == expected
    with storage.open(second) as handle:
        assert handle.read() == expected


def test_django_storage_save_requires_name_for_buffer_payloads() -> None:
    """Anonymous buffer payloads fail before touching the store."""
    storage = DjangoStorage(MemoryConfig())
    with pytest.raises(ValueError, match="file name is required"):
        storage.save(None, b"anonymous")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "payload", [b"anonymous", bytearray(b"anonymous"), "anonymous"], ids=["bytes", "bytearray", "str"]
)
async def test_django_storage_asave_requires_name_for_buffer_payloads(payload: bytes | bytearray | str) -> None:
    """Async anonymous buffer and text payloads fail with the same error as the sync path and write nothing."""
    store = SyncObjectStore("memory://")
    storage = DjangoStorage(store)
    with pytest.raises(ValueError, match="file name is required"):
        await storage.asave(None, payload)
    assert store.list() == []


def test_django_storage_save_streams_multi_chunk_uploads() -> None:
    """Multi-chunk uploads stream chunk by chunk and read back the exact concatenated bytes."""
    upload = _ChunkRecordingUpload(b"abcdefghijkl")
    assert upload.multiple_chunks() is True
    storage = DjangoStorage(MemoryConfig(), location="uploads")
    name = storage.save(None, upload)
    assert name == "upload.bin"
    assert upload.consumed == [b"abcd", b"efgh", b"ijkl"]
    with storage.open(name) as handle:
        assert handle.read() == b"abcdefghijkl"


def test_django_storage_naming_files_and_metadata(tmp_path: Path) -> None:
    """Native-backed files honor Django collision, namespace, and metadata contracts."""
    storage = DjangoStorage(LocalConfig(root=tmp_path), location="uploads", base_url="/media/")
    first = storage.save("sub/readme.txt", ContentFile(b"hello"))
    second = storage.save("sub/readme.txt", b"another")
    assert first != second
    with storage.open(first) as handle:
        assert isinstance(handle, File)
        assert handle.size == 5
        assert handle.read(2) == b"he"
        assert handle.seek(0) == 0
        assert handle.read() == b"hello"
    storage.save("root.txt", ContentFile(b"root"))
    storage.store.put("uploads-neighbor/outside.txt", b"outside")
    assert storage.listdir("") == (["sub"], ["root.txt"])
    assert storage.listdir("sub")[0] == []
    assert sorted(storage.listdir("sub")[1]) == sorted([Path(first).name, Path(second).name])
    assert storage.path("root.txt") == str(tmp_path / "uploads" / "root.txt")
    for timestamp in (
        storage.get_modified_time("root.txt"),
        storage.get_created_time("root.txt"),
        storage.get_accessed_time("root.txt"),
    ):
        assert timestamp.tzinfo is not None
        assert timestamp.utcoffset() == timedelta(0)
    assert storage.url("a b.txt") == "/media/uploads/a%20b.txt"
    short = storage.save("a-very-long-filename.txt", b"short", max_length=18)
    assert len(short) <= 18
    with pytest.raises(SuspiciousFileOperation):
        storage.save("long.txt", b"short", max_length=2)
    overwrite = DjangoStorage(store=storage.store, location="uploads", file_overwrite=True)
    assert overwrite.save(first, ContentFile(b"new")) == first
    with overwrite.open(first) as handle:
        assert handle.read() == b"new"
    with pytest.raises(ValueError):
        storage.open(first, "wb")
    memory_storage = DjangoStorage(MemoryConfig())
    memory_storage.save("root.txt", ContentFile(b"root"))
    with pytest.raises(NotImplementedError):
        memory_storage.path("root.txt")
    with pytest.raises(NotImplementedError):
        memory_storage.get_created_time("root.txt")
    with pytest.raises(NotImplementedError):
        memory_storage.get_accessed_time("root.txt")
    with pytest.raises(ValueError):
        memory_storage.url("root.txt")


@pytest.mark.parametrize("name", ["../outside.txt", "sub/../../outside.txt", "/absolute.txt", r"..\outside.txt"])
@pytest.mark.parametrize(
    "operation",
    [
        "open",
        "save",
        "delete",
        "exists",
        "size",
        "url",
        "path",
        "listdir",
        "get_modified_time",
        "get_created_time",
        "get_accessed_time",
    ],
)
def test_django_storage_rejects_namespace_escape(tmp_path: Path, name: str, operation: str) -> None:
    """Every public file operation rejects traversal before adding its location."""
    storage = DjangoStorage(LocalConfig(root=tmp_path), location="uploads", base_url="/media/")
    args = (name, b"payload") if operation == "save" else (name,)
    with pytest.raises(SuspiciousFileOperation):
        getattr(storage, operation)(*args)


@pytest.mark.anyio
async def test_django_storage_async_files_collisions_streams_and_urls(tmp_path: Path) -> None:
    """Async operations preserve native writes and return seekable Django handles."""
    storage = DjangoStorage(LocalConfig(root=tmp_path), location="uploads", base_url="/media/")
    first = await storage.asave("async.bin", ContentFile(b"xyz"))
    second = await storage.asave("async.bin", b"second")
    assert first != second
    with await storage.aopen(first) as handle:
        assert isinstance(handle, File)
        assert handle.read() == b"xyz"
    assert await storage.aexists(first)
    assert await storage.asize(first) == 3
    assert await storage.aurl("a b.txt") == "/media/uploads/a%20b.txt"
    await storage.adelete(first)
    assert not await storage.aexists(first)
    short = await storage.asave("very-long-filename.txt", b"short", max_length=18)
    assert len(short) <= 18
    with pytest.raises(SuspiciousFileOperation):
        await storage.asave("long.txt", b"short", max_length=2)
    with pytest.raises(SuspiciousFileOperation):
        await storage.asave("../outside", b"bad")
    with pytest.raises(ValueError):
        await storage.aopen(second, "wb")

    async def chunks() -> Any:
        yield b"one"
        yield b"two"

    streamed = await storage.asave("stream.bin", chunks())
    with storage.open(streamed) as handle:
        assert handle.read() == b"onetwo"
    overwrite = DjangoStorage(async_store=storage.async_store, location="uploads", file_overwrite=True)
    assert await overwrite.asave(second, b"replaced") == second
    with await overwrite.aopen(second) as handle:
        assert handle.read() == b"replaced"
    text_name = await storage.asave(None, ContentFile("héllo", name="named.txt"))
    with await storage.aopen(text_name) as handle:
        assert handle.read() == "héllo".encode()


@pytest.mark.anyio
@pytest.mark.parametrize("operation", ["aopen", "asave", "adelete", "aexists", "asize", "aurl"])
async def test_django_storage_async_rejects_namespace_escape(operation: str) -> None:
    """Async file operations reject traversal without uploading or probing it."""
    storage = DjangoStorage(MemoryConfig(), location="uploads", base_url="/media/")
    args = ("../outside", b"bad") if operation == "asave" else ("../outside",)
    with pytest.raises(SuspiciousFileOperation):
        await getattr(storage, operation)(*args)


@pytest.mark.anyio
async def test_django_storage_signs_qualified_keys() -> None:
    """Configured native signing takes precedence and honors URL expiry."""
    store = SyncObjectStore(
        "memory://", signing=SigningConfig(hmac_secret="django-secret", endpoint="https://files.test")
    )
    storage = DjangoStorage(store=store, location="uploads", expires_in=37)
    before = int(time.time())
    signed = storage.url("a b.txt")
    assert store.verify_presigned_url(signed)
    assert "/uploads/a%20b.txt" in signed
    expiry = int(parse_qs(urlparse(signed).query)["X-Vtb-Expires"][0])
    assert before + 37 <= expiry <= int(time.time()) + 37
    before = int(time.time())
    async_signed = await storage.aurl("a b.txt", expire=71)
    assert store.verify_presigned_url(async_signed)
    expiry = int(parse_qs(urlparse(async_signed).query)["X-Vtb-Expires"][0])
    assert before + 71 <= expiry <= int(time.time()) + 71
    assert signed != async_signed


def test_django_storage_import_without_optional_django() -> None:
    """A missing optional Django dependency fails only when constructing storage."""
    script = """
import sys
sys.modules['django'] = None
from vertebra.extensions.django.storage import DjangoStorage
from vertebra.typing import MissingDependencyError
try:
    DjangoStorage('memory://')
except MissingDependencyError as exc:
    assert 'django' in str(exc)
else:
    raise AssertionError('missing Django accepted')
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


@pytest.mark.anyio
async def test_django_storage_text_mode_and_querystring_auth_false() -> None:
    """DjangoStorage decodes UTF-8 in text mode 'r' and honors querystring_auth=False for CDN URLs."""
    store = SyncObjectStore(
        "memory://",
        signing=SigningConfig(hmac_secret="cdn-secret", endpoint="https://files.test"),
    )
    storage = DjangoStorage(
        store=store,
        base_url="https://cdn.example.test/media",
        location="docs",
        querystring_auth=False,
    )
    saved = storage.save("hello.txt", "héllo world")
    assert storage.url(saved) == "https://cdn.example.test/media/docs/hello.txt"
    assert await storage.aurl(saved) == "https://cdn.example.test/media/docs/hello.txt"
    with storage.open(saved, "r") as handle:
        text = handle.read()
        assert isinstance(text, str)
        assert text == "héllo world"
        handle.open("rb")
        assert handle.read() == "héllo world".encode()


class _HeadOverrideStore(SyncObjectStore):
    """Test double overriding head() responses while preserving native store metadata."""

    def __init__(self, target: Any, head_overrides: dict[str, ObjectMeta]) -> None:
        super().__init__(target)
        self._head_overrides = head_overrides

    def head(self, path: str) -> ObjectMeta:
        if path in self._head_overrides:
            return self._head_overrides[path]
        return super().head(path)


@pytest.mark.parametrize("target_kind", ["file_config", "local_uri", "local_localhost_uri"])
def test_django_storage_local_schemes_path_and_timestamps(tmp_path: Path, target_kind: str) -> None:
    """Both file:// and local:// stores resolve local paths and stat-backed UTC timestamps."""
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"secret")
    target: LocalConfig | str
    if target_kind == "file_config":
        target = LocalConfig(root=root)
    elif target_kind == "local_uri":
        target = f"local://{root.as_posix()}"
    else:
        target = f"local://localhost{root.as_posix()}"

    storage = DjangoStorage(target, location="uploads")
    saved = storage.save("sub/item.txt", ContentFile(b"hello"))
    resolved = Path(storage.path(saved))
    assert resolved == (root / "uploads" / "sub" / "item.txt").resolve()

    os.utime(resolved, (1_700_000_000.0, 1_700_000_100.0))
    stat_result = resolved.stat()
    expected_created = datetime.fromtimestamp(getattr(stat_result, "st_birthtime", stat_result.st_ctime), tz=UTC)
    expected_accessed = datetime.fromtimestamp(stat_result.st_atime, tz=UTC)

    created = storage.get_created_time(saved)
    accessed = storage.get_accessed_time(saved)
    modified = storage.get_modified_time(saved)
    assert created == expected_created
    assert accessed == expected_accessed
    assert created.utcoffset() == timedelta(0)
    assert accessed.utcoffset() == timedelta(0)
    assert modified.utcoffset() == timedelta(0)

    for method_name in ("get_modified_time", "get_created_time", "get_accessed_time"):
        with pytest.raises(FileNotFoundError):
            getattr(storage, method_name)("missing.txt")

    escape_link = root / "uploads" / "escape.txt"
    escape_link.symlink_to(outside)
    for method_name in ("path", "get_created_time", "get_accessed_time"):
        with pytest.raises(SuspiciousFileOperation):
            getattr(storage, method_name)("escape.txt")


def test_django_storage_local_modified_time_falls_back_to_stat(tmp_path: Path) -> None:
    """Local stores fall back to stat().st_mtime when native head() omits last_modified."""
    store = _HeadOverrideStore(
        LocalConfig(root=tmp_path),
        {"uploads/item.txt": ObjectMeta(path="uploads/item.txt", size=5, last_modified="")},
    )
    storage = DjangoStorage(store=store, location="uploads")
    saved = storage.save("item.txt", b"hello")
    resolved = Path(storage.path(saved))
    os.utime(resolved, (1_700_000_000.0, 1_700_000_250.0))

    modified = storage.get_modified_time(saved)
    assert modified == datetime.fromtimestamp(resolved.stat().st_mtime, tz=UTC)
    assert modified.utcoffset() == timedelta(0)


@pytest.mark.parametrize("backend", ["memory", "s3"])
def test_django_storage_remote_and_memory_reject_local_paths_and_missing_time_metadata(backend: str) -> None:
    """Memory and S3 stores reject path() and raise NotImplementedError without attribute timestamps."""
    config: MemoryConfig | S3Config = (
        MemoryConfig()
        if backend == "memory"
        else S3Config(bucket="test-bucket", region="us-east-1", endpoint="http://127.0.0.1:9999", allow_http=True)
    )
    empty_store = _HeadOverrideStore(
        config,
        {"uploads/item.txt": ObjectMeta(path="uploads/item.txt", size=5, last_modified="2026-01-01T00:00:00Z")},
    )
    storage = DjangoStorage(store=empty_store, location="uploads")

    with pytest.raises(NotImplementedError):
        storage.path("item.txt")
    with pytest.raises(SuspiciousFileOperation):
        storage.path("../outside.txt")
    with pytest.raises(NotImplementedError):
        storage.get_created_time("item.txt")
    with pytest.raises(NotImplementedError):
        storage.get_accessed_time("item.txt")


@pytest.mark.parametrize("backend", ["memory", "s3"])
@pytest.mark.parametrize(
    ("created_key", "accessed_key"),
    [("created_at", "accessed_at"), ("creation_time", "access_time")],
)
def test_django_storage_remote_and_memory_parse_attribute_timestamps(
    backend: str,
    created_key: str,
    accessed_key: str,
) -> None:
    """Remote and memory stores parse ISO-8601 creation and access metadata attributes into UTC."""
    target: MemoryConfig | S3Config = (
        MemoryConfig()
        if backend == "memory"
        else S3Config(bucket="test-bucket", region="us-east-1", endpoint="http://127.0.0.1:9999", allow_http=True)
    )
    attrs = {
        created_key: "2026-01-02T03:04:05+02:00",
        accessed_key: "2026-01-03T04:05:06Z",
    }
    if backend == "memory":
        store = SyncObjectStore(target)
        store.put("uploads/item.txt", b"hello", attributes=attrs)
    else:
        store = _HeadOverrideStore(
            target,
            {
                "uploads/item.txt": ObjectMeta(
                    path="uploads/item.txt",
                    size=5,
                    last_modified="2026-01-04T00:00:00Z",
                    attributes=attrs,
                )
            },
        )
    storage = DjangoStorage(store=store, location="uploads")
    assert storage.get_created_time("item.txt") == datetime(2026, 1, 2, 1, 4, 5, tzinfo=UTC)
    assert storage.get_accessed_time("item.txt") == datetime(2026, 1, 3, 4, 5, 6, tzinfo=UTC)


@pytest.mark.parametrize(
    ("bad_timestamp", "expected_exc"),
    [
        ("not-a-timestamp", ValueError),
        ("2026-01-02T03:04:05", ValueError),
        ("", NotImplementedError),
    ],
)
@pytest.mark.parametrize("method_name", ["get_created_time", "get_accessed_time"])
def test_django_storage_remote_rejects_unparseable_or_naive_attribute_timestamps(
    bad_timestamp: str,
    expected_exc: type[Exception],
    method_name: str,
) -> None:
    """Unparseable or naive attribute timestamps raise ValueError while empty timestamps raise NotImplementedError."""
    store = _HeadOverrideStore(
        S3Config(bucket="test-bucket", region="us-east-1", endpoint="http://127.0.0.1:9999", allow_http=True),
        {
            "uploads/item.txt": ObjectMeta(
                path="uploads/item.txt",
                size=5,
                last_modified="2026-01-04T00:00:00Z",
                attributes={"created_at": bad_timestamp, "accessed_at": bad_timestamp},
            )
        },
    )
    storage = DjangoStorage(store=store, location="uploads")
    with pytest.raises(expected_exc):
        getattr(storage, method_name)("item.txt")
