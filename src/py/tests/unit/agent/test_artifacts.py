"""Unit tests for native storage AgentArtifactService over AsyncObjectStore."""

import hashlib
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

import anyio
import pytest

from vertebra.agent.artifacts import (
    DEFAULT_ARTIFACT_PREFIX,
    USER_ARTIFACT_PREFIX,
    AgentArtifactService,
    ArtifactMetadata,
    ArtifactPayload,
)
from vertebra.storage import (
    AsyncObjectStore,
    AzureConfig,
    GCSConfig,
    LocalConfig,
    MemoryConfig,
    OCIConfig,
    R2Config,
    S3Config,
    SigningConfig,
    StorageConfig,
)
from vertebra.typing import IntegrityError


class _DelegatingSchemeStore:
    """Test store delegating object operations to memory while exposing target URL, scheme, and options."""

    def __init__(self, backing: AsyncObjectStore, template: AsyncObjectStore) -> None:
        self._backing = backing
        self.url = template.url
        self.scheme = template.scheme
        self.options = template.options

    async def put(self, path: str, data: Any, **kwargs: Any) -> Any:
        return await self._backing.put(path, data, **kwargs)

    async def get(self, path: str, **kwargs: Any) -> bytes:
        return await self._backing.get(path, **kwargs)

    async def exists(self, path: str) -> bool:
        return await self._backing.exists(path)

    async def delete(self, path: str) -> None:
        await self._backing.delete(path)

    async def delete_many(self, paths: list[str], **kwargs: Any) -> int:
        return await self._backing.delete_many(paths, **kwargs)

    async def list(self, prefix: str = "") -> list[Any]:
        return await self._backing.list(prefix)

    async def presign_get(self, path: str, **kwargs: Any) -> str:
        return await self._backing.presign_get(path, **kwargs)

    async def aclose(self) -> None:
        await self._backing.aclose()


class _FailMetadataPutStore:
    """Test store wrapper that fails on sidecar metadata publication to simulate partial writes."""

    def __init__(self, backing: AsyncObjectStore) -> None:
        self._backing = backing
        self.url = backing.url
        self.scheme = backing.scheme
        self.options = backing.options

    async def put(self, path: str, data: Any, **kwargs: Any) -> Any:
        if path.endswith(".meta.json"):
            msg = "simulated metadata write failure"
            raise OSError(msg)
        return await self._backing.put(path, data, **kwargs)

    async def get(self, path: str, **kwargs: Any) -> bytes:
        return await self._backing.get(path, **kwargs)

    async def exists(self, path: str) -> bool:
        return await self._backing.exists(path)

    async def delete(self, path: str) -> None:
        await self._backing.delete(path)

    async def delete_many(self, paths: list[str], **kwargs: Any) -> int:
        return await self._backing.delete_many(paths, **kwargs)

    async def list(self, prefix: str = "") -> list[Any]:
        return await self._backing.list(prefix)

    async def presign_get(self, path: str, **kwargs: Any) -> str:
        return await self._backing.presign_get(path, **kwargs)

    async def aclose(self) -> None:
        await self._backing.aclose()


class _BarrierStore:
    """Test store synchronizing two writers at a barrier during reservation listing."""

    def __init__(self, inner: AsyncObjectStore, *, parties: int = 2) -> None:
        self._inner = inner
        self.url = inner.url
        self.scheme = inner.scheme
        self.options = inner.options
        self._parties = parties
        self._arrived = 0
        self._gate = anyio.Event()
        self._tripped = False

    async def put(self, path: str, data: Any, **kwargs: Any) -> Any:
        return await self._inner.put(path, data, **kwargs)

    async def get(self, path: str, **kwargs: Any) -> bytes:
        return await self._inner.get(path, **kwargs)

    async def exists(self, path: str) -> bool:
        return await self._inner.exists(path)

    async def delete(self, path: str) -> None:
        await self._inner.delete(path)

    async def delete_many(self, paths: Sequence[str], **kwargs: Any) -> int:
        return await self._inner.delete_many(paths, **kwargs)

    async def list(self, prefix: str = "") -> list[Any]:
        res = await self._inner.list(prefix)
        if "_reservations/" in prefix and not self._tripped:
            self._arrived += 1
            if self._arrived >= self._parties:
                self._tripped = True
                self._gate.set()
            else:
                await self._gate.wait()
        return res

    async def presign_get(self, path: str, **kwargs: Any) -> str:
        return await self._inner.presign_get(path, **kwargs)

    async def aclose(self) -> None:
        await self._inner.aclose()


@pytest.mark.parametrize(
    ("key", "session_id"),
    [
        ("", "s1"),
        ("   ", "s1"),
        ("/abs", "s1"),
        ("a/", "s1"),
        ("a/../b", "s1"),
        ("a/./b", "s1"),
        ("a//b", "s1"),
        ("a\\b", "s1"),
        ("user:", "s1"),
        ("user:/x", "s1"),
        ("user:../x", "s1"),
        ("user:a/", "s1"),
        ("a\x00b", "s1"),
        ("valid.txt", None),
        ("valid.txt", ""),
        ("valid.txt", "   "),
    ],
)
@pytest.mark.anyio
async def test_artifact_key_validation_rejects_traversal(key: str, session_id: str | None) -> None:
    """Invalid keys, path traversal segments, and missing session IDs raise ValueError."""
    service = AgentArtifactService.from_target("memory://")
    try:
        with pytest.raises(ValueError):
            await service.save_artifact(
                key,
                b"payload",
                app_name="app",
                owner="alice",
                session_id=session_id,
            )
        with pytest.raises(ValueError):
            await service.load_artifact(
                key,
                app_name="app",
                owner="alice",
                session_id=session_id,
            )
    finally:
        await service.aclose()


@pytest.mark.parametrize("bad_prefix", ["../escape", "a/../b", ".", "bad\\prefix", "bad\x00prefix"])
def test_prefix_validation_rejects_traversal_and_separators(bad_prefix: str) -> None:
    """Artifact service rejects traversal segments, backslashes, and NUL bytes in prefix."""
    store = AsyncObjectStore("memory://")
    try:
        with pytest.raises(ValueError):
            AgentArtifactService(store, prefix=bad_prefix)
    finally:
        store.close()


@pytest.mark.parametrize("backend_kind", ["memory", "file"])
@pytest.mark.anyio
async def test_save_load_versions_and_metadata_roundtrip(backend_kind: str, tmp_path: Path) -> None:
    """Saving and loading round-trips versions, content_type, metadata, and SHA-256 across backends."""
    target: StorageConfig = (
        MemoryConfig(namespace="artifacts-roundtrip")
        if backend_kind == "memory"
        else LocalConfig(root=tmp_path / "artifacts-bucket")
    )
    async with AgentArtifactService.from_target(target) as service:
        assert DEFAULT_ARTIFACT_PREFIX == "artifacts"
        assert USER_ARTIFACT_PREFIX == "user:"

        meta_v0 = await service.save_artifact(
            "reports/summary.txt",
            "hello world",
            app_name="demo-app",
            owner="alice",
            session_id="sess-1",
            content_type="text/plain; charset=utf-8",
            metadata={"source": "summarizer", "step": "1"},
        )
        assert isinstance(meta_v0, ArtifactMetadata)
        assert meta_v0.key == "reports/summary.txt"
        assert meta_v0.version == 0
        assert meta_v0.size == len(b"hello world")
        assert meta_v0.content_type == "text/plain; charset=utf-8"
        assert meta_v0.storage_key == "artifacts/demo-app/alice/sessions/sess-1/reports/summary.txt/v0"
        assert meta_v0.sha256 == hashlib.sha256(b"hello world").hexdigest()
        assert meta_v0.metadata == {"source": "summarizer", "step": "1"}

        mutable = bytearray(b"updated bytes")
        meta_v1 = await service.save_artifact(
            "reports/summary.txt",
            memoryview(mutable),
            app_name="demo-app",
            owner="alice",
            session_id="sess-1",
            content_type="application/octet-stream",
            metadata={"step": "2"},
        )
        mutable[:] = b"corrupted!!!!"
        assert meta_v1.version == 1
        assert meta_v1.sha256 == hashlib.sha256(b"updated bytes").hexdigest()

        versions = await service.list_versions(
            "reports/summary.txt",
            app_name="demo-app",
            owner="alice",
            session_id="sess-1",
        )
        assert versions == [0, 1]

        loaded_v0 = await service.load_artifact(
            "reports/summary.txt",
            app_name="demo-app",
            owner="alice",
            session_id="sess-1",
            version=0,
        )
        assert isinstance(loaded_v0, ArtifactPayload)
        assert loaded_v0.data == b"hello world"
        assert loaded_v0.metadata == meta_v0

        loaded_latest = await service.load_artifact(
            "reports/summary.txt",
            app_name="demo-app",
            owner="alice",
            session_id="sess-1",
        )
        assert loaded_latest is not None
        assert loaded_latest.data == b"updated bytes"
        assert loaded_latest.metadata == meta_v1

        with pytest.raises(ValueError):
            await service.load_artifact(
                "reports/summary.txt",
                app_name="demo-app",
                owner="alice",
                session_id="sess-1",
                version=-1,
            )


@pytest.mark.anyio
async def test_namespace_isolation_and_user_prefix_sharing() -> None:
    """Owners, apps, and sessions stay isolated while user: artifacts share across sessions."""
    async with AgentArtifactService.from_target("memory://", prefix="") as service:
        await service.save_artifact(
            "notes.md",
            b"alice-s1",
            app_name="app/one",
            owner="alice@example.com",
            session_id="sess/1",
        )
        await service.save_artifact(
            "notes.md",
            b"bob-s1",
            app_name="app/one",
            owner="bob@example.com",
            session_id="sess/1",
        )
        await service.save_artifact(
            "notes.md",
            b"alice-app2",
            app_name="app/two",
            owner="alice@example.com",
            session_id="sess/1",
        )
        user_meta = await service.save_artifact(
            "user:profile.json",
            '{"theme":"dark"}',
            app_name="app/one",
            owner="alice@example.com",
            session_id="ignored-session",
            content_type="application/json",
        )
        assert user_meta.key == "user:profile.json"
        assert user_meta.storage_key == "app%2Fone/alice%40example.com/user/profile.json/v0"

        loaded_alice_s1 = await service.load_artifact(
            "notes.md",
            app_name="app/one",
            owner="alice@example.com",
            session_id="sess/1",
        )
        assert loaded_alice_s1 is not None
        assert loaded_alice_s1.data == b"alice-s1"

        assert (
            await service.load_artifact(
                "notes.md",
                app_name="app/one",
                owner="alice@example.com",
                session_id="sess/2",
            )
            is None
        )

        profile_from_s2 = await service.load_artifact(
            "user:profile.json",
            app_name="app/one",
            owner="alice@example.com",
            session_id="sess/2",
        )
        assert profile_from_s2 is not None
        assert profile_from_s2.data == b'{"theme":"dark"}'

        profile_without_session = await service.load_artifact(
            "user:profile.json",
            app_name="app/one",
            owner="alice@example.com",
        )
        assert profile_without_session is not None
        assert profile_without_session.data == b'{"theme":"dark"}'

        assert (
            await service.load_artifact(
                "user:profile.json",
                app_name="app/one",
                owner="bob@example.com",
                session_id="sess/1",
            )
            is None
        )

        keys_with_user = await service.list_artifact_keys(
            app_name="app/one",
            owner="alice@example.com",
            session_id="sess/1",
        )
        assert keys_with_user == ["notes.md", "user:profile.json"]

        keys_session_only = await service.list_artifact_keys(
            app_name="app/one",
            owner="alice@example.com",
            session_id="sess/1",
            include_user_scope=False,
        )
        assert keys_session_only == ["notes.md"]

        keys_user_only = await service.list_artifact_keys(
            app_name="app/one",
            owner="alice@example.com",
        )
        assert keys_user_only == ["user:profile.json"]


@pytest.mark.anyio
async def test_delete_artifact_single_version_and_prefix_safety() -> None:
    """Deleting versions keeps siblings, child keys, and monotonic reservation watermarks intact."""
    async with AgentArtifactService.from_target("memory://") as service:
        assert (
            await service.load_artifact(
                "missing.txt",
                app_name="app",
                owner="alice",
                session_id="s1",
            )
            is None
        )
        assert (
            await service.delete_artifact(
                "missing.txt",
                app_name="app",
                owner="alice",
                session_id="s1",
            )
            == 0
        )

        await service.save_artifact("report", b"r0", app_name="app", owner="alice", session_id="s1")
        await service.save_artifact("report", b"r1", app_name="app", owner="alice", session_id="s1")
        await service.save_artifact("report/child", b"c0", app_name="app", owner="alice", session_id="s1")

        deleted_v0 = await service.delete_artifact(
            "report",
            app_name="app",
            owner="alice",
            session_id="s1",
            version=0,
        )
        assert deleted_v0 == 1
        assert await service.list_versions("report", app_name="app", owner="alice", session_id="s1") == [1]
        assert await service.load_artifact("report", app_name="app", owner="alice", session_id="s1", version=0) is None
        loaded_v1 = await service.load_artifact("report", app_name="app", owner="alice", session_id="s1")
        assert loaded_v1 is not None
        assert loaded_v1.data == b"r1"

        assert (
            await service.delete_artifact(
                "report",
                app_name="app",
                owner="alice",
                session_id="s1",
                version=0,
            )
            == 0
        )

        deleted_all = await service.delete_artifact("report", app_name="app", owner="alice", session_id="s1")
        assert deleted_all == 1
        assert await service.list_versions("report", app_name="app", owner="alice", session_id="s1") == []
        assert await service.load_artifact("report", app_name="app", owner="alice", session_id="s1") is None

        child_payload = await service.load_artifact("report/child", app_name="app", owner="alice", session_id="s1")
        assert child_payload is not None
        assert child_payload.data == b"c0"

        recreated = await service.save_artifact("report", b"r2", app_name="app", owner="alice", session_id="s1")
        assert recreated.version == 2


@pytest.mark.anyio
async def test_signed_url_delegates_to_presign_get_and_verifies() -> None:
    """get_signed_url delegates to AsyncObjectStore.presign_get and fails closed when absent."""
    store = AsyncObjectStore(
        "memory://",
        signing=SigningConfig(provider="hmac", hmac_secret="test-secret"),
    )
    async with AgentArtifactService(store, owns_store=True) as service:
        with pytest.raises(FileNotFoundError):
            await service.get_signed_url(
                "missing.bin",
                app_name="app",
                owner="alice",
                session_id="s1",
            )

        meta = await service.save_artifact(
            "bundle.tar.gz",
            b"archive-bytes",
            app_name="app",
            owner="alice",
            session_id="s1",
        )
        signed_url = await service.get_signed_url(
            "bundle.tar.gz",
            app_name="app",
            owner="alice",
            session_id="s1",
            version=meta.version,
            expires_in=600,
            timestamp=1_700_000_000,
        )
        assert store.verify_presigned_url(signed_url, timestamp=1_700_000_000) is True
        assert meta.storage_key in signed_url

        with pytest.raises(ValueError):
            await service.get_signed_url(
                "bundle.tar.gz",
                app_name="app",
                owner="alice",
                session_id="s1",
                expires_in=0,
            )


@pytest.mark.parametrize(
    ("scheme_case", "public_base_url", "expected_prefix"),
    [
        ("memory", None, "memory://artifacts/app/alice/sessions/s1/doc.txt/v0"),
        ("file", None, "file://{tmp_root}/artifacts/app/alice/sessions/s1/doc.txt/v0"),
        (
            "public_override",
            "https://cdn.example.com/v1/",
            "https://cdn.example.com/v1/artifacts/app/alice/sessions/s1/doc.txt/v0",
        ),
        ("gs", None, "https://storage.googleapis.com/my-gcs-bucket/artifacts/app/alice/sessions/s1/doc.txt/v0"),
        ("s3", None, "https://my-s3-bucket.s3.us-west-2.amazonaws.com/artifacts/app/alice/sessions/s1/doc.txt/v0"),
        ("az", None, "https://myacct.blob.core.windows.net/mycont/artifacts/app/alice/sessions/s1/doc.txt/v0"),
        (
            "oci",
            None,
            "https://objectstorage.us-phoenix-1.oraclecloud.com/n/myns/b/my-oci-bucket/o/artifacts/app/alice/sessions/s1/doc.txt/v0",
        ),
        (
            "r2",
            None,
            "https://acct123.r2.cloudflarestorage.com/my-r2-bucket/artifacts/app/alice/sessions/s1/doc.txt/v0",
        ),
        (
            "r2_custom_domain",
            None,
            "https://files.example.org/artifacts/app/alice/sessions/s1/doc.txt/v0",
        ),
    ],
)
@pytest.mark.anyio
async def test_authenticated_url_scheme_formatting(
    scheme_case: str,
    public_base_url: str | None,
    expected_prefix: str,
    tmp_path: Path,
) -> None:
    """get_authenticated_url formats canonical URLs across memory, file, public_base_url, and cloud schemes."""
    local_root = tmp_path / "local-bucket"
    backing = AsyncObjectStore("memory://")
    try:
        if scheme_case == "memory":
            store: Any = backing
        elif scheme_case == "file":
            store = AsyncObjectStore(LocalConfig(root=local_root))
        else:
            cfg: StorageConfig
            if scheme_case in {"gs", "public_override"}:
                cfg = GCSConfig(bucket="my-gcs-bucket")
            elif scheme_case == "s3":
                cfg = S3Config(bucket="my-s3-bucket", region="us-west-2")
            elif scheme_case == "az":
                cfg = AzureConfig(container="mycont", account="myacct")
            elif scheme_case == "oci":
                cfg = OCIConfig(bucket="my-oci-bucket", namespace="myns", region="us-phoenix-1")
            elif scheme_case == "r2":
                cfg = R2Config(bucket="my-r2-bucket", account_id="acct123")
            else:
                cfg = R2Config(bucket="my-r2-bucket", account_id="acct123", custom_domain="files.example.org")
            template = AsyncObjectStore(cfg)
            store = _DelegatingSchemeStore(backing, template)
            template.close()

        service = AgentArtifactService(store, owns_store=True, public_base_url=public_base_url)
        try:
            with pytest.raises(FileNotFoundError):
                await service.get_authenticated_url(
                    "doc.txt",
                    app_name="app",
                    owner="alice",
                    session_id="s1",
                )
            await service.save_artifact("doc.txt", b"doc-bytes", app_name="app", owner="alice", session_id="s1")
            url = await service.get_authenticated_url(
                "doc.txt",
                app_name="app",
                owner="alice",
                session_id="s1",
            )
            resolved_expected = expected_prefix.format(tmp_root=local_root.resolve().as_posix())
            assert url == resolved_expected
        finally:
            await service.aclose()
    finally:
        await backing.aclose()


@pytest.mark.anyio
async def test_concurrent_save_barrier_assigns_distinct_versions() -> None:
    """Concurrent save_artifact calls racing at a barrier allocate distinct monotonic versions."""
    backing = AsyncObjectStore("memory://")
    store = _BarrierStore(backing, parties=2)
    results: list[ArtifactMetadata] = []

    async def _write(payload: bytes) -> None:
        results.append(await service.save_artifact("race.txt", payload, app_name="app", owner="alice", session_id="s1"))

    async with AgentArtifactService(cast("AsyncObjectStore", store), owns_store=True) as service:
        async with anyio.create_task_group() as tg:
            tg.start_soon(_write, b"writer-a")
            tg.start_soon(_write, b"writer-b")

        assert len(results) == 2
        meta_a, meta_b = results[0], results[1]
        assert {meta_a.version, meta_b.version} == {0, 1}
        loaded_a = await service.load_artifact(
            "race.txt",
            app_name="app",
            owner="alice",
            session_id="s1",
            version=meta_a.version,
        )
        loaded_b = await service.load_artifact(
            "race.txt",
            app_name="app",
            owner="alice",
            session_id="s1",
            version=meta_b.version,
        )
        assert loaded_a is not None
        assert loaded_b is not None
        assert {loaded_a.data, loaded_b.data} == {b"writer-a", b"writer-b"}
        assert loaded_a.metadata.sha256 == hashlib.sha256(loaded_a.data).hexdigest()
        assert loaded_b.metadata.sha256 == hashlib.sha256(loaded_b.data).hexdigest()


@pytest.mark.anyio
async def test_failed_metadata_publication_ignores_incomplete_version_and_cleans_payload() -> None:
    """Failures before metadata publication clean up the attempt's payload and leave versions invisible."""
    backing = AsyncObjectStore(
        "memory://",
        signing=SigningConfig(provider="hmac", hmac_secret="test-secret"),
    )
    failing_store = _FailMetadataPutStore(backing)
    failing_service = AgentArtifactService(cast("AsyncObjectStore", failing_store), owns_store=False)
    healthy_service = AgentArtifactService(backing, owns_store=True)

    try:
        with pytest.raises(OSError, match="simulated metadata write failure"):
            await failing_service.save_artifact(
                "broken.bin",
                b"incomplete",
                app_name="app",
                owner="alice",
                session_id="s1",
            )

        assert await backing.exists("artifacts/app/alice/sessions/s1/broken.bin/v0") is False
        assert await healthy_service.list_versions("broken.bin", app_name="app", owner="alice", session_id="s1") == []

        await backing.put("artifacts/app/alice/sessions/s1/orphan.bin/v0", b"orphan-payload")
        assert await healthy_service.list_versions("orphan.bin", app_name="app", owner="alice", session_id="s1") == []
        assert await healthy_service.list_artifact_keys(app_name="app", owner="alice", session_id="s1") == []
        assert await healthy_service.load_artifact("orphan.bin", app_name="app", owner="alice", session_id="s1") is None
        with pytest.raises(FileNotFoundError):
            await healthy_service.get_signed_url("orphan.bin", app_name="app", owner="alice", session_id="s1")
        with pytest.raises(FileNotFoundError):
            await healthy_service.get_authenticated_url("orphan.bin", app_name="app", owner="alice", session_id="s1")

        meta_v1 = await healthy_service.save_artifact(
            "broken.bin",
            b"valid-v1",
            app_name="app",
            owner="alice",
            session_id="s1",
        )
        assert meta_v1.version == 1

        await backing.put(meta_v1.storage_key, b"tampered-bytes")
        with pytest.raises(IntegrityError):
            await healthy_service.load_artifact("broken.bin", app_name="app", owner="alice", session_id="s1")
    finally:
        await healthy_service.aclose()


@pytest.mark.anyio
async def test_from_target_preserves_timeout_and_closes_only_owned_store() -> None:
    """from_target preserves timeout options and aclose closes only stores owned by the service."""
    external_store = AsyncObjectStore("memory://")
    try:
        async with AgentArtifactService(external_store, owns_store=False) as unowned_service:
            await unowned_service.save_artifact("item.txt", b"ok", app_name="app", owner="alice", session_id="s1")
        assert await external_store.exists("artifacts/app/alice/sessions/s1/item.txt/v0") is True
    finally:
        await external_store.aclose()

    owned_service = AgentArtifactService.from_target(
        S3Config(
            bucket="timeout-bucket",
            request_timeout_seconds=12.5,
            connect_timeout_seconds=3.0,
        )
    )
    assert owned_service.store.options["request_timeout_seconds"] == "12.5"
    assert owned_service.store.options["connect_timeout_seconds"] == "3.0"
    await owned_service.aclose()
    with pytest.raises(RuntimeError, match="closed"):
        await owned_service.store.exists("artifacts/any")


@pytest.mark.anyio
async def test_artifact_percent_encoded_urls_and_reserved_names(tmp_path: Path) -> None:
    """Percent-encoded scopes are re-encoded for HTTP/cloud URLs, kept raw for file://, and reserved names rejected."""
    backing = AsyncObjectStore("memory://")
    gcs_template = AsyncObjectStore(GCSConfig(bucket="bkt-enc"))
    gcs_service = AgentArtifactService(
        cast("AsyncObjectStore", _DelegatingSchemeStore(backing, gcs_template)),
        owns_store=False,
    )
    meta = await gcs_service.save_artifact(
        "report.txt",
        b"data",
        app_name="my-app",
        owner="alice@example.com",
        session_id="sess/1",
    )
    auth_url = await gcs_service.get_authenticated_url(
        "report.txt",
        app_name="my-app",
        owner="alice@example.com",
        session_id="sess/1",
    )
    assert "alice%40example.com" in meta.storage_key
    assert "alice%2540example.com" in auth_url
    assert "sess%252F1" in auth_url

    local_store = AsyncObjectStore(LocalConfig(root=str(tmp_path)))
    local_service = AgentArtifactService(local_store, owns_store=True)
    try:
        local_meta = await local_service.save_artifact(
            "report.txt",
            b"local-data",
            app_name="my-app",
            owner="alice@example.com",
            session_id="s1",
        )
        file_url = await local_service.get_authenticated_url(
            "report.txt",
            app_name="my-app",
            owner="alice@example.com",
            session_id="s1",
        )
        assert file_url.startswith("file://")
        assert local_meta.storage_key in file_url
        assert "alice%2540example.com" not in file_url

        with pytest.raises(ValueError, match="reserved"):
            await local_service.save_artifact("x.txt", b"1", app_name="_reservations", owner="alice", session_id="s1")
        with pytest.raises(ValueError, match="reserved"):
            await local_service.save_artifact("foo/v0", b"1", app_name="my-app", owner="alice", session_id="s1")
    finally:
        await local_service.aclose()
        await backing.aclose()
