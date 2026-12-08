"""Shared template-method ADK artifact and cloud artifact store bases for SQLSpec adapters."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.extensions.sqlspec._adk._exec import (
    _ADKAdapterHooksMixin,
    adk_bind_args,
    returns_when_table_missing,
    returns_when_table_missing_async,
)
from vertebra.storage import ArtifactReference
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from sqlspec.extensions.adk.artifact import StoredArtifact
    from sqlspec.extensions.adk.artifact.store import BaseAsyncADKArtifactStore as _BaseAsyncADKArtifactStore
    from sqlspec.extensions.adk.artifact.store import BaseSyncADKArtifactStore as _BaseSyncADKArtifactStore
else:
    _artifact_store_mod = ensure_module("sqlspec.extensions.adk.artifact.store", package="google-adk")
    _artifact_types_mod = ensure_module("sqlspec.extensions.adk.artifact", package="google-adk")
    _BaseAsyncADKArtifactStore = _artifact_store_mod.BaseAsyncADKArtifactStore
    _BaseSyncADKArtifactStore = _artifact_store_mod.BaseSyncADKArtifactStore
    StoredArtifact = _artifact_types_mod.StoredArtifact

__all__ = (
    "AdapterAsyncADKArtifactStore",
    "AdapterSyncADKArtifactStore",
    "CloudAsyncADKArtifactStore",
    "CloudSyncADKArtifactStore",
    "StoredArtifact",
)

_logger = logging.getLogger(__name__)


class _ADKArtifactStoreCore(_ADKAdapterHooksMixin):
    """Shared non-I/O hooks, statement plans, and decoders for ADK artifact stores."""

    __slots__ = ()

    _transactional_artifact_delete: ClassVar[bool] = False
    _skip_empty_delete_artifacts_older_than: ClassVar[bool] = False

    def _build_artifact_table_ddl(self, *args: Any, **kwargs: Any) -> str:
        raise NotImplementedError

    def _insert_artifact_sql_and_params(self, record: StoredArtifact) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _insert_artifact_ref_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        reference: ArtifactReference,
        session_id: str | None,
        custom_metadata: dict[str, Any] | None,
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _get_artifact_sql_and_params(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
        version: int | None,
        *,
        include_ref_cols: bool,
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _list_artifact_keys_sql_and_params(
        self, app_name: str, user_id: str, session_id: str | None
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _list_artifact_versions_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _delete_artifact_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _get_next_version_sql_and_params(
        self, app_name: str, user_id: str, filename: str, session_id: str | None
    ) -> tuple[str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _delete_older_than_sqls_and_params(
        self, before: datetime, app_name: str | None
    ) -> tuple[str, str, Sequence[Any] | Mapping[str, Any]]:
        raise NotImplementedError

    def _decode_artifact_row(self, row: Any) -> StoredArtifact:
        raise NotImplementedError

    def _decode_artifact_ref_row(self, row: Any) -> ArtifactReference:
        raise NotImplementedError


class _CloudADKArtifactStoreCore(_ADKArtifactStoreCore):
    """Shared non-I/O hooks, metadata builders, and decoders for cloud ADK artifact stores."""

    __slots__ = ()

    _commit_after_write: ClassVar[bool] = False
    _unpack_params: ClassVar[bool] = False

    if TYPE_CHECKING:
        _storage_backend: Any | None

    @property
    def storage_backend(self) -> Any | None:
        """Configured SQLSpec/Vertebra object storage backend for blob payloads."""
        return self._storage_backend

    def _build_cloud_artifact_record(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None,
        version: int,
        mime_type: str,
        key: str,
        custom_metadata: dict[str, Any] | None,
    ) -> StoredArtifact:
        if self._storage_backend is not None:
            base_uri = str(getattr(self._storage_backend, "store_uri", "") or "").rstrip("/")
            canonical_uri = f"{base_uri}/{key}" if base_uri else key
        else:
            canonical_uri = key
        return {
            "app_name": app_name,
            "user_id": user_id,
            "session_id": session_id,
            "filename": filename,
            "version": version,
            "mime_type": mime_type,
            "canonical_uri": canonical_uri,
            "custom_metadata": custom_metadata,
            "created_at": datetime.now(UTC),
        }

    @staticmethod
    def _decode_next_version_row(row: Any) -> int:
        if isinstance(row, Mapping):
            raw = row.get("max_ver")
            if raw is None and row:
                raw = next(iter(row.values()))
        else:
            raw = row
        return 0 if raw is None else int(raw) + 1

    def _init_storage(self, config: Any, storage_backend: Any = None) -> Any | None:
        raise NotImplementedError

    @staticmethod
    def _object_key(app_name: str, user_id: str, filename: str, session_id: str | None, version: int) -> str:
        raise NotImplementedError

    @staticmethod
    def _stored_artifact_to_ref(record: StoredArtifact, size: int | None = None) -> ArtifactReference:
        raise NotImplementedError


class AdapterSyncADKArtifactStore(_ADKArtifactStoreCore, _BaseSyncADKArtifactStore[Any]):
    """Shared synchronous template-method ADK artifact metadata store."""

    __slots__ = ("_json_deserializer", "_json_serializer")

    def __init__(self, config: Any, *, read_config: Any | None = None) -> None:
        """Initialize the synchronous ADK artifact store and resolve JSON codecs."""
        super().__init__(config, read_config=read_config)
        self._init_common(config)

    def create_table(self) -> None:
        """Create the ADK artifact metadata table idempotently."""
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute_script(self._build_artifact_table_ddl())
            self._commit_sync(driver)

    def insert_artifact(self, record: StoredArtifact) -> None:
        """Insert or upsert an ADK artifact metadata record."""
        sql, params = self._insert_artifact_sql_and_params(record)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)

    def insert_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        reference: ArtifactReference,
        *,
        session_id: str | None = None,
        custom_metadata: dict[str, Any] | None = None,
    ) -> None:
        """Persist a ``vertebra.storage.ArtifactReference`` record into the artifact metadata table."""
        sql, params = self._insert_artifact_ref_sql_and_params(
            app_name, user_id, filename, reference, session_id, custom_metadata
        )
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            self._commit_sync(driver)

    @returns_when_table_missing(None)
    def get_artifact(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> StoredArtifact | None:
        """Fetch an ADK artifact metadata dictionary by key and optional version."""
        sql, params = self._get_artifact_sql_and_params(
            app_name, user_id, filename, session_id, version, include_ref_cols=False
        )
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            row = driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_artifact_row(row) if row is not None else None

    @returns_when_table_missing(None)
    def get_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> ArtifactReference | None:
        """Retrieve stored object metadata as a ``vertebra.storage.ArtifactReference``."""
        sql, params = self._get_artifact_sql_and_params(
            app_name, user_id, filename, session_id, version, include_ref_cols=True
        )
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            row = driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_artifact_ref_row(row) if row is not None else None

    @returns_when_table_missing(list)
    def list_artifact_keys(self, app_name: str, user_id: str, session_id: str | None = None) -> list[str]:
        """Return distinct sorted filenames stored under an app, user, and optional session scope."""
        sql, params = self._list_artifact_keys_sql_and_params(app_name, user_id, session_id)
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return [str(self._row_field(r, "filename", 0)) for r in rows]

    @returns_when_table_missing(list)
    def list_artifact_versions(
        self, app_name: str, user_id: str, filename: str, session_id: str | None = None
    ) -> list[StoredArtifact]:
        """Return ascending ``StoredArtifact`` versions for a filename."""
        sql, params = self._list_artifact_versions_sql_and_params(app_name, user_id, filename, session_id)
        with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            rows = list(driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return [self._decode_artifact_row(r) for r in rows]

    @returns_when_table_missing(list)
    def delete_artifact(
        self, app_name: str, user_id: str, filename: str, session_id: str | None = None
    ) -> list[StoredArtifact]:
        """Delete all stored versions of an artifact and return removed records."""
        delete_sql, delete_params = self._delete_artifact_sql_and_params(app_name, user_id, filename, session_id)
        if self._transactional_artifact_delete:
            select_sql, select_params = self._list_artifact_versions_sql_and_params(
                app_name, user_id, filename, session_id
            )
            with self._config.provide_session(**self._write_session_kwargs_map) as driver:
                self._prepare_driver_sync(driver)
                driver.begin()
                try:
                    rows = list(driver.select(select_sql, *adk_bind_args(select_params, unpack=self._unpack_params)))
                    driver.execute(delete_sql, *adk_bind_args(delete_params, unpack=self._unpack_params))
                    self._commit_sync(driver)
                except BaseException as exc:
                    try:
                        driver.rollback()
                    except Exception as rb_exc:
                        _logger.debug("Sync ADK artifact rollback failed", exc_info=True)
                        exc.add_note(f"rollback failed: {rb_exc!r}")
                    raise
            return [self._decode_artifact_row(r) for r in rows]
        existing = self.list_artifact_versions(app_name, user_id, filename, session_id=session_id)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            driver.execute(delete_sql, *adk_bind_args(delete_params, unpack=self._unpack_params))
            self._commit_sync(driver)
        return existing

    @returns_when_table_missing(0)
    def get_next_version(self, app_name: str, user_id: str, filename: str, session_id: str | None = None) -> int:
        """Return the next sequential artifact version (``MAX(version) + 1`` or ``0``)."""
        sql, params = self._get_next_version_sql_and_params(app_name, user_id, filename, session_id)
        with self._provide_replica_session(primary=True, **self._read_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            val = driver.select_value_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return 0 if val is None else int(val) + 1

    @returns_when_table_missing(list)
    def delete_artifacts_older_than(self, before: datetime, app_name: str | None = None) -> list[StoredArtifact]:
        """Delete artifact rows older than ``before`` and return the removed records."""
        select_sql, delete_sql, params = self._delete_older_than_sqls_and_params(before, app_name)
        with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            self._prepare_driver_sync(driver)
            if self._transactional_artifact_delete:
                driver.begin()
                try:
                    rows = list(driver.select(select_sql, *adk_bind_args(params, unpack=self._unpack_params)))
                    if rows or not self._skip_empty_delete_artifacts_older_than:
                        driver.execute(delete_sql, *adk_bind_args(params, unpack=self._unpack_params))
                    self._commit_sync(driver)
                except BaseException as exc:
                    try:
                        driver.rollback()
                    except Exception as rb_exc:
                        _logger.debug("Sync ADK artifact rollback failed", exc_info=True)
                        exc.add_note(f"rollback failed: {rb_exc!r}")
                    raise
            else:
                rows = list(driver.select(select_sql, *adk_bind_args(params, unpack=self._unpack_params)))
                if rows or not self._skip_empty_delete_artifacts_older_than:
                    driver.execute(delete_sql, *adk_bind_args(params, unpack=self._unpack_params))
                    self._commit_sync(driver)
        return [self._decode_artifact_row(r) for r in rows]


class AdapterAsyncADKArtifactStore(_ADKArtifactStoreCore, _BaseAsyncADKArtifactStore[Any]):
    """Shared asynchronous template-method ADK artifact metadata store."""

    __slots__ = ("_json_deserializer", "_json_serializer")

    def __init__(self, config: Any, *, read_config: Any | None = None) -> None:
        """Initialize the asynchronous ADK artifact store and resolve JSON codecs."""
        super().__init__(config, read_config=read_config)
        self._init_common(config)

    async def create_table(self) -> None:
        """Asynchronously create the ADK artifact metadata table idempotently."""
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute_script(self._build_artifact_table_ddl())
            await self._commit_async(driver)

    async def insert_artifact(self, record: StoredArtifact) -> None:
        """Asynchronously insert or upsert an ADK artifact metadata record."""
        sql, params = self._insert_artifact_sql_and_params(record)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)

    async def insert_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        reference: ArtifactReference,
        *,
        session_id: str | None = None,
        custom_metadata: dict[str, Any] | None = None,
    ) -> None:
        """Asynchronously store a ``vertebra.storage.ArtifactReference`` record."""
        sql, params = self._insert_artifact_ref_sql_and_params(
            app_name, user_id, filename, reference, session_id, custom_metadata
        )
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(sql, *adk_bind_args(params, unpack=self._unpack_params))
            await self._commit_async(driver)

    @returns_when_table_missing_async(None)
    async def get_artifact(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> StoredArtifact | None:
        """Asynchronously fetch an ADK artifact record."""
        sql, params = self._get_artifact_sql_and_params(
            app_name, user_id, filename, session_id, version, include_ref_cols=False
        )
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            row = await driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_artifact_row(row) if row is not None else None

    @returns_when_table_missing_async(None)
    async def get_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> ArtifactReference | None:
        """Asynchronously retrieve stored object metadata as an ``ArtifactReference``."""
        sql, params = self._get_artifact_sql_and_params(
            app_name, user_id, filename, session_id, version, include_ref_cols=True
        )
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            row = await driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_artifact_ref_row(row) if row is not None else None

    @returns_when_table_missing_async(list)
    async def list_artifact_keys(self, app_name: str, user_id: str, session_id: str | None = None) -> list[str]:
        """Asynchronously list distinct artifact filenames."""
        sql, params = self._list_artifact_keys_sql_and_params(app_name, user_id, session_id)
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return [str(self._row_field(r, "filename", 0)) for r in rows]

    @returns_when_table_missing_async(list)
    async def list_artifact_versions(
        self, app_name: str, user_id: str, filename: str, session_id: str | None = None
    ) -> list[StoredArtifact]:
        """Asynchronously list stored ``StoredArtifact`` versions for an artifact."""
        sql, params = self._list_artifact_versions_sql_and_params(app_name, user_id, filename, session_id)
        async with self._provide_replica_session(primary=False, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            rows = list(await driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params)))
        return [self._decode_artifact_row(r) for r in rows]

    @returns_when_table_missing_async(list)
    async def delete_artifact(
        self, app_name: str, user_id: str, filename: str, session_id: str | None = None
    ) -> list[StoredArtifact]:
        """Asynchronously delete all stored versions of an artifact and return removed records."""
        delete_sql, delete_params = self._delete_artifact_sql_and_params(app_name, user_id, filename, session_id)
        if self._transactional_artifact_delete:
            select_sql, select_params = self._list_artifact_versions_sql_and_params(
                app_name, user_id, filename, session_id
            )
            async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
                await self._prepare_driver_async(driver)
                await driver.begin()
                try:
                    rows = list(
                        await driver.select(select_sql, *adk_bind_args(select_params, unpack=self._unpack_params))
                    )
                    await driver.execute(delete_sql, *adk_bind_args(delete_params, unpack=self._unpack_params))
                    await self._commit_async(driver)
                except BaseException as exc:
                    try:
                        await driver.rollback()
                    except Exception as rb_exc:
                        _logger.debug("Async ADK artifact rollback failed", exc_info=True)
                        exc.add_note(f"rollback failed: {rb_exc!r}")
                    raise
            return [self._decode_artifact_row(r) for r in rows]
        existing = await self.list_artifact_versions(app_name, user_id, filename, session_id=session_id)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            await driver.execute(delete_sql, *adk_bind_args(delete_params, unpack=self._unpack_params))
            await self._commit_async(driver)
        return existing

    @returns_when_table_missing_async(0)
    async def get_next_version(self, app_name: str, user_id: str, filename: str, session_id: str | None = None) -> int:
        """Asynchronously compute the next sequential artifact version."""
        sql, params = self._get_next_version_sql_and_params(app_name, user_id, filename, session_id)
        async with self._provide_replica_session(primary=True, **self._read_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            val = await driver.select_value_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return 0 if val is None else int(val) + 1

    @returns_when_table_missing_async(list)
    async def delete_artifacts_older_than(self, before: datetime, app_name: str | None = None) -> list[StoredArtifact]:
        """Asynchronously delete artifact metadata rows older than ``before`` and return removed records."""
        select_sql, delete_sql, params = self._delete_older_than_sqls_and_params(before, app_name)
        async with self._config.provide_session(**self._write_session_kwargs_map) as driver:
            await self._prepare_driver_async(driver)
            if self._transactional_artifact_delete:
                await driver.begin()
                try:
                    rows = list(await driver.select(select_sql, *adk_bind_args(params, unpack=self._unpack_params)))
                    if rows or not self._skip_empty_delete_artifacts_older_than:
                        await driver.execute(delete_sql, *adk_bind_args(params, unpack=self._unpack_params))
                    await self._commit_async(driver)
                except BaseException as exc:
                    try:
                        await driver.rollback()
                    except Exception as rb_exc:
                        _logger.debug("Async ADK artifact rollback failed", exc_info=True)
                        exc.add_note(f"rollback failed: {rb_exc!r}")
                    raise
            else:
                rows = list(await driver.select(select_sql, *adk_bind_args(params, unpack=self._unpack_params)))
                if rows or not self._skip_empty_delete_artifacts_older_than:
                    await driver.execute(delete_sql, *adk_bind_args(params, unpack=self._unpack_params))
                    await self._commit_async(driver)
        return [self._decode_artifact_row(r) for r in rows]


class CloudSyncADKArtifactStore(_CloudADKArtifactStoreCore, AdapterSyncADKArtifactStore):
    """Synchronous cloud ADK artifact store combining SQL metadata and object-storage writes."""

    __slots__ = ("_storage_backend",)

    def __init__(
        self,
        config: Any,
        *,
        storage_backend: Any | None = None,
        read_config: Any | None = None,
    ) -> None:
        """Initialize the synchronous cloud artifact store with optional storage backend."""
        super().__init__(config, read_config=read_config)
        self._storage_backend: Any | None = self._init_storage(config, storage_backend)

    @returns_when_table_missing(0)
    def get_next_version(self, app_name: str, user_id: str, filename: str, session_id: str | None = None) -> int:
        """Compute the next zero-based integer artifact version."""
        sql, params = self._get_next_version_sql_and_params(app_name, user_id, filename, session_id)
        with self._provide_replica_session(primary=True, **self._read_session_kwargs_map) as driver:
            row = driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_next_version_row(row)

    def save_artifact_object(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        data: bytes,
        *,
        session_id: str | None = None,
        mime_type: str = "application/octet-stream",
        custom_metadata: dict[str, Any] | None = None,
    ) -> ArtifactReference:
        """Write binary payload to ``storage_backend``, record SQL metadata, and return ``ArtifactReference``."""
        version = self.get_next_version(app_name, user_id, filename, session_id)
        key = self._object_key(app_name, user_id, filename, session_id, version)
        if self._storage_backend is not None:
            self._storage_backend.write_bytes_sync(key, data)
        record = self._build_cloud_artifact_record(
            app_name, user_id, filename, session_id, version, mime_type, key, custom_metadata
        )
        self.insert_artifact(record)
        return self._stored_artifact_to_ref(record, size=len(data))

    def get_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> ArtifactReference | None:
        """Return a storage-neutral ``ArtifactReference`` for a stored artifact."""
        record = self.get_artifact(app_name, user_id, filename, session_id=session_id, version=version)
        return self._stored_artifact_to_ref(record) if record is not None else None


class CloudAsyncADKArtifactStore(_CloudADKArtifactStoreCore, AdapterAsyncADKArtifactStore):
    """Asynchronous cloud ADK artifact store combining SQL metadata and object-storage writes."""

    __slots__ = ("_storage_backend",)

    def __init__(
        self,
        config: Any,
        *,
        storage_backend: Any | None = None,
        read_config: Any | None = None,
    ) -> None:
        """Initialize the asynchronous cloud artifact store with optional storage backend."""
        super().__init__(config, read_config=read_config)
        self._storage_backend: Any | None = self._init_storage(config, storage_backend)

    @returns_when_table_missing_async(0)
    async def get_next_version(self, app_name: str, user_id: str, filename: str, session_id: str | None = None) -> int:
        """Asynchronously compute the next zero-based integer artifact version."""
        sql, params = self._get_next_version_sql_and_params(app_name, user_id, filename, session_id)
        async with self._provide_replica_session(primary=True, **self._read_session_kwargs_map) as driver:
            row = await driver.select_one_or_none(sql, *adk_bind_args(params, unpack=self._unpack_params))
        return self._decode_next_version_row(row)

    async def save_artifact_object(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        data: bytes,
        *,
        session_id: str | None = None,
        mime_type: str = "application/octet-stream",
        custom_metadata: dict[str, Any] | None = None,
    ) -> ArtifactReference:
        """Asynchronously write binary payload to ``storage_backend`` and record SQL metadata."""
        version = await self.get_next_version(app_name, user_id, filename, session_id)
        key = self._object_key(app_name, user_id, filename, session_id, version)
        if self._storage_backend is not None:
            await self._storage_backend.write_bytes_async(key, data)
        record = self._build_cloud_artifact_record(
            app_name, user_id, filename, session_id, version, mime_type, key, custom_metadata
        )
        await self.insert_artifact(record)
        return self._stored_artifact_to_ref(record, size=len(data))

    async def get_artifact_reference(
        self,
        app_name: str,
        user_id: str,
        filename: str,
        session_id: str | None = None,
        version: int | None = None,
    ) -> ArtifactReference | None:
        """Asynchronously return a storage-neutral ``ArtifactReference`` for a stored artifact."""
        record = await self.get_artifact(app_name, user_id, filename, session_id=session_id, version=version)
        return self._stored_artifact_to_ref(record) if record is not None else None
