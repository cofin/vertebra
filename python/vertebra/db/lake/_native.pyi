"""Type stubs for the vertebra.db.lake._native native extension module."""

from collections.abc import Awaitable, Mapping, Sequence
from typing import Any, final

__version__: str
FREE_THREADED: bool
GIL_USED: bool

__all__ = [
    "FREE_THREADED",
    "GIL_USED",
    "AsyncLakeCatalog",
    "AsyncLakeTable",
    "LakeArrowStream",
    "LakeSnapshot",
    "SyncLakeCatalog",
    "SyncLakeTable",
    "__version__",
    "project_ducklake_to_iceberg",
    "project_iceberg_to_ducklake",
]

@final
class LakeSnapshot:
    """Immutable metadata for a single Iceberg or DuckLake table snapshot."""

    @property
    def snapshot_id(self) -> int: ...
    @property
    def parent_snapshot_id(self) -> int | None: ...
    @property
    def sequence_number(self) -> int: ...
    @property
    def timestamp_ms(self) -> int: ...
    @property
    def manifest_list(self) -> str | None: ...
    @property
    def summary(self) -> dict[str, str]: ...
    def __repr__(self) -> str: ...

@final
class LakeArrowStream:
    """Streaming Arrow result handle exporting Arrow PyCapsules and VTBARROW SHM cursors."""

    @property
    def columns(self) -> list[str]: ...
    def __arrow_c_schema__(self) -> object: ...
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...
    def to_shm_cursor(
        self,
        shm_name_hint: str | None = None,
        inline_threshold_rows: int | None = None,
    ) -> Any: ...

@final
class SyncLakeTable:
    """Synchronous handle to an Iceberg or DuckLake table."""

    @property
    def namespace(self) -> list[str]: ...
    @property
    def name(self) -> str: ...
    @property
    def columns(self) -> list[str]: ...
    def current_snapshot(self) -> LakeSnapshot | None: ...
    def snapshots(self) -> list[LakeSnapshot]: ...
    def scan(
        self,
        columns: Sequence[str] | None = None,
        filter_json: str | None = None,
        snapshot_id: int | None = None,
        as_of_timestamp_ms: int | None = None,
        batch_size: int | None = None,
        limit: int | None = None,
    ) -> LakeArrowStream: ...
    def append(
        self,
        data: Any,
        compression: str | None = None,
        max_row_group_size: int | None = None,
    ) -> LakeSnapshot: ...
    def flush_inlined_data(self) -> LakeSnapshot | None: ...

@final
class AsyncLakeTable:
    """Asynchronous handle to an Iceberg or DuckLake table."""

    @property
    def namespace(self) -> list[str]: ...
    @property
    def name(self) -> str: ...
    @property
    def columns(self) -> list[str]: ...
    def current_snapshot(self) -> LakeSnapshot | None: ...
    def snapshots(self) -> list[LakeSnapshot]: ...
    def scan(
        self,
        columns: Sequence[str] | None = None,
        filter_json: str | None = None,
        snapshot_id: int | None = None,
        as_of_timestamp_ms: int | None = None,
        batch_size: int | None = None,
        limit: int | None = None,
    ) -> Awaitable[LakeArrowStream]: ...
    def append(
        self,
        data: Any,
        compression: str | None = None,
        max_row_group_size: int | None = None,
    ) -> Awaitable[LakeSnapshot]: ...
    def flush_inlined_data(self) -> Awaitable[LakeSnapshot | None]: ...

@final
class SyncLakeCatalog:
    """Synchronous handle to an Iceberg or DuckLake catalog."""

    @staticmethod
    def iceberg_storage(
        warehouse_uri: str,
        storage_options: Mapping[str, str] | None = None,
    ) -> SyncLakeCatalog: ...
    @staticmethod
    def iceberg_rest(
        uri: str,
        warehouse: str | None = None,
        prefix: str | None = None,
        bearer_token: str | None = None,
        oauth2_client_id: str | None = None,
        oauth2_client_secret: str | None = None,
        oauth2_scope: str | None = None,
        oauth2_token_url: str | None = None,
        sigv4_service: str | None = None,
        sigv4_region: str | None = None,
        sigv4_access_key_id: str | None = None,
        sigv4_secret_access_key: str | None = None,
        sigv4_session_token: str | None = None,
        storage_options: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_secs: int | None = None,
    ) -> SyncLakeCatalog: ...
    @staticmethod
    def ducklake(
        sql_bridge: Any,
        dialect: str,
        data_path: str,
        storage_options: Mapping[str, str] | None = None,
        data_inlining_row_limit: int = 0,
    ) -> SyncLakeCatalog: ...
    def list_namespaces(self, parent: Sequence[str] | None = None) -> list[list[str]]: ...
    def create_namespace(
        self,
        namespace: Sequence[str],
        properties: Mapping[str, str] | None = None,
    ) -> None: ...
    def list_tables(self, namespace: Sequence[str]) -> list[tuple[list[str], str]]: ...
    def load_table(self, namespace: Sequence[str], name: str) -> SyncLakeTable: ...
    def create_table(
        self,
        namespace: Sequence[str],
        name: str,
        columns: Sequence[tuple[str, str, bool]],
        partition_fields: Sequence[tuple[int, int, str, str]] | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> SyncLakeTable: ...
    def drop_table(self, namespace: Sequence[str], name: str) -> None: ...
    def close(self) -> None: ...

@final
class AsyncLakeCatalog:
    """Asynchronous handle to an Iceberg or DuckLake catalog."""

    @staticmethod
    def iceberg_storage(
        warehouse_uri: str,
        storage_options: Mapping[str, str] | None = None,
    ) -> AsyncLakeCatalog: ...
    @staticmethod
    def iceberg_rest(
        uri: str,
        warehouse: str | None = None,
        prefix: str | None = None,
        bearer_token: str | None = None,
        oauth2_client_id: str | None = None,
        oauth2_client_secret: str | None = None,
        oauth2_scope: str | None = None,
        oauth2_token_url: str | None = None,
        sigv4_service: str | None = None,
        sigv4_region: str | None = None,
        sigv4_access_key_id: str | None = None,
        sigv4_secret_access_key: str | None = None,
        sigv4_session_token: str | None = None,
        storage_options: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_secs: int | None = None,
    ) -> AsyncLakeCatalog: ...
    @staticmethod
    def ducklake(
        sql_bridge: Any,
        dialect: str,
        data_path: str,
        storage_options: Mapping[str, str] | None = None,
        data_inlining_row_limit: int = 0,
    ) -> AsyncLakeCatalog: ...
    def list_namespaces(self, parent: Sequence[str] | None = None) -> Awaitable[list[list[str]]]: ...
    def create_namespace(
        self,
        namespace: Sequence[str],
        properties: Mapping[str, str] | None = None,
    ) -> Awaitable[None]: ...
    def list_tables(self, namespace: Sequence[str]) -> Awaitable[list[tuple[list[str], str]]]: ...
    def load_table(self, namespace: Sequence[str], name: str) -> Awaitable[AsyncLakeTable]: ...
    def create_table(
        self,
        namespace: Sequence[str],
        name: str,
        columns: Sequence[tuple[str, str, bool]],
        partition_fields: Sequence[tuple[int, int, str, str]] | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> Awaitable[AsyncLakeTable]: ...
    def drop_table(self, namespace: Sequence[str], name: str) -> Awaitable[None]: ...
    def close(self) -> None: ...

def project_iceberg_to_ducklake(
    iceberg_table: SyncLakeTable,
    ducklake_catalog: SyncLakeCatalog,
    target_namespace: Sequence[str],
    target_name: str,
    snapshot_id: int | None = None,
) -> dict[str, Any]: ...
def project_ducklake_to_iceberg(
    ducklake_table: SyncLakeTable,
    iceberg_catalog: SyncLakeCatalog,
    target_namespace: Sequence[str],
    target_name: str,
    snapshot_id: int | None = None,
    flush_inlined: bool = False,
) -> dict[str, Any]: ...
