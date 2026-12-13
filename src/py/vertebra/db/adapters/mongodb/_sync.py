"""Synchronous native MongoDB driver powered by vertebra._mongodb."""

from typing import TYPE_CHECKING, Any, Literal, Self, cast, overload

from vertebra.db.adapters.mongodb._base import _MongoDBDriverBase
from vertebra.db.adapters.mongodb.core import (
    build_mongodb_client_kwargs,
    load_native_mongodb,
    normalize_arrow_schema,
)
from vertebra.db.arrow import ArrowCursor

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from vertebra._mongodb import SyncMongoDBClient, SyncMongoDBCursor, SyncMongoDBRawCursor
    from vertebra.db.adapters.mongodb.config import MongoDBConfig
    from vertebra.db.driver._common import DriverBroker

__all__ = ("SyncMongoDBDriver",)


class SyncMongoDBDriver(_MongoDBDriverBase):
    """Synchronous non-SQL MongoDB document and command driver backed by ``vertebra._mongodb``."""

    __slots__ = ("_client",)

    def __init__(
        self,
        config: "MongoDBConfig | None" = None,
        *,
        broker: "DriverBroker | None" = None,
    ) -> None:
        """Initialize a lazy synchronous MongoDB driver without opening a connection."""
        super().__init__(config, broker=broker)
        self._client: SyncMongoDBClient | None = None

    @property
    def closed(self) -> bool:
        """Return ``True`` when the driver or its native client has been closed."""
        return self._closed or (self._client is not None and self._client.closed)

    def ping(self, *, database: str | None = None) -> bool:
        """Send a ``ping`` command to verify server reachability."""
        client = self._ensure_client()
        return client.ping(database=database)

    def run_command(
        self,
        command: "Mapping[str, Any]",
        *,
        database: str | None = None,
    ) -> dict[str, Any]:
        """Run a database command document and return the decoded response."""
        client = self._ensure_client()
        return client.run_command(command, database=database)

    def run_raw_command(
        self,
        command: bytes,
        *,
        database: str | None = None,
    ) -> bytes:
        """Run a pre-encoded BSON command document and return raw response bytes."""
        self._ensure_open()
        self._validate_raw_command(command)
        client = self._ensure_client()
        return client.run_raw_command(command, database=database)

    @overload
    def run_cursor_command(
        self,
        command: "Mapping[str, Any]",
        *,
        database: str | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> "SyncMongoDBCursor": ...

    @overload
    def run_cursor_command(
        self,
        command: "Mapping[str, Any]",
        *,
        database: str | None = ...,
        batch_size: int | None = ...,
        raw: Literal[True],
    ) -> "SyncMongoDBRawCursor": ...

    def run_cursor_command(
        self,
        command: "Mapping[str, Any]",
        *,
        database: str | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> "SyncMongoDBCursor | SyncMongoDBRawCursor":
        """Run a cursor-producing command and return a typed or raw synchronous cursor."""
        client = self._ensure_client()
        if raw:
            return client.run_cursor_command(command, database=database, batch_size=batch_size, raw=True)
        return client.run_cursor_command(command, database=database, batch_size=batch_size, raw=False)

    @overload
    def find(
        self,
        collection: str,
        filter: "Mapping[str, Any] | None" = ...,
        *,
        database: str | None = ...,
        projection: "Mapping[str, Any] | None" = ...,
        sort: "Mapping[str, Any] | None" = ...,
        limit: int | None = ...,
        skip: int | None = ...,
        max_time_ms: int | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> "SyncMongoDBCursor": ...

    @overload
    def find(
        self,
        collection: str,
        filter: "Mapping[str, Any] | None" = ...,
        *,
        database: str | None = ...,
        projection: "Mapping[str, Any] | None" = ...,
        sort: "Mapping[str, Any] | None" = ...,
        limit: int | None = ...,
        skip: int | None = ...,
        max_time_ms: int | None = ...,
        batch_size: int | None = ...,
        raw: Literal[True],
    ) -> "SyncMongoDBRawCursor": ...

    def find(
        self,
        collection: str,
        filter: "Mapping[str, Any] | None" = None,
        *,
        database: str | None = None,
        projection: "Mapping[str, Any] | None" = None,
        sort: "Mapping[str, Any] | None" = None,
        limit: int | None = None,
        skip: int | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> "SyncMongoDBCursor | SyncMongoDBRawCursor":
        """Query documents in ``collection`` and return a typed or raw synchronous cursor."""
        self._ensure_open()
        self._validate_collection(collection)
        client = self._ensure_client()
        if raw:
            return client.find(
                collection,
                filter=filter,
                database=database,
                projection=projection,
                sort=sort,
                limit=limit,
                skip=skip,
                max_time_ms=max_time_ms,
                batch_size=batch_size,
                raw=True,
            )
        return client.find(
            collection,
            filter=filter,
            database=database,
            projection=projection,
            sort=sort,
            limit=limit,
            skip=skip,
            max_time_ms=max_time_ms,
            batch_size=batch_size,
            raw=False,
        )

    @overload
    def aggregate(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> "SyncMongoDBCursor": ...

    @overload
    def aggregate(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
        raw: Literal[True],
    ) -> "SyncMongoDBRawCursor": ...

    def aggregate(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        allow_disk_use: bool | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> "SyncMongoDBCursor | SyncMongoDBRawCursor":
        """Run an aggregation pipeline on ``collection`` (or the database when ``None``)."""
        self._ensure_open()
        if collection is not None:
            self._validate_collection(collection)
        client = self._ensure_client()
        if raw:
            return client.aggregate(
                collection,
                pipeline,
                database=database,
                max_time_ms=max_time_ms,
                allow_disk_use=allow_disk_use,
                batch_size=batch_size,
                raw=True,
            )
        return client.aggregate(
            collection,
            pipeline,
            database=database,
            max_time_ms=max_time_ms,
            allow_disk_use=allow_disk_use,
            batch_size=batch_size,
            raw=False,
        )

    def find_arrow(
        self,
        collection: str,
        filter: "Mapping[str, Any] | None" = None,
        *,
        database: str | None = None,
        projection: "Mapping[str, Any] | None" = None,
        schema: "Mapping[str, str] | Sequence[tuple[str, str]] | None" = None,
        sort: "Mapping[str, Any] | None" = None,
        limit: int | None = None,
        skip: int | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> ArrowCursor:
        """Stream matching documents directly into a shared-memory ``ArrowCursor``."""
        self._ensure_open()
        self._validate_collection(collection)
        normalized_schema = normalize_arrow_schema(schema)
        client = self._ensure_client()
        return ArrowCursor(
            client.find_arrow(
                collection,
                filter=filter,
                database=database,
                projection=projection,
                schema=normalized_schema,
                sort=sort,
                limit=limit,
                skip=skip,
                max_time_ms=max_time_ms,
                batch_size=batch_size,
            )
        )

    def aggregate_arrow(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = None,
        schema: "Mapping[str, str] | Sequence[tuple[str, str]] | None" = None,
        max_time_ms: int | None = None,
        allow_disk_use: bool | None = None,
        batch_size: int | None = None,
    ) -> ArrowCursor:
        """Stream aggregation results directly into a shared-memory ``ArrowCursor``."""
        self._ensure_open()
        if collection is not None:
            self._validate_collection(collection)
        normalized_schema = normalize_arrow_schema(schema)
        client = self._ensure_client()
        return ArrowCursor(
            client.aggregate_arrow(
                collection,
                pipeline,
                database=database,
                schema=normalized_schema,
                max_time_ms=max_time_ms,
                allow_disk_use=allow_disk_use,
                batch_size=batch_size,
            )
        )

    def list_databases(
        self,
        filter: "Mapping[str, Any] | None" = None,
        *,
        name_only: bool | None = None,
    ) -> list[dict[str, Any]]:
        """List databases visible to the connected server."""
        client = self._ensure_client()
        return client.list_databases(filter=filter, name_only=name_only)

    def list_collections(
        self,
        *,
        database: str | None = None,
        filter: "Mapping[str, Any] | None" = None,
        name_only: bool | None = None,
        batch_size: int | None = None,
    ) -> list[dict[str, Any]]:
        """List collection specifications in ``database``."""
        client = self._ensure_client()
        return client.list_collections(
            database=database,
            filter=filter,
            name_only=name_only,
            batch_size=batch_size,
        )

    def list_collection_names(
        self,
        *,
        database: str | None = None,
        filter: "Mapping[str, Any] | None" = None,
    ) -> list[str]:
        """List collection names in ``database``."""
        client = self._ensure_client()
        return client.list_collection_names(database=database, filter=filter)

    def close(self) -> None:
        """Close the native client if open and mark this driver closed (idempotent)."""
        self._closed = True
        client = self._client
        self._client = None
        if client is not None:
            client.close()

    def __enter__(self) -> Self:
        """Enter the synchronous context manager."""
        self._ensure_open()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]:
        """Close the driver when exiting the context manager without suppressing exceptions."""
        _ = (exc_type, exc, tb)
        self.close()
        return False

    def _ensure_client(self) -> "SyncMongoDBClient":
        """Lazily construct and return the native ``SyncMongoDBClient``."""
        self._ensure_open()
        if self._client is None:
            native = load_native_mongodb()
            kwargs = build_mongodb_client_kwargs(self.config)
            self._client = cast("SyncMongoDBClient", native.SyncMongoDBClient(**kwargs))
        return self._client
