"""Synchronous and asynchronous native MongoDB drivers powered by vertebra.db.adapters.mongodb._native."""

from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Self, cast, overload

from vertebra._vertebra import DataError, InterfaceError
from vertebra.db.adapters.mongodb.change_stream import (
    AsyncMongoDBChangeStreamSource,
    MongoDBChangeConfig,
    MongoDBCheckpointStore,
    SyncMongoDBChangeStreamSource,
)
from vertebra.db.adapters.mongodb.config import MongoDBConfig
from vertebra.db.adapters.mongodb.core import (
    bson_size,
    build_mongodb_client_kwargs,
    decode_bson,
    encode_bson,
    load_native_mongodb,
    normalize_arrow_schema,
)
from vertebra.db.adapters.mongodb.pipeline import AsyncMongoDBPipeline, SyncMongoDBPipeline
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver._common import MONGODB_DIALECT_TAG, CommonDriverMixin
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from vertebra.db.adapters.mongodb._native import (
        AsyncMongoDBClient,
        AsyncMongoDBCursor,
        AsyncMongoDBRawCursor,
        SyncMongoDBClient,
        SyncMongoDBCursor,
        SyncMongoDBRawCursor,
    )
    from vertebra.db.cdc import ChangeFeed
    from vertebra.db.driver._common import DriverBroker
    from vertebra.storage import SyncObjectStore

__all__ = (
    "AsyncMongoDBDriver",
    "SyncMongoDBDriver",
)


class _MongoDBDriverBase(CommonDriverMixin[MongoDBConfig]):
    """Shared dialect metadata, validation, and BSON codec helpers for MongoDB drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "mongodb"
    dialect_tag: ClassVar[int] = MONGODB_DIALECT_TAG

    def __init__(
        self,
        config: MongoDBConfig | None = None,
        *,
        broker: "DriverBroker | None" = None,
    ) -> None:
        """Initialize shared MongoDB driver state without opening network connections."""
        super().__init__(config if config is not None else MongoDBConfig(), broker=broker)

    def encode_bson(self, document: "Mapping[str, Any]") -> bytes:
        """Encode ``document`` to BSON wire bytes."""
        return encode_bson(document)

    def decode_bson(self, data: bytes) -> dict[str, Any]:
        """Decode BSON ``data`` bytes using this driver's configured decoding flags."""
        return decode_bson(
            data,
            preserve_int_types=self.config.preserve_int_types,
            preserve_binary=self.config.preserve_binary,
            uuid_representation=self.config.uuid_representation,
        )

    def bson_size(self, document: "Mapping[str, Any]") -> int:
        """Compute the exact BSON wire byte length of ``document``."""
        return bson_size(document)

    def _ensure_open(self) -> None:
        """Raise ``InterfaceError`` if this driver has already been closed."""
        if self._closed:
            msg = "MongoDB driver is closed"
            raise InterfaceError(msg)

    @staticmethod
    def _validate_collection(collection: str) -> None:
        """Validate that a collection name is a non-empty string."""
        if not collection or not collection.strip():
            msg = "MongoDB collection name must be non-empty"
            raise ImproperConfigurationError(msg)

    @staticmethod
    def _validate_raw_command(command: object) -> None:
        """Validate the outer BSON document frame header and terminator of ``command``."""
        if not isinstance(command, (bytes, bytearray, memoryview)):
            msg = f"Raw MongoDB command must be bytes, got {type(command).__name__!r}"
            raise DataError(msg)
        with memoryview(command) as raw_view:
            cast_view: memoryview | None = None
            try:
                if raw_view.format == "B" and raw_view.ndim == 1:
                    view = raw_view
                else:
                    try:
                        cast_view = raw_view.cast("B")
                    except TypeError as exc:
                        msg = f"Malformed raw BSON command buffer: {exc}"
                        raise DataError(msg) from exc
                    view = cast_view
                length = view.nbytes
                if length < _MIN_BSON_DOC_SIZE or length > _MAX_BSON_DOC_SIZE:
                    msg = f"Malformed raw BSON command length: {length} bytes"
                    raise DataError(msg)
                declared = int.from_bytes(view[:4], "little", signed=True)
                if declared != length or view[-1] != 0:
                    msg = f"Malformed raw BSON command frame (declared={declared}, actual={length})"
                    raise DataError(msg)
            finally:
                if cast_view is not None:
                    cast_view.release()


_MIN_BSON_DOC_SIZE: Final[int] = 5
_MAX_BSON_DOC_SIZE: Final[int] = 16 * 1024 * 1024


class SyncMongoDBDriver(_MongoDBDriverBase):
    """Synchronous non-SQL MongoDB document and command driver backed by ``vertebra.db.adapters.mongodb._native``."""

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

    def pipeline(self) -> SyncMongoDBPipeline:
        """Create a synchronous command and query pipeline bound to this driver."""
        self._ensure_open()
        return SyncMongoDBPipeline(self)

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

    def open_change_stream(
        self,
        config: MongoDBChangeConfig | None = None,
        checkpoint_store: MongoDBCheckpointStore | None = None,
        *,
        feed: "ChangeFeed | None" = None,
        store: "SyncObjectStore | None" = None,
    ) -> SyncMongoDBChangeStreamSource:
        """Create a ``SyncMongoDBChangeStreamSource`` backed by this driver."""
        self._ensure_open()
        return SyncMongoDBChangeStreamSource(
            self,
            config,
            checkpoint_store,
            feed=feed,
            store=store,
        )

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


class AsyncMongoDBDriver(_MongoDBDriverBase):
    """Asynchronous non-SQL MongoDB document and command driver backed by ``vertebra.db.adapters.mongodb._native``."""

    __slots__ = ("_client",)

    def __init__(
        self,
        config: "MongoDBConfig | None" = None,
        *,
        broker: "DriverBroker | None" = None,
    ) -> None:
        """Initialize a lazy asynchronous MongoDB driver without opening a connection."""
        super().__init__(config, broker=broker)
        self._client: AsyncMongoDBClient | None = None

    @property
    def closed(self) -> bool:
        """Return ``True`` when the driver or its native client has been closed."""
        return self._closed or (self._client is not None and self._client.closed)

    def pipeline(self) -> AsyncMongoDBPipeline:
        """Create an asynchronous command and query pipeline bound to this driver."""
        self._ensure_open()
        return AsyncMongoDBPipeline(self)

    async def ping(self, *, database: str | None = None) -> bool:
        """Send an asynchronous ``ping`` command to verify server reachability."""
        client = self._ensure_client()
        return await client.ping(database=database)

    async def run_command(
        self,
        command: "Mapping[str, Any]",
        *,
        database: str | None = None,
    ) -> dict[str, Any]:
        """Run a database command document asynchronously and return the decoded response."""
        client = self._ensure_client()
        return await client.run_command(command, database=database)

    async def run_raw_command(
        self,
        command: bytes,
        *,
        database: str | None = None,
    ) -> bytes:
        """Run a pre-encoded BSON command document asynchronously and return raw response bytes."""
        self._ensure_open()
        self._validate_raw_command(command)
        client = self._ensure_client()
        return await client.run_raw_command(command, database=database)

    @overload
    async def run_cursor_command(
        self,
        command: "Mapping[str, Any]",
        *,
        database: str | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> "AsyncMongoDBCursor": ...

    @overload
    async def run_cursor_command(
        self,
        command: "Mapping[str, Any]",
        *,
        database: str | None = ...,
        batch_size: int | None = ...,
        raw: Literal[True],
    ) -> "AsyncMongoDBRawCursor": ...

    async def run_cursor_command(
        self,
        command: "Mapping[str, Any]",
        *,
        database: str | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> "AsyncMongoDBCursor | AsyncMongoDBRawCursor":
        """Run a cursor-producing command and return a typed or raw asynchronous cursor."""
        client = self._ensure_client()
        if raw:
            return await client.run_cursor_command(command, database=database, batch_size=batch_size, raw=True)
        return await client.run_cursor_command(command, database=database, batch_size=batch_size, raw=False)

    @overload
    async def find(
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
    ) -> "AsyncMongoDBCursor": ...

    @overload
    async def find(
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
    ) -> "AsyncMongoDBRawCursor": ...

    async def find(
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
    ) -> "AsyncMongoDBCursor | AsyncMongoDBRawCursor":
        """Query documents in ``collection`` and return a typed or raw asynchronous cursor."""
        self._ensure_open()
        self._validate_collection(collection)
        client = self._ensure_client()
        if raw:
            return await client.find(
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
        return await client.find(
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
    async def aggregate(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> "AsyncMongoDBCursor": ...

    @overload
    async def aggregate(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
        raw: Literal[True],
    ) -> "AsyncMongoDBRawCursor": ...

    async def aggregate(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        allow_disk_use: bool | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> "AsyncMongoDBCursor | AsyncMongoDBRawCursor":
        """Run an asynchronous aggregation pipeline on ``collection`` (or the database when ``None``)."""
        self._ensure_open()
        if collection is not None:
            self._validate_collection(collection)
        client = self._ensure_client()
        if raw:
            return await client.aggregate(
                collection,
                pipeline,
                database=database,
                max_time_ms=max_time_ms,
                allow_disk_use=allow_disk_use,
                batch_size=batch_size,
                raw=True,
            )
        return await client.aggregate(
            collection,
            pipeline,
            database=database,
            max_time_ms=max_time_ms,
            allow_disk_use=allow_disk_use,
            batch_size=batch_size,
            raw=False,
        )

    async def find_arrow(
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
        """Stream matching documents asynchronously into a shared-memory ``ArrowCursor``."""
        self._ensure_open()
        self._validate_collection(collection)
        normalized_schema = normalize_arrow_schema(schema)
        client = self._ensure_client()
        return ArrowCursor(
            await client.find_arrow(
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

    async def aggregate_arrow(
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
        """Stream aggregation results asynchronously into a shared-memory ``ArrowCursor``."""
        self._ensure_open()
        if collection is not None:
            self._validate_collection(collection)
        normalized_schema = normalize_arrow_schema(schema)
        client = self._ensure_client()
        return ArrowCursor(
            await client.aggregate_arrow(
                collection,
                pipeline,
                database=database,
                schema=normalized_schema,
                max_time_ms=max_time_ms,
                allow_disk_use=allow_disk_use,
                batch_size=batch_size,
            )
        )

    async def list_databases(
        self,
        filter: "Mapping[str, Any] | None" = None,
        *,
        name_only: bool | None = None,
    ) -> list[dict[str, Any]]:
        """List databases visible to the connected server asynchronously."""
        client = self._ensure_client()
        return await client.list_databases(filter=filter, name_only=name_only)

    async def list_collections(
        self,
        *,
        database: str | None = None,
        filter: "Mapping[str, Any] | None" = None,
        name_only: bool | None = None,
        batch_size: int | None = None,
    ) -> list[dict[str, Any]]:
        """List collection specifications in ``database`` asynchronously."""
        client = self._ensure_client()
        return await client.list_collections(
            database=database,
            filter=filter,
            name_only=name_only,
            batch_size=batch_size,
        )

    async def list_collection_names(
        self,
        *,
        database: str | None = None,
        filter: "Mapping[str, Any] | None" = None,
    ) -> list[str]:
        """List collection names in ``database`` asynchronously."""
        client = self._ensure_client()
        return await client.list_collection_names(database=database, filter=filter)

    def open_change_stream(
        self,
        config: MongoDBChangeConfig | None = None,
        checkpoint_store: MongoDBCheckpointStore | None = None,
        *,
        feed: "ChangeFeed | None" = None,
        store: "SyncObjectStore | None" = None,
    ) -> AsyncMongoDBChangeStreamSource:
        """Create an ``AsyncMongoDBChangeStreamSource`` backed by this driver."""
        self._ensure_open()
        return AsyncMongoDBChangeStreamSource(
            self,
            config,
            checkpoint_store,
            feed=feed,
            store=store,
        )

    async def close(self) -> None:
        """Close the native client if open and mark this driver closed (idempotent)."""
        self._closed = True
        client = self._client
        self._client = None
        if client is not None:
            await client.close()

    async def aclose(self) -> None:
        """Close the driver asynchronously (delegates to ``close()``)."""
        await self.close()

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context manager."""
        self._ensure_open()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]:
        """Close the driver when exiting the async context manager without suppressing exceptions."""
        _ = (exc_type, exc, tb)
        await self.close()
        return False

    def _ensure_client(self) -> "AsyncMongoDBClient":
        """Lazily construct and return the native ``AsyncMongoDBClient``."""
        self._ensure_open()
        if self._client is None:
            native = load_native_mongodb()
            kwargs = build_mongodb_client_kwargs(self.config)
            self._client = cast("AsyncMongoDBClient", native.AsyncMongoDBClient(**kwargs))
        return self._client
