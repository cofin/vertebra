"""Synchronous and asynchronous command and query pipelines for MongoDB drivers."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, Protocol, Self

import msgspec
from anyio import CancelScope

if TYPE_CHECKING:
    from vertebra.db.adapters.mongodb.driver import AsyncMongoDBDriver, SyncMongoDBDriver

__all__ = (
    "AsyncMongoDBPipeline",
    "SyncMongoDBPipeline",
)


class _MongoDBDriverProtocol(Protocol):
    """Structural contract for driver lifecycle and eager validation helpers."""

    def _ensure_open(self) -> None: ...

    @staticmethod
    def _validate_collection(collection: str) -> None: ...

    @staticmethod
    def _validate_raw_command(command: object) -> None: ...


class _RunCommandOp(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Queued MongoDB database command operation."""

    command: Mapping[str, Any]
    database: str | None = None


class _RunRawCommandOp(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Queued pre-encoded raw BSON command operation."""

    command: bytes
    database: str | None = None


class _FindOp(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Queued MongoDB find query operation."""

    collection: str
    filter: Mapping[str, Any] | None = None
    database: str | None = None
    projection: Mapping[str, Any] | None = None
    sort: Mapping[str, Any] | None = None
    limit: int | None = None
    skip: int | None = None
    max_time_ms: int | None = None
    batch_size: int | None = None


class _AggregateOp(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Queued MongoDB aggregation pipeline operation."""

    collection: str | None
    pipeline: Sequence[Mapping[str, Any]]
    database: str | None = None
    max_time_ms: int | None = None
    allow_disk_use: bool | None = None
    batch_size: int | None = None


type _QueuedMongoDBOp = _RunCommandOp | _RunRawCommandOp | _FindOp | _AggregateOp


class _MongoDBPipelineBase[DriverT: _MongoDBDriverProtocol]:
    """Shared no-I/O state, eager validation, and operation queueing for MongoDB pipelines."""

    __slots__ = ("_driver", "_failed", "_queue")

    def __init__(self, driver: DriverT) -> None:
        """Initialize a pipeline bound to the given MongoDB driver without performing I/O."""
        self._driver: DriverT = driver
        self._queue: list[_QueuedMongoDBOp] = []
        self._failed: bool = False

    def run_command(
        self,
        command: Mapping[str, Any],
        *,
        database: str | None = None,
    ) -> None:
        """Queue a database command document for sequential pipeline execution."""
        self._driver._ensure_open()
        self._queue.append(_RunCommandOp(command=command, database=database))

    def run_raw_command(
        self,
        command: bytes,
        *,
        database: str | None = None,
    ) -> None:
        """Validate and queue a pre-encoded BSON command document for sequential execution."""
        self._driver._ensure_open()
        self._driver._validate_raw_command(command)
        self._queue.append(_RunRawCommandOp(command=command, database=database))

    def find(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = None,
        *,
        database: str | None = None,
        projection: Mapping[str, Any] | None = None,
        sort: Mapping[str, Any] | None = None,
        limit: int | None = None,
        skip: int | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> None:
        """Validate ``collection`` and queue a ``find`` query materialized via ``fetch_all()``."""
        self._driver._ensure_open()
        self._driver._validate_collection(collection)
        self._queue.append(
            _FindOp(
                collection=collection,
                filter=filter,
                database=database,
                projection=projection,
                sort=sort,
                limit=limit,
                skip=skip,
                max_time_ms=max_time_ms,
                batch_size=batch_size,
            )
        )

    def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        allow_disk_use: bool | None = None,
        batch_size: int | None = None,
    ) -> None:
        """Validate ``collection`` when provided and queue an aggregation materialized via ``fetch_all()``."""
        self._driver._ensure_open()
        if collection is not None:
            self._driver._validate_collection(collection)
        self._queue.append(
            _AggregateOp(
                collection=collection,
                pipeline=pipeline,
                database=database,
                max_time_ms=max_time_ms,
                allow_disk_use=allow_disk_use,
                batch_size=batch_size,
            )
        )


class SyncMongoDBPipeline(_MongoDBPipelineBase["SyncMongoDBDriver"]):
    """Synchronous MongoDB command and query pipeline executing queued operations in order."""

    __slots__ = ()

    _driver: "SyncMongoDBDriver"

    def __enter__(self) -> Self:
        """Enter the synchronous pipeline context without performing I/O."""
        self._driver._ensure_open()
        self._failed = False
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]:
        """Flush queued operations on clean exit, or discard remaining operations on error."""
        _ = (exc, tb)
        if exc_type is not None or self._failed:
            self._queue.clear()
            return False
        if self._queue:
            try:
                self.results()
            except BaseException:
                self._queue.clear()
                raise
        return False

    def results(self) -> list[Any]:
        """Execute all queued operations in FIFO order and return their materialized results."""
        self._driver._ensure_open()
        if self._failed or not self._queue:
            self._queue.clear()
            return []
        ops = list(self._queue)
        self._queue.clear()
        try:
            return [self._execute_op(op) for op in ops]
        except BaseException:
            self._failed = True
            self._queue.clear()
            raise

    def _execute_op(self, op: _QueuedMongoDBOp) -> Any:
        if isinstance(op, _RunCommandOp):
            return self._driver.run_command(op.command, database=op.database)
        if isinstance(op, _RunRawCommandOp):
            return self._driver.run_raw_command(op.command, database=op.database)
        if isinstance(op, _FindOp):
            cursor = self._driver.find(
                op.collection,
                filter=op.filter,
                database=op.database,
                projection=op.projection,
                sort=op.sort,
                limit=op.limit,
                skip=op.skip,
                max_time_ms=op.max_time_ms,
                batch_size=op.batch_size,
            )
            try:
                return cursor.fetch_all()
            finally:
                cursor.close()
        cursor = self._driver.aggregate(
            op.collection,
            op.pipeline,
            database=op.database,
            max_time_ms=op.max_time_ms,
            allow_disk_use=op.allow_disk_use,
            batch_size=op.batch_size,
        )
        try:
            return cursor.fetch_all()
        finally:
            cursor.close()


class AsyncMongoDBPipeline(_MongoDBPipelineBase["AsyncMongoDBDriver"]):
    """Asynchronous MongoDB command and query pipeline executing queued operations in order."""

    __slots__ = ()

    _driver: "AsyncMongoDBDriver"

    async def __aenter__(self) -> Self:
        """Enter the asynchronous pipeline context without performing I/O."""
        self._driver._ensure_open()
        self._failed = False
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]:
        """Flush queued operations on clean exit, or discard remaining operations on error."""
        _ = (exc, tb)
        if exc_type is not None or self._failed:
            self._queue.clear()
            return False
        if self._queue:
            try:
                await self.results()
            except BaseException:
                self._queue.clear()
                raise
        return False

    async def results(self) -> list[Any]:
        """Execute all queued operations asynchronously in FIFO order and return materialized results."""
        self._driver._ensure_open()
        if self._failed or not self._queue:
            self._queue.clear()
            return []
        ops = list(self._queue)
        self._queue.clear()
        try:
            return [await self._execute_op(op) for op in ops]
        except BaseException:
            self._failed = True
            self._queue.clear()
            raise

    async def _execute_op(self, op: _QueuedMongoDBOp) -> Any:
        if isinstance(op, _RunCommandOp):
            return await self._driver.run_command(op.command, database=op.database)
        if isinstance(op, _RunRawCommandOp):
            return await self._driver.run_raw_command(op.command, database=op.database)
        if isinstance(op, _FindOp):
            cursor = await self._driver.find(
                op.collection,
                filter=op.filter,
                database=op.database,
                projection=op.projection,
                sort=op.sort,
                limit=op.limit,
                skip=op.skip,
                max_time_ms=op.max_time_ms,
                batch_size=op.batch_size,
            )
            try:
                return await cursor.fetch_all()
            finally:
                with CancelScope(shield=True):
                    await cursor.aclose()
        cursor = await self._driver.aggregate(
            op.collection,
            op.pipeline,
            database=op.database,
            max_time_ms=op.max_time_ms,
            allow_disk_use=op.allow_disk_use,
            batch_size=op.batch_size,
        )
        try:
            return await cursor.fetch_all()
        finally:
            with CancelScope(shield=True):
                await cursor.aclose()
