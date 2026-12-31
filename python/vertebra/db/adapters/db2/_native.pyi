"""Type stubs for the optional ``vertebra.db.adapters.db2._native`` Rust extension."""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import TracebackType
from typing import Any, Literal, final, overload

from vertebra._vertebra import ArrowCursor, RawJsonResponse, RawMsgPackResponse

__version__: str
FREE_THREADED: bool
GIL_USED: bool

__all__ = [
    "FREE_THREADED",
    "GIL_USED",
    "AsyncDB2ArrowStream",
    "AsyncDB2Client",
    "AsyncDB2Cursor",
    "AsyncDB2LobReader",
    "AsyncDB2Pool",
    "SyncDB2ArrowStream",
    "SyncDB2Client",
    "SyncDB2Cursor",
    "SyncDB2LobReader",
    "SyncDB2Pool",
    "__version__",
    "broker_engine_capsule",
]

def broker_engine_capsule() -> object: ...

@final
class SyncDB2LobReader:
    @property
    def is_binary(self) -> bool: ...
    @property
    def total_length(self) -> int | None: ...
    @property
    def closed(self) -> bool: ...
    def read(self, size: int | None = None) -> bytes: ...
    def close(self) -> None: ...
    def __iter__(self) -> SyncDB2LobReader: ...
    def __next__(self) -> bytes: ...
    def __enter__(self) -> SyncDB2LobReader: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> bool: ...

@final
class AsyncDB2LobReader:
    @property
    def is_binary(self) -> bool: ...
    @property
    def total_length(self) -> int | None: ...
    @property
    def closed(self) -> bool: ...
    def read(self, size: int | None = None) -> Awaitable[bytes]: ...
    def close(self) -> Awaitable[None]: ...
    def __aiter__(self) -> AsyncDB2LobReader: ...
    def __anext__(self) -> Awaitable[bytes]: ...
    def __aenter__(self) -> Awaitable[AsyncDB2LobReader]: ...
    def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> Awaitable[bool]: ...

@final
class SyncDB2ArrowStream:
    @property
    def closed(self) -> bool: ...
    def close(self) -> None: ...
    def __iter__(self) -> SyncDB2ArrowStream: ...
    def __next__(self) -> ArrowCursor: ...
    def __enter__(self) -> SyncDB2ArrowStream: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> bool: ...

@final
class AsyncDB2ArrowStream:
    @property
    def closed(self) -> bool: ...
    def close(self) -> Awaitable[None]: ...
    def __aiter__(self) -> AsyncDB2ArrowStream: ...
    def __anext__(self) -> Awaitable[ArrowCursor]: ...
    def __aenter__(self) -> Awaitable[AsyncDB2ArrowStream]: ...
    def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> Awaitable[bool]: ...

@final
class SyncDB2Cursor:
    arraysize: int
    @property
    def description(
        self,
    ) -> tuple[tuple[str, str | None, int | None, None, int | None, int | None, bool], ...] | None: ...
    @property
    def rowcount(self) -> int: ...
    @property
    def lastrowid(self) -> Any: ...
    @property
    def closed(self) -> bool: ...
    def execute(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None) -> SyncDB2Cursor: ...
    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> SyncDB2Cursor: ...
    def fetchone(self) -> tuple[Any, ...] | None: ...
    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]: ...
    def fetchall(self) -> list[tuple[Any, ...]]: ...
    def close(self) -> None: ...
    def __enter__(self) -> SyncDB2Cursor: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> bool: ...
    def __iter__(self) -> SyncDB2Cursor: ...
    def __next__(self) -> tuple[Any, ...]: ...

@final
class AsyncDB2Cursor:
    arraysize: int
    @property
    def description(
        self,
    ) -> tuple[tuple[str, str | None, int | None, None, int | None, int | None, bool], ...] | None: ...
    @property
    def rowcount(self) -> int: ...
    @property
    def lastrowid(self) -> Any: ...
    @property
    def closed(self) -> bool: ...
    def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[AsyncDB2Cursor]: ...
    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> Awaitable[AsyncDB2Cursor]: ...
    def fetchone(self) -> Awaitable[tuple[Any, ...] | None]: ...
    def fetchmany(self, size: int | None = None) -> Awaitable[list[tuple[Any, ...]]]: ...
    def fetchall(self) -> Awaitable[list[tuple[Any, ...]]]: ...
    def close(self) -> Awaitable[None]: ...
    def __aenter__(self) -> Awaitable[AsyncDB2Cursor]: ...
    def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> Awaitable[bool]: ...

@final
class SyncDB2Client:
    def __new__(
        cls,
        dsn: str | None = None,
        *,
        host: str | None = None,
        port: int | None = None,
        database: str | None = None,
        user: str | None = None,
        password: str | None = None,
        application_name: str | None = None,
        current_schema: str | None = None,
        security: str | None = None,
        secmec: str | None = None,
        tls_enabled: bool | None = None,
        tls_profile: str | None = None,
        trust_server_certificate: bool | None = None,
        ca_pem: bytes | bytearray | None = None,
        server_name: str | None = None,
        krb_token: bytes | bytearray | None = None,
        krb_principal: str | None = None,
        token_provider: Callable[[], bytes] | None = None,
        connect_timeout_ms: int | None = None,
        query_timeout_ms: int | None = None,
        pool_min_size: int | None = None,
        pool_max_size: int | None = None,
        statement_cache_capacity: int | None = None,
        fetch_batch_size: int | None = None,
        lob_chunk_size: int | None = None,
        enable_lowercase_column_names: bool | None = None,
    ) -> SyncDB2Client: ...
    @property
    def dsn(self) -> str: ...
    @property
    def host(self) -> str: ...
    @property
    def port(self) -> int: ...
    @property
    def database(self) -> str: ...
    @property
    def application_name(self) -> str: ...
    @property
    def security(self) -> str: ...
    @property
    def tls_enabled(self) -> bool: ...
    @property
    def tls_profile(self) -> str: ...
    @property
    def in_transaction(self) -> bool: ...
    @property
    def closed(self) -> bool: ...
    @property
    def cancel_supported(self) -> bool: ...
    @property
    def enable_lowercase_column_names(self) -> bool: ...
    def __repr__(self) -> str: ...
    def connect(self) -> None: ...
    def ping(self) -> bool: ...
    def close(self) -> None: ...
    def attach_lease(self, release: Callable[[], None]) -> None: ...
    def release_lease(self) -> None: ...
    def cancel(self) -> None: ...
    def cursor(self, *, lazy_begin: bool = False) -> SyncDB2Cursor: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[False] = False,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[True],
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...
    def fetch_json_bytes(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse: ...
    def fetch_msgpack_bytes(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawMsgPackResponse: ...
    def fetch_raw_json_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse | None: ...
    def fetch_dicts(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]: ...
    def fetch_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any: ...
    def execute_dml(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> tuple[int, Any]: ...
    def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> int: ...
    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> int: ...
    def begin(self, isolation_level: str | None = None) -> None: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def savepoint(self, name: str) -> None: ...
    def rollback_to_savepoint(self, name: str) -> None: ...
    def release_savepoint(self, name: str) -> None: ...
    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = 0,
    ) -> ArrowCursor: ...
    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        batch_size: int = 1024,
    ) -> SyncDB2ArrowStream: ...
    def stream_lob(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        column_index: int = 0,
    ) -> SyncDB2LobReader: ...
    def lease_stats(self) -> dict[str, int]: ...
    def statement_cache_stats(self) -> dict[str, int] | None: ...
    def __enter__(self) -> SyncDB2Client: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> bool: ...

@final
class AsyncDB2Client:
    def __new__(
        cls,
        dsn: str | None = None,
        *,
        host: str | None = None,
        port: int | None = None,
        database: str | None = None,
        user: str | None = None,
        password: str | None = None,
        application_name: str | None = None,
        current_schema: str | None = None,
        security: str | None = None,
        secmec: str | None = None,
        tls_enabled: bool | None = None,
        tls_profile: str | None = None,
        trust_server_certificate: bool | None = None,
        ca_pem: bytes | bytearray | None = None,
        server_name: str | None = None,
        krb_token: bytes | bytearray | None = None,
        krb_principal: str | None = None,
        token_provider: Callable[[], bytes] | None = None,
        connect_timeout_ms: int | None = None,
        query_timeout_ms: int | None = None,
        pool_min_size: int | None = None,
        pool_max_size: int | None = None,
        statement_cache_capacity: int | None = None,
        fetch_batch_size: int | None = None,
        lob_chunk_size: int | None = None,
        enable_lowercase_column_names: bool | None = None,
    ) -> AsyncDB2Client: ...
    @property
    def dsn(self) -> str: ...
    @property
    def host(self) -> str: ...
    @property
    def port(self) -> int: ...
    @property
    def database(self) -> str: ...
    @property
    def application_name(self) -> str: ...
    @property
    def security(self) -> str: ...
    @property
    def tls_enabled(self) -> bool: ...
    @property
    def tls_profile(self) -> str: ...
    @property
    def in_transaction(self) -> bool: ...
    @property
    def closed(self) -> bool: ...
    @property
    def cancel_supported(self) -> bool: ...
    @property
    def enable_lowercase_column_names(self) -> bool: ...
    def __repr__(self) -> str: ...
    def connect(self) -> Awaitable[None]: ...
    def ping(self) -> Awaitable[bool]: ...
    def close(self) -> Awaitable[None]: ...
    def attach_lease(self, release: Callable[[], None]) -> None: ...
    def release_lease(self) -> None: ...
    def cancel(self) -> None: ...
    def cursor(self, *, lazy_begin: bool = False) -> AsyncDB2Cursor: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[False] = False,
    ) -> Awaitable[tuple[list[tuple[Any, ...]], tuple[str, ...]]]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[True],
    ) -> Awaitable[tuple[list[tuple[Any, ...]], list[str]]]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
    ) -> Awaitable[tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]]: ...
    def fetch_json_bytes(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> Awaitable[RawJsonResponse]: ...
    def fetch_msgpack_bytes(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> Awaitable[RawMsgPackResponse]: ...
    def fetch_raw_json_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> Awaitable[RawJsonResponse | None]: ...
    def fetch_dicts(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[list[dict[str, Any]]]: ...
    def fetch_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[Any]: ...
    def execute_dml(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[tuple[int, Any]]: ...
    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[int]: ...
    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> Awaitable[int]: ...
    def begin(self, isolation_level: str | None = None) -> Awaitable[None]: ...
    def commit(self) -> Awaitable[None]: ...
    def rollback(self) -> Awaitable[None]: ...
    def savepoint(self, name: str) -> Awaitable[None]: ...
    def rollback_to_savepoint(self, name: str) -> Awaitable[None]: ...
    def release_savepoint(self, name: str) -> Awaitable[None]: ...
    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = 0,
    ) -> Awaitable[ArrowCursor]: ...
    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        batch_size: int = 1024,
    ) -> Awaitable[AsyncDB2ArrowStream]: ...
    def stream_lob(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        column_index: int = 0,
    ) -> Awaitable[AsyncDB2LobReader]: ...
    def lease_stats(self) -> dict[str, int]: ...
    def statement_cache_stats(self) -> dict[str, int] | None: ...
    def __aenter__(self) -> Awaitable[AsyncDB2Client]: ...
    def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> Awaitable[bool]: ...

@final
class SyncDB2Pool:
    def __new__(
        cls,
        dsn: str | None = None,
        *,
        host: str | None = None,
        port: int | None = None,
        database: str | None = None,
        user: str | None = None,
        password: str | None = None,
        application_name: str | None = None,
        current_schema: str | None = None,
        security: str | None = None,
        secmec: str | None = None,
        tls_enabled: bool | None = None,
        tls_profile: str | None = None,
        trust_server_certificate: bool | None = None,
        ca_pem: bytes | bytearray | None = None,
        server_name: str | None = None,
        krb_token: bytes | bytearray | None = None,
        krb_principal: str | None = None,
        token_provider: Callable[[], bytes] | None = None,
        connect_timeout_ms: int | None = None,
        query_timeout_ms: int | None = None,
        pool_min_size: int | None = None,
        pool_max_size: int | None = None,
        statement_cache_capacity: int | None = None,
        fetch_batch_size: int | None = None,
        lob_chunk_size: int | None = None,
        enable_lowercase_column_names: bool | None = None,
    ) -> SyncDB2Pool: ...
    @property
    def min_size(self) -> int: ...
    @property
    def max_size(self) -> int: ...
    @property
    def size(self) -> int: ...
    @property
    def idle_size(self) -> int: ...
    @property
    def borrowed_size(self) -> int: ...
    @property
    def closed(self) -> bool: ...
    def acquire(self) -> SyncDB2Client: ...
    def release(self, client: SyncDB2Client) -> None: ...
    def close(self) -> None: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[False] = False,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[True],
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...
    def fetch_json_bytes(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse: ...
    def fetch_msgpack_bytes(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawMsgPackResponse: ...
    def fetch_raw_json_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse | None: ...
    def fetch_dicts(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]: ...
    def fetch_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any: ...
    def execute_dml(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> tuple[int, Any]: ...
    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = 0,
    ) -> ArrowCursor: ...
    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        batch_size: int = 1024,
    ) -> SyncDB2ArrowStream: ...
    def __enter__(self) -> SyncDB2Pool: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> bool: ...

@final
class AsyncDB2Pool:
    def __new__(
        cls,
        dsn: str | None = None,
        *,
        host: str | None = None,
        port: int | None = None,
        database: str | None = None,
        user: str | None = None,
        password: str | None = None,
        application_name: str | None = None,
        current_schema: str | None = None,
        security: str | None = None,
        secmec: str | None = None,
        tls_enabled: bool | None = None,
        tls_profile: str | None = None,
        trust_server_certificate: bool | None = None,
        ca_pem: bytes | bytearray | None = None,
        server_name: str | None = None,
        krb_token: bytes | bytearray | None = None,
        krb_principal: str | None = None,
        token_provider: Callable[[], bytes] | None = None,
        connect_timeout_ms: int | None = None,
        query_timeout_ms: int | None = None,
        pool_min_size: int | None = None,
        pool_max_size: int | None = None,
        statement_cache_capacity: int | None = None,
        fetch_batch_size: int | None = None,
        lob_chunk_size: int | None = None,
        enable_lowercase_column_names: bool | None = None,
    ) -> AsyncDB2Pool: ...
    @property
    def min_size(self) -> int: ...
    @property
    def max_size(self) -> int: ...
    @property
    def size(self) -> int: ...
    @property
    def idle_size(self) -> int: ...
    @property
    def borrowed_size(self) -> int: ...
    @property
    def closed(self) -> bool: ...
    def acquire(self) -> Awaitable[AsyncDB2Client]: ...
    def release(self, client: AsyncDB2Client) -> Awaitable[None]: ...
    def close(self) -> Awaitable[None]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[False] = False,
    ) -> Awaitable[tuple[list[tuple[Any, ...]], tuple[str, ...]]]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[True],
    ) -> Awaitable[tuple[list[tuple[Any, ...]], list[str]]]: ...
    @overload
    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
    ) -> Awaitable[tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]]: ...
    def fetch_json_bytes(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> Awaitable[RawJsonResponse]: ...
    def fetch_msgpack_bytes(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> Awaitable[RawMsgPackResponse]: ...
    def fetch_raw_json_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> Awaitable[RawJsonResponse | None]: ...
    def fetch_dicts(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[list[dict[str, Any]]]: ...
    def fetch_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[Any]: ...
    def execute_dml(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[tuple[int, Any]]: ...
    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = 0,
    ) -> Awaitable[ArrowCursor]: ...
    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        batch_size: int = 1024,
    ) -> Awaitable[AsyncDB2ArrowStream]: ...
    def __aenter__(self) -> Awaitable[AsyncDB2Pool]: ...
    def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> Awaitable[bool]: ...
