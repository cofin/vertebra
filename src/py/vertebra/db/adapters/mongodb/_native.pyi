"""Type stubs for the optional ``vertebra.db.adapters.mongodb._native`` Rust extension."""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from decimal import Decimal
from typing import Any, Literal, Self, final, overload

from vertebra._vertebra import ArrowCursor

__version__: str
FREE_THREADED: bool
GIL_USED: bool
AWS_AUTH_COMPILED: bool
GSSAPI_AUTH_COMPILED: bool

__all__ = [
    "AWS_AUTH_COMPILED",
    "FREE_THREADED",
    "GIL_USED",
    "GSSAPI_AUTH_COMPILED",
    "AsyncMongoDBClient",
    "AsyncMongoDBCursor",
    "AsyncMongoDBRawCursor",
    "BsonBinary",
    "BsonJavaScript",
    "BsonRegex",
    "BsonSymbol",
    "BsonTimestamp",
    "BsonUndefined",
    "Decimal128",
    "Int32",
    "Int64",
    "MaxKey",
    "MinKey",
    "ObjectId",
    "SyncMongoDBClient",
    "SyncMongoDBCursor",
    "SyncMongoDBRawCursor",
    "__version__",
    "bson_size",
    "bson_type_name",
    "decode_bson",
    "encode_bson",
]

def encode_bson(doc: Mapping[str, Any]) -> bytes: ...
def decode_bson(
    data: bytes | bytearray,
    preserve_int_types: bool = ...,
    preserve_binary: bool = ...,
    uuid_representation: str = ...,
) -> dict[str, Any]: ...
def bson_size(doc: Mapping[str, Any]) -> int: ...
def bson_type_name(value: Any) -> str: ...

@final
class ObjectId:
    def __new__(cls, value: str | bytes | None = ...) -> ObjectId: ...
    @property
    def hex(self) -> str: ...
    @property
    def binary(self) -> bytes: ...
    def generation_timestamp(self) -> int: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class Decimal128:
    def __new__(cls, value: str | Decimal | bytes) -> Decimal128: ...
    @property
    def bytes(self) -> bytes: ...
    def to_decimal(self) -> Decimal: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class Int64:
    def __new__(cls, value: int) -> Int64: ...
    @property
    def value(self) -> int: ...
    def __int__(self) -> int: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class Int32:
    def __new__(cls, value: int) -> Int32: ...
    @property
    def value(self) -> int: ...
    def __int__(self) -> int: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class BsonBinary:
    def __new__(cls, data: bytes, subtype: int = ...) -> BsonBinary: ...
    @property
    def data(self) -> bytes: ...
    @property
    def subtype(self) -> int: ...
    def __bytes__(self) -> bytes: ...
    def __len__(self) -> int: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class BsonTimestamp:
    def __new__(cls, time: int, increment: int) -> BsonTimestamp: ...
    @property
    def time(self) -> int: ...
    @property
    def increment(self) -> int: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class BsonRegex:
    def __new__(cls, pattern: str, options: str = ...) -> BsonRegex: ...
    @property
    def pattern(self) -> str: ...
    @property
    def options(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class BsonJavaScript:
    def __new__(cls, code: str, scope_bson: bytes | None = ...) -> BsonJavaScript: ...
    @property
    def code(self) -> str: ...
    @property
    def has_scope(self) -> bool: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...

@final
class BsonSymbol:
    def __new__(cls, value: str) -> BsonSymbol: ...
    @property
    def value(self) -> str: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class MinKey:
    def __new__(cls) -> MinKey: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class MaxKey:
    def __new__(cls) -> MaxKey: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class BsonUndefined:
    def __new__(cls) -> BsonUndefined: ...
    def __repr__(self) -> str: ...
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self) -> int: ...

@final
class SyncMongoDBCursor:
    @property
    def closed(self) -> bool: ...
    def fetch_one(self) -> dict[str, Any] | None: ...
    def fetch_batch(self, max_docs: int | None = ...) -> list[dict[str, Any]]: ...
    def fetch_all(self) -> list[dict[str, Any]]: ...
    def to_arrow(self, schema: Sequence[tuple[str, str]] | None = ...) -> ArrowCursor: ...
    def close(self) -> None: ...
    def __iter__(self) -> Self: ...
    def __next__(self) -> dict[str, Any]: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool: ...

@final
class AsyncMongoDBCursor:
    @property
    def closed(self) -> bool: ...
    def fetch_one(self) -> Awaitable[dict[str, Any] | None]: ...
    def fetch_batch(self, max_docs: int | None = ...) -> Awaitable[list[dict[str, Any]]]: ...
    def fetch_all(self) -> Awaitable[list[dict[str, Any]]]: ...
    def to_arrow(self, schema: Sequence[tuple[str, str]] | None = ...) -> Awaitable[ArrowCursor]: ...
    def close(self) -> Awaitable[None]: ...
    def aclose(self) -> Awaitable[None]: ...
    def __aiter__(self) -> Self: ...
    def __anext__(self) -> Awaitable[dict[str, Any]]: ...
    def __aenter__(self) -> Awaitable[Self]: ...
    def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Awaitable[bool]: ...

@final
class SyncMongoDBRawCursor:
    @property
    def closed(self) -> bool: ...
    def fetch_one(self) -> bytes | None: ...
    def fetch_batch(self, max_docs: int | None = ...) -> list[bytes]: ...
    def fetch_all(self) -> list[bytes]: ...
    def to_arrow(self, schema: Sequence[tuple[str, str]] | None = ...) -> ArrowCursor: ...
    def close(self) -> None: ...
    def __iter__(self) -> Self: ...
    def __next__(self) -> bytes: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool: ...

@final
class AsyncMongoDBRawCursor:
    @property
    def closed(self) -> bool: ...
    def fetch_one(self) -> Awaitable[bytes | None]: ...
    def fetch_batch(self, max_docs: int | None = ...) -> Awaitable[list[bytes]]: ...
    def fetch_all(self) -> Awaitable[list[bytes]]: ...
    def to_arrow(self, schema: Sequence[tuple[str, str]] | None = ...) -> Awaitable[ArrowCursor]: ...
    def close(self) -> Awaitable[None]: ...
    def aclose(self) -> Awaitable[None]: ...
    def __aiter__(self) -> Self: ...
    def __anext__(self) -> Awaitable[bytes]: ...
    def __aenter__(self) -> Awaitable[Self]: ...
    def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Awaitable[bool]: ...

@final
class SyncMongoDBClient:
    def __new__(
        cls,
        uri: str,
        database: str | None = ...,
        app_name: str | None = ...,
        username: str | None = ...,
        password: str | None = ...,
        auth_source: str | None = ...,
        auth_mechanism: str | None = ...,
        oidc_callback: Callable[[dict[str, Any]], Any] | None = ...,
        server_selection_timeout_ms: int = ...,
        connect_timeout_ms: int | None = ...,
        socket_timeout_ms: int | None = ...,
        max_pool_size: int | None = ...,
        min_pool_size: int | None = ...,
        max_idle_time_ms: int | None = ...,
        retry_writes: bool | None = ...,
        retry_reads: bool | None = ...,
        direct_connection: bool | None = ...,
        load_balanced: bool | None = ...,
        tls: bool | None = ...,
        tls_profile: str = ...,
        tls_ca_file: str | None = ...,
        tls_ca_pem: str | None = ...,
        tls_cert_key_file: str | None = ...,
        tls_allow_invalid_certificates: bool = ...,
        tls_allow_invalid_hostnames: bool = ...,
        use_aws_rds_ca: bool = ...,
        preserve_int_types: bool = ...,
        preserve_binary: bool = ...,
        uuid_representation: str = ...,
        gssapi_service_name: str | None = ...,
        gssapi_service_realm: str | None = ...,
        gssapi_canonicalize_host_name: str | None = ...,
    ) -> SyncMongoDBClient: ...
    @property
    def closed(self) -> bool: ...
    def __repr__(self) -> str: ...
    def ping(self, database: str | None = ...) -> bool: ...
    def run_command(self, command: Mapping[str, Any], database: str | None = ...) -> dict[str, Any]: ...
    def run_raw_command(self, command: bytes, database: str | None = ...) -> bytes: ...
    @overload
    def run_cursor_command(
        self,
        command: Mapping[str, Any],
        database: str | None = ...,
        batch_size: int | None = ...,
        *,
        raw: Literal[True],
    ) -> SyncMongoDBRawCursor: ...
    @overload
    def run_cursor_command(
        self,
        command: Mapping[str, Any],
        database: str | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> SyncMongoDBCursor: ...
    @overload
    def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        database: str | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
        *,
        raw: Literal[True],
    ) -> SyncMongoDBRawCursor: ...
    @overload
    def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        database: str | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> SyncMongoDBCursor: ...
    def aggregate_arrow(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        database: str | None = ...,
        schema: Sequence[tuple[str, str]] | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
    ) -> ArrowCursor: ...
    @overload
    def find(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = ...,
        database: str | None = ...,
        projection: Mapping[str, Any] | None = ...,
        sort: Mapping[str, Any] | None = ...,
        limit: int | None = ...,
        skip: int | None = ...,
        max_time_ms: int | None = ...,
        batch_size: int | None = ...,
        *,
        raw: Literal[True],
    ) -> SyncMongoDBRawCursor: ...
    @overload
    def find(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = ...,
        database: str | None = ...,
        projection: Mapping[str, Any] | None = ...,
        sort: Mapping[str, Any] | None = ...,
        limit: int | None = ...,
        skip: int | None = ...,
        max_time_ms: int | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> SyncMongoDBCursor: ...
    def find_arrow(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = ...,
        database: str | None = ...,
        projection: Mapping[str, Any] | None = ...,
        schema: Sequence[tuple[str, str]] | None = ...,
        sort: Mapping[str, Any] | None = ...,
        limit: int | None = ...,
        skip: int | None = ...,
        max_time_ms: int | None = ...,
        batch_size: int | None = ...,
    ) -> ArrowCursor: ...
    def list_databases(
        self,
        filter: Mapping[str, Any] | None = ...,
        name_only: bool | None = ...,
    ) -> list[dict[str, Any]]: ...
    def list_collections(
        self,
        database: str | None = ...,
        filter: Mapping[str, Any] | None = ...,
        name_only: bool | None = ...,
        batch_size: int | None = ...,
    ) -> list[dict[str, Any]]: ...
    def list_collection_names(
        self,
        database: str | None = ...,
        filter: Mapping[str, Any] | None = ...,
    ) -> list[str]: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool: ...

@final
class AsyncMongoDBClient:
    def __new__(
        cls,
        uri: str,
        database: str | None = ...,
        app_name: str | None = ...,
        username: str | None = ...,
        password: str | None = ...,
        auth_source: str | None = ...,
        auth_mechanism: str | None = ...,
        oidc_callback: Callable[[dict[str, Any]], Any] | None = ...,
        server_selection_timeout_ms: int = ...,
        connect_timeout_ms: int | None = ...,
        socket_timeout_ms: int | None = ...,
        max_pool_size: int | None = ...,
        min_pool_size: int | None = ...,
        max_idle_time_ms: int | None = ...,
        retry_writes: bool | None = ...,
        retry_reads: bool | None = ...,
        direct_connection: bool | None = ...,
        load_balanced: bool | None = ...,
        tls: bool | None = ...,
        tls_profile: str = ...,
        tls_ca_file: str | None = ...,
        tls_ca_pem: str | None = ...,
        tls_cert_key_file: str | None = ...,
        tls_allow_invalid_certificates: bool = ...,
        tls_allow_invalid_hostnames: bool = ...,
        use_aws_rds_ca: bool = ...,
        preserve_int_types: bool = ...,
        preserve_binary: bool = ...,
        uuid_representation: str = ...,
        gssapi_service_name: str | None = ...,
        gssapi_service_realm: str | None = ...,
        gssapi_canonicalize_host_name: str | None = ...,
    ) -> AsyncMongoDBClient: ...
    @property
    def closed(self) -> bool: ...
    def __repr__(self) -> str: ...
    def ping(self, database: str | None = ...) -> Awaitable[bool]: ...
    def run_command(self, command: Mapping[str, Any], database: str | None = ...) -> Awaitable[dict[str, Any]]: ...
    def run_raw_command(self, command: bytes, database: str | None = ...) -> Awaitable[bytes]: ...
    @overload
    def run_cursor_command(
        self,
        command: Mapping[str, Any],
        database: str | None = ...,
        batch_size: int | None = ...,
        *,
        raw: Literal[True],
    ) -> Awaitable[AsyncMongoDBRawCursor]: ...
    @overload
    def run_cursor_command(
        self,
        command: Mapping[str, Any],
        database: str | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> Awaitable[AsyncMongoDBCursor]: ...
    @overload
    def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        database: str | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
        *,
        raw: Literal[True],
    ) -> Awaitable[AsyncMongoDBRawCursor]: ...
    @overload
    def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        database: str | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> Awaitable[AsyncMongoDBCursor]: ...
    def aggregate_arrow(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        database: str | None = ...,
        schema: Sequence[tuple[str, str]] | None = ...,
        max_time_ms: int | None = ...,
        allow_disk_use: bool | None = ...,
        batch_size: int | None = ...,
    ) -> Awaitable[ArrowCursor]: ...
    @overload
    def find(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = ...,
        database: str | None = ...,
        projection: Mapping[str, Any] | None = ...,
        sort: Mapping[str, Any] | None = ...,
        limit: int | None = ...,
        skip: int | None = ...,
        max_time_ms: int | None = ...,
        batch_size: int | None = ...,
        *,
        raw: Literal[True],
    ) -> Awaitable[AsyncMongoDBRawCursor]: ...
    @overload
    def find(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = ...,
        database: str | None = ...,
        projection: Mapping[str, Any] | None = ...,
        sort: Mapping[str, Any] | None = ...,
        limit: int | None = ...,
        skip: int | None = ...,
        max_time_ms: int | None = ...,
        batch_size: int | None = ...,
        raw: Literal[False] = ...,
    ) -> Awaitable[AsyncMongoDBCursor]: ...
    def find_arrow(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = ...,
        database: str | None = ...,
        projection: Mapping[str, Any] | None = ...,
        schema: Sequence[tuple[str, str]] | None = ...,
        sort: Mapping[str, Any] | None = ...,
        limit: int | None = ...,
        skip: int | None = ...,
        max_time_ms: int | None = ...,
        batch_size: int | None = ...,
    ) -> Awaitable[ArrowCursor]: ...
    def list_databases(
        self,
        filter: Mapping[str, Any] | None = ...,
        name_only: bool | None = ...,
    ) -> Awaitable[list[dict[str, Any]]]: ...
    def list_collections(
        self,
        database: str | None = ...,
        filter: Mapping[str, Any] | None = ...,
        name_only: bool | None = ...,
        batch_size: int | None = ...,
    ) -> Awaitable[list[dict[str, Any]]]: ...
    def list_collection_names(
        self,
        database: str | None = ...,
        filter: Mapping[str, Any] | None = ...,
    ) -> Awaitable[list[str]]: ...
    def close(self) -> Awaitable[None]: ...
    def aclose(self) -> Awaitable[None]: ...
    def __aenter__(self) -> Awaitable[Self]: ...
    def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Awaitable[bool]: ...
