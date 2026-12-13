"""Type stubs for the vertebra._vertebra native extension module."""

import asyncio
from collections.abc import Awaitable, Buffer, Callable, Generator, Iterable, Mapping, Sequence
from types import TracebackType
from typing import Any, Final, Literal, Self, final, overload

from vertebra.framework._app import Vertebra
from vertebra.typing import VertebraError

__version__: str
FREE_THREADED: bool
GIL_USED: bool
STREAM_FLAG_STREAMING: int
STREAM_FLAG_FINAL: int
STREAM_FLAG_ERROR: int
STREAM_FLAG_HEADERS_SENT: int
STREAM_FLAG_TRAILERS: int
DISCOVERY_HANDLER_ID: Final[int]
MOUNT_HANDLER_BASE: Final[int]

__all__ = [
    "DISCOVERY_HANDLER_ID",
    "FREE_THREADED",
    "GIL_USED",
    "MOUNT_HANDLER_BASE",
    "STREAM_FLAG_ERROR",
    "STREAM_FLAG_FINAL",
    "STREAM_FLAG_HEADERS_SENT",
    "STREAM_FLAG_STREAMING",
    "STREAM_FLAG_TRAILERS",
    "AWSAuroraDSQLDialer",
    "AWSRDSDialer",
    "AWSSigV4",
    "AlloyDBDialer",
    "ArrowCursor",
    "AsgiProtocol",
    "AsgiScope",
    "AsgiScopeIterator",
    "AsyncGcpIdTokenCache",
    "AsyncGcpTokenCache",
    "AsyncHttpClient",
    "AzureEntraDialer",
    "BigQueryError",
    "BigQueryRowError",
    "BrokerAttachClient",
    "BrokerAttachServer",
    "BrokerEngineRegistry",
    "BrokerStats",
    "CloudSQLDialer",
    "ConnectionFailure",
    "DataError",
    "DatabaseError",
    "EmptyAwaitable",
    "GcpIdTokenSnapshot",
    "GcpTokenSnapshot",
    "GoogleCloudAuthError",
    "GoogleCloudError",
    "GrpcResponseStream",
    "Headers",
    "HeadersIterator",
    "HttpAddressDeniedError",
    "HttpClientError",
    "HttpConnectError",
    "HttpPoolTimeoutError",
    "HttpResponse",
    "HttpResponseStream",
    "HttpResponseTooLargeError",
    "HttpStatusError",
    "HttpTimeoutError",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "JWTGuard",
    "LeaseBroker",
    "LeaseGrant",
    "LogSink",
    "NotFoundError",
    "NotSupportedError",
    "OperationalError",
    "PartitionStats",
    "PoolExhaustedError",
    "ProgrammingError",
    "ProviderDeltaBatch",
    "ProviderHttpError",
    "ProviderStream",
    "ProviderStreamError",
    "ProviderStreamSummary",
    "ProviderToolCall",
    "QueryCancelledError",
    "RateLimiter",
    "RawJsonResponse",
    "RawMsgPackResponse",
    "ReadyAwaitable",
    "ReclaimedLease",
    "Request",
    "RequestBatch",
    "RequestBatchIterator",
    "Response",
    "RouteMatchResult",
    "Router",
    "RsgiHttpProtocol",
    "RsgiScope",
    "RsgiTransport",
    "SchemaDigestCache",
    "SerializationFailure",
    "SharedCache",
    "SharedCacheStats",
    "SharedQueue",
    "SimilarityMatch",
    "SpanBuffer",
    "SpannerAbortedError",
    "SpannerError",
    "StatementCache",
    "StatementCacheStats",
    "StatementPlan",
    "StaticTextEmbedder",
    "SyncGcpIdTokenCache",
    "SyncGcpTokenCache",
    "SyncHttpClient",
    "TaskAwaitable",
    "TaskPanicError",
    "TopicSubscription",
    "ValueAwaitable",
    "VectorBatchView",
    "VectorCache",
    "VectorView",
    "WebTransportSession",
    "WebTransportStream",
    "WsgiEnviron",
    "WsgiEnvironIterator",
    "WsgiFileWrapper",
    "WsgiInput",
    "_SyntheticWebTransportPeer",
    "_SyntheticWebTransportStreamPeer",
    "_WsgiStartResponse",
    "__version__",
    "_set_stream_sink",
    "_sse_capture",
    "_sse_captured",
    "_sse_push_detached",
    "_synthetic_webtransport_pair",
    "aws_rds_root_ca_pem",
    "call_vectorcall",
    "camelize",
    "cancel_request_sleep",
    "classify_jsonrpc_frame",
    "clear_request_notification",
    "decode_alloydb_metadata_response",
    "decode_gemini_embed_grpc_frame_to_batch",
    "decode_oracle_vector_binary",
    "decode_oracle_vector_f32",
    "decode_oracle_vector_f64",
    "decode_oracle_vector_i8",
    "decode_oson_payload",
    "decode_pgcopy_rows",
    "decode_pgvector_bit",
    "decode_pgvector_f16",
    "decode_pgvector_f32",
    "discovery_publish",
    "discovery_withdraw",
    "drive_asgi_batch",
    "drive_native_batch",
    "drive_rsgi_batch",
    "drive_wsgi_batch",
    "duckdb_bootstrap_statements",
    "encode_alloydb_metadata_exchange",
    "encode_gemini_embed_contents_grpc_frame",
    "encode_gemini_embed_grpc_frame",
    "encode_gemini_embed_grpc_response_frame",
    "encode_oracle_vector_binary",
    "encode_oracle_vector_f32",
    "encode_oracle_vector_f64",
    "encode_oracle_vector_i8",
    "encode_oson_payload",
    "encode_pg_jsonb",
    "encode_pgcopy_rows",
    "encode_pgvector_bit",
    "encode_pgvector_f16",
    "encode_pgvector_f32",
    "encode_ttc_session_attrs",
    "format_gemma_prompt",
    "format_traceparent",
    "gcp_http2_post_async",
    "gcp_http2_post_sync",
    "gcp_http2_request_async",
    "gcp_http2_request_sync",
    "get_batch",
    "get_request_notify_fd",
    "grpc_timeout_seconds",
    "has_trace_header",
    "humanize",
    "humanize_bytes",
    "humanize_duration",
    "humanize_number",
    "humanize_rate",
    "hydrate_one_vectorcall",
    "hydrate_rows_vectorcall",
    "init_transport",
    "instantiate_struct_vectorcall",
    "kebabize",
    "max_stream_frame_payload",
    "nanoid_generate",
    "new_span_id",
    "new_trace_ids",
    "normalize_identifier",
    "normalize_request_path",
    "ordinalize",
    "orm_to_struct_vectorcall",
    "pack_grpc_lpm_frame",
    "parse_bytes",
    "parse_duration",
    "parse_tnsnames_ora",
    "parse_traceparent",
    "pascalize",
    "pluralize",
    "prepare_request_sleep",
    "pubsub_publish",
    "quote_backtick_identifier",
    "quote_bracket_identifier",
    "quote_dialect_identifier",
    "quote_identifier",
    "realtime_grant_put",
    "register_webtransport_handler",
    "resolve_tns_alias",
    "rewrite_mssql_placeholders",
    "run_wsgi_callable",
    "sanitize_sql",
    "shutdown_wsgi_executor",
    "singularize",
    "slugify",
    "snake_case",
    "splice_prefix_tokens",
    "split_qualified_identifier",
    "sse_close_topic",
    "sse_drain_detached",
    "sse_end_topic",
    "sse_hub_ready",
    "sse_open_topic",
    "sse_publish",
    "stable_hash64",
    "stream_file_chunks",
    "strip_pg_jsonb_header",
    "submit_batch_raw",
    "submit_stream_frame",
    "submit_topic_subscription",
    "titleize",
    "truncate",
    "truncate_utf8_bytes",
    "try_get_batch",
    "uuid4_hex",
    "uuid4_str",
    "uuid4_u128",
    "uuid7_str",
    "uuid7_u128",
    "validate_identifier",
]

@final
class RawJsonResponse(Buffer):
    def __new__(
        cls,
        payload: str | Buffer,
        status: int = 200,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> Self: ...
    @classmethod
    def _from_bytes_capsule(
        cls,
        /,
        capsule: object,
        status: int = 200,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> Self: ...
    @property
    def body(self) -> bytes: ...
    @property
    def status(self) -> int: ...
    @property
    def status_code(self) -> int: ...
    @property
    def media_type(self) -> str: ...
    @property
    def headers(self) -> list[tuple[str, str]]: ...
    def __len__(self) -> int: ...
    def __bytes__(self) -> bytes: ...
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __release_buffer__(self, buffer: memoryview, /) -> None: ...
    def buffer_view(self) -> memoryview: ...
    def to_fastpath_tuple(
        self,
        /,
        status: int | None = None,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> tuple[int, list[tuple[bytes, bytes]], memoryview]: ...

@final
class RawMsgPackResponse(Buffer):
    def __new__(
        cls,
        payload: Buffer,
        status: int = 200,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> Self: ...
    @classmethod
    def _from_bytes_capsule(
        cls,
        /,
        capsule: object,
        status: int = 200,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> Self: ...
    @property
    def body(self) -> bytes: ...
    @property
    def status(self) -> int: ...
    @property
    def status_code(self) -> int: ...
    @property
    def media_type(self) -> str: ...
    @property
    def headers(self) -> list[tuple[str, str]]: ...
    def __len__(self) -> int: ...
    def __bytes__(self) -> bytes: ...
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __release_buffer__(self, buffer: memoryview, /) -> None: ...
    def buffer_view(self) -> memoryview: ...
    def to_fastpath_tuple(
        self,
        /,
        status: int | None = None,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str, str] | None = None,
    ) -> tuple[int, list[tuple[bytes, bytes]], memoryview]: ...

@final
class Request:
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __repr__(self, /) -> str: ...
    def _bind_app(self, /, app: Any) -> None: ...
    @property
    def app(self) -> Vertebra | None: ...
    def as_dict(self, /) -> dict[str, object]: ...
    def asgi_scope(self, /, root_path: str | None = None) -> AsgiScope: ...
    @property
    def body(self) -> bytes | None: ...
    @property
    def body_view(self) -> memoryview: ...
    @property
    def client(self) -> tuple[str, int] | None: ...
    @overload
    def decode_grpc[T](self, /, target_type: type[T], format: str = "msgpack") -> T: ...
    @overload
    def decode_grpc(self, /, target_type: object = None, format: str = "msgpack") -> Any: ...
    @overload
    def decode_grpc_frames[T](self, /, target_type: type[T], format: str = "msgpack") -> list[T]: ...
    @overload
    def decode_grpc_frames(self, /, target_type: object = None, format: str = "msgpack") -> list[Any]: ...
    @overload
    def decode_msgspec[T](self, /, target_type: type[T], format: str = "json") -> T: ...
    @overload
    def decode_msgspec(self, /, target_type: object = None, format: str = "json") -> Any: ...
    @overload
    def decode_pydantic_json[T](self, /, validator_or_type: type[T]) -> T: ...
    @overload
    def decode_pydantic_json(self, /, validator_or_type: object) -> Any: ...
    def decode_with[T](self, /, decoder: Callable[[Buffer], T]) -> T: ...
    @property
    def flags(self) -> int: ...
    @staticmethod
    def from_parts(
        method: str,
        path: str,
        body: Buffer | str | None = None,
        request_id: int | None = None,
        handler_id: int = 1,
        headers: list[tuple[str, str]] | list[tuple[bytes, bytes]] | None = None,
        *,
        tls: bool = False,
        path_params: dict[str, str] | None = None,
        app: Any = None,
        client: tuple[str, int] | None = None,
        http_version: str = "1.1",
    ) -> Request: ...
    @property
    def handler_id(self) -> int: ...
    @property
    def headers(self) -> Headers: ...
    def headers_dict(self) -> dict[str, str]: ...
    @property
    def host(self) -> str: ...
    @property
    def http_version(self) -> str: ...
    @property
    def method(self) -> str: ...
    @property
    def path(self) -> str: ...
    @property
    def path_params(self) -> dict[str, str]: ...
    @property
    def query(self) -> str | None: ...
    @property
    def raw_path(self) -> bytes: ...
    @property
    def raw_query(self) -> bytes: ...
    @property
    def request_id(self) -> int: ...
    def rsgi_protocol(self, /) -> RsgiHttpProtocol: ...
    def rsgi_scope(
        self,
        /,
        scheme: str = "http",
        server: str = "127.0.0.1:8000",
        client: str = "127.0.0.1:0",
        root_path: str = "",
    ) -> RsgiScope: ...
    @property
    def scheme(self) -> str: ...
    @property
    def state(self) -> dict[str, Any]: ...
    def url_for(self, /, name: str, **path_params: Any) -> str: ...
    def wsgi_environ(
        self,
        /,
        server_name: str | None = None,
        server_port: int | str | None = None,
        url_scheme: str | None = None,
        *,
        root_path: str = "",
    ) -> WsgiEnviron: ...

@final
class Headers:
    def __contains__(self, key: object, /) -> bool: ...
    def __getitem__(self, key: str, /) -> str: ...
    def __iter__(self, /) -> HeadersIterator: ...
    def __len__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...
    def as_dict(self, /) -> dict[str, str]: ...
    def asgi_items(self, /) -> list[tuple[bytes, bytes]]: ...
    @staticmethod
    def from_pairs(pairs: list[tuple[str, str]]) -> Headers: ...
    def get(self, /, key: str, default: str | None = None) -> str | None: ...
    def get_all(self, /, key: str) -> list[str]: ...
    def items(self, /) -> list[tuple[str, str]]: ...
    def keys(self, /) -> list[str]: ...
    def values(self, /) -> list[str]: ...

@final
class HeadersIterator:
    def __iter__(self, /) -> HeadersIterator: ...
    def __next__(self, /) -> str: ...
    def __repr__(self, /) -> str: ...

@final
class Response:
    def __new__(
        cls,
        status: int,
        body: bytes | None = None,
        headers: dict[str, str] | list[tuple[str, str]] | None = None,
        request_id: int = 0,
    ) -> Response: ...
    def __repr__(self, /) -> str: ...
    def append_header(self, /, name: str, value: str) -> None: ...
    @property
    def body(self) -> bytes: ...
    @staticmethod
    def error(status: int, request_id: int = 0) -> Response: ...
    @staticmethod
    def from_buffer(
        status: int,
        body: Buffer | str,
        headers: dict[str, str] | list[tuple[str, str]] | None = None,
        request_id: int = 0,
    ) -> Response: ...
    @staticmethod
    def from_file(
        path: str,
        status: int = 200,
        headers: dict[str, str] | list[tuple[str, str]] | None = None,
        request_id: int = 0,
        offset: int | None = None,
        length: int | None = None,
    ) -> Response: ...
    @property
    def headers(self) -> list[tuple[bytes, bytes]]: ...
    @property
    def request_id(self) -> int: ...
    @request_id.setter
    def request_id(self, value: int, /) -> None: ...
    def set_header(self, /, name: str, value: str) -> None: ...
    def set_header_if_absent(self, /, name: str, value: str) -> bool: ...
    @property
    def status(self) -> int: ...
    def to_bytes(self, /) -> bytes: ...

@final
class RequestBatch:
    def __getitem__(self, key: int, /) -> Request: ...
    def __iter__(self, /) -> RequestBatchIterator: ...
    def __len__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...
    def _bind_app(self, /, app: Any) -> None: ...

@final
class RequestBatchIterator:
    def __iter__(self, /) -> RequestBatchIterator: ...
    def __next__(self, /) -> Request: ...
    def __repr__(self, /) -> str: ...

@final
class AsgiScope:
    def __new__(cls, root_path: str | None = None) -> AsgiScope: ...
    def __contains__(self, key: object, /) -> bool: ...
    def __delitem__(self, key: str, /) -> None: ...
    def __getitem__(self, key: str, /) -> object: ...
    def __iter__(self, /) -> AsgiScopeIterator: ...
    def __len__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...
    def __setitem__(self, key: str, value: object, /) -> None: ...
    def body_bytes(self, /) -> bytes: ...
    def copy(self, /) -> dict[str, object]: ...
    @staticmethod
    def from_parts(
        *,
        method: str = "GET",
        path: str = "/",
        query_string: str = "",
        headers: list[tuple[bytes, bytes]] | None = None,
        root_path: str = "",
        http_version: str = "1.1",
        scheme: str = "http",
        body: Buffer | str | None = None,
    ) -> AsgiScope: ...
    def get(self, /, key: str, default: object = None) -> object: ...
    def items(self, /) -> list[tuple[str, object]]: ...
    def keys(self, /) -> list[str]: ...
    @staticmethod
    def known_keys() -> list[str]: ...
    def pop(self, /, key: str, default: object = None) -> object: ...
    def preseed_request_body(self, /, request: object, body: Buffer | None = None) -> None: ...
    def request(self, /) -> Request: ...
    def setdefault(self, /, key: str, default: object = None) -> object: ...
    def update(self, other: object = None, /, **kwargs: object) -> None: ...
    def values(self, /) -> list[object]: ...

@final
class AsgiScopeIterator:
    def __iter__(self, /) -> AsgiScopeIterator: ...
    def __next__(self, /) -> str: ...
    def __repr__(self, /) -> str: ...

@final
class EmptyAwaitable:
    def __new__(cls) -> EmptyAwaitable: ...
    def __await__(self, /) -> EmptyAwaitable: ...
    def __iter__(self, /) -> EmptyAwaitable: ...
    def __next__(self, /) -> None: ...
    def __repr__(self, /) -> str: ...

@final
class ValueAwaitable:
    def __new__(cls, value: object = None) -> ValueAwaitable: ...
    def __await__(self, /) -> ValueAwaitable: ...
    def __iter__(self, /) -> ValueAwaitable: ...
    def __next__(self, /) -> object: ...
    def __repr__(self, /) -> str: ...

@final
class AsgiProtocol:
    def __new__(
        cls,
        body: Buffer | str | None = None,
        request_id: int = 0,
        *,
        direct_submit: bool = False,
        loop_obj: object = None,
    ) -> AsgiProtocol: ...
    def __call__(self, /, message: Mapping[str, object]) -> EmptyAwaitable: ...
    def __repr__(self, /) -> str: ...
    def body_bytes(self, /) -> bytes: ...
    @property
    def complete(self) -> bool: ...
    def notify_disconnect(self, /) -> None: ...
    def receive(self, /) -> Awaitable[dict[str, object]]: ...
    def send(self, /, message: Mapping[str, object]) -> Awaitable[None]: ...
    def send_raw_response(
        self,
        /,
        status: int,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str | bytes, str | bytes] | None = None,
        body: Buffer | str | None = None,
    ) -> EmptyAwaitable: ...
    @property
    def started(self) -> bool: ...
    @property
    def status(self) -> int: ...
    def take_response(self, /) -> Response: ...

@final
class WsgiEnviron:
    def __contains__(self, key: object, /) -> bool: ...
    def __delitem__(self, key: str, /) -> None: ...
    def __getitem__(self, key: str, /) -> object: ...
    def __iter__(self, /) -> WsgiEnvironIterator: ...
    def __len__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...
    def __setitem__(self, key: str, value: object, /) -> None: ...
    def clear(self, /) -> None: ...
    def copy(self, /) -> dict[str, object]: ...
    @staticmethod
    def from_parts(
        *,
        method: str = "GET",
        path: str = "/",
        query_string: str = "",
        headers: list[tuple[bytes, bytes]] | None = None,
        body: bytes | None = None,
        server_name: str = "localhost",
        server_port: int = 8000,
        url_scheme: str = "http",
    ) -> WsgiEnviron: ...
    def get(self, /, key: str, default: object = None) -> object: ...
    def items(self, /) -> list[tuple[str, object]]: ...
    def keys(self, /) -> list[str]: ...
    def pop(self, /, key: str, default: object = None) -> object: ...
    def request(self, /) -> Request: ...
    def setdefault(self, /, key: str, default: object = None) -> object: ...
    def update(self, /, other: object) -> None: ...
    def values(self, /) -> list[object]: ...

@final
class WsgiEnvironIterator:
    def __iter__(self, /) -> WsgiEnvironIterator: ...
    def __next__(self, /) -> str: ...
    def __repr__(self, /) -> str: ...

@final
class WsgiInput:
    def __new__(cls, data: bytes | None = None) -> WsgiInput: ...
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __iter__(self, /) -> WsgiInput: ...
    def __next__(self, /) -> bytes: ...
    def __repr__(self, /) -> str: ...
    @property
    def body_view(self) -> memoryview: ...
    @overload
    def decode_grpc[T](self, /, target_type: type[T], format: str = "msgpack") -> T: ...
    @overload
    def decode_grpc(self, /, target_type: object = None, format: str = "msgpack") -> Any: ...
    @overload
    def decode_grpc_frames[T](self, /, target_type: type[T], format: str = "msgpack") -> list[T]: ...
    @overload
    def decode_grpc_frames(self, /, target_type: object = None, format: str = "msgpack") -> list[Any]: ...
    @overload
    def decode_msgspec[T](self, /, target_type: type[T], format: str = "json") -> T: ...
    @overload
    def decode_msgspec(self, /, target_type: object = None, format: str = "json") -> Any: ...
    @overload
    def decode_pydantic_json[T](self, /, validator_or_type: type[T]) -> T: ...
    @overload
    def decode_pydantic_json(self, /, validator_or_type: object) -> Any: ...
    def decode_with[T](self, /, decoder: Callable[[Buffer], T]) -> T: ...
    def read(self, /, size: int = ...) -> bytes: ...
    def readline(self, /, size: int = ...) -> bytes: ...
    def readlines(self, /, hint: int = ...) -> list[bytes]: ...

@final
class WsgiFileWrapper:
    def __new__(
        cls,
        filelike: object,
        block_size: int = 65536,
    ) -> WsgiFileWrapper: ...
    def __iter__(self, /) -> WsgiFileWrapper: ...
    def __next__(self, /) -> bytes: ...
    def __repr__(self, /) -> str: ...
    @property
    def block_size(self) -> int: ...
    def close(self, /) -> None: ...
    @property
    def filelike(self) -> object: ...
    @property
    def path(self) -> str | None: ...
    def read_all_bytes(self, /) -> bytes | None: ...

@final
class _WsgiStartResponse:
    def __call__(
        self,
        /,
        arg1: str | Buffer,
        response_headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str | bytes, str | bytes] | None = None,
        exc_info: tuple[type[BaseException] | None, BaseException | None, TracebackType | None] | None = None,
    ) -> Callable[[Buffer], None] | None: ...
    def __repr__(self, /) -> str: ...
    def send_raw_response(
        self,
        /,
        status: int,
        headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str | bytes, str | bytes] | None = None,
        body: Buffer | str | None = None,
    ) -> list[bytes]: ...
    def write(self, /, data: Buffer | str) -> None: ...

@final
class RsgiScope:
    def __new__(
        cls,
        *,
        proto: str = "http",
        http_version: str = "1.1",
        server: str = "127.0.0.1:8000",
        client: str = "127.0.0.1:0",
        scheme: str = "http",
        method: str = "GET",
        path: str = "/",
        root_path: str = "",
        query_string: str = "",
        headers: list[tuple[str, str]] | None = None,
        authority: str | None = None,
    ) -> RsgiScope: ...
    def __repr__(self, /) -> str: ...
    @property
    def authority(self) -> str | None: ...
    @property
    def client(self) -> str: ...
    @property
    def headers(self) -> Headers: ...
    @property
    def http_version(self) -> str: ...
    @property
    def method(self) -> str: ...
    @property
    def path(self) -> str: ...
    @property
    def proto(self) -> str: ...
    @property
    def query_string(self) -> str: ...
    @property
    def root_path(self) -> str: ...
    @property
    def rsgi_version(self) -> str: ...
    @property
    def scheme(self) -> str: ...
    @property
    def server(self) -> str: ...

@final
class RsgiHttpProtocol:
    def __new__(
        cls,
        body: Buffer | str | None = None,
        request_id: int = 0,
        *,
        direct_submit: bool = False,
    ) -> RsgiHttpProtocol: ...
    def __call__(self, /, *args: object, **kwargs: object) -> Awaitable[bytes]: ...
    def __repr__(self, /) -> str: ...
    def client_disconnect(self, /) -> Awaitable[None]: ...
    @property
    def file_path(self) -> str | None: ...
    @property
    def file_range(self) -> tuple[int, int] | None: ...
    def notify_disconnect(self, /) -> None: ...
    def response_bytes(
        self,
        /,
        status: int,
        headers: list[tuple[str, str]],
        body: Buffer,
    ) -> None: ...
    def response_empty(
        self,
        /,
        status: int,
        headers: list[tuple[str, str]],
    ) -> None: ...
    def response_file(
        self,
        /,
        status: int,
        headers: list[tuple[str, str]],
        file: str,
    ) -> None: ...
    def response_file_range(
        self,
        /,
        status: int,
        headers: list[tuple[str, str]],
        file: str,
        start: int,
        end: int,
    ) -> None: ...
    def response_str(
        self,
        /,
        status: int,
        headers: list[tuple[str, str]],
        body: str,
    ) -> None: ...
    def response_stream(
        self,
        /,
        status: int,
        headers: list[tuple[str, str]],
    ) -> RsgiTransport: ...
    def take_response(self, /) -> Response: ...

@final
class RsgiTransport:
    def __repr__(self, /) -> str: ...
    def send_bytes(self, /, data: bytes) -> Awaitable[None]: ...
    def send_str(self, /, data: str) -> Awaitable[None]: ...

@final
class LogSink:
    def __new__(
        cls,
        target: str = "stdout",
        capacity: int = 65536,
        overflow_policy: str = "block",
        flush_interval_ms: int = 100,
    ) -> LogSink: ...
    def __repr__(self, /) -> str: ...
    def drain(self, /) -> list[bytes]: ...
    def dropped_count(self, /) -> int: ...
    def emit(self, /, record: bytes) -> None: ...
    def flush(self, /) -> None: ...
    def is_empty(self, /) -> bool: ...
    def len(self, /) -> int: ...
    def metrics(self, /) -> tuple[int, int, int]: ...

@final
class SpanBuffer:
    def __new__(cls, capacity: int = 4096) -> SpanBuffer: ...
    def __len__(self, /) -> int: ...
    @property
    def capacity(self) -> int: ...
    def drain(self, /) -> list[Any]: ...
    def push(self, /, record: Any) -> None: ...
    def snapshot(self, /) -> list[Any]: ...

@final
class JWTGuard:
    def __new__(
        cls,
        secret: bytes,
        leeway_secs: int = 60,
    ) -> JWTGuard: ...
    def __repr__(self, /) -> str: ...
    def validate(self, /, token: str) -> str: ...

@final
class RateLimiter:
    def __new__(
        cls,
        capacity: int,
        refill_rate_per_sec: float,
        max_keys: int = 65536,
    ) -> RateLimiter: ...
    def __repr__(self, /) -> str: ...
    def acquire(self, /, key: str, tokens: int = 1) -> bool: ...
    def remaining(self, /, key: str) -> int: ...
    def reset_after(self, /, key: str, tokens: int = 1) -> float: ...

@final
class RouteMatchResult:
    def __repr__(self, /) -> str: ...
    @property
    def kind(self) -> str: ...
    @property
    def handler_id(self) -> int | None: ...
    @property
    def is_mount(self) -> bool: ...
    @property
    def mount_index(self) -> int | None: ...
    @property
    def matched_prefix_len(self) -> int | None: ...
    @property
    def params(self) -> list[tuple[str, str]]: ...
    @property
    def allowed_methods(self) -> list[str]: ...

@final
class Router:
    def __new__(cls) -> Router: ...
    def add_route(self, /, method: str, path: str, handler_id: int) -> None: ...
    def add_mount(self, /, prefix: str, mount_index: int) -> None: ...
    def resolve(self, /, method: str, path: str) -> RouteMatchResult: ...
    def allowed_methods(self, /, path: str) -> list[str]: ...
    @property
    def route_count(self) -> int: ...
    @property
    def mount_count(self) -> int: ...

def normalize_request_path(path: str) -> str: ...
def init_transport(mode: str = "inprocess") -> None: ...
def get_batch(timeout_ms: int = 100) -> RequestBatch | None: ...
def get_request_notify_fd() -> int: ...
def clear_request_notification() -> None: ...
def prepare_request_sleep() -> bool: ...
def cancel_request_sleep() -> None: ...
def try_get_batch() -> RequestBatch | None: ...
def submit_batch_raw(
    items: Sequence[Response | tuple[int, int, Buffer] | tuple[int, int, Buffer, Buffer | None]],
) -> None: ...
def max_stream_frame_payload() -> int: ...
def submit_stream_frame(
    request_id: int,
    status: int,
    flags: int,
    headers: Sequence[tuple[bytes | str, bytes | str]] | None,
    body: Buffer,
) -> None: ...
def sse_publish(
    topic: str,
    id: str,
    event: str,
    data: Buffer | str,
    *,
    terminal: bool = False,
    pause: bool = False,
    seq: int = 0,
    assign_id: bool = False,
) -> None: ...
def sse_open_topic(topic: str, *, owner: str = "", replay_capacity: int = 0, idle_ttl_ms: int = 0) -> None: ...
def sse_end_topic(topic: str) -> None: ...
def sse_close_topic(topic: str) -> None: ...
def sse_hub_ready() -> bool: ...
def sse_drain_detached() -> list[str]: ...

@final
class TopicSubscription:
    def __new__(
        cls,
        topic: str,
        *,
        replay: Literal["live", "cursor", "retained"] = "live",
        cursor: str = "",
        resume_seq: int = 0,
        owner: str = "",
        max_owner_streams: int = 0,
        rejection: tuple[int, Buffer] | None = None,
        exceeded_frame: Buffer | None = None,
        prelude: Buffer | None = None,
        data_prefix: Buffer | None = None,
        data_suffix: Buffer | None = None,
        headers: Sequence[tuple[str, str]] | None = None,
        notify_detach: bool = False,
        evict_on_detach: bool = False,
        end_on_pause: bool = False,
    ) -> Self: ...
    @property
    def topic(self) -> str: ...
    @property
    def replay(self) -> str: ...
    @property
    def cursor(self) -> str: ...
    @property
    def prelude(self) -> bytes: ...
    @property
    def resume_seq(self) -> int: ...

def _sse_capture(enabled: bool = True, *, record: bool = True) -> None: ...
def _sse_captured() -> list[dict[str, Any]]: ...
def _sse_push_detached(topic: str) -> None: ...
def submit_topic_subscription(
    request_id: int,
    subscription: TopicSubscription,
    status: int = 200,
    headers: Sequence[tuple[bytes | str, bytes | str]] | None = None,
) -> None: ...
def _set_stream_sink(
    sink: Callable[[int, int, int, list[tuple[bytes, bytes]], bytes], bool | None] | None = None,
) -> None: ...
def stream_file_chunks(
    path: str,
    start: int | None = None,
    end: int | None = None,
    chunk_size: int = 65536,
) -> list[bytes]: ...
def run_wsgi_callable(
    app: object,
    environ: WsgiEnviron,
    request_id: int = 0,
) -> Response: ...
def shutdown_wsgi_executor() -> None: ...
def drive_wsgi_batch(
    app: object,
    batch: RequestBatch | Sequence[Request],
    *,
    root_path: str = "",
    server_name: str = "localhost",
    server_port: int = 8000,
    url_scheme: str = "http",
    indices: Sequence[int] | None = None,
) -> int: ...
def drive_asgi_batch(
    app: object,
    batch: RequestBatch | Sequence[Request],
    *,
    loop_obj: object = None,
    root_path: str = "",
    lifespan_state: dict[str, object] | None = None,
    indices: Sequence[int] | None = None,
) -> int: ...
def drive_native_batch(
    items: Sequence[
        tuple[int, Awaitable[object]]
        | tuple[int, Awaitable[object], int]
        | tuple[int, Awaitable[object], int, Request | None]
        | tuple[int, Awaitable[object], int, Request | None, bytes | None]
        | tuple[int, Awaitable[object], int, Request | None, bytes | None, Any | None]
    ],
    *,
    loop_obj: object = None,
) -> int: ...
def drive_rsgi_batch(
    app: object,
    batch: RequestBatch | Sequence[Request],
    *,
    loop_obj: object = None,
    root_path: str = "",
    scheme: str = "http",
    server: str = "127.0.0.1:8000",
    client: str = "127.0.0.1:0",
    indices: Sequence[int] | None = None,
) -> int: ...
def parse_traceparent(header: str) -> tuple[str, str, int] | None: ...
def format_traceparent(trace_id: str, span_id: str, trace_flags: int) -> str: ...
def new_span_id() -> str: ...
def new_trace_ids() -> tuple[str, str]: ...
def has_trace_header(headers: object) -> bool: ...
def sanitize_sql(sql: str) -> str: ...
def instantiate_struct_vectorcall[T](
    cls: Callable[..., T],
    args: tuple[object, ...] | None = None,
    kwargs: dict[str, object] | None = None,
) -> T: ...
def call_vectorcall[T](
    callable: Callable[..., T],
    args: tuple[object, ...] | None = None,
    kwargs: dict[str, object] | None = None,
) -> T: ...
def hydrate_one_vectorcall[T](
    schema_type: type[T],
    row: object,
    columns: Sequence[str] | None = None,
) -> T: ...
def hydrate_rows_vectorcall[T](
    schema_type: type[T],
    rows: Iterable[object],
    columns: Sequence[str] | None = None,
) -> list[T]: ...
@overload
def orm_to_struct_vectorcall[T](
    schema_type: type[T],
    orm_obj: list[object] | tuple[object, ...],
    fields: tuple[str, ...] | None = None,
) -> list[T]: ...
@overload
def orm_to_struct_vectorcall[T](
    schema_type: type[T],
    orm_obj: object,
    fields: tuple[str, ...] | None = None,
) -> T: ...
def pack_grpc_lpm_frame(
    payload: Buffer,
    compressed: bool = False,
) -> bytes: ...

@final
class GrpcResponseStream:
    """One gRPC call's response: Rust frames messages and sends headers and trailers."""

    def __new__(
        cls,
        request_id: int,
        content_type: str = "application/grpc+proto",
        max_message_bytes: int = 4194304,
    ) -> GrpcResponseStream: ...
    def send(self, payload: Buffer, /) -> None: ...
    def reply(self, payload: Buffer, /) -> None: ...
    def finish(
        self,
        status: int = 0,
        message: str = "",
        details: Buffer | None = None,
    ) -> None: ...
    @property
    def request_id(self) -> int: ...
    @property
    def messages_sent(self) -> int: ...
    @property
    def finished(self) -> bool: ...
    @property
    def closed(self) -> bool: ...

def grpc_timeout_seconds(value: str) -> float: ...

@final
class LeaseGrant:
    """Shared-memory connection lease grant issued by `LeaseBroker`."""

    slot_index: int
    """Zero-based slot index in the shared-memory lease table."""
    generation: int
    """Monotonic slot generation counter preventing ABA release races."""
    worker_pid: int
    """OS process identifier of the worker holding the lease."""
    is_overflow: bool
    """Whether the lease was allocated from the overflow pool tier."""
    acquired_ns: int
    """Monotonic timestamp in nanoseconds when the lease was acquired."""
    expiry_ns: int
    """Monotonic expiration deadline in nanoseconds (`0` when unbounded)."""
    bind_key_hash: int
    """64-bit hash of the tenant or session bind key pinned to the slot."""

@final
class BrokerStats:
    """Point-in-time telemetry counters for a shared-memory `LeaseBroker`."""

    pool_size: int
    """Configured primary connection slot capacity."""
    max_overflow: int
    """Configured burst overflow slot capacity."""
    active_leases: int
    """Total number of leases currently checked out across all workers."""
    primary_in_use: int
    """Number of primary pool slots currently leased."""
    overflow_in_use: int
    """Number of overflow pool slots currently leased."""
    waiting_threads: int
    """Number of worker threads currently parked on the futex wait queue."""
    quarantined: int
    """Number of pool slots currently quarantined pending rollback/disposal."""
    total_acquired: int
    """Cumulative count of leases granted since broker initialization."""
    total_released: int
    """Cumulative count of leases cleanly returned to the broker."""
    total_expired: int
    """Cumulative count of TTL-expired leases reaped by the broker."""
    total_timeouts: int
    """Cumulative count of `acquire` calls that timed out waiting for a slot."""
    total_reclaimed: int
    """Cumulative count of leases reclaimed from crashed worker PIDs."""
    total_quarantined: int
    """Cumulative count of leases placed into quarantine."""
    total_disposed: int
    """Cumulative count of quarantined slots disposed back to free state."""

@final
class ReclaimedLease:
    """Descriptor identifying a worker-reclaimed slot awaiting host disposal."""

    slot_index: int
    """Slot index within the shared-memory lease table."""
    generation: int
    """Monotonic generation of the reclaimed slot in `Quarantined` state."""
    pool_id: int | None
    """Partition identifier (`pool_id`) owning the reclaimed slot, or `None` when unpartitioned."""

@final
class PartitionStats:
    """Per-partition shared-memory lease counters."""

    pool_id: int
    """Partition slot identifier (`0..MAX_POOL_PARTITIONS`)."""
    pool_size: int
    """Primary connection capacity configured for this partition."""
    max_overflow: int
    """Maximum overflow connection capacity configured for this partition."""
    active_leases: int
    """Number of currently leased slots belonging to this partition."""
    quarantined: int
    """Number of slots in this partition held in quarantine awaiting disposal."""
    total_acquired: int
    """Cumulative successful lease acquisitions recorded for this partition."""
    total_released: int
    """Cumulative explicit lease releases recorded for this partition."""
    total_reclaimed: int
    """Cumulative crashed-worker leases reclaimed from this partition."""
    total_quarantined: int
    """Cumulative leases moved into quarantine in this partition."""
    total_disposed: int
    """Cumulative quarantined slots returned to the free pool in this partition."""

@final
class BrokerAttachServer:
    """Authenticated Unix domain socket server delivering the broker SHM FD via `SCM_RIGHTS`."""

    def __new__(
        cls,
        socket_path: str,
        secret: bytes | str,
        shm_fd: int,
        shm_size: int = 0,
    ) -> Self: ...
    def serve_one(self, timeout_ms: int = 5000) -> None: ...
    def start(self) -> None: ...
    def stop(self) -> None: ...
    @property
    def socket_path(self) -> str: ...

@final
class BrokerAttachClient:
    """Client helper authenticating over UDS to receive the broker SHM FD."""

    @staticmethod
    def attach(
        socket_path: str,
        secret: bytes | str,
        timeout_ms: int = 5000,
    ) -> tuple[int, int]: ...

@final
class LeaseBroker:
    def __new__(
        cls,
        pool_size: int = 20,
        max_overflow: int = 10,
        stmt_capacity: int = 512,
    ) -> Self: ...
    @staticmethod
    def create_named(
        name: str,
        pool_size: int = 20,
        max_overflow: int = 10,
        stmt_capacity: int = 512,
    ) -> LeaseBroker: ...
    @staticmethod
    def open_named(
        name: str,
        pool_size: int | None = None,
        max_overflow: int | None = None,
        stmt_capacity: int | None = None,
    ) -> LeaseBroker: ...
    @staticmethod
    def open_or_create_named(
        name: str,
        pool_size: int = 20,
        max_overflow: int = 10,
        stmt_capacity: int = 512,
    ) -> tuple[LeaseBroker, bool]: ...
    @staticmethod
    def probe_owner_pid(name: str) -> int | None: ...
    def unlink(self) -> bool: ...
    @property
    def owner_pid(self) -> int | None: ...
    @staticmethod
    def from_fd(fd: int, size: int = 0) -> LeaseBroker: ...
    @staticmethod
    def from_env() -> LeaseBroker | None: ...
    def statement_cache(self) -> StatementCache | None: ...
    def active_leases_for_worker(self, worker_pid: int) -> list[tuple[int, int, int]]: ...
    def quarantine(self, slot_index: int, generation: int) -> None: ...
    def dispose_quarantined(self, slot_index: int, generation: int) -> None: ...
    def quarantined_count(self) -> int: ...
    def reclaim_worker_leases(self, worker_pid: int) -> list[ReclaimedLease]: ...
    def publish_channel(
        self,
        channel: str | bytes,
        payload: bytes,
        timestamp_ns: int | None = None,
        lease_id: str | bytes | None = None,
    ) -> bool: ...
    def drain_channel(
        self,
        channel: str | bytes,
    ) -> list[tuple[str, bytes, int, str | None]]: ...
    def drain_all_channels(self) -> list[tuple[str, bytes, int, str | None]]: ...
    def acquire(
        self,
        worker_pid: int,
        ttl_ns: int = 0,
        timeout_ms: int = 5000,
        bind_key_hash: int = 0,
    ) -> LeaseGrant | None: ...
    def try_acquire(
        self,
        worker_pid: int,
        ttl_ns: int = 0,
        bind_key_hash: int = 0,
    ) -> LeaseGrant | None: ...
    def register_partition(
        self,
        pool_key_hash: int,
        pool_size: int,
        max_overflow: int = 0,
    ) -> int: ...
    def lookup_partition(self, pool_key_hash: int) -> int | None: ...
    def partition_count(self) -> int: ...
    def wake_seq(self) -> int: ...
    def record_timeout(self) -> None: ...
    def wait_for_wake_async(self, expected_seq: int, timeout_ms: int = 25) -> Awaitable[int]: ...
    def partition_stats(self, pool_key_hash: int) -> PartitionStats | None: ...
    def try_acquire_in(
        self,
        partition: int,
        worker_pid: int,
        ttl_ns: int = 0,
        bind_key_hash: int = 0,
    ) -> LeaseGrant | None: ...
    def acquire_in(
        self,
        partition: int,
        worker_pid: int,
        ttl_ns: int = 0,
        timeout_ms: int = 5000,
        bind_key_hash: int = 0,
    ) -> LeaseGrant | None: ...
    def heartbeat(self, slot_index: int, generation: int) -> None: ...
    def release(self, slot_index: int, generation: int) -> bool: ...
    def reap_expired(self) -> int: ...
    def reclaim_worker(self, worker_pid: int) -> int: ...
    def stats(self) -> BrokerStats: ...
    @property
    def pool_size(self) -> int: ...
    @property
    def max_overflow(self) -> int: ...
    @property
    def total_capacity(self) -> int: ...
    @property
    def stmt_capacity(self) -> int: ...
    @property
    def stmt_offset(self) -> int: ...
    @property
    def shm_size(self) -> int: ...
    @property
    def shm_fd(self) -> int | None: ...

@final
class StatementPlan:
    """Compiled SQL statement plan entry stored in `StatementCache`."""

    sql_hash: int
    """64-bit hash of the raw input SQL statement."""
    dialect_tag: int
    """Numeric database dialect discriminator."""
    param_count: int
    """Number of bind parameters extracted from the statement."""
    compiled_sql: bytes
    """UTF-8 bytes of the dialect-rewritten SQL string."""
    param_plan: bytes
    """Serialized parameter ordinal mapping bytes."""

@final
class StatementCacheStats:
    """Hit/miss and eviction counters for a shared-memory `StatementCache`."""

    capacity: int
    """Maximum number of statement plans stored in the cache."""
    hits: int
    """Cumulative cache lookup hits."""
    misses: int
    """Cumulative cache lookup misses."""
    inserts: int
    """Cumulative statement plan insertions."""
    evictions: int
    """Cumulative clock-sweep cache evictions."""

@final
class StatementCache:
    def __new__(cls, capacity: int = 512) -> Self: ...
    @staticmethod
    def create_named(name: str, capacity: int = 512) -> StatementCache: ...
    @staticmethod
    def open_named(name: str, capacity: int = 512) -> StatementCache: ...
    @staticmethod
    def open_or_create_named(name: str, capacity: int = 512) -> tuple[StatementCache, bool]: ...
    def unlink(self) -> bool: ...
    @property
    def owner_pid(self) -> int | None: ...
    def lookup(self, dialect_tag: int, raw_sql: bytes) -> StatementPlan | None: ...
    def insert(
        self,
        dialect_tag: int,
        raw_sql: bytes,
        param_count: int,
        compiled_sql: bytes,
        param_plan: bytes,
    ) -> bool: ...
    def stats(self) -> StatementCacheStats: ...
    def invalidate_all(self) -> None: ...
    @property
    def capacity(self) -> int: ...

@final
class SharedCacheStats:
    """Hit/miss, set, and eviction counters for a shared-memory SharedCache."""

    capacity: int
    """Total slot capacity of the cache."""
    max_entries: int
    """Configured maximum entries in the cache."""
    capacity_bytes: int
    """Total allocated capacity in bytes."""
    hits: int
    """Cumulative cache lookup hits."""
    misses: int
    """Cumulative cache lookup misses."""
    sets: int
    """Cumulative cache set operations."""
    evictions: int
    """Cumulative CLOCK-sweep cache evictions."""
    expirations: int
    """Cumulative expired slot hits."""
    max_value_bytes: int
    """Maximum configured value size in bytes."""
    arena_bytes: int
    """Overflow ring arena size in bytes (0 when inline-only)."""

@final
class SharedCache:
    """Cross-worker POSIX shared-memory key-value cache with optimistic seqlock reads and CLOCK eviction."""

    def __new__(
        cls,
        name: str,
        capacity_bytes: int = 1_048_576,
        max_entries: int = 1024,
        max_value_bytes: int = 856,
        arena_bytes: int = 0,
    ) -> Self: ...
    def get(self, key: str | bytes) -> bytes | None: ...
    def set(
        self,
        key: str | bytes,
        value: str | bytes,
        ttl: float | None = None,
    ) -> bool: ...
    def delete(self, key: str | bytes) -> bool: ...
    def add(
        self,
        key: str | bytes,
        value: str | bytes,
        ttl: float | None = None,
    ) -> bool: ...
    def incr(self, key: str | bytes, delta: int = 1) -> int: ...
    def decr(self, key: str | bytes, delta: int = 1) -> int: ...
    def touch(self, key: str | bytes, ttl: float | None = None) -> bool: ...
    def has_key(self, key: str | bytes) -> bool: ...
    def invalidate_prefix(self, prefix: str | bytes) -> int: ...
    def clear(self) -> None: ...
    def stats(self) -> SharedCacheStats: ...
    def close(self) -> None: ...
    def unlink(self) -> bool: ...
    def attach_lease_table(self, broker: LeaseBroker) -> None: ...
    def drain_invalidations(self, max_frames: int = 64) -> list[bytes]: ...
    @property
    def capacity(self) -> int: ...
    @property
    def max_value_bytes(self) -> int: ...
    @property
    def arena_bytes(self) -> int: ...

@final
class SharedQueue:
    def __new__(
        cls,
        name: str,
        capacity: int = 4096,
        slot_bytes: int = 4096,
    ) -> Self: ...
    @property
    def name(self) -> str: ...
    @property
    def capacity(self) -> int: ...
    @property
    def slot_bytes(self) -> int: ...
    def push(self, payload: bytes) -> int: ...
    def pop(self) -> bytes | None: ...
    def put_record(self, task_id: str, data: bytes) -> bool: ...
    def get_record(self, task_id: str) -> bytes | None: ...
    def delete_record(self, task_id: str) -> bool: ...
    def list_records(self, prefix: str = "") -> list[tuple[str, bytes]]: ...
    def cas_record(
        self,
        task_id: str,
        expected: bytes | None = None,
        data: bytes | None = None,
    ) -> bool: ...
    def wait(self, timeout_ms: int = 100) -> bool: ...
    def wake(self, wake_all_waiters: bool = False) -> None: ...
    def pending_len(self) -> int: ...
    def close(self) -> None: ...
    @staticmethod
    def unlink(name: str) -> None: ...

@final
class BrokerEngineRegistry:
    @staticmethod
    def register(capsule: object) -> int: ...
    @staticmethod
    def registered_tags() -> list[int]: ...
    @staticmethod
    def normalize(dialect_tag: int, sql: str) -> tuple[str, int]: ...
    @staticmethod
    def open_pool(dialect_tag: int, dsn: str, max_size: int) -> int: ...
    @staticmethod
    def execute(dialect_tag: int, pool_id: int, frame: bytes) -> bytes: ...
    @staticmethod
    def close_pool(dialect_tag: int, pool_id: int) -> None: ...

def stable_hash64(data: bytes | str) -> int: ...
def classify_jsonrpc_frame(
    payload: bytes,
) -> tuple[int, str | None, str | None]: ...

@final
class SchemaDigestCache:
    def __new__(cls) -> Self: ...
    @staticmethod
    def compute_schema_digest(bytes: bytes) -> int: ...
    def put(self, key: str, json_bytes: bytes) -> tuple[int, str]: ...
    def get_etag(self, key: str) -> str | None: ...
    def get_bytes(self, key: str) -> bytes | None: ...
    def combined_etag(self) -> str: ...

@final
class CloudSQLDialer:
    def __new__(
        cls,
        instance_uri: str,
        ip_type: str = "PUBLIC",
        iam_auth: bool = True,
    ) -> Self: ...
    @property
    def admin_api_path(self) -> str: ...
    @property
    def server_port(self) -> int: ...
    @property
    def project(self) -> str: ...
    @property
    def region(self) -> str: ...
    @property
    def instance(self) -> str: ...
    @property
    def expected_server_cn(self) -> str: ...
    def generate_ephemeral_keypair(self) -> tuple[str, str]: ...

@final
class AlloyDBDialer:
    def __new__(
        cls,
        cluster_uri: str,
        ip_type: str = "PRIVATE",
        iam_auth: bool = True,
    ) -> Self: ...
    @property
    def server_port(self) -> int: ...
    @property
    def admin_api_path(self) -> str: ...
    @property
    def project(self) -> str: ...
    @property
    def location(self) -> str: ...
    @property
    def cluster(self) -> str: ...
    @property
    def instance(self) -> str: ...
    def encode_metadata_exchange(
        self,
        user_agent: str = "vertebra-db/0.1",
        token: str = "",
    ) -> bytes: ...

@final
class AWSRDSDialer:
    def __new__(
        cls,
        endpoint_host: str,
        port: int | None = None,
        region: str | None = None,
        username: str = "postgres",
    ) -> Self: ...
    @property
    def endpoint_host(self) -> str: ...
    @property
    def port(self) -> int: ...
    @property
    def server_port(self) -> int: ...
    @property
    def region(self) -> str: ...
    @property
    def username(self) -> str: ...
    @property
    def identifier(self) -> str | None: ...
    @property
    def cluster_or_proxy(self) -> str | None: ...
    @property
    def is_cluster_endpoint(self) -> bool: ...
    @property
    def is_proxy_endpoint(self) -> bool: ...
    @property
    def ca_pem(self) -> str: ...
    def sign_iam_token(
        self,
        access_key_id: str,
        secret_access_key: str,
        session_token: str | None = None,
        ttl_seconds: int = 900,
        now_ts: float | None = None,
    ) -> str: ...

@final
class AWSAuroraDSQLDialer:
    def __new__(
        cls,
        endpoint_host: str,
        port: int | None = None,
        region: str | None = None,
        admin: bool = False,
    ) -> Self: ...
    @property
    def endpoint_host(self) -> str: ...
    @property
    def hostname(self) -> str: ...
    @property
    def port(self) -> int: ...
    @property
    def server_port(self) -> int: ...
    @property
    def region(self) -> str: ...
    @property
    def cluster_id(self) -> str | None: ...
    @property
    def admin(self) -> bool: ...
    @property
    def action(self) -> str: ...
    def sign_iam_token(
        self,
        access_key_id: str,
        secret_access_key: str,
        session_token: str | None = None,
        ttl_seconds: int = 900,
        now_ts: float | None = None,
    ) -> str: ...

@final
class AzureEntraDialer:
    def __new__(
        cls,
        endpoint_host: str,
        port: int | None = None,
        engine: str | None = None,
    ) -> Self: ...
    @property
    def endpoint_host(self) -> str: ...
    @property
    def port(self) -> int: ...
    @property
    def server_port(self) -> int: ...
    @property
    def engine(self) -> str: ...
    @property
    def scope(self) -> str: ...
    @property
    def cloud(self) -> str: ...
    @property
    def authority_host(self) -> str: ...
    @property
    def server_name(self) -> str | None: ...

@final
class ArrowCursor:
    """Zero-copy shared-memory Arrow IPC cursor backed by `vertebra-core`."""

    shm_name: str
    """POSIX shared-memory segment name holding the Arrow IPC stream."""
    byte_len: int
    """Length in bytes of the Arrow IPC payload written to the segment."""
    row_count: int
    """Total number of rows encoded across all record batches in the stream."""
    def __new__(cls, shm_name: str, byte_len: int, row_count: int = 0) -> Self: ...
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __arrow_c_schema__(self) -> object: ...
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...
    @property
    def columns(self) -> list[str]: ...
    @staticmethod
    def from_ipc_bytes(payload: Buffer) -> ArrowCursor: ...
    @staticmethod
    def write_ipc_to_shm(shm_name: str, payload: Buffer, row_count: int = 0) -> ArrowCursor: ...
    @staticmethod
    def _allocate_shm_capsule(shm_name: str, payload: bytes) -> tuple[str, int, object]: ...
    @staticmethod
    def _from_shm_capsule(
        shm_name: str | None,
        byte_len: int,
        row_count: int,
        capsule: object,
    ) -> ArrowCursor: ...
    @staticmethod
    def read_ipc_from_shm(shm_name: str) -> bytes: ...
    def read_bytes(self) -> bytes: ...
    def buffer_view(self) -> memoryview: ...
    def to_pyarrow(self) -> Any: ...
    def to_arrow_table(self) -> Any: ...
    def to_polars(self) -> Any: ...
    def to_pylist(self) -> list[dict[str, Any]]: ...
    def to_json_buffer(self, /, status: int = 200) -> RawJsonResponse: ...
    def to_msgpack_buffer(self, /, status: int = 200) -> RawMsgPackResponse: ...
    def to_structs[T](self, /, schema_type: type[T]) -> list[T]: ...
    def release(self) -> bool: ...
    def close(self) -> bool: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None: ...

def aws_rds_root_ca_pem() -> str: ...
def encode_alloydb_metadata_exchange(
    user_agent: str = "vertebra-db/0.1",
    oauth2_token: str = "",
    iam_auth: bool = True,
) -> bytes: ...
def decode_alloydb_metadata_response(data: bytes) -> tuple[int, str]: ...
def strip_pg_jsonb_header(data: bytes) -> bytes: ...
def encode_pg_jsonb(data: bytes) -> bytes: ...
def encode_pgcopy_rows(rows: list[list[bytes | None]]) -> bytes: ...
def decode_pgcopy_rows(data: bytes) -> list[list[bytes | None]]: ...
def parse_tnsnames_ora(contents: str) -> dict[str, str]: ...
def resolve_tns_alias(
    contents: str,
    alias: str,
) -> tuple[str, int, str | None, str | None, str | None] | None: ...
def encode_oracle_vector_f32(values: Buffer | Sequence[float]) -> bytes: ...
def decode_oracle_vector_f32(data: bytes) -> list[float]: ...
def encode_oracle_vector_f64(values: Buffer | Sequence[float]) -> bytes: ...
def decode_oracle_vector_f64(data: bytes) -> list[float]: ...
def encode_oracle_vector_i8(values: Buffer | Sequence[int]) -> bytes: ...
def decode_oracle_vector_i8(data: bytes) -> list[int]: ...
def encode_oracle_vector_binary(bits: Buffer | Sequence[int]) -> bytes: ...
def decode_oracle_vector_binary(data: bytes) -> bytes: ...
def encode_pgvector_f32(values: Buffer | Sequence[float]) -> bytes: ...
def decode_pgvector_f32(data: bytes) -> list[float]: ...
def encode_pgvector_f16(values: Buffer | Sequence[float]) -> bytes: ...
def decode_pgvector_f16(data: bytes) -> list[float]: ...
def encode_pgvector_bit(packed_bytes: Buffer | Sequence[int], bit_len: int) -> bytes: ...
def decode_pgvector_bit(data: bytes) -> tuple[bytes, int]: ...
def encode_oson_payload(data: bytes) -> bytes: ...
def decode_oson_payload(data: bytes) -> bytes: ...
def encode_ttc_session_attrs(
    client_id: str | None = None,
    module: str | None = None,
    action: str | None = None,
    ecid: str | None = None,
) -> bytes: ...
def rewrite_mssql_placeholders(sql: str) -> tuple[str, int]: ...
def duckdb_bootstrap_statements(
    path: str = ":memory:",
    memory_limit_mb: int = 2048,
    threads: int = 4,
    parquet_metadata_cache: bool = False,
    httpfs_connection_caching: bool = False,
    enable_http_metadata_cache: bool = False,
) -> list[str]: ...

@final
class SimilarityMatch:
    index: int
    score: float
    def __new__(cls, index: int, score: float) -> Self: ...
    def __repr__(self, /) -> str: ...

@final
class VectorView:
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __len__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...
    @staticmethod
    def from_f32(values: Sequence[float], normalize: bool = False) -> VectorView: ...
    @staticmethod
    def from_bytes(
        data: bytes,
        dimensions: int,
        dtype: str = "float32",
        scale: float = 1.0,
    ) -> VectorView: ...
    @property
    def dimensions(self) -> int: ...
    @property
    def dtype(self) -> str: ...
    @property
    def nbytes(self) -> int: ...
    @property
    def scale(self) -> float: ...
    def norm(self) -> float: ...
    def truncate(self, dimensions: int, normalize: bool = True) -> VectorView: ...
    def quantize_int8(self) -> VectorView: ...
    def quantize_binary(self) -> VectorView: ...
    def cosine_similarity(self, other: VectorView) -> float: ...
    def dot(self, other: VectorView) -> float: ...
    def hamming_distance(self, other: VectorView) -> int: ...
    def to_list(self) -> list[float]: ...
    def to_bytes(self) -> bytes: ...
    def to_pgvector_bytes(self) -> bytes: ...
    def to_oracle_bytes(self) -> bytes: ...
    def to_sqlite_blob(self) -> bytes: ...

@final
class VectorBatchView:
    def __buffer__(self, flags: int, /) -> memoryview: ...
    def __len__(self, /) -> int: ...
    def __getitem__(self, index: int, /) -> VectorView: ...
    def __repr__(self, /) -> str: ...
    @staticmethod
    def from_f32_rows(
        rows: Sequence[Sequence[float]],
        normalize: bool = False,
        shm: bool = False,
    ) -> VectorBatchView: ...
    @staticmethod
    def from_flat_f32(
        values: Sequence[float],
        count: int,
        dimensions: int,
        normalize: bool = False,
        shm: bool = False,
    ) -> VectorBatchView: ...
    @staticmethod
    def create_shm(
        name: str,
        rows: Sequence[Sequence[float]],
        normalize: bool = False,
    ) -> VectorBatchView: ...
    @staticmethod
    def open_shm(name: str, min_size: int = 4096) -> VectorBatchView: ...
    @property
    def count(self) -> int: ...
    @property
    def dimensions(self) -> int: ...
    @property
    def dtype(self) -> str: ...
    @property
    def nbytes(self) -> int: ...
    @property
    def shm_name(self) -> str | None: ...
    def truncate(self, dimensions: int, normalize: bool = True) -> VectorBatchView: ...
    def quantize_int8(self) -> VectorBatchView: ...
    def quantize_binary(self) -> VectorBatchView: ...
    def top_k(
        self,
        query: VectorView,
        k: int = 10,
        metric: str = "cosine",
    ) -> list[SimilarityMatch]: ...
    def to_list(self) -> list[list[float]]: ...
    def to_bytes(self) -> bytes: ...
    def to_arrow_shm(
        self,
        column_name: str = "embedding",
        *,
        shm_name: str | None = None,
    ) -> ArrowCursor: ...

@final
class VectorCache:
    def __new__(
        cls,
        capacity: int = 4096,
        dimensions: int = 768,
        shm_name: str | None = None,
    ) -> Self: ...
    @property
    def capacity(self) -> int: ...
    @property
    def dimensions(self) -> int: ...
    @property
    def hits(self) -> int: ...
    @property
    def misses(self) -> int: ...
    def lookup(self, model: str, task: str, text: str) -> VectorView | None: ...
    def insert(self, model: str, task: str, text: str, vector: VectorView) -> None: ...
    def similarity_search(
        self,
        query: VectorView,
        k: int = 10,
        metric: str = "cosine",
    ) -> list[SimilarityMatch]: ...

@final
class StaticTextEmbedder:
    def __new__(
        cls,
        vocab: dict[str, int] | None = None,
        weights: Sequence[Sequence[float]] | None = None,
        vocab_size: int = 8192,
        dimensions: int = 256,
        seed: int = 42,
    ) -> Self: ...
    @property
    def dimensions(self) -> int: ...
    @property
    def vocab_size(self) -> int: ...
    def embed_text(self, text: str, dimensions: int | None = None) -> VectorView: ...
    def embed_batch(
        self,
        texts: Sequence[str],
        dimensions: int | None = None,
    ) -> VectorBatchView: ...

def format_gemma_prompt(task: str, text: str, title: str | None = None) -> str: ...
def splice_prefix_tokens(
    prefix_ids: Sequence[int],
    doc_ids: Sequence[int],
    eos_id: int | None = None,
    max_seq_len: int = 2048,
) -> list[int]: ...
def encode_gemini_embed_grpc_frame(
    model: str,
    texts: Sequence[str],
    task: str | None = None,
    titles: Sequence[str | None] | None = None,
    output_dimensionality: int | None = None,
) -> bytes: ...
def encode_gemini_embed_contents_grpc_frame(
    model: str,
    contents: Sequence[Sequence[tuple[Literal["text", "inline_data", "file_data"], str, str | bytes]]],
    task: str | None = None,
    titles: Sequence[str | None] | None = None,
    output_dimensionality: int | None = None,
) -> bytes: ...
def encode_gemini_embed_grpc_response_frame(batch: VectorBatchView) -> bytes: ...
def decode_gemini_embed_grpc_frame_to_batch(
    frame: bytes,
    dimensions: int | None = None,
    normalize: bool = True,
) -> VectorBatchView: ...
def snake_case(value: str) -> str: ...
def camelize(value: str) -> str: ...
def pascalize(value: str) -> str: ...
def kebabize(value: str) -> str: ...
def slugify(value: str, separator: str = "-") -> str: ...
def quote_identifier(identifier: str) -> str: ...
def quote_backtick_identifier(identifier: str) -> str: ...
def quote_bracket_identifier(identifier: str) -> str: ...
def quote_dialect_identifier(identifier: str, dialect: str = "ansi") -> str: ...
def split_qualified_identifier(
    identifier: str,
    *,
    quote_chars: str = '"`',
    allow_bracket_quotes: bool = True,
) -> list[str]: ...
def normalize_identifier(identifier: str, dialect: str | None = None) -> str: ...
def validate_identifier(
    identifier: str,
    field_name: str = "identifier",
    *,
    allow_dots: bool = True,
    allow_hyphens: bool = False,
) -> str: ...
def truncate_utf8_bytes(value: str, max_bytes: int) -> str: ...
def truncate(value: str, max_chars: int, *, suffix: str = "...") -> str: ...
def humanize(value: str, *, capitalize: bool = True) -> str: ...
def titleize(value: str) -> str: ...
def pluralize(word: str, count: int | None = None, *, include_count: bool = False) -> str: ...
def singularize(word: str) -> str: ...
def ordinalize(value: int) -> str: ...
def humanize_bytes(num_bytes: int, *, binary: bool = True, precision: int = 1) -> str: ...
def parse_bytes(value: str) -> int: ...
def humanize_duration(seconds: float, *, precision: int = 1) -> str: ...
def parse_duration(value: str) -> float: ...
def humanize_number(value: float, *, precision: int = 1) -> str: ...
def humanize_rate(
    count: float,
    seconds: float = 1.0,
    *,
    unit: str = "req",
    precision: int = 1,
) -> str: ...
def uuid4_u128() -> int: ...
def uuid4_str() -> str: ...
def uuid4_hex() -> str: ...
def uuid7_u128() -> int: ...
def uuid7_str() -> str: ...
def nanoid_generate(size: int = 21) -> str: ...

class TaskPanicError(RuntimeError):
    """Raised when a Rust background task panics before producing a result."""

class DatabaseError(VertebraError):
    """Base error raised for database driver, wire-protocol, or query execution failures."""

    sqlstate: str | None
    """Canonical five-character SQLSTATE code when reported by the engine or transport."""
    vendor_code: int | None
    """Engine-specific numeric error code when reported by the backend."""
    is_transient: bool
    """Whether retrying the failed operation or transaction on a fresh connection may succeed."""

class InterfaceError(DatabaseError):
    """Raised when a driver interface, configuration, or connection handle is misused locally."""

class DataError(DatabaseError):
    """Raised for value range, division-by-zero, encoding, or scalar cardinality errors."""

class NotFoundError(DataError, ValueError):
    """Raised by `select_one` or `select_value` when a query returns zero rows."""

class OperationalError(DatabaseError):
    """Raised for database operational failures outside direct application control."""

class ConnectionFailure(OperationalError):
    """Transient transport, socket, TLS dial, or lost-connection error."""

class PoolExhaustedError(OperationalError):
    """Transient error raised when a connection or lease pool times out acquiring a slot."""

class QueryCancelledError(OperationalError):
    """Raised when an active statement is cancelled by user request or statement timeout (`57014`)."""

class SerializationFailure(OperationalError):
    """Transient serialization or deadlock failure (`40001`); retry the whole transaction."""

class IntegrityError(DatabaseError):
    """Raised when a relational integrity constraint (unique, foreign-key, check, not-null) fails."""

class InternalError(DatabaseError):
    """Raised when the database engine reports an internal state or cursor synchronization error."""

class ProgrammingError(DatabaseError):
    """Raised for SQL syntax errors, missing tables/columns, or invalid parameter bindings."""

class NotSupportedError(DatabaseError):
    """Raised when a requested capability or SQL feature is not supported by the database engine."""

class GoogleCloudError(VertebraError):
    """Error returned by a Google Cloud client; carries the canonical gRPC status in `code`, `code_name`, `message`, `http_status`, `retry_delay_ms`, and `reason`."""

    code: int
    """Canonical gRPC status code (`0..=16`)."""
    code_name: str
    """Uppercase canonical gRPC status name."""
    message: str
    """Human-readable error message returned by the Google Cloud service or transport."""
    http_status: int | None
    """HTTP status code when the error originated from a REST endpoint."""
    retry_delay_ms: int | None
    """Server-advised backoff delay in milliseconds extracted from `google.rpc.RetryInfo`."""
    reason: str | None
    """Structured machine-readable reason extracted from `google.rpc.ErrorInfo`."""

class GoogleCloudAuthError(GoogleCloudError, OperationalError):
    """Credentials could not be obtained or were rejected."""

class SpannerError(GoogleCloudError, DatabaseError):
    """Error returned by a Cloud Spanner operation."""

class SpannerAbortedError(SpannerError, SerializationFailure):
    """Spanner aborted the transaction; the whole transaction can be retried."""

class BigQueryError(GoogleCloudError, DatabaseError):
    """Error returned by a BigQuery operation."""

class BigQueryRowError(BigQueryError, DataError):
    """BigQuery Storage Write rejected rows; see `row_errors`."""

    row_errors: Sequence[dict[str, object]]
    """Rejected {"index": int, "code": int, "message": str} row error dictionaries reported by BigQuery Storage Write."""

@final
class ReadyAwaitable[T]:
    """Awaitable that is already complete with a value or an error."""

    def __await__(self) -> Generator[object, None, T]: ...
    def __iter__(self) -> Self: ...
    def __next__(self) -> object: ...

@final
class TaskAwaitable[T]:
    def __await__(self) -> Generator[object, None, T]: ...

@final
class GcpTokenSnapshot:
    def __new__(
        cls,
        *,
        access_token: str,
        expires_at_unix_ms: int,
        generation: int,
        quota_project_id: str | None = None,
    ) -> GcpTokenSnapshot: ...
    @property
    def access_token(self) -> str: ...
    @property
    def expires_at_unix_ms(self) -> int: ...
    @property
    def generation(self) -> int: ...
    @property
    def quota_project_id(self) -> str | None: ...
    def __repr__(self) -> str: ...

@final
class SyncGcpTokenCache:
    def __new__(
        cls,
        options: dict[str, str] | None = None,
        scopes: Sequence[str] | None = None,
        *,
        allow_ambient_adc: bool = True,
    ) -> SyncGcpTokenCache: ...
    def to_async(self) -> AsyncGcpTokenCache: ...
    def _capsule(self) -> object: ...
    @property
    def generation(self) -> int: ...
    @property
    def refresh_skew_ms(self) -> int: ...
    @property
    def has_service_account_key(self) -> bool: ...
    @property
    def service_account_email(self) -> str | None: ...
    @property
    def project_id(self) -> str | None: ...
    @property
    def quota_project_id(self) -> str | None: ...
    @property
    def target_service_account(self) -> str | None: ...
    @property
    def principal(self) -> str | None: ...
    def needs_refresh(self, *, now_unix_ms: int | None = None) -> bool: ...
    def invalidate(self, failed_generation: int) -> None: ...
    def sign_jwt_for_audience(self, audience: str) -> str: ...
    def get_token(self, *, force_refresh: bool = False) -> GcpTokenSnapshot: ...

@final
class AsyncGcpTokenCache:
    def __new__(
        cls,
        options: dict[str, str] | None = None,
        scopes: Sequence[str] | None = None,
        *,
        allow_ambient_adc: bool = True,
    ) -> AsyncGcpTokenCache: ...
    def to_sync(self) -> SyncGcpTokenCache: ...
    def _capsule(self) -> object: ...
    @property
    def generation(self) -> int: ...
    @property
    def refresh_skew_ms(self) -> int: ...
    @property
    def has_service_account_key(self) -> bool: ...
    @property
    def service_account_email(self) -> str | None: ...
    @property
    def project_id(self) -> str | None: ...
    @property
    def quota_project_id(self) -> str | None: ...
    @property
    def target_service_account(self) -> str | None: ...
    @property
    def principal(self) -> str | None: ...
    def needs_refresh(self, *, now_unix_ms: int | None = None) -> bool: ...
    def invalidate(self, failed_generation: int) -> None: ...
    def sign_jwt_for_audience(self, audience: str) -> str: ...
    def get_token(self, *, force_refresh: bool = False) -> TaskAwaitable[GcpTokenSnapshot]: ...

def gcp_http2_post_sync(
    url: str,
    headers: dict[str, str],
    body: bytes,
    timeout_ms: int = 30000,
) -> tuple[int, dict[str, str], bytes]: ...
def gcp_http2_post_async(
    url: str,
    headers: dict[str, str],
    body: bytes,
    timeout_ms: int = 30000,
) -> TaskAwaitable[tuple[int, dict[str, str], bytes]]: ...
def gcp_http2_request_sync(
    method: str,
    url: str,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_ms: int = 30000,
) -> tuple[int, dict[str, str], bytes]: ...
def gcp_http2_request_async(
    method: str,
    url: str,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_ms: int = 30000,
) -> TaskAwaitable[tuple[int, dict[str, str], bytes]]: ...

@final
class GcpIdTokenSnapshot:
    def __new__(
        cls,
        *,
        id_token: str,
        audience: str,
        expires_at_unix_ms: int,
        generation: int,
    ) -> GcpIdTokenSnapshot: ...
    @property
    def id_token(self) -> str: ...
    @property
    def audience(self) -> str: ...
    @property
    def expires_at_unix_ms(self) -> int: ...
    @property
    def generation(self) -> int: ...
    def __repr__(self) -> str: ...

@final
class SyncGcpIdTokenCache:
    def __new__(
        cls,
        options: dict[str, str] | None = None,
        *,
        allow_ambient_adc: bool = True,
    ) -> SyncGcpIdTokenCache: ...
    @property
    def generation(self) -> int: ...
    @property
    def refresh_skew_ms(self) -> int: ...
    def needs_refresh(self, audience: str, *, now_unix_ms: int | None = None) -> bool: ...
    def invalidate(self, audience: str, failed_generation: int) -> None: ...
    def to_async(self) -> AsyncGcpIdTokenCache: ...
    def get_token(self, audience: str, *, force_refresh: bool = False) -> GcpIdTokenSnapshot: ...

@final
class AsyncGcpIdTokenCache:
    def __new__(
        cls,
        options: dict[str, str] | None = None,
        *,
        allow_ambient_adc: bool = True,
    ) -> AsyncGcpIdTokenCache: ...
    @property
    def generation(self) -> int: ...
    @property
    def refresh_skew_ms(self) -> int: ...
    def needs_refresh(self, audience: str, *, now_unix_ms: int | None = None) -> bool: ...
    def invalidate(self, audience: str, failed_generation: int) -> None: ...
    def to_sync(self) -> SyncGcpIdTokenCache: ...
    def get_token(self, audience: str, *, force_refresh: bool = False) -> TaskAwaitable[GcpIdTokenSnapshot]: ...

def pubsub_publish(
    topic: str,
    payload: Buffer | str,
    idempotency_key: str | None = None,
) -> int | None: ...
def discovery_publish(
    path: str,
    body: Buffer,
    content_type: str,
    etag: str = "",
    headers: Sequence[tuple[str, str]] | None = None,
    preflight_headers: Sequence[tuple[str, str]] | None = None,
) -> bool: ...
def discovery_withdraw(path: str, etag: str = "") -> bool: ...
def realtime_grant_put(
    digest: bytes,
    mount: str,
    audience: str,
    origin: str,
    topic: str,
    session: Buffer,
    expires_at_ms: int,
    session_expires_at_ms: int,
) -> bool: ...

@final
class WebTransportStream:
    @property
    def stream_id(self) -> int: ...
    def recv(self, /, max_bytes: int = 65536) -> TaskAwaitable[bytes]: ...
    def send(self, /, data: Buffer) -> TaskAwaitable[None]: ...
    def finish(self, /) -> TaskAwaitable[None]: ...

@final
class WebTransportSession:
    @property
    def session_id(self) -> int: ...
    @property
    def path(self) -> str: ...
    @property
    def headers(self) -> list[tuple[bytes, bytes]]: ...
    def accept_bi(self, /) -> TaskAwaitable[WebTransportStream]: ...
    def open_bi(self, /) -> TaskAwaitable[WebTransportStream]: ...
    def recv_datagram(self, /) -> TaskAwaitable[bytes]: ...
    def send_datagram(self, /, data: Buffer) -> None: ...
    def close(self, /, error_code: int = 0, reason: str = "") -> TaskAwaitable[None]: ...

def register_webtransport_handler(
    handler: Callable[[WebTransportSession], Awaitable[None] | None] | None = None,
    loop: asyncio.AbstractEventLoop | None = None,
) -> None: ...

@final
class _SyntheticWebTransportStreamPeer:
    @property
    def stream_id(self) -> int: ...
    def push_data(self, /, data: Buffer) -> None: ...
    def finish_input(self, /) -> None: ...
    def take_written(self, /) -> bytes: ...
    def is_finished(self, /) -> bool: ...

@final
class _SyntheticWebTransportPeer:
    def push_client_stream(self, /, stream_id: int = 8) -> _SyntheticWebTransportStreamPeer: ...
    def pop_server_stream(self, /) -> _SyntheticWebTransportStreamPeer | None: ...
    def push_datagram(self, /, data: Buffer) -> None: ...
    def pop_sent_datagram(self, /) -> bytes | None: ...
    def closed_info(self, /) -> tuple[bool, int | None, str | None]: ...
    def close_from_peer(self, /) -> None: ...

def _synthetic_webtransport_pair(
    session_id: int = 4,
    path: str = "/wt",
    headers: Sequence[tuple[bytes, bytes]] | None = None,
    submit_to_bridge: bool = False,
) -> tuple[WebTransportSession | bool, _SyntheticWebTransportPeer]: ...

type _Headers = Mapping[str, str] | Sequence[tuple[str, str]]
type _ProviderDialect = Literal[
    "openai_chat",
    "responses",
    "anthropic",
    "ollama_ndjson",
    "bedrock_eventstream",
    "gemini_generate_content",
    "gemini_interactions",
]

class HttpClientError(VertebraError):
    """Raised when an outbound HTTP request fails."""

class HttpConnectError(HttpClientError, ConnectionError):
    """Raised when DNS resolution, TCP, or TLS setup fails or the connection resets."""

class HttpTimeoutError(HttpClientError, TimeoutError):
    """Raised when a connect, read, or whole-request deadline passes."""

class HttpPoolTimeoutError(HttpClientError):
    """Raised when no in-flight request permit frees up within the pool timeout."""

class HttpAddressDeniedError(HttpClientError, ValueError):
    """Raised when the client's address policy rejects every resolved address."""

class HttpResponseTooLargeError(HttpClientError, ValueError):
    """Raised when a buffered response body exceeds the configured limit."""

class HttpStatusError(HttpClientError):
    """Raised by ``HttpResponse.raise_for_status`` for a 4xx or 5xx status."""

    status_code: int
    def __init__(self, message: str, status_code: int) -> None: ...

class ProviderHttpError(HttpClientError):
    """Provider HTTP failure with an observable retry status and redacted message."""

    status_code: int
    def __init__(self, status_code: int) -> None: ...

class ProviderStreamError(HttpClientError, ValueError):
    """Raised when a model provider stream violates its protocol or framing bounds."""

@final
class HttpResponse:
    """Fully read HTTP response."""

    def __new__(
        cls,
        status: int,
        headers: _Headers | None = None,
        content: Buffer | None = None,
        *,
        http_version: str = "HTTP/1.1",
    ) -> Self: ...
    @property
    def status(self) -> int: ...
    @property
    def http_version(self) -> str: ...
    @property
    def headers(self) -> list[tuple[str, str]]: ...
    @property
    def content(self) -> bytes: ...
    def header(self, name: str, default: str | None = None) -> str | None: ...
    def raise_for_status(self) -> None: ...

@final
class HttpResponseStream:
    """Response whose body is read chunk by chunk or as Server-Sent Events."""

    @property
    def status(self) -> int: ...
    @property
    def http_version(self) -> str: ...
    @property
    def headers(self) -> list[tuple[str, str]]: ...
    def header(self, name: str, default: str | None = None) -> str | None: ...
    def next_chunk(self) -> Awaitable[bytes | None]: ...
    def next_events(self) -> Awaitable[list[tuple[str | None, str]] | None]: ...
    def read(self) -> Awaitable[bytes]: ...
    def close(self) -> None: ...
    def __aenter__(self) -> Awaitable[Self]: ...
    def __aexit__(
        self,
        _exc_type: type[BaseException] | None = None,
        _exc: BaseException | None = None,
        _tb: TracebackType | None = None,
    ) -> Awaitable[None]: ...

@final
class AWSSigV4:
    """AWS Signature Version 4 credentials applied at send time."""

    def __new__(
        cls,
        service: str,
        region: str,
        access_key_id: str,
        secret_access_key: str,
        session_token: str | None = None,
    ) -> Self: ...

@final
class ProviderToolCall:
    """One completed tool call; ``arguments`` holds JSON object bytes."""

    @property
    def call_id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def arguments(self) -> bytes: ...

@final
class ProviderStreamSummary:
    """Terminal result of a provider stream."""

    @property
    def finish_reason(self) -> str | None: ...
    @property
    def response_model(self) -> str | None: ...
    @property
    def usage(self) -> tuple[int, int, int, int, int | None] | None: ...
    @property
    def cost_usd(self) -> float | None: ...
    @property
    def complete(self) -> bool: ...
    @property
    def tool_calls(self) -> list[ProviderToolCall]: ...
    @property
    def replay(self) -> bytes | None: ...
    @property
    def continuation_token(self) -> str | None: ...

@final
class ProviderDeltaBatch:
    """Every delta ready at one wake, and the summary once the stream ends."""

    @property
    def deltas(self) -> list[tuple[Literal["delta", "thought"], str]]: ...
    @property
    def first(self) -> bool: ...
    @property
    def summary(self) -> ProviderStreamSummary | None: ...
    def __len__(self) -> int: ...

@final
class ProviderStream:
    """Single-consumer native model provider stream."""

    def next_batch(self) -> Awaitable[ProviderDeltaBatch]: ...
    def close(self) -> None: ...
    @property
    def closed(self) -> bool: ...

@final
class AsyncHttpClient:
    """Pooled asynchronous HTTP client shared across event loops.

    ``address_policy`` limits the addresses the client connects to: ``"any"`` (default),
    ``"public"`` (globally routable only), or ``"private"`` (also private and loopback, but
    never link-local such as ``169.254.169.254``, multicast, unspecified, or broadcast).
    The policy applies to IP literals, resolved addresses, and redirect targets. Under
    ``"public"`` and ``"private"`` the client ignores ``HTTP_PROXY``, ``HTTPS_PROXY``, and
    ``ALL_PROXY`` even when ``trust_env`` is true, because a proxy would resolve the target
    host outside the policy.
    """

    def __new__(
        cls,
        *,
        http2: bool = True,
        http2_prior_knowledge: bool = False,
        max_connections: int = 256,
        pool_max_idle_per_host: int = 32,
        pool_idle_timeout_s: float = 90.0,
        pool_timeout_s: float = 10.0,
        connect_timeout_s: float = 10.0,
        read_timeout_s: float = 120.0,
        timeout_s: float | None = None,
        http2_keep_alive_interval_s: float | None = 30.0,
        follow_redirects: bool = False,
        max_redirects: int = 5,
        max_response_bytes: int = 67108864,
        default_headers: _Headers | None = None,
        trust_env: bool = True,
        ca_certificates: bytes | None = None,
        address_policy: Literal["any", "public", "private"] = "any",
        user_agent: str | None = None,
    ) -> Self: ...
    @property
    def closed(self) -> bool: ...
    @property
    def address_policy(self) -> Literal["any", "public", "private"]: ...
    @property
    def follow_redirects(self) -> bool: ...
    def request(
        self,
        method: str,
        url: str,
        *,
        headers: _Headers | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> TaskAwaitable[HttpResponse]: ...
    def stream(
        self,
        method: str,
        url: str,
        *,
        headers: _Headers | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> TaskAwaitable[HttpResponseStream]: ...
    def provider_stream(
        self,
        url: str,
        *,
        headers: _Headers,
        body: Buffer,
        dialect: _ProviderDialect,
        variant: str | None = None,
        aws_sigv4: AWSSigV4 | None = None,
        max_frame_bytes: int = 16777216,
        max_buffered_bytes: int = 1048576,
        timeout_s: float | None = None,
    ) -> ProviderStream: ...
    def to_sync(self) -> SyncHttpClient: ...
    def close(self) -> None: ...

@final
class SyncHttpClient:
    """Pooled blocking HTTP client; releases the GIL while waiting.

    ``address_policy`` limits the addresses the client connects to: ``"any"`` (default),
    ``"public"`` (globally routable only), or ``"private"`` (also private and loopback, but
    never link-local such as ``169.254.169.254``, multicast, unspecified, or broadcast).
    The policy applies to IP literals, resolved addresses, and redirect targets. Under
    ``"public"`` and ``"private"`` the client ignores ``HTTP_PROXY``, ``HTTPS_PROXY``, and
    ``ALL_PROXY`` even when ``trust_env`` is true, because a proxy would resolve the target
    host outside the policy.
    """

    def __new__(
        cls,
        *,
        http2: bool = True,
        http2_prior_knowledge: bool = False,
        max_connections: int = 256,
        pool_max_idle_per_host: int = 32,
        pool_idle_timeout_s: float = 90.0,
        pool_timeout_s: float = 10.0,
        connect_timeout_s: float = 10.0,
        read_timeout_s: float = 120.0,
        timeout_s: float | None = None,
        http2_keep_alive_interval_s: float | None = 30.0,
        follow_redirects: bool = False,
        max_redirects: int = 5,
        max_response_bytes: int = 67108864,
        default_headers: _Headers | None = None,
        trust_env: bool = True,
        ca_certificates: bytes | None = None,
        address_policy: Literal["any", "public", "private"] = "any",
        user_agent: str | None = None,
    ) -> Self: ...
    @property
    def closed(self) -> bool: ...
    @property
    def address_policy(self) -> Literal["any", "public", "private"]: ...
    @property
    def follow_redirects(self) -> bool: ...
    def request(
        self,
        method: str,
        url: str,
        *,
        headers: _Headers | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> HttpResponse: ...
    def to_async(self) -> AsyncHttpClient: ...
    def close(self) -> None: ...
