"""Type stubs for the ``vertebra.extensions.wire._native`` PyO3 extension module."""

from collections.abc import Callable, Mapping, Sequence
from typing import Any, final

FREE_THREADED: bool
GIL_USED: bool
__version__: str

__all__ = [
    "FREE_THREADED",
    "GIL_USED",
    "DeltaSharingServerHandle",
    "FlightServerHandle",
    "FlightSqlServerHandle",
    "PgWireServerHandle",
    "__version__",
]

@final
class PgWireServerHandle:
    """Free-threaded native handle managing an embedded PGWire v3.0 server lifecycle."""

    def __new__(
        cls,
        host: str = "127.0.0.1",
        port: int = 5432,
        *,
        auth_mode: str = "trust",
        users: Mapping[str, str] | None = None,
        scram_iterations: int = ...,
        tls_cert_path: str | None = None,
        tls_key_path: str | None = None,
        tls_client_ca_path: str | None = None,
        require_tls: bool = False,
        max_connections: int = 1024,
        max_message_bytes: int = ...,
        default_batch_rows: int = 1024,
        server_version: str = "16.0 (Vertebra)",
        query_callback: Callable[..., Any] | None = None,
    ) -> PgWireServerHandle: ...
    def start(self) -> str: ...
    def stop(self) -> None: ...
    @property
    def local_addr(self) -> str | None: ...
    @property
    def is_running(self) -> bool: ...
    @property
    def host(self) -> str: ...
    @property
    def port(self) -> int: ...
    def __repr__(self) -> str: ...

@final
class DeltaSharingServerHandle:
    """Free-threaded native handle managing an embedded Delta Sharing REST server lifecycle."""

    def __new__(
        cls,
        host: str = "127.0.0.1",
        port: int = 8080,
        *,
        path_prefix: str = "",
        presign_ttl_secs: int = ...,
        max_request_body_bytes: int = ...,
        max_connections: int = 1024,
        tls_cert_path: str | None = None,
        tls_key_path: str | None = None,
        bearer_tokens: Sequence[str] | None = None,
        share_profile_json: str | None = None,
        jwks_uri: str | None = None,
        static_jwks_json: str | None = None,
        presign_backend: str = "hmac",
        hmac_secret: bytes | None = None,
        hmac_base_url: str | None = None,
        s3_bucket: str | None = None,
        s3_region: str | None = None,
        s3_access_key_id: str | None = None,
        s3_secret_access_key: str | None = None,
        s3_session_token: str | None = None,
        s3_endpoint: str | None = None,
        s3_virtual_hosted_style: bool = True,
        gcs_bucket: str | None = None,
        gcs_service_account_email: str | None = None,
        gcs_private_key_pem: str | None = None,
        gcs_endpoint: str | None = None,
        azure_account: str | None = None,
        azure_container: str | None = None,
        azure_access_key_b64: str | None = None,
        azure_endpoint: str | None = None,
        oci_region: str | None = None,
        oci_namespace: str | None = None,
        oci_bucket: str | None = None,
        oci_par_token: str | None = None,
        oci_endpoint: str | None = None,
        shares_json: str | None = None,
    ) -> DeltaSharingServerHandle: ...
    def start(self) -> str: ...
    def stop(self) -> None: ...
    @property
    def local_addr(self) -> str | None: ...
    @property
    def is_running(self) -> bool: ...
    @property
    def host(self) -> str: ...
    @property
    def port(self) -> int: ...
    def __repr__(self) -> str: ...

@final
class FlightServerHandle:
    """Free-threaded native handle managing an embedded Apache Arrow Flight server lifecycle."""

    def __new__(
        cls,
        host: str = "127.0.0.1",
        port: int = 8815,
        *,
        enable_h2c: bool = False,
        tls_cert_path: str | None = None,
        tls_key_path: str | None = None,
        tls_client_ca_path: str | None = None,
        jwks_uri: str | None = None,
        static_jwks_json: str | None = None,
        jwks_issuers: Sequence[str] | None = None,
        jwks_audiences: Sequence[str] | None = None,
        jwks_algorithms: Sequence[str] | None = None,
        max_decoding_message_size: int = ...,
        max_encoding_message_size: int = ...,
        stream_buffer_batches: int = ...,
        max_connections: int = ...,
        do_get_callback: Callable[..., Any] | None = None,
        get_flight_info_callback: Callable[..., Any] | None = None,
        list_flights_callback: Callable[..., Any] | None = None,
        do_put_callback: Callable[..., Any] | None = None,
        do_exchange_callback: Callable[..., Any] | None = None,
        list_actions_callback: Callable[..., Any] | None = None,
        do_action_callback: Callable[..., Any] | None = None,
        handshake_callback: Callable[..., Any] | None = None,
    ) -> FlightServerHandle: ...
    def start(self) -> str: ...
    def stop(self) -> None: ...
    @property
    def local_addr(self) -> str | None: ...
    @property
    def is_running(self) -> bool: ...
    @property
    def host(self) -> str: ...
    @property
    def port(self) -> int: ...
    def __repr__(self) -> str: ...

@final
class FlightSqlServerHandle:
    """Free-threaded native handle managing an embedded Apache Arrow Flight SQL server lifecycle."""

    def __new__(
        cls,
        host: str = "127.0.0.1",
        port: int = 8815,
        *,
        enable_h2c: bool = False,
        tls_cert_path: str | None = None,
        tls_key_path: str | None = None,
        tls_client_ca_path: str | None = None,
        jwks_uri: str | None = None,
        static_jwks_json: str | None = None,
        jwks_issuers: Sequence[str] | None = None,
        jwks_audiences: Sequence[str] | None = None,
        jwks_algorithms: Sequence[str] | None = None,
        max_decoding_message_size: int = ...,
        max_encoding_message_size: int = ...,
        stream_buffer_batches: int = ...,
        max_connections: int = ...,
        max_prepared_statements: int = ...,
        prepared_statement_ttl_secs: int = ...,
        server_name: str = "Vertebra Flight SQL",
        query_callback: Callable[..., Any] | None = None,
        prepare_callback: Callable[..., Any] | None = None,
        catalogs: Sequence[str] | None = None,
        schemas: Sequence[tuple[str, str]] | None = None,
        tables: Sequence[Mapping[str, Any]] | None = None,
        table_types: Sequence[str] | None = None,
    ) -> FlightSqlServerHandle: ...
    def start(self) -> str: ...
    def stop(self) -> None: ...
    @property
    def local_addr(self) -> str | None: ...
    @property
    def is_running(self) -> bool: ...
    @property
    def host(self) -> str: ...
    @property
    def port(self) -> int: ...
    def __repr__(self) -> str: ...
