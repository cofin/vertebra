"""Delta Sharing REST server configuration, `.share` profile model, and async lifecycle facade."""

import asyncio
from collections.abc import Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self

import msgspec

from vertebra.extensions.wire import ensure_native_module
from vertebra.utils.serializers import encode_json

if TYPE_CHECKING:
    from vertebra.extensions.wire._native import DeltaSharingServerHandle

__all__ = (
    "DeltaSharingConfig",
    "DeltaSharingPresignConfig",
    "DeltaSharingProfile",
    "DeltaSharingServer",
)

PresignBackendKind = Literal["hmac", "s3", "gcs", "azure", "oci"]


class DeltaSharingProfile(msgspec.Struct, frozen=True):
    """Delta Sharing version-1 ``.share`` credential profile with redacted token repr."""

    endpoint: str
    bearer_token: str
    share_credentials_version: int = 1
    expiration_time: str | None = None

    def __post_init__(self) -> None:
        """Validate profile version, endpoint, and non-empty bearer token."""
        if self.share_credentials_version != 1:
            msg = f"Unsupported share_credentials_version {self.share_credentials_version}; expected 1"
            raise ValueError(msg)
        if not self.endpoint.strip():
            msg = "DeltaSharingProfile.endpoint must not be empty"
            raise ValueError(msg)
        if not self.bearer_token.strip():
            msg = "DeltaSharingProfile.bearer_token must not be empty"
            raise ValueError(msg)

    def to_json(self) -> str:
        """Serialize this profile to the standard Delta Sharing camelCase JSON document."""
        payload: dict[str, Any] = {
            "shareCredentialsVersion": self.share_credentials_version,
            "endpoint": self.endpoint,
            "bearerToken": self.bearer_token,
        }
        if self.expiration_time is not None:
            payload["expirationTime"] = self.expiration_time
        return encode_json(payload)

    def __repr__(self) -> str:
        """Return a redacted representation omitting ``bearer_token``."""
        return (
            f"DeltaSharingProfile(share_credentials_version={self.share_credentials_version}, "
            f"endpoint={self.endpoint!r}, bearer_token='<redacted>', "
            f"expiration_time={self.expiration_time!r})"
        )


class DeltaSharingPresignConfig(msgspec.Struct, frozen=True):
    """Multi-cloud URL presigning configuration for ``DeltaSharingServer`` with redacted secrets."""

    backend: PresignBackendKind = "hmac"
    hmac_secret: bytes | None = None
    hmac_base_url: str | None = None
    s3_bucket: str | None = None
    s3_region: str | None = None
    s3_access_key_id: str | None = None
    s3_secret_access_key: str | None = None
    s3_session_token: str | None = None
    s3_endpoint: str | None = None
    s3_virtual_hosted_style: bool = True
    gcs_bucket: str | None = None
    gcs_service_account_email: str | None = None
    gcs_private_key_pem: str | None = None
    gcs_endpoint: str | None = None
    azure_account: str | None = None
    azure_container: str | None = None
    azure_access_key_b64: str | None = None
    azure_endpoint: str | None = None
    oci_region: str | None = None
    oci_namespace: str | None = None
    oci_bucket: str | None = None
    oci_par_token: str | None = None
    oci_endpoint: str | None = None

    def __post_init__(self) -> None:
        """Validate that the selected presign backend is recognized."""
        backend_value: object = self.backend
        if backend_value not in {"hmac", "s3", "gcs", "azure", "oci"}:
            msg = f"Unsupported presign backend: {backend_value!r}"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting all signing keys and tokens."""
        return (
            f"DeltaSharingPresignConfig(backend={self.backend!r}, "
            f"s3_bucket={self.s3_bucket!r}, gcs_bucket={self.gcs_bucket!r}, "
            f"azure_account={self.azure_account!r}, oci_bucket={self.oci_bucket!r}, "
            f"secrets='<redacted>')"
        )


class DeltaSharingConfig(msgspec.Struct, frozen=True):
    """Immutable server configuration for ``DeltaSharingServer`` with redacted auth tokens."""

    host: str = "127.0.0.1"
    port: int = 8080
    path_prefix: str = ""
    presign_ttl_secs: int = 900
    max_request_body_bytes: int = 1_048_576
    max_connections: int = 1024
    tls_cert_path: str | None = None
    tls_key_path: str | None = None
    bearer_tokens: tuple[str, ...] = ()
    profile: DeltaSharingProfile | None = None
    jwks_uri: str | None = None
    static_jwks_json: str | None = None
    presign: DeltaSharingPresignConfig = msgspec.field(default_factory=DeltaSharingPresignConfig)

    def __post_init__(self) -> None:
        """Validate port, presign TTL bounds, connection limits, and TLS pairing."""
        if not (0 <= self.port <= 65_535):
            msg = f"port must be in 0..=65535, got {self.port}"
            raise ValueError(msg)
        if not (1 <= self.presign_ttl_secs <= 604_800):
            msg = f"presign_ttl_secs must be in 1..=604800, got {self.presign_ttl_secs}"
            raise ValueError(msg)
        if self.max_connections < 1:
            msg = "max_connections must be >= 1"
            raise ValueError(msg)
        if self.max_request_body_bytes < 64:
            msg = "max_request_body_bytes must be >= 64"
            raise ValueError(msg)
        if (self.tls_cert_path is None) != (self.tls_key_path is None):
            msg = "tls_cert_path and tls_key_path must both be set or both omitted"
            raise ValueError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting bearer tokens and presign secrets."""
        return (
            f"DeltaSharingConfig(host={self.host!r}, port={self.port}, "
            f"path_prefix={self.path_prefix!r}, presign_ttl_secs={self.presign_ttl_secs}, "
            f"token_count={len(self.bearer_tokens)}, has_profile={self.profile is not None}, "
            f"has_jwks={self.jwks_uri is not None or self.static_jwks_json is not None}, "
            f"presign={self.presign!r})"
        )


class DeltaSharingServer:
    """Async context manager wrapping ``vertebra.extensions.wire._native.DeltaSharingServerHandle``."""

    def __init__(
        self,
        config: DeltaSharingConfig,
        *,
        shares: Sequence[dict[str, Any]] | None = None,
    ) -> None:
        """Create a lazy ``DeltaSharingServer`` facade without requiring the native wheel at import time.

        Args:
            config: Immutable ``DeltaSharingConfig`` settings.
            shares: Optional static share/schema/table/file catalog serialized to the native server.
        """
        self._config = config
        self._shares_json = encode_json(list(shares)) if shares is not None else None
        self._handle: DeltaSharingServerHandle | None = None

    @property
    def config(self) -> DeltaSharingConfig:
        """Return the immutable ``DeltaSharingConfig``."""
        return self._config

    @property
    def local_addr(self) -> str | None:
        """Return the bound ``host:port`` address while running, or ``None``."""
        if self._handle is None:
            return None
        return self._handle.local_addr

    @property
    def is_running(self) -> bool:
        """Return ``True`` when the underlying native server accept loop is active."""
        return self._handle is not None and self._handle.is_running

    def start_sync(self) -> str:
        """Bind and start the native Delta Sharing server synchronously, returning ``host:port``."""
        handle = self._ensure_handle()
        return handle.start()

    def stop_sync(self) -> None:
        """Stop the native Delta Sharing server synchronously (idempotent when already stopped)."""
        if self._handle is not None:
            self._handle.stop()

    async def start(self) -> str:
        """Bind and start the native Delta Sharing server without blocking the event loop."""
        return await asyncio.to_thread(self.start_sync)

    async def stop(self) -> None:
        """Stop the native Delta Sharing server gracefully without blocking the event loop."""
        await asyncio.to_thread(self.stop_sync)

    async def __aenter__(self) -> Self:
        """Start the Delta Sharing server when entering an ``async with`` block."""
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Stop the Delta Sharing server when exiting an ``async with`` block."""
        await self.stop()

    def __repr__(self) -> str:
        """Return a redacted representation omitting auth tokens and presign secrets."""
        return (
            f"DeltaSharingServer(host={self._config.host!r}, port={self._config.port}, "
            f"path_prefix={self._config.path_prefix!r}, running={self.is_running})"
        )

    def _ensure_handle(self) -> "DeltaSharingServerHandle":
        """Lazily construct the native ``DeltaSharingServerHandle`` on first start."""
        handle = self._handle
        if handle is None:
            native = ensure_native_module()
            presign = self._config.presign
            created: DeltaSharingServerHandle = native.DeltaSharingServerHandle(
                self._config.host,
                self._config.port,
                path_prefix=self._config.path_prefix,
                presign_ttl_secs=self._config.presign_ttl_secs,
                max_request_body_bytes=self._config.max_request_body_bytes,
                max_connections=self._config.max_connections,
                tls_cert_path=self._config.tls_cert_path,
                tls_key_path=self._config.tls_key_path,
                bearer_tokens=list(self._config.bearer_tokens) if self._config.bearer_tokens else None,
                share_profile_json=self._config.profile.to_json() if self._config.profile is not None else None,
                jwks_uri=self._config.jwks_uri,
                static_jwks_json=self._config.static_jwks_json,
                presign_backend=presign.backend,
                hmac_secret=presign.hmac_secret,
                hmac_base_url=presign.hmac_base_url,
                s3_bucket=presign.s3_bucket,
                s3_region=presign.s3_region,
                s3_access_key_id=presign.s3_access_key_id,
                s3_secret_access_key=presign.s3_secret_access_key,
                s3_session_token=presign.s3_session_token,
                s3_endpoint=presign.s3_endpoint,
                s3_virtual_hosted_style=presign.s3_virtual_hosted_style,
                gcs_bucket=presign.gcs_bucket,
                gcs_service_account_email=presign.gcs_service_account_email,
                gcs_private_key_pem=presign.gcs_private_key_pem,
                gcs_endpoint=presign.gcs_endpoint,
                azure_account=presign.azure_account,
                azure_container=presign.azure_container,
                azure_access_key_b64=presign.azure_access_key_b64,
                azure_endpoint=presign.azure_endpoint,
                oci_region=presign.oci_region,
                oci_namespace=presign.oci_namespace,
                oci_bucket=presign.oci_bucket,
                oci_par_token=presign.oci_par_token,
                oci_endpoint=presign.oci_endpoint,
                shares_json=self._shares_json,
            )
            self._handle = created
            return created
        return handle
