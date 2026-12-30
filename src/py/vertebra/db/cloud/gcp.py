"""Zero-sidecar Google Cloud AlloyDB (:5433) and Cloud SQL (:3307) mTLS and IAM dialers."""

import asyncio
import contextlib
import socket
import ssl
import struct
import time
from collections.abc import Callable
from enum import IntEnum
from typing import Any, ClassVar, Final, Self
from urllib.parse import parse_qs, urlparse

from vertebra._vertebra import encode_alloydb_metadata_exchange as _native_encode_alloydb_metadata_exchange
from vertebra.db.cloud._common import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    VALID_GCP_IP_TYPES,
    EphemeralCertBundle,
    _BaseGCPDialer,
    generate_ephemeral_keypair,
    parse_connector_retry_query_overrides,
    validate_connector_retry_config,
)
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "AlloyDBAuthType",
    "AlloyDBClusterURI",
    "AlloyDBConfig",
    "AsyncAlloyDBDialer",
    "AsyncCloudSQLDialer",
    "CloudSQLConfig",
    "CloudSQLInstanceURI",
    "EphemeralCertBundle",
    "SyncAlloyDBDialer",
    "SyncCloudSQLDialer",
    "generate_ephemeral_keypair",
)

_MAX_METADATA_EXCHANGE_BYTES: Final[int] = 1024 * 1024


class AlloyDBAuthType(IntEnum):
    """Authentication mode for AlloyDB MetadataExchangeRequest on port 5433."""

    BUILT_IN = 1
    IAM = 2


class AlloyDBClusterURI(FrozenBaseStruct, frozen=True, gc=False, kw_only=True, cache_hash=True):
    """Parsed AlloyDB instance URI (`projects/<p>/locations/<l>/clusters/<c>/instances/<i>`)."""

    project: str
    """Google Cloud project ID owning the AlloyDB cluster."""
    location: str
    """Google Cloud region hosting the AlloyDB cluster (e.g. `"us-central1"`)."""
    cluster: str
    """AlloyDB cluster resource ID."""
    instance: str
    """AlloyDB primary or read-pool instance resource ID."""

    @classmethod
    def parse(cls, raw: str) -> "AlloyDBClusterURI":
        """Parse `projects/<p>/locations/<l>/clusters/<c>/instances/<i>`."""
        trimmed = raw.strip().strip("/")
        parts = trimmed.split("/")
        if (
            len(parts) == 8
            and parts[0] == "projects"
            and parts[2] == "locations"
            and parts[4] == "clusters"
            and parts[6] == "instances"
            and parts[1]
            and parts[3]
            and parts[5]
            and parts[7]
        ):
            return cls(project=parts[1], location=parts[3], cluster=parts[5], instance=parts[7])
        msg = f"Invalid AlloyDB instance URI {raw!r}; expected 'projects/<p>/locations/<l>/clusters/<c>/instances/<i>'"
        raise ValueError(msg)

    def generate_client_cert_url(self, base_endpoint: str = "https://alloydb.googleapis.com") -> str:
        """Return the AlloyDB v1beta generateClientCertificate endpoint URL."""
        base = base_endpoint.rstrip("/")
        return f"{base}/v1beta/projects/{self.project}/locations/{self.location}/clusters/{self.cluster}:generateClientCertificate"


class AlloyDBConfig(FrozenBaseStruct, frozen=True, gc=False, kw_only=True):
    """Configuration for zero-sidecar AlloyDB connections on port 5433."""

    url_schemes: ClassVar[tuple[str, ...]] = ("alloydb",)

    instance_uri: str
    """Full AlloyDB instance URI (`projects/<p>/locations/<l>/clusters/<c>/instances/<i>`)."""
    enable_iam_auth: bool = True
    """When True, authenticate using `MetadataExchangeRequest` `IAM` mode with an OAuth2 access token."""
    ip_type: str = "PRIVATE"
    """Preferred AlloyDB instance IP connectivity type (`"PRIVATE"`, `"PUBLIC"`, or `"PSC"`)."""
    enable_columnar_engine: bool = True
    """When True, enable the AlloyDB columnar engine GUC (`google_columnar_engine.enabled = on`)."""
    port: int = 5433
    """AlloyDB Auth Proxy protocol TLS port (default `5433`)."""
    user_agent: str = "vertebra-db/0.1"
    """User-agent string sent during the `MetadataExchangeRequest` protobuf handshake."""
    connector_retry_count: int = DEFAULT_CONNECTOR_RETRY_COUNT
    """Maximum retry attempts on transient AlloyDB dialer errors (defaults to `3`; `0` disables retries)."""
    connector_retry_delay: float = DEFAULT_CONNECTOR_RETRY_DELAY
    """Initial backoff delay in seconds before jittered exponential dialer retries (defaults to `0.5`)."""
    connector_retry_max_delay: float = DEFAULT_CONNECTOR_RETRY_MAX_DELAY
    """Upper bound in seconds on exponential backoff between dialer retry attempts (defaults to `5.0`)."""

    def __post_init__(self) -> None:
        """Validate AlloyDB IP connectivity type and retry backoff bounds."""
        if self.ip_type not in VALID_GCP_IP_TYPES:
            msg = f"Invalid AlloyDB ip_type {self.ip_type!r}; expected one of 'PUBLIC', 'PRIVATE', 'PSC'"
            raise ValueError(msg)
        validate_connector_retry_config(
            self.connector_retry_count,
            self.connector_retry_delay,
            self.connector_retry_max_delay,
        )

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Construct an `AlloyDBConfig` from an `alloydb://` instance URI."""
        parsed = urlparse(url)
        instance_uri = parsed.path if parsed.path.startswith("/projects/") else f"/{parsed.netloc}{parsed.path}"
        kwargs = parse_connector_retry_query_overrides(parse_qs(parsed.query), overrides)
        return cls(instance_uri=instance_uri, **kwargs)

    def pool_key(self) -> tuple[Any, ...]:
        """Return the canonical shared-dialer fingerprint tuple."""
        return ("alloydb", self.instance_uri)


class _BaseAlloyDBDialer(_BaseGCPDialer):
    """Base zero-sidecar AlloyDB mTLS dialer foundation."""

    _connector_name: ClassVar[str] = "alloydb"
    _tls_temp_prefix: ClassVar[str] = "vtb-adb-tls-"

    __slots__ = ()

    def __init__(
        self,
        config: AlloyDBConfig,
        *,
        token_cache: Any = None,
        default_cache_cls_name: str | None = None,
    ) -> None:
        super().__init__(
            config,
            AlloyDBClusterURI.parse(config.instance_uri),
            token_cache=token_cache,
            default_cache_cls_name=default_cache_cls_name,
        )

    @staticmethod
    def encode_metadata_exchange(
        user_agent: str,
        auth_type: AlloyDBAuthType | int = AlloyDBAuthType.IAM,
        oauth2_token: str = "",
    ) -> bytes:
        """Encode a 4-byte big-endian length-prefixed AlloyDB MetadataExchangeRequest protobuf frame."""
        mode = AlloyDBAuthType(auth_type)
        return _native_encode_alloydb_metadata_exchange(user_agent, oauth2_token, mode == AlloyDBAuthType.IAM)

    @staticmethod
    def decode_metadata_exchange(frame: bytes) -> dict[str, Any]:
        """Decode a 4-byte big-endian length-prefixed AlloyDB MetadataExchangeRequest protobuf frame."""
        if len(frame) < 4:
            msg = "Frame too short for length prefix"
            raise ValueError(msg)
        (body_len,) = struct.unpack(">I", frame[:4])
        body = frame[4 : 4 + body_len]
        if len(body) < body_len:
            msg = "Truncated MetadataExchangeRequest body"
            raise ValueError(msg)

        user_agent = ""
        auth_type = AlloyDBAuthType.IAM
        oauth2_token = ""
        idx = 0
        while idx < len(body):
            tag_byte = body[idx]
            idx += 1
            field_num = tag_byte >> 3
            wire_type = tag_byte & 0x07
            if wire_type == 0:
                val, idx = _BaseAlloyDBDialer._decode_varint(body, idx)
                if field_num == 2:
                    auth_type = AlloyDBAuthType(val)
            elif wire_type == 2:
                length, idx = _BaseAlloyDBDialer._decode_varint(body, idx)
                str_bytes = body[idx : idx + length]
                idx += length
                if field_num == 1:
                    user_agent = str_bytes.decode("utf-8", errors="replace")
                elif field_num == 3:
                    oauth2_token = str_bytes.decode("utf-8", errors="replace")
            else:
                idx = _BaseAlloyDBDialer._skip_unknown_field(body, idx, wire_type)
        return {
            "user_agent": user_agent,
            "auth_type": auth_type,
            "oauth2_token": oauth2_token,
        }

    @staticmethod
    def encode_metadata_exchange_response(code: int = 1, error_message: str = "") -> bytes:
        """Encode a 4-byte length-prefixed AlloyDB MetadataExchangeResponse protobuf frame."""
        body = bytearray()
        body.append(0x08)
        body.extend(_BaseAlloyDBDialer._encode_varint(code))
        if error_message:
            msg_bytes = error_message.encode("utf-8")
            body.append(0x12)
            body.extend(_BaseAlloyDBDialer._encode_varint(len(msg_bytes)))
            body.extend(msg_bytes)
        return struct.pack(">I", len(body)) + bytes(body)

    @staticmethod
    def decode_metadata_exchange_response(frame: bytes) -> tuple[int, str]:
        """Decode a 4-byte length-prefixed AlloyDB MetadataExchangeResponse protobuf frame."""
        if len(frame) < 4:
            msg = "Frame too short for length prefix"
            raise ValueError(msg)
        (body_len,) = struct.unpack(">I", frame[:4])
        body = frame[4 : 4 + body_len]
        if len(body) < body_len:
            msg = "Truncated MetadataExchangeResponse body"
            raise ValueError(msg)

        code = 1
        error_msg = ""
        idx = 0
        while idx < len(body):
            tag_byte = body[idx]
            idx += 1
            field_num = tag_byte >> 3
            wire_type = tag_byte & 0x07
            if wire_type == 0:
                val, idx = _BaseAlloyDBDialer._decode_varint(body, idx)
                if field_num == 1:
                    code = val
            elif wire_type == 2:
                length, idx = _BaseAlloyDBDialer._decode_varint(body, idx)
                str_bytes = body[idx : idx + length]
                idx += length
                if field_num == 2:
                    error_msg = str_bytes.decode("utf-8", errors="replace")
            else:
                idx = _BaseAlloyDBDialer._skip_unknown_field(body, idx, wire_type)

        if code != 1:
            msg = f"AlloyDB MetadataExchange failed (code={code}): {error_msg}"
            raise PermissionError(msg)
        return code, error_msg

    def build_handshake_frame(self, oauth2_token: str = "") -> bytes:
        """Build the initial MetadataExchangeRequest wire frame for port 5433."""
        mode = AlloyDBAuthType.IAM if self._config.enable_iam_auth else AlloyDBAuthType.BUILT_IN
        return self.encode_metadata_exchange(self._config.user_agent, mode, oauth2_token)

    def _build_client_cert_request(
        self,
        public_key_pem: str,
        access_token: str,
    ) -> tuple[str, bytes, dict[str, str]]:
        url = self._uri.generate_client_cert_url()
        payload = encode_json_bytes({"pem_csr": public_key_pem, "access_token": access_token})
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }
        return url, payload, headers

    @staticmethod
    def _parse_client_cert_response(resp_bytes: bytes, private_key_pem: str) -> EphemeralCertBundle:
        data = decode_json(resp_bytes)
        ca_cert = ""
        client_cert = ""
        if isinstance(data, dict):
            ca_cert = data.get("caCert", "")
            client_cert = data.get("clientCert", "")
        return EphemeralCertBundle(
            ca_cert_pem=ca_cert,
            client_cert_pem=client_cert,
            private_key_pem=private_key_pem,
            server_ip="127.0.0.1",
            expiration_ts=time.time() + 3600,
        )

    @staticmethod
    def _skip_unknown_field(body: bytes, idx: int, wire_type: int) -> int:
        if wire_type == 1:
            end = idx + 8
        elif wire_type == 5:
            end = idx + 4
        else:
            msg = f"Unsupported protobuf wire type {wire_type}"
            raise ValueError(msg)
        if end > len(body):
            msg = f"Truncated protobuf field for wire type {wire_type}"
            raise ValueError(msg)
        return end

    @staticmethod
    def _encode_varint(value: int) -> bytes:
        out = bytearray()
        val = value
        while val >= 0x80:
            out.append((val & 0x7F) | 0x80)
            val >>= 7
        out.append(val)
        return bytes(out)

    @staticmethod
    def _decode_varint(body: bytes, start: int) -> tuple[int, int]:
        val = 0
        shift = 0
        idx = start
        while idx < len(body):
            byte_val = body[idx]
            idx += 1
            val |= (byte_val & 0x7F) << shift
            if not (byte_val & 0x80):
                break
            shift += 7
        return val, idx


class SyncAlloyDBDialer(_BaseAlloyDBDialer):
    """Synchronous zero-sidecar AlloyDB mTLS dialer with MetadataExchange handshake on port 5433."""

    __slots__ = ()

    def __init__(self, config: AlloyDBConfig, *, token_cache: Any = None) -> None:
        super().__init__(config, token_cache=token_cache, default_cache_cls_name="SyncGcpTokenCache")

    def refresh_client_cert(
        self,
        *,
        public_key_pem: str | None = None,
        private_key_pem: str | None = None,
        access_token: str | None = None,
        http_transport: Callable[[str, bytes, dict[str, str]], bytes] | None = None,
    ) -> EphemeralCertBundle:
        """Exchange an ephemeral client RSA/ECDSA public key for an AlloyDB client certificate."""
        return self._refresh_bundle_sync(
            self._build_client_cert_request,
            self._parse_client_cert_response,
            public_key_pem=public_key_pem,
            private_key_pem=private_key_pem,
            access_token=access_token,
            http_transport=http_transport,
        )

    def connect(
        self,
        host: str,
        *,
        oauth2_token: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> ssl.SSLSocket:
        """Establish a synchronous TLS 1.3 mTLS connection to AlloyDB and perform MetadataExchange with retry backoff."""
        ctx = self._resolve_ssl_context(ssl_context)

        def _dial() -> ssl.SSLSocket:
            resolved_token = self._resolve_sync_token(
                oauth2_token,
                use_cache=self._config.enable_iam_auth,
            )
            raw_sock = socket.create_connection((host, self.port), timeout=timeout)
            tls_sock: ssl.SSLSocket | None = None
            try:
                tls_sock = ctx.wrap_socket(raw_sock)
                req_frame = self.build_handshake_frame(resolved_token)
                tls_sock.sendall(req_frame)
                header = _read_exact(
                    tls_sock,
                    4,
                    eof_message="AlloyDB socket closed before metadata exchange response header",
                )
                (body_len,) = struct.unpack(">I", header)
                _validate_metadata_exchange_length(body_len)
                body = _read_exact(
                    tls_sock,
                    body_len,
                    eof_message="AlloyDB socket closed during metadata exchange response body",
                )
                self.decode_metadata_exchange_response(header + body)
            except BaseException:
                if tls_sock is not None:
                    with contextlib.suppress(OSError):
                        tls_sock.close()
                with contextlib.suppress(OSError):
                    raw_sock.close()
                raise
            else:
                return tls_sock

        return self._run_with_retry_sync("connect", _dial)

    def close(self) -> None:
        """Clear cached tokens and certificates."""
        self._clear_cached_credentials()

    def __call__(
        self,
        host: str = "127.0.0.1",
        *,
        oauth2_token: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> ssl.SSLSocket:
        """Callable dialer entrypoint returning a synchronous TLS 1.3 mTLS socket after MetadataExchange."""
        return self.connect(host, oauth2_token=oauth2_token, ssl_context=ssl_context, timeout=timeout)


class AsyncAlloyDBDialer(_BaseAlloyDBDialer):
    """Asynchronous zero-sidecar AlloyDB mTLS dialer with MetadataExchange handshake on port 5433."""

    __slots__ = ()

    def __init__(self, config: AlloyDBConfig, *, token_cache: Any = None) -> None:
        super().__init__(config, token_cache=token_cache, default_cache_cls_name="AsyncGcpTokenCache")

    async def refresh_client_cert(
        self,
        *,
        public_key_pem: str | None = None,
        private_key_pem: str | None = None,
        access_token: str | None = None,
        http_transport: Callable[[str, bytes, dict[str, str]], Any] | None = None,
    ) -> EphemeralCertBundle:
        """Asynchronously exchange an ephemeral client public key for an AlloyDB client certificate."""
        async with self._get_refresh_lock():
            return await self._refresh_bundle_async(
                self._build_client_cert_request,
                self._parse_client_cert_response,
                public_key_pem=public_key_pem,
                private_key_pem=private_key_pem,
                access_token=access_token,
                http_transport=http_transport,
            )

    async def connect(
        self,
        host: str,
        *,
        oauth2_token: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        """Establish an asynchronous TLS 1.3 mTLS connection to AlloyDB and perform MetadataExchange with retry backoff."""
        ctx = self._resolve_ssl_context(ssl_context)

        async def _dial() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
            resolved_token = await self._resolve_async_token(
                oauth2_token,
                use_cache=self._config.enable_iam_auth,
            )
            async with asyncio.timeout(timeout):
                reader, writer = await asyncio.open_connection(host, self.port, ssl=ctx)
                try:
                    req_frame = self.build_handshake_frame(resolved_token)
                    writer.write(req_frame)
                    await writer.drain()
                    header = await reader.readexactly(4)
                    (body_len,) = struct.unpack(">I", header)
                    _validate_metadata_exchange_length(body_len)
                    body = await reader.readexactly(body_len)
                    self.decode_metadata_exchange_response(header + body)
                except BaseException:
                    writer.close()
                    with contextlib.suppress(Exception):
                        await shield_cleanup(writer.wait_closed())
                    raise
                else:
                    return reader, writer

        return await self._run_with_retry_async("connect", _dial)

    async def close(self) -> None:
        """Clear cached tokens and certificates."""
        self._clear_cached_credentials()


class CloudSQLInstanceURI(FrozenBaseStruct, frozen=True, gc=False, kw_only=True, cache_hash=True):
    """Parsed Google Cloud SQL instance connection name (`project:region:instance`)."""

    project: str
    """Google Cloud project ID (including optional domain prefix)."""
    region: str
    """Google Cloud region hosting the Cloud SQL instance."""
    instance: str
    """Cloud SQL instance resource ID."""

    @property
    def expected_server_cn(self) -> str:
        """Expected server certificate Subject CN (`project:instance`) on port 3307."""
        return f"{self.project}:{self.instance}"

    @classmethod
    def parse(cls, raw: str) -> "CloudSQLInstanceURI":
        """Parse `project:region:instance` (supporting domain-scoped projects)."""
        trimmed = raw.strip()
        parts = trimmed.split(":")
        if len(parts) == 3 and all(parts):
            return cls(project=parts[0], region=parts[1], instance=parts[2])
        if len(parts) == 4 and all(parts):
            return cls(project=f"{parts[0]}:{parts[1]}", region=parts[2], instance=parts[3])
        msg = f"Invalid Cloud SQL instance connection name {raw!r}; expected 'project:region:instance'"
        raise ValueError(msg)

    def generate_ephemeral_cert_url(self, base_endpoint: str = "https://sqladmin.googleapis.com") -> str:
        """Return the Cloud SQL Admin API v1beta4 generateEphemeralCert endpoint URL."""
        base = base_endpoint.rstrip("/")
        return f"{base}/sql/v1beta4/projects/{self.project}/instances/{self.instance}:generateEphemeralCert"


class CloudSQLConfig(FrozenBaseStruct, frozen=True, gc=False, kw_only=True):
    """Configuration for zero-sidecar Cloud SQL connections on port 3307."""

    url_schemes: ClassVar[tuple[str, ...]] = ("cloudsql",)

    instance_connection_name: str
    """Full Cloud SQL instance connection name (`project:region:instance`)."""
    enable_iam_auth: bool = True
    """When True, authenticate using IAM database authentication tokens."""
    ip_type: str = "PUBLIC"
    """Preferred Cloud SQL IP address type (`"PUBLIC"`, `"PRIVATE"`, or `"PSC"`)."""
    admin_api_endpoint: str = "https://sqladmin.googleapis.com"
    """Base URL for the Cloud SQL Admin v1beta4 REST API."""
    refresh_lead_seconds: int = 240
    """Lead time in seconds before certificate expiry at which background renewal triggers."""
    port: int = 3307
    """Cloud SQL Auth Proxy secure mTLS server port (default `3307`)."""
    connector_retry_count: int = DEFAULT_CONNECTOR_RETRY_COUNT
    """Maximum retry attempts on transient Cloud SQL dialer errors (defaults to `3`; `0` disables retries)."""
    connector_retry_delay: float = DEFAULT_CONNECTOR_RETRY_DELAY
    """Initial backoff delay in seconds before jittered exponential dialer retries (defaults to `0.5`)."""
    connector_retry_max_delay: float = DEFAULT_CONNECTOR_RETRY_MAX_DELAY
    """Upper bound in seconds on exponential backoff between dialer retry attempts (defaults to `5.0`)."""

    def __post_init__(self) -> None:
        """Validate Cloud SQL IP connectivity type, certificate refresh lead, and retry bounds."""
        if self.ip_type not in VALID_GCP_IP_TYPES:
            msg = f"Invalid Cloud SQL ip_type {self.ip_type!r}; expected one of 'PUBLIC', 'PRIVATE', 'PSC'"
            raise ValueError(msg)
        if self.refresh_lead_seconds < 0:
            msg = f"refresh_lead_seconds must be >= 0, got {self.refresh_lead_seconds}"
            raise ValueError(msg)
        validate_connector_retry_config(
            self.connector_retry_count,
            self.connector_retry_delay,
            self.connector_retry_max_delay,
        )

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Construct a `CloudSQLConfig` from a `cloudsql://project:region:instance` URI."""
        parsed = urlparse(url)
        instance_uri = f"{parsed.netloc}{parsed.path}"
        kwargs = parse_connector_retry_query_overrides(parse_qs(parsed.query), overrides)
        return cls(instance_connection_name=instance_uri, **kwargs)

    def pool_key(self) -> tuple[Any, ...]:
        """Return the canonical shared-dialer fingerprint tuple."""
        return ("cloudsql", self.instance_connection_name)


class _BaseCloudSQLDialer(_BaseGCPDialer):
    """Base zero-sidecar Cloud SQL TLS 1.3 dialer foundation."""

    _connector_name: ClassVar[str] = "cloud_sql"
    _tls_temp_prefix: ClassVar[str] = "vtb-csql-tls-"

    __slots__ = ()

    def __init__(
        self,
        config: CloudSQLConfig,
        *,
        token_cache: Any = None,
        default_cache_cls_name: str | None = None,
    ) -> None:
        super().__init__(
            config,
            CloudSQLInstanceURI.parse(config.instance_connection_name),
            token_cache=token_cache,
            default_cache_cls_name=default_cache_cls_name,
        )

    def _build_ephemeral_cert_request(
        self,
        public_key_pem: str,
        access_token: str,
    ) -> tuple[str, bytes, dict[str, str]]:
        url = self._uri.generate_ephemeral_cert_url(self._config.admin_api_endpoint)
        payload = encode_json_bytes({"public_key": public_key_pem, "access_token": access_token})
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }
        return url, payload, headers

    @staticmethod
    def _parse_ephemeral_cert_response(resp_bytes: bytes, private_key_pem: str) -> EphemeralCertBundle:
        data = decode_json(resp_bytes)
        ephemeral_cert = ""
        ca_cert = ""
        server_ip = "127.0.0.1"
        if isinstance(data, dict):
            raw_ephemeral = data.get("ephemeralCert")
            ephemeral_cert = (
                raw_ephemeral.get("cert", "")
                if isinstance(raw_ephemeral, dict)
                else (raw_ephemeral if isinstance(raw_ephemeral, str) else "")
            )
            raw_ca = data.get("serverCaCert")
            ca_cert = (
                raw_ca.get("cert", "") if isinstance(raw_ca, dict) else (raw_ca if isinstance(raw_ca, str) else "")
            )
            raw_ip = data.get("ipAddress")
            if isinstance(raw_ip, str):
                server_ip = raw_ip
        return EphemeralCertBundle(
            ca_cert_pem=ca_cert,
            client_cert_pem=ephemeral_cert,
            private_key_pem=private_key_pem,
            server_ip=server_ip,
            expiration_ts=time.time() + 3600,
        )


class SyncCloudSQLDialer(_BaseCloudSQLDialer):
    """Synchronous zero-sidecar Cloud SQL TLS 1.3 dialer with proactive IAM token and ephemeral cert caching."""

    __slots__ = ()

    def __init__(self, config: CloudSQLConfig, *, token_cache: Any = None) -> None:
        super().__init__(config, token_cache=token_cache, default_cache_cls_name="SyncGcpTokenCache")

    def refresh_certificate(
        self,
        *,
        public_key_pem: str | None = None,
        private_key_pem: str | None = None,
        access_token: str | None = None,
        http_transport: Callable[[str, bytes, dict[str, str]], bytes] | None = None,
    ) -> EphemeralCertBundle:
        """Exchange an ephemeral client RSA/ECDSA public key for a signed Cloud SQL client certificate."""
        return self._refresh_bundle_sync(
            self._build_ephemeral_cert_request,
            self._parse_ephemeral_cert_response,
            public_key_pem=public_key_pem,
            private_key_pem=private_key_pem,
            access_token=access_token,
            http_transport=http_transport,
        )

    def connect(
        self,
        host: str | None = None,
        *,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> ssl.SSLSocket:
        """Establish a synchronous TLS 1.3 mTLS connection to Cloud SQL with transient backoff retries."""
        target_host = host or "127.0.0.1"
        ctx = self._resolve_ssl_context(ssl_context)

        def _dial() -> ssl.SSLSocket:
            raw_sock = socket.create_connection((target_host, self.port), timeout=timeout)
            try:
                return ctx.wrap_socket(raw_sock, server_hostname=self._uri.expected_server_cn)
            except BaseException:
                raw_sock.close()
                raise

        return self._run_with_retry_sync("connect", _dial)

    def close(self) -> None:
        """Clear cached tokens and ephemeral certificates."""
        self._clear_cached_credentials()

    def __call__(
        self,
        host: str | None = None,
        *,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> ssl.SSLSocket:
        """Callable dialer entrypoint returning a synchronous TLS 1.3 mTLS socket."""
        return self.connect(host, ssl_context=ssl_context, timeout=timeout)


class AsyncCloudSQLDialer(_BaseCloudSQLDialer):
    """Asynchronous zero-sidecar Cloud SQL TLS 1.3 dialer with proactive IAM token and ephemeral cert caching."""

    __slots__ = ()

    def __init__(self, config: CloudSQLConfig, *, token_cache: Any = None) -> None:
        super().__init__(config, token_cache=token_cache, default_cache_cls_name="AsyncGcpTokenCache")

    async def refresh_certificate(
        self,
        *,
        public_key_pem: str | None = None,
        private_key_pem: str | None = None,
        access_token: str | None = None,
        http_transport: Callable[[str, bytes, dict[str, str]], Any] | None = None,
    ) -> EphemeralCertBundle:
        """Asynchronously exchange an ephemeral client public key for a signed Cloud SQL client certificate."""
        async with self._get_refresh_lock():
            return await self._refresh_bundle_async(
                self._build_ephemeral_cert_request,
                self._parse_ephemeral_cert_response,
                public_key_pem=public_key_pem,
                private_key_pem=private_key_pem,
                access_token=access_token,
                http_transport=http_transport,
            )

    async def connect(
        self,
        host: str | None = None,
        *,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 10.0,
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        """Establish an asynchronous TLS 1.3 mTLS connection to Cloud SQL with transient backoff retries."""
        target_host = host or "127.0.0.1"
        ctx = self._resolve_ssl_context(ssl_context)

        async def _dial() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
            async with asyncio.timeout(timeout):
                return await asyncio.open_connection(
                    target_host,
                    self.port,
                    ssl=ctx,
                    server_hostname=self._uri.expected_server_cn,
                )

        return await self._run_with_retry_async("connect", _dial)

    async def close(self) -> None:
        """Clear cached tokens and ephemeral certificates."""
        self._clear_cached_credentials()


def _read_exact(sock: socket.socket, length: int, *, eof_message: str) -> bytes:
    """Read exactly `length` bytes from a blocking socket, raising `ConnectionResetError` on early EOF."""
    buf = bytearray()
    while len(buf) < length:
        chunk = sock.recv(length - len(buf))
        if not chunk:
            raise ConnectionResetError(eof_message)
        buf.extend(chunk)
    return bytes(buf)


def _validate_metadata_exchange_length(body_len: int) -> None:
    """Reject oversized AlloyDB MetadataExchangeResponse frames before allocating or reading."""
    if body_len > _MAX_METADATA_EXCHANGE_BYTES:
        msg = f"AlloyDB metadata exchange response length {body_len} exceeds {_MAX_METADATA_EXCHANGE_BYTES}-byte limit"
        raise ValueError(msg)
