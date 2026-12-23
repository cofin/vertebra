"""SQL Server (TDS 7.4) configuration."""

import hashlib
from typing import TYPE_CHECKING, Any, ClassVar, Final, Self
from urllib.parse import parse_qsl, unquote, urlencode, urlparse, urlunparse

import msgspec

from vertebra.db.adapters.mssql.core import (
    _DEFAULT_MSSQL_DSN,
    MSSQL_DIALECT_TAG,
    MSSQLCore,
)
from vertebra.db.cloud import AZURE_MSSQL_SCOPE, AzureEntraTokenProvider
from vertebra.db.cloud._common import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    is_loopback_host,
    parse_connector_retry_count,
    parse_connector_retry_delay,
    validate_connector_retry_config,
)
from vertebra.db.cloud.gcp import CloudSQLConfig
from vertebra.db.driver._common import BaseDatabaseConfig, build_dialer_driver
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

__all__ = ("MSSQLConfig",)

_DEFAULT_MSSQL_PORT: Final[int] = 1433
_MAX_INSTANCE_NAME_BYTES: Final[int] = 32


def _validate_instance_name(raw: object) -> str:
    """Validate and trim a SQL Server instance name per MC-SQLR constraints."""
    if not isinstance(raw, str):
        msg = "MSSQLConfig.instance_name must be a string"
        raise ImproperConfigurationError(msg)
    trimmed = raw.strip()
    if not trimmed:
        msg = "MSSQLConfig.instance_name must not be empty"
        raise ImproperConfigurationError(msg)
    if len(trimmed.encode("utf-8")) > _MAX_INSTANCE_NAME_BYTES:
        msg = f"MSSQLConfig.instance_name exceeds {_MAX_INSTANCE_NAME_BYTES} bytes"
        raise ImproperConfigurationError(msg)
    for ch in trimmed:
        if ch in {"\x00", ";", "\\"} or ord(ch) < 0x20 or ord(ch) == 0x7F:
            msg = f"MSSQLConfig.instance_name contains forbidden character {ch!r}"
            raise ImproperConfigurationError(msg)
    return trimmed


def _validate_port(port: object) -> None:
    """Validate an explicit TCP port as a non-boolean integer in `1..=65535`."""
    if isinstance(port, bool) or not isinstance(port, int) or port < 1 or port > 65535:
        msg = f"MSSQLConfig.port must be in 1..=65535 (got {port})"
        raise ImproperConfigurationError(msg)


def _split_host_instance(raw_host: str) -> tuple[str, str | None]:
    r"""Split a `host\\instance` string into `(host, instance_name)` preserving instance casing."""
    if "\\" not in raw_host:
        return (raw_host, None)
    host_part, inst_part = raw_host.split("\\", 1)
    if "\\" in inst_part:
        msg = f"Invalid MSSQLConfig.host {raw_host!r}: multiple backslashes are not allowed"
        raise ImproperConfigurationError(msg)
    if not host_part.strip():
        msg = f"Invalid MSSQLConfig.host {raw_host!r}: host must not be empty"
        raise ImproperConfigurationError(msg)
    if not inst_part.strip():
        msg = f"Invalid MSSQLConfig.host {raw_host!r}: instance name must not be empty"
        raise ImproperConfigurationError(msg)
    return (host_part, _validate_instance_name(inst_part))


def _parse_authority_host_port(netloc: str, url: str) -> tuple[str | None, str | None, int | None]:
    """Extract `(host, instance_name, port)` from raw URL netloc before lowercasing."""
    if not netloc:
        return (None, None, None)
    host_port = netloc.rsplit("@", 1)[-1]
    if not host_port:
        return (None, None, None)
    if host_port.startswith("["):
        end_idx = host_port.find("]")
        if end_idx == -1:
            msg = f"Invalid IPv6 host in MSSQL URL: {url!r}"
            raise ImproperConfigurationError(msg)
        bracketed = host_port[1:end_idx]
        after_close = host_port[end_idx + 1 :]
        if ":" in after_close:
            before_colon, port_str = after_close.rsplit(":", 1)
            raw_host = f"{bracketed}{before_colon}"
        else:
            raw_host = f"{bracketed}{after_close}"
            port_str = None
    elif ":" in host_port:
        raw_host, port_str = host_port.rsplit(":", 1)
    else:
        raw_host = host_port
        port_str = None

    explicit_port: int | None = None
    if port_str is not None and port_str != "":
        if not port_str.isdigit():
            msg = f"Invalid port {port_str!r} in MSSQL URL"
            raise ImproperConfigurationError(msg)
        explicit_port = int(port_str)

    unquoted_host = unquote(raw_host)
    if not unquoted_host:
        return (None, None, explicit_port)
    parsed_host, parsed_instance = _split_host_instance(unquoted_host)
    return (parsed_host, parsed_instance, explicit_port)


class MSSQLConfig(BaseDatabaseConfig, frozen=True):
    """Configuration for the native SQL Server (TDS 7.4) driver."""

    dialect: ClassVar[str] = "mssql"
    dialect_tag: ClassVar[int] = MSSQL_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("mssql", "sqlserver")
    driver_module: ClassVar[str] = "vertebra.db.adapters.mssql.driver"
    sync_driver_name: ClassVar[str] = "SyncMSSQLDriver"
    async_driver_name: ClassVar[str] = "AsyncMSSQLDriver"

    dsn: str = _DEFAULT_MSSQL_DSN
    """SQL Server connection URI (`mssql://host:port/database`)."""
    host: str = "127.0.0.1"
    """SQL Server TDS endpoint hostname or IP address."""
    port: int | None = None
    """SQL Server TDS TCP port (defaults to `1433` when `instance_name` is `None`)."""
    instance_name: str | None = None
    """Optional SQL Server named instance resolved via SQL Server Browser UDP 1434 when `port` is `None`."""
    database: str = "master"
    """Initial database catalog selected during TDS7 Login."""
    user: str = "sa"
    """SQL Server login username."""
    password: str = ""
    """SQL Server login password."""
    application_name: str = "vertebra-mssql"
    """Application name reported in TDS7 `LOGIN7` client properties."""
    encryption: str = "required"
    """TDS encryption mode (`required`, `optional`, `not_supported`, or `strict`)."""
    trust_server_certificate: bool = False
    """When True, skip X.509 hostname and CA chain verification during TDS Pre-Login TLS negotiation."""
    ca_pem: bytes | str | None = None
    """Optional custom root CA certificate bundle in PEM format (`bytes` or UTF-8 `str`)."""
    client_cert_pem: bytes | None = None
    """Optional mTLS client leaf certificate in PEM format."""
    client_key_pem: bytes | None = None
    """Optional mTLS client private key in PEM format."""
    server_name: str | None = None
    """Optional TLS SNI server name override."""
    connect_timeout_ms: int = 10_000
    """TCP and TDS handshake timeout in milliseconds."""
    query_timeout_ms: int = 30_000
    """Per-statement execution timeout in milliseconds before sending an out-of-band `ATTENTION` packet."""
    read_only_intent: bool = False
    """When True, set `ApplicationIntent=ReadOnly` in `LOGIN7` for Always On read-intent routing."""
    cloud_sql_instance: str | None = None
    """Optional Google Cloud SQL for SQL Server instance connection name (`project:region:instance`)."""
    cloudsql_ip_type: str = "PUBLIC"
    """Cloud SQL instance IP address type (`PUBLIC`, `PRIVATE`, or `PSC`)."""
    cloudsql_auth_type: str = "PASSWORD"
    """Cloud SQL authentication mode (`PASSWORD` or `IAM`)."""
    cloudsql_proxy_addr: str | None = None
    """Optional local address override for Cloud SQL Admin API mTLS `:3307` proxy testing."""
    connector_retry_count: int = DEFAULT_CONNECTOR_RETRY_COUNT
    """Maximum retry attempts on transient Cloud SQL dialer errors (defaults to `3`; `0` disables retries)."""
    connector_retry_delay: float = DEFAULT_CONNECTOR_RETRY_DELAY
    """Initial backoff delay in seconds before jittered exponential dialer retries (defaults to `0.5`)."""
    connector_retry_max_delay: float = DEFAULT_CONNECTOR_RETRY_MAX_DELAY
    """Upper bound in seconds on exponential backoff between dialer retry attempts (defaults to `5.0`)."""
    token_provider: Any = None
    """Optional cloud database token provider (`AzureEntraTokenProvider`) for TDS `FEDAUTH` authentication."""
    aad_token: str | None = None
    """Optional static Azure Entra ID bearer token for TDS `FEDAUTH` authentication."""
    pool_min_size: int = 1
    """Minimum number of pooled TDS sessions per worker."""
    pool_max_size: int = 10
    """Maximum number of pooled TDS sessions per worker."""
    statement_cache_size: int = 256
    """Maximum number of rewritten `@P1` statements stored in the shared-memory statement cache."""
    broker: Any = None
    """Optional shared-memory `DatabaseBroker` coordinating cross-worker connection and statement leases."""
    tls_profile: str = "compatible"
    """TLS profile (`compatible` or `strict`); `strict` allows only TLS 1.3 with `X25519MLKEM768`, `SECP384R1MLKEM1024`, or `SECP384R1` key exchange and needs `encryption="strict"` or a Cloud SQL connector endpoint."""

    def __post_init__(self) -> None:
        for field_name, value in (
            ("dsn", self.dsn),
            ("host", self.host),
            ("instance_name", self.instance_name),
            ("database", self.database),
            ("user", self.user),
            ("application_name", self.application_name),
            ("server_name", self.server_name),
        ):
            if value is not None and "\x00" in value:
                msg = f"MSSQLConfig.{field_name} must not contain NUL bytes"
                raise ImproperConfigurationError(msg)
        host_part, host_instance = _split_host_instance(self.host)
        if host_instance is not None:
            msgspec.structs.force_setattr(self, "host", host_part)
            if self.instance_name is None:
                msgspec.structs.force_setattr(self, "instance_name", host_instance)
            else:
                validated_explicit = _validate_instance_name(self.instance_name)
                if validated_explicit.lower() != host_instance.lower():
                    msg = (
                        f"Conflicting MSSQLConfig instance names: host specifies {host_instance!r} "
                        f"and instance_name specifies {validated_explicit!r}"
                    )
                    raise ImproperConfigurationError(msg)
                msgspec.structs.force_setattr(self, "instance_name", validated_explicit)
        elif self.instance_name is not None:
            msgspec.structs.force_setattr(self, "instance_name", _validate_instance_name(self.instance_name))
        if not self.host or not self.host.strip():
            msg = "MSSQLConfig.host must not be empty"
            raise ImproperConfigurationError(msg)
        if self.port is None:
            if self.instance_name is None:
                msgspec.structs.force_setattr(self, "port", _DEFAULT_MSSQL_PORT)
        else:
            _validate_port(self.port)
        if self.encryption.strip().lower() not in _VALID_ENCRYPTION_MODES:
            msg = f"Unsupported MSSQLConfig.encryption mode: {self.encryption!r}"
            raise ImproperConfigurationError(msg)
        msgspec.structs.force_setattr(self, "tls_profile", MSSQLCore.normalize_tls_profile(self.tls_profile))
        self._validate_tls_profile_encryption()
        normalized_ca = self._normalize_pem_bytes(self.ca_pem, "ca_pem")
        if normalized_ca is not None and (type(self.ca_pem) is not bytes or normalized_ca != self.ca_pem):
            msgspec.structs.force_setattr(self, "ca_pem", normalized_ca)
        self._validate_pem_bytes(self.client_cert_pem, "client_cert_pem")
        self._validate_pem_bytes(self.client_key_pem, "client_key_pem")
        validate_connector_retry_config(
            self.connector_retry_count,
            self.connector_retry_delay,
            self.connector_retry_max_delay,
        )
        if self.aad_token is not None:
            if "\x00" in self.aad_token:
                msg = "MSSQLConfig.aad_token must not contain NUL bytes"
                raise ImproperConfigurationError(msg)
            trimmed_token = self.aad_token.strip()
            if not trimmed_token:
                msg = "MSSQLConfig.aad_token must not be empty or whitespace"
                raise ImproperConfigurationError(msg)
            if trimmed_token != self.aad_token:
                msgspec.structs.force_setattr(self, "aad_token", trimmed_token)
        has_entra_provider = isinstance(self.token_provider, AzureEntraTokenProvider)
        if self.aad_token is not None or has_entra_provider:
            self._validate_entra_transport_security()
        if has_entra_provider:
            msgspec.structs.force_setattr(
                self,
                "token_provider",
                self.token_provider.with_default_scope(AZURE_MSSQL_SCOPE),
            )

    def __repr__(self) -> str:
        redacted_dsn = self._redact_dsn(self.dsn)
        provider_name = type(self.token_provider).__name__ if self.token_provider is not None else None
        return (
            f"MSSQLConfig(dsn={redacted_dsn!r}, host={self.host!r}, port={self.port!r}, "
            f"instance_name={self.instance_name!r}, database={self.database!r}, user={self.user!r}, "
            f"password='[REDACTED]', encryption={self.encryption!r}, "
            f"trust_server_certificate={self.trust_server_certificate!r}, "
            f"read_only_intent={self.read_only_intent!r}, cloud_sql_instance={self.cloud_sql_instance!r}, "
            f"token_provider={provider_name!r})"
        )

    @staticmethod
    def rewrite_placeholders(sql: str) -> tuple[str, int]:
        """Rewrite `?` and `$1` placeholders into T-SQL `@P1, @P2, ...` parameters."""
        return MSSQLCore.rewrite_placeholders(sql)

    def to_cloud_dialer_config(self) -> CloudSQLConfig | None:
        """Return `CloudSQLConfig` when `cloud_sql_instance` is set."""
        if self.cloud_sql_instance:
            ip_raw = self.cloudsql_ip_type.strip().upper()
            ip_type: Any = ip_raw if ip_raw in {"PUBLIC", "PRIVATE", "PSC"} else "PUBLIC"
            return CloudSQLConfig(
                instance_connection_name=self.cloud_sql_instance,
                enable_iam_auth=(self.cloudsql_auth_type.strip().upper() == "IAM"),
                ip_type=ip_type,
                connector_retry_count=self.connector_retry_count,
                connector_retry_delay=self.connector_retry_delay,
                connector_retry_max_delay=self.connector_retry_max_delay,
            )
        return None

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Construct an `MSSQLConfig` from an `mssql://` or `sqlserver://` URI."""
        parsed = urlparse(url)
        query_params = dict(parse_qsl(parsed.query, keep_blank_values=True)) if parsed.query else {}
        kwargs: dict[str, Any] = {"dsn": url}
        parsed_host, authority_instance, explicit_port = _parse_authority_host_port(parsed.netloc, url)
        if parsed_host:
            kwargs["host"] = parsed_host
        kwargs["port"] = explicit_port

        query_instance: str | None = None
        raw_query_instance_name = query_params.get("instance_name")
        raw_query_instance = query_params.get("instance")
        if raw_query_instance_name is not None and raw_query_instance is not None:
            v1 = _validate_instance_name(raw_query_instance_name)
            v2 = _validate_instance_name(raw_query_instance)
            if v1.lower() != v2.lower():
                msg = f"Conflicting MSSQL instance query parameters: {v1!r} and {v2!r}"
                raise ImproperConfigurationError(msg)
            query_instance = v1
        elif raw_query_instance_name is not None:
            query_instance = _validate_instance_name(raw_query_instance_name)
        elif raw_query_instance is not None:
            query_instance = _validate_instance_name(raw_query_instance)

        resolved_instance: str | None = authority_instance
        if query_instance is not None:
            if resolved_instance is not None and resolved_instance.lower() != query_instance.lower():
                msg = (
                    f"Conflicting MSSQL instance names in URL: authority specifies {resolved_instance!r} "
                    f"and query specifies {query_instance!r}"
                )
                raise ImproperConfigurationError(msg)
            if resolved_instance is None:
                resolved_instance = query_instance
        kwargs["instance_name"] = resolved_instance
        db_name = parsed.path.lstrip("/") if parsed.path else ""
        if db_name:
            kwargs["database"] = db_name
        if parsed.username:
            kwargs["user"] = parsed.username
        if parsed.password is not None:
            kwargs["password"] = parsed.password
        if "application_name" in query_params:
            kwargs["application_name"] = query_params["application_name"]
        elif "appname" in query_params:
            kwargs["application_name"] = query_params["appname"]
        if "encryption" in query_params:
            kwargs["encryption"] = query_params["encryption"]
        elif "encrypt" in query_params:
            kwargs["encryption"] = query_params["encrypt"]
        if "trust_server_certificate" in query_params:
            raw_trust = query_params["trust_server_certificate"].lower()
            kwargs["trust_server_certificate"] = raw_trust in {"1", "true", "yes"}
        elif "TrustServerCertificate" in query_params:
            raw_trust = query_params["TrustServerCertificate"].lower()
            kwargs["trust_server_certificate"] = raw_trust in {"1", "true", "yes"}
        if "tls_profile" in query_params:
            kwargs["tls_profile"] = query_params["tls_profile"]
        if "ca_pem" in query_params:
            kwargs["ca_pem"] = query_params["ca_pem"]
        if "aad_token" in query_params:
            kwargs["aad_token"] = query_params["aad_token"]
        if "application_intent" in query_params:
            raw_intent = query_params["application_intent"].lower()
            kwargs["read_only_intent"] = raw_intent in {"readonly", "read_only"}
        elif "ApplicationIntent" in query_params:
            raw_intent = query_params["ApplicationIntent"].lower()
            kwargs["read_only_intent"] = raw_intent in {"readonly", "read_only"}
        if "connect_timeout_ms" in query_params:
            kwargs["connect_timeout_ms"] = int(query_params["connect_timeout_ms"])
        if "query_timeout_ms" in query_params:
            kwargs["query_timeout_ms"] = int(query_params["query_timeout_ms"])
        if "cloud_sql_instance" in query_params:
            kwargs["cloud_sql_instance"] = query_params["cloud_sql_instance"]
        elif "cloudsql_instance" in query_params:
            kwargs["cloud_sql_instance"] = query_params["cloudsql_instance"]
        if "cloudsql_ip_type" in query_params:
            kwargs["cloudsql_ip_type"] = query_params["cloudsql_ip_type"]
        if "cloudsql_auth_type" in query_params:
            kwargs["cloudsql_auth_type"] = query_params["cloudsql_auth_type"]
        if "cloudsql_proxy_addr" in query_params:
            kwargs["cloudsql_proxy_addr"] = query_params["cloudsql_proxy_addr"]
        if "connector_retry_count" in query_params:
            kwargs["connector_retry_count"] = parse_connector_retry_count(query_params["connector_retry_count"])
        if "connector_retry_delay" in query_params:
            kwargs["connector_retry_delay"] = parse_connector_retry_delay(
                query_params["connector_retry_delay"], field_name="connector_retry_delay"
            )
        if "connector_retry_max_delay" in query_params:
            kwargs["connector_retry_max_delay"] = parse_connector_retry_delay(
                query_params["connector_retry_max_delay"], field_name="connector_retry_max_delay"
            )
        url_provider_kwargs, url_auth_modes = cls._extract_url_entra_params(query_params)
        clean_overrides = dict(overrides)
        synthesized_provider = cls._resolve_entra_token_provider(
            clean_overrides,
            base_provider_kwargs=url_provider_kwargs,
            base_auth_modes=url_auth_modes,
        )
        if synthesized_provider is not None and "token_provider" not in clean_overrides:
            kwargs["token_provider"] = synthesized_provider
        kwargs.update(clean_overrides)
        return cls(**kwargs)

    @classmethod
    def from_dsn(cls, dsn: str, **overrides: Any) -> Self:
        """Construct an `MSSQLConfig` from an `mssql://` or `sqlserver://` DSN."""
        return cls.from_url(dsn, **overrides)

    def pool_key(self) -> tuple[Any, ...]:
        """Return the canonical shared-pool fingerprint tuple."""
        token_digest = hashlib.sha256(self.aad_token.encode("utf-8")).hexdigest() if self.aad_token is not None else ""
        base_key = (
            "mssql",
            self.host.lower(),
            self.port,
            (self.instance_name or "").lower(),
            self.database,
            self.user,
            self.cloud_sql_instance or "",
            token_digest,
        )
        if self.token_provider is None:
            return base_key
        try:
            provider_key: Any = hash(self.token_provider)
        except TypeError:
            provider_key = id(self.token_provider)
        return (*base_key, type(self.token_provider).__qualname__, provider_key)

    def resolve_aad_token_sync(self, *, force_refresh: bool = False) -> str | None:
        """Synchronously resolve an Azure Entra ID bearer token from `token_provider`."""
        if self.token_provider is None:
            return None
        resolve_fn: Callable[..., Any] | None = getattr(self.token_provider, "resolve_sync", None)
        if not callable(resolve_fn):
            msg = "MSSQLConfig.token_provider must implement resolve_sync()"
            raise ImproperConfigurationError(msg)
        raw = resolve_fn(force_refresh=force_refresh)
        return self._validate_resolved_token(raw)

    async def resolve_aad_token_async(self, *, force_refresh: bool = False) -> str | None:
        """Asynchronously resolve an Azure Entra ID bearer token from `token_provider`."""
        if self.token_provider is None:
            return None
        resolve_fn: Callable[..., Awaitable[Any]] | None = getattr(self.token_provider, "resolve_async", None)
        if not callable(resolve_fn):
            msg = "MSSQLConfig.token_provider must implement resolve_async()"
            raise ImproperConfigurationError(msg)
        raw = await resolve_fn(force_refresh=force_refresh)
        return self._validate_resolved_token(raw)

    def create_sync_driver(self, **kwargs: Any) -> Any:
        """Instantiate `SyncMSSQLDriver` bound to this configuration."""
        sync_cls, _ = self.resolve_driver_classes()
        return sync_cls(self, **kwargs)

    def create_async_driver(self, **kwargs: Any) -> Any:
        """Instantiate `AsyncMSSQLDriver` bound to this configuration."""
        _, async_cls = self.resolve_driver_classes()
        return async_cls(self, **kwargs)

    def build_sync_driver(self, registry: Any) -> Any:
        """Instantiate `SyncMSSQLDriver` with shared `LeaseBroker` and optional Cloud SQL dialer."""
        return build_dialer_driver(self, registry, sync=True)

    def build_async_driver(self, registry: Any) -> Any:
        """Instantiate `AsyncMSSQLDriver` with shared `LeaseBroker` and optional Cloud SQL dialer."""
        return build_dialer_driver(self, registry, sync=False)

    @staticmethod
    def _validate_resolved_token(raw: Any) -> str:
        """Validate a resolved bearer token string and reject blank or NUL-containing values."""
        if not isinstance(raw, str) or "\x00" in raw or not raw.strip():
            msg = "MSSQLConfig.token_provider must return a non-empty bearer token string"
            raise ImproperConfigurationError(msg)
        return raw.strip()

    @staticmethod
    def _redact_dsn(dsn: str) -> str:
        """Return `dsn` with any embedded URI password or secret query parameter replaced by `[REDACTED]`."""
        parsed = urlparse(dsn)
        redacted_query = parsed.query
        if parsed.query:
            pairs = parse_qsl(parsed.query, keep_blank_values=True)
            if any(k.lower() in _REDACTED_QUERY_KEYS for k, _ in pairs):
                redacted_pairs = [(k, "[REDACTED]" if k.lower() in _REDACTED_QUERY_KEYS else v) for k, v in pairs]
                redacted_query = urlencode(redacted_pairs)
        if parsed.password is None:
            if redacted_query == parsed.query:
                return dsn
            return urlunparse(parsed._replace(query=redacted_query))
        host_part = f"[{parsed.hostname}]" if parsed.hostname and ":" in parsed.hostname else (parsed.hostname or "")
        if parsed.port is not None:
            host_part = f"{host_part}:{parsed.port}"
        user_part = f"{parsed.username}:[REDACTED]@" if parsed.username is not None else ":[REDACTED]@"
        return urlunparse(parsed._replace(netloc=f"{user_part}{host_part}", query=redacted_query))

    def _validate_tls_profile_encryption(self) -> None:
        """Reject the strict TLS profile unless TLS is established before the TDS handshake.

        Encryption mode `strict` and Cloud SQL connector endpoints open TLS first, so the profile applies.
        The `required` mode negotiates TLS inside the TDS login exchange, where the profile cannot be
        applied, and the remaining modes can send plaintext.
        """
        if self.tls_profile != "strict":
            return
        if self.encryption.strip().lower() in _TLS_BEFORE_TDS_ENCRYPTION_MODES:
            return
        if self.cloud_sql_instance and self.cloudsql_proxy_addr:
            return
        msg = (
            f"MSSQLConfig.tls_profile='strict' cannot be combined with MSSQLConfig.encryption={self.encryption!r}; "
            "use encryption='strict' or a Cloud SQL connector endpoint"
        )
        raise ImproperConfigurationError(msg)

    def _validate_entra_transport_security(self) -> None:
        """Reject settings that could expose an Entra bearer token to a remote or unverified server.

        Login-only and disabled encryption modes let the `LOGIN7` packet travel without TLS when the
        server declines encryption, and `trust_server_certificate` accepts any server certificate.
        Loopback hosts are exempt.
        """
        if is_loopback_host(self.host):
            return
        if self.encryption.strip().lower() not in _VERIFIED_SESSION_ENCRYPTION_MODES:
            msg = (
                f"AzureEntraTokenProvider requires an encrypted login on remote hosts and cannot be used "
                f"with MSSQLConfig.encryption={self.encryption!r}; use 'required' or 'strict'"
            )
            raise ImproperConfigurationError(msg)
        if self.trust_server_certificate:
            msg = (
                "AzureEntraTokenProvider requires server certificate verification on remote hosts "
                "and cannot be used with MSSQLConfig.trust_server_certificate=True"
            )
            raise ImproperConfigurationError(msg)

    @staticmethod
    def _normalize_pem_bytes(pem: object, field_name: str) -> bytes | None:
        """Normalize an optional PEM `bytes` or UTF-8 `str` into validated PEM bytes."""
        if pem is None:
            return None
        if isinstance(pem, str):
            if "\x00" in pem:
                msg = f"Invalid PEM bundle in MSSQLConfig.{field_name}: must not contain NUL bytes"
                raise ImproperConfigurationError(msg)
            if not pem.strip():
                msg = f"Invalid PEM bundle in MSSQLConfig.{field_name}: must not be empty"
                raise ImproperConfigurationError(msg)
            pem_bytes = pem.encode("utf-8")
        elif isinstance(pem, (bytes, bytearray, memoryview)):
            pem_bytes = bytes(pem)
            if b"\x00" in pem_bytes:
                msg = f"Invalid PEM bundle in MSSQLConfig.{field_name}: must not contain NUL bytes"
                raise ImproperConfigurationError(msg)
            if not pem_bytes.strip():
                msg = f"Invalid PEM bundle in MSSQLConfig.{field_name}: must not be empty"
                raise ImproperConfigurationError(msg)
        else:
            msg = f"Invalid PEM bundle in MSSQLConfig.{field_name}: expected bytes or str, got {type(pem).__name__}"
            raise ImproperConfigurationError(msg)
        if b"-----BEGIN " not in pem_bytes or b"-----END " not in pem_bytes:
            msg = f"Invalid PEM bundle in MSSQLConfig.{field_name}: missing PEM header/footer"
            raise ImproperConfigurationError(msg)
        return pem_bytes

    @staticmethod
    def _validate_pem_bytes(pem: object, field_name: str) -> None:
        """Validate that optional PEM bytes contain PEM header and footer markers."""
        if pem is None:
            return
        if not isinstance(pem, (bytes, bytearray, memoryview)) or b"-----BEGIN " not in pem or b"-----END " not in pem:
            msg = f"Invalid PEM bundle in MSSQLConfig.{field_name}: missing PEM header/footer"
            raise ImproperConfigurationError(msg)

    @staticmethod
    def _extract_url_entra_params(query_params: dict[str, str]) -> tuple[dict[str, Any], dict[str, Any]]:
        """Extract Entra provider arguments and `fedauth`/`authentication` modes from URL query params."""
        provider_kwargs: dict[str, Any] = {}
        for key in _ENTRA_PROVIDER_FIELD_KEYS:
            if key in query_params:
                provider_kwargs[key] = query_params[key]
        auth_modes: dict[str, Any] = {}
        if "fedauth" in query_params:
            auth_modes["fedauth"] = query_params["fedauth"]
        elif "FedAuth" in query_params:
            auth_modes["fedauth"] = query_params["FedAuth"]
        if "authentication" in query_params:
            auth_modes["authentication"] = query_params["authentication"]
        elif "Authentication" in query_params:
            auth_modes["authentication"] = query_params["Authentication"]
        return provider_kwargs, auth_modes

    @staticmethod
    def _resolve_entra_token_provider(
        overrides: dict[str, Any],
        *,
        base_provider_kwargs: dict[str, Any] | None = None,
        base_auth_modes: dict[str, Any] | None = None,
        existing_provider: Any = None,
    ) -> AzureEntraTokenProvider | None:
        """Pop Entra keys from `overrides` and synthesize an `AzureEntraTokenProvider` when requested."""
        provider_kwargs: dict[str, Any] = dict(base_provider_kwargs or {})
        for key in _ENTRA_PROVIDER_FIELD_KEYS:
            if key in overrides:
                popped = overrides.pop(key)
                if popped is not None:
                    provider_kwargs[key] = popped
                else:
                    provider_kwargs.pop(key, None)

        auth_modes: dict[str, Any] = dict(base_auth_modes or {})
        for key in _ENTRA_AUTH_MODE_KEYS:
            if key in overrides:
                popped_mode = overrides.pop(key)
                if popped_mode is not None:
                    auth_modes[key] = popped_mode
                else:
                    auth_modes.pop(key, None)

        normalized_modes: dict[str, str] = {}
        entra_auth_requested = False
        sql_password_requested = False
        for key, raw_mode in auth_modes.items():
            if not isinstance(raw_mode, str):
                msg = f"MSSQL {key} must be a string, got {raw_mode!r}"
                raise ImproperConfigurationError(msg)
            normalized = raw_mode.strip().lower().replace("_", "").replace("-", "").replace(" ", "")
            if normalized == "activedirectorypassword":
                msg = (
                    "MSSQL authentication='ActiveDirectoryPassword' (Microsoft Entra ID ROPC username/password "
                    "grant) is unsupported. Pass AzureEntraTokenProvider via token_provider= using client "
                    "credentials, Workload Identity, Managed Identity/IMDS, or a custom fetcher instead."
                )
                raise ImproperConfigurationError(msg)
            if key == "authentication" and normalized == "sqlpassword":
                sql_password_requested = True
            elif normalized in _SUPPORTED_ENTRA_AUTH_MODES:
                entra_auth_requested = True
            else:
                msg = (
                    f"Unsupported MSSQL {key}={raw_mode!r}; expected ActiveDirectoryServicePrincipal, "
                    "ActiveDirectoryWorkloadIdentity, ActiveDirectoryManagedIdentity, or "
                    "ActiveDirectoryDefault (ActiveDirectoryPassword ROPC is unsupported)"
                )
                raise ImproperConfigurationError(msg)
            normalized_modes[key] = normalized

        if len(set(normalized_modes.values())) > 1:
            msg = f"Conflicting MSSQL authentication and fedauth modes: {auth_modes!r}"
            raise ImproperConfigurationError(msg)

        filtered_provider_kwargs = {k: v for k, v in provider_kwargs.items() if v is not None}
        if sql_password_requested and filtered_provider_kwargs:
            msg = "MSSQL authentication='SqlPassword' cannot be combined with Microsoft Entra credential parameters"
            raise ImproperConfigurationError(msg)

        if "token_provider" in overrides:
            return None
        if isinstance(existing_provider, AzureEntraTokenProvider):
            if filtered_provider_kwargs:
                return msgspec.structs.replace(existing_provider, **filtered_provider_kwargs)
            return None
        if existing_provider is not None:
            return None
        if entra_auth_requested or filtered_provider_kwargs:
            return AzureEntraTokenProvider(**filtered_provider_kwargs)
        return None

    @classmethod
    def _resolve_driver_config(
        cls,
        config: "MSSQLConfig | str | None",
        overrides: dict[str, Any],
        dialer: Any = None,
    ) -> "MSSQLConfig":
        """Resolve `config`, keyword `overrides`, and optional `dialer` into an `MSSQLConfig` instance."""
        clean_overrides = dict(overrides)
        if isinstance(config, str):
            resolved = cls.from_url(config, **clean_overrides)
        elif isinstance(config, MSSQLConfig):
            synthesized = cls._resolve_entra_token_provider(
                clean_overrides,
                existing_provider=config.token_provider,
            )
            if synthesized is not None and "token_provider" not in clean_overrides:
                clean_overrides["token_provider"] = synthesized
            resolved = msgspec.structs.replace(config, **clean_overrides) if clean_overrides else config
        else:
            dsn = clean_overrides.pop("dsn", None)
            if isinstance(dsn, str) and dsn.startswith(("mssql://", "sqlserver://")):
                resolved = cls.from_url(dsn, **clean_overrides)
            else:
                if dsn is not None:
                    clean_overrides["dsn"] = dsn
                synthesized = cls._resolve_entra_token_provider(clean_overrides)
                if synthesized is not None and "token_provider" not in clean_overrides:
                    clean_overrides["token_provider"] = synthesized
                resolved = cls(**clean_overrides)

        if dialer is not None and not resolved.cloud_sql_instance:
            dialer_cfg = getattr(dialer, "config", None)
            instance_name = getattr(dialer_cfg, "instance_connection_name", None) if dialer_cfg is not None else None
            if instance_name:
                ip_type = str(getattr(dialer_cfg, "ip_type", resolved.cloudsql_ip_type))
                auth_type = "IAM" if getattr(dialer_cfg, "enable_iam_auth", False) else resolved.cloudsql_auth_type
                resolved = msgspec.structs.replace(
                    resolved,
                    cloud_sql_instance=str(instance_name),
                    cloudsql_ip_type=ip_type,
                    cloudsql_auth_type=auth_type,
                )
        return resolved


_VALID_ENCRYPTION_MODES: Final[frozenset[str]] = frozenset(
    {
        "required",
        "require",
        "true",
        "on",
        "yes",
        "mandatory",
        "optional",
        "login_only",
        "login-only",
        "prefer",
        "strict",
        "verify-full",
        "verify_full",
        "verify-ca",
        "verify_ca",
        "not_supported",
        "disabled",
        "disable",
        "false",
        "off",
        "no",
    }
)
_TLS_BEFORE_TDS_ENCRYPTION_MODES: Final[frozenset[str]] = frozenset(
    {"strict", "verify-full", "verify_full", "verify-ca", "verify_ca"}
)
_VERIFIED_SESSION_ENCRYPTION_MODES: Final[frozenset[str]] = frozenset(
    {
        "required",
        "require",
        "true",
        "on",
        "yes",
        "mandatory",
        "strict",
        "verify-full",
        "verify_full",
        "verify-ca",
        "verify_ca",
    }
)
_ENTRA_PROVIDER_FIELD_KEYS: Final[tuple[str, ...]] = (
    "tenant_id",
    "client_id",
    "client_secret",
    "federated_token_file",
    "authority_host",
    "token_endpoint",
    "imds_endpoint",
    "scope",
)
_ENTRA_AUTH_MODE_KEYS: Final[tuple[str, ...]] = (
    "fedauth",
    "authentication",
)
_SUPPORTED_ENTRA_AUTH_MODES: Final[frozenset[str]] = frozenset(
    {
        "activedirectoryserviceprincipal",
        "activedirectoryworkloadidentity",
        "activedirectorymanagedidentity",
        "activedirectorymsi",
        "activedirectorydefault",
    }
)
_REDACTED_QUERY_KEYS: Final[frozenset[str]] = frozenset(
    {
        "aad_token",
        "client_secret",
        "password",
    }
)
