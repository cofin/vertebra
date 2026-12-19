"""MySQL and MariaDB configuration and statement compilation settings."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Self
from urllib.parse import parse_qs, unquote, urlparse, urlsplit

import msgspec

from vertebra._vertebra import AsyncGcpTokenCache, SyncGcpTokenCache
from vertebra.db.adapters.mysql.core import MySQLCore
from vertebra.db.cloud import (
    AZURE_MYSQL_SCOPE,
    AWSRDSIAMTokenProvider,
    AzureEntraTokenProvider,
    CloudSQLConfig,
    CloudSQLInstanceURI,
    aws_rds_root_ca_pem,
)
from vertebra.db.cloud._common import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    is_loopback_host,
    parse_connector_retry_count,
    parse_connector_retry_delay,
    validate_connector_retry_config,
)
from vertebra.db.driver._common import MYSQL_DIALECT_TAG, BaseDatabaseConfig, build_dialer_driver
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.db.cloud import DatabaseTokenProvider

__all__ = (
    "MySQLConfig",
    "MySQLPoolConfig",
    "MySQLStatementConfig",
    "build_mysql_client_kwargs",
    "is_mysql_auth_rejection",
)


class MySQLPoolConfig(FrozenBaseStruct, frozen=True, gc=False):
    """Pool configuration for MySQL and MariaDB connections."""

    min_size: int = 1
    max_size: int = 10
    max_lifetime: float = 1800.0
    idle_timeout: float = 300.0
    acquire_timeout: float = 30.0


class MySQLStatementConfig(FrozenBaseStruct, frozen=True, gc=False):
    """Statement compilation configuration for MySQL and MariaDB (`?` / `%s` binds)."""

    dialect: str = "mysql"
    param_style: str = "qmark"
    statement_cache_size: int = 128


class MySQLConfig(BaseDatabaseConfig, frozen=True):
    """Configuration for `SyncMySQLDriver` and `AsyncMySQLDriver`.

    `ssl_mode` and `ssl_ca` hold only what the caller set; `None` means unset. `canonical_ssl_mode`
    resolves the effective mode: an explicit DSN ssl parameter, then the `ssl_mode` field, then a default.
    The default is `verify-full` for `AWSRDSIAMTokenProvider` or `AzureEntraTokenProvider` on a remote host,
    `require` for any other token provider or for loopback, unix-socket, and Cloud SQL targets, and `prefer`
    without a token provider. `effective_ssl_ca` resolves explicit `ssl_ca`, then a DSN CA parameter, and
    supplies the AWS RDS root CA bundle only for a remote `AWSRDSIAMTokenProvider` target with neither source.
    Remote cloud IAM targets reject explicit `disable` and `prefer`.
    """

    dialect: ClassVar[str] = "mysql"
    dialect_tag: ClassVar[int] = MYSQL_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = (
        "mysql",
        "mariadb",
        "mysql+pymysql",
        "mysql+vtb",
        "mysql+vertebra",
        "mysql+vtb_async",
        "mysql+vertebra_async",
    )
    driver_module: ClassVar[str] = "vertebra.db.adapters.mysql.driver"
    sync_driver_name: ClassVar[str] = "SyncMySQLDriver"
    async_driver_name: ClassVar[str] = "AsyncMySQLDriver"

    dsn: str = "mysql://localhost:3306/vertebra"
    host: str = "localhost"
    port: int = 3306
    user: str = "root"
    password: str = ""
    database: str = "vertebra"
    unix_socket: str | None = None
    charset: str = "utf8mb4"
    autocommit: bool = True
    connect_timeout: float = 10.0
    read_timeout: float = 30.0
    write_timeout: float = 30.0
    ssl_mode: str | None = None
    ssl_ca: str | None = None
    ssl_cert: str | None = None
    ssl_key: str | None = None
    init_command: str | None = None
    min_size: int = 1
    max_size: int = 10
    statement_cache_size: int = 128
    cloud_sql_instance: str | None = None
    cloud_sql_ip_type: str = "PUBLIC"
    connector_retry_count: int = DEFAULT_CONNECTOR_RETRY_COUNT
    connector_retry_delay: float = DEFAULT_CONNECTOR_RETRY_DELAY
    connector_retry_max_delay: float = DEFAULT_CONNECTOR_RETRY_MAX_DELAY
    enable_iam_auth: bool = False
    iam_auth_options: Mapping[str, str] = msgspec.field(default_factory=dict)
    credentials_path: str | None = None
    credentials_json: str | None = None
    target_service_account: str | None = None
    token_provider: Any = None
    pool: MySQLPoolConfig = msgspec.field(default_factory=MySQLPoolConfig)
    statement: MySQLStatementConfig = msgspec.field(default_factory=MySQLStatementConfig)
    broker: Any = None
    tls_profile: str = "compatible"
    """TLS profile; only `compatible` is available for MySQL and MariaDB connections and `strict` is rejected."""

    def __post_init__(self) -> None:
        """Validate MySQL connection parameters, port bounds, NUL bytes, and TLS settings."""
        self._validate_nul_bytes()
        trimmed_dsn = self._validate_dsn_and_port()
        self._validate_ssl()
        self._validate_pool()
        self._validate_cloud_sql()
        self._normalize_token_provider()
        self._resolve_dsn(trimmed_dsn)
        self._validate_auth()

    @property
    def effective_direct_dsn(self) -> str:
        """Return the direct migration DSN, converting plain mysql:// to mysql+vtb://."""
        if self.dsn.startswith("mysql://"):
            return "mysql+vtb://" + self.dsn[len("mysql://") :]
        return self.dsn

    @property
    def explicit_ssl_mode(self) -> str | None:
        """Return the normalized SSL mode the caller set through the DSN or `ssl_mode`, or `None` when unset."""
        dsn_modes = self._dsn_ssl_modes()
        if dsn_modes:
            return dsn_modes[0]
        if self.ssl_mode is not None:
            return _CANONICAL_SSL_MODE_MAP[self.ssl_mode.strip().lower()]
        return None

    @property
    def canonical_ssl_mode(self) -> str:
        """Return the effective normalized SSL mode (`disable`, `prefer`, `require`, `verify-ca`, `verify-full`).

        An explicit mode wins. Otherwise cloud IAM providers on a remote host verify the server certificate and
        hostname, any other token provider requires TLS, and configs without a token provider prefer TLS.
        """
        explicit_mode = self.explicit_ssl_mode
        if explicit_mode is not None:
            return explicit_mode
        if self.token_provider is None:
            return "prefer"
        if self._is_remote_cloud_iam_target():
            return "verify-full"
        return "require"

    @property
    def effective_ssl_ca(self) -> str | None:
        """Return the effective SSL CA path or inline PEM bundle for the current target.

        Explicit ``ssl_ca`` takes precedence, followed by a DSN ``ssl_ca``, ``ssl-ca``, or ``sslca``
        parameter. When neither is provided and ``token_provider`` is an ``AWSRDSIAMTokenProvider``
        targeting a remote host, returns the bundled AWS RDS root CA PEM.
        """
        if self.ssl_ca is not None:
            return self.ssl_ca
        dsn_ssl_ca = self._dsn_ssl_ca()
        if dsn_ssl_ca is not None:
            return dsn_ssl_ca
        if isinstance(self.token_provider, AWSRDSIAMTokenProvider) and self._is_remote_cloud_iam_target():
            return aws_rds_root_ca_pem()
        return None

    def __repr__(self) -> str:
        """Return a redacted representation that omits credentials and tokens."""
        provider_name = type(self.token_provider).__name__ if self.token_provider is not None else None
        return (
            f"MySQLConfig(host={self.host!r}, port={self.port}, "
            f"user={self.user!r}, database={self.database!r}, "
            f"ssl_mode={self.canonical_ssl_mode!r}, password='***', "
            f"token_provider={provider_name!r})"
        )

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Parse a `mysql://` or `mariadb://` URL into a `MySQLConfig` instance."""
        query = cls._parse_cloudsql_dsn(url).query if cls._is_cloudsql_dsn(url) else parse_qs(urlparse(url).query)
        kwargs: dict[str, Any] = dict(overrides)
        for ssl_key in ("ssl_mode", "ssl-mode", "sslmode", "ssl"):
            if ssl_key in query and "ssl_mode" not in kwargs:
                kwargs["ssl_mode"] = query[ssl_key][0]
                break
        for ca_key in ("ssl_ca", "ssl-ca", "sslca"):
            if ca_key in query and "ssl_ca" not in kwargs:
                kwargs["ssl_ca"] = query[ca_key][0]
                break
        if "tls_profile" in query and "tls_profile" not in kwargs:
            kwargs["tls_profile"] = query["tls_profile"][0]
        if "unix_socket" in query and "unix_socket" not in kwargs:
            kwargs["unix_socket"] = query["unix_socket"][0]
        elif "socket" in query and "unix_socket" not in kwargs:
            kwargs["unix_socket"] = query["socket"][0]
        for csql_key in ("cloud_sql_instance", "cloudsql_instance"):
            if csql_key in query and "cloud_sql_instance" not in kwargs:
                kwargs["cloud_sql_instance"] = query[csql_key][0]
                break
        if "enable_iam_auth" in query and "enable_iam_auth" not in kwargs:
            kwargs["enable_iam_auth"] = query["enable_iam_auth"][0].lower() in {
                "1",
                "true",
                "yes",
                "on",
            }
        if "charset" in query and "charset" not in kwargs:
            kwargs["charset"] = query["charset"][0]
        for cache_key in ("statement_cache_size", "statement_cache_capacity"):
            if cache_key in query and "statement_cache_size" not in kwargs:
                kwargs["statement_cache_size"] = int(query[cache_key][0])
                break
        if "autocommit" in query and "autocommit" not in kwargs:
            kwargs["autocommit"] = query["autocommit"][0].lower() in {
                "1",
                "true",
                "yes",
                "on",
            }
        if "connector_retry_count" in query and "connector_retry_count" not in kwargs:
            kwargs["connector_retry_count"] = parse_connector_retry_count(query["connector_retry_count"][0])
        if "connector_retry_delay" in query and "connector_retry_delay" not in kwargs:
            kwargs["connector_retry_delay"] = parse_connector_retry_delay(
                query["connector_retry_delay"][0], field_name="connector_retry_delay"
            )
        if "connector_retry_max_delay" in query and "connector_retry_max_delay" not in kwargs:
            kwargs["connector_retry_max_delay"] = parse_connector_retry_delay(
                query["connector_retry_max_delay"][0], field_name="connector_retry_max_delay"
            )
        return cls(dsn=url, **kwargs)

    def pool_key(self) -> tuple[Any, ...]:
        """Return a deterministic pool identity tuple for `DatabaseRegistry`."""
        if self._is_cloudsql_dsn(self.dsn):
            parsed_cloudsql = self._parse_cloudsql_dsn(self.dsn)
            host = self.host
            port = self.port
            db = parsed_cloudsql.database or self.database
            user = parsed_cloudsql.user or self.user
        else:
            parsed = urlparse(self.dsn)
            has_dsn = bool(self.dsn and self.dsn != _DEFAULT_DSN)
            host = (parsed.hostname or self.host) if has_dsn else self.host
            port = (parsed.port or self.port) if has_dsn else self.port
            db = (parsed.path.lstrip("/") or self.database) if has_dsn else self.database
            user = (unquote(parsed.username) if parsed.username else self.user) if has_dsn else self.user
        base_key = (
            self.dialect,
            host,
            port,
            db,
            user,
            self.canonical_ssl_mode,
            self.cloud_sql_instance or "",
        )
        if self.token_provider is None:
            return base_key
        try:
            provider_key: Any = hash(self.token_provider)
        except TypeError:
            provider_key = id(self.token_provider)
        return (*base_key, type(self.token_provider).__qualname__, provider_key)

    def parse_dsn_params_sync(self, *, force_refresh: bool = False) -> dict[str, Any]:
        """Extract normalized connection parameters synchronously, refreshing IAM tokens if enabled."""
        params = self._parse_dsn_fields()
        if self.token_provider is not None or self.enable_iam_auth:
            iam_token = self.resolve_iam_password_sync(force_refresh=force_refresh)
            if iam_token:
                params["password"] = iam_token
        return params

    async def parse_dsn_params_async(self, *, force_refresh: bool = False) -> dict[str, Any]:
        """Extract normalized connection parameters asynchronously, refreshing IAM tokens if enabled."""
        params = self._parse_dsn_fields()
        if self.token_provider is not None or self.enable_iam_auth:
            iam_token = await self.resolve_iam_password_async(force_refresh=force_refresh)
            if iam_token:
                params["password"] = iam_token
        return params

    def to_cloud_dialer_config(self) -> CloudSQLConfig | None:
        """Return a `CloudSQLConfig` when `cloud_sql_instance` is set, else `None`."""
        if not self.cloud_sql_instance:
            return None
        return CloudSQLConfig(
            instance_connection_name=self.cloud_sql_instance,
            enable_iam_auth=self.enable_iam_auth,
            ip_type=self.cloud_sql_ip_type.strip().upper(),
            connector_retry_count=self.connector_retry_count,
            connector_retry_delay=self.connector_retry_delay,
            connector_retry_max_delay=self.connector_retry_max_delay,
        )

    def resolve_iam_password_sync(self, *, force_refresh: bool = False) -> str | None:
        """Resolve a short-lived cloud IAM token synchronously from `token_provider` or `SyncGcpTokenCache`."""
        provider: DatabaseTokenProvider | None = self.token_provider
        if provider is not None:
            return str(provider.resolve_sync(force_refresh=force_refresh))
        if not self.enable_iam_auth:
            return None
        opts = self._build_iam_options()
        cache = SyncGcpTokenCache(opts)
        snap = cache.get_token(force_refresh=force_refresh)
        return str(snap.access_token)

    async def resolve_iam_password_async(self, *, force_refresh: bool = False) -> str | None:
        """Resolve a short-lived cloud IAM token asynchronously from `token_provider` or `AsyncGcpTokenCache`."""
        provider: DatabaseTokenProvider | None = self.token_provider
        if provider is not None:
            return str(await provider.resolve_async(force_refresh=force_refresh))
        if not self.enable_iam_auth:
            return None
        opts = self._build_iam_options()
        cache = AsyncGcpTokenCache(opts)
        snap = await cache.get_token(force_refresh=force_refresh)
        return str(snap.access_token)

    def build_sync_driver(self, registry: Any) -> Any:
        """Instantiate `SyncMySQLDriver` with shared `LeaseBroker` and optional Cloud SQL dialer."""
        return build_dialer_driver(self, registry, sync=True)

    def build_async_driver(self, registry: Any) -> Any:
        """Instantiate `AsyncMySQLDriver` with shared `LeaseBroker` and optional Cloud SQL dialer."""
        return build_dialer_driver(self, registry, sync=False)

    def _validate_nul_bytes(self) -> None:
        """Reject NUL bytes in string connection fields."""
        for field_name, val in (
            ("dsn", self.dsn),
            ("host", self.host),
            ("user", self.user),
            ("database", self.database),
            ("unix_socket", self.unix_socket),
            ("ssl_ca", self.ssl_ca),
            ("ssl_cert", self.ssl_cert),
            ("ssl_key", self.ssl_key),
            ("init_command", self.init_command),
            ("cloud_sql_instance", self.cloud_sql_instance),
        ):
            if val is not None and "\x00" in val:
                msg = f"MySQL {field_name} must not contain NUL bytes"
                raise ImproperConfigurationError(msg)

    def _validate_dsn_and_port(self) -> str:
        """Validate non-empty, non-in-memory DSN and TCP port bounds, returning the stripped DSN."""
        trimmed_dsn = self.dsn.strip()
        lower_dsn = trimmed_dsn.lower()
        if not trimmed_dsn:
            msg = "MySQL dsn must not be empty"
            raise ImproperConfigurationError(msg)

        if (
            lower_dsn in {"memory", ":memory:"}
            or lower_dsn.startswith("memory://")
            or "://memory" in lower_dsn
            or "/:memory:" in lower_dsn
            or self.database.strip().lower() in {"memory", ":memory:"}
        ):
            msg = (
                "MySQL does not support in-memory ('memory://') execution; configure a MySQL or MariaDB server endpoint"
            )
            raise ImproperConfigurationError(msg)

        if not (1 <= self.port <= 65535):
            msg = f"MySQL port must be in 1..65535, got {self.port}"
            raise ImproperConfigurationError(msg)

        return trimmed_dsn

    def _validate_ssl(self) -> None:
        """Validate `ssl_mode` and normalize `tls_profile`."""
        if self.ssl_mode is not None and self.ssl_mode.strip().lower() not in _ALLOWED_SSL_MODES:
            msg = (
                f"Unsupported MySQL ssl_mode '{self.ssl_mode}'; "
                "expected disable, prefer, require, verify-ca, or verify-full"
            )
            raise ImproperConfigurationError(msg)

        msgspec.structs.force_setattr(self, "tls_profile", MySQLCore.normalize_tls_profile(self.tls_profile))

    def _validate_pool(self) -> None:
        """Validate timeouts, pool sizing bounds, and statement cache capacity."""
        if self.connect_timeout <= 0 or self.read_timeout <= 0 or self.write_timeout <= 0:
            msg = "MySQL timeouts must be positive"
            raise ImproperConfigurationError(msg)

        if self.min_size < 1 or self.max_size < self.min_size:
            msg = f"Invalid MySQL pool bounds: min_size={self.min_size}, max_size={self.max_size}"
            raise ImproperConfigurationError(msg)

        if self.statement_cache_size < 0:
            msg = "MySQL statement_cache_size must be non-negative"
            raise ImproperConfigurationError(msg)

    def _validate_cloud_sql(self) -> None:
        """Validate Cloud SQL IP type, connector retry parameters, and instance URI."""
        ip_upper = self.cloud_sql_ip_type.strip().upper()
        if ip_upper not in {"PUBLIC", "PRIVATE", "PSC"}:
            msg = f"Unsupported MySQL cloud_sql_ip_type '{self.cloud_sql_ip_type}'"
            raise ImproperConfigurationError(msg)

        validate_connector_retry_config(
            self.connector_retry_count,
            self.connector_retry_delay,
            self.connector_retry_max_delay,
        )

        if self.cloud_sql_instance is not None:
            stripped_instance = self.cloud_sql_instance.strip()
            try:
                CloudSQLInstanceURI.parse(stripped_instance)
            except ValueError as exc:
                msg = f"Invalid Cloud SQL instance '{self.cloud_sql_instance}'; expected 'project:region:instance'"
                raise ImproperConfigurationError(msg) from exc
            if stripped_instance != self.cloud_sql_instance:
                msgspec.structs.force_setattr(self, "cloud_sql_instance", stripped_instance)

    def _normalize_token_provider(self) -> None:
        """Attach the default Azure MySQL scope when `token_provider` is an Azure Entra provider."""
        if isinstance(self.token_provider, AzureEntraTokenProvider):
            msgspec.structs.force_setattr(
                self,
                "token_provider",
                self.token_provider.with_default_scope(AZURE_MYSQL_SCOPE),
            )

    def _resolve_dsn(self, trimmed_dsn: str) -> None:
        """Validate DSN URI and query parameters."""
        if self._is_cloudsql_dsn(trimmed_dsn):
            self._resolve_cloud_sql_dsn(trimmed_dsn)
            return
        if "://" in trimmed_dsn:
            self._validate_url_dsn(trimmed_dsn)

    def _resolve_cloud_sql_dsn(self, trimmed_dsn: str) -> None:
        """Resolve `cloudsql://` DSN instance and validate its query parameters."""
        parsed_cloudsql = self._parse_cloudsql_dsn(trimmed_dsn)
        if self.cloud_sql_instance is None:
            msgspec.structs.force_setattr(self, "cloud_sql_instance", parsed_cloudsql.instance)
        elif self.cloud_sql_instance != parsed_cloudsql.instance:
            msg = (
                f"Conflicting Cloud SQL instance '{self.cloud_sql_instance}' "
                f"does not match DSN instance '{parsed_cloudsql.instance}'"
            )
            raise ImproperConfigurationError(msg)
        query_params = parsed_cloudsql.query
        for csql_key in ("cloud_sql_instance", "cloudsql_instance"):
            for raw_query_instance in query_params.get(csql_key, ()):
                query_instance = raw_query_instance.strip()
                if query_instance != parsed_cloudsql.instance:
                    msg = (
                        f"Conflicting Cloud SQL instance '{query_instance}' in query parameter '{csql_key}' "
                        f"does not match DSN instance '{parsed_cloudsql.instance}'"
                    )
                    raise ImproperConfigurationError(msg)
        for ssl_param in _DSN_SSL_MODE_PARAMS:
            for raw_ssl_mode in query_params.get(ssl_param, ()):
                if raw_ssl_mode.strip().lower() not in _ALLOWED_SSL_MODES:
                    msg = f"Unsupported MySQL {ssl_param} '{raw_ssl_mode}'"
                    raise ImproperConfigurationError(msg)

    def _validate_url_dsn(self, trimmed_dsn: str) -> None:
        """Validate standard `scheme://` DSN port and SSL query parameters."""
        parsed = urlsplit(trimmed_dsn)
        try:
            dsn_port = parsed.port
        except ValueError as exc:
            msg = f"Invalid port in MySQL DSN '{trimmed_dsn}': {exc}"
            raise ImproperConfigurationError(msg) from exc
        if dsn_port is not None and not (1 <= dsn_port <= 65535):
            msg = f"MySQL DSN port must be in 1..65535, got {dsn_port}"
            raise ImproperConfigurationError(msg)
        query_params = parse_qs(parsed.query)
        for ssl_param in _DSN_SSL_MODE_PARAMS:
            if ssl_param in query_params and query_params[ssl_param][0].strip().lower() not in _ALLOWED_SSL_MODES:
                msg = f"Unsupported MySQL {ssl_param} '{query_params[ssl_param][0]}'"
                raise ImproperConfigurationError(msg)

    def _validate_auth(self) -> None:
        """Enforce TLS for remote cloud IAM token providers."""
        if not self._is_remote_cloud_iam_target():
            return

        explicit_modes = self._dsn_ssl_modes()
        if self.ssl_mode is not None:
            explicit_modes.append(_CANONICAL_SSL_MODE_MAP[self.ssl_mode.strip().lower()])
        for explicit_mode in explicit_modes:
            if explicit_mode in _PLAINTEXT_FALLBACK_SSL_MODES:
                msg = (
                    f"{type(self.token_provider).__name__} requires TLS on remote hosts "
                    f"and cannot be used with ssl_mode='{explicit_mode}'"
                )
                raise ImproperConfigurationError(msg)

    @staticmethod
    def _is_cloudsql_dsn(dsn: str) -> bool:
        """Return True when `dsn` uses the `cloudsql://` scheme (case-insensitive)."""
        return dsn.strip()[:11].lower() == "cloudsql://"

    @staticmethod
    def _parse_cloudsql_dsn(dsn: str) -> "_ParsedCloudSQLDSN":
        """Parse `cloudsql://[user[:password]@]project:region:instance[/database][?query]`."""
        trimmed = dsn.strip()
        if trimmed[:11].lower() != "cloudsql://":
            msg = f"Invalid Cloud SQL MySQL DSN '{dsn}'; expected 'cloudsql://' scheme"
            raise ImproperConfigurationError(msg)
        rest = trimmed[11:]
        without_fragment, _, _ = rest.partition("#")
        target, _, raw_query = without_fragment.partition("?")
        query = parse_qs(raw_query) if raw_query else {}
        authority, path_sep, raw_path = target.partition("/")
        userinfo, at_sep, raw_instance = authority.rpartition("@")
        if at_sep:
            raw_user, colon_sep, raw_password = userinfo.partition(":")
            decoded_user = unquote(raw_user)
            user: str | None = decoded_user or None
            password: str | None = unquote(raw_password) if colon_sep else None
        else:
            user = None
            password = None
            raw_instance = authority
        decoded_db = unquote(raw_path.lstrip("/")) if path_sep else ""
        database: str | None = decoded_db or None
        for field_name, val in (("user", user), ("password", password), ("database", database)):
            if val is not None and "\x00" in val:
                msg = f"MySQL {field_name} must not contain NUL bytes"
                raise ImproperConfigurationError(msg)
        if database is not None and database.strip().lower() in {"memory", ":memory:"}:
            msg = (
                "MySQL does not support in-memory ('memory://') execution; configure a MySQL or MariaDB server endpoint"
            )
            raise ImproperConfigurationError(msg)
        instance = raw_instance.strip()
        try:
            CloudSQLInstanceURI.parse(instance)
        except ValueError as exc:
            msg = f"Invalid Cloud SQL instance '{instance}'; expected 'project:region:instance'"
            raise ImproperConfigurationError(msg) from exc
        return _ParsedCloudSQLDSN(
            instance=instance,
            user=user,
            password=password,
            database=database,
            query=query,
        )

    def _dsn_query(self) -> dict[str, list[str]]:
        """Return parsed query parameters from `dsn` when it carries a URI scheme."""
        dsn = self.dsn.strip()
        if self._is_cloudsql_dsn(dsn):
            return self._parse_cloudsql_dsn(dsn).query
        if "://" not in dsn or dsn == _DEFAULT_DSN:
            return {}
        return parse_qs(urlsplit(dsn).query)

    def _dsn_ssl_modes(self) -> list[str]:
        """Return every recognized DSN SSL mode in `ssl_mode`, `ssl-mode`, `sslmode`, `ssl` precedence order."""
        query = self._dsn_query()
        modes: list[str] = []
        for ssl_param in _DSN_SSL_MODE_PARAMS:
            if ssl_param in query:
                canonical = _CANONICAL_SSL_MODE_MAP.get(query[ssl_param][0].strip().lower())
                if canonical is not None:
                    modes.append(canonical)
        return modes

    def _dsn_ssl_ca(self) -> str | None:
        """Return the first recognized DSN SSL CA value in `ssl_ca`, `ssl-ca`, `sslca` precedence order."""
        query = self._dsn_query()
        for ca_param in _DSN_SSL_CA_PARAMS:
            if ca_param in query:
                return query[ca_param][0]
        return None

    def _is_remote_cloud_iam_target(self) -> bool:
        """Return True for an AWS RDS or Azure Entra token provider on a non-loopback TCP endpoint."""
        if not isinstance(self.token_provider, AWSRDSIAMTokenProvider | AzureEntraTokenProvider):
            return False
        dsn = self.dsn.strip()
        if self.cloud_sql_instance is not None or self._is_cloudsql_dsn(dsn):
            return False
        if self.unix_socket is not None:
            return False
        query = self._dsn_query()
        if "unix_socket" in query or "socket" in query:
            return False
        dsn_host = urlsplit(dsn).hostname if "://" in dsn and dsn != _DEFAULT_DSN else None
        return not is_loopback_host(dsn_host or self.host)

    def _parse_dsn_fields(self) -> dict[str, Any]:
        """Extract normalized host, port, credential, and option fields from `dsn` and struct attributes."""
        if self._is_cloudsql_dsn(self.dsn):
            parsed_cloudsql = self._parse_cloudsql_dsn(self.dsn)
            query = parsed_cloudsql.query
            host = self.host
            port = self.port
            user = parsed_cloudsql.user if parsed_cloudsql.user is not None else self.user
            password = parsed_cloudsql.password if parsed_cloudsql.password is not None else self.password
            database = parsed_cloudsql.database if parsed_cloudsql.database is not None else self.database
        else:
            parsed = urlparse(self.dsn)
            has_dsn = bool(self.dsn and self.dsn != _DEFAULT_DSN)
            query = parse_qs(parsed.query)
            host = (parsed.hostname or self.host) if has_dsn else self.host
            port = (parsed.port or self.port) if has_dsn else self.port
            user = (unquote(parsed.username) if parsed.username else self.user) if has_dsn else self.user
            password = (
                (unquote(parsed.password) if parsed.password is not None else self.password)
                if has_dsn
                else self.password
            )
            database = (parsed.path.lstrip("/") or self.database) if has_dsn else self.database
        ssl_mode = self.canonical_ssl_mode
        unix_socket = self.unix_socket
        if unix_socket is None and "unix_socket" in query:
            unix_socket = query["unix_socket"][0]
        elif unix_socket is None and "socket" in query:
            unix_socket = query["socket"][0]
        return {
            "host": host,
            "port": int(port),
            "user": user,
            "password": password,
            "database": database,
            "charset": query.get("charset", [self.charset])[0],
            "autocommit": self.autocommit,
            "connect_timeout": self.connect_timeout,
            "read_timeout": self.read_timeout,
            "write_timeout": self.write_timeout,
            "ssl_mode": ssl_mode,
            "unix_socket": unix_socket,
            "cloud_sql_instance": self.cloud_sql_instance,
            "statement_cache_size": self.statement_cache_size,
        }

    def _build_iam_options(self) -> dict[str, str]:
        """Build GCP IAM token cache options from struct fields and `iam_auth_options`."""
        opts = dict(self.iam_auth_options)
        if self.credentials_path and "credentials_path" not in opts:
            opts["credentials_path"] = self.credentials_path
        if self.credentials_json and "credentials_json" not in opts:
            opts["credentials_json"] = self.credentials_json
        if self.target_service_account and "target_service_account" not in opts:
            opts["target_service_account"] = self.target_service_account
        if "access_token" in opts or "bearer_token" in opts:
            opts.setdefault("allow_ambient_adc", "false")
        opts.setdefault(
            "scopes",
            "https://www.googleapis.com/auth/sqlservice.login,https://www.googleapis.com/auth/cloud-platform",
        )
        return opts


def build_mysql_client_kwargs(
    config: MySQLConfig,
    token: str | None = None,
    *,
    skip_iam_sync: bool = False,
) -> dict[str, Any]:
    """Build native MySQL client kwargs, injecting a pre-resolved IAM `token` when present.

    The effective SSL mode and SSL CA are pinned before the token provider is detached so
    provider-driven defaults reach the native client unchanged.
    """
    if config.token_provider is not None or token is not None or skip_iam_sync:
        connect_kwargs = MySQLCore.build_connect_kwargs(
            msgspec.structs.replace(
                config,
                token_provider=None,
                enable_iam_auth=False,
                ssl_mode=config.canonical_ssl_mode,
                ssl_ca=config.effective_ssl_ca,
            )
        )
        connect_kwargs["enable_iam_auth"] = bool(config.enable_iam_auth)
        if token is not None:
            connect_kwargs["password"] = token or None
        return connect_kwargs
    return MySQLCore.build_connect_kwargs(config)


def is_mysql_auth_rejection(exc: BaseException) -> bool:
    """Return True when `exc` represents a MySQL authentication or IAM token rejection."""
    vendor_code = getattr(exc, "vendor_code", None)
    errno = getattr(exc, "errno", None)
    if vendor_code == 1045 or errno == 1045:
        return True
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate == "28000":
        return True
    detail = str(exc).lower()
    return (
        "error 1045" in detail
        or "28000" in detail
        or "access denied for user" in detail
        or "rsa full authentication failed" in detail
        or "authentication failed" in detail
    )


class _ParsedCloudSQLDSN(msgspec.Struct, frozen=True):
    """Parsed components of a `cloudsql://` MySQL DSN."""

    instance: str
    user: str | None
    password: str | None
    database: str | None
    query: dict[str, list[str]]


_ALLOWED_SSL_MODES = frozenset(
    {
        "disable",
        "disabled",
        "false",
        "0",
        "off",
        "none",
        "prefer",
        "preferred",
        "require",
        "required",
        "true",
        "1",
        "on",
        "verify-ca",
        "verify_ca",
        "verify-full",
        "verify_full",
        "verify-identity",
        "verify_identity",
    }
)

_CANONICAL_SSL_MODE_MAP: dict[str, str] = {
    "disable": "disable",
    "disabled": "disable",
    "false": "disable",
    "0": "disable",
    "off": "disable",
    "none": "disable",
    "prefer": "prefer",
    "preferred": "prefer",
    "require": "require",
    "required": "require",
    "true": "require",
    "1": "require",
    "on": "require",
    "verify-ca": "verify-ca",
    "verify_ca": "verify-ca",
    "verify-full": "verify-full",
    "verify_full": "verify-full",
    "verify-identity": "verify-full",
    "verify_identity": "verify-full",
}

_DEFAULT_DSN = "mysql://localhost:3306/vertebra"
_DSN_SSL_CA_PARAMS: tuple[str, ...] = ("ssl_ca", "ssl-ca", "sslca")
_DSN_SSL_MODE_PARAMS: tuple[str, ...] = ("ssl_mode", "ssl-mode", "sslmode", "ssl")
_PLAINTEXT_FALLBACK_SSL_MODES = frozenset({"disable", "prefer"})
