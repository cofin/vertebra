"""Configuration struct, URL parser, redaction, and DocumentDB defaults for MongoDB."""

import hashlib
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Self
from urllib.parse import parse_qs, unquote, urlsplit, urlunsplit

import msgspec

from vertebra._vertebra import NotSupportedError
from vertebra.db.cloud import aws_rds_root_ca_pem
from vertebra.db.driver._common import MONGODB_DIALECT_TAG, BaseDatabaseConfig, normalize_tls_profile
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.db.cloud import DatabaseTokenProvider
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "MongoDBConfig",
    "is_documentdb_host",
    "normalize_gssapi_canonicalize_host_name",
    "redact_mongodb_url",
)


class MongoDBConfig(BaseDatabaseConfig, frozen=True, kw_only=True):
    """Configuration for ``SyncMongoDBDriver`` and ``AsyncMongoDBDriver``.

    Supports MongoDB, MongoDB Atlas, Amazon DocumentDB, Azure Cosmos DB for MongoDB, Percona Server
    for MongoDB, and Oracle REST Data Services MongoDB endpoints. Amazon DocumentDB hosts
    (``*.docdb.amazonaws.com`` and ``*.docdb.amazonaws.com.cn``) automatically receive the bundled
    AWS RDS root CA bundle with ``tls=True`` and ``retry_writes=False`` unless overridden.
    DocumentDB Elastic clusters (``*.docdb-elastic.amazonaws.com``) receive no automatic overrides.
    """

    dialect: ClassVar[str] = "mongodb"
    dialect_tag: ClassVar[int] = MONGODB_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("mongodb", "mongodb+srv")
    driver_module: ClassVar[str] = "vertebra.db.adapters.mongodb.driver"
    sync_driver_name: ClassVar[str] = "SyncMongoDBDriver"
    async_driver_name: ClassVar[str] = "AsyncMongoDBDriver"

    url: str = "mongodb://localhost:27017"
    database: str | None = None
    app_name: str = "vertebra-mongodb"
    username: str | None = None
    password: str | None = None
    auth_source: str | None = None
    auth_mechanism: str | None = None
    gssapi_service_name: str | None = None
    gssapi_service_realm: str | None = None
    gssapi_canonicalize_host_name: str | bool | None = None
    oidc_callback: "Callable[[dict[str, Any]], Any] | Callable[[], Any] | None" = None
    token_provider: "DatabaseTokenProvider | None" = None
    server_selection_timeout_ms: int = 5000
    connect_timeout_ms: int = 10_000
    socket_timeout_ms: int | None = None
    max_pool_size: int | None = None
    min_pool_size: int | None = None
    max_idle_time_ms: int | None = None
    retry_writes: bool | None = None
    retry_reads: bool | None = None
    direct_connection: bool | None = None
    load_balanced: bool | None = None
    tls: bool | None = None
    tls_profile: str = "compatible"
    tls_ca_file: str | None = None
    tls_ca_pem: str | None = None
    tls_cert_key_file: str | None = None
    tls_allow_invalid_certificates: bool = False
    tls_allow_invalid_hostnames: bool = False
    use_aws_rds_ca: bool | None = None
    preserve_int_types: bool = False
    preserve_binary: bool = False
    uuid_representation: Literal["standard", "unspecified"] = "standard"
    broker: "DriverBroker | None" = None

    def __post_init__(self) -> None:
        """Validate MongoDB connection options, TLS/auth constraints, and DocumentDB defaults."""
        self._validate_url()
        self._validate_timeouts_and_pool()
        self._validate_auth_and_tls()
        self._apply_documentdb_defaults()

    @property
    def uses_tls(self) -> bool:
        """Return ``True`` when TLS is enabled explicitly, by ``mongodb+srv://``, or by CA/cert options."""
        if self.tls is not None:
            return self.tls
        return (
            self.url.lower().startswith("mongodb+srv://")
            or self.tls_ca_file is not None
            or self.tls_ca_pem is not None
            or self.tls_cert_key_file is not None
        )

    def __repr__(self) -> str:
        """Return a redacted representation omitting passwords and PEM certificate contents."""
        provider_name = type(self.token_provider).__name__ if self.token_provider is not None else None
        return (
            f"MongoDBConfig(url={redact_mongodb_url(self.url)!r}, database={self.database!r}, "
            f"username={self.username!r}, password={'***' if self.password is not None else None!r}, "
            f"auth_mechanism={self.auth_mechanism!r}, tls={self.uses_tls!r}, "
            f"tls_ca_pem={'<redacted>' if self.tls_ca_pem is not None else None!r}, "
            f"retry_writes={self.retry_writes!r}, token_provider={provider_name!r})"
        )

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Parse a ``mongodb://`` or ``mongodb+srv://`` URI and keyword overrides into ``MongoDBConfig``.

        Args:
            url: Connection URI using ``mongodb://`` or ``mongodb+srv://``.
            **overrides: Keyword overrides taking precedence over URL-derived values.

        Returns:
            Validated ``MongoDBConfig`` instance with ``url`` preserved verbatim.

        Raises:
            ImproperConfigurationError: If the scheme or any query parameter is malformed.
            NotSupportedError: If unsupported auth or TLS options are requested.
        """
        _validate_mongodb_scheme(url)
        parsed = urlsplit(url)
        kwargs: dict[str, Any] = {"url": url}

        path_db = parsed.path.lstrip("/")
        if path_db:
            kwargs["database"] = unquote(path_db.split("/", 1)[0])

        query_params = parse_qs(parsed.query, keep_blank_values=False)
        _apply_url_query_params(kwargs, query_params)
        kwargs.update(overrides)
        return cls(**kwargs)

    def pool_key(self) -> tuple[Any, ...] | None:
        """Return a deterministic shared-pool fingerprint tuple, or ``None`` when OIDC is configured."""
        if self.oidc_callback is not None or self.token_provider is not None:
            return None
        password_digest = _sha256_str(self.password) if self.password is not None else ""
        ca_pem_digest = _sha256_str(self.tls_ca_pem) if self.tls_ca_pem is not None else ""
        return (
            "mongodb",
            self.url,
            self.database or "",
            self.app_name,
            self.username or "",
            password_digest,
            self.auth_source or "",
            self.auth_mechanism or "",
            self.gssapi_service_name or "",
            self.gssapi_service_realm or "",
            normalize_gssapi_canonicalize_host_name(self.gssapi_canonicalize_host_name) or "",
            self.server_selection_timeout_ms,
            self.connect_timeout_ms,
            self.socket_timeout_ms,
            self.max_pool_size,
            self.min_pool_size,
            self.max_idle_time_ms,
            self.retry_writes,
            self.retry_reads,
            self.direct_connection,
            self.load_balanced,
            self.uses_tls,
            self.tls_profile,
            self.tls_ca_file or "",
            ca_pem_digest,
            self.tls_cert_key_file or "",
            self.tls_allow_invalid_certificates,
            self.preserve_int_types,
            self.preserve_binary,
            self.uuid_representation,
        )

    def _validate_url(self) -> None:
        """Verify the URL uses a supported MongoDB scheme and contains no NUL bytes."""
        if "\x00" in self.url:
            msg = "MongoDB URL must not contain NUL bytes"
            raise ImproperConfigurationError(msg)
        _validate_mongodb_scheme(self.url)

    def _validate_timeouts_and_pool(self) -> None:
        """Validate positive timeout fields and pool size bounds."""
        _require_positive_int("server_selection_timeout_ms", self.server_selection_timeout_ms)
        _require_positive_int("connect_timeout_ms", self.connect_timeout_ms)
        if self.socket_timeout_ms is not None:
            _require_positive_int("socket_timeout_ms", self.socket_timeout_ms)
        if self.max_idle_time_ms is not None:
            _require_positive_int("max_idle_time_ms", self.max_idle_time_ms)
        if self.max_pool_size is not None:
            _require_positive_int("max_pool_size", self.max_pool_size)
        if self.min_pool_size is not None and (isinstance(self.min_pool_size, bool) or self.min_pool_size < 0):
            msg = f"min_pool_size must be a non-negative integer, got {self.min_pool_size!r}"
            raise ImproperConfigurationError(msg)
        if (
            self.min_pool_size is not None
            and self.max_pool_size is not None
            and self.min_pool_size > self.max_pool_size
        ):
            msg = f"min_pool_size ({self.min_pool_size}) cannot exceed max_pool_size ({self.max_pool_size})"
            raise ImproperConfigurationError(msg)

    def _validate_auth_and_tls(self) -> None:
        """Validate authentication mechanisms, OIDC exclusivity, TLS profiles, and UUID representation."""
        if self.tls_ca_file is not None and self.tls_ca_pem is not None:
            msg = "Specify at most one of tls_ca_file and tls_ca_pem"
            raise ImproperConfigurationError(msg)
        if self.oidc_callback is not None and self.token_provider is not None:
            msg = "Specify at most one of oidc_callback and token_provider"
            raise ImproperConfigurationError(msg)
        _validate_optional_callable("oidc_callback", self.oidc_callback)

        normalized_profile = normalize_tls_profile(self.tls_profile, strict_unsupported_by="mongodb")
        if normalized_profile != self.tls_profile:
            msgspec.structs.force_setattr(self, "tls_profile", normalized_profile)

        raw_uuid_rep: object = self.uuid_representation
        if raw_uuid_rep not in _VALID_UUID_REPRESENTATIONS:
            msg = f"Invalid uuid_representation {raw_uuid_rep!r}; expected 'standard' or 'unspecified'"
            raise ImproperConfigurationError(msg)

        if self.gssapi_service_name is not None:
            _validate_non_empty_no_nul("gssapi_service_name", self.gssapi_service_name)
        if self.gssapi_service_realm is not None:
            _validate_non_empty_no_nul("gssapi_service_realm", self.gssapi_service_realm)
        if self.gssapi_canonicalize_host_name is not None:
            normalize_gssapi_canonicalize_host_name(self.gssapi_canonicalize_host_name)

        has_gssapi_options = (
            self.gssapi_service_name is not None
            or self.gssapi_service_realm is not None
            or self.gssapi_canonicalize_host_name is not None
        )
        if has_gssapi_options and self.auth_mechanism is not None and self.auth_mechanism.strip().upper() != "GSSAPI":
            msg = 'gssapi_* options require auth_mechanism to be None or "GSSAPI"'
            raise ImproperConfigurationError(msg)

        if self.tls_allow_invalid_hostnames:
            msg = "tls_allow_invalid_hostnames=True is not supported in vertebra-mongodb"
            raise NotSupportedError(msg)

    def _apply_documentdb_defaults(self) -> None:
        """Inject the bundled AWS RDS CA and disable retry_writes on Amazon DocumentDB clusters."""
        is_docdb = is_documentdb_host(self.url)
        no_ca = self.tls_ca_file is None and self.tls_ca_pem is None
        if no_ca and (self.use_aws_rds_ca is True or (self.use_aws_rds_ca is None and is_docdb)):
            msgspec.structs.force_setattr(self, "tls_ca_pem", aws_rds_root_ca_pem())
            msgspec.structs.force_setattr(self, "tls", True)
        if is_docdb and self.retry_writes is None:
            url_retry = _extract_url_retry_writes(self.url)
            msgspec.structs.force_setattr(self, "retry_writes", False if url_retry is None else url_retry)


def is_documentdb_host(url: str) -> bool:
    """Return ``True`` if any host in ``url`` ends in ``.docdb.amazonaws.com`` or ``.docdb.amazonaws.com.cn``."""
    return any(host.endswith(_DOCUMENTDB_SUFFIXES) for host in _extract_mongodb_hosts(url))


def redact_mongodb_url(url: str) -> str:
    """Return ``url`` with any embedded userinfo password replaced by ``***``."""
    parsed = urlsplit(url)
    if "@" not in parsed.netloc:
        return url
    userinfo, hostport = parsed.netloc.rsplit("@", 1)
    if ":" not in userinfo:
        return url
    user, _ = userinfo.split(":", 1)
    redacted_netloc = f"{user}:***@{hostport}"
    return urlunsplit((parsed.scheme, redacted_netloc, parsed.path, parsed.query, parsed.fragment))


def normalize_gssapi_canonicalize_host_name(value: str | bool | None) -> str | None:
    """Normalize ``gssapi_canonicalize_host_name`` into the string form accepted by Rust."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "forwardAndReverse" if value else "none"
    if "\x00" in value:
        msg = "gssapi_canonicalize_host_name must not contain NUL bytes"
        raise ImproperConfigurationError(msg)
    normalized = _CANONICALIZE_HOST_NAME_MAP.get(value.strip().lower())
    if normalized is None:
        msg = (
            f"Invalid gssapi_canonicalize_host_name {value!r}; "
            "expected 'none', 'forward', 'forwardAndReverse', or a bool"
        )
        raise ImproperConfigurationError(msg)
    return normalized


_DOCUMENTDB_SUFFIXES: Final[tuple[str, ...]] = (
    ".docdb.amazonaws.com",
    ".docdb.amazonaws.com.cn",
)
_VALID_UUID_REPRESENTATIONS: Final[frozenset[str]] = frozenset({"standard", "unspecified"})
_CANONICALIZE_HOST_NAME_MAP: Final[dict[str, str]] = {
    "none": "none",
    "forward": "forward",
    "forwardandreverse": "forwardAndReverse",
    "true": "forwardAndReverse",
    "false": "none",
}
_BOOL_TRUE_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes"})
_BOOL_FALSE_VALUES: Final[frozenset[str]] = frozenset({"0", "false", "no"})
_STR_QUERY_FIELDS: Final[tuple[tuple[str, str], ...]] = (
    ("authSource", "auth_source"),
    ("authMechanism", "auth_mechanism"),
    ("tlsCAFile", "tls_ca_file"),
    ("tlsCertificateKeyFile", "tls_cert_key_file"),
    ("appName", "app_name"),
)
_BOOL_QUERY_FIELDS: Final[tuple[tuple[str, str], ...]] = (
    ("retryWrites", "retry_writes"),
    ("retryReads", "retry_reads"),
    ("directConnection", "direct_connection"),
    ("loadBalanced", "load_balanced"),
    ("ssl", "tls"),
    ("tls", "tls"),
    ("tlsAllowInvalidCertificates", "tls_allow_invalid_certificates"),
    ("tlsAllowInvalidHostnames", "tls_allow_invalid_hostnames"),
)
_INT_QUERY_FIELDS: Final[tuple[tuple[str, str], ...]] = (
    ("serverSelectionTimeoutMS", "server_selection_timeout_ms"),
    ("connectTimeoutMS", "connect_timeout_ms"),
    ("socketTimeoutMS", "socket_timeout_ms"),
    ("maxPoolSize", "max_pool_size"),
    ("minPoolSize", "min_pool_size"),
    ("maxIdleTimeMS", "max_idle_time_ms"),
)


def _sha256_str(value: str) -> str:
    """Return the lowercase SHA-256 hex digest of ``value``."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _validate_mongodb_scheme(url: str) -> None:
    """Ensure ``url`` begins with ``mongodb://`` or ``mongodb+srv://``."""
    lower = url.lower()
    if not lower.startswith(("mongodb://", "mongodb+srv://")):
        msg = (
            f"Unsupported MongoDB URL scheme in {redact_mongodb_url(url)!r}; expected 'mongodb://' or 'mongodb+srv://'"
        )
        raise ImproperConfigurationError(msg)


def _require_positive_int(field_name: str, value: object) -> None:
    """Validate that ``value`` is a positive integer (rejecting booleans and non-positive numbers)."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        msg = f"{field_name} must be a positive integer, got {value!r}"
        raise ImproperConfigurationError(msg)


def _validate_optional_callable(field_name: str, value: object) -> None:
    """Validate that an optional callback field is callable when provided."""
    if value is not None and not callable(value):
        msg = f"{field_name} must be callable"
        raise ImproperConfigurationError(msg)


def _validate_non_empty_no_nul(field_name: str, value: str) -> None:
    """Validate that ``value`` is non-empty and free of NUL bytes."""
    if "\x00" in value:
        msg = f"{field_name} must not contain NUL bytes"
        raise ImproperConfigurationError(msg)
    if not value.strip():
        msg = f"{field_name} must not be empty"
        raise ImproperConfigurationError(msg)


def _parse_bool_query_param(key: str, raw: str) -> bool:
    """Parse a boolean MongoDB URI query parameter."""
    normalized = raw.strip().lower()
    if normalized in _BOOL_TRUE_VALUES:
        return True
    if normalized in _BOOL_FALSE_VALUES:
        return False
    msg = f"Invalid boolean value for MongoDB URL parameter {key!r}: {raw!r}"
    raise ImproperConfigurationError(msg)


def _parse_int_query_param(key: str, raw: str) -> int:
    """Parse an integer MongoDB URI query parameter."""
    try:
        return int(raw.strip())
    except ValueError as exc:
        msg = f"Invalid integer value for MongoDB URL parameter {key!r}: {raw!r}"
        raise ImproperConfigurationError(msg) from exc


def _apply_auth_mechanism_properties(kwargs: dict[str, Any], raw_props: str) -> None:
    """Parse ``authMechanismProperties`` entries into ``MongoDBConfig`` keyword arguments."""
    for raw_entry in raw_props.split(","):
        entry = raw_entry.strip()
        if not entry:
            continue
        if ":" not in entry:
            msg = f"Invalid authMechanismProperties entry {entry!r}; expected 'KEY:VALUE'"
            raise ImproperConfigurationError(msg)
        prop_key, _, prop_val = entry.partition(":")
        normalized_key = prop_key.strip().upper()
        if normalized_key == "SERVICE_NAME":
            kwargs["gssapi_service_name"] = prop_val
        elif normalized_key == "SERVICE_REALM":
            kwargs["gssapi_service_realm"] = prop_val
        elif normalized_key == "CANONICALIZE_HOST_NAME":
            lowered = prop_val.strip().lower()
            if lowered == "true":
                kwargs["gssapi_canonicalize_host_name"] = True
            elif lowered == "false":
                kwargs["gssapi_canonicalize_host_name"] = False
            else:
                kwargs["gssapi_canonicalize_host_name"] = prop_val


def _apply_url_query_params(kwargs: dict[str, Any], query_params: dict[str, list[str]]) -> None:
    """Populate ``MongoDBConfig`` keyword arguments from parsed MongoDB URI query parameters."""
    for query_key, field_name in _STR_QUERY_FIELDS:
        if query_key in query_params:
            kwargs[field_name] = query_params[query_key][-1]
    for query_key, field_name in _BOOL_QUERY_FIELDS:
        if query_key in query_params:
            kwargs[field_name] = _parse_bool_query_param(query_key, query_params[query_key][-1])
    for query_key, field_name in _INT_QUERY_FIELDS:
        if query_key in query_params:
            kwargs[field_name] = _parse_int_query_param(query_key, query_params[query_key][-1])
    if "authMechanismProperties" in query_params:
        _apply_auth_mechanism_properties(kwargs, query_params["authMechanismProperties"][-1])


def _extract_url_retry_writes(url: str) -> bool | None:
    """Return the parsed ``retryWrites`` query value from ``url`` when present, else ``None``."""
    query_params = parse_qs(urlsplit(url).query, keep_blank_values=False)
    if "retryWrites" not in query_params:
        return None
    return _parse_bool_query_param("retryWrites", query_params["retryWrites"][-1])


def _extract_mongodb_hosts(url: str) -> list[str]:
    """Extract normalized lowercase hostnames from a single- or multi-host MongoDB URI."""
    netloc = urlsplit(url).netloc
    if not netloc:
        return []
    host_list = netloc.rsplit("@", 1)[-1]
    hosts: list[str] = []
    for raw_entry in host_list.split(","):
        entry = raw_entry.strip()
        if not entry:
            continue
        if entry.startswith("["):
            end_bracket = entry.find("]")
            host = entry[1:end_bracket] if end_bracket != -1 else entry
        else:
            host = entry.split(":", 1)[0]
        cleaned = host.strip().rstrip(".").lower()
        if cleaned:
            hosts.append(cleaned)
    return hosts
