"""Configuration struct, URL parser, and validation for IBM Db2 LUW (DRDA)."""

import hashlib
import math
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Self
from urllib.parse import parse_qsl, unquote, urlparse, urlunparse

import msgspec

from vertebra.db.driver._common import (
    DB2_DIALECT_TAG,
    BaseDatabaseConfig,
    normalize_tls_profile,
)
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "DB2Config",
    "resolve_driver_config",
)


class DB2Config(BaseDatabaseConfig, frozen=True):
    """Configuration for synchronous and asynchronous IBM Db2 LUW DRDA drivers."""

    dialect: ClassVar[str] = "db2"
    dialect_tag: ClassVar[int] = DB2_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("db2", "db2s")
    driver_module: ClassVar[str] = "vertebra.db.adapters.db2.driver"
    sync_driver_name: ClassVar[str] = "SyncDB2Driver"
    async_driver_name: ClassVar[str] = "AsyncDB2Driver"

    dsn: str = "db2://127.0.0.1:50000/testdb"
    """Db2 connection URI (``db2://`` or ``db2s://``)."""
    host: str = "127.0.0.1"
    """Db2 DRDA endpoint hostname or IP address."""
    port: int | None = None
    """Optional explicit TCP port; defaults to ``50001`` with TLS and ``50000`` without."""
    database: str = "testdb"
    """Target Db2 database name."""
    user: str = "db2inst1"
    """Db2 login username."""
    password: str = ""
    """Db2 login password."""
    application_name: str = "vertebra-db2"
    """Client application name reported over DRDA."""
    current_schema: str | None = None
    """Optional initial ``CURRENT SCHEMA`` applied after connect."""
    security: str | None = None
    """IBM security option (``none``, ``ssl``, ``kerberos``, or ``kerberos+ssl``)."""
    secmec: str = "auto"
    """DRDA security mechanism (``auto``, ``3``/``usridpwd``, ``7``/``usrencpwd``, ``9``/``eusridpwd``)."""
    tls_enabled: bool = False
    """Enable TLS transport explicitly."""
    tls_profile: str = "compatible"
    """TLS profile name (only ``compatible`` is supported for Db2)."""
    trust_server_certificate: bool = False
    """Must remain ``False``; upstream Db2 TLS enforces certificate verification."""
    ca_pem: bytes | None = None
    """Optional custom PEM root CA certificate bundle."""
    server_name: str | None = None
    """Unsupported SNI override; must remain ``None``."""
    krb_token: bytes | None = None
    """Optional static Kerberos/GSSAPI token bytes (caps pool size to ``1``)."""
    krb_principal: str | None = None
    """Optional Kerberos service principal name."""
    token_provider: Callable[[], bytes] | None = None
    """Optional synchronous callable returning fresh GSSAPI token bytes on each connect."""
    connect_timeout_ms: int = 10_000
    """TCP and DRDA handshake timeout in milliseconds."""
    query_timeout_ms: int = 30_000
    """Per-statement execution and interrupt timeout in milliseconds."""
    pool_min_size: int = 1
    """Minimum number of pooled physical DRDA sessions."""
    pool_max_size: int = 10
    """Maximum number of pooled physical DRDA sessions."""
    acquire_timeout: float = 30.0
    """Timeout in seconds for acquiring a pooled session or shared-memory broker lease."""
    statement_cache_size: int = 256
    """Maximum number of prepared statements cached per session."""
    fetch_batch_size: int = 1_024
    """Default row batch size for streaming Arrow results."""
    lob_chunk_size: int = 65_536
    """Chunk size in bytes for progressive LOB streaming."""
    enable_lowercase_column_names: bool = True
    """Lowercase unquoted result column names (matching Db2 uppercase identifier folding)."""
    broker: "DriverBroker | None" = None
    """Optional shared-memory ``LeaseBroker``, transport, or typed broker lease source."""

    def __post_init__(self) -> None:
        """Validate Db2 connection parameters, TLS invariants, Kerberos rules, and numeric bounds."""
        self._validate_strings_and_endpoints()
        self._validate_security_and_tls()
        self._validate_kerberos_tokens()
        self._validate_numeric_bounds()

    def __repr__(self) -> str:
        """Return a redacted representation hiding passwords, DSN credentials, and Kerberos tokens."""
        redacted_dsn = _redact_dsn(self.dsn)
        token_repr = "'[REDACTED]'" if self.krb_token is not None else "None"
        provider_name = type(self.token_provider).__name__ if self.token_provider is not None else None
        ca_repr = "'[REDACTED]'" if self.ca_pem is not None else "None"
        return (
            f"DB2Config(dsn={redacted_dsn!r}, host={self.host!r}, port={self.effective_port!r}, "
            f"database={self.database!r}, user={self.user!r}, password='[REDACTED]', "
            f"security={self.normalized_security!r}, secmec={self.secmec!r}, "
            f"tls_enabled={self.effective_tls_enabled!r}, tls_profile={self.tls_profile!r}, "
            f"ca_pem={ca_repr}, krb_token={token_repr}, krb_principal={self.krb_principal!r}, "
            f"token_provider={provider_name!r}, "
            f"enable_lowercase_column_names={self.enable_lowercase_column_names!r})"
        )

    @property
    def normalized_security(self) -> str:
        """Return the canonical IBM security token (``none``, ``ssl``, ``kerberos``, or ``kerberos+ssl``)."""
        return _normalize_security_option(self.security)

    @property
    def effective_tls_enabled(self) -> bool:
        """Return ``True`` when TLS is enabled via flag, ``db2s://`` scheme, or SSL security mode."""
        if self.tls_enabled or _is_tls_scheme(self.dsn):
            return True
        return self.normalized_security in _SSL_SECURITY_MODES

    @property
    def effective_port(self) -> int:
        """Return the explicit port, else ``50001`` with TLS and ``50000`` without."""
        if self.port is not None:
            return int(self.port)
        return 50_001 if self.effective_tls_enabled else 50_000

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Parse a ``db2://`` or ``db2s://`` connection URI and keyword overrides into ``DB2Config``."""
        if not url.strip():
            msg = "Db2 URL must be a non-empty string"
            raise ImproperConfigurationError(msg)
        if "\x00" in url:
            msg = "Db2 URL must not contain NUL bytes"
            raise ImproperConfigurationError(msg)
        _reject_memory_target(url, "dsn")

        raw_scheme, sep, rest = url.partition("://")
        scheme = raw_scheme.lower() if sep else urlparse(url).scheme.lower()
        if not sep or scheme not in _ACCEPTED_DB2_SCHEMES:
            msg = f"Unsupported Db2 URL scheme: {scheme!r}; expected 'db2://' or 'db2s://'"
            raise ImproperConfigurationError(msg)

        normalized_url = f"{raw_scheme.replace('_', '-')}://{rest}" if "_" in raw_scheme else url
        parsed = urlparse(normalized_url)
        kwargs: dict[str, Any] = {
            "dsn": url,
            "host": parsed.hostname or "",
            "database": unquote(parsed.path.lstrip("/")) if parsed.path else "",
        }
        try:
            port = parsed.port
        except ValueError as exc:
            msg = f"Invalid port in Db2 URL: {exc}"
            raise ImproperConfigurationError(msg) from exc
        if port is not None:
            kwargs["port"] = int(port)
        if parsed.username is not None:
            kwargs["user"] = unquote(parsed.username)
        if parsed.password is not None:
            kwargs["password"] = unquote(parsed.password)

        query_params = {k.lower(): v for k, v in parse_qsl(parsed.query, keep_blank_values=True)}
        is_db2s = scheme in _DB2S_SCHEMES
        _apply_url_query_params(kwargs, query_params, is_db2s=is_db2s)
        _validate_override_downgrades(overrides, is_db2s=is_db2s)
        kwargs.update(overrides)
        return cls(**kwargs)

    @classmethod
    def from_dsn(cls, dsn: str, **overrides: Any) -> Self:
        """Construct a ``DB2Config`` from a ``db2://`` or ``db2s://`` DSN."""
        return cls.from_url(dsn, **overrides)

    def pool_key(self) -> tuple[Any, ...]:
        """Return a deterministic shared-pool fingerprint tuple without exposing raw secrets."""
        ca_sha256 = hashlib.sha256(self.ca_pem).hexdigest() if self.ca_pem is not None else None
        return (
            self.dialect,
            self.host.lower(),
            self.effective_port,
            self.database,
            self.user,
            self.normalized_security,
            self.secmec.lower(),
            self.effective_tls_enabled,
            self.tls_profile.lower(),
            self.trust_server_certificate,
            self.server_name,
            self.current_schema,
            ca_sha256,
            self.krb_principal,
            bool(self.krb_token or self.token_provider),
            self.enable_lowercase_column_names,
        )

    def _validate_strings_and_endpoints(self) -> None:
        """Reject NUL bytes, ``:memory:`` targets, blank host/database, and out-of-range ports."""
        for field_name, value in (
            ("dsn", self.dsn),
            ("host", self.host),
            ("database", self.database),
            ("user", self.user),
            ("password", self.password),
            ("application_name", self.application_name),
            ("current_schema", self.current_schema),
            ("security", self.security),
            ("secmec", self.secmec),
            ("tls_profile", self.tls_profile),
            ("server_name", self.server_name),
            ("krb_principal", self.krb_principal),
        ):
            if value is not None and "\x00" in value:
                msg = f"DB2Config.{field_name} must not contain NUL bytes"
                raise ImproperConfigurationError(msg)

        _reject_memory_target(self.dsn, "dsn")
        _reject_memory_target(self.host, "host")
        _reject_memory_target(self.database, "database")

        if not self.host.strip():
            msg = "DB2Config.host must not be empty"
            raise ImproperConfigurationError(msg)
        if not self.database.strip():
            msg = "DB2Config.database must not be empty"
            raise ImproperConfigurationError(msg)

        if self.port is not None:
            _validate_port(self.port)

    def _validate_security_and_tls(self) -> None:
        """Validate IBM security options, SECMEC, TLS profile, CA PEM, and port 50000 TLS guard."""
        normalized_security = _normalize_security_option(self.security)
        if _is_tls_scheme(self.dsn) and self.security is not None and normalized_security not in _SSL_SECURITY_MODES:
            msg = f"db2s:// cannot be downgraded with security={self.security!r}"
            raise ImproperConfigurationError(msg)

        normalized_secmec = _normalize_secmec(self.secmec)
        if normalized_secmec != self.secmec:
            msgspec.structs.force_setattr(self, "secmec", normalized_secmec)

        normalized_profile = normalize_tls_profile(self.tls_profile, strict_unsupported_by="Db2")
        if normalized_profile != self.tls_profile:
            msgspec.structs.force_setattr(self, "tls_profile", normalized_profile)

        if self.trust_server_certificate:
            msg = "DB2Config.trust_server_certificate=True is not supported; supply ca_pem for custom CAs"
            raise ImproperConfigurationError(msg)
        if self.server_name is not None:
            msg = "DB2Config.server_name override is not supported for Db2; upstream verifies against host"
            raise ImproperConfigurationError(msg)
        if self.effective_tls_enabled and self.port == 50_000:
            msg = "TLS with explicit port 50000 is rejected because upstream Db2 rewrites port 50000 to 50001"
            raise ImproperConfigurationError(msg)
        if self.ca_pem is not None:
            _validate_ca_pem(self.ca_pem)

    def _validate_kerberos_tokens(self) -> None:
        """Validate fail-closed Kerberos/GSSAPI token and token_provider invariants."""
        if self.krb_token is not None:
            _validate_krb_token(self.krb_token)
        if self.token_provider is not None:
            _validate_token_provider(self.token_provider)
        if self.krb_token is not None and self.token_provider is not None:
            msg = "Specify at most one of DB2Config.krb_token and DB2Config.token_provider"
            raise ImproperConfigurationError(msg)
        if self.normalized_security.startswith("kerberos") and self.krb_token is None and self.token_provider is None:
            msg = "Kerberos security requires either krb_token or token_provider"
            raise ImproperConfigurationError(msg)

    def _validate_numeric_bounds(self) -> None:
        """Validate positive timeout, pool size, cache, fetch, and LOB chunk bounds."""
        for field_name, value in (
            ("connect_timeout_ms", self.connect_timeout_ms),
            ("query_timeout_ms", self.query_timeout_ms),
            ("pool_min_size", self.pool_min_size),
            ("pool_max_size", self.pool_max_size),
            ("statement_cache_size", self.statement_cache_size),
            ("fetch_batch_size", self.fetch_batch_size),
            ("lob_chunk_size", self.lob_chunk_size),
        ):
            _require_positive_int(field_name, value)

        _validate_positive_timeout("acquire_timeout", self.acquire_timeout)

        if self.pool_min_size > self.pool_max_size:
            msg = (
                f"DB2Config.pool_min_size ({self.pool_min_size}) must not exceed "
                f"DB2Config.pool_max_size ({self.pool_max_size})"
            )
            raise ImproperConfigurationError(msg)

        _require_bool("enable_lowercase_column_names", self.enable_lowercase_column_names)


def resolve_driver_config(
    config: DB2Config | str | None,
    overrides: Mapping[str, Any] | None = None,
) -> DB2Config:
    """Resolve a ``DB2Config``, connection URI, or ``None`` plus keyword overrides into a ``DB2Config``."""
    extra = dict(overrides) if overrides else {}
    if isinstance(config, str):
        return DB2Config.from_url(config, **extra)
    if isinstance(config, DB2Config):
        return msgspec.structs.replace(config, **extra) if extra else config
    dsn = extra.pop("dsn", None)
    if dsn is not None:
        if not isinstance(dsn, str):
            msg = f"DB2Config.dsn must be a string (got {type(dsn).__name__})"
            raise ImproperConfigurationError(msg)
        return DB2Config.from_url(dsn, **extra)
    return DB2Config(**extra)


_DB2_SCHEMES: Final[frozenset[str]] = frozenset(
    {
        "db2",
        "db2+vtb",
        "db2+vertebra",
        "db2+vtb_async",
        "db2+vertebra_async",
    }
)
_DB2S_SCHEMES: Final[frozenset[str]] = frozenset(
    {
        "db2s",
        "db2s+vtb",
        "db2s+vertebra",
        "db2s+vtb_async",
        "db2s+vertebra_async",
    }
)
_ACCEPTED_DB2_SCHEMES: Final[frozenset[str]] = _DB2_SCHEMES | _DB2S_SCHEMES
_SSL_SECURITY_MODES: Final[frozenset[str]] = frozenset({"ssl", "kerberos+ssl"})
_MEMORY_SENTINELS: Final[frozenset[str]] = frozenset({":memory:", "memory", "memory://"})
_BOOL_TRUE_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes", "on"})
_BOOL_FALSE_VALUES: Final[frozenset[str]] = frozenset({"0", "false", "no", "off"})

_SECURITY_MAP: Final[dict[str, str]] = {
    "": "none",
    "none": "none",
    "tcp": "none",
    "tcpip": "none",
    "ssl": "ssl",
    "tls": "ssl",
    "kerberos": "kerberos",
    "gssapi": "kerberos",
    "kerberos+ssl": "kerberos+ssl",
    "ssl+kerberos": "kerberos+ssl",
    "gssapi+ssl": "kerberos+ssl",
    "ssl+gssapi": "kerberos+ssl",
}

_SECMEC_MAP: Final[dict[str, str]] = {
    "": "auto",
    "auto": "auto",
    "3": "usridpwd",
    "usridpwd": "usridpwd",
    "server": "usridpwd",
    "7": "usrencpwd",
    "usrencpwd": "usrencpwd",
    "9": "eusridpwd",
    "eusridpwd": "eusridpwd",
    "server_encrypt": "eusridpwd",
}


def _normalize_security_option(value: object) -> str:
    """Normalize an IBM Db2 ``security`` option into its canonical lowercase token."""
    if value is None:
        return "none"
    if not isinstance(value, str):
        msg = f"Invalid Db2 security option: {value!r}"
        raise ImproperConfigurationError(msg)
    normalized = _SECURITY_MAP.get(value.strip().lower())
    if normalized is None:
        msg = f"Unsupported Db2 security option: {value!r}"
        raise ImproperConfigurationError(msg)
    return normalized


def _normalize_secmec(value: object) -> str:
    """Normalize a Db2 DRDA ``secmec`` setting into its canonical lowercase token."""
    if value is None:
        return "auto"
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        msg = f"Invalid Db2 secmec option: {value!r}"
        raise ImproperConfigurationError(msg)
    key = str(value).strip().lower()
    normalized = _SECMEC_MAP.get(key)
    if normalized is None:
        msg = f"Unsupported Db2 secmec option: {value!r}"
        raise ImproperConfigurationError(msg)
    return normalized


def _validate_port(value: object) -> None:
    """Validate that a configured TCP port is an integer within ``1..=65535``."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > 65_535:
        msg = f"DB2Config.port must be in 1..=65535 (got {value!r})"
        raise ImproperConfigurationError(msg)


def _validate_ca_pem(value: object) -> None:
    """Validate that ``ca_pem`` contains non-empty PEM certificate bytes."""
    if not isinstance(value, (bytes, bytearray, memoryview)) or len(value) == 0:
        msg = "DB2Config.ca_pem must be non-empty PEM bytes"
        raise ImproperConfigurationError(msg)
    ca_bytes = bytes(value)
    if b"-----BEGIN CERTIFICATE-----" not in ca_bytes or b"-----END CERTIFICATE-----" not in ca_bytes:
        msg = "DB2Config.ca_pem must contain a PEM certificate block (-----BEGIN CERTIFICATE-----)"
        raise ImproperConfigurationError(msg)


def _validate_krb_token(value: object) -> None:
    """Validate that ``krb_token`` is a non-empty bytes-like object."""
    if not isinstance(value, (bytes, bytearray, memoryview)):
        msg = "DB2Config.krb_token must be bytes"
        raise ImproperConfigurationError(msg)
    if len(value) == 0:
        msg = "DB2Config.krb_token must not be empty"
        raise ImproperConfigurationError(msg)


def _validate_token_provider(value: object) -> None:
    """Validate that ``token_provider`` is callable."""
    if not callable(value):
        msg = "DB2Config.token_provider must be a synchronous callable"
        raise ImproperConfigurationError(msg)


def _validate_positive_timeout(field_name: str, value: object) -> None:
    """Validate that a timeout field is a positive finite numeric value."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        msg = f"DB2Config.{field_name} must be a positive finite number (got {value!r})"
        raise ImproperConfigurationError(msg)


def _is_tls_scheme(dsn: str) -> bool:
    """Return ``True`` when ``dsn`` starts with ``db2s://`` or ``db2s+<driver>://``."""
    raw_scheme, sep, _ = dsn.partition("://")
    return bool(sep and raw_scheme.lower() in _DB2S_SCHEMES)


def _reject_memory_target(value: str, field_name: str) -> None:
    """Reject in-memory database sentinel values not supported by IBM Db2."""
    lowered = value.strip().lower()
    if lowered in _MEMORY_SENTINELS or lowered.startswith("memory://"):
        msg = f"DB2Config.{field_name} does not support in-memory targets (got {value!r})"
        raise ImproperConfigurationError(msg)


def _require_bool(field_name: str, value: object) -> None:
    """Validate that ``value`` is a ``bool``."""
    if not isinstance(value, bool):
        msg = f"DB2Config.{field_name} must be a bool (got {value!r})"
        raise ImproperConfigurationError(msg)


def _require_positive_int(field_name: str, value: object) -> None:
    """Validate that ``value`` is a positive integer (rejecting booleans and non-positive values)."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        msg = f"DB2Config.{field_name} must be a positive integer (got {value!r})"
        raise ImproperConfigurationError(msg)


def _parse_bool_query(key: str, raw: str) -> bool:
    """Parse a boolean query parameter string."""
    lowered = raw.strip().lower()
    if lowered in _BOOL_TRUE_VALUES:
        return True
    if lowered in _BOOL_FALSE_VALUES:
        return False
    msg = f"Invalid boolean value for Db2 URL parameter {key!r}: {raw!r}"
    raise ImproperConfigurationError(msg)


def _parse_int_query(key: str, raw: str) -> int:
    """Parse an integer query parameter string."""
    try:
        return int(raw.strip())
    except ValueError as exc:
        msg = f"Invalid integer value for Db2 URL parameter {key!r}: {raw!r}"
        raise ImproperConfigurationError(msg) from exc


def _apply_url_query_params(
    kwargs: dict[str, Any],
    query_params: Mapping[str, str],
    *,
    is_db2s: bool,
) -> None:
    """Populate ``DB2Config`` keyword arguments from parsed Db2 URL query parameters."""
    explicit_tls: bool | None = None
    for tls_key in ("ssl", "tls"):
        if tls_key in query_params:
            parsed_flag = _parse_bool_query(tls_key, query_params[tls_key])
            if is_db2s and not parsed_flag:
                msg = f"db2s:// cannot disable TLS via {tls_key}={query_params[tls_key]!r}"
                raise ImproperConfigurationError(msg)
            explicit_tls = parsed_flag

    if "security" in query_params:
        raw_sec = query_params["security"]
        norm_sec = _normalize_security_option(raw_sec)
        if is_db2s and norm_sec not in _SSL_SECURITY_MODES:
            msg = f"db2s:// cannot downgrade security to {raw_sec!r}"
            raise ImproperConfigurationError(msg)
        if explicit_tls is False and norm_sec in _SSL_SECURITY_MODES:
            msg = f"Conflicting TLS parameters: security={raw_sec!r} with tls=false"
            raise ImproperConfigurationError(msg)
        kwargs["security"] = raw_sec

    if is_db2s:
        kwargs["tls_enabled"] = True
    elif explicit_tls is not None:
        kwargs["tls_enabled"] = explicit_tls

    if "secmec" in query_params:
        kwargs["secmec"] = query_params["secmec"]
    if "tls_profile" in query_params:
        kwargs["tls_profile"] = query_params["tls_profile"]
    if "trust_server_certificate" in query_params:
        kwargs["trust_server_certificate"] = _parse_bool_query(
            "trust_server_certificate",
            query_params["trust_server_certificate"],
        )
    if "server_name" in query_params:
        kwargs["server_name"] = query_params["server_name"]
    if "current_schema" in query_params:
        kwargs["current_schema"] = query_params["current_schema"]
    if "application_name" in query_params:
        kwargs["application_name"] = query_params["application_name"]
    if "connect_timeout_ms" in query_params:
        kwargs["connect_timeout_ms"] = _parse_int_query("connect_timeout_ms", query_params["connect_timeout_ms"])
    if "query_timeout_ms" in query_params:
        kwargs["query_timeout_ms"] = _parse_int_query("query_timeout_ms", query_params["query_timeout_ms"])
    if "enable_lowercase_column_names" in query_params:
        kwargs["enable_lowercase_column_names"] = _parse_bool_query(
            "enable_lowercase_column_names",
            query_params["enable_lowercase_column_names"],
        )


def _validate_override_downgrades(overrides: Mapping[str, Any], *, is_db2s: bool) -> None:
    """Reject explicit keyword overrides attempting to downgrade ``db2s://`` to plaintext."""
    if not is_db2s:
        return
    if overrides.get("tls_enabled") is False:
        msg = "db2s:// cannot disable TLS via tls_enabled=False"
        raise ImproperConfigurationError(msg)
    if "security" in overrides and overrides["security"] is not None:
        norm_sec = _normalize_security_option(overrides["security"])
        if norm_sec not in _SSL_SECURITY_MODES:
            msg = f"db2s:// cannot downgrade security via security={overrides['security']!r}"
            raise ImproperConfigurationError(msg)


def _redact_dsn(dsn: str) -> str:
    """Return ``dsn`` with any embedded URI password replaced by ``[REDACTED]``."""
    parsed = urlparse(dsn)
    if parsed.password is None:
        return dsn
    host_part = f"[{parsed.hostname}]" if parsed.hostname and ":" in parsed.hostname else (parsed.hostname or "")
    if parsed.port is not None:
        host_part = f"{host_part}:{parsed.port}"
    user_part = f"{parsed.username}:[REDACTED]@" if parsed.username is not None else ":[REDACTED]@"
    return urlunparse(parsed._replace(netloc=f"{user_part}{host_part}"))
