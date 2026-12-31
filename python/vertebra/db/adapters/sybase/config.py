"""SAP ASE / Sybase (TDS 5.0) configuration."""

import hashlib
from typing import TYPE_CHECKING, Any, ClassVar, Final, Self
from urllib.parse import parse_qsl, quote, unquote, urlparse, urlunparse

import msgspec

from vertebra.db.driver._common import SYBASE_DIALECT_TAG, BaseDatabaseConfig, normalize_tls_profile
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "SYBASE_DIALECT_TAG",
    "SybaseConfig",
)


class SybaseConfig(BaseDatabaseConfig, frozen=True):
    """Configuration for the native SAP ASE / Sybase (TDS 5.0) driver."""

    dialect: ClassVar[str] = "sybase"
    dialect_tag: ClassVar[int] = SYBASE_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("sybase", "sybases")
    driver_module: ClassVar[str] = "vertebra.db.adapters.sybase.driver"
    sync_driver_name: ClassVar[str] = "SyncSybaseDriver"
    async_driver_name: ClassVar[str] = "AsyncSybaseDriver"

    dsn: str = "sybase://127.0.0.1:5000/master"
    """Sybase ASE connection URI (``sybase://host:port/database`` or ``sybases://...``)."""
    host: str = "127.0.0.1"
    """Sybase ASE TDS endpoint hostname or IP address."""
    port: int = 5000
    """Sybase ASE TDS TCP port (default ``5000``)."""
    database: str = "master"
    """Initial database catalog selected during login."""
    user: str = "sa"
    """Sybase ASE login username."""
    password: str = ""
    """Sybase ASE login password."""
    application_name: str = "vertebra-sybase"
    """Application name reported in the TDS 5.0 login record."""
    charset: str = "utf8"
    """Client character set requested during TDS 5.0 login."""
    packet_size: int = 2048
    """TDS 5.0 packet size in bytes (at least ``512``, multiple of ``512``)."""
    tls_mode: str = "disable"
    """TLS negotiation mode (``disable``, ``prefer``, ``require``, ``verify-ca``, or ``verify-full``)."""
    tls_profile: str = "compatible"
    """TLS profile (``compatible`` or ``strict``); ``strict`` requires immediate TLS verification."""
    password_encryption: str = "auto"
    """TDS 5.0 password encryption policy (``auto``, ``required``, or ``disabled``)."""
    ca_pem: bytes | None = None
    """Optional custom root CA certificate bundle in PEM format."""
    client_cert_pem: bytes | None = None
    """Optional mTLS client leaf certificate in PEM format."""
    client_key_pem: bytes | None = None
    """Optional mTLS client private key in PEM format."""
    server_name: str | None = None
    """Optional TLS SNI server name override."""
    connect_timeout_ms: int = 10_000
    """TCP and TDS 5.0 handshake timeout in milliseconds."""
    query_timeout_ms: int = 30_000
    """Per-statement execution timeout in milliseconds."""
    statement_cache_capacity: int = 128
    """Maximum number of prepared statements cached per session."""
    enable_lowercase_column_names: bool = False
    """Lowercase result column names returned by queries (opt-in; defaults to ``False``)."""
    allow_plaintext_login: bool = False
    """Allow plaintext TDS 5.0 password fallback when ``password_encryption='auto'`` (opt-in; defaults to ``False``)."""
    broker: "DriverBroker | None" = None
    """Optional shared-memory ``LeaseBroker``, transport, or typed broker lease source."""

    def __post_init__(self) -> None:
        self._validate_no_nul_bytes()
        if not self.host or not self.host.strip():
            msg = "SybaseConfig.host must not be empty"
            raise ImproperConfigurationError(msg)
        if isinstance(self.port, bool) or self.port < 1 or self.port > 65535:
            msg = f"SybaseConfig.port must be in 1..=65535 (got {self.port})"
            raise ImproperConfigurationError(msg)
        self._validate_database_name(self.database)
        if (
            isinstance(self.packet_size, bool)
            or self.packet_size < _MIN_PACKET_SIZE
            or self.packet_size > _MAX_PACKET_SIZE
            or self.packet_size % _MIN_PACKET_SIZE != 0
        ):
            msg = f"SybaseConfig.packet_size must be a multiple of 512 in 512..=65535 (got {self.packet_size})"
            raise ImproperConfigurationError(msg)
        if isinstance(self.connect_timeout_ms, bool) or self.connect_timeout_ms < 1:
            msg = f"SybaseConfig.connect_timeout_ms must be >= 1 (got {self.connect_timeout_ms})"
            raise ImproperConfigurationError(msg)
        if isinstance(self.query_timeout_ms, bool) or self.query_timeout_ms < 1:
            msg = f"SybaseConfig.query_timeout_ms must be >= 1 (got {self.query_timeout_ms})"
            raise ImproperConfigurationError(msg)
        if isinstance(self.statement_cache_capacity, bool) or self.statement_cache_capacity < 0:
            msg = f"SybaseConfig.statement_cache_capacity must be >= 0 (got {self.statement_cache_capacity})"
            raise ImproperConfigurationError(msg)
        raw_lowercase: Any = self.enable_lowercase_column_names
        if not isinstance(raw_lowercase, bool):
            msg = f"SybaseConfig.enable_lowercase_column_names must be a bool (got {raw_lowercase!r})"
            raise ImproperConfigurationError(msg)
        raw_allow_plaintext: Any = self.allow_plaintext_login
        if not isinstance(raw_allow_plaintext, bool):
            msg = f"SybaseConfig.allow_plaintext_login must be a bool (got {raw_allow_plaintext!r})"
            raise ImproperConfigurationError(msg)

        normalized_tls_mode = self._normalize_tls_mode(self.tls_mode)
        normalized_tls_profile = normalize_tls_profile(self.tls_profile)
        normalized_pw_enc = self._normalize_password_encryption(self.password_encryption)

        if normalized_tls_profile == "strict" and normalized_tls_mode in _NON_IMMEDIATE_TLS_MODES:
            msg = (
                f"SybaseConfig.tls_profile='strict' cannot be combined with "
                f"SybaseConfig.tls_mode={normalized_tls_mode!r}; use require with ca_pem, verify-ca, or verify-full"
            )
            raise ImproperConfigurationError(msg)
        if normalized_tls_profile == "strict" and normalized_tls_mode == "require" and not self.ca_pem:
            msg = (
                "SybaseConfig.tls_profile='strict' cannot be combined with "
                "SybaseConfig.tls_mode='require' without ca_pem; provide ca_pem or use verify-ca or verify-full"
            )
            raise ImproperConfigurationError(msg)

        self._validate_pem_bytes(self.ca_pem, "ca_pem")
        self._validate_pem_bytes(self.client_cert_pem, "client_cert_pem")
        self._validate_pem_bytes(self.client_key_pem, "client_key_pem")
        if (self.client_cert_pem is None) != (self.client_key_pem is None):
            msg = "SybaseConfig.client_cert_pem and SybaseConfig.client_key_pem must both be provided for mTLS"
            raise ImproperConfigurationError(msg)

        msgspec.structs.force_setattr(self, "tls_mode", normalized_tls_mode)
        msgspec.structs.force_setattr(self, "tls_profile", normalized_tls_profile)
        msgspec.structs.force_setattr(self, "password_encryption", normalized_pw_enc)

    def __repr__(self) -> str:
        """Return a redacted string representation omitting raw passwords."""
        redacted_dsn = self._redact_dsn(self.dsn)
        return (
            f"SybaseConfig(dsn={redacted_dsn!r}, host={self.host!r}, port={self.port!r}, "
            f"database={self.database!r}, user={self.user!r}, password='[REDACTED]', "
            f"charset={self.charset!r}, packet_size={self.packet_size!r}, "
            f"tls_mode={self.tls_mode!r}, tls_profile={self.tls_profile!r}, "
            f"password_encryption={self.password_encryption!r}, "
            f"enable_lowercase_column_names={self.enable_lowercase_column_names!r}, "
            f"allow_plaintext_login={self.allow_plaintext_login!r})"
        )

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Construct a ``SybaseConfig`` from a ``sybase://`` or ``sybases://`` URI.

        Args:
            url: Connection URI using ``sybase`` or ``sybases`` scheme.
            **overrides: Keyword field overrides applied after URL parsing.

        Returns:
            Validated ``SybaseConfig`` instance.

        Raises:
            ImproperConfigurationError: If the URL scheme or query values are invalid.
        """
        raw_scheme, sep, rest = url.partition("://")
        scheme = (raw_scheme if sep else urlparse(url).scheme).lower()
        base_scheme = cls._validate_url_scheme(scheme)
        normalized_url = f"{base_scheme}://{rest}" if sep else url
        parsed = urlparse(normalized_url)
        default_tls_mode = "verify-full" if base_scheme == "sybases" else "disable"
        query_params = dict(parse_qsl(parsed.query, keep_blank_values=True)) if parsed.query else {}

        kwargs: dict[str, Any] = {
            "dsn": url,
            "tls_mode": default_tls_mode,
        }
        if parsed.hostname:
            kwargs["host"] = unquote(parsed.hostname)
        if parsed.port is not None:
            kwargs["port"] = int(parsed.port)
        raw_db = parsed.path.lstrip("/") if parsed.path else ""
        if raw_db:
            kwargs["database"] = unquote(raw_db)
        if parsed.username is not None:
            kwargs["user"] = unquote(parsed.username)
        if parsed.password is not None:
            kwargs["password"] = unquote(parsed.password)

        if "tls_mode" in query_params:
            kwargs["tls_mode"] = query_params["tls_mode"]
        elif "sslmode" in query_params:
            kwargs["tls_mode"] = query_params["sslmode"]
        if "tls_profile" in query_params:
            kwargs["tls_profile"] = query_params["tls_profile"]
        if "password_encryption" in query_params:
            kwargs["password_encryption"] = query_params["password_encryption"]
        if "charset" in query_params:
            kwargs["charset"] = query_params["charset"]
        if "application_name" in query_params:
            kwargs["application_name"] = query_params["application_name"]
        if "server_name" in query_params:
            kwargs["server_name"] = query_params["server_name"]

        for int_key in ("packet_size", "connect_timeout_ms", "query_timeout_ms", "statement_cache_capacity"):
            if int_key in query_params:
                kwargs[int_key] = cls._parse_int_query(query_params[int_key], int_key)
        for bool_key in ("enable_lowercase_column_names", "allow_plaintext_login"):
            if bool_key in query_params:
                kwargs[bool_key] = cls._parse_bool_query(query_params[bool_key], bool_key)

        kwargs.update(overrides)
        return cls(**kwargs)

    @classmethod
    def from_dsn(cls, dsn: str, **overrides: Any) -> Self:
        """Construct a ``SybaseConfig`` from a ``sybase://`` or ``sybases://`` DSN."""
        return cls.from_url(dsn, **overrides)

    def pool_key(self) -> tuple[Any, ...]:
        """Return a deterministic shared-pool fingerprint covering endpoint, TLS, and protocol settings."""
        return (
            self.dialect,
            self.host.lower(),
            int(self.port),
            self.database,
            self.user,
            self.tls_mode,
            self.tls_profile,
            self.server_name or "",
            self._pem_digest(self.ca_pem),
            self._pem_digest(self.client_cert_pem),
            self._pem_digest(self.client_key_pem),
            self.password_encryption,
            self.charset.lower(),
            int(self.packet_size),
            self.enable_lowercase_column_names,
            self.allow_plaintext_login,
        )

    def for_database(self, database: str) -> Self:
        """Return a copy targeting ``database`` with a rebuilt DSN path.

        Args:
            database: Target Sybase database catalog name.

        Returns:
            New ``SybaseConfig`` targeting ``database``.

        Raises:
            ImproperConfigurationError: If ``database`` is invalid.
        """
        self._validate_database_name(database)
        raw_scheme, sep, rest = self.dsn.partition("://")
        encoded_path = f"/{quote(database, safe='')}"
        if sep:
            parsed = urlparse(f"sybase://{rest}")
            rebuilt_body = urlunparse(parsed._replace(path=encoded_path)).removeprefix("sybase://")
            rebuilt_dsn = f"{raw_scheme}://{rebuilt_body}"
        else:
            parsed = urlparse(self.dsn)
            rebuilt_dsn = urlunparse(parsed._replace(path=encoded_path))
        return msgspec.structs.replace(self, database=database, dsn=rebuilt_dsn)

    def _validate_no_nul_bytes(self) -> None:
        """Reject NUL bytes across all string configuration fields."""
        for field_name, value in (
            ("dsn", self.dsn),
            ("host", self.host),
            ("database", self.database),
            ("user", self.user),
            ("application_name", self.application_name),
            ("charset", self.charset),
            ("server_name", self.server_name),
        ):
            if value is not None and "\x00" in value:
                msg = f"SybaseConfig.{field_name} must not contain NUL bytes"
                raise ImproperConfigurationError(msg)

    @staticmethod
    def _validate_database_name(database: str) -> None:
        """Validate a Sybase database name against length, control-character, NUL, and bracket rules."""
        if not database or not database.strip():
            msg = "SybaseConfig.database must not be empty"
            raise ImproperConfigurationError(msg)
        if len(database.encode("utf-8")) > _MAX_DATABASE_NAME_BYTES:
            msg = f"SybaseConfig.database must be at most {_MAX_DATABASE_NAME_BYTES} bytes"
            raise ImproperConfigurationError(msg)
        if "]" in database or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in database):
            msg = f"SybaseConfig.database contains invalid characters: {database!r}"
            raise ImproperConfigurationError(msg)

    @staticmethod
    def _validate_url_scheme(scheme: str) -> str:
        """Validate a Sybase URL scheme and return the base ``sybase`` or ``sybases`` scheme."""
        if scheme in _BASE_SCHEMES:
            return scheme
        if "+" in scheme:
            prefix, _, suffix = scheme.rpartition("+")
            if prefix in _BASE_SCHEMES and suffix in _ALLOWED_SCHEME_SUFFIXES:
                return prefix
        msg = f"Unsupported Sybase URL scheme: {scheme!r}; expected 'sybase' or 'sybases'"
        raise ImproperConfigurationError(msg)

    @staticmethod
    def _normalize_tls_mode(value: object) -> str:
        """Normalize a Sybase TLS mode string or raise ``ImproperConfigurationError``."""
        if not isinstance(value, str):
            msg = f"Invalid SybaseConfig.tls_mode: {value!r}"
            raise ImproperConfigurationError(msg)
        normalized = value.strip().lower().replace("_", "-")
        if normalized not in _VALID_TLS_MODES:
            msg = (
                f"Unsupported SybaseConfig.tls_mode: {value!r}; "
                "expected 'disable', 'prefer', 'require', 'verify-ca', or 'verify-full'"
            )
            raise ImproperConfigurationError(msg)
        return normalized

    @staticmethod
    def _normalize_password_encryption(value: object) -> str:
        """Normalize a Sybase password encryption policy or raise ``ImproperConfigurationError``."""
        if not isinstance(value, str):
            msg = f"Invalid SybaseConfig.password_encryption: {value!r}"
            raise ImproperConfigurationError(msg)
        normalized = value.strip().lower()
        if normalized not in _VALID_PASSWORD_ENCRYPTION_MODES:
            msg = f"Unsupported SybaseConfig.password_encryption: {value!r}; expected 'auto', 'required', or 'disabled'"
            raise ImproperConfigurationError(msg)
        return normalized

    @staticmethod
    def _validate_pem_bytes(pem: object, field_name: str) -> None:
        """Validate that optional PEM bytes include PEM header and footer markers."""
        if pem is None:
            return
        if not isinstance(pem, (bytes, bytearray, memoryview)) or b"-----BEGIN " not in pem or b"-----END " not in pem:
            msg = f"Invalid PEM bundle in SybaseConfig.{field_name}: missing PEM header/footer"
            raise ImproperConfigurationError(msg)

    @staticmethod
    def _pem_digest(pem: bytes | None) -> str:
        """Return a SHA-256 hex digest for PEM bytes, or an empty string when unset."""
        if pem is None:
            return ""
        return hashlib.sha256(pem).hexdigest()

    @staticmethod
    def _parse_int_query(raw: str, field_name: str) -> int:
        """Parse an integer URL query parameter or raise ``ImproperConfigurationError``."""
        try:
            return int(raw)
        except ValueError as exc:
            msg = f"Invalid integer value for SybaseConfig.{field_name}: {raw!r}"
            raise ImproperConfigurationError(msg) from exc

    @staticmethod
    def _parse_bool_query(raw: str, field_name: str) -> bool:
        """Parse a boolean URL query parameter or raise ``ImproperConfigurationError``."""
        normalized = raw.strip().lower()
        if normalized in _TRUE_QUERY_VALUES:
            return True
        if normalized in _FALSE_QUERY_VALUES:
            return False
        msg = f"Invalid boolean value for SybaseConfig.{field_name}: {raw!r}"
        raise ImproperConfigurationError(msg)

    @staticmethod
    def _redact_dsn(dsn: str) -> str:
        """Return ``dsn`` with any embedded URI password replaced by ``[REDACTED]``."""
        raw_scheme, sep, rest = dsn.partition("://")
        parsed = urlparse(f"sybase://{rest}" if sep else dsn)
        if parsed.password is None:
            return dsn
        host_part = f"[{parsed.hostname}]" if parsed.hostname and ":" in parsed.hostname else (parsed.hostname or "")
        if parsed.port is not None:
            host_part = f"{host_part}:{parsed.port}"
        user_part = f"{parsed.username}:[REDACTED]@" if parsed.username is not None else ":[REDACTED]@"
        redacted = urlunparse(parsed._replace(netloc=f"{user_part}{host_part}"))
        if sep:
            return f"{raw_scheme}://{redacted.removeprefix('sybase://')}"
        return redacted

    @classmethod
    def _resolve_driver_config(
        cls,
        config: "SybaseConfig | str | None",
        overrides: dict[str, Any],
    ) -> "SybaseConfig":
        """Resolve ``config`` and keyword ``overrides`` into a validated ``SybaseConfig``."""
        if isinstance(config, str):
            return cls.from_url(config, **overrides)
        if isinstance(config, SybaseConfig):
            return msgspec.structs.replace(config, **overrides) if overrides else config
        dsn = overrides.pop("dsn", None)
        if isinstance(dsn, str) and "://" in dsn:
            return cls.from_url(dsn, **overrides)
        if dsn is not None:
            overrides["dsn"] = dsn
        return cls(**overrides)


_BASE_SCHEMES: Final[frozenset[str]] = frozenset({"sybase", "sybases"})
_ALLOWED_SCHEME_SUFFIXES: Final[frozenset[str]] = frozenset({"vertebra", "vertebra_async"})
_VALID_TLS_MODES: Final[frozenset[str]] = frozenset({"disable", "prefer", "require", "verify-ca", "verify-full"})
_NON_IMMEDIATE_TLS_MODES: Final[frozenset[str]] = frozenset({"disable", "prefer"})
_VALID_PASSWORD_ENCRYPTION_MODES: Final[frozenset[str]] = frozenset({"auto", "required", "disabled"})
_MIN_PACKET_SIZE: Final[int] = 512
_MAX_PACKET_SIZE: Final[int] = 65535
_MAX_DATABASE_NAME_BYTES: Final[int] = 255
_TRUE_QUERY_VALUES: Final[frozenset[str]] = frozenset({"true", "1", "yes", "on"})
_FALSE_QUERY_VALUES: Final[frozenset[str]] = frozenset({"false", "0", "no", "off"})
