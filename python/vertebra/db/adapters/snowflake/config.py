"""Configuration struct for the Snowflake SQL driver."""

import hashlib
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Self, cast
from urllib.parse import parse_qs, parse_qsl, unquote, urlparse, urlsplit

import msgspec

from vertebra.db.driver._common import SNOWFLAKE_DIALECT_TAG, BaseDatabaseConfig, normalize_tls_profile
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.db.adapters.snowflake.auth import SnowflakeTokenProvider
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "SNOWFLAKE_DIALECT_TAG",
    "SnowflakeConfig",
    "SnowflakeTokenType",
)

type SnowflakeTokenType = Literal["auto", "keypair_jwt", "oauth", "pat", "password"]


class SnowflakeConfig(BaseDatabaseConfig, frozen=True):
    """Configuration for ``SyncSnowflakeDriver`` and ``AsyncSnowflakeDriver``."""

    dialect: ClassVar[str] = "snowflake"
    dialect_tag: ClassVar[int] = SNOWFLAKE_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("snowflake",)
    driver_module: ClassVar[str] = "vertebra.db.adapters.snowflake.driver"
    sync_driver_name: ClassVar[str] = "SyncSnowflakeDriver"
    async_driver_name: ClassVar[str] = "AsyncSnowflakeDriver"
    requires_statement_autocommit: ClassVar[bool] = True

    account: str = ""
    """Snowflake account identifier (for example ``xy12345.us-east-1`` or ``org-account``)."""

    user: str | None = None
    """Optional Snowflake login username."""

    password: str | None = None
    """Optional Snowflake login password."""

    passcode: str | None = None
    """Optional MFA TOTP passcode for username/password login."""

    authenticator: str | None = None
    """Optional Snowflake authenticator mode (for example ``SNOWFLAKE_JWT`` or ``OAUTH``)."""

    private_key_pem: bytes | str | None = None
    """Optional PKCS#8 private key PEM bytes or text for key-pair JWT authentication."""

    private_key_passphrase: str | None = None
    """Optional passphrase decrypting an encrypted PKCS#8 private key."""

    private_key_path: str | Path | None = None
    """Optional filesystem path to a PKCS#8 private key PEM file."""

    token: str | None = None
    """Optional explicit Snowflake programmatic access token (PAT) or OAuth bearer token."""

    token_type: SnowflakeTokenType = "auto"
    """Token authentication mode (``"auto"``, ``"keypair_jwt"``, ``"oauth"``, ``"pat"``, or ``"password"``)."""

    token_provider: "Callable[..., str] | SnowflakeTokenProvider | None" = None
    """Optional custom token callback or ``SnowflakeTokenProvider`` instance."""

    oauth_token_url: str | None = None
    """Optional OAuth 2.0 token endpoint URL for client-credentials exchange."""

    oauth_client_id: str | None = None
    """Optional OAuth 2.0 client identifier."""

    oauth_client_secret: str | None = None
    """Optional OAuth 2.0 client secret."""

    oauth_scope: str | None = None
    """Optional OAuth 2.0 scope requested from ``oauth_token_url``."""

    oauth_timeout_s: float = 10.0
    """HTTP timeout in seconds for OAuth 2.0 token exchange."""

    warehouse: str | None = None
    """Optional default Snowflake virtual warehouse."""

    role: str | None = None
    """Optional default Snowflake role."""

    database: str | None = None
    """Optional default Snowflake database."""

    schema: str | None = None
    """Optional default Snowflake schema."""

    host: str | None = None
    """Optional explicit endpoint override for PrivateLink or loopback testing."""

    wait_timeout_secs: int = 30
    """Server-side statement wait timeout in seconds."""

    query_timeout_ms: int | None = None
    """Optional client-side query timeout in milliseconds."""

    ca_pem: bytes | None = None
    """Optional PEM root CA bundle trusted by outbound HTTPS clients."""

    tls_profile: Literal["compatible", "strict"] = "compatible"
    """Endpoint TLS policy (``"compatible"`` or ``"strict"`` requiring TLS 1.3 over ``https://``)."""

    user_agent: str | None = None
    """Optional ``User-Agent`` product string attached to Snowflake HTTP requests."""

    session_parameters: Mapping[str, Any] | None = None
    """Optional mapping of Snowflake session parameters sent with requests."""

    max_decompressed_chunk_bytes: int | None = None
    """Optional maximum byte size allowed when decompressing Arrow/JSON result partitions."""

    prefetch_concurrency: int | None = None
    """Optional partition download prefetch concurrency limit."""

    acquire_timeout: float | None = None
    """Optional shared-memory broker lease acquire timeout in seconds."""

    broker: "DriverBroker | None" = None
    """Optional shared-memory ``LeaseBroker``, transport, or typed broker lease source."""

    dsn: str | None = None
    """Optional ``snowflake://`` connection URI."""

    def __post_init__(self) -> None:
        """Validate token type, timeouts, private key inputs, and TLS profile constraints."""
        if self.token_type not in _VALID_TOKEN_TYPES:
            msg = (
                f"Unsupported Snowflake token_type {self.token_type!r}; "
                "expected 'auto', 'keypair_jwt', 'oauth', 'pat', or 'password'"
            )
            raise ImproperConfigurationError(msg)
        normalized_profile = cast("Literal['compatible', 'strict']", normalize_tls_profile(self.tls_profile))
        if normalized_profile != self.tls_profile:
            msgspec.structs.force_setattr(self, "tls_profile", normalized_profile)
        _validate_non_negative_int(self.wait_timeout_secs, field_name="wait_timeout_secs")
        if self.query_timeout_ms is not None:
            _validate_positive_int(self.query_timeout_ms, field_name="query_timeout_ms")
        if self.max_decompressed_chunk_bytes is not None:
            _validate_positive_int(self.max_decompressed_chunk_bytes, field_name="max_decompressed_chunk_bytes")
        if self.prefetch_concurrency is not None:
            _validate_positive_int(self.prefetch_concurrency, field_name="prefetch_concurrency")
        if self.private_key_pem is not None:
            _normalize_pem_bytes(self.private_key_pem, "private_key_pem")
        if (self.oauth_client_id is None) != (self.oauth_client_secret is None):
            msg = "Snowflake OAuth client authentication requires both oauth_client_id and oauth_client_secret"
            raise ImproperConfigurationError(msg)
        if (self.oauth_client_id is not None or self.oauth_client_secret is not None) and (
            self.oauth_token_url is None or not self.oauth_token_url.strip()
        ):
            msg = "Snowflake OAuth client authentication requires oauth_token_url"
            raise ImproperConfigurationError(msg)
        if normalized_profile == "strict":
            if self.host is not None and self.host.strip():
                normalized_host = _normalize_host_url(self.host)
                if urlsplit(normalized_host).scheme.lower() != "https":
                    msg = "Snowflake tls_profile='strict' requires an https:// host"
                    raise ImproperConfigurationError(msg)
            if self.oauth_token_url is not None and urlsplit(self.oauth_token_url.strip()).scheme.lower() != "https":
                msg = "Snowflake tls_profile='strict' requires an https:// oauth_token_url"
                raise ImproperConfigurationError(msg)
        if self.dsn is not None and self.dsn.strip():
            self._resolve_dsn_defaults()

    def __repr__(self) -> str:
        """Return a redacted representation omitting passwords, passcodes, keys, tokens, and secrets."""
        provider_name = type(self.token_provider).__name__ if self.token_provider is not None else None
        return (
            f"SnowflakeConfig(account={self.account!r}, user={self.user!r}, "
            f"warehouse={self.warehouse!r}, role={self.role!r}, database={self.database!r}, "
            f"schema={self.schema!r}, host={self.host!r}, authenticator={self.authenticator!r}, "
            f"token_type={self.token_type!r}, tls_profile={self.tls_profile!r}, "
            f"password={'<redacted>' if self.password else None!r}, "
            f"passcode={'<redacted>' if self.passcode else None!r}, "
            f"private_key_pem={'<redacted>' if self.private_key_pem else None!r}, "
            f"private_key_passphrase={'<redacted>' if self.private_key_passphrase else None!r}, "
            f"token={'<redacted>' if self.token else None!r}, "
            f"oauth_client_secret={'<redacted>' if self.oauth_client_secret else None!r}, "
            f"token_provider={provider_name!r})"
        )

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Parse a ``snowflake://`` connection URI and keyword overrides into ``SnowflakeConfig``.

        Args:
            url: Connection URI using ``snowflake``, ``snowflake+vertebra``, or ``snowflake+vertebra_async``.
            **overrides: Keyword overrides taking precedence over URL-derived values.

        Returns:
            Normalized ``SnowflakeConfig`` instance.

        Raises:
            ImproperConfigurationError: If the URL scheme, account/host, port, or query parameters are invalid.
        """
        kwargs = _parse_url_to_kwargs(url)
        kwargs["dsn"] = url
        kwargs.update(overrides)
        return cls(**kwargs)

    def _resolve_dsn_defaults(self) -> Self:
        """Return a config view with unset fields populated from ``self.dsn``."""
        if not self.dsn or not self.dsn.strip():
            return self
        url_kwargs = _parse_url_to_kwargs(self.dsn)
        resolved_tls: Literal["compatible", "strict"] = (
            "strict"
            if (self.tls_profile == "strict" or url_kwargs.get("tls_profile") == "strict")
            else self.tls_profile
        )
        return msgspec.structs.replace(
            self,
            dsn=None,
            account=self.account.strip() or str(url_kwargs.get("account", "")),
            host=self.host if self.host is not None else cast("str | None", url_kwargs.get("host")),
            user=self.user if self.user is not None else cast("str | None", url_kwargs.get("user")),
            password=self.password if self.password is not None else cast("str | None", url_kwargs.get("password")),
            passcode=self.passcode if self.passcode is not None else cast("str | None", url_kwargs.get("passcode")),
            authenticator=(
                self.authenticator
                if self.authenticator is not None
                else cast("str | None", url_kwargs.get("authenticator"))
            ),
            private_key_path=(
                self.private_key_path
                if self.private_key_path is not None
                else cast("str | Path | None", url_kwargs.get("private_key_path"))
            ),
            token=self.token if self.token is not None else cast("str | None", url_kwargs.get("token")),
            token_type=(
                cast("SnowflakeTokenType", url_kwargs.get("token_type", "auto"))
                if self.token_type == "auto"
                else self.token_type
            ),
            warehouse=self.warehouse if self.warehouse is not None else cast("str | None", url_kwargs.get("warehouse")),
            role=self.role if self.role is not None else cast("str | None", url_kwargs.get("role")),
            database=self.database if self.database is not None else cast("str | None", url_kwargs.get("database")),
            schema=self.schema if self.schema is not None else cast("str | None", url_kwargs.get("schema")),
            wait_timeout_secs=(
                int(url_kwargs["wait_timeout_secs"])
                if self.wait_timeout_secs == 30 and "wait_timeout_secs" in url_kwargs
                else self.wait_timeout_secs
            ),
            query_timeout_ms=(
                self.query_timeout_ms
                if self.query_timeout_ms is not None
                else cast("int | None", url_kwargs.get("query_timeout_ms"))
            ),
            max_decompressed_chunk_bytes=(
                self.max_decompressed_chunk_bytes
                if self.max_decompressed_chunk_bytes is not None
                else cast("int | None", url_kwargs.get("max_decompressed_chunk_bytes"))
            ),
            prefetch_concurrency=(
                self.prefetch_concurrency
                if self.prefetch_concurrency is not None
                else cast("int | None", url_kwargs.get("prefetch_concurrency"))
            ),
            user_agent=(
                self.user_agent if self.user_agent is not None else cast("str | None", url_kwargs.get("user_agent"))
            ),
            tls_profile=resolved_tls,
        )

    def pool_key(self) -> tuple[Any, ...] | None:
        """Return a deterministic shared-pool fingerprint tuple, or ``None`` when ``token_provider`` is set.

        Raw credentials (``password``, ``passcode``, ``private_key_pem``, ``private_key_passphrase``,
        ``token``, ``oauth_client_secret``, and ``ca_pem``) are hashed with SHA-256 so secrets never
        appear in pool keys or diagnostics.
        """
        if self.token_provider is not None:
            return None
        resolved = self._resolve_dsn_defaults()
        raw_account = resolved.account.strip()
        raw_host = resolved.host.strip() if resolved.host is not None else ""
        resolved_account = _normalize_account(raw_account) if raw_account else ""
        resolved_host = _normalize_host_url(raw_host) if raw_host else None
        password_digest = _sha256_str(resolved.password) if resolved.password else ""
        passcode_digest = _sha256_str(resolved.passcode) if resolved.passcode else ""
        key_pem_digest = (
            hashlib.sha256(_normalize_pem_bytes(resolved.private_key_pem, "private_key_pem")).hexdigest()
            if resolved.private_key_pem is not None
            else ""
        )
        key_pass_digest = _sha256_str(resolved.private_key_passphrase) if resolved.private_key_passphrase else ""
        token_digest = _sha256_str(resolved.token) if resolved.token else ""
        oauth_secret_digest = _sha256_str(resolved.oauth_client_secret) if resolved.oauth_client_secret else ""
        ca_digest = hashlib.sha256(resolved.ca_pem).hexdigest() if resolved.ca_pem else ""
        session_params_key = (
            tuple(sorted((str(k), encode_json(v)) for k, v in resolved.session_parameters.items()))
            if resolved.session_parameters
            else ()
        )
        return (
            "snowflake",
            resolved_account,
            resolved_host or "",
            resolved.user or "",
            password_digest,
            passcode_digest,
            resolved.authenticator or "",
            key_pem_digest,
            key_pass_digest,
            str(resolved.private_key_path) if resolved.private_key_path is not None else "",
            token_digest,
            resolved.token_type,
            resolved.oauth_token_url or "",
            resolved.oauth_client_id or "",
            oauth_secret_digest,
            resolved.oauth_scope or "",
            resolved.warehouse or "",
            resolved.role or "",
            resolved.database or "",
            resolved.schema or "",
            resolved.wait_timeout_secs,
            resolved.query_timeout_ms,
            ca_digest,
            resolved.tls_profile,
            resolved.user_agent or "",
            session_params_key,
            resolved.max_decompressed_chunk_bytes,
            resolved.prefetch_concurrency,
        )

    def effective_account_and_host(self) -> tuple[str, str | None]:
        """Resolve and validate the Snowflake account identifier and optional endpoint host override.

        Falls back to ``dsn`` when ``account`` is blank, normalizes any explicit ``host`` URL,
        and enforces HTTPS when ``tls_profile == "strict"``.

        Returns:
            Tuple of ``(normalized_account, normalized_host_or_none)``.

        Raises:
            ImproperConfigurationError: If account, host, or TLS constraints are invalid.
        """
        resolved = self._resolve_dsn_defaults()
        raw_account = resolved.account.strip()
        raw_host = resolved.host.strip() if resolved.host is not None else ""

        normalized_account = _normalize_account(raw_account)
        normalized_host = _normalize_host_url(raw_host) if raw_host else None
        if (
            resolved.tls_profile == "strict"
            and normalized_host is not None
            and urlsplit(normalized_host).scheme.lower() != "https"
        ):
            msg = "Snowflake tls_profile='strict' requires an https:// host"
            raise ImproperConfigurationError(msg)
        return normalized_account, normalized_host

    def load_private_key_pem(self) -> bytes | str | None:
        """Return inline ``private_key_pem`` or load PEM bytes from ``private_key_path`` when configured."""
        resolved = self._resolve_dsn_defaults()
        if resolved.private_key_pem is not None:
            return resolved.private_key_pem
        if resolved.private_key_path is None:
            return None
        key_path = Path(resolved.private_key_path).expanduser()
        try:
            raw_bytes = key_path.read_bytes()
        except OSError as exc:
            msg = f"Failed to read Snowflake private_key_path {str(key_path)!r}"
            raise ImproperConfigurationError(msg) from exc
        return _normalize_pem_bytes(raw_bytes, "private_key_path")


_FORBIDDEN_SECRET_URL_PARAMS: Final[frozenset[str]] = frozenset(
    {
        "private_key_pem",
        "private_key_passphrase",
        "private_key",
        "private_key_file_pwd",
        "oauth_client_secret",
    }
)
_ACCEPTED_SNOWFLAKE_SCHEMES: Final[frozenset[str]] = frozenset(
    {
        "snowflake",
        "snowflake+vertebra",
        "snowflake+vertebra_async",
    }
)
_VALID_TOKEN_TYPES: Final[frozenset[str]] = frozenset({"auto", "keypair_jwt", "oauth", "pat", "password"})
_SNOWFLAKE_HOST_SUFFIX: Final[str] = ".snowflakecomputing.com"


def _parse_url_to_kwargs(url: str) -> dict[str, Any]:
    """Parse a ``snowflake://`` URL into normalized ``SnowflakeConfig`` constructor kwargs."""
    raw_scheme, sep, rest = url.partition("://")
    parsed = urlparse(f"{raw_scheme.replace('_', '-')}://{rest}" if sep and "_" in raw_scheme else url)
    scheme = (raw_scheme if sep else parsed.scheme).lower()
    if not sep or scheme not in _ACCEPTED_SNOWFLAKE_SCHEMES:
        msg = f"Unsupported Snowflake URL scheme {raw_scheme or parsed.scheme!r}; expected 'snowflake://'"
        raise ImproperConfigurationError(msg)

    hostname = (parsed.hostname or "").strip()
    if not hostname:
        msg = "Snowflake URL requires a non-empty account or host"
        raise ImproperConfigurationError(msg)
    try:
        port = parsed.port
    except ValueError as exc:
        msg = f"Invalid port in Snowflake URL: {exc}"
        raise ImproperConfigurationError(msg) from exc

    raw_query_pairs = parse_qsl(parsed.query, keep_blank_values=True)
    forbidden = {key.strip().lower() for key, _ in raw_query_pairs} & _FORBIDDEN_SECRET_URL_PARAMS
    if forbidden:
        names = ", ".join(sorted(forbidden))
        msg = (
            f"Snowflake URL parameter(s) {names} are not allowed; "
            "pass private key credentials via SnowflakeConfig kwargs, private_key_path, or environment"
        )
        raise ImproperConfigurationError(msg)

    query_params = parse_qs(parsed.query, keep_blank_values=False)
    raw_query_params = parse_qs(parsed.query, keep_blank_values=True)
    account, explicit_host = _extract_account_and_host_from_url(hostname, port, query_params)

    kwargs: dict[str, Any] = {
        "account": account,
    }
    if explicit_host is not None:
        kwargs["host"] = explicit_host

    if parsed.username is not None:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password is not None:
        kwargs["password"] = unquote(parsed.password)

    path_parts = [unquote(seg) for seg in parsed.path.split("/") if seg]
    if path_parts:
        kwargs["database"] = path_parts[0]
    if len(path_parts) > 1:
        kwargs["schema"] = path_parts[1]

    _apply_url_query_params(kwargs, query_params, raw_query_params)
    return kwargs


def _sha256_str(value: str) -> str:
    """Return the lowercase SHA-256 hex digest of ``value``."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _normalize_pem_bytes(value: Any, field_name: str) -> bytes:
    """Validate a non-empty ``bytes | str`` PEM component and return raw UTF-8 bytes."""
    if isinstance(value, str):
        raw = value.encode("utf-8")
    elif isinstance(value, bytes):
        raw = value
    else:
        msg = f"Snowflake {field_name} must be bytes or str, got {type(value).__name__}"
        raise ImproperConfigurationError(msg)
    if not raw.strip() or b"\x00" in raw:
        msg = f"Snowflake {field_name} must be non-empty and free of NUL bytes"
        raise ImproperConfigurationError(msg)
    return raw


def _validate_non_negative_int(value: int, *, field_name: str) -> None:
    """Validate that an integer setting is non-boolean and non-negative."""
    if isinstance(value, bool) or value < 0:
        msg = f"Snowflake {field_name} must be a non-negative integer, got {value!r}"
        raise ImproperConfigurationError(msg)


def _validate_positive_int(value: int, *, field_name: str) -> None:
    """Validate that an integer setting is non-boolean and strictly positive."""
    if isinstance(value, bool) or value <= 0:
        msg = f"Snowflake {field_name} must be a positive integer, got {value!r}"
        raise ImproperConfigurationError(msg)


def _parse_int_query_param(query_params: dict[str, list[str]], key: str) -> int:
    """Parse an integer query parameter, raising ``ImproperConfigurationError`` on malformed input."""
    raw = query_params[key][-1].strip()
    try:
        return int(raw)
    except ValueError as exc:
        msg = f"Invalid integer value for Snowflake URL parameter {key!r}: {raw!r}"
        raise ImproperConfigurationError(msg) from exc


def _extract_account_and_host_from_url(
    hostname: str,
    port: int | None,
    query_params: dict[str, list[str]],
) -> tuple[str, str | None]:
    """Derive ``(account, explicit_host)`` from URL hostname, port, and query overrides."""
    explicit_scheme: str | None = None
    if "scheme" in query_params:
        raw_scheme = query_params["scheme"][-1].strip().lower()
        if raw_scheme not in {"http", "https"}:
            msg = f"Unsupported Snowflake URL scheme parameter {raw_scheme!r}; expected 'http' or 'https'"
            raise ImproperConfigurationError(msg)
        explicit_scheme = raw_scheme

    explicit_host: str | None = None
    if "host" in query_params:
        explicit_host = _normalize_host_url(query_params["host"][-1])

    lowered = hostname.lower()
    if lowered.endswith(_SNOWFLAKE_HOST_SUFFIX):
        derived_account = hostname[: -len(_SNOWFLAKE_HOST_SUFFIX)]
        if not derived_account:
            msg = f"Invalid Snowflake URL host {hostname!r}: missing account prefix"
            raise ImproperConfigurationError(msg)
        if explicit_host is None and (port is not None or explicit_scheme is not None or ".privatelink." in lowered):
            scheme_val = explicit_scheme or "https"
            explicit_host = f"{scheme_val}://{hostname}:{port}" if port is not None else f"{scheme_val}://{hostname}"
    else:
        derived_account = hostname
        if explicit_host is None and (port is not None or explicit_scheme is not None):
            scheme_val = explicit_scheme or "https"
            host_literal = f"[{hostname}]" if ":" in hostname else hostname
            explicit_host = (
                f"{scheme_val}://{host_literal}:{port}" if port is not None else f"{scheme_val}://{host_literal}"
            )

    if "account" in query_params:
        derived_account = query_params["account"][-1].strip()

    return _normalize_account(derived_account), explicit_host


def _apply_url_query_params(
    kwargs: dict[str, Any],
    query_params: dict[str, list[str]],
    raw_query_params: dict[str, list[str]],
) -> None:
    """Populate ``SnowflakeConfig`` kwargs from parsed URL query parameters."""
    if "warehouse" in query_params:
        kwargs["warehouse"] = query_params["warehouse"][-1].strip()
    if "role" in query_params:
        kwargs["role"] = query_params["role"][-1].strip()
    if "database" in query_params:
        kwargs["database"] = query_params["database"][-1].strip()
    if "schema" in query_params:
        kwargs["schema"] = query_params["schema"][-1].strip()
    if "authenticator" in query_params:
        kwargs["authenticator"] = query_params["authenticator"][-1].strip()
    if "passcode" in query_params:
        kwargs["passcode"] = query_params["passcode"][-1].strip()
    if "private_key_path" in query_params:
        kwargs["private_key_path"] = query_params["private_key_path"][-1].strip()
    if "token" in query_params:
        kwargs["token"] = query_params["token"][-1].strip()
    if "token_type" in query_params:
        token_type = query_params["token_type"][-1].strip().lower()
        if token_type not in _VALID_TOKEN_TYPES:
            msg = f"Unsupported Snowflake token_type {token_type!r}"
            raise ImproperConfigurationError(msg)
        kwargs["token_type"] = token_type
    if "wait_timeout_secs" in query_params:
        kwargs["wait_timeout_secs"] = _parse_int_query_param(query_params, "wait_timeout_secs")
    if "query_timeout_ms" in query_params:
        kwargs["query_timeout_ms"] = _parse_int_query_param(query_params, "query_timeout_ms")
    if "max_decompressed_chunk_bytes" in query_params:
        kwargs["max_decompressed_chunk_bytes"] = _parse_int_query_param(query_params, "max_decompressed_chunk_bytes")
    if "prefetch_concurrency" in query_params:
        kwargs["prefetch_concurrency"] = _parse_int_query_param(query_params, "prefetch_concurrency")
    if "user_agent" in query_params:
        kwargs["user_agent"] = query_params["user_agent"][-1].strip()
    if "tls_profile" in raw_query_params:
        kwargs["tls_profile"] = normalize_tls_profile(raw_query_params["tls_profile"][-1])


def _normalize_account(raw_account: str) -> str:
    """Validate and normalize a Snowflake account identifier."""
    if "\r" in raw_account or "\n" in raw_account or "\x00" in raw_account:
        msg = "Snowflake account must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw_account.strip()
    if not cleaned:
        msg = "SnowflakeConfig requires a non-empty account or dsn"
        raise ImproperConfigurationError(msg)
    if "/" in cleaned or "?" in cleaned or "#" in cleaned or "@" in cleaned:
        msg = f"Invalid Snowflake account identifier {raw_account!r}"
        raise ImproperConfigurationError(msg)
    return cleaned


def _normalize_host_url(raw_host: str) -> str:
    """Normalize and validate an explicit Snowflake endpoint host override URL."""
    if "\r" in raw_host or "\n" in raw_host or "\x00" in raw_host:
        msg = "Snowflake host must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw_host.strip().rstrip("/")
    if not cleaned:
        msg = "Snowflake host must not be empty"
        raise ImproperConfigurationError(msg)
    if "://" not in cleaned:
        cleaned = f"https://{cleaned}"
    parsed = urlsplit(cleaned)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        msg = f"Invalid Snowflake host {raw_host!r}"
        raise ImproperConfigurationError(msg)
    return cleaned
