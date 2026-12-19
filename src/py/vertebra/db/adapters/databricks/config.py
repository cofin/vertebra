"""Configuration struct for the Databricks SQL driver."""

import hashlib
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Self, cast
from urllib.parse import parse_qs, parse_qsl, unquote, urlparse, urlsplit

import msgspec

from vertebra.db.adapters.databricks.auth import DEFAULT_OAUTH_SCOPE
from vertebra.db.driver._common import DATABRICKS_DIALECT_TAG, BaseDatabaseConfig, normalize_tls_profile
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from vertebra.db.adapters.databricks._cli import DatabricksCliProvider
    from vertebra.db.adapters.databricks.auth import DatabricksAuthType, DatabricksTokenProvider
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "DATABRICKS_DIALECT_TAG",
    "DatabricksConfig",
)


class DatabricksConfig(BaseDatabaseConfig, frozen=True):
    """Configuration for ``SyncDatabricksDriver`` and ``AsyncDatabricksDriver``."""

    dialect: ClassVar[str] = "databricks"
    dialect_tag: ClassVar[int] = DATABRICKS_DIALECT_TAG
    url_schemes: ClassVar[tuple[str, ...]] = ("databricks",)
    driver_module: ClassVar[str] = "vertebra.db.adapters.databricks.driver"
    sync_driver_name: ClassVar[str] = "SyncDatabricksDriver"
    async_driver_name: ClassVar[str] = "AsyncDatabricksDriver"
    requires_statement_autocommit: ClassVar[bool] = False

    host: str = ""
    """Databricks workspace hostname or base URL (``https://...`` or loopback ``http://...``)."""

    http_path: str = ""
    """SQL warehouse (``/sql/1.0/warehouses/...``) or cluster (``/sql/protocolv1/o/...``) HTTP path."""

    warehouse_id: str | None = None
    """Optional Databricks SQL warehouse identifier used when ``http_path`` is omitted."""

    catalog: str | None = None
    """Optional default Unity Catalog name applied to executed statements."""

    schema: str | None = None
    """Optional default schema name applied to executed statements."""

    token: str | None = None
    """Optional explicit Databricks personal access token."""

    client_id: str | None = None
    """Optional OAuth 2.0 service principal client identifier."""

    client_secret: str | None = None
    """Optional OAuth 2.0 service principal client secret."""

    oauth_scope: str = DEFAULT_OAUTH_SCOPE
    """OAuth 2.0 scope requested from ``/oidc/v1/token``."""

    config_file: "str | Path | None" = None
    """Optional path to a ``.databrickscfg`` INI configuration file."""

    config_profile: str | None = None
    """Optional profile name within ``.databrickscfg``."""

    cli_provider: "DatabricksCliProvider | None" = None
    """Optional explicit CLI token provider (``"databricks"``, ``"az"``, or ``"gcloud"``)."""

    auth_type: "DatabricksAuthType" = "auto"
    """Authentication resolution mode (``"auto"``, ``"pat"``, ``"oauth-m2m"``, ``"env"``, ``"config-file"``, ``"cli"``, or ``"callback"``)."""

    token_provider: "Callable[..., str] | DatabricksTokenProvider | None" = None
    """Optional custom token callback or ``DatabricksTokenProvider`` instance."""

    protocol: Literal["auto", "rest", "thrift"] = "auto"
    """Wire protocol selection (``"auto"``, ``"rest"``, or ``"thrift"``)."""

    disposition: Literal["external_links", "inline"] = "external_links"
    """Statement Execution REST v2.0 result disposition (``"external_links"`` or ``"inline"``)."""

    wait_timeout_secs: int = 30
    """REST v2.0 ``wait_timeout`` in seconds (``0`` or ``5..=50``)."""

    query_timeout_ms: int | None = None
    """Optional client-side query timeout in milliseconds."""

    cli_timeout_s: float = 15.0
    """Subprocess timeout in seconds for CLI token commands."""

    oauth_timeout_s: float = 10.0
    """HTTP timeout in seconds for OAuth M2M token exchange."""

    ca_pem: bytes | None = None
    """Optional PEM root CA bundle trusted by outbound HTTPS clients."""

    client_cert_pem: bytes | str | None = None
    """Optional client TLS certificate PEM presented to the Databricks workspace over mTLS."""

    client_key_pem: bytes | str | None = None
    """Optional client TLS private key PEM paired with ``client_cert_pem``."""

    tls_profile: Literal["compatible", "strict"] = "compatible"
    """Workspace TLS policy (``"compatible"`` or ``"strict"`` requiring TLS 1.3 over ``https://``)."""

    user_agent: str | None = None
    """Optional ``User-Agent`` product string attached to Databricks HTTP requests."""

    acquire_timeout: float | None = None
    """Optional shared-memory broker lease acquire timeout in seconds."""

    broker: "DriverBroker | None" = None
    """Optional shared-memory ``LeaseBroker``, transport, or typed broker lease source."""

    dsn: str | None = None
    """Optional ``databricks://`` connection URI."""

    def __post_init__(self) -> None:
        """Validate wire protocol, TLS profile, client identity pair, and HTTPS requirement."""
        if self.protocol not in _VALID_PROTOCOLS:
            msg = f"Unsupported Databricks protocol {self.protocol!r}; expected 'auto', 'rest', or 'thrift'"
            raise ImproperConfigurationError(msg)
        normalized_profile = cast("Literal['compatible', 'strict']", normalize_tls_profile(self.tls_profile))
        if normalized_profile != self.tls_profile:
            msgspec.structs.force_setattr(self, "tls_profile", normalized_profile)
        has_cert = self.client_cert_pem is not None
        has_key = self.client_key_pem is not None
        if has_cert != has_key:
            msg = "Databricks client_cert_pem and client_key_pem must both be provided together"
            raise ImproperConfigurationError(msg)
        if has_cert:
            _normalize_identity_pem_bytes(self.client_cert_pem, "client_cert_pem")
            _normalize_identity_pem_bytes(self.client_key_pem, "client_key_pem")
        if has_cert or normalized_profile == "strict":
            effective_host = self._resolve_effective_host_for_tls_check()
            if effective_host is not None and urlsplit(effective_host).scheme.lower() != "https":
                msg = "Databricks client TLS identity and tls_profile='strict' require an https:// host"
                raise ImproperConfigurationError(msg)

    def __repr__(self) -> str:
        """Return a redacted representation omitting raw PATs, client secrets, client TLS identity, and DSN tokens."""
        provider_name = type(self.token_provider).__name__ if self.token_provider is not None else None
        return (
            f"DatabricksConfig(host={self.host!r}, http_path={self.http_path!r}, "
            f"warehouse_id={self.warehouse_id!r}, catalog={self.catalog!r}, schema={self.schema!r}, "
            f"protocol={self.protocol!r}, disposition={self.disposition!r}, auth_type={self.auth_type!r}, "
            f"tls_profile={self.tls_profile!r}, "
            f"token={'<redacted>' if self.token else None!r}, "
            f"client_secret={'<redacted>' if self.client_secret else None!r}, "
            f"token_provider={provider_name!r})"
        )

    @classmethod
    def from_url(cls, url: str, **overrides: Any) -> Self:
        """Parse a ``databricks://`` connection URI and keyword overrides into ``DatabricksConfig``.

        Args:
            url: Connection URI using ``databricks``, ``databricks+vtb``, ``databricks+vertebra``,
                ``databricks+vtb_async``, or ``databricks+vertebra_async``.
            **overrides: Keyword overrides taking precedence over URL-derived values.

        Returns:
            Normalized ``DatabricksConfig`` instance.

        Raises:
            ImproperConfigurationError: If the URL scheme, host, port, or query parameters are invalid.
        """
        raw_scheme, sep, rest = url.partition("://")
        parsed = urlparse(f"{raw_scheme.replace('_', '-')}://{rest}" if sep and "_" in raw_scheme else url)
        scheme = (raw_scheme if sep else parsed.scheme).lower()
        if not sep or scheme not in _ACCEPTED_DATABRICKS_SCHEMES:
            msg = f"Unsupported Databricks URL scheme {raw_scheme or parsed.scheme!r}; expected 'databricks://'"
            raise ImproperConfigurationError(msg)

        hostname = (parsed.hostname or "").strip()
        if not hostname:
            msg = "Databricks URL requires a non-empty host"
            raise ImproperConfigurationError(msg)
        try:
            port = parsed.port
        except ValueError as exc:
            msg = f"Invalid port in Databricks URL: {exc}"
            raise ImproperConfigurationError(msg) from exc

        raw_query_pairs = parse_qsl(parsed.query, keep_blank_values=True)
        forbidden = {key.strip().lower() for key, _ in raw_query_pairs} & _FORBIDDEN_IDENTITY_URL_PARAMS
        if forbidden:
            names = ", ".join(sorted(forbidden))
            msg = (
                f"Databricks URL parameter(s) {names} are not allowed; "
                "pass client_cert_pem and client_key_pem directly on DatabricksConfig"
            )
            raise ImproperConfigurationError(msg)

        query_params = parse_qs(parsed.query, keep_blank_values=False)
        raw_query_params = parse_qs(parsed.query, keep_blank_values=True)
        host_scheme = _parse_url_scheme_param(query_params)
        host_literal = f"[{hostname}]" if ":" in hostname else hostname
        normalized_host = (
            f"{host_scheme}://{host_literal}:{port}" if port is not None else f"{host_scheme}://{host_literal}"
        )

        kwargs: dict[str, Any] = {
            "host": normalized_host,
            "dsn": url,
        }

        if parsed.password is not None:
            kwargs["token"] = unquote(parsed.password)
        elif parsed.username is not None:
            kwargs["token"] = unquote(parsed.username)

        path_parts = [unquote(seg) for seg in parsed.path.split("/") if seg]
        if path_parts:
            kwargs["catalog"] = path_parts[0]
        if len(path_parts) > 1:
            kwargs["schema"] = path_parts[1]

        _apply_url_query_params(kwargs, query_params, raw_query_params)
        kwargs.update(overrides)
        return cls(**kwargs)

    def pool_key(self) -> tuple[Any, ...] | None:
        """Return a deterministic shared-pool fingerprint tuple, or ``None`` when ``token_provider`` is set.

        Raw ``token``, ``client_secret``, ``ca_pem``, and client TLS identity values are hashed
        with SHA-256 so secrets never appear in pool keys or diagnostics.
        """
        if self.token_provider is not None:
            return None
        resolved_host, resolved_path, resolved_token = self._resolve_fields_for_key()
        token_digest = _sha256_str(resolved_token) if resolved_token else ""
        secret_digest = _sha256_str(self.client_secret) if self.client_secret else ""
        ca_digest = hashlib.sha256(self.ca_pem).hexdigest() if self.ca_pem else ""
        tls_identity_fingerprint = self._tls_identity_fingerprint()
        return (
            "databricks",
            resolved_host,
            resolved_path,
            self.warehouse_id or "",
            self.catalog or "",
            self.schema or "",
            self.protocol,
            self.disposition,
            self.wait_timeout_secs,
            self.query_timeout_ms,
            self.auth_type,
            self.client_id or "",
            token_digest,
            secret_digest,
            self.oauth_scope,
            str(self.config_file) if self.config_file is not None else "",
            self.config_profile or "",
            self.cli_provider or "",
            ca_digest,
            self.user_agent or "",
            tls_identity_fingerprint,
            self.tls_profile,
        )

    def effective_host_and_path(self) -> tuple[str, str]:
        """Resolve and validate the workspace base URL and HTTP path.

        Falls back to ``dsn`` when ``host`` is blank, prepends a missing leading ``/`` on
        ``http_path`` (or derives ``/sql/1.0/warehouses/<warehouse_id>`` when only ``warehouse_id``
        is set), and rejects invalid ``wait_timeout_secs`` values (``< 0``, ``1..=4``, or ``> 50``).

        Returns:
            Tuple of ``(normalized_host, normalized_http_path)``.

        Raises:
            ImproperConfigurationError: If host, path, or ``wait_timeout_secs`` is invalid.
        """
        _validate_wait_timeout_secs(self.wait_timeout_secs)

        raw_host = self.host.strip()
        raw_path = self.http_path.strip()
        raw_warehouse_id = (self.warehouse_id or "").strip()

        if not raw_host and self.dsn:
            parsed_dsn = type(self).from_url(self.dsn)
            raw_host = parsed_dsn.host.strip()
            if not raw_path:
                raw_path = parsed_dsn.http_path.strip()
            if not raw_warehouse_id and parsed_dsn.warehouse_id:
                raw_warehouse_id = parsed_dsn.warehouse_id.strip()

        normalized_host = _normalize_host_url(raw_host)
        if (self.client_cert_pem is not None or self.tls_profile == "strict") and urlsplit(
            normalized_host
        ).scheme.lower() != "https":
            msg = "Databricks client TLS identity and tls_profile='strict' require an https:// host"
            raise ImproperConfigurationError(msg)
        normalized_path = _normalize_http_path(raw_path, raw_warehouse_id)
        return normalized_host, normalized_path

    def resolved_protocol(self) -> Literal["rest", "thrift"]:
        """Resolve the effective Databricks wire protocol (``"rest"`` or ``"thrift"``)."""
        if self.protocol == "rest":
            return "rest"
        if self.protocol == "thrift":
            return "thrift"
        raw_path = self.http_path.strip()
        raw_warehouse_id = (self.warehouse_id or "").strip()
        if not raw_path and self.dsn:
            parsed_dsn = type(self).from_url(self.dsn)
            raw_path = parsed_dsn.http_path.strip()
            if not raw_warehouse_id and parsed_dsn.warehouse_id:
                raw_warehouse_id = parsed_dsn.warehouse_id.strip()
        path = _normalize_path_prefix(raw_path) if raw_path else ""
        if path:
            segments = [seg for seg in path.split("/") if seg]
            if (
                len(segments) == 4
                and segments[0] == "sql"
                and segments[1] == "1.0"
                and segments[2] in {"endpoints", "warehouses"}
            ):
                return "rest"
            if len(segments) == 5 and segments[0] == "sql" and segments[1] == "protocolv1" and segments[2] == "o":
                return "rest" if raw_warehouse_id else "thrift"
            return "thrift"
        return "rest"

    def _resolve_fields_for_key(self) -> tuple[str, str, str | None]:
        """Resolve normalized host, path, and effective token for ``pool_key()`` without leaking secrets."""
        raw_host = self.host.strip()
        raw_path = self.http_path.strip()
        raw_warehouse_id = (self.warehouse_id or "").strip()
        effective_token = self.token
        if self.dsn and (not raw_host or not raw_path or effective_token is None):
            parsed_dsn = type(self).from_url(self.dsn)
            if not raw_host:
                raw_host = parsed_dsn.host.strip()
            if not raw_path:
                raw_path = parsed_dsn.http_path.strip()
            if not raw_warehouse_id and parsed_dsn.warehouse_id:
                raw_warehouse_id = parsed_dsn.warehouse_id.strip()
            if effective_token is None:
                effective_token = parsed_dsn.token
        host = _normalize_host_url(raw_host) if raw_host else ""
        if raw_path:
            path = _normalize_path_prefix(raw_path)
        elif raw_warehouse_id:
            path = f"/sql/1.0/warehouses/{raw_warehouse_id}"
        else:
            path = ""
        return host, path, effective_token

    def _resolve_effective_host_for_tls_check(self) -> str | None:
        """Resolve normalized effective workspace host when ``host`` or ``dsn`` is configured."""
        raw_host = self.host.strip()
        if not raw_host and self.dsn:
            raw_host = type(self).from_url(self.dsn).host.strip()
        if not raw_host:
            return None
        return _normalize_host_url(raw_host)

    def _tls_identity_fingerprint(self) -> str | None:
        """Return a length-prefixed SHA-256 hex digest of ``(client_cert_pem, client_key_pem)``, or ``None``."""
        if self.client_cert_pem is None or self.client_key_pem is None:
            return None
        cert_bytes = _normalize_identity_pem_bytes(self.client_cert_pem, "client_cert_pem")
        key_bytes = _normalize_identity_pem_bytes(self.client_key_pem, "client_key_pem")
        hasher = hashlib.sha256()
        hasher.update(len(cert_bytes).to_bytes(8, "big"))
        hasher.update(cert_bytes)
        hasher.update(len(key_bytes).to_bytes(8, "big"))
        hasher.update(key_bytes)
        return hasher.hexdigest()


_FORBIDDEN_IDENTITY_URL_PARAMS: Final[frozenset[str]] = frozenset({"client_cert_pem", "client_key_pem"})


_ACCEPTED_DATABRICKS_SCHEMES: Final[frozenset[str]] = frozenset(
    {
        "databricks",
        "databricks+vtb",
        "databricks+vertebra",
        "databricks+vtb_async",
        "databricks+vertebra_async",
    }
)
_VALID_PROTOCOLS: Final[frozenset[str]] = frozenset({"auto", "rest", "thrift"})
_VALID_DISPOSITIONS: Final[frozenset[str]] = frozenset({"external_links", "inline"})
_VALID_AUTH_TYPES: Final[frozenset[str]] = frozenset(
    {"auto", "pat", "oauth-m2m", "env", "config-file", "cli", "callback"}
)
_VALID_CLI_PROVIDERS: Final[frozenset[str]] = frozenset({"databricks", "az", "gcloud"})


def _sha256_str(value: str) -> str:
    """Return the lowercase SHA-256 hex digest of ``value``."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _normalize_identity_pem_bytes(value: Any, field_name: str) -> bytes:
    """Validate a non-empty ``bytes | str`` PEM component and return raw UTF-8 bytes."""
    if isinstance(value, str):
        raw = value.encode("utf-8")
    elif isinstance(value, bytes):
        raw = value
    else:
        msg = f"Databricks {field_name} must be bytes or str, got {type(value).__name__}"
        raise ImproperConfigurationError(msg)
    if not raw.strip() or b"\x00" in raw:
        msg = f"Databricks {field_name} must be non-empty and free of NUL bytes"
        raise ImproperConfigurationError(msg)
    return raw


def _parse_url_scheme_param(query_params: dict[str, list[str]]) -> str:
    """Parse and validate the optional ``scheme`` query parameter (``http`` or ``https``)."""
    if "scheme" not in query_params:
        return "https"
    raw = query_params["scheme"][-1].strip().lower()
    if raw not in {"http", "https"}:
        msg = f"Unsupported Databricks URL scheme parameter {raw!r}; expected 'http' or 'https'"
        raise ImproperConfigurationError(msg)
    return raw


def _parse_int_query_param(query_params: dict[str, list[str]], key: str) -> int:
    """Parse an integer query parameter, raising ``ImproperConfigurationError`` on malformed input."""
    raw = query_params[key][-1].strip()
    try:
        return int(raw)
    except ValueError as exc:
        msg = f"Invalid integer value for Databricks URL parameter {key!r}: {raw!r}"
        raise ImproperConfigurationError(msg) from exc


def _apply_url_query_params(
    kwargs: dict[str, Any],
    query_params: dict[str, list[str]],
    raw_query_params: dict[str, list[str]],
) -> None:
    """Populate ``DatabricksConfig`` kwargs from parsed URL query parameters."""
    if "http_path" in query_params:
        kwargs["http_path"] = _normalize_path_prefix(query_params["http_path"][-1])
    if "warehouse_id" in query_params:
        kwargs["warehouse_id"] = query_params["warehouse_id"][-1].strip()
    if "catalog" in query_params:
        kwargs["catalog"] = query_params["catalog"][-1].strip()
    if "schema" in query_params:
        kwargs["schema"] = query_params["schema"][-1].strip()
    if "protocol" in query_params:
        proto = query_params["protocol"][-1].strip().lower()
        if proto not in _VALID_PROTOCOLS:
            msg = f"Unsupported Databricks protocol {proto!r}; expected 'auto', 'rest', or 'thrift'"
            raise ImproperConfigurationError(msg)
        kwargs["protocol"] = proto
    if "disposition" in query_params:
        disp = query_params["disposition"][-1].strip().lower()
        if disp not in _VALID_DISPOSITIONS:
            msg = f"Unsupported Databricks disposition {disp!r}; expected 'external_links' or 'inline'"
            raise ImproperConfigurationError(msg)
        kwargs["disposition"] = disp
    if "wait_timeout_secs" in query_params:
        kwargs["wait_timeout_secs"] = _parse_int_query_param(query_params, "wait_timeout_secs")
    if "query_timeout_ms" in query_params:
        kwargs["query_timeout_ms"] = _parse_int_query_param(query_params, "query_timeout_ms")
    if "auth_type" in query_params:
        auth_type = query_params["auth_type"][-1].strip().lower()
        if auth_type not in _VALID_AUTH_TYPES:
            msg = f"Unsupported Databricks auth_type {auth_type!r}"
            raise ImproperConfigurationError(msg)
        kwargs["auth_type"] = auth_type
    if "cli_provider" in query_params:
        cli_provider = query_params["cli_provider"][-1].strip().lower()
        if cli_provider not in _VALID_CLI_PROVIDERS:
            msg = f"Unsupported Databricks cli_provider {cli_provider!r}; expected 'databricks', 'az', or 'gcloud'"
            raise ImproperConfigurationError(msg)
        kwargs["cli_provider"] = cli_provider
    if "config_profile" in query_params:
        kwargs["config_profile"] = query_params["config_profile"][-1].strip()
    if "tls_profile" in raw_query_params:
        kwargs["tls_profile"] = normalize_tls_profile(raw_query_params["tls_profile"][-1])


def _validate_wait_timeout_secs(wait_timeout_secs: int) -> None:
    """Validate Databricks Statement Execution API ``wait_timeout`` bounds (``0`` or ``5..=50``)."""
    if isinstance(wait_timeout_secs, bool) or wait_timeout_secs < 0:
        msg = f"wait_timeout_secs must be 0 or between 5 and 50, got {wait_timeout_secs!r}"
        raise ImproperConfigurationError(msg)
    if (1 <= wait_timeout_secs <= 4) or wait_timeout_secs > 50:
        msg = f"wait_timeout_secs must be 0 or between 5 and 50, got {wait_timeout_secs}"
        raise ImproperConfigurationError(msg)


def _normalize_host_url(raw_host: str) -> str:
    """Normalize and validate a Databricks workspace hostname or base URL."""
    if "\r" in raw_host or "\n" in raw_host or "\x00" in raw_host:
        msg = "Databricks host must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw_host.strip().rstrip("/")
    if not cleaned:
        msg = "DatabricksConfig requires a non-empty host or dsn"
        raise ImproperConfigurationError(msg)
    if "://" not in cleaned:
        cleaned = f"https://{cleaned}"
    parsed = urlsplit(cleaned)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        msg = f"Invalid Databricks host {raw_host!r}"
        raise ImproperConfigurationError(msg)
    return cleaned


def _normalize_path_prefix(raw_path: str) -> str:
    """Ensure a non-empty HTTP path starts with ``/`` and has no trailing slash."""
    if "\r" in raw_path or "\n" in raw_path or "\x00" in raw_path:
        msg = "Databricks http_path must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw_path.strip()
    if not cleaned:
        return ""
    if not cleaned.startswith("/"):
        cleaned = f"/{cleaned}"
    return cleaned.rstrip("/")


def _normalize_http_path(raw_path: str, warehouse_id: str) -> str:
    """Resolve and normalize the effective Databricks HTTP path from ``http_path`` or ``warehouse_id``."""
    if raw_path:
        normalized = _normalize_path_prefix(raw_path)
        if not normalized:
            msg = "Databricks http_path must not be empty"
            raise ImproperConfigurationError(msg)
        return normalized
    if warehouse_id:
        if "\r" in warehouse_id or "\n" in warehouse_id or "\x00" in warehouse_id or "/" in warehouse_id:
            msg = f"Invalid Databricks warehouse_id {warehouse_id!r}"
            raise ImproperConfigurationError(msg)
        return f"/sql/1.0/warehouses/{warehouse_id}"
    msg = "DatabricksConfig requires a non-empty http_path or warehouse_id"
    raise ImproperConfigurationError(msg)
