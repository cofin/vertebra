"""Bearer token resolution and refresh caching for Databricks SQL drivers."""

from __future__ import annotations

import base64
import configparser
import inspect
import math
import os
import ssl
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal
from urllib.parse import urlencode, urlsplit

import msgspec

from vertebra._vertebra import OperationalError
from vertebra.db.adapters.databricks._cli import (
    DEFAULT_CLI_FALLBACK_TTL_SECONDS,
    DEFAULT_CLI_TIMEOUT_SECONDS,
    DatabricksCliProvider,
    _validate_bearer_token,
    _validate_positive_timeout,
    cli_argv,
    parse_cli_output,
    run_cli_token_command,
)
from vertebra.db.driver._auth_http import is_loopback_host
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from http.client import HTTPMessage
    from typing import IO

__all__ = (
    "DEFAULT_EXPIRY_MARGIN_SECONDS",
    "DEFAULT_OAUTH_SCOPE",
    "DEFAULT_OAUTH_TIMEOUT_SECONDS",
    "DatabricksAuthType",
    "DatabricksTokenProvider",
)

DEFAULT_OAUTH_SCOPE: Final[str] = "all-apis"
DEFAULT_OAUTH_TIMEOUT_SECONDS: Final[float] = 10.0
DEFAULT_EXPIRY_MARGIN_SECONDS: Final[float] = 60.0

type DatabricksAuthType = Literal["auto", "pat", "oauth-m2m", "env", "config-file", "cli", "callback"]


class DatabricksTokenProvider:
    """Thread-safe Databricks bearer token provider with OAuth M2M and CLI caching.

    Resolves credentials from a user callback, personal access token (PAT), OAuth 2.0
    client credentials (``/oidc/v1/token``), environment variables, a ``.databrickscfg``
    INI file, or an explicit CLI provider. Ambient CLIs never execute unless ``cli_provider``
    is explicitly provided or ``auth_type == "cli"``.
    """

    __slots__ = (
        "_auth_mode",
        "_ca_pem",
        "_cached_expires_at",
        "_cached_token",
        "_callback",
        "_callback_mode",
        "_cli_provider",
        "_cli_timeout_s",
        "_client_id",
        "_client_secret",
        "_expiry_margin_s",
        "_host",
        "_lock",
        "_oauth_scope",
        "_oauth_timeout_s",
        "_static_token",
    )

    def __init__(
        self,
        *,
        host: str,
        auth_type: DatabricksAuthType = "auto",
        token: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        oauth_scope: str = DEFAULT_OAUTH_SCOPE,
        config_file: str | Path | None = None,
        config_profile: str | None = None,
        cli_provider: DatabricksCliProvider | None = None,
        cli_timeout_s: float = DEFAULT_CLI_TIMEOUT_SECONDS,
        oauth_timeout_s: float = DEFAULT_OAUTH_TIMEOUT_SECONDS,
        expiry_margin_s: float = DEFAULT_EXPIRY_MARGIN_SECONDS,
        token_callback: Callable[..., str] | None = None,
        ca_pem: bytes | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        """Initialize and resolve the Databricks authentication strategy.

        Args:
            host: Databricks workspace host or base URL.
            auth_type: Explicit authentication source or ``"auto"`` precedence chain.
            token: Optional explicit personal access token.
            client_id: Optional OAuth 2.0 service principal client ID.
            client_secret: Optional OAuth 2.0 service principal client secret.
            oauth_scope: OAuth scope requested from ``/oidc/v1/token``.
            config_file: Optional path to a ``.databrickscfg`` INI file.
            config_profile: Optional INI profile name (defaults to ``"DEFAULT"``).
            cli_provider: Optional explicit CLI provider (``"databricks"``, ``"az"``, or ``"gcloud"``).
            cli_timeout_s: Positive subprocess timeout in seconds for CLI commands.
            oauth_timeout_s: Positive HTTP timeout in seconds for OAuth token exchange.
            expiry_margin_s: Non-negative pre-expiry refresh window in seconds.
            token_callback: Optional 0-arg or 1-arg (``force_refresh``) token callback.
            ca_pem: Optional PEM root CA bytes for OAuth HTTPS verification.
            environ: Optional environment mapping overriding ``os.environ``.

        Raises:
            ImproperConfigurationError: If parameters are invalid or no credentials resolve.
        """
        self._host: str = _normalize_workspace_host(host)
        self._cli_timeout_s: float = _validate_positive_timeout(cli_timeout_s, field_name="cli_timeout_s")
        self._oauth_timeout_s: float = _validate_positive_timeout(oauth_timeout_s, field_name="oauth_timeout_s")
        self._expiry_margin_s: float = _validate_non_negative_margin(expiry_margin_s)
        self._oauth_scope: str = _validate_non_empty_field(oauth_scope, field_name="oauth_scope")
        self._ca_pem: bytes | None = ca_pem
        self._lock: threading.Lock = threading.Lock()
        self._cached_token: str | None = None
        self._cached_expires_at: float = 0.0
        self._auth_mode: Literal["pat", "oauth", "cli", "callback"] = "pat"
        self._static_token: str | None = None
        self._client_id: str | None = None
        self._client_secret: str | None = None
        self._cli_provider: DatabricksCliProvider | None = None
        self._callback: Callable[..., str] | None = None
        self._callback_mode: Literal["zero", "pos", "kw"] = "zero"

        validated_token = _validate_bearer_token(token, label="Databricks token") if token is not None else None
        validated_client_id = (
            _validate_non_empty_field(client_id, field_name="client_id") if client_id is not None else None
        )
        validated_client_secret = (
            _validate_non_empty_field(client_secret, field_name="client_secret") if client_secret is not None else None
        )
        if (validated_client_id is None) != (validated_client_secret is None):
            msg = "Databricks OAuth client authentication requires both client_id and client_secret"
            raise ImproperConfigurationError(msg)

        env = environ if environ is not None else os.environ
        self._resolve_strategy(
            auth_type=auth_type,
            token=validated_token,
            client_id=validated_client_id,
            client_secret=validated_client_secret,
            config_file=config_file,
            config_profile=config_profile,
            cli_provider=cli_provider,
            token_callback=token_callback,
            env=env,
            environ_injected=(environ is not None),
        )

    def __repr__(self) -> str:
        """Return a redacted representation omitting tokens and OAuth client secrets."""
        return (
            f"DatabricksTokenProvider(host={self._host!r}, mode={self._auth_mode!r}, "
            f"cli_provider={self._cli_provider!r}, is_static={self.is_static()!r})"
        )

    def is_static(self) -> bool:
        """Return ``True`` only when credentials resolved to a static personal access token."""
        return self._auth_mode == "pat"

    def clear_cache(self) -> None:
        """Discard any cached OAuth or CLI token snapshot."""
        with self._lock:
            self._cached_token = None
            self._cached_expires_at = 0.0

    def get_token(self, *, force_refresh: bool = False) -> str:
        """Return a valid Databricks bearer token, refreshing when expired or forced.

        Args:
            force_refresh: When ``True``, bypass any cached OAuth or CLI token and fetch a new one.

        Returns:
            Validated bearer token string.
        """
        if self._auth_mode == "pat":
            if self._static_token is None:
                msg = "Databricks static token is not configured"
                raise ImproperConfigurationError(msg)
            return self._static_token

        if self._auth_mode == "callback":
            return self._invoke_callback(force_refresh)

        with self._lock:
            now = time.time()
            if (
                not force_refresh
                and self._cached_token is not None
                and now + self._expiry_margin_s < self._cached_expires_at
            ):
                return self._cached_token

            if self._auth_mode == "oauth":
                token, expires_at = self._fetch_oauth_token(now)
            else:
                token, expires_at = self._fetch_cli_token(now)

            self._cached_token = token
            self._cached_expires_at = expires_at
            return token

    def make_callback(self) -> Callable[[bool], str]:
        """Return a ``(force_refresh: bool) -> str`` callback for the native Rust client."""

        def _refresh_callback(force_refresh: bool = False) -> str:
            return self.get_token(force_refresh=force_refresh)

        return _refresh_callback

    def _resolve_strategy(
        self,
        *,
        auth_type: DatabricksAuthType,
        token: str | None,
        client_id: str | None,
        client_secret: str | None,
        config_file: str | Path | None,
        config_profile: str | None,
        cli_provider: DatabricksCliProvider | None,
        token_callback: Callable[..., str] | None,
        env: Mapping[str, str],
        environ_injected: bool,
    ) -> None:
        """Select and bind the active credential source according to ``auth_type``."""
        if auth_type == "callback":
            self._bind_callback(token_callback)
            return
        if auth_type == "pat":
            if token is None:
                msg = "auth_type='pat' requires a non-empty token"
                raise ImproperConfigurationError(msg)
            self._bind_pat(token)
            return
        if auth_type == "oauth-m2m":
            self._resolve_explicit_oauth(
                client_id=client_id,
                client_secret=client_secret,
                config_file=config_file,
                config_profile=config_profile,
                env=env,
                environ_injected=environ_injected,
            )
            return
        if auth_type == "env":
            if not self._try_bind_env(env):
                msg = "auth_type='env' requires DATABRICKS_TOKEN or DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET"
                raise ImproperConfigurationError(msg)
            return
        if auth_type == "config-file":
            if not self._try_bind_config_file(
                config_file=config_file,
                config_profile=config_profile,
                env=env,
                environ_injected=environ_injected,
                strict=True,
            ):
                msg = "No Databricks credentials found in the requested config file profile"
                raise ImproperConfigurationError(msg)
            return
        if auth_type == "cli":
            self._bind_cli(cli_provider if cli_provider is not None else "databricks")
            return
        self._resolve_auto(
            token=token,
            client_id=client_id,
            client_secret=client_secret,
            config_file=config_file,
            config_profile=config_profile,
            cli_provider=cli_provider,
            token_callback=token_callback,
            env=env,
            environ_injected=environ_injected,
        )

    def _resolve_auto(
        self,
        *,
        token: str | None,
        client_id: str | None,
        client_secret: str | None,
        config_file: str | Path | None,
        config_profile: str | None,
        cli_provider: DatabricksCliProvider | None,
        token_callback: Callable[..., str] | None,
        env: Mapping[str, str],
        environ_injected: bool,
    ) -> None:
        """Resolve credentials using the six-stage ``auto`` precedence chain."""
        if token_callback is not None:
            self._bind_callback(token_callback)
            return
        if token is not None:
            self._bind_pat(token)
            return
        if client_id is not None and client_secret is not None:
            self._bind_oauth(client_id, client_secret)
            return
        if self._try_bind_env(env):
            return
        if self._try_bind_config_file(
            config_file=config_file,
            config_profile=config_profile,
            env=env,
            environ_injected=environ_injected,
            strict=False,
        ):
            return
        if cli_provider is not None:
            self._bind_cli(cli_provider)
            return
        msg = (
            "No Databricks authentication credentials found; provide token_callback, token, "
            "client_id/client_secret, DATABRICKS_TOKEN, a .databrickscfg profile, or cli_provider"
        )
        raise ImproperConfigurationError(msg)

    def _resolve_explicit_oauth(
        self,
        *,
        client_id: str | None,
        client_secret: str | None,
        config_file: str | Path | None,
        config_profile: str | None,
        env: Mapping[str, str],
        environ_injected: bool,
    ) -> None:
        """Resolve OAuth M2M client credentials from explicit args, environment, or config file."""
        if client_id is not None and client_secret is not None:
            self._bind_oauth(client_id, client_secret)
            return
        env_pair = _extract_env_oauth_credentials(env)
        if env_pair is not None:
            self._bind_oauth(*env_pair)
            return
        section = _read_config_profile(
            config_file=config_file,
            config_profile=config_profile,
            env=env,
            environ_injected=environ_injected,
            strict=False,
        )
        if section is not None:
            cfg_pair = _extract_section_oauth_credentials(section)
            if cfg_pair is not None:
                self._bind_oauth(*cfg_pair)
                return
        msg = "auth_type='oauth-m2m' requires client_id and client_secret"
        raise ImproperConfigurationError(msg)

    def _bind_callback(self, token_callback: Callable[..., str] | None) -> None:
        """Validate and bind a 0-arg or 1-arg user token callback."""
        if token_callback is None or not callable(token_callback):
            msg = "Databricks callback auth requires a callable token_callback"
            raise ImproperConfigurationError(msg)
        self._callback = token_callback
        self._callback_mode = _detect_callback_mode(token_callback)
        self._auth_mode = "callback"

    def _bind_pat(self, token: str) -> None:
        """Bind a validated static personal access token."""
        self._static_token = token
        self._auth_mode = "pat"

    def _bind_oauth(self, client_id: str, client_secret: str) -> None:
        """Bind OAuth 2.0 client credentials and verify endpoint transport constraints."""
        parsed = urlsplit(self._host)
        if parsed.scheme.lower() == "http" and not is_loopback_host(parsed.hostname or ""):
            msg = "Databricks OAuth token exchange requires HTTPS unless targeting a local loopback host"
            raise ImproperConfigurationError(msg)
        self._client_id = client_id
        self._client_secret = client_secret
        self._auth_mode = "oauth"

    def _bind_cli(self, provider: DatabricksCliProvider) -> None:
        """Bind an explicit CLI token provider."""
        self._cli_provider = provider
        self._auth_mode = "cli"

    def _try_bind_env(self, env: Mapping[str, str]) -> bool:
        """Attempt to bind PAT or OAuth credentials from ``env``."""
        if "DATABRICKS_TOKEN" in env:
            env_token = _validate_bearer_token(env["DATABRICKS_TOKEN"], label="DATABRICKS_TOKEN")
            self._bind_pat(env_token)
            return True
        env_pair = _extract_env_oauth_credentials(env)
        if env_pair is not None:
            self._bind_oauth(*env_pair)
            return True
        return False

    def _try_bind_config_file(
        self,
        *,
        config_file: str | Path | None,
        config_profile: str | None,
        env: Mapping[str, str],
        environ_injected: bool,
        strict: bool,
    ) -> bool:
        """Attempt to bind PAT or OAuth credentials from a ``.databrickscfg`` INI profile."""
        section = _read_config_profile(
            config_file=config_file,
            config_profile=config_profile,
            env=env,
            environ_injected=environ_injected,
            strict=strict,
        )
        if section is None:
            return False
        if "token" in section:
            cfg_token = _validate_bearer_token(section["token"], label="Databricks config file token")
            self._bind_pat(cfg_token)
            return True
        cfg_pair = _extract_section_oauth_credentials(section)
        if cfg_pair is not None:
            self._bind_oauth(*cfg_pair)
            return True
        return False

    def _invoke_callback(self, force_refresh: bool) -> str:
        """Invoke the configured user callback and validate the returned bearer token."""
        callback = self._callback
        if callback is None:
            msg = "Databricks token callback is not configured"
            raise ImproperConfigurationError(msg)
        if self._callback_mode == "zero":
            raw = callback()
        elif self._callback_mode == "kw":
            raw = callback(force_refresh=force_refresh)
        else:
            raw = callback(force_refresh)
        return _validate_bearer_token(raw, label="Databricks token_callback result")

    def _fetch_oauth_token(self, now: float) -> tuple[str, float]:
        """Exchange OAuth client credentials at ``{host}/oidc/v1/token`` for a bearer token."""
        if self._client_id is None or self._client_secret is None:
            msg = "Databricks OAuth client credentials are not configured"
            raise ImproperConfigurationError(msg)
        url = f"{self._host}/oidc/v1/token"
        basic_raw = f"{self._client_id}:{self._client_secret}".encode()
        basic_header = f"Basic {base64.b64encode(basic_raw).decode('ascii')}"
        body = urlencode({"grant_type": "client_credentials", "scope": self._oauth_scope}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Authorization": basic_header,
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
            method="POST",
        )
        raw_bytes = _send_oauth_request(
            req,
            timeout_s=self._oauth_timeout_s,
            ca_pem=self._ca_pem,
            bypass_proxy=is_loopback_host(urlsplit(url).hostname or ""),
        )
        return _parse_oauth_response(raw_bytes, now=now)

    def _fetch_cli_token(self, now: float) -> tuple[str, float]:
        """Execute the configured CLI provider and compute the token expiration epoch."""
        provider = self._cli_provider
        if provider is None:
            msg = "Databricks CLI provider is not configured"
            raise ImproperConfigurationError(msg)
        argv = cli_argv(provider, self._host)
        stdout = run_cli_token_command(argv, timeout_s=self._cli_timeout_s)
        cli_token = parse_cli_output(provider, stdout)
        expires_at = (
            cli_token.expires_at if cli_token.expires_at is not None else now + DEFAULT_CLI_FALLBACK_TTL_SECONDS
        )
        return cli_token.token, expires_at


_MAX_OAUTH_RESPONSE_BYTES: Final[int] = 1024 * 1024
_NO_DEFAULT_SECTION: Final[str] = "__vertebra_no_default__"


class _RefuseOAuthRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Redirect handler that refuses HTTP redirects on OAuth token requests."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: HTTPMessage,
        newurl: str,
    ) -> urllib.request.Request | None:
        """Reject any redirect so HTTP Basic credentials never reach a second host."""
        fp.close()
        err = f"Databricks OAuth token endpoint answered with HTTP {code} redirect; redirects are not permitted"
        raise OperationalError(err)


def _normalize_workspace_host(host: str) -> str:
    """Validate and normalize a Databricks workspace hostname or base URL."""
    if "\r" in host or "\n" in host or "\x00" in host:
        msg = "Databricks host must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = host.strip().rstrip("/")
    if not cleaned:
        msg = "Databricks host must be a non-empty hostname or URL"
        raise ImproperConfigurationError(msg)
    if "://" not in cleaned:
        cleaned = f"https://{cleaned}"
    parsed = urlsplit(cleaned)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        msg = f"Invalid Databricks host {host!r}: expected a valid hostname or http(s) URL"
        raise ImproperConfigurationError(msg)
    return cleaned


def _validate_non_negative_margin(value: float) -> float:
    """Validate that ``expiry_margin_s`` is finite and non-negative."""
    if isinstance(value, bool) or not math.isfinite(value) or value < 0:
        msg = f"expiry_margin_s must be a finite non-negative number, got {value!r}"
        raise ImproperConfigurationError(msg)
    return float(value)


def _validate_non_empty_field(raw: str, *, field_name: str) -> str:
    """Validate that a non-token string setting is non-empty and free of control characters."""
    if "\r" in raw or "\n" in raw or "\x00" in raw:
        msg = f"{field_name} must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw.strip()
    if not cleaned:
        msg = f"{field_name} must not be empty or whitespace-only"
        raise ImproperConfigurationError(msg)
    return cleaned


def _detect_callback_mode(callback: Callable[..., str]) -> Literal["zero", "pos", "kw"]:
    """Inspect ``callback`` signature once to determine 0-arg vs 1-arg ``force_refresh`` dispatch."""
    sig = inspect.signature(callback)
    params = list(sig.parameters.values())
    if not params:
        return "zero"
    for param in params:
        if param.kind in {
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.VAR_POSITIONAL,
        }:
            return "pos"
    force_param = sig.parameters.get("force_refresh")
    if force_param is not None and force_param.kind == inspect.Parameter.KEYWORD_ONLY:
        return "kw"
    msg = "Databricks token_callback must accept either 0 arguments or 1 force_refresh argument"
    raise ImproperConfigurationError(msg)


def _extract_env_oauth_credentials(env: Mapping[str, str]) -> tuple[str, str] | None:
    """Extract and validate ``DATABRICKS_CLIENT_ID`` and ``DATABRICKS_CLIENT_SECRET`` from ``env``."""
    has_id = "DATABRICKS_CLIENT_ID" in env
    has_secret = "DATABRICKS_CLIENT_SECRET" in env
    if not has_id and not has_secret:
        return None
    if not has_id or not has_secret:
        msg = "Both DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET must be set for OAuth M2M"
        raise ImproperConfigurationError(msg)
    client_id = _validate_non_empty_field(env["DATABRICKS_CLIENT_ID"], field_name="DATABRICKS_CLIENT_ID")
    client_secret = _validate_non_empty_field(env["DATABRICKS_CLIENT_SECRET"], field_name="DATABRICKS_CLIENT_SECRET")
    return client_id, client_secret


def _extract_section_oauth_credentials(section: Mapping[str, str]) -> tuple[str, str] | None:
    """Extract and validate ``client_id`` and ``client_secret`` from a config file profile."""
    has_id = "client_id" in section
    has_secret = "client_secret" in section
    if not has_id and not has_secret:
        return None
    if not has_id or not has_secret:
        msg = "Databricks config file profile must set both client_id and client_secret"
        raise ImproperConfigurationError(msg)
    client_id = _validate_non_empty_field(section["client_id"], field_name="client_id")
    client_secret = _validate_non_empty_field(section["client_secret"], field_name="client_secret")
    return client_id, client_secret


def _resolve_config_file_path(
    *,
    config_file: str | Path | None,
    env: Mapping[str, str],
    environ_injected: bool,
) -> Path | None:
    """Determine the ``.databrickscfg`` path without leaking host files into isolated test environments."""
    if config_file is not None:
        return Path(config_file).expanduser()
    env_file = (env.get("DATABRICKS_CONFIG_FILE") or "").strip()
    if env_file:
        return Path(env_file).expanduser()
    if not environ_injected:
        return Path("~/.databrickscfg").expanduser()
    env_home = (env.get("HOME") or "").strip()
    if env_home:
        return Path(env_home) / ".databrickscfg"
    return None


def _read_config_profile(
    *,
    config_file: str | Path | None,
    config_profile: str | None,
    env: Mapping[str, str],
    environ_injected: bool,
    strict: bool,
) -> dict[str, str] | None:
    """Read key-value entries for a profile section from a ``.databrickscfg`` INI file."""
    path = _resolve_config_file_path(
        config_file=config_file,
        env=env,
        environ_injected=environ_injected,
    )
    if path is None or not path.is_file():
        if strict:
            msg = f"Databricks configuration file not found: {path}"
            raise ImproperConfigurationError(msg)
        return None
    profile = (config_profile or env.get("DATABRICKS_CONFIG_PROFILE") or "DEFAULT").strip() or "DEFAULT"
    parser = configparser.RawConfigParser(default_section=_NO_DEFAULT_SECTION)
    try:
        content = path.read_text(encoding="utf-8")
        parser.read_string(content, source=str(path))
    except (OSError, configparser.Error) as exc:
        msg = f"Failed to parse Databricks configuration file {str(path)!r}"
        raise ImproperConfigurationError(msg) from exc
    if not parser.has_section(profile):
        if strict:
            msg = f"Databricks configuration profile {profile!r} not found in {str(path)!r}"
            raise ImproperConfigurationError(msg)
        return None
    return {k.strip().lower(): v for k, v in parser.items(profile)}


def _build_ssl_context(ca_pem: bytes) -> ssl.SSLContext:
    """Create a default TLS context trusting ``ca_pem`` root certificates."""
    try:
        pem_text = ca_pem.decode("utf-8")
        return ssl.create_default_context(cadata=pem_text)
    except (UnicodeDecodeError, ssl.SSLError, ValueError) as exc:
        msg = "Invalid Databricks ca_pem certificate bundle"
        raise ImproperConfigurationError(msg) from exc


def _send_oauth_request(
    req: urllib.request.Request,
    *,
    timeout_s: float,
    ca_pem: bytes | None,
    bypass_proxy: bool,
) -> bytes:
    """Send the OAuth token POST request with redirect refusal, optional custom CA, and a 1 MiB cap."""
    handlers: list[urllib.request.BaseHandler] = [_RefuseOAuthRedirectHandler()]
    if bypass_proxy:
        handlers.append(urllib.request.ProxyHandler({}))
    if ca_pem is not None:
        handlers.append(urllib.request.HTTPSHandler(context=_build_ssl_context(ca_pem)))
    opener = urllib.request.build_opener(*handlers)
    try:
        with opener.open(req, timeout=timeout_s) as resp:
            raw_bytes = bytes(resp.read(_MAX_OAUTH_RESPONSE_BYTES + 1))
    except urllib.error.HTTPError as exc:
        msg = f"Databricks OAuth token endpoint returned HTTP {exc.code}"
        raise OperationalError(msg) from exc
    except (urllib.error.URLError, OSError) as exc:
        msg = f"Databricks OAuth token request failed: {type(exc).__name__}"
        raise OperationalError(msg) from exc
    if len(raw_bytes) > _MAX_OAUTH_RESPONSE_BYTES:
        msg = f"Databricks OAuth token response exceeded {_MAX_OAUTH_RESPONSE_BYTES} bytes"
        raise OperationalError(msg)
    return raw_bytes


def _parse_oauth_response(raw_bytes: bytes, *, now: float) -> tuple[str, float]:
    """Parse ``access_token`` and ``expires_in`` from a Databricks OAuth token JSON response."""
    try:
        decoded = decode_json(raw_bytes)
    except (msgspec.DecodeError, ValueError, TypeError) as exc:
        msg = "Malformed JSON from Databricks OAuth token endpoint"
        raise OperationalError(msg) from exc
    if not isinstance(decoded, Mapping):
        msg = "Databricks OAuth token response must be a JSON object"
        raise OperationalError(msg)
    token = _validate_bearer_token(decoded.get("access_token"), label="Databricks OAuth access_token")
    raw_expires_in = decoded.get("expires_in")
    ttl = DEFAULT_CLI_FALLBACK_TTL_SECONDS if raw_expires_in is None else _parse_expires_in(raw_expires_in)
    return token, now + ttl


def _parse_expires_in(raw: Any) -> float:
    """Parse a positive finite ``expires_in`` TTL in seconds."""
    if isinstance(raw, bool):
        msg = "Databricks OAuth response field 'expires_in' must be numeric"
        raise OperationalError(msg)
    if isinstance(raw, int | float):
        ttl = float(raw)
    elif isinstance(raw, str):
        try:
            ttl = float(raw.strip())
        except ValueError as exc:
            msg = "Databricks OAuth response field 'expires_in' must be numeric"
            raise OperationalError(msg) from exc
    else:
        msg = "Databricks OAuth response field 'expires_in' must be numeric"
        raise OperationalError(msg)
    if not math.isfinite(ttl) or ttl <= 0:
        msg = "Databricks OAuth response field 'expires_in' must be finite and positive"
        raise OperationalError(msg)
    return ttl
