"""Microsoft Azure Entra ID database token providers and zero-sidecar TLS dialers."""

import inspect
import math
import os
import re
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from typing import Any, Final
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

import msgspec

from vertebra._vertebra import AzureEntraDialer
from vertebra.db.cloud._common import (
    DatabaseTokenProvider,
    TokenSnapshot,
    _AsyncTokenDialerMixin,
    _BaseTokenDialerMixin,
    _parse_iso8601_timestamp,
    _read_credential_response,
    _read_secret_token_file,
    _reject_awaitable,
    _require_https_unless_loopback,
    _resolve_snapshot_async,
    _resolve_snapshot_sync,
    _should_bypass_proxy,
    _SyncTokenDialerMixin,
    _TokenCacheSlot,
    _validate_http_url,
    build_verify_full_tls_context,
    format_dialer_url_host,
    validate_dialer_non_empty,
    validate_dialer_port,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import run_sync
from vertebra.utils.serializers import decode_json

__all__ = (
    "AsyncAzureEntraDialer",
    "AzureEntraTokenProvider",
    "SyncAzureEntraDialer",
)

_DEFAULT_ENTRA_AUTHORITY_HOST: Final[str] = "https://login.microsoftonline.com"
_DEFAULT_ENTRA_IMDS_ENDPOINT: Final[str] = "http://169.254.169.254/metadata/identity/oauth2/token"
_DEFAULT_ENTRA_API_VERSION: Final[str] = "2019-08-01"
_DEFAULT_ENTRA_HTTP_TIMEOUT_SECONDS: Final[float] = 10.0
_DEFAULT_ENTRA_FALLBACK_TTL_SECONDS: Final[float] = 3600.0
_JWT_BEARER_ASSERTION_TYPE: Final[str] = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
_VALID_TENANT_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._-]+$")

_ENGINE_DEFAULT_DATABASES: Final[dict[str, str]] = {
    "postgres": "postgres",
    "mysql": "mysql",
    "mssql": "master",
}
_ENGINE_DEFAULT_USERS: Final[dict[str, str]] = {
    "postgres": "postgres",
    "mysql": "root",
    "mssql": "",
}


def _validate_azure_authority_host(raw: str, *, field_name: str) -> str:
    """Validate an Azure authority base URL, requiring HTTPS for non-loopback hosts."""
    normalized = _validate_http_url(raw, field_name=field_name).rstrip("/")
    return _require_https_unless_loopback(normalized, field_name=field_name)


def _validate_tenant_id(tenant_id: str) -> str:
    """Validate an Azure Entra tenant identifier (GUID or domain) against path injection."""
    normalized = tenant_id.strip()
    if (
        not normalized
        or normalized in {".", ".."}
        or ".." in normalized
        or not _VALID_TENANT_ID_RE.fullmatch(normalized)
    ):
        msg = "tenant_id must be a valid Azure Entra tenant GUID or domain name"
        raise ImproperConfigurationError(msg)
    return normalized


class AzureEntraTokenProvider(msgspec.Struct, frozen=True, kw_only=True, dict=True):
    """Azure Entra ID database token provider supporting client secret, Workload Identity, MSI, and IMDS.

    Microsoft Entra ID Resource Owner Password Credentials (ROPC, corresponding to ODBC
    ``Authentication=ActiveDirectoryPassword``) is intentionally unsupported. Use client
    credentials (``tenant_id``, ``client_id``, ``client_secret``), Workload Identity
    (``federated_token_file``), App Service Managed Identity, Azure IMDS, or a custom ``fetcher``.
    """

    tenant_id: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    federated_token_file: str | None = None
    authority_host: str | None = None
    scope: str | None = None
    token_endpoint: str | None = None
    imds_endpoint: str = _DEFAULT_ENTRA_IMDS_ENDPOINT
    api_version: str = _DEFAULT_ENTRA_API_VERSION
    refresh_margin_seconds: float = 120.0
    clock: Callable[[], float] | None = None
    fetcher: Callable[..., Any] | None = None

    def __post_init__(self) -> None:
        """Validate Entra token provider configuration and initialize lock-backed cache state."""
        margin: Any = self.refresh_margin_seconds
        if isinstance(margin, bool) or not isinstance(margin, int | float) or not math.isfinite(margin) or margin < 0:
            msg = f"refresh_margin_seconds must be a finite non-negative number, got {margin!r}"
            raise ImproperConfigurationError(msg)

        if self.tenant_id is not None:
            normalized_tenant = _validate_tenant_id(self.tenant_id)
            if normalized_tenant != self.tenant_id:
                msgspec.structs.force_setattr(self, "tenant_id", normalized_tenant)

        if self.client_id is not None:
            normalized_client_id = self.client_id.strip()
            if not normalized_client_id:
                msg = "client_id must be a non-empty string when provided"
                raise ImproperConfigurationError(msg)
            if normalized_client_id != self.client_id:
                msgspec.structs.force_setattr(self, "client_id", normalized_client_id)

        if self.client_secret is not None and not self.client_secret.strip():
            msg = "client_secret must be a non-empty string when provided"
            raise ImproperConfigurationError(msg)

        if self.federated_token_file is not None:
            normalized_ftf = self.federated_token_file.strip()
            if not normalized_ftf:
                msg = "federated_token_file must be a non-empty string when provided"
                raise ImproperConfigurationError(msg)
            if normalized_ftf != self.federated_token_file:
                msgspec.structs.force_setattr(self, "federated_token_file", normalized_ftf)

        if self.authority_host is not None:
            normalized_ah = _validate_azure_authority_host(self.authority_host, field_name="authority_host")
            if normalized_ah != self.authority_host:
                msgspec.structs.force_setattr(self, "authority_host", normalized_ah)

        if self.scope is not None:
            normalized_scope = self.scope.strip()
            if not normalized_scope:
                msg = "scope must be a non-empty string when provided"
                raise ImproperConfigurationError(msg)
            if normalized_scope != self.scope:
                msgspec.structs.force_setattr(self, "scope", normalized_scope)

        if self.token_endpoint is not None:
            normalized_token_ep = _require_https_unless_loopback(
                _validate_http_url(self.token_endpoint, field_name="token_endpoint"),
                field_name="token_endpoint",
            )
            if normalized_token_ep != self.token_endpoint:
                msgspec.structs.force_setattr(self, "token_endpoint", normalized_token_ep)

        normalized_imds = _validate_http_url(self.imds_endpoint, field_name="imds_endpoint")
        if normalized_imds != self.imds_endpoint:
            msgspec.structs.force_setattr(self, "imds_endpoint", normalized_imds)

        normalized_api_version = self.api_version.strip()
        if not normalized_api_version:
            msg = "api_version must be a non-empty string"
            raise ImproperConfigurationError(msg)
        if normalized_api_version != self.api_version:
            msgspec.structs.force_setattr(self, "api_version", normalized_api_version)

        if self.fetcher is None and (self.client_secret is not None or self.federated_token_file is not None):
            effective_client_id = self.client_id or (os.environ.get("AZURE_CLIENT_ID") or "").strip()
            effective_tenant_id = self.tenant_id or (os.environ.get("AZURE_TENANT_ID") or "").strip()
            if not effective_client_id:
                msg = "Azure Entra client authentication requires client_id or AZURE_CLIENT_ID"
                raise ImproperConfigurationError(msg)
            if self.token_endpoint is None:
                if not effective_tenant_id:
                    msg = "Azure Entra client authentication requires tenant_id, AZURE_TENANT_ID, or token_endpoint"
                    raise ImproperConfigurationError(msg)
                _validate_tenant_id(effective_tenant_id)

        msgspec.structs.force_setattr(self, "_cache_slot", _TokenCacheSlot())

    def __repr__(self) -> str:
        """Return a redacted representation that omits client secrets and cached tokens."""
        return (
            f"AzureEntraTokenProvider(tenant_id={self.tenant_id!r}, client_id={self.client_id!r}, "
            f"client_secret={'<redacted>' if self.client_secret else None!r}, "
            f"federated_token_file={self.federated_token_file!r}, "
            f"authority_host={self.authority_host!r}, "
            f"scope={self.scope!r}, token_endpoint={self.token_endpoint!r}, "
            f"imds_endpoint={self.imds_endpoint!r}, api_version={self.api_version!r}, "
            f"refresh_margin_seconds={self.refresh_margin_seconds!r})"
        )

    def with_default_scope(self, scope: str) -> "AzureEntraTokenProvider":
        """Return a provider copy with `scope` populated when `self.scope` is unset."""
        normalized_scope = scope.strip()
        if not normalized_scope:
            msg = "Default Azure Entra scope must be a non-empty string"
            raise ImproperConfigurationError(msg)
        if self.scope is not None:
            return self
        return msgspec.structs.replace(self, scope=normalized_scope)

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        """Synchronously return a cached or freshly acquired Azure Entra ID token."""
        self._require_scope()
        slot: _TokenCacheSlot = self.__dict__["_cache_slot"]
        return _resolve_snapshot_sync(
            slot,
            self.clock,
            self.refresh_margin_seconds,
            self._acquire_sync,
            force_refresh=force_refresh,
        )

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        """Asynchronously return a cached or freshly acquired Azure Entra ID token without blocking the loop."""
        self._require_scope()
        slot: _TokenCacheSlot = self.__dict__["_cache_slot"]
        return await _resolve_snapshot_async(
            slot,
            self.clock,
            self.refresh_margin_seconds,
            self._acquire_async,
            force_refresh=force_refresh,
        )

    def invalidate(self) -> None:
        """Invalidate the cached Azure Entra ID token snapshot."""
        slot: _TokenCacheSlot = self.__dict__["_cache_slot"]
        slot.clear()

    def _require_scope(self) -> str:
        if not self.scope:
            msg = "AzureEntraTokenProvider requires 'scope' before resolving tokens"
            raise ImproperConfigurationError(msg)
        return self.scope

    def _invoke_fetcher(self, scope: str) -> Any:
        fetcher = self.fetcher
        assert fetcher is not None
        sig = inspect.signature(fetcher)
        params = sig.parameters
        if not params:
            return fetcher()
        scope_param = params.get("scope")
        if scope_param is not None and scope_param.kind == inspect.Parameter.KEYWORD_ONLY:
            return fetcher(scope=scope)
        return fetcher(scope)

    def _resolve_oauth_token_url(self, effective_tenant_id: str | None) -> str:
        if self.token_endpoint is not None:
            return self.token_endpoint
        if not effective_tenant_id:
            msg = "Azure Entra OAuth2 token acquisition requires tenant_id, AZURE_TENANT_ID, or token_endpoint"
            raise ImproperConfigurationError(msg)
        validated_tenant = _validate_tenant_id(effective_tenant_id)
        raw_authority = (
            self.authority_host
            or (os.environ.get("AZURE_AUTHORITY_HOST") or "").strip()
            or _DEFAULT_ENTRA_AUTHORITY_HOST
        )
        authority = _validate_azure_authority_host(raw_authority, field_name="AZURE_AUTHORITY_HOST")
        return f"{authority}/{quote(validated_tenant, safe='')}/oauth2/v2.0/token"

    def _fetch_client_credentials_snapshot(
        self,
        now_ts: float,
        scope: str,
        *,
        client_id: str | None,
        client_secret: str,
        tenant_id: str | None,
    ) -> TokenSnapshot:
        if not client_id:
            msg = "Azure Entra client-credentials authentication requires client_id or AZURE_CLIENT_ID"
            raise ImproperConfigurationError(msg)
        if not client_secret.strip():
            msg = "Azure Entra client-credentials authentication requires a non-empty client_secret"
            raise ImproperConfigurationError(msg)
        url = self._resolve_oauth_token_url(tenant_id)
        body = urlencode(
            {
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_secret": client_secret,
                "scope": scope,
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
            method="POST",
        )
        host = (urlsplit(url).hostname or "").lower()
        return _execute_entra_token_request(
            req,
            now_ts=now_ts,
            bypass_proxy=_should_bypass_proxy(host),
        )

    def _fetch_workload_identity_snapshot(
        self,
        now_ts: float,
        scope: str,
        *,
        client_id: str | None,
        token_file: str,
        tenant_id: str | None,
    ) -> TokenSnapshot:
        if not client_id:
            msg = "Azure Entra Workload Identity authentication requires client_id or AZURE_CLIENT_ID"
            raise ImproperConfigurationError(msg)
        assertion = _read_secret_token_file(token_file, label="Azure federated token file")
        url = self._resolve_oauth_token_url(tenant_id)
        body = urlencode(
            {
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_assertion_type": _JWT_BEARER_ASSERTION_TYPE,
                "client_assertion": assertion,
                "scope": scope,
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
            method="POST",
        )
        host = (urlsplit(url).hostname or "").lower()
        return _execute_entra_token_request(
            req,
            now_ts=now_ts,
            bypass_proxy=_should_bypass_proxy(host),
        )

    def _fetch_app_service_msi_snapshot(
        self,
        now_ts: float,
        scope: str,
        *,
        identity_endpoint: str,
        identity_header: str,
        client_id: str | None,
    ) -> TokenSnapshot:
        validated_ep = _validate_http_url(identity_endpoint, field_name="IDENTITY_ENDPOINT")
        if "\r" in identity_header or "\n" in identity_header:
            msg = "IDENTITY_HEADER must not contain CR or LF characters"
            raise ImproperConfigurationError(msg)
        resource = scope.removesuffix("/.default")
        if not resource:
            msg = "Azure Entra Managed Identity resource derived from scope cannot be empty"
            raise ImproperConfigurationError(msg)
        parsed = urlsplit(validated_ep)
        existing_pairs = parse_qsl(parsed.query, keep_blank_values=True)
        query_pairs = [(k, v) for k, v in existing_pairs if k not in {"api-version", "resource", "client_id"}]
        query_pairs.append(("api-version", self.api_version))
        query_pairs.append(("resource", resource))
        if client_id:
            query_pairs.append(("client_id", client_id))
        url = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query_pairs), ""))
        req = urllib.request.Request(
            url,
            headers={
                "X-IDENTITY-HEADER": identity_header,
                "Metadata": "true",
                "Accept": "application/json",
            },
            method="GET",
        )
        return _execute_entra_token_request(req, now_ts=now_ts, bypass_proxy=True)

    def _fetch_imds_snapshot(self, now_ts: float, scope: str, *, client_id: str | None) -> TokenSnapshot:
        resource = scope.removesuffix("/.default")
        if not resource:
            msg = "Azure Entra IMDS resource derived from scope cannot be empty"
            raise ImproperConfigurationError(msg)
        parsed = urlsplit(self.imds_endpoint)
        existing_pairs = parse_qsl(parsed.query, keep_blank_values=True)
        query_pairs = [(k, v) for k, v in existing_pairs if k not in {"api-version", "resource", "client_id"}]
        query_pairs.append(("api-version", self.api_version))
        query_pairs.append(("resource", resource))
        if client_id:
            query_pairs.append(("client_id", client_id))
        url = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query_pairs), ""))
        req = urllib.request.Request(
            url,
            headers={
                "Metadata": "true",
                "Accept": "application/json",
            },
            method="GET",
        )
        return _execute_entra_token_request(req, now_ts=now_ts, bypass_proxy=True)

    def _acquire_ambient_sync(self, now_ts: float, scope: str) -> TokenSnapshot:
        effective_client_id = self.client_id or (os.environ.get("AZURE_CLIENT_ID") or "").strip() or None
        effective_tenant_id = self.tenant_id or (os.environ.get("AZURE_TENANT_ID") or "").strip() or None

        if self.client_secret is not None:
            return self._fetch_client_credentials_snapshot(
                now_ts,
                scope,
                client_id=effective_client_id,
                client_secret=self.client_secret,
                tenant_id=effective_tenant_id,
            )

        if self.federated_token_file is not None:
            return self._fetch_workload_identity_snapshot(
                now_ts,
                scope,
                client_id=effective_client_id,
                token_file=self.federated_token_file,
                tenant_id=effective_tenant_id,
            )

        if self.imds_endpoint != _DEFAULT_ENTRA_IMDS_ENDPOINT:
            return self._fetch_imds_snapshot(now_ts, scope, client_id=effective_client_id)

        env_secret = (os.environ.get("AZURE_CLIENT_SECRET") or "").strip()
        if env_secret:
            return self._fetch_client_credentials_snapshot(
                now_ts,
                scope,
                client_id=effective_client_id,
                client_secret=env_secret,
                tenant_id=effective_tenant_id,
            )

        env_fed_file = (os.environ.get("AZURE_FEDERATED_TOKEN_FILE") or "").strip()
        if env_fed_file:
            return self._fetch_workload_identity_snapshot(
                now_ts,
                scope,
                client_id=effective_client_id,
                token_file=env_fed_file,
                tenant_id=effective_tenant_id,
            )

        identity_endpoint = (os.environ.get("IDENTITY_ENDPOINT") or "").strip()
        identity_header = (os.environ.get("IDENTITY_HEADER") or "").strip()
        if identity_endpoint or identity_header:
            if not identity_endpoint or not identity_header:
                msg = "Azure Managed Identity requires both IDENTITY_ENDPOINT and IDENTITY_HEADER"
                raise ImproperConfigurationError(msg)
            return self._fetch_app_service_msi_snapshot(
                now_ts,
                scope,
                identity_endpoint=identity_endpoint,
                identity_header=identity_header,
                client_id=effective_client_id,
            )

        return self._fetch_imds_snapshot(now_ts, scope, client_id=effective_client_id)

    def _acquire_sync(self, now_ts: float) -> TokenSnapshot:
        scope = self._require_scope()
        if self.fetcher is not None:
            raw = self._invoke_fetcher(scope)
            _reject_awaitable(raw, "Async token fetcher cannot be used with resolve_sync(); use resolve_async()")
            return _normalize_entra_snapshot(raw, now_ts=now_ts)
        return self._acquire_ambient_sync(now_ts, scope)

    async def _acquire_async(self, now_ts: float) -> TokenSnapshot:
        scope = self._require_scope()
        if self.fetcher is not None:
            raw = self._invoke_fetcher(scope)
            if inspect.isawaitable(raw):
                raw = await raw
            return _normalize_entra_snapshot(raw, now_ts=now_ts)
        return await run_sync(self._acquire_ambient_sync, now_ts, scope)


def _parse_numeric_field(raw: Any, *, field_name: str) -> float:
    """Parse a positive finite numeric value from an integer, float, or numeric string."""
    if isinstance(raw, bool):
        msg = f"Azure Entra token response field '{field_name}' must be numeric"
        raise ImproperConfigurationError(msg)
    if isinstance(raw, int | float):
        value = float(raw)
    elif isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            msg = f"Azure Entra token response field '{field_name}' cannot be empty"
            raise ImproperConfigurationError(msg)
        try:
            value = float(stripped)
        except ValueError as exc:
            msg = f"Azure Entra token response field '{field_name}' must be numeric"
            raise ImproperConfigurationError(msg) from exc
    else:
        msg = f"Azure Entra token response field '{field_name}' must be numeric"
        raise ImproperConfigurationError(msg)
    if not math.isfinite(value) or value <= 0:
        msg = f"Azure Entra token response field '{field_name}' must be finite and positive"
        raise ImproperConfigurationError(msg)
    return value


def _parse_entra_expires_on(raw: Any) -> float:
    """Parse an Entra or Managed Identity `expires_on` value as epoch seconds or ISO-8601 UTC."""
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            msg = "Azure Entra token response field 'expires_on' cannot be empty"
            raise ImproperConfigurationError(msg)
        try:
            numeric_val = float(stripped)
        except ValueError:
            return _parse_iso8601_timestamp(stripped, field_name="expires_on")
        if not math.isfinite(numeric_val) or numeric_val <= 0:
            msg = "Azure Entra token response field 'expires_on' must be finite and positive"
            raise ImproperConfigurationError(msg)
        return numeric_val
    return _parse_numeric_field(raw, field_name="expires_on")


def _parse_entra_token_mapping(payload: Mapping[str, Any], *, now_ts: float) -> TokenSnapshot:
    """Parse an Entra OAuth2, Managed Identity, or IMDS token JSON mapping into a `TokenSnapshot`."""
    raw_token = payload.get("access_token")
    if not isinstance(raw_token, str) or not raw_token.strip():
        msg = "Azure Entra token response missing a non-empty 'access_token'"
        raise ImproperConfigurationError(msg)
    token = raw_token.strip()
    expires_on_raw = payload.get("expires_on")
    expires_in_raw = payload.get("expires_in")
    if expires_on_raw is not None:
        expires_at = _parse_entra_expires_on(expires_on_raw)
    elif expires_in_raw is not None:
        ttl = _parse_numeric_field(expires_in_raw, field_name="expires_in")
        expires_at = now_ts + ttl
    else:
        msg = "Azure Entra token response missing 'expires_in' or 'expires_on'"
        raise ImproperConfigurationError(msg)
    return TokenSnapshot(token=token, expires_at=expires_at, issued_at=now_ts)


def _parse_entra_token_bytes(raw_bytes: bytes, *, now_ts: float) -> TokenSnapshot:
    """Decode an Azure Entra JSON token payload without leaking secrets on failure."""
    try:
        decoded = decode_json(raw_bytes)
    except Exception as exc:
        msg = "Malformed Azure Entra token JSON payload"
        raise ImproperConfigurationError(msg) from exc
    if not isinstance(decoded, Mapping):
        msg = "Azure Entra token JSON payload must be an object"
        raise ImproperConfigurationError(msg)
    return _parse_entra_token_mapping(decoded, now_ts=now_ts)


def _normalize_entra_snapshot(raw: Any, *, now_ts: float) -> TokenSnapshot:
    """Normalize a custom fetcher return value into a validated `TokenSnapshot`."""
    if isinstance(raw, TokenSnapshot):
        if not raw.token.strip():
            msg = "Azure Entra token fetcher returned an empty token"
            raise ImproperConfigurationError(msg)
        if not math.isfinite(raw.expires_at):
            msg = "Azure Entra token fetcher returned a non-finite expiration timestamp"
            raise ImproperConfigurationError(msg)
        issued_at = now_ts
        if raw.issued_at is not None:
            if isinstance(raw.issued_at, bool) or not math.isfinite(raw.issued_at):
                msg = "Azure Entra token fetcher returned a non-finite issued_at timestamp"
                raise ImproperConfigurationError(msg)
            issued_at = float(raw.issued_at)
        return TokenSnapshot(token=raw.token.strip(), expires_at=float(raw.expires_at), issued_at=issued_at)
    if isinstance(raw, Mapping):
        return _parse_entra_token_mapping(raw, now_ts=now_ts)
    if isinstance(raw, tuple) and len(raw) == 2:
        raw_token, raw_expires_at = raw
        if not isinstance(raw_token, str) or not raw_token.strip():
            msg = "Azure Entra token fetcher tuple must begin with a non-empty string token"
            raise ImproperConfigurationError(msg)
        if (
            isinstance(raw_expires_at, bool)
            or not isinstance(raw_expires_at, int | float)
            or not math.isfinite(raw_expires_at)
        ):
            msg = "Azure Entra token fetcher tuple must end with a finite numeric expires_at timestamp"
            raise ImproperConfigurationError(msg)
        return TokenSnapshot(token=raw_token.strip(), expires_at=float(raw_expires_at), issued_at=now_ts)
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            msg = "Azure Entra token fetcher returned an empty string"
            raise ImproperConfigurationError(msg)
        return TokenSnapshot(
            token=stripped,
            expires_at=now_ts + _DEFAULT_ENTRA_FALLBACK_TTL_SECONDS,
            issued_at=now_ts,
        )
    msg = f"Unsupported Azure Entra token fetcher return type: {type(raw).__name__}"
    raise ImproperConfigurationError(msg)


def _execute_entra_token_request(
    req: urllib.request.Request,
    *,
    now_ts: float,
    bypass_proxy: bool = False,
) -> TokenSnapshot:
    """Execute an Entra OAuth2, Managed Identity, or IMDS HTTP request and decode the token snapshot."""
    try:
        raw_bytes = _read_credential_response(
            req,
            timeout=_DEFAULT_ENTRA_HTTP_TIMEOUT_SECONDS,
            bypass_proxy=bypass_proxy,
            endpoint_label="Azure Entra token endpoint",
        )
    except urllib.error.HTTPError as exc:
        msg = f"Azure Entra token endpoint returned HTTP {exc.code}"
        raise ImproperConfigurationError(msg) from exc
    except urllib.error.URLError as exc:
        msg = f"Azure Entra token request failed: {type(exc.reason).__name__}"
        raise ImproperConfigurationError(msg) from exc
    except OSError as exc:
        msg = f"Azure Entra token request failed: {type(exc).__name__}"
        raise ImproperConfigurationError(msg) from exc
    return _parse_entra_token_bytes(raw_bytes, now_ts=now_ts)


class _BaseAzureEntraDialer(_BaseTokenDialerMixin):
    """Shared Azure database endpoint metadata, `verify-full` TLS context, and Entra token provider wrapper."""

    __slots__ = (
        "_ca_pem",
        "_database",
        "_native",
        "_scope",
        "_ssl_context",
        "_token_provider",
        "_username",
    )

    _native: AzureEntraDialer
    _token_provider: DatabaseTokenProvider

    def __init__(
        self,
        endpoint_host: str | AzureEntraDialer,
        *,
        port: int | None = None,
        engine: str | None = None,
        username: str | None = None,
        database: str | None = None,
        token_provider: AzureEntraTokenProvider | DatabaseTokenProvider | None = None,
        ca_pem: str | None = None,
        tenant_id: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        federated_token_file: str | None = None,
        authority_host: str | None = None,
        scope: str | None = None,
        token_endpoint: str | None = None,
        imds_endpoint: str | None = None,
        api_version: str = "2019-08-01",
        refresh_margin_seconds: float = 120.0,
        clock: Callable[[], float] | None = None,
        fetcher: Callable[..., Any] | None = None,
    ) -> None:
        if port is not None:
            validate_dialer_port(port)
        raw_provider: Any = token_provider
        if raw_provider is not None and not isinstance(raw_provider, DatabaseTokenProvider):
            msg = "token_provider must implement DatabaseTokenProvider"
            raise ImproperConfigurationError(msg)

        if isinstance(endpoint_host, AzureEntraDialer):
            if port is None and engine is None:
                native = endpoint_host
            else:
                try:
                    native = AzureEntraDialer(
                        endpoint_host.endpoint_host,
                        port=port if port is not None else endpoint_host.port,
                        engine=engine if engine is not None else endpoint_host.engine,
                    )
                except ValueError as exc:
                    raise ImproperConfigurationError(str(exc)) from exc
        else:
            try:
                native = AzureEntraDialer(endpoint_host, port=port, engine=engine)
            except ValueError as exc:
                raise ImproperConfigurationError(str(exc)) from exc

        default_scope = native.scope
        explicit_scope = validate_dialer_non_empty(scope, field_name="scope") if scope is not None else None
        resolved_authority_host = authority_host
        if resolved_authority_host is None and native.cloud != "public":
            resolved_authority_host = os.environ.get("AZURE_AUTHORITY_HOST", "").strip() or native.authority_host

        if token_provider is not None:
            if isinstance(token_provider, AzureEntraTokenProvider):
                scoped_provider = token_provider.with_default_scope(explicit_scope or default_scope)
                resolved_scope = scoped_provider.scope or default_scope
                resolved_provider: DatabaseTokenProvider = scoped_provider
            else:
                resolved_scope = explicit_scope or default_scope
                resolved_provider = token_provider
        else:
            resolved_scope = explicit_scope or default_scope
            provider_kwargs: dict[str, Any] = {
                "tenant_id": tenant_id,
                "client_id": client_id,
                "client_secret": client_secret,
                "federated_token_file": federated_token_file,
                "authority_host": resolved_authority_host,
                "scope": resolved_scope,
                "token_endpoint": token_endpoint,
                "api_version": api_version,
                "refresh_margin_seconds": refresh_margin_seconds,
                "clock": clock,
                "fetcher": fetcher,
            }
            if imds_endpoint is not None:
                provider_kwargs["imds_endpoint"] = imds_endpoint
            resolved_provider = AzureEntraTokenProvider(**provider_kwargs)

        if username is not None:
            resolved_user = validate_dialer_non_empty(username, field_name="username")
        else:
            resolved_user = _ENGINE_DEFAULT_USERS[native.engine]

        resolved_db = (
            validate_dialer_non_empty(database, field_name="database")
            if database is not None
            else _ENGINE_DEFAULT_DATABASES[native.engine]
        )
        ssl_ctx = build_verify_full_tls_context(ca_pem)

        self._native = native
        self._scope = resolved_scope
        self._username = resolved_user
        self._database = resolved_db
        self._ca_pem = ca_pem
        self._ssl_context = ssl_ctx
        self._token_provider = resolved_provider

    def __repr__(self) -> str:
        """Return a redacted representation omitting client secrets and cached tokens."""
        return (
            f"{type(self).__name__}(endpoint_host={self.endpoint_host!r}, port={self.port!r}, "
            f"engine={self.engine!r}, scope={self._scope!r})"
        )

    @property
    def native_dialer(self) -> AzureEntraDialer:
        """Return the underlying Rust `AzureEntraDialer` metadata instance."""
        return self._native

    @property
    def engine(self) -> str:
        """Return the canonical Azure database engine (`'postgres'`, `'mysql'`, or `'mssql'`)."""
        return self._native.engine

    @property
    def scope(self) -> str:
        """Return the active Microsoft Entra ID OAuth2 token scope."""
        return self._scope

    @property
    def server_name(self) -> str | None:
        """Return the Azure server resource prefix when parsed from a canonical Azure hostname."""
        return self._native.server_name

    @property
    def username(self) -> str:
        """Return the database login username used by `connection_kwargs()`."""
        return self._username

    @property
    def ca_pem(self) -> str | None:
        """Return the custom Root CA PEM override, or `None` when using system WebPKI roots."""
        return self._ca_pem

    @property
    def token_provider(self) -> DatabaseTokenProvider:
        """Return the `DatabaseTokenProvider` acquiring Microsoft Entra ID database tokens."""
        return self._token_provider

    def connection_kwargs(self, *, database: str | None = None, **overrides: Any) -> dict[str, Any]:
        """Return driver-ready `PostgreSQLConfig`, `MySQLConfig`, or `MSSQLConfig` keyword arguments."""
        db_name = validate_dialer_non_empty(database, field_name="database") if database is not None else self._database
        url_host = format_dialer_url_host(self.endpoint_host)
        escaped_db = quote(db_name, safe="")

        if self.engine == "mysql":
            user_val = self._username or "root"
            escaped_user = quote(user_val, safe="")
            kwargs: dict[str, Any] = {
                "dsn": f"mysql://{escaped_user}@{url_host}:{self.port}/{escaped_db}?ssl_mode=verify-full",
                "host": self.endpoint_host,
                "port": self.port,
                "user": user_val,
                "database": db_name,
                "ssl_mode": "verify-full",
                "token_provider": self._token_provider,
            }
            if self._ca_pem is not None:
                kwargs["ssl_ca"] = self._ca_pem
        elif self.engine == "mssql":
            user_prefix = f"{quote(self._username, safe='')}@" if self._username else ""
            kwargs = {
                "dsn": f"mssql://{user_prefix}{url_host}:{self.port}/{escaped_db}",
                "host": self.endpoint_host,
                "port": self.port,
                "database": db_name,
                "encryption": "required",
                "trust_server_certificate": False,
                "token_provider": self._token_provider,
            }
            if self._username:
                kwargs["user"] = self._username
            if self._ca_pem is not None:
                kwargs["ca_pem"] = self._ca_pem.encode("utf-8")
        else:
            user_val = self._username or "postgres"
            escaped_user = quote(user_val, safe="")
            kwargs = {
                "dsn": f"postgresql://{escaped_user}@{url_host}:{self.port}/{escaped_db}?sslmode=verify-full",
                "token_provider": self._token_provider,
            }
            if self._ca_pem is not None:
                kwargs["ca_pem"] = self._ca_pem

        kwargs.update(overrides)
        return kwargs


class SyncAzureEntraDialer(_SyncTokenDialerMixin, _BaseAzureEntraDialer):
    """Synchronous Microsoft Azure Entra ID `verify-full` TLS and OAuth2 database dialer."""

    __slots__ = ()


class AsyncAzureEntraDialer(_AsyncTokenDialerMixin, _BaseAzureEntraDialer):
    """Asynchronous Microsoft Azure Entra ID `verify-full` TLS and OAuth2 database dialer."""

    __slots__ = ()
