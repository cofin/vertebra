"""AWS RDS, Aurora, and Aurora DSQL IAM token providers and zero-sidecar TLS dialers."""

import configparser
import hashlib
import hmac
import inspect
import ipaddress
import math
import os
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final
from urllib.parse import quote, urlencode, urlsplit

import anyio
import msgspec

from vertebra._vertebra import AWSAuroraDSQLDialer, AWSRDSDialer, aws_rds_root_ca_pem
from vertebra.db.cloud._common import (
    _AWS_IPV6_METADATA_NETWORK,
    DatabaseTokenProvider,
    TokenSnapshot,
    _AsyncTokenDialerMixin,
    _BaseTokenDialerMixin,
    _CredentialResponseRejectedError,
    _normalize_host,
    _parse_iso8601_timestamp,
    _read_credential_response,
    _read_secret_token_file,
    _reject_awaitable,
    _require_https_unless_loopback,
    _resolve_snapshot_async,
    _resolve_snapshot_sync,
    _should_bypass_proxy,
    _strip_url_scheme,
    _SyncTokenDialerMixin,
    _TokenCacheSlot,
    _validate_http_url,
    build_verify_full_tls_context,
    format_dialer_url_host,
    is_loopback_host,
    validate_dialer_non_empty,
    validate_dialer_port,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json

__all__ = (
    "AWSAuroraDSQLIAMTokenProvider",
    "AWSRDSIAMTokenProvider",
    "AsyncAWSAuroraDSQLDialer",
    "AsyncAWSRDSDialer",
    "SyncAWSAuroraDSQLDialer",
    "SyncAWSRDSDialer",
    "aws_rds_root_ca_pem",
)

_MAX_RDS_IAM_TTL_SECONDS: Final[int] = 900
_MAX_DSQL_IAM_TTL_SECONDS: Final[int] = 604_800
_DEFAULT_AWS_HTTP_TIMEOUT_SECONDS: Final[float] = 5.0
_DEFAULT_AWS_IMDS_TIMEOUT_SECONDS: Final[float] = 1.0
_DEFAULT_AWS_ECS_ENDPOINT: Final[str] = "http://169.254.170.2"
_DEFAULT_AWS_IMDS_IPV4_ENDPOINT: Final[str] = "http://169.254.169.254"
_DEFAULT_AWS_IMDS_IPV6_ENDPOINT: Final[str] = "http://[fd00:ec2::254]"
_AWS_ECS_LINK_LOCAL_HOSTS: Final[frozenset[str]] = frozenset({"169.254.170.2", "169.254.170.23"})
_AWS_IMDS_LINK_LOCAL_HOSTS: Final[frozenset[str]] = frozenset({"169.254.169.254"})
_POSTGRES_ENGINE_ALIASES: Final[frozenset[str]] = frozenset({"postgres", "postgresql", "pg"})
_MYSQL_ENGINE_ALIASES: Final[frozenset[str]] = frozenset({"mysql", "mariadb"})


def _validate_aws_sts_url(raw: str, *, field_name: str) -> str:
    """Validate an AWS STS endpoint URL, requiring HTTPS for non-loopback hosts."""
    return _require_https_unless_loopback(_validate_http_url(raw, field_name=field_name), field_name=field_name)


def _validate_ecs_credentials_url(raw_url: str) -> tuple[str, bool]:
    """Validate an AWS ECS / Pod Identity credentials URL against the host and HTTPS allowlist."""
    normalized = _validate_http_url(raw_url, field_name="AWS_CONTAINER_CREDENTIALS_URI")
    parsed = urlsplit(normalized)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    bypass_proxy = _should_bypass_proxy(host)
    if scheme == "https":
        return normalized, bypass_proxy
    if is_loopback_host(host) or host in _AWS_ECS_LINK_LOCAL_HOSTS:
        return normalized, True
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if isinstance(ip, ipaddress.IPv6Address) and ip in _AWS_IPV6_METADATA_NETWORK:
        return normalized, True
    msg = (
        f"ECS container credentials HTTP host {host!r} is not allowlisted; "
        "require HTTPS, loopback, 169.254.170.2, or fd00:ec2::/32"
    )
    raise ImproperConfigurationError(msg)


def _validate_aws_imds_base_url(raw_url: str, *, field_name: str) -> str:
    """Validate an EC2 IMDSv2 base URL against loopback, link-local IMDS, IPv6 metadata, or HTTPS."""
    normalized = _validate_http_url(raw_url, field_name=field_name).rstrip("/")
    parsed = urlsplit(normalized)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if scheme == "https" or is_loopback_host(host) or host in _AWS_IMDS_LINK_LOCAL_HOSTS:
        return normalized
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if isinstance(ip, ipaddress.IPv6Address) and ip in _AWS_IPV6_METADATA_NETWORK:
        return normalized
    msg = f"{field_name} HTTP host {host!r} is not allowlisted for EC2 IMDSv2"
    raise ImproperConfigurationError(msg)


def _read_ini_section(path: Path, section_candidates: tuple[str, ...]) -> dict[str, str]:
    """Read key-value settings from the first matching INI section in an AWS config or credentials file."""
    if not path.is_file():
        return {}
    parser = configparser.RawConfigParser()
    try:
        content = path.read_text(encoding="utf-8")
        parser.read_string(content, source=str(path))
    except (OSError, configparser.Error) as exc:
        msg = f"Failed to read AWS configuration file '{path}'"
        raise ImproperConfigurationError(msg) from exc
    for section in section_candidates:
        if parser.has_section(section):
            return {k.strip().lower(): v.strip() for k, v in parser.items(section) if v.strip()}
    return {}


def _load_aws_profile_settings() -> tuple[str, dict[str, str], bool]:
    """Load merged `~/.aws/config` and `~/.aws/credentials` settings for the active profile."""
    explicit_profile = os.environ.get("AWS_PROFILE") or os.environ.get("AWS_DEFAULT_PROFILE")
    profile = (explicit_profile or "default").strip() or "default"
    config_path = Path(os.environ.get("AWS_CONFIG_FILE") or "~/.aws/config").expanduser()
    creds_path = Path(os.environ.get("AWS_SHARED_CREDENTIALS_FILE") or "~/.aws/credentials").expanduser()
    config_candidates = ("default", "profile default") if profile == "default" else (f"profile {profile}", profile)
    config_vals = _read_ini_section(config_path, config_candidates)
    creds_vals = _read_ini_section(creds_path, (profile,))
    merged = dict(config_vals)
    merged.update(creds_vals)
    found_any_section = bool(config_vals or creds_vals)
    return profile, merged, found_any_section


def _resolve_ambient_aws_region() -> str:
    """Resolve an omitted AWS region from `AWS_REGION`, `AWS_DEFAULT_REGION`, or active `~/.aws` profile."""
    env_region = (os.environ.get("AWS_REGION") or "").strip() or (os.environ.get("AWS_DEFAULT_REGION") or "").strip()
    if env_region:
        return env_region
    _, profile_vals, _ = _load_aws_profile_settings()
    profile_region = profile_vals.get("region", "").strip()
    if profile_region:
        return profile_region
    msg = "AWS region must be provided via 'region', AWS_REGION, AWS_DEFAULT_REGION, or ~/.aws/config"
    raise ImproperConfigurationError(msg)


def _validate_timing_bounds(
    region: str | None,
    token_ttl_seconds: object,
    refresh_margin_seconds: object,
    *,
    max_ttl_seconds: int,
) -> str:
    """Validate AWS region (or resolve ambient fallback), bounded TTL ceiling, and pre-expiry margin."""
    if region is None:
        normalized_region = _resolve_ambient_aws_region()
    else:
        normalized_region = region.strip()
        if not normalized_region:
            msg = "AWS region must be a non-empty string"
            raise ImproperConfigurationError(msg)
    if (
        isinstance(token_ttl_seconds, bool)
        or not isinstance(token_ttl_seconds, int)
        or token_ttl_seconds <= 0
        or token_ttl_seconds > max_ttl_seconds
    ):
        msg = f"token_ttl_seconds must be an integer between 1 and {max_ttl_seconds}, got {token_ttl_seconds!r}"
        raise ImproperConfigurationError(msg)
    if (
        isinstance(refresh_margin_seconds, bool)
        or not isinstance(refresh_margin_seconds, int | float)
        or not math.isfinite(refresh_margin_seconds)
        or refresh_margin_seconds < 0
        or refresh_margin_seconds >= token_ttl_seconds
    ):
        msg = (
            f"refresh_margin_seconds must be finite, non-negative, and less than token_ttl_seconds "
            f"({token_ttl_seconds}), got {refresh_margin_seconds!r}"
        )
        raise ImproperConfigurationError(msg)
    return normalized_region


class _BaseAWSSigV4TokenProvider(msgspec.Struct, frozen=True, kw_only=True, dict=True):
    """Shared AWS SigV4 presigned IAM token caching and acquisition behavior."""

    region: str | None = None
    access_key_id: str | None = None
    secret_access_key: str | None = None
    session_token: str | None = None
    sts_endpoint: str | None = None
    ecs_endpoint: str | None = None
    imds_endpoint: str | None = None
    refresh_margin_seconds: float = 60.0
    token_ttl_seconds: int = _MAX_RDS_IAM_TTL_SECONDS
    clock: Callable[[], float] | None = None
    signer: Callable[..., Any] | None = None

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        """Synchronously return a cached or freshly signed AWS IAM database token."""
        slot: _TokenCacheSlot = self.__dict__["_cache_slot"]
        return _resolve_snapshot_sync(
            slot,
            self.clock,
            self.refresh_margin_seconds,
            self._acquire_sync,
            force_refresh=force_refresh,
        )

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        """Asynchronously return a cached or freshly signed AWS IAM database token without blocking the loop."""
        slot: _TokenCacheSlot = self.__dict__["_cache_slot"]
        return await _resolve_snapshot_async(
            slot,
            self.clock,
            self.refresh_margin_seconds,
            self._acquire_async,
            force_refresh=force_refresh,
        )

    def invalidate(self) -> None:
        """Invalidate the cached AWS IAM token snapshot."""
        slot: _TokenCacheSlot = self.__dict__["_cache_slot"]
        slot.clear()

    def _init_aws_provider(self, *, max_ttl_seconds: int) -> None:
        normalized_region = _validate_timing_bounds(
            self.region,
            self.token_ttl_seconds,
            self.refresh_margin_seconds,
            max_ttl_seconds=max_ttl_seconds,
        )
        if normalized_region != self.region:
            msgspec.structs.force_setattr(self, "region", normalized_region)
        if self.sts_endpoint is not None:
            normalized_sts = _validate_aws_sts_url(self.sts_endpoint, field_name="sts_endpoint")
            if normalized_sts != self.sts_endpoint:
                msgspec.structs.force_setattr(self, "sts_endpoint", normalized_sts)
        if self.ecs_endpoint is not None:
            normalized_ecs, _ = _validate_ecs_credentials_url(self.ecs_endpoint)
            normalized_ecs = normalized_ecs.rstrip("/")
            if normalized_ecs != self.ecs_endpoint:
                msgspec.structs.force_setattr(self, "ecs_endpoint", normalized_ecs)
        if self.imds_endpoint is not None:
            normalized_imds = _validate_aws_imds_base_url(self.imds_endpoint, field_name="imds_endpoint")
            if normalized_imds != self.imds_endpoint:
                msgspec.structs.force_setattr(self, "imds_endpoint", normalized_imds)
        msgspec.structs.force_setattr(self, "_cache_slot", _TokenCacheSlot())

    def _redacted_secret_suffix(self) -> str:
        return (
            f"access_key_id={'<redacted>' if self.access_key_id else None!r}, "
            f"secret_access_key={'<redacted>' if self.secret_access_key else None!r}, "
            f"session_token={'<redacted>' if self.session_token else None!r}, "
            f"refresh_margin_seconds={self.refresh_margin_seconds!r}, "
            f"token_ttl_seconds={self.token_ttl_seconds!r})"
        )

    def _signer_context(self, now_ts: float) -> dict[str, Any]:
        raise NotImplementedError

    def _sigv4_params(self) -> tuple[str, str, str, str | None]:
        raise NotImplementedError

    def _mint_sigv4_snapshot(self, now_ts: float) -> TokenSnapshot:
        region = self.region
        assert region is not None
        creds = _resolve_aws_credentials(
            self.access_key_id,
            self.secret_access_key,
            self.session_token,
            region=region,
            sts_endpoint=self.sts_endpoint,
            ecs_endpoint=self.ecs_endpoint,
            imds_endpoint=self.imds_endpoint,
        )
        host_header, service, action, db_user = self._sigv4_params()
        token = _sign_sigv4_presigned_token(
            host_header=host_header,
            region=region,
            service=service,
            action=action,
            ttl_seconds=self.token_ttl_seconds,
            now_ts=now_ts,
            access_key_id=creds.access_key_id,
            secret_access_key=creds.secret_access_key,
            session_token=creds.session_token,
            db_user=db_user,
        )
        expires_at = now_ts + self.token_ttl_seconds
        if creds.expires_at is not None:
            expires_at = min(expires_at, creds.expires_at)
        return TokenSnapshot(token=token, expires_at=expires_at)

    def _acquire_sync(self, now_ts: float) -> TokenSnapshot:
        if self.signer is not None:
            raw = _invoke_custom_signer(self.signer, self._signer_context(now_ts))
            _reject_awaitable(raw, "Async token signer cannot be used with resolve_sync(); use resolve_async()")
            return TokenSnapshot(token=_normalize_signed_token(raw), expires_at=now_ts + self.token_ttl_seconds)
        return self._mint_sigv4_snapshot(now_ts)

    async def _acquire_async(self, now_ts: float) -> TokenSnapshot:
        if self.signer is not None:
            raw = _invoke_custom_signer(self.signer, self._signer_context(now_ts))
            if inspect.isawaitable(raw):
                raw = await raw
            return TokenSnapshot(token=_normalize_signed_token(raw), expires_at=now_ts + self.token_ttl_seconds)
        return await anyio.to_thread.run_sync(self._mint_sigv4_snapshot, now_ts)


class AWSRDSIAMTokenProvider(_BaseAWSSigV4TokenProvider, frozen=True, kw_only=True, dict=True):
    """AWS RDS IAM database authentication token provider using SigV4 `rds-db` presigned URLs."""

    endpoint_host: str
    username: str
    port: int = 5432

    def __post_init__(self) -> None:
        """Normalize host, validate RDS token bounds and endpoints, and initialize cache state."""
        normalized_host = _normalize_host(self.endpoint_host, field_name="endpoint_host")
        if normalized_host != self.endpoint_host:
            msgspec.structs.force_setattr(self, "endpoint_host", normalized_host)
        port: Any = self.port
        if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
            msg = f"port must be an integer between 1 and 65535, got {port!r}"
            raise ImproperConfigurationError(msg)
        normalized_user = self.username.strip()
        if not normalized_user:
            msg = "username must be a non-empty string"
            raise ImproperConfigurationError(msg)
        if normalized_user != self.username:
            msgspec.structs.force_setattr(self, "username", normalized_user)
        self._init_aws_provider(max_ttl_seconds=_MAX_RDS_IAM_TTL_SECONDS)

    def __repr__(self) -> str:
        """Return a redacted representation that omits AWS keys and session tokens."""
        return (
            f"AWSRDSIAMTokenProvider(endpoint_host={self.endpoint_host!r}, port={self.port!r}, "
            f"region={self.region!r}, username={self.username!r}, {self._redacted_secret_suffix()}"
        )

    def _signer_context(self, now_ts: float) -> dict[str, Any]:
        return {
            "endpoint_host": self.endpoint_host,
            "host": self.endpoint_host,
            "port": self.port,
            "region": self.region,
            "username": self.username,
            "service": "rds-db",
            "action": "connect",
            "token_ttl_seconds": self.token_ttl_seconds,
            "ttl": self.token_ttl_seconds,
            "now_ts": now_ts,
        }

    def _sigv4_params(self) -> tuple[str, str, str, str | None]:
        return f"{self.endpoint_host}:{self.port}", "rds-db", "connect", self.username


class AWSAuroraDSQLIAMTokenProvider(_BaseAWSSigV4TokenProvider, frozen=True, kw_only=True, dict=True):
    """AWS Aurora DSQL IAM authentication token provider using SigV4 `dsql` presigned URLs."""

    hostname: str
    admin: bool = False

    def __post_init__(self) -> None:
        """Normalize hostname, validate Aurora DSQL bounds and endpoints, and initialize cache state."""
        normalized_host = _normalize_host(self.hostname, field_name="hostname")
        if normalized_host != self.hostname:
            msgspec.structs.force_setattr(self, "hostname", normalized_host)
        self._init_aws_provider(max_ttl_seconds=_MAX_DSQL_IAM_TTL_SECONDS)

    def __repr__(self) -> str:
        """Return a redacted representation that omits AWS keys and session tokens."""
        return (
            f"AWSAuroraDSQLIAMTokenProvider(hostname={self.hostname!r}, region={self.region!r}, "
            f"admin={self.admin!r}, {self._redacted_secret_suffix()}"
        )

    def _signer_context(self, now_ts: float) -> dict[str, Any]:
        action = "DbConnectAdmin" if self.admin else "DbConnect"
        return {
            "hostname": self.hostname,
            "host": self.hostname,
            "region": self.region,
            "admin": self.admin,
            "service": "dsql",
            "action": action,
            "token_ttl_seconds": self.token_ttl_seconds,
            "ttl": self.token_ttl_seconds,
            "now_ts": now_ts,
        }

    def _sigv4_params(self) -> tuple[str, str, str, str | None]:
        return self.hostname, "dsql", "DbConnectAdmin" if self.admin else "DbConnect", None


class _ResolvedAWSCredentials(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Resolved AWS IAM signing credentials and optional temporary credential expiry epoch."""

    access_key_id: str
    secret_access_key: str
    session_token: str | None = None
    expires_at: float | None = None


def _open_aws_http_bytes(
    req: urllib.request.Request,
    *,
    timeout: float,
    bypass_proxy: bool,
    endpoint_label: str,
) -> bytes:
    """Execute an AWS credential HTTP request with optional proxy bypass and secret-redacted errors."""
    try:
        return _read_credential_response(
            req,
            timeout=timeout,
            bypass_proxy=bypass_proxy,
            endpoint_label=endpoint_label,
        )
    except urllib.error.HTTPError as exc:
        msg = f"{endpoint_label} returned HTTP {exc.code}"
        raise ImproperConfigurationError(msg) from exc
    except urllib.error.URLError as exc:
        msg = f"{endpoint_label} request failed: {type(exc.reason).__name__}"
        raise ImproperConfigurationError(msg) from exc
    except OSError as exc:
        msg = f"{endpoint_label} request failed: {type(exc).__name__}"
        raise ImproperConfigurationError(msg) from exc


def _parse_aws_credentials_json_bytes(raw_bytes: bytes, *, source_label: str) -> _ResolvedAWSCredentials:
    """Decode an ECS or EC2 IMDSv2 JSON credential payload via centralized `decode_json`."""
    try:
        decoded = decode_json(raw_bytes)
    except Exception as exc:
        msg = f"Malformed {source_label} JSON payload"
        raise ImproperConfigurationError(msg) from exc
    if not isinstance(decoded, Mapping):
        msg = f"{source_label} JSON payload must be an object"
        raise ImproperConfigurationError(msg)
    code_val = decoded.get("Code")
    if code_val is not None and str(code_val).strip().lower() != "success":
        msg = f"{source_label} returned non-success status code"
        raise ImproperConfigurationError(msg)
    raw_ak = decoded.get("AccessKeyId")
    raw_sk = decoded.get("SecretAccessKey")
    if not isinstance(raw_ak, str) or not raw_ak.strip() or not isinstance(raw_sk, str) or not raw_sk.strip():
        msg = f"{source_label} response missing non-empty AccessKeyId or SecretAccessKey"
        raise ImproperConfigurationError(msg)
    raw_token = decoded.get("Token")
    if raw_token is None:
        raw_token = decoded.get("SessionToken")
    session_token: str | None = None
    if raw_token is not None:
        if not isinstance(raw_token, str):
            msg = f"{source_label} response field 'Token' must be a string"
            raise ImproperConfigurationError(msg)
        session_token = raw_token.strip() or None
    raw_exp = decoded.get("Expiration")
    expires_at = _parse_iso8601_timestamp(raw_exp, field_name="Expiration") if raw_exp is not None else None
    return _ResolvedAWSCredentials(
        access_key_id=raw_ak.strip(),
        secret_access_key=raw_sk.strip(),
        session_token=session_token,
        expires_at=expires_at,
    )


def _parse_sts_web_identity_xml(raw_xml: bytes) -> _ResolvedAWSCredentials:
    """Parse an AWS STS `AssumeRoleWithWebIdentityResponse` XML document while rejecting DTD declarations."""
    upper_head = raw_xml.upper()
    if b"<!DOCTYPE" in upper_head or b"<!ENTITY" in upper_head:
        msg = "AWS STS XML response must not contain DTD or ENTITY declarations"
        raise ImproperConfigurationError(msg)
    try:
        root = ET.fromstring(raw_xml)
    except ET.ParseError as exc:
        msg = "Malformed AWS STS AssumeRoleWithWebIdentity XML response"
        raise ImproperConfigurationError(msg) from exc

    creds_elem: ET.Element | None = None
    for elem in root.iter():
        local_name = elem.tag.rsplit("}", 1)[-1]
        if local_name == "Credentials":
            creds_elem = elem
            break
    if creds_elem is None:
        msg = "AWS STS XML response missing <Credentials> element"
        raise ImproperConfigurationError(msg)

    fields: dict[str, str] = {}
    for child in creds_elem:
        local_tag = child.tag.rsplit("}", 1)[-1]
        if child.text and child.text.strip():
            fields[local_tag] = child.text.strip()

    ak = fields.get("AccessKeyId", "")
    sk = fields.get("SecretAccessKey", "")
    if not ak or not sk:
        msg = "AWS STS XML <Credentials> missing AccessKeyId or SecretAccessKey"
        raise ImproperConfigurationError(msg)
    st = fields.get("SessionToken") or None
    raw_exp = fields.get("Expiration")
    expires_at = _parse_iso8601_timestamp(raw_exp, field_name="Expiration") if raw_exp is not None else None
    return _ResolvedAWSCredentials(
        access_key_id=ak,
        secret_access_key=sk,
        session_token=st,
        expires_at=expires_at,
    )


def _fetch_sts_web_identity_credentials(
    *,
    token_file: str,
    role_arn: str,
    session_name: str,
    region: str,
    sts_endpoint: str | None,
) -> _ResolvedAWSCredentials:
    """Re-read the Web Identity JWT token file and exchange it via AWS STS `AssumeRoleWithWebIdentity`."""
    web_identity_token = _read_secret_token_file(token_file, label="AWS Web Identity token file")
    raw_url = (
        sts_endpoint
        or (os.environ.get("AWS_ENDPOINT_URL_STS") or "").strip()
        or (os.environ.get("AWS_ENDPOINT_URL") or "").strip()
        or f"https://sts.{region}.amazonaws.com/"
    )
    validated_url = _validate_aws_sts_url(raw_url, field_name="AWS STS endpoint")
    body = urlencode(
        {
            "Action": "AssumeRoleWithWebIdentity",
            "Version": "2011-06-15",
            "RoleArn": role_arn,
            "RoleSessionName": session_name,
            "WebIdentityToken": web_identity_token,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        validated_url,
        data=body,
        headers={
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "text/xml, application/xml",
        },
        method="POST",
    )
    host = (urlsplit(validated_url).hostname or "").lower()
    raw_xml = _open_aws_http_bytes(
        req,
        timeout=_DEFAULT_AWS_HTTP_TIMEOUT_SECONDS,
        bypass_proxy=_should_bypass_proxy(host),
        endpoint_label="AWS STS endpoint",
    )
    return _parse_sts_web_identity_xml(raw_xml)


def _fetch_ecs_container_credentials(
    *, rel_uri: str, full_uri: str, ecs_endpoint: str | None
) -> _ResolvedAWSCredentials:
    """Fetch temporary IAM credentials from an allowlisted ECS or EKS Pod Identity container endpoint."""
    if rel_uri:
        if not rel_uri.startswith("/") or rel_uri.startswith("//"):
            msg = "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI must start with a single '/'"
            raise ImproperConfigurationError(msg)
        base = (ecs_endpoint or _DEFAULT_AWS_ECS_ENDPOINT).rstrip("/")
        candidate_url = f"{base}{rel_uri}"
    else:
        candidate_url = full_uri
    validated_url, bypass_proxy = _validate_ecs_credentials_url(candidate_url)

    headers: dict[str, str] = {"Accept": "application/json"}
    auth_token_file = (os.environ.get("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") or "").strip()
    auth_token_env = (os.environ.get("AWS_CONTAINER_AUTHORIZATION_TOKEN") or "").strip()
    if auth_token_file:
        auth_token = _read_secret_token_file(
            auth_token_file,
            label="AWS container authorization token file",
        )
        if "\r" in auth_token or "\n" in auth_token:
            msg = "AWS container authorization token must not contain CR or LF characters"
            raise ImproperConfigurationError(msg)
        headers["Authorization"] = auth_token
    elif auth_token_env:
        if "\r" in auth_token_env or "\n" in auth_token_env:
            msg = "AWS_CONTAINER_AUTHORIZATION_TOKEN must not contain CR or LF characters"
            raise ImproperConfigurationError(msg)
        headers["Authorization"] = auth_token_env

    req = urllib.request.Request(validated_url, headers=headers, method="GET")
    raw_bytes = _open_aws_http_bytes(
        req,
        timeout=_DEFAULT_AWS_HTTP_TIMEOUT_SECONDS,
        bypass_proxy=bypass_proxy,
        endpoint_label="AWS ECS container credentials endpoint",
    )
    return _parse_aws_credentials_json_bytes(raw_bytes, source_label="AWS ECS container credentials")


def _fetch_ec2_imdsv2_credentials(*, imds_endpoint: str | None) -> _ResolvedAWSCredentials:
    """Acquire temporary IAM role credentials from EC2 IMDSv2 using a 2-step PUT token exchange."""
    if (os.environ.get("AWS_EC2_METADATA_DISABLED") or "").strip().lower() == "true":
        msg = "AWS IAM database token signing requires AWS credentials or a custom signer"
        raise ImproperConfigurationError(msg)

    env_imds = (os.environ.get("AWS_EC2_METADATA_SERVICE_ENDPOINT") or "").strip()
    endpoint_mode = (os.environ.get("AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE") or "").strip().lower()
    default_imds = _DEFAULT_AWS_IMDS_IPV6_ENDPOINT if endpoint_mode == "ipv6" else _DEFAULT_AWS_IMDS_IPV4_ENDPOINT
    base_url = _validate_aws_imds_base_url(
        imds_endpoint or env_imds or default_imds,
        field_name="AWS_EC2_METADATA_SERVICE_ENDPOINT",
    )

    token_req = urllib.request.Request(
        f"{base_url}/latest/api/token",
        headers={"X-aws-ec2-metadata-token-ttl-seconds": "21600"},
        method="PUT",
    )
    try:
        imds_token_bytes = _open_aws_http_bytes(
            token_req,
            timeout=_DEFAULT_AWS_IMDS_TIMEOUT_SECONDS,
            bypass_proxy=True,
            endpoint_label="AWS EC2 IMDSv2 token endpoint",
        )
    except _CredentialResponseRejectedError:
        raise
    except ImproperConfigurationError as exc:
        msg = "AWS IAM database token signing requires AWS credentials or a custom signer"
        raise ImproperConfigurationError(msg) from exc

    imds_token = imds_token_bytes.decode("utf-8", errors="replace").strip()
    if not imds_token or "\r" in imds_token or "\n" in imds_token:
        msg = "AWS EC2 IMDSv2 returned an invalid metadata session token"
        raise ImproperConfigurationError(msg)

    role_list_req = urllib.request.Request(
        f"{base_url}/latest/meta-data/iam/security-credentials/",
        headers={"X-aws-ec2-metadata-token": imds_token},
        method="GET",
    )
    role_list_bytes = _open_aws_http_bytes(
        role_list_req,
        timeout=_DEFAULT_AWS_IMDS_TIMEOUT_SECONDS,
        bypass_proxy=True,
        endpoint_label="AWS EC2 IMDSv2 role discovery endpoint",
    )
    role_lines = [
        line.strip() for line in role_list_bytes.decode("utf-8", errors="replace").splitlines() if line.strip()
    ]
    if not role_lines:
        msg = "AWS EC2 IMDSv2 reported no IAM role attached to instance"
        raise ImproperConfigurationError(msg)
    role_name = role_lines[0]
    if "/" in role_name or "\\" in role_name or ".." in role_name:
        msg = "AWS EC2 IMDSv2 returned an invalid IAM role name"
        raise ImproperConfigurationError(msg)

    creds_req = urllib.request.Request(
        f"{base_url}/latest/meta-data/iam/security-credentials/{quote(role_name, safe='')}",
        headers={
            "X-aws-ec2-metadata-token": imds_token,
            "Accept": "application/json",
        },
        method="GET",
    )
    creds_bytes = _open_aws_http_bytes(
        creds_req,
        timeout=_DEFAULT_AWS_IMDS_TIMEOUT_SECONDS,
        bypass_proxy=True,
        endpoint_label="AWS EC2 IMDSv2 credentials endpoint",
    )
    return _parse_aws_credentials_json_bytes(creds_bytes, source_label="AWS EC2 IMDSv2")


def _resolve_aws_credentials(
    access_key_id: str | None,
    secret_access_key: str | None,
    session_token: str | None,
    *,
    region: str,
    sts_endpoint: str | None = None,
    ecs_endpoint: str | None = None,
    imds_endpoint: str | None = None,
) -> _ResolvedAWSCredentials:
    """Resolve AWS IAM signing credentials through explicit, env, `~/.aws`, STS, ECS, and IMDSv2 chains.

    A profile that pairs `role_arn` with `source_profile` or `credential_source` is an assume-role chain,
    which this resolver does not implement, so it is skipped in favour of the next credential source.
    """
    if access_key_id is not None or secret_access_key is not None:
        resolved_ak = (access_key_id or "").strip()
        resolved_sk = (secret_access_key or "").strip()
        if not resolved_ak or not resolved_sk:
            msg = "AWS IAM database token signing requires both access_key_id and secret_access_key"
            raise ImproperConfigurationError(msg)
        resolved_st = session_token.strip() if session_token and session_token.strip() else None
        return _ResolvedAWSCredentials(
            access_key_id=resolved_ak,
            secret_access_key=resolved_sk,
            session_token=resolved_st,
        )

    env_ak = (os.environ.get("AWS_ACCESS_KEY_ID") or "").strip()
    env_sk = (os.environ.get("AWS_SECRET_ACCESS_KEY") or "").strip()
    if env_ak or env_sk:
        if not env_ak or not env_sk:
            msg = (
                "Incomplete AWS environment credentials: both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are required"
            )
            raise ImproperConfigurationError(msg)
        raw_st = session_token if session_token is not None else os.environ.get("AWS_SESSION_TOKEN")
        resolved_st = raw_st.strip() if raw_st and raw_st.strip() else None
        return _ResolvedAWSCredentials(
            access_key_id=env_ak,
            secret_access_key=env_sk,
            session_token=resolved_st,
        )

    profile_name, profile_vals, found_profile_section = _load_aws_profile_settings()
    if (os.environ.get("AWS_PROFILE") or "").strip() and not found_profile_section:
        msg = f"Configured AWS_PROFILE {profile_name!r} was not found in AWS credentials or config files"
        raise ImproperConfigurationError(msg)

    prof_ak = profile_vals.get("aws_access_key_id", "")
    prof_sk = profile_vals.get("aws_secret_access_key", "")
    if prof_ak or prof_sk:
        if not prof_ak or not prof_sk:
            msg = f"Incomplete AWS profile {profile_name!r}: both aws_access_key_id and aws_secret_access_key are required"
            raise ImproperConfigurationError(msg)
        prof_st = profile_vals.get("aws_session_token") or None
        return _ResolvedAWSCredentials(
            access_key_id=prof_ak,
            secret_access_key=prof_sk,
            session_token=prof_st,
        )

    prof_web_tok = profile_vals.get("web_identity_token_file", "")
    prof_role_arn = profile_vals.get("role_arn", "")
    is_assume_role_profile = (
        bool(prof_role_arn)
        and not prof_web_tok
        and ("source_profile" in profile_vals or "credential_source" in profile_vals)
    )
    if (prof_web_tok or prof_role_arn) and not is_assume_role_profile:
        if not prof_web_tok or not prof_role_arn:
            msg = f"AWS profile {profile_name!r} Web Identity requires both web_identity_token_file and role_arn"
            raise ImproperConfigurationError(msg)
        prof_session = profile_vals.get("role_session_name") or f"vertebra-db-{os.getpid()}"
        return _fetch_sts_web_identity_credentials(
            token_file=prof_web_tok,
            role_arn=prof_role_arn,
            session_name=prof_session,
            region=region,
            sts_endpoint=sts_endpoint,
        )

    env_web_tok = (os.environ.get("AWS_WEB_IDENTITY_TOKEN_FILE") or "").strip()
    env_role_arn = (os.environ.get("AWS_ROLE_ARN") or "").strip()
    if env_web_tok or env_role_arn:
        if not env_web_tok or not env_role_arn:
            msg = "AWS Web Identity authentication requires both AWS_WEB_IDENTITY_TOKEN_FILE and AWS_ROLE_ARN"
            raise ImproperConfigurationError(msg)
        env_session = (os.environ.get("AWS_ROLE_SESSION_NAME") or "").strip() or f"vertebra-db-{os.getpid()}"
        return _fetch_sts_web_identity_credentials(
            token_file=env_web_tok,
            role_arn=env_role_arn,
            session_name=env_session,
            region=region,
            sts_endpoint=sts_endpoint,
        )

    rel_uri = (os.environ.get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") or "").strip()
    full_uri = (os.environ.get("AWS_CONTAINER_CREDENTIALS_FULL_URI") or "").strip()
    if rel_uri or full_uri:
        return _fetch_ecs_container_credentials(rel_uri=rel_uri, full_uri=full_uri, ecs_endpoint=ecs_endpoint)

    return _fetch_ec2_imdsv2_credentials(imds_endpoint=imds_endpoint)


def _sign_sigv4_presigned_token(
    *,
    host_header: str,
    region: str,
    service: str,
    action: str,
    ttl_seconds: int,
    now_ts: float,
    access_key_id: str,
    secret_access_key: str,
    session_token: str | None,
    db_user: str | None = None,
) -> str:
    """Sign an AWS SigV4 presigned GET token URL with scheme prefix omitted."""
    dt = datetime.fromtimestamp(now_ts, tz=UTC)
    amz_date = dt.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = dt.strftime("%Y%m%d")
    credential_scope = f"{date_stamp}/{region}/{service}/aws4_request"

    params: list[tuple[str, str]] = [
        ("Action", action),
        ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
        ("X-Amz-Credential", f"{access_key_id}/{credential_scope}"),
        ("X-Amz-Date", amz_date),
        ("X-Amz-Expires", str(ttl_seconds)),
        ("X-Amz-SignedHeaders", "host"),
    ]
    if db_user is not None:
        params.append(("DBUser", db_user))
    if session_token:
        params.append(("X-Amz-Security-Token", session_token))

    encoded_pairs = sorted((quote(k, safe="-._~"), quote(v, safe="-._~")) for k, v in params)
    canonical_query = "&".join(f"{k}={v}" for k, v in encoded_pairs)
    payload_hash = hashlib.sha256(b"").hexdigest()
    canonical_request = f"GET\n/\n{canonical_query}\nhost:{host_header}\n\nhost\n{payload_hash}"
    hashed_canonical = hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()
    string_to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{hashed_canonical}"

    k_date = hmac.new(f"AWS4{secret_access_key}".encode(), date_stamp.encode("utf-8"), hashlib.sha256).digest()
    k_region = hmac.new(k_date, region.encode("utf-8"), hashlib.sha256).digest()
    k_service = hmac.new(k_region, service.encode("utf-8"), hashlib.sha256).digest()
    k_signing = hmac.new(k_service, b"aws4_request", hashlib.sha256).digest()
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{host_header}/?{canonical_query}&X-Amz-Signature={signature}"


def _invoke_custom_signer(signer: Callable[..., Any], context: dict[str, Any]) -> Any:
    """Invoke a custom signer callable adapting cleanly to zero-arg, keyword, or dict signatures."""
    sig = inspect.signature(signer)
    params = sig.parameters
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return signer(**context)
    if not params:
        return signer()
    matched_kwargs = {name: context[name] for name in params if name in context}
    required_params = [
        p
        for p in params.values()
        if p.default is inspect.Parameter.empty
        and p.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
    ]
    if all(p.name in matched_kwargs for p in required_params):
        return signer(**matched_kwargs)
    if len(required_params) == 1 and required_params[0].kind in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        return signer(context)
    return signer(**matched_kwargs)


def _normalize_signed_token(raw_token: Any) -> str:
    """Validate a signed token string and strip any leading HTTP/HTTPS scheme prefix."""
    if not isinstance(raw_token, str):
        msg = f"Signed IAM token must be a string, got {type(raw_token).__name__}"
        raise ImproperConfigurationError(msg)
    cleaned = _strip_url_scheme(raw_token)
    if not cleaned:
        msg = "Signed IAM token cannot be empty"
        raise ImproperConfigurationError(msg)
    return cleaned


def _ambient_aws_region() -> str | None:
    """Return `AWS_REGION` or `AWS_DEFAULT_REGION` when set in the process environment."""
    raw = (os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "").strip()
    return raw or None


class _BaseAWSRDSDialer(_BaseTokenDialerMixin):
    """Shared metadata, RDS Root CA `verify-full` TLS context, and SigV4 IAM token provider wrapper."""

    __slots__ = (
        "_ca_pem",
        "_database",
        "_engine",
        "_native",
        "_ssl_context",
        "_token_provider",
    )

    _native: AWSRDSDialer
    _ca_pem: str | None
    _token_provider: DatabaseTokenProvider

    def __init__(
        self,
        endpoint_host: str | AWSRDSDialer,
        *,
        port: int | None = None,
        region: str | None = None,
        username: str | None = None,
        database: str | None = None,
        engine: str | None = None,
        token_provider: AWSRDSIAMTokenProvider | DatabaseTokenProvider | None = None,
        ca_pem: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        session_token: str | None = None,
        sts_endpoint: str | None = None,
        ecs_endpoint: str | None = None,
        imds_endpoint: str | None = None,
        refresh_margin_seconds: float = 60.0,
        token_ttl_seconds: int = 900,
        clock: Callable[[], float] | None = None,
        signer: Callable[..., Any] | None = None,
    ) -> None:
        if port is not None:
            validate_dialer_port(port)
        raw_provider: Any = token_provider
        if raw_provider is not None and not isinstance(raw_provider, DatabaseTokenProvider):
            msg = "token_provider must implement DatabaseTokenProvider"
            raise ImproperConfigurationError(msg)

        provisional_engine = self._normalize_rds_engine(engine, default_from_port=port) if engine is not None else None
        provider_user = getattr(token_provider, "username", None) if token_provider is not None else None
        provider_region = getattr(token_provider, "region", None) if token_provider is not None else None

        if isinstance(endpoint_host, AWSRDSDialer):
            if port is None and region is None and username is None:
                native = endpoint_host
            else:
                resolved_user = (
                    username
                    if username is not None
                    else (str(provider_user) if provider_user else endpoint_host.username)
                )
                try:
                    native = AWSRDSDialer(
                        endpoint_host.endpoint_host,
                        port=port if port is not None else endpoint_host.port,
                        region=region if region is not None else endpoint_host.region,
                        username=resolved_user,
                    )
                except ValueError as exc:
                    raise ImproperConfigurationError(str(exc)) from exc
        else:
            target_engine = (
                provisional_engine
                if provisional_engine is not None
                else self._normalize_rds_engine(
                    None,
                    default_from_port=port if port is not None else self._embedded_port(endpoint_host),
                )
            )
            effective_port = port
            if effective_port is None and target_engine == "mysql" and not self._has_embedded_port(endpoint_host):
                effective_port = 3306
            effective_user = (
                username
                if username is not None
                else (str(provider_user) if provider_user else ("admin" if target_engine == "mysql" else "postgres"))
            )
            effective_region = region if region is not None else (str(provider_region) if provider_region else None)
            lower_host = endpoint_host.lower()
            if (
                effective_region is None
                and not lower_host.endswith((".rds.amazonaws.com", ".rds.amazonaws.com.cn"))
                and lower_host not in {"rds.amazonaws.com", "rds.amazonaws.com.cn"}
            ):
                effective_region = _ambient_aws_region()
            try:
                native = AWSRDSDialer(
                    endpoint_host,
                    port=effective_port,
                    region=effective_region,
                    username=effective_user,
                )
            except ValueError as exc:
                raise ImproperConfigurationError(str(exc)) from exc

        resolved_engine = (
            provisional_engine
            if provisional_engine is not None
            else self._normalize_rds_engine(None, default_from_port=native.port)
        )
        resolved_db = (
            validate_dialer_non_empty(database, field_name="database")
            if database is not None
            else ("mysql" if resolved_engine == "mysql" else "postgres")
        )
        effective_ca_pem = aws_rds_root_ca_pem() if ca_pem is None else ca_pem
        ssl_ctx = build_verify_full_tls_context(effective_ca_pem)

        resolved_provider: DatabaseTokenProvider = (
            token_provider
            if token_provider is not None
            else AWSRDSIAMTokenProvider(
                endpoint_host=native.endpoint_host,
                port=native.port,
                region=native.region,
                username=native.username,
                access_key_id=access_key_id,
                secret_access_key=secret_access_key,
                session_token=session_token,
                sts_endpoint=sts_endpoint,
                ecs_endpoint=ecs_endpoint,
                imds_endpoint=imds_endpoint,
                refresh_margin_seconds=refresh_margin_seconds,
                token_ttl_seconds=token_ttl_seconds,
                clock=clock,
                signer=signer,
            )
        )

        self._native = native
        self._engine = resolved_engine
        self._database = resolved_db
        self._ca_pem = effective_ca_pem
        self._ssl_context = ssl_ctx
        self._token_provider = resolved_provider

    def __repr__(self) -> str:
        """Return a redacted representation omitting IAM credentials and cached tokens."""
        return (
            f"{type(self).__name__}(endpoint_host={self.endpoint_host!r}, port={self.port!r}, "
            f"region={self.region!r}, username={self.username!r}, engine={self._engine!r})"
        )

    @property
    def native_dialer(self) -> AWSRDSDialer:
        """Return the underlying Rust `AWSRDSDialer` metadata instance."""
        return self._native

    @property
    def region(self) -> str:
        """Return the resolved AWS signing region."""
        return self._native.region

    @property
    def username(self) -> str:
        """Return the IAM database username."""
        return self._native.username

    @property
    def engine(self) -> str:
        """Return the normalized database engine (`'postgres'` or `'mysql'`)."""
        return self._engine

    @property
    def is_cluster_endpoint(self) -> bool:
        """Return True when the endpoint is an Aurora cluster writer or reader endpoint."""
        return self._native.is_cluster_endpoint

    @property
    def is_proxy_endpoint(self) -> bool:
        """Return True when the endpoint is an Amazon RDS Proxy endpoint."""
        return self._native.is_proxy_endpoint

    @property
    def ca_pem(self) -> str:
        """Return the active Root CA PEM bundle (`aws_rds_root_ca_pem()` by default)."""
        assert self._ca_pem is not None
        return self._ca_pem

    @property
    def token_provider(self) -> DatabaseTokenProvider:
        """Return the `DatabaseTokenProvider` minting short-lived RDS IAM tokens."""
        return self._token_provider

    def connection_kwargs(self, *, database: str | None = None, **overrides: Any) -> dict[str, Any]:
        """Return driver-ready `PostgreSQLConfig` or `MySQLConfig` keyword arguments."""
        db_name = validate_dialer_non_empty(database, field_name="database") if database is not None else self._database
        url_host = format_dialer_url_host(self.endpoint_host)
        escaped_user = quote(self.username, safe="")
        escaped_db = quote(db_name, safe="")
        if self._engine == "mysql":
            kwargs: dict[str, Any] = {
                "dsn": f"mysql://{escaped_user}@{url_host}:{self.port}/{escaped_db}?ssl_mode=verify-full",
                "host": self.endpoint_host,
                "port": self.port,
                "user": self.username,
                "database": db_name,
                "ssl_mode": "verify-full",
                "ssl_ca": self._ca_pem,
                "token_provider": self._token_provider,
            }
        else:
            kwargs = {
                "dsn": f"postgresql://{escaped_user}@{url_host}:{self.port}/{escaped_db}?sslmode=verify-full",
                "token_provider": self._token_provider,
                "ca_pem": self._ca_pem,
            }
        kwargs.update(overrides)
        return kwargs

    @staticmethod
    def _normalize_rds_engine(engine: str | None, *, default_from_port: int | None = None) -> str:
        """Normalize an AWS RDS engine identifier to `'postgres'` or `'mysql'`."""
        if engine is None:
            return "mysql" if default_from_port == 3306 else "postgres"
        lowered = validate_dialer_non_empty(engine, field_name="engine").lower()
        if lowered in _POSTGRES_ENGINE_ALIASES:
            return "postgres"
        if lowered in _MYSQL_ENGINE_ALIASES:
            return "mysql"
        msg = f"Unsupported AWS RDS engine {engine!r}; expected 'postgres' or 'mysql'"
        raise ImproperConfigurationError(msg)

    @staticmethod
    def _has_embedded_port(endpoint_host: str) -> bool:
        """Return True when an endpoint string explicitly embeds a `:port` suffix."""
        if endpoint_host.startswith("["):
            return "]:" in endpoint_host
        return endpoint_host.count(":") == 1

    @classmethod
    def _embedded_port(cls, endpoint_host: str) -> int | None:
        """Return the numeric `:port` suffix embedded in an endpoint string, or `None` when absent."""
        if not cls._has_embedded_port(endpoint_host):
            return None
        raw_port = endpoint_host.rpartition(":")[2]
        return int(raw_port) if raw_port.isascii() and raw_port.isdigit() else None


class SyncAWSRDSDialer(_SyncTokenDialerMixin, _BaseAWSRDSDialer):
    """Synchronous AWS RDS, Aurora, and RDS Proxy `verify-full` TLS and SigV4 IAM dialer."""

    __slots__ = ()


class AsyncAWSRDSDialer(_AsyncTokenDialerMixin, _BaseAWSRDSDialer):
    """Asynchronous AWS RDS, Aurora, and RDS Proxy `verify-full` TLS and SigV4 IAM dialer."""

    __slots__ = ()


class _BaseAWSAuroraDSQLDialer(_BaseTokenDialerMixin):
    """Shared metadata, WebPKI `verify-full` TLS context, and SigV4 `dsql` token provider wrapper."""

    __slots__ = (
        "_ca_pem",
        "_database",
        "_native",
        "_ssl_context",
        "_token_provider",
        "_username",
    )

    _native: AWSAuroraDSQLDialer
    _token_provider: DatabaseTokenProvider

    def __init__(
        self,
        endpoint_host: str | AWSAuroraDSQLDialer,
        *,
        port: int | None = None,
        region: str | None = None,
        admin: bool | None = None,
        username: str | None = None,
        database: str = "postgres",
        token_provider: AWSAuroraDSQLIAMTokenProvider | DatabaseTokenProvider | None = None,
        ca_pem: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        session_token: str | None = None,
        sts_endpoint: str | None = None,
        ecs_endpoint: str | None = None,
        imds_endpoint: str | None = None,
        refresh_margin_seconds: float = 60.0,
        token_ttl_seconds: int = 900,
        clock: Callable[[], float] | None = None,
        signer: Callable[..., Any] | None = None,
    ) -> None:
        if port is not None:
            validate_dialer_port(port)
        raw_provider: Any = token_provider
        if raw_provider is not None and not isinstance(raw_provider, DatabaseTokenProvider):
            msg = "token_provider must implement DatabaseTokenProvider"
            raise ImproperConfigurationError(msg)

        provider_region = getattr(token_provider, "region", None) if token_provider is not None else None
        effective_admin = self._resolve_admin(admin, endpoint_host, token_provider)

        if isinstance(endpoint_host, AWSAuroraDSQLDialer):
            if port is None and region is None:
                native = endpoint_host
            else:
                try:
                    native = AWSAuroraDSQLDialer(
                        endpoint_host.endpoint_host,
                        port=port if port is not None else endpoint_host.port,
                        region=region if region is not None else endpoint_host.region,
                        admin=effective_admin,
                    )
                except ValueError as exc:
                    raise ImproperConfigurationError(str(exc)) from exc
        else:
            effective_region = region if region is not None else (str(provider_region) if provider_region else None)
            lower_host = endpoint_host.lower()
            if effective_region is None and not lower_host.endswith(".on.aws") and lower_host != "on.aws":
                effective_region = _ambient_aws_region()
            try:
                native = AWSAuroraDSQLDialer(
                    endpoint_host,
                    port=port,
                    region=effective_region,
                    admin=effective_admin,
                )
            except ValueError as exc:
                raise ImproperConfigurationError(str(exc)) from exc

        resolved_user = (
            validate_dialer_non_empty(username, field_name="username")
            if username is not None
            else ("admin" if native.admin else "postgres")
        )
        resolved_db = validate_dialer_non_empty(database, field_name="database")
        ssl_ctx = build_verify_full_tls_context(ca_pem)

        resolved_provider: DatabaseTokenProvider = (
            token_provider
            if token_provider is not None
            else AWSAuroraDSQLIAMTokenProvider(
                hostname=native.hostname,
                region=native.region,
                admin=native.admin,
                access_key_id=access_key_id,
                secret_access_key=secret_access_key,
                session_token=session_token,
                sts_endpoint=sts_endpoint,
                ecs_endpoint=ecs_endpoint,
                imds_endpoint=imds_endpoint,
                refresh_margin_seconds=refresh_margin_seconds,
                token_ttl_seconds=token_ttl_seconds,
                clock=clock,
                signer=signer,
            )
        )

        self._native = native
        self._username = resolved_user
        self._database = resolved_db
        self._ca_pem = ca_pem
        self._ssl_context = ssl_ctx
        self._token_provider = resolved_provider

    def __repr__(self) -> str:
        """Return a redacted representation omitting IAM credentials and cached tokens."""
        return (
            f"{type(self).__name__}(endpoint_host={self.endpoint_host!r}, port={self.port!r}, "
            f"region={self.region!r}, admin={self.admin!r})"
        )

    @property
    def native_dialer(self) -> AWSAuroraDSQLDialer:
        """Return the underlying Rust `AWSAuroraDSQLDialer` metadata instance."""
        return self._native

    @property
    def hostname(self) -> str:
        """Alias for `endpoint_host` matching `AWSAuroraDSQLIAMTokenProvider`."""
        return self._native.hostname

    @property
    def region(self) -> str:
        """Return the resolved AWS signing region."""
        return self._native.region

    @property
    def cluster_id(self) -> str | None:
        """Return the parsed Aurora DSQL cluster identifier when inferred from `.on.aws`."""
        return self._native.cluster_id

    @property
    def admin(self) -> bool:
        """Return True when minting `DbConnectAdmin` tokens."""
        return self._native.admin

    @property
    def action(self) -> str:
        """Return the SigV4 `dsql` action (`'DbConnect'` or `'DbConnectAdmin'`)."""
        return self._native.action

    @property
    def username(self) -> str:
        """Return the PostgreSQL role name used in `connection_kwargs()`."""
        return self._username

    @property
    def ca_pem(self) -> str | None:
        """Return the custom Root CA PEM override, or `None` when using system WebPKI roots."""
        return self._ca_pem

    @property
    def token_provider(self) -> DatabaseTokenProvider:
        """Return the `DatabaseTokenProvider` minting Aurora DSQL IAM tokens."""
        return self._token_provider

    def connection_kwargs(self, *, database: str | None = None, **overrides: Any) -> dict[str, Any]:
        """Return driver-ready `PostgreSQLConfig` keyword arguments for Aurora DSQL."""
        db_name = validate_dialer_non_empty(database, field_name="database") if database is not None else self._database
        url_host = format_dialer_url_host(self.endpoint_host)
        escaped_user = quote(self._username, safe="")
        escaped_db = quote(db_name, safe="")
        kwargs: dict[str, Any] = {
            "dsn": f"postgresql://{escaped_user}@{url_host}:{self.port}/{escaped_db}?sslmode=verify-full",
            "token_provider": self._token_provider,
        }
        if self._ca_pem is not None:
            kwargs["ca_pem"] = self._ca_pem
        kwargs.update(overrides)
        return kwargs

    @staticmethod
    def _resolve_admin(
        admin: bool | None,
        endpoint_host: str | AWSAuroraDSQLDialer,
        token_provider: DatabaseTokenProvider | None,
    ) -> bool:
        """Return the `admin` flag agreed by the argument, a wrapped native dialer, and a DSQL token provider.

        An omitted `admin` follows the wrapped dialer, then the token provider, then `False`. Sources that
        disagree raise instead of letting one silently win, because the flag selects the signed action.
        """
        declared: dict[str, bool] = {}
        if admin is not None:
            declared["admin argument"] = admin
        if isinstance(endpoint_host, AWSAuroraDSQLDialer):
            declared["wrapped AWSAuroraDSQLDialer"] = endpoint_host.admin
        if isinstance(token_provider, AWSAuroraDSQLIAMTokenProvider):
            declared["token_provider"] = token_provider.admin
        if len(set(declared.values())) > 1:
            detail = ", ".join(f"{source} admin={value}" for source, value in declared.items())
            msg = f"Conflicting Aurora DSQL admin settings: {detail}"
            raise ImproperConfigurationError(msg)
        return next(iter(declared.values()), False)


class SyncAWSAuroraDSQLDialer(_SyncTokenDialerMixin, _BaseAWSAuroraDSQLDialer):
    """Synchronous AWS Aurora DSQL `verify-full` TLS and SigV4 IAM dialer."""

    __slots__ = ()


class AsyncAWSAuroraDSQLDialer(_AsyncTokenDialerMixin, _BaseAWSAuroraDSQLDialer):
    """Asynchronous AWS Aurora DSQL `verify-full` TLS and SigV4 IAM dialer."""

    __slots__ = ()
