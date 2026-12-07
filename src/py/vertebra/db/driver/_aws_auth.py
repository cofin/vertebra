"""AWS RDS and Aurora DSQL SigV4 IAM database token providers and credential resolvers."""

from __future__ import annotations

import hashlib
import hmac
import inspect
import os
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Final
from urllib.parse import quote, urlencode, urlsplit

import anyio
import msgspec

from vertebra.db.driver._auth_http import (
    _CredentialResponseRejectedError,
    _load_aws_profile_settings,
    _normalize_host,
    _parse_iso8601_timestamp,
    _read_credential_response,
    _read_secret_token_file,
    _should_bypass_proxy,
    _strip_url_scheme,
    _validate_aws_imds_base_url,
    _validate_aws_sts_url,
    _validate_ecs_credentials_url,
    _validate_timing_bounds,
)
from vertebra.db.driver._cloud_auth import (
    TokenSnapshot,
    _reject_awaitable,
    _resolve_snapshot_async,
    _resolve_snapshot_sync,
    _TokenCacheSlot,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json

__all__ = (
    "AwsAuroraDsqlIamTokenProvider",
    "AwsRdsIamTokenProvider",
)

_MAX_RDS_IAM_TTL_SECONDS: Final[int] = 900


class _BaseAwsSigV4TokenProvider(msgspec.Struct, frozen=True, kw_only=True, dict=True):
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


class AwsRdsIamTokenProvider(_BaseAwsSigV4TokenProvider, frozen=True, kw_only=True, dict=True):
    """AWS RDS IAM database authentication token provider using SigV4 `rds-db` presigned URLs."""

    endpoint_host: str
    username: str
    port: int = 5432

    def __post_init__(self) -> None:
        """Normalize host, validate RDS token bounds and endpoints, and initialize cache state."""
        normalized_host = _normalize_host(self.endpoint_host, field_name="endpoint_host")
        if normalized_host != self.endpoint_host:
            msgspec.structs.force_setattr(self, "endpoint_host", normalized_host)
        port: object = self.port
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
            f"AwsRdsIamTokenProvider(endpoint_host={self.endpoint_host!r}, port={self.port!r}, "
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


class AwsAuroraDsqlIamTokenProvider(_BaseAwsSigV4TokenProvider, frozen=True, kw_only=True, dict=True):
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
            f"AwsAuroraDsqlIamTokenProvider(hostname={self.hostname!r}, region={self.region!r}, "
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


_MAX_DSQL_IAM_TTL_SECONDS: Final[int] = 604_800
_DEFAULT_AWS_HTTP_TIMEOUT_SECONDS: Final[float] = 5.0
_DEFAULT_AWS_IMDS_TIMEOUT_SECONDS: Final[float] = 1.0
_DEFAULT_AWS_ECS_ENDPOINT: Final[str] = "http://169.254.170.2"
_DEFAULT_AWS_IMDS_IPV4_ENDPOINT: Final[str] = "http://169.254.169.254"
_DEFAULT_AWS_IMDS_IPV6_ENDPOINT: Final[str] = "http://[fd00:ec2::254]"


class _ResolvedAwsCredentials(msgspec.Struct, frozen=True, gc=False, kw_only=True):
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


def _parse_aws_credentials_json_bytes(raw_bytes: bytes, *, source_label: str) -> _ResolvedAwsCredentials:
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
    return _ResolvedAwsCredentials(
        access_key_id=raw_ak.strip(),
        secret_access_key=raw_sk.strip(),
        session_token=session_token,
        expires_at=expires_at,
    )


def _parse_sts_web_identity_xml(raw_xml: bytes) -> _ResolvedAwsCredentials:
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
    return _ResolvedAwsCredentials(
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
) -> _ResolvedAwsCredentials:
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
) -> _ResolvedAwsCredentials:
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


def _fetch_ec2_imdsv2_credentials(*, imds_endpoint: str | None) -> _ResolvedAwsCredentials:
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
) -> _ResolvedAwsCredentials:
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
        return _ResolvedAwsCredentials(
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
        return _ResolvedAwsCredentials(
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
        return _ResolvedAwsCredentials(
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
