"""Shared HTTP validation, redirect refusal, timing, and file helpers for cloud database auth."""

from __future__ import annotations

import configparser
import ipaddress
import math
import os
import re
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import urlsplit

from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from http.client import HTTPMessage
    from typing import IO

__all__ = (
    "_normalize_host",
    "_parse_iso8601_timestamp",
    "_read_credential_response",
    "_read_secret_token_file",
    "_validate_aws_imds_base_url",
    "_validate_aws_sts_url",
    "_validate_azure_authority_host",
    "_validate_ecs_credentials_url",
    "_validate_tenant_id",
    "_validate_timing_bounds",
    "is_loopback_host",
)


def is_loopback_host(host: str) -> bool:
    """Return True when `host` is syntactically `localhost` or an IPv4/IPv6 loopback literal.

    A `%zone` suffix is accepted only on an IPv6 literal, so a hostname containing `%` is never loopback.
    """
    cleaned = host.strip().lower()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    if cleaned in {"localhost", "localhost."}:
        return True
    try:
        addr = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if addr.is_loopback:
        return True
    return isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None and addr.ipv4_mapped.is_loopback


_MAX_CREDENTIAL_RESPONSE_BYTES: Final[int] = 1024 * 1024
_AWS_ECS_LINK_LOCAL_HOSTS: Final[frozenset[str]] = frozenset({"169.254.170.2", "169.254.170.23"})
_AWS_IMDS_LINK_LOCAL_HOSTS: Final[frozenset[str]] = frozenset({"169.254.169.254"})
_AWS_IPV6_METADATA_NETWORK: Final[ipaddress.IPv6Network] = ipaddress.IPv6Network("fd00:ec2::/32")
_VALID_TENANT_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._-]+$")


class _CredentialResponseRejectedError(ImproperConfigurationError):
    """Raised when a credential endpoint answers with a redirect or an oversized body."""


class _RefuseRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Redirect handler that fails closed so credential headers and bodies never reach a second host."""

    def __init__(self, endpoint_label: str) -> None:
        self._endpoint_label = endpoint_label

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: HTTPMessage,
        newurl: str,
    ) -> urllib.request.Request | None:
        """Refuse every redirect without contacting or naming the redirect target."""
        fp.close()
        error_msg = (
            f"{self._endpoint_label} answered with an HTTP {code} redirect; credential requests never follow redirects"
        )
        raise _CredentialResponseRejectedError(error_msg)


def _strip_url_scheme(raw: str) -> str:
    """Strip an `https://` or `http://` scheme prefix without modifying the remainder."""
    stripped = raw.strip()
    lowered = stripped.lower()
    if lowered.startswith("https://"):
        return stripped[8:]
    if lowered.startswith("http://"):
        return stripped[7:]
    return stripped


def _normalize_host(raw: str, *, field_name: str) -> str:
    """Normalize a hostname by stripping URL scheme prefixes and trailing slashes."""
    host = _strip_url_scheme(raw).rstrip("/")
    if not host or "/" in host:
        msg = f"{field_name} must be a non-empty hostname without path segments"
        raise ImproperConfigurationError(msg)
    return host


def _should_bypass_proxy(host: str) -> bool:
    """Return True when `host` is a loopback, link-local, or EC2 IPv6 metadata address."""
    if is_loopback_host(host):
        return True
    cleaned = host.strip().lower()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    try:
        ip = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if ip.is_link_local:
        return True
    return isinstance(ip, ipaddress.IPv6Address) and ip in _AWS_IPV6_METADATA_NETWORK


def _validate_http_url(raw: str, *, field_name: str) -> str:
    """Validate and normalize an HTTP or HTTPS endpoint URL."""
    normalized = raw.strip()
    parsed = urlsplit(normalized)
    if not normalized or parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        msg = f"{field_name} must be a valid HTTP or HTTPS URL"
        raise ImproperConfigurationError(msg)
    return normalized


def _require_https_unless_loopback(normalized: str, *, field_name: str) -> str:
    """Reject a plain-HTTP URL whose host is not a local loopback endpoint."""
    parsed = urlsplit(normalized)
    if parsed.scheme.lower() == "http" and not is_loopback_host((parsed.hostname or "").lower()):
        msg = f"{field_name} must use HTTPS unless targeting a local loopback endpoint"
        raise ImproperConfigurationError(msg)
    return normalized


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


def _read_secret_token_file(file_path: str, *, label: str) -> str:
    """Read a non-empty bearer or federated assertion token from disk without caching or leaking contents."""
    try:
        raw = Path(file_path).expanduser().read_text(encoding="utf-8")
    except OSError as exc:
        msg = f"Failed to read {label}"
        raise ImproperConfigurationError(msg) from exc
    cleaned = raw.strip()
    if not cleaned:
        msg = f"{label} cannot be empty"
        raise ImproperConfigurationError(msg)
    return cleaned


def _parse_iso8601_timestamp(raw: Any, *, field_name: str) -> float:
    """Parse an ISO-8601 UTC timestamp string or positive epoch number into a finite UTC epoch float."""
    if isinstance(raw, bool):
        msg = f"Credential response field '{field_name}' must be a valid timestamp"
        raise ImproperConfigurationError(msg)
    if isinstance(raw, int | float):
        ts = float(raw)
        if not math.isfinite(ts) or ts <= 0:
            msg = f"Credential response field '{field_name}' must be finite and positive"
            raise ImproperConfigurationError(msg)
        return ts
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            msg = f"Credential response field '{field_name}' cannot be empty"
            raise ImproperConfigurationError(msg)
        try:
            dt = datetime.fromisoformat(stripped)
        except ValueError as exc:
            msg = f"Credential response field '{field_name}' must be a valid ISO-8601 timestamp"
            raise ImproperConfigurationError(msg) from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        ts = dt.timestamp()
        if not math.isfinite(ts) or ts <= 0:
            msg = f"Credential response field '{field_name}' must be finite and positive"
            raise ImproperConfigurationError(msg)
        return ts
    msg = f"Credential response field '{field_name}' must be a valid timestamp"
    raise ImproperConfigurationError(msg)


def _read_credential_response(
    req: urllib.request.Request,
    *,
    timeout: float,
    bypass_proxy: bool,
    endpoint_label: str,
) -> bytes:
    """Send one credential HTTP request that refuses redirects and reads at most the response size cap."""
    handlers: list[urllib.request.BaseHandler] = [_RefuseRedirectHandler(endpoint_label)]
    if bypass_proxy:
        handlers.append(urllib.request.ProxyHandler({}))
    opener = urllib.request.build_opener(*handlers)
    with opener.open(req, timeout=timeout) as resp:
        raw_bytes = bytes(resp.read(_MAX_CREDENTIAL_RESPONSE_BYTES + 1))
    if len(raw_bytes) > _MAX_CREDENTIAL_RESPONSE_BYTES:
        msg = f"{endpoint_label} response exceeds the {_MAX_CREDENTIAL_RESPONSE_BYTES}-byte limit"
        raise _CredentialResponseRejectedError(msg)
    return raw_bytes
