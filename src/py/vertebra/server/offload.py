"""Framework-neutral offload specs, CORS/OpenAPI evaluators, and worker offload detection."""

import base64
import contextvars
import os
import re
from collections.abc import AsyncIterable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra._vertebra import Response
from vertebra.telemetry.logger import RequestLoggingOffloadSpec
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.server.responses.streaming import PendingStream

__all__ = (
    "AllowedHostsOffloadSpec",
    "CompressionOffloadSpec",
    "CorsOffloadSpec",
    "JwksOffloadSpec",
    "OffloadPlan",
    "OpenApiOffloadSpec",
    "ProxyHeadersOffloadSpec",
    "RequestLoggingOffloadSpec",
    "StaticMountOffloadSpec",
    "decode_ingress_jwt_claims",
    "evaluate_cors_preflight",
    "evaluate_cors_response_headers",
    "evaluate_openapi_cache_request",
    "is_rust_offload_active",
    "register_middleware_stream_response",
)

_PENDING_STREAM: contextvars.ContextVar["PendingStream | None"] = contextvars.ContextVar(
    "_vertebra_pending_stream",
    default=None,
)

_TRUTHY_FLAGS: frozenset[str] = frozenset({"1", "true", "yes", "on"})
_FALSY_FLAGS: frozenset[str] = frozenset({"0", "false", "no", "off"})
_DEFAULT_JWKS_ALGORITHMS: tuple[str, ...] = ("RS256", "ES256", "EdDSA")
_DEFAULT_JWKS_EXCLUDE_PATHS: tuple[str, ...] = (
    "/healthz",
    "/readyz",
    "/livez",
    "/statusz",
    "/varz",
    "/rpcz",
    "/taskz",
    "/brokerz",
)


class CompressionOffloadSpec(msgspec.Struct, frozen=True, gc=False):
    """Framework-neutral compression configuration for Rust vertebra-http."""

    backend: str
    minimum_size: int
    gzip_compress_level: int
    brotli_quality: int
    zstd_level: int
    exclude_patterns: tuple[str, ...]
    exclude_opt_key: str | None
    excluded_paths: tuple[str, ...]
    exclude_content_types: tuple[str, ...] = ()


class CorsOffloadSpec(msgspec.Struct, frozen=True, gc=False):
    """Framework-neutral CORS configuration for Rust vertebra-http."""

    allow_origins: tuple[str, ...]
    allow_methods: tuple[str, ...]
    allow_headers: tuple[str, ...]
    allow_credentials: bool
    expose_headers: tuple[str, ...]
    max_age: int
    allow_origin_regex: str | None = None


class StaticMountOffloadSpec(msgspec.Struct, frozen=True):
    """Framework-neutral static file mount specification for Rust asset serving."""

    path_prefix: str
    directories: tuple[str, ...]
    html_mode: bool
    send_as_attachment: bool
    headers: dict[str, str]
    follow_symlinks: bool = False
    exclude_prefixes: tuple[str, ...] = ()
    precompressed: bool = True
    immutable_max_age: int = 31_536_000
    default_max_age: int = 0


class OpenApiOffloadSpec(msgspec.Struct, frozen=True, gc=False):
    """Pre-rendered OpenAPI JSON payload and ETag for zero-GIL Rust serving."""

    schema_path: str
    body: bytes
    etag: str
    content_type: str = "application/vnd.oai.openapi+json"


class ProxyHeadersOffloadSpec(msgspec.Struct, frozen=True, gc=False):
    """Framework-neutral reverse-proxy header forwarding specification for Rust vertebra-http."""

    trusted_hosts: tuple[str, ...] = ()
    trusted_proxy_hops: int | None = None
    strip_untrusted: bool = True


class AllowedHostsOffloadSpec(msgspec.Struct, frozen=True, gc=False):
    """Framework-neutral allowed Host header validation specification for Rust vertebra-http."""

    allowed_hosts: tuple[str, ...] = ()
    exclude_paths: tuple[str, ...] = ()
    www_redirect: bool = True
    redirect_domains: tuple[str, ...] = ()


class JwksOffloadSpec(msgspec.Struct, frozen=True, gc=False):
    """Framework-neutral inbound Bearer JWKS verification specification for Rust vertebra-http."""

    jwks_uri: str | None = None
    static_jwks_json: str | None = None
    issuers: tuple[str, ...] = ()
    audiences: tuple[str, ...] = ()
    algorithms: tuple[str, ...] = _DEFAULT_JWKS_ALGORITHMS
    cache_ttl_secs: int = 300
    refresh_cooldown_secs: int = 10
    leeway_secs: int = 60
    protected_prefixes: tuple[str, ...] = ()
    exclude_paths: tuple[str, ...] = _DEFAULT_JWKS_EXCLUDE_PATHS
    claims_header: str = "x-vertebra-jwt-claims"
    subject_header: str = "x-vertebra-jwt-sub"
    required: bool = True


class OffloadPlan(msgspec.Struct, frozen=True):
    """Complete startup offload plan extracted from a host web application."""

    compression: CompressionOffloadSpec | None = None
    cors: CorsOffloadSpec | None = None
    static_mounts: tuple[StaticMountOffloadSpec, ...] = ()
    openapi: OpenApiOffloadSpec | None = None
    proxy_headers: ProxyHeadersOffloadSpec | None = None
    allowed_hosts: AllowedHostsOffloadSpec | None = None
    request_logging: RequestLoggingOffloadSpec | None = None
    jwks: JwksOffloadSpec | None = None

    def to_server_config(self) -> dict[str, Any]:
        """Serialize this offload plan into the dictionary schema consumed by vertebra-http ServerConfig."""
        compression_payload: dict[str, Any] | None = None
        if self.compression is not None:
            compression_payload = {
                "backend": self.compression.backend,
                "minimum_size": self.compression.minimum_size,
                "gzip_compress_level": self.compression.gzip_compress_level,
                "brotli_quality": self.compression.brotli_quality,
                "zstd_level": self.compression.zstd_level,
                "exclude_patterns": list(self.compression.exclude_patterns),
                "excluded_paths": list(self.compression.excluded_paths),
                "exclude_content_types": list(self.compression.exclude_content_types),
            }

        cors_payload: dict[str, Any] | None = None
        if self.cors is not None:
            cors_payload = {
                "allow_origins": list(self.cors.allow_origins),
                "allow_methods": list(self.cors.allow_methods),
                "allow_headers": list(self.cors.allow_headers),
                "allow_credentials": self.cors.allow_credentials,
                "expose_headers": list(self.cors.expose_headers),
                "max_age": max(0, self.cors.max_age),
                "allow_origin_regex": self.cors.allow_origin_regex,
            }

        proxy_headers_payload: dict[str, Any] | None = None
        if self.proxy_headers is not None:
            proxy_headers_payload = {
                "trusted_hosts": list(self.proxy_headers.trusted_hosts),
                "trusted_proxy_hops": self.proxy_headers.trusted_proxy_hops,
                "strip_untrusted": self.proxy_headers.strip_untrusted,
            }

        allowed_hosts_payload: dict[str, Any] | None = None
        if self.allowed_hosts is not None:
            allowed_hosts_payload = {
                "allowed_hosts": list(self.allowed_hosts.allowed_hosts),
                "exclude_paths": list(self.allowed_hosts.exclude_paths),
                "www_redirect": self.allowed_hosts.www_redirect,
                "redirect_domains": list(self.allowed_hosts.redirect_domains),
            }

        request_logging_payload: dict[str, Any] | None = None
        if self.request_logging is not None:
            request_logging_payload = {
                "enabled": self.request_logging.enabled,
                "request_fields": list(self.request_logging.request_fields),
                "response_fields": list(self.request_logging.response_fields),
                "obfuscate_headers": list(self.request_logging.obfuscate_headers),
                "obfuscate_cookies": list(self.request_logging.obfuscate_cookies),
                "redacted_value": self.request_logging.redacted_value,
                "exclude_paths": list(self.request_logging.exclude_paths),
                "format": self.request_logging.format,
            }

        mounts_payload: list[dict[str, Any]] = [
            {
                "path_prefix": mount.path_prefix,
                "directories": list(mount.directories),
                "html_mode": mount.html_mode,
                "send_as_attachment": mount.send_as_attachment,
                "headers": dict(mount.headers),
                "follow_symlinks": mount.follow_symlinks,
                "exclude_prefixes": list(mount.exclude_prefixes),
                "precompressed": mount.precompressed,
                "immutable_max_age_secs": mount.immutable_max_age,
                "default_max_age_secs": mount.default_max_age,
            }
            for mount in self.static_mounts
        ]

        openapi_payload: dict[str, Any] | None = None
        if self.openapi is not None:
            openapi_payload = {
                "schema_path": self.openapi.schema_path,
                "body": self.openapi.body.decode("utf-8"),
                "etag": self.openapi.etag,
                "content_type": self.openapi.content_type,
            }

        jwks_payload: dict[str, Any] | None = None
        if self.jwks is not None:
            jwks_payload = {
                "jwks_uri": self.jwks.jwks_uri,
                "static_jwks_json": self.jwks.static_jwks_json,
                "issuers": list(self.jwks.issuers),
                "audiences": list(self.jwks.audiences),
                "algorithms": list(self.jwks.algorithms),
                "cache_ttl_secs": self.jwks.cache_ttl_secs,
                "refresh_cooldown_secs": self.jwks.refresh_cooldown_secs,
                "leeway_secs": self.jwks.leeway_secs,
                "protected_prefixes": list(self.jwks.protected_prefixes),
                "exclude_paths": list(self.jwks.exclude_paths),
                "claims_header": self.jwks.claims_header,
                "subject_header": self.jwks.subject_header,
                "required": self.jwks.required,
            }

        return {
            "compression": compression_payload,
            "cors": cors_payload,
            "proxy_headers": proxy_headers_payload,
            "allowed_hosts": allowed_hosts_payload,
            "request_logging": request_logging_payload,
            "static_mounts": mounts_payload,
            "openapi": openapi_payload,
            "jwks": jwks_payload,
        }

    def to_server_config_json(self) -> str:
        """Encode this offload plan as a JSON string for VERTEBRA_OFFLOAD_CONFIG."""
        return encode_json(self.to_server_config())


def decode_ingress_jwt_claims(
    headers: Mapping[str, str] | Sequence[tuple[bytes, bytes]] | Sequence[tuple[str, str]],
    *,
    header_name: str = "x-vertebra-jwt-claims",
) -> dict[str, Any] | None:
    """Decode base64url-encoded JWT claims injected by the Rust ingress, or return None."""
    target = header_name.strip().lower()
    if not target:
        return None
    raw_value = _normalize_headers(headers).get(target)
    if not raw_value:
        return None
    padded = raw_value + "=" * (-len(raw_value) % 4)
    try:
        decoded_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
        claims = decode_json(decoded_bytes)
    except (UnicodeEncodeError, ValueError, msgspec.DecodeError):
        return None
    return claims if isinstance(claims, dict) else None


def is_rust_offload_active(worker_state: Any = None) -> bool:
    """Return True when Rust ingress offloading is active via worker state or environment flags."""
    if worker_state is not None:
        if isinstance(worker_state, bool):
            return worker_state
        for key in ("rust_offload_active", "vertebra_rust_offload", "server_active"):
            raw = worker_state.get(key) if hasattr(worker_state, "get") else getattr(worker_state, key, None)
            if raw is not None:
                if isinstance(raw, bool):
                    return raw
                text = str(raw).strip().lower()
                if text in _TRUTHY_FLAGS:
                    return True
                if text in _FALSY_FLAGS:
                    return False
    for env_key in ("VERTEBRA_SERVER_ACTIVE", "VERTEBRA_RUST_OFFLOAD"):
        raw_env = os.environ.get(env_key, "").strip().lower()
        if raw_env in _TRUTHY_FLAGS:
            return True
    return False


def evaluate_cors_preflight(
    spec: CorsOffloadSpec,
    headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str | bytes, str | bytes] | None = None,
    *,
    method: str = "OPTIONS",
    origin: str | None = None,
    access_control_request_method: str | None = None,
    access_control_request_headers: str | None = None,
) -> tuple[int, list[tuple[str, str]]] | None:
    """Evaluate an HTTP CORS preflight request against ``CorsOffloadSpec`` without mutating inputs."""
    if method.upper() != "OPTIONS":
        return None
    if _is_invalid_wildcard_credentials(spec):
        return None

    header_map = _normalize_headers(headers)
    resolved_origin = origin if origin is not None else header_map.get("origin")
    resolved_acrm = (
        access_control_request_method
        if access_control_request_method is not None
        else header_map.get("access-control-request-method")
    )
    resolved_acrh = (
        access_control_request_headers
        if access_control_request_headers is not None
        else header_map.get("access-control-request-headers")
    )

    if not resolved_origin or not resolved_acrm:
        return None
    preflight_vary = "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
    if not _origin_allowed(spec, resolved_origin):
        return 403, [("vary", preflight_vary)]
    if "*" not in spec.allow_methods and resolved_acrm.upper() not in {m.upper() for m in spec.allow_methods}:
        return 400, [("vary", preflight_vary)]
    if resolved_acrh and "*" not in spec.allow_headers:
        allowed_lower = {h.strip().lower() for h in spec.allow_headers if h.strip()}
        requested = [h.strip().lower() for h in resolved_acrh.split(",") if h.strip()]
        if any(hdr not in allowed_lower for hdr in requested):
            return 400, [("vary", preflight_vary)]

    wildcard = "*" in spec.allow_origins
    allow_origin = "*" if (wildcard and not spec.allow_credentials) else resolved_origin
    response_headers: list[tuple[str, str]] = [("access-control-allow-origin", allow_origin)]
    if spec.allow_credentials:
        response_headers.append(("access-control-allow-credentials", "true"))
    methods = (
        resolved_acrm or "GET, POST, PUT, PATCH, DELETE, OPTIONS"
        if "*" in spec.allow_methods
        else ", ".join(spec.allow_methods)
    )
    response_headers.append(("access-control-allow-methods", methods))
    allow_hdrs = resolved_acrh or "*" if "*" in spec.allow_headers else ", ".join(spec.allow_headers)
    if allow_hdrs:
        response_headers.append(("access-control-allow-headers", allow_hdrs))
    response_headers.append(("access-control-max-age", str(spec.max_age)))
    response_headers.append(("vary", preflight_vary))
    return 204, response_headers


def evaluate_cors_response_headers(
    spec: CorsOffloadSpec,
    headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str | bytes, str | bytes] | None = None,
    *,
    origin: str | None = None,
) -> list[tuple[str, str]]:
    """Generate CORS response headers for a non-preflight request without mutating inputs."""
    if _is_invalid_wildcard_credentials(spec):
        return []
    needs_vary_origin = spec.allow_credentials or "*" not in spec.allow_origins or spec.allow_origin_regex is not None
    resolved_origin = origin if origin is not None else _normalize_headers(headers).get("origin")
    if not resolved_origin:
        return [("vary", "Origin")] if needs_vary_origin else []
    if not _origin_allowed(spec, resolved_origin):
        return [("vary", "Origin")] if needs_vary_origin else []
    wildcard = "*" in spec.allow_origins
    allow_origin = "*" if (wildcard and not spec.allow_credentials) else resolved_origin
    response_headers: list[tuple[str, str]] = [("access-control-allow-origin", allow_origin)]
    if spec.allow_credentials:
        response_headers.append(("access-control-allow-credentials", "true"))
    if spec.expose_headers:
        response_headers.append(("access-control-expose-headers", ", ".join(spec.expose_headers)))
    if needs_vary_origin or allow_origin != "*":
        response_headers.append(("vary", "Origin"))
    return response_headers


def evaluate_openapi_cache_request(
    spec: OpenApiOffloadSpec,
    headers: Sequence[tuple[str | bytes, str | bytes]] | Mapping[str | bytes, str | bytes] | None = None,
    *,
    if_none_match: str | None = None,
) -> tuple[int, list[tuple[str, str]], bytes]:
    """Return a 304 Not Modified or 200 OK response for a cached OpenAPI payload."""
    response_headers = [
        ("content-type", spec.content_type),
        ("etag", spec.etag),
        ("cache-control", "public, max-age=0, must-revalidate"),
    ]
    resolved_inm = if_none_match if if_none_match is not None else _normalize_headers(headers).get("if-none-match")
    if resolved_inm is not None and _etag_matches(resolved_inm, spec.etag):
        return 304, response_headers, b""
    return 200, response_headers, spec.body


def register_middleware_stream_response(
    status: int,
    headers: Sequence[tuple[str, str]],
    chunks: Iterable[bytes] | AsyncIterable[bytes],
    request_id: int,
) -> Response:
    """Register a streaming response with the active worker middleware pipeline or materialize it inline."""
    header_list = list(headers)
    pending = _PENDING_STREAM.get()
    if pending is not None:
        sentinel = Response(status, b"", header_list, request_id)
        return pending.mark((status, header_list, chunks), sentinel, status_code=status)
    if isinstance(chunks, AsyncIterable):
        msg = "register_middleware_stream_response requires an active worker middleware slot for AsyncIterable chunks"
        raise TypeError(msg)
    iterator = iter(chunks)
    close_fn = getattr(iterator, "close", None) or getattr(chunks, "close", None)
    try:
        body = b"".join(iterator)
    finally:
        if callable(close_fn):
            close_fn()
    return Response(status, body, header_list, request_id)


def _decode_header_part(value: str | bytes) -> str:
    return value.decode("latin-1") if isinstance(value, bytes) else value


def _normalize_headers(
    headers: Sequence[tuple[str, str]]
    | Sequence[tuple[bytes, bytes]]
    | Sequence[tuple[str | bytes, str | bytes]]
    | Mapping[str, str]
    | Mapping[bytes, bytes]
    | Mapping[str | bytes, str | bytes]
    | None,
) -> dict[str, str]:
    if headers is None:
        return {}
    items = headers.items() if isinstance(headers, Mapping) else headers
    normalized: dict[str, str] = {}
    for raw_key, raw_val in items:
        key = _decode_header_part(raw_key).strip().lower()
        val = _decode_header_part(raw_val).strip()
        if key:
            normalized[key] = val
    return normalized


def _normalize_etag(tag: str) -> str:
    cleaned = tag.strip()
    if cleaned.startswith(("W/", "w/")):
        cleaned = cleaned[2:].strip()
    if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
        cleaned = cleaned[1:-1]
    return cleaned


def _etag_matches(if_none_match: str, spec_etag: str) -> bool:
    target = _normalize_etag(spec_etag)
    if not target:
        return False
    for candidate in if_none_match.split(","):
        token = candidate.strip()
        if token == "*":
            return True
        if _normalize_etag(token) == target:
            return True
    return False


def _is_invalid_wildcard_credentials(spec: CorsOffloadSpec) -> bool:
    return spec.allow_credentials and "*" in spec.allow_origins


def _origin_allowed(spec: CorsOffloadSpec, origin: str) -> bool:
    if _is_invalid_wildcard_credentials(spec):
        return False
    if "*" in spec.allow_origins or origin in spec.allow_origins:
        return True
    return spec.allow_origin_regex is not None and re.fullmatch(spec.allow_origin_regex, origin) is not None
