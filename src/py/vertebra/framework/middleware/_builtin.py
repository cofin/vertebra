"""Python fallback middlewares matching Rust vertebra-http offload semantics."""

from __future__ import annotations

import contextlib
import gzip
import ipaddress
import logging
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework.middleware._config import (
    AllowedHostsConfig,
    CompressionConfig,
    CORSConfig,
    ProxyHeadersConfig,
)
from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
from vertebra.server._offload import (
    evaluate_cors_preflight,
    evaluate_cors_response_headers,
    is_rust_offload_active,
)
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.module_loader import import_optional, import_string
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.telemetry.logger import RequestLoggingConfig

__all__ = (
    "AllowedHostsMiddleware",
    "CORSMiddleware",
    "CompressionMiddleware",
    "ProxyHeadersMiddleware",
    "RequestLoggingMiddleware",
    "build_builtin_middlewares",
)

type _IpAddress = ipaddress.IPv4Address | ipaddress.IPv6Address
type _IpNetwork = ipaddress.IPv4Network | ipaddress.IPv6Network


class AllowedHostsMiddleware:
    """Validate HTTP Host headers and optionally redirect www-prefixed domains."""

    __slots__ = (
        "_allow_all",
        "_exact_hosts",
        "_exclude_paths",
        "_redirect_domains",
        "_wildcard_suffixes",
        "_www_redirect",
    )

    def __init__(self, config: AllowedHostsConfig) -> None:
        """Compile host patterns, exclusions, and redirect domains once."""
        allow_all = False
        exact_hosts: list[tuple[str, str | None]] = []
        wildcard_suffixes: list[tuple[str, str | None]] = []
        for raw in config.allowed_hosts:
            trimmed = raw.strip()
            if not trimmed:
                continue
            if trimmed == "*":
                allow_all = True
            elif trimmed.startswith("*"):
                suffix_raw = trimmed[1:]
                parsed_suffix = _split_host_and_port(suffix_raw) if ":" in suffix_raw else (suffix_raw, None)
                if parsed_suffix is not None:
                    suffix_host, suffix_port = parsed_suffix
                    if suffix_host.startswith(".") and len(suffix_host) > 1:
                        wildcard_suffixes.append((suffix_host.lower(), suffix_port))
            else:
                parsed_entry = _split_host_and_port(trimmed)
                if parsed_entry is not None:
                    entry_host, entry_port = parsed_entry
                    lowered = entry_host.lower()
                    if lowered:
                        exact_hosts.append((lowered, entry_port))

        self._allow_all: bool = allow_all
        self._exact_hosts: frozenset[tuple[str, str | None]] = frozenset(exact_hosts)
        self._wildcard_suffixes: tuple[tuple[str, str | None], ...] = tuple(wildcard_suffixes)
        self._exclude_paths: _PathMatcher = _PathMatcher(config.exclude_paths)
        self._www_redirect: bool = config.www_redirect
        self._redirect_domains: frozenset[str] = frozenset(
            d.strip().lower() for d in config.redirect_domains if d.strip()
        )

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Allow, redirect (301), or reject (400) based on the request Host header."""
        req_path = request.path.split("?", 1)[0]
        if self._exclude_paths.matches(req_path):
            return await call_next(request)
        if self._allow_all and (not self._www_redirect or not self._redirect_domains):
            return await call_next(request)

        raw_host = request.headers.get("host")
        if raw_host is None:
            return _bad_host_response(request.request_id)
        parsed = _split_host_and_port(raw_host)
        if parsed is None:
            return _bad_host_response(request.request_id)
        host, port = parsed
        host_lower = host.lower()

        if self._www_redirect and self._redirect_domains:
            bare = _strip_www_prefix(host)
            if (
                bare
                and (host_lower in self._redirect_domains or bare.lower() in self._redirect_domains)
                and self._is_host_allowed(bare.lower(), port)
            ):
                return _www_redirect_response(request, bare, port)

        if self._is_host_allowed(host_lower, port):
            return await call_next(request)

        if self._www_redirect and not self._redirect_domains:
            bare = _strip_www_prefix(host)
            if bare and self._is_host_allowed(bare.lower(), port):
                return _www_redirect_response(request, bare, port)

        return _bad_host_response(request.request_id)

    def _is_host_allowed(self, host_lower: str, port: str | None) -> bool:
        if (
            self._allow_all
            or (host_lower, None) in self._exact_hosts
            or (port is not None and (host_lower, port) in self._exact_hosts)
        ):
            return True
        if host_lower.startswith(".") or host_lower.endswith("."):
            return False
        for suffix, suffix_port in self._wildcard_suffixes:
            if suffix_port is not None and suffix_port != port:
                continue
            if len(host_lower) > len(suffix) and host_lower.endswith(suffix):
                prefix_end = len(host_lower) - len(suffix)
                if host_lower[prefix_end - 1] != ".":
                    return True
        return False


class ProxyHeadersMiddleware:
    """Normalize client IP, scheme, and Host from trusted reverse proxies or strip untrusted headers."""

    __slots__ = (
        "_app",
        "_strip_untrusted",
        "_trusted_networks",
        "_trusted_proxy_hops",
    )

    def __init__(self, config: ProxyHeadersConfig, *, app: Any = None) -> None:
        """Compile trusted proxy CIDR blocks once."""
        self._trusted_networks: tuple[_IpNetwork, ...] = _parse_trusted_networks(config.trusted_hosts)
        self._trusted_proxy_hops: int | None = config.trusted_proxy_hops
        self._strip_untrusted: bool = config.strip_untrusted
        self._app: Any = app

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Validate peer trust, walk forwarded chains right-to-left, or strip untrusted headers."""
        resolved = self.resolve(request)
        if resolved is None:
            return await call_next(request)
        headers, client, tls, host = resolved
        if (
            client != request.client
            or tls != (request.scheme == "https")
            or host != request.headers.get("host")
            or len(headers) != len(request.headers)
        ):
            request = _rebuild_request(request, headers=headers, client=client, tls=tls, app=self._app)
        request.state["proxy_client"] = client
        request.state["proxy_scheme"] = "https" if tls else "http"
        request.state["proxy_host"] = host
        return await call_next(request)

    def resolve(
        self, request: Request
    ) -> tuple[list[tuple[str, str]], tuple[str, int] | None, bool, str | None] | None:
        """Apply the proxy-header rules to a request's headers, client, scheme, and Host.

        An untrusted peer loses proxy identity headers, plus forwarding headers when
        ``strip_untrusted`` is set. A trusted peer's client, TLS flag, and Host come from the
        forwarded hop that ``trusted_proxy_hops`` selects.

        Args:
            request: Request as the peer sent it.

        Returns:
            The headers, client, TLS flag, and Host the application sees, or ``None`` when the
            rules leave the request untouched.
        """
        raw_headers = request.headers.items()
        if not raw_headers:
            return None
        peer_client = request.client
        peer_ip = _parse_ip(peer_client[0]) if peer_client is not None else None
        if peer_ip is None or not _ip_in_networks(peer_ip, self._trusted_networks):
            strip_set = _PROXY_UNTRUSTED_ALL if self._strip_untrusted else _PROXY_IDENTITY_HEADERS
            filtered = [(k, v) for k, v in raw_headers if k.lower() not in strip_set]
            if len(filtered) == len(raw_headers):
                return None
            return filtered, peer_client, request.scheme == "https", request.headers.get("host")
        if self._trusted_proxy_hops == 0:
            return None
        client, tls, forwarded_host = _resolve_trusted_forwarding(
            request, self._trusted_networks, self._trusted_proxy_hops
        )
        if forwarded_host is None:
            return raw_headers, client, tls, request.headers.get("host")
        headers = [(k, v) for k, v in raw_headers if k.lower() != "host"]
        headers.append(("host", forwarded_host))
        return headers, client, tls, forwarded_host


class CORSMiddleware:
    """Handle CORS preflight requests and attach CORS response headers in Python fallback mode."""

    __slots__ = ("_spec",)

    def __init__(self, config: CORSConfig) -> None:
        """Precompute the framework-neutral CorsOffloadSpec."""
        self._spec = config.to_offload_spec()

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Short-circuit OPTIONS preflight or merge CORS headers onto the downstream response."""
        req_headers = request.headers.items()
        if request.method.upper() == "OPTIONS":
            preflight = evaluate_cors_preflight(self._spec, req_headers, method=request.method)
            if preflight is not None:
                status, resp_headers = preflight
                return Response(status=status, body=b"", headers=resp_headers, request_id=request.request_id)

        response = await call_next(request)
        cors_headers = evaluate_cors_response_headers(self._spec, req_headers)
        if not cors_headers:
            return response
        return _merge_response_headers(response, cors_headers)


class CompressionMiddleware:
    """Compress eligible HTTP responses in Python fallback mode."""

    __slots__ = (
        "_config",
        "_exclude_content_types",
        "_exclude_paths",
    )

    def __init__(self, config: CompressionConfig) -> None:
        """Compile path and content-type exclusion rules once."""
        self._config = config
        self._exclude_paths = _PathMatcher(config.exclude_paths)
        self._exclude_content_types: frozenset[str] = frozenset(
            ct.split(";", 1)[0].strip().lower() for ct in config.exclude_content_types if ct.strip()
        )

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Compress the response body when eligible and attach Content-Encoding and Vary."""
        req_path = request.path.split("?", 1)[0]
        response = await call_next(request)
        if self._exclude_paths.matches(req_path):
            return response
        if response.status < 200 or response.status in (204, 304):
            return response
        body = bytes(response.body)
        if len(body) < self._config.minimum_size:
            return response

        decoded_headers = _decode_response_headers(response.headers)
        content_type: str | None = None
        for name, value in decoded_headers:
            lower = name.lower()
            if lower == "content-encoding":
                return response
            if lower == "content-type":
                content_type = value
        if content_type is None or not self._is_compressible(content_type):
            return response

        updated_headers = _append_vary_token(decoded_headers, "Accept-Encoding")
        accept_encoding = request.headers.get("accept-encoding")
        if not accept_encoding or not _accepts_backend(accept_encoding, self._config.backend):
            return Response(response.status, body, updated_headers, response.request_id)

        compressed = _compress_body(body, self._config)
        if compressed is None:
            return Response(response.status, body, updated_headers, response.request_id)
        encoding_name, compressed_bytes = compressed
        final_headers = _finalize_compressed_headers(updated_headers, encoding_name)
        return Response(response.status, compressed_bytes, final_headers, response.request_id)

    def _is_compressible(self, content_type: str) -> bool:
        media = content_type.split(";", 1)[0].strip().lower()
        if not media or media == "text/event-stream" or media in self._exclude_content_types:
            return False
        return (
            media.startswith("text/")
            or "json" in media
            or "javascript" in media
            or "xml" in media
            or "svg" in media
            or "wasm" in media
        )


class RequestLoggingMiddleware:
    """Capture structured request and response log records with field selection and redaction."""

    __slots__ = (
        "_config",
        "_exclude_paths",
        "_logger",
        "_obfuscate_body_fields",
        "_obfuscate_cookies",
        "_obfuscate_headers",
        "_request_fields",
        "_response_fields",
    )

    def __init__(self, config: RequestLoggingConfig) -> None:
        """Compile field selectors, redaction sets, and path exclusions once."""
        self._config = config
        self._exclude_paths = _PathMatcher(config.exclude_paths)
        self._request_fields: tuple[str, ...] = tuple(f.strip().lower() for f in config.request_fields if f.strip())
        self._response_fields: tuple[str, ...] = tuple(f.strip().lower() for f in config.response_fields if f.strip())
        self._obfuscate_headers: frozenset[str] = frozenset(
            h.strip().lower() for h in config.obfuscate_headers if h.strip()
        )
        self._obfuscate_cookies: frozenset[str] = frozenset(
            c.strip().lower() for c in config.obfuscate_cookies if c.strip()
        )
        self._obfuscate_body_fields: frozenset[str] = frozenset(
            k.strip().lower() for k in config.obfuscate_body_fields if k.strip()
        )
        self._logger = logging.getLogger(config.logger_name)

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Measure request duration and emit a redacted structured record."""
        if not self._config.enabled:
            return await call_next(request)
        req_path = request.path.split("?", 1)[0]
        if self._exclude_paths.matches(req_path):
            return await call_next(request)

        start_ns = time.perf_counter_ns()
        response = await call_next(request)
        duration_ns = max(0, time.perf_counter_ns() - start_ns)

        record = self._build_record(request, response, req_path=req_path, duration_ns=duration_ns)
        if self._config.sink is not None:
            self._config.sink(record)
        else:
            message = encode_json(record) if self._config.format == "json" else _format_text_record(record)
            self._logger.log(self._config.log_level, message)
        return response

    def _build_record(
        self,
        request: Request,
        response: Response,
        *,
        req_path: str,
        duration_ns: int,
    ) -> dict[str, Any]:
        record: dict[str, Any] = {}
        resp_headers_decoded: list[tuple[str, str]] | None = None
        trace_ctx: TraceContext | None = None
        trace_resolved = False

        def _get_resp_headers() -> list[tuple[str, str]]:
            nonlocal resp_headers_decoded
            if resp_headers_decoded is None:
                resp_headers_decoded = _decode_response_headers(response.headers)
            return resp_headers_decoded

        def _get_trace_context() -> TraceContext | None:
            nonlocal trace_ctx, trace_resolved
            if trace_resolved:
                return trace_ctx
            trace_resolved = True
            current = TraceContext.current()
            if current is not None:
                trace_ctx = current
                return trace_ctx
            inbound = request.headers.get("traceparent")
            if inbound:
                trace_ctx = TraceContext.parse(inbound)
                if trace_ctx is not None:
                    return trace_ctx
            for name, val in _get_resp_headers():
                if name.lower() == "traceparent":
                    trace_ctx = TraceContext.parse(val)
                    if trace_ctx is not None:
                        return trace_ctx
            return None

        for field in self._request_fields:
            if field == "method":
                record["method"] = request.method
            elif field == "path":
                record["path"] = req_path
            elif field == "query":
                record["query"] = request.query or ""
            elif field in {"client_ip", "remote_addr", "client"}:
                proxy_client = request.state.get("proxy_client")
                if isinstance(proxy_client, tuple) and proxy_client:
                    record["client_ip"] = str(proxy_client[0])
                elif request.client is not None:
                    record["client_ip"] = request.client[0]
                else:
                    record["client_ip"] = ""
            elif field == "scheme":
                record["scheme"] = str(request.state.get("proxy_scheme") or request.scheme)
            elif field == "host":
                record["host"] = str(request.state.get("proxy_host") or request.host)
            elif field in {"protocol", "http_version"}:
                record["protocol"] = request.http_version
            elif field == "referer":
                record["referer"] = request.headers.get("referer") or ""
            elif field == "user_agent":
                record["user_agent"] = request.headers.get("user-agent") or ""
            elif field == "request_id":
                req_id_hdr = request.headers.get("x-request-id")
                if req_id_hdr is None:
                    for name, val in _get_resp_headers():
                        if name.lower() == "x-request-id":
                            req_id_hdr = val
                            break
                if req_id_hdr is not None:
                    record["request_id"] = req_id_hdr
            elif field == "trace_id":
                ctx = _get_trace_context()
                if ctx is not None:
                    record["trace_id"] = ctx.trace_id
            elif field == "span_id":
                ctx = _get_trace_context()
                if ctx is not None:
                    record["span_id"] = ctx.span_id
            elif field in {"headers", "request_headers"}:
                record["headers"] = _redact_headers(
                    request.headers.items(),
                    obfuscate_headers=self._obfuscate_headers,
                    obfuscate_cookies=self._obfuscate_cookies,
                    redacted_value=self._config.redacted_value,
                )
            elif field in {"cookies", "request_cookies"}:
                record["cookies"] = _redact_request_cookies(
                    request.headers.get_all("cookie"),
                    obfuscate_cookies=self._obfuscate_cookies,
                    redacted_value=self._config.redacted_value,
                )
            elif field in {"body", "request_body"}:
                record["body"] = _redact_request_body(
                    request.body,
                    obfuscate_body_fields=self._obfuscate_body_fields,
                    redacted_value=self._config.redacted_value,
                )
            elif field == "response_headers":
                record["response_headers"] = _redact_headers(
                    _get_resp_headers(),
                    obfuscate_headers=self._obfuscate_headers,
                    obfuscate_cookies=self._obfuscate_cookies,
                    redacted_value=self._config.redacted_value,
                )
            elif field == "response_cookies":
                record["response_cookies"] = _redact_response_cookies(
                    _get_resp_headers(),
                    obfuscate_cookies=self._obfuscate_cookies,
                    redacted_value=self._config.redacted_value,
                )

        for field in self._response_fields:
            if field in {"status", "status_code"}:
                record["status"] = response.status
            elif field in {"body_size", "bytes", "content_length"}:
                record["body_size"] = len(response.body)
            elif field in {"duration_ms", "duration"}:
                record["duration_ms"] = round(duration_ns / 1_000_000.0, 3)
            elif field == "duration_us":
                record["duration_us"] = duration_ns // 1_000
            elif field in {"headers", "response_headers"}:
                record["response_headers"] = _redact_headers(
                    _get_resp_headers(),
                    obfuscate_headers=self._obfuscate_headers,
                    obfuscate_cookies=self._obfuscate_cookies,
                    redacted_value=self._config.redacted_value,
                )
            elif field in {"cookies", "response_cookies"}:
                record["response_cookies"] = _redact_response_cookies(
                    _get_resp_headers(),
                    obfuscate_cookies=self._obfuscate_cookies,
                    redacted_value=self._config.redacted_value,
                )
            elif field in {"body", "response_body"}:
                record["response_body"] = _redact_request_body(
                    response.body,
                    obfuscate_body_fields=self._obfuscate_body_fields,
                    redacted_value=self._config.redacted_value,
                )

        return record


def build_builtin_middlewares(
    *,
    proxy_headers_config: ProxyHeadersConfig | None = None,
    allowed_hosts_config: AllowedHostsConfig | None = None,
    cors_config: CORSConfig | None = None,
    compression_config: CompressionConfig | None = None,
    request_logging_config: RequestLoggingConfig | None = None,
    app: Any = None,
    rust_offload_active: bool | None = None,
) -> tuple[MiddlewareCallable, ...]:
    """Assemble active Python fallback middlewares in outer-to-inner parity with Rust vertebra-http."""
    offload_active = is_rust_offload_active() if rust_offload_active is None else rust_offload_active
    middlewares: list[MiddlewareCallable] = []
    if proxy_headers_config is not None and not offload_active:
        middlewares.append(ProxyHeadersMiddleware(proxy_headers_config, app=app))
    if (
        request_logging_config is not None
        and request_logging_config.enabled
        and (not offload_active or not request_logging_config.can_offload_to_rust)
    ):
        middlewares.append(RequestLoggingMiddleware(request_logging_config))
    if allowed_hosts_config is not None and not offload_active:
        middlewares.append(AllowedHostsMiddleware(allowed_hosts_config))
    if cors_config is not None and not offload_active:
        middlewares.append(CORSMiddleware(cors_config))
    if compression_config is not None and not offload_active:
        middlewares.append(CompressionMiddleware(compression_config))
    return tuple(middlewares)


_PROXY_IDENTITY_HEADERS: frozenset[str] = frozenset(
    {
        "x-goog-iap-jwt-assertion",
        "x-forwarded-client-cert",
        "ssl-client-subject-dn",
        "x-client-ssl-san-uri",
        "x-vertebra-mtls-subject",
    }
)
_PROXY_FORWARDING_HEADERS: frozenset[str] = frozenset(
    {
        "x-forwarded-for",
        "x-forwarded-proto",
        "x-forwarded-host",
        "forwarded",
    }
)
_PROXY_UNTRUSTED_ALL: frozenset[str] = _PROXY_IDENTITY_HEADERS | _PROXY_FORWARDING_HEADERS
_INVALID_HOST_CHARS: frozenset[str] = frozenset("/\\@?#")


class _PathMatcher:
    """Precompiled path matcher matching exact paths, trailing-* wildcards, and trailing-/ prefixes."""

    __slots__ = ("_exact", "_match_all", "_prefixes")

    def __init__(self, patterns: Sequence[str]) -> None:
        match_all = False
        exact: list[str] = []
        prefixes: list[str] = []
        for raw in patterns:
            trimmed = raw.strip()
            if not trimmed:
                continue
            if trimmed == "*":
                match_all = True
            elif trimmed.endswith("*"):
                prefix = trimmed[:-1]
                if not prefix:
                    match_all = True
                else:
                    prefixes.append(prefix)
            elif trimmed.endswith("/") and len(trimmed) > 1:
                prefixes.append(trimmed)
            else:
                exact.append(trimmed)
        self._match_all: bool = match_all
        self._exact: frozenset[str] = frozenset(exact)
        self._prefixes: tuple[str, ...] = tuple(prefixes)

    def matches(self, path: str) -> bool:
        if self._match_all:
            return True
        if path in self._exact:
            return True
        return any(path.startswith(prefix) for prefix in self._prefixes)


def _bad_host_response(request_id: int) -> Response:
    return Response(
        status=400,
        body=b"Invalid host header",
        headers=[("content-type", "text/plain; charset=utf-8")],
        request_id=request_id,
    )


def _www_redirect_response(request: Request, bare_host: str, port: str | None) -> Response:
    scheme = request.scheme or "http"
    path = request.path or "/"
    query = request.query
    pq = f"{path}?{query}" if query else path
    safe_pq = pq.lstrip("/") if pq.startswith("//") else pq
    slash = "" if safe_pq.startswith("/") else "/"
    location = (
        f"{scheme}://{bare_host}:{port}{slash}{safe_pq}"
        if port is not None
        else f"{scheme}://{bare_host}{slash}{safe_pq}"
    )
    return Response(
        status=301,
        body=b"",
        headers=[("location", location)],
        request_id=request.request_id,
    )


def _strip_www_prefix(host: str) -> str | None:
    if len(host) > 4 and host[:4].lower() == "www.":
        return host[4:]
    return None


def _split_host_and_port(raw: str) -> tuple[str, str | None] | None:
    trimmed = raw.strip()
    if not trimmed:
        return None
    for ch in trimmed:
        code = ord(ch)
        if code < 0x21 or code > 0x7E or ch in _INVALID_HOST_CHARS:
            return None
    if trimmed.startswith("["):
        end = trimmed.find("]")
        if end < 0:
            return None
        host = trimmed[1:end]
        if not host:
            return None
        after = trimmed[end + 1 :]
        if not after:
            return host, None
        if not after.startswith(":"):
            return None
        port = after[1:]
        if not port or not port.isdigit():
            return None
        return host, port
    colon_idx = trimmed.find(":")
    if colon_idx >= 0:
        after = trimmed[colon_idx + 1 :]
        if ":" in after:
            return trimmed, None
        host = trimmed[:colon_idx]
        if not host or not after or not after.isdigit():
            return None
        return host, after
    return trimmed, None


def _parse_trusted_networks(hosts: Sequence[str]) -> tuple[_IpNetwork, ...]:
    networks: list[_IpNetwork] = []
    for raw in hosts:
        trimmed = raw.strip()
        if not trimmed:
            continue
        if trimmed == "*":
            for wildcard_net in (ipaddress.IPv4Network("0.0.0.0/0"), ipaddress.IPv6Network("::/0")):
                if wildcard_net not in networks:
                    networks.append(wildcard_net)
            continue
        try:
            net = ipaddress.ip_network(trimmed, strict=False)
        except ValueError:
            continue
        if net not in networks:
            networks.append(net)
    return tuple(networks)


def _parse_ip(raw: str) -> _IpAddress | None:
    trimmed = raw.strip().strip('"').strip()
    if not trimmed:
        return None
    if trimmed.startswith("["):
        end = trimmed.find("]")
        if end < 0:
            return None
        ip_str = trimmed[1:end]
        after = trimmed[end + 1 :]
        if after and (not after.startswith(":") or not after[1:].isdigit()):
            return None
        try:
            return ipaddress.IPv6Address(ip_str)
        except ValueError:
            return None
    try:
        return ipaddress.ip_address(trimmed)
    except ValueError:
        pass
    if ":" in trimmed and trimmed.count(":") == 1:
        host_part, port_part = trimmed.split(":", 1)
        if port_part.isdigit():
            try:
                return ipaddress.IPv4Address(host_part)
            except ValueError:
                return None
    return None


def _ip_in_networks(addr: _IpAddress, networks: tuple[_IpNetwork, ...]) -> bool:
    for net in networks:
        if isinstance(net, ipaddress.IPv4Network):
            if isinstance(addr, ipaddress.IPv4Address):
                if addr in net:
                    return True
            elif addr.ipv4_mapped is not None and addr.ipv4_mapped in net:
                return True
        elif isinstance(addr, ipaddress.IPv6Address):
            if addr in net:
                return True
        elif net.network_address.ipv4_mapped is not None:
            mapped = ipaddress.IPv6Address(f"::ffff:{addr}")
            if mapped in net:
                return True
    return False


def _collect_csv_header_values(request: Request, name: str) -> list[str]:
    values: list[str] = []
    for raw in request.headers.get_all(name):
        for part in raw.split(","):
            trimmed = part.strip()
            if trimmed:
                values.append(trimmed)
    return values


def _split_unquoted(raw: str, delimiter: str) -> list[str] | None:
    parts: list[str] = []
    in_quotes = False
    escaped = False
    start = 0
    for idx, ch in enumerate(raw):
        if escaped:
            escaped = False
            continue
        if in_quotes:
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_quotes = False
        elif ch == '"':
            in_quotes = True
        elif ch == delimiter:
            parts.append(raw[start:idx])
            start = idx + 1
    if in_quotes or escaped:
        return None
    parts.append(raw[start:])
    return parts


def _unquote_value(raw: str) -> str | None:
    trimmed = raw.strip()
    if not trimmed.startswith('"'):
        return trimmed
    if len(trimmed) < 2 or not trimmed.endswith('"'):
        return None
    inner = trimmed[1:-1]
    out: list[str] = []
    escaped = False
    for ch in inner:
        if escaped:
            out.append(ch)
            escaped = False
        elif ch == "\\":
            escaped = True
        elif ch == '"':
            return None
        else:
            out.append(ch)
    if escaped:
        return None
    return "".join(out)


def _parse_rfc7239_forwarded(request: Request) -> list[dict[str, str]]:
    elements: list[dict[str, str]] = []
    for raw in request.headers.get_all("forwarded"):
        raw_elements = _split_unquoted(raw, ",")
        if raw_elements is None:
            continue
        for elem_raw in raw_elements:
            trimmed = elem_raw.strip()
            if not trimmed:
                continue
            pairs = _split_unquoted(trimmed, ";")
            if pairs is None:
                continue
            elem: dict[str, str] = {}
            valid = True
            for pair in pairs:
                pair_trimmed = pair.strip()
                if not pair_trimmed or "=" not in pair_trimmed:
                    continue
                key_raw, val_raw = pair_trimmed.split("=", 1)
                unquoted = _unquote_value(val_raw)
                if unquoted is None:
                    valid = False
                    break
                key_lower = key_raw.strip().lower()
                if key_lower in {"for", "proto", "host"}:
                    elem[key_lower] = unquoted
            if valid:
                elements.append(elem)
    return elements


def _resolve_forwarded_param(
    elements: list[dict[str, str]],
    target_idx: int | None,
    key: str,
) -> str | None:
    if target_idx is None or not (0 <= target_idx < len(elements)):
        return None
    return elements[target_idx].get(key)


def _walk_forwarded_ip_chain(
    entries: Sequence[str],
    trusted: tuple[_IpNetwork, ...],
    max_skips: int | None,
) -> tuple[_IpAddress | None, int]:
    if not entries:
        return None, 0
    idx = len(entries) - 1
    current = _parse_ip(entries[idx])
    if current is None:
        return None, 0
    skipped = 0
    while idx > 0 and _ip_in_networks(current, trusted) and (max_skips is None or skipped < max_skips):
        prev_ip = _parse_ip(entries[idx - 1])
        if prev_ip is None:
            break
        current = prev_ip
        skipped += 1
        idx -= 1
    return current, skipped


def _is_valid_forwarded_host(host: str) -> bool:
    if not host or len(host) > 1024:
        return False
    for ch in host:
        code = ord(ch)
        if code < 0x21 or code > 0x7E or ch in _INVALID_HOST_CHARS:
            return False
    return True


def _resolve_trusted_forwarding(
    request: Request,
    trusted_networks: tuple[_IpNetwork, ...],
    trusted_proxy_hops: int | None,
) -> tuple[tuple[str, int] | None, bool, str | None]:
    """Resolve the client address, TLS flag, and host that a trusted proxy forwarded.

    The caller has already checked that the peer is trusted and that ``trusted_proxy_hops`` is
    not ``0``. Selection mirrors the trusted branch of ``CompiledProxyHeaders::apply`` in
    ``src/rs/vertebra-http/src/tls.rs``: walk ``X-Forwarded-For`` (or the RFC 7239 ``for``
    parameters when it is absent) right to left past trusted hops, then take
    ``X-Forwarded-Proto`` and ``X-Forwarded-Host`` at the entry that many hops from the right,
    falling back to the matching ``Forwarded`` element.

    Args:
        request: Request whose headers the proxy set.
        trusted_networks: Networks whose forwarded headers are honoured.
        trusted_proxy_hops: Maximum trusted hops to walk, or ``None`` for no limit.

    Returns:
        The effective client, whether the original request used TLS, and the forwarded host
        when it is valid, else ``None``.
    """
    max_skips = max(0, trusted_proxy_hops - 1) if trusted_proxy_hops is not None else None
    effective_client = request.client
    effective_tls = request.scheme == "https"

    xff_entries = _collect_csv_header_values(request, "x-forwarded-for")
    xfp_entries = _collect_csv_header_values(request, "x-forwarded-proto")
    xfh_entries = _collect_csv_header_values(request, "x-forwarded-host")
    forwarded_elements = _parse_rfc7239_forwarded(request) if not xff_entries else []

    skipped = 0
    forwarded_target_idx: int | None = None
    if xff_entries:
        resolved_ip, skipped = _walk_forwarded_ip_chain(xff_entries, trusted_networks, max_skips)
        if resolved_ip is not None:
            effective_client = (str(resolved_ip), 0)
    elif forwarded_elements:
        for_indexed = [(i, elem["for"]) for i, elem in enumerate(forwarded_elements) if "for" in elem]
        for_entries = [val for _, val in for_indexed]
        resolved_ip, skipped = _walk_forwarded_ip_chain(for_entries, trusted_networks, max_skips)
        if resolved_ip is not None:
            effective_client = (str(resolved_ip), 0)
        if for_indexed:
            forwarded_target_idx = for_indexed[max(0, len(for_indexed) - 1 - skipped)][0]
        else:
            forwarded_target_idx = len(forwarded_elements) - 1

    resolved_proto: str | None = None
    if xfp_entries:
        resolved_proto = xfp_entries[max(0, len(xfp_entries) - 1 - skipped)]
    else:
        resolved_proto = _resolve_forwarded_param(forwarded_elements, forwarded_target_idx, "proto")
    if resolved_proto is not None:
        proto_lower = resolved_proto.lower()
        if proto_lower in {"https", "wss"}:
            effective_tls = True
        elif proto_lower in {"http", "ws"}:
            effective_tls = False

    resolved_host: str | None = None
    if xfh_entries:
        resolved_host = xfh_entries[max(0, len(xfh_entries) - 1 - skipped)]
    else:
        resolved_host = _resolve_forwarded_param(forwarded_elements, forwarded_target_idx, "host")
    forwarded_host = resolved_host.strip() if resolved_host is not None else None
    if forwarded_host is not None and not _is_valid_forwarded_host(forwarded_host):
        forwarded_host = None
    return effective_client, effective_tls, forwarded_host


def _rebuild_request(
    request: Request,
    *,
    headers: list[tuple[str, str]],
    client: tuple[str, int] | None,
    tls: bool,
    app: Any,
) -> Request:
    path_with_query = f"{request.path}?{request.query}" if request.query else request.path
    path_params = dict(request.path_params) if request.path_params else None
    rebuilt = Request.from_parts(
        request.method,
        path_with_query,
        body=request.body,
        request_id=request.request_id,
        handler_id=request.handler_id,
        headers=headers,
        tls=tls,
        path_params=path_params,
        app=app,
        client=client,
    )
    if request.state:
        rebuilt.state.update(request.state)
    return rebuilt


def _decode_response_headers(raw_headers: list[tuple[bytes, bytes]]) -> list[tuple[str, str]]:
    return [(k.decode("latin-1"), v.decode("latin-1")) for k, v in raw_headers]


def _append_vary_token(headers: list[tuple[str, str]], token: str) -> list[tuple[str, str]]:
    existing_parts: list[str] = []
    other_headers: list[tuple[str, str]] = []
    token_lower = token.lower()
    already_covered = False
    for name, value in headers:
        if name.lower() == "vary":
            for raw_part in value.split(","):
                part = raw_part.strip()
                if not part:
                    continue
                if part == "*" or part.lower() == token_lower:
                    already_covered = True
                if part not in existing_parts:
                    existing_parts.append(part)
        else:
            other_headers.append((name, value))
    if not already_covered:
        existing_parts.append(token)
    other_headers.append(("vary", ", ".join(existing_parts)))
    return other_headers


def _merge_response_headers(response: Response, extra_headers: Sequence[tuple[str, str]]) -> Response:
    current = _decode_response_headers(response.headers)
    for name, value in extra_headers:
        lower = name.lower()
        if lower == "vary":
            for token in value.split(","):
                cleaned = token.strip()
                if cleaned:
                    current = _append_vary_token(current, cleaned)
        else:
            current = [(k, v) for k, v in current if k.lower() != lower]
            current.append((name, value))
    return Response(response.status, bytes(response.body), current, response.request_id)


def _accepts_backend(accept_encoding: str, backend: str) -> bool:
    target_tokens = {"gzip", "x-gzip"} if backend == "gzip" else ({"br"} if backend == "brotli" else {"zstd"})
    best_q: float | None = None
    for raw_part in accept_encoding.split(","):
        segments = raw_part.strip().split(";")
        token = segments[0].strip().lower()
        if token not in target_tokens:
            continue
        q = 1.0
        for param in segments[1:]:
            trimmed = param.strip()
            if trimmed[:2].lower() == "q=":
                with contextlib.suppress(ValueError):
                    q = float(trimmed[2:].strip())
        if q <= 0.0:
            best_q = 0.0
        elif best_q != 0.0:
            best_q = q if best_q is None else max(best_q, q)
    return best_q is not None and best_q > 0.0


def _load_compressor(module_name: str) -> Any | None:
    try:
        return import_string(module_name)
    except ImportError:
        return None


def _compress_body(body: bytes, config: CompressionConfig) -> tuple[str, bytes] | None:
    if config.backend == "gzip":
        return "gzip", gzip.compress(body, compresslevel=config.gzip_compression_level)
    if config.backend == "brotli":
        brotli_mod = _load_compressor("brotli") or _load_compressor("brotlicffi")
        if brotli_mod is not None:
            compressed: bytes = brotli_mod.compress(body, quality=config.brotli_quality)
            return "br", compressed
        return None
    stdlib_zstd = _load_compressor("compression.zstd")
    if stdlib_zstd is not None:
        compressed_stdlib: bytes = stdlib_zstd.compress(body, level=config.zstd_compression_level)
        return "zstd", compressed_stdlib
    zstd_mod = import_optional("zstandard")
    if zstd_mod is not None:
        compressor = zstd_mod.ZstdCompressor(level=config.zstd_compression_level)
        compressed_ext: bytes = compressor.compress(body)
        return "zstd", compressed_ext
    return None


def _finalize_compressed_headers(headers: list[tuple[str, str]], encoding_name: str) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for name, value in headers:
        lower = name.lower()
        if lower in {"content-length", "content-encoding"}:
            continue
        if lower == "etag":
            trimmed = value.strip()
            if trimmed.startswith('"'):
                out.append((name, f"W/{trimmed}"))
            else:
                out.append((name, value))
        else:
            out.append((name, value))
    out.append(("content-encoding", encoding_name))
    return out


def _redact_cookie_header_value(raw_cookie: str, obfuscate_cookies: frozenset[str], redacted_value: str) -> str:
    if not obfuscate_cookies:
        return raw_cookie
    parts: list[str] = []
    for segment in raw_cookie.split(";"):
        stripped = segment.strip()
        if not stripped or "=" not in stripped:
            if stripped:
                parts.append(stripped)
            continue
        name, val = stripped.split("=", 1)
        clean_name = name.strip()
        if clean_name.lower() in obfuscate_cookies:
            parts.append(f"{clean_name}={redacted_value}")
        else:
            parts.append(f"{clean_name}={val.strip()}")
    return "; ".join(parts)


def _redact_set_cookie_header_value(raw_set_cookie: str, obfuscate_cookies: frozenset[str], redacted_value: str) -> str:
    if not obfuscate_cookies:
        return raw_set_cookie
    first, sep, rest = raw_set_cookie.partition(";")
    if "=" not in first:
        return raw_set_cookie
    name, _val = first.split("=", 1)
    if name.strip().lower() in obfuscate_cookies:
        return f"{name.strip()}={redacted_value}{sep}{rest}"
    return raw_set_cookie


def _redact_headers(
    headers: Sequence[tuple[str, str]],
    *,
    obfuscate_headers: frozenset[str],
    obfuscate_cookies: frozenset[str],
    redacted_value: str,
) -> dict[str, str]:
    redacted: dict[str, str] = {}
    for name, value in headers:
        lower = name.lower()
        if lower in obfuscate_headers:
            redacted[lower] = redacted_value
        elif lower == "cookie":
            redacted[lower] = _redact_cookie_header_value(value, obfuscate_cookies, redacted_value)
        elif lower == "set-cookie":
            redacted[lower] = _redact_set_cookie_header_value(value, obfuscate_cookies, redacted_value)
        else:
            redacted[lower] = value
    return redacted


def _redact_request_cookies(
    cookie_headers: Sequence[str],
    *,
    obfuscate_cookies: frozenset[str],
    redacted_value: str,
) -> dict[str, str]:
    cookies: dict[str, str] = {}
    for raw in cookie_headers:
        for segment in raw.split(";"):
            stripped = segment.strip()
            if not stripped or "=" not in stripped:
                continue
            name, val = stripped.split("=", 1)
            clean_name = name.strip()
            if not clean_name:
                continue
            cookies[clean_name] = redacted_value if clean_name.lower() in obfuscate_cookies else val.strip()
    return cookies


def _redact_response_cookies(
    response_headers: Sequence[tuple[str, str]],
    *,
    obfuscate_cookies: frozenset[str],
    redacted_value: str,
) -> dict[str, str]:
    cookies: dict[str, str] = {}
    for name, value in response_headers:
        if name.lower() != "set-cookie":
            continue
        first = value.split(";", 1)[0].strip()
        if "=" not in first:
            continue
        cookie_name, cookie_val = first.split("=", 1)
        clean_name = cookie_name.strip()
        if not clean_name:
            continue
        cookies[clean_name] = redacted_value if clean_name.lower() in obfuscate_cookies else cookie_val.strip()
    return cookies


def _redact_json_value(value: Any, obfuscate_keys: frozenset[str], redacted_value: str) -> Any:
    if isinstance(value, dict):
        return {
            key: (
                redacted_value
                if isinstance(key, str) and key.lower() in obfuscate_keys
                else _redact_json_value(val, obfuscate_keys, redacted_value)
            )
            for key, val in value.items()
        }
    if isinstance(value, list):
        return [_redact_json_value(item, obfuscate_keys, redacted_value) for item in value]
    return value


def _redact_request_body(
    body: bytes | None,
    *,
    obfuscate_body_fields: frozenset[str],
    redacted_value: str,
) -> Any:
    if not body:
        return ""
    try:
        parsed = decode_json(body)
    except (msgspec.DecodeError, ValueError, TypeError):
        return body.decode("utf-8", errors="replace")
    if obfuscate_body_fields:
        return _redact_json_value(parsed, obfuscate_body_fields, redacted_value)
    return parsed


def _format_text_record(record: dict[str, Any]) -> str:
    return " ".join(f"{key}={value}" for key, value in record.items())
