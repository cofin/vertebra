"""Python fallback middlewares matching Rust vertebra-http offload semantics."""

import gzip
import ipaddress
import logging
import time
from collections.abc import Callable, Iterable, Sequence
from functools import lru_cache, partial
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework.middleware.config import (
    AllowedHostsConfig,
    CompressionConfig,
    CORSConfig,
    ProxyHeadersConfig,
)
from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
from vertebra.framework.routing.negotiation import accepts_encoding
from vertebra.server.offload import (
    evaluate_cors_preflight,
    evaluate_cors_response_headers,
    is_rust_offload_active,
)
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.module_loader import import_optional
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
                parsed_suffix = split_host_and_port(suffix_raw) if ":" in suffix_raw else (suffix_raw, None)
                if parsed_suffix is not None:
                    suffix_host, suffix_port = parsed_suffix
                    if suffix_host.startswith(".") and len(suffix_host) > 1:
                        wildcard_suffixes.append((suffix_host.lower(), suffix_port))
            else:
                parsed_entry = split_host_and_port(trimmed)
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
        parsed = split_host_and_port(raw_host)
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
        "_strip_untrusted",
        "_trusted_networks",
        "_trusted_proxy_hops",
    )

    def __init__(self, config: ProxyHeadersConfig) -> None:
        """Compile trusted proxy CIDR blocks once."""
        self._trusted_networks: tuple[_IpNetwork, ...] = _parse_trusted_networks(config.trusted_hosts)
        self._trusted_proxy_hops: int | None = config.trusted_proxy_hops
        self._strip_untrusted: bool = config.strip_untrusted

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
            request = _rebuild_request(request, headers=headers, client=client, tls=tls)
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
        if not request.headers:
            return None
        peer_client = request.client
        peer_ip = _parse_ip(peer_client[0]) if peer_client is not None else None
        if peer_ip is None or not _ip_in_networks(peer_ip, self._trusted_networks):
            strip_set = _PROXY_UNTRUSTED_ALL if self._strip_untrusted else _PROXY_IDENTITY_HEADERS
            if not any(request.headers.get(header) is not None for header in strip_set):
                return None
            filtered = [(k, v) for k, v in request.headers.items() if k.lower() not in strip_set]
            return filtered, peer_client, request.scheme == "https", request.headers.get("host")
        if self._trusted_proxy_hops == 0:
            return None
        client, tls, forwarded_host = _resolve_trusted_forwarding(
            request, self._trusted_networks, self._trusted_proxy_hops
        )
        raw_headers = request.headers.items()
        if forwarded_host is None:
            return raw_headers, client, tls, request.headers.get("host")
        headers = [(k, v) for k, v in raw_headers if k.lower() != "host"]
        headers.append(("host", forwarded_host))
        return headers, client, tls, forwarded_host


class CORSMiddleware:
    """Handle CORS preflight requests and attach CORS response headers in Python fallback mode."""

    __slots__ = ("_no_origin_headers", "_spec")

    def __init__(self, config: CORSConfig) -> None:
        """Precompute the framework-neutral CorsOffloadSpec."""
        spec = config.to_offload_spec()
        self._spec = spec
        invalid_wildcard = spec.allow_credentials and "*" in spec.allow_origins
        needs_vary_origin = not invalid_wildcard and (
            spec.allow_credentials or "*" not in spec.allow_origins or spec.allow_origin_regex is not None
        )
        self._no_origin_headers: tuple[tuple[str, str], ...] = (("vary", "Origin"),) if needs_vary_origin else ()

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Short-circuit OPTIONS preflight or merge CORS headers onto the downstream response."""
        origin = request.headers.get("origin")
        if origin is None:
            response = await call_next(request)
            if self._no_origin_headers:
                return _merge_response_headers(response, self._no_origin_headers)
            return response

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
        "_compress",
        "_config",
        "_encoding",
        "_exclude_content_types",
        "_exclude_paths",
    )

    def __init__(self, config: CompressionConfig) -> None:
        """Compile path and content-type exclusion rules once."""
        self._encoding = "br" if config.backend == "brotli" else config.backend
        level = {
            "gzip": config.gzip_compression_level,
            "br": config.brotli_quality,
            "zstd": config.zstd_compression_level,
        }
        self._compress = _resolve_compression_backend(self._encoding, level[self._encoding])
        self._config = config
        self._exclude_paths = _PathMatcher(config.exclude_paths)
        self._exclude_content_types: frozenset[str] = frozenset(
            ct.split(";", 1)[0].strip().lower() for ct in config.exclude_content_types if ct.strip()
        )

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Compress the response body when eligible and attach Content-Encoding and Vary."""
        req_path = request.path.split("?", 1)[0]
        if self._exclude_paths.matches(req_path):
            return await call_next(request)
        response = await call_next(request)
        if response.status < 200 or response.status in (204, 304):
            return response
        body_len = len(response.body)
        if body_len == 0 or body_len < self._config.minimum_size:
            return response

        content_type: str | None = None
        for raw_name, raw_value in response.headers:
            lower_name = raw_name.lower()
            if lower_name == b"content-encoding":
                return response
            if lower_name == b"content-type":
                content_type = raw_value.decode("latin-1")
        if content_type is None or not self._is_compressible(content_type):
            return response

        decoded_headers = _decode_response_headers(response.headers)
        accept_encoding = request.headers.get("accept-encoding")
        if self._compress is None or not accept_encoding or not accepts_encoding(accept_encoding, self._encoding):
            response.set_header("vary", _vary_value(decoded_headers, ("Accept-Encoding",)))
            return response
        final_headers = _finalize_compressed_headers(decoded_headers, self._encoding)
        return Response(response.status, self._compress(bytes(response.body)), final_headers, response.request_id)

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
        "_field_extractors",
        "_logger",
        "_needs_resp_headers",
        "_needs_trace",
        "_obfuscate_body_fields",
        "_obfuscate_cookies",
        "_obfuscate_headers",
        "_request_fields",
        "_response_fields",
    )

    def __init__(self, config: "RequestLoggingConfig") -> None:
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
        extractors, needs_resp_headers, needs_trace = self._compile_field_extractors()
        self._field_extractors: tuple[tuple[str, _LogFieldExtractor], ...] = extractors
        self._needs_resp_headers: bool = needs_resp_headers
        self._needs_trace: bool = needs_trace

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        """Measure request duration and emit a redacted structured record."""
        if not self._config.enabled:
            return await call_next(request)
        if self._config.sink is None and not self._logger.isEnabledFor(self._config.log_level):
            return await call_next(request)
        req_path = request.path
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

    @staticmethod
    def _resolve_trace_context(
        request: Request,
        response: Response,
        resp_headers: list[tuple[str, str]] | None,
    ) -> tuple[TraceContext | None, list[tuple[str, str]] | None]:
        current = TraceContext.current()
        if current is not None:
            return current, resp_headers
        inbound = request.headers.get("traceparent")
        if inbound:
            parsed = TraceContext.parse(inbound)
            if parsed is not None:
                return parsed, resp_headers
        if resp_headers is None:
            resp_headers = _decode_response_headers(response.headers)
        for name, val in resp_headers:
            if name.lower() == "traceparent":
                parsed = TraceContext.parse(val)
                if parsed is not None:
                    return parsed, resp_headers
        return None, resp_headers

    def _compile_field_extractors(
        self,
    ) -> tuple[tuple[tuple[str, "_LogFieldExtractor"], ...], bool, bool]:
        request_table: dict[str, tuple[str, _LogFieldExtractor]] = {
            "method": ("method", _log_method),
            "path": ("path", _log_path),
            "query": ("query", _log_query),
            "client_ip": ("client_ip", _log_client_ip),
            "remote_addr": ("client_ip", _log_client_ip),
            "client": ("client_ip", _log_client_ip),
            "scheme": ("scheme", _log_scheme),
            "host": ("host", _log_host),
            "protocol": ("protocol", _log_protocol),
            "http_version": ("protocol", _log_protocol),
            "referer": ("referer", _log_referer),
            "user_agent": ("user_agent", _log_user_agent),
            "request_id": ("request_id", _log_request_id),
            "trace_id": ("trace_id", _log_trace_id),
            "span_id": ("span_id", _log_span_id),
            "headers": ("headers", self._extract_request_headers),
            "request_headers": ("headers", self._extract_request_headers),
            "cookies": ("cookies", self._extract_request_cookies),
            "request_cookies": ("cookies", self._extract_request_cookies),
            "body": ("body", self._extract_request_body),
            "request_body": ("body", self._extract_request_body),
            "response_headers": ("response_headers", self._extract_response_headers),
            "response_cookies": ("response_cookies", self._extract_response_cookies),
        }
        response_table: dict[str, tuple[str, _LogFieldExtractor]] = {
            "status": ("status", _log_status),
            "status_code": ("status", _log_status),
            "body_size": ("body_size", _log_body_size),
            "bytes": ("body_size", _log_body_size),
            "content_length": ("body_size", _log_body_size),
            "duration_ms": ("duration_ms", _log_duration_ms),
            "duration": ("duration_ms", _log_duration_ms),
            "duration_us": ("duration_us", _log_duration_us),
            "headers": ("response_headers", self._extract_response_headers),
            "response_headers": ("response_headers", self._extract_response_headers),
            "cookies": ("response_cookies", self._extract_response_cookies),
            "response_cookies": ("response_cookies", self._extract_response_cookies),
            "body": ("response_body", self._extract_response_body),
            "response_body": ("response_body", self._extract_response_body),
        }
        compiled: list[tuple[str, _LogFieldExtractor]] = []
        needs_resp_headers = False
        needs_trace = False
        for field in self._request_fields:
            entry = request_table.get(field)
            if entry is None:
                continue
            compiled.append(entry)
            if field in {"request_id", "trace_id", "span_id", "response_headers", "response_cookies"}:
                needs_resp_headers = True
            if field in {"trace_id", "span_id"}:
                needs_trace = True
        for field in self._response_fields:
            entry = response_table.get(field)
            if entry is None:
                continue
            compiled.append(entry)
            if field in {"headers", "response_headers", "cookies", "response_cookies"}:
                needs_resp_headers = True
        return tuple(compiled), needs_resp_headers, needs_trace

    def _extract_request_headers(
        self,
        request: Request,
        _response: Response,
        _req_path: str,
        _duration_ns: int,
        _state: "_LogRecordState",
    ) -> Any:
        return self._redact_headers_map(request.headers.items())

    def _extract_request_cookies(
        self,
        request: Request,
        _response: Response,
        _req_path: str,
        _duration_ns: int,
        _state: "_LogRecordState",
    ) -> Any:
        return _redact_request_cookies(
            request.headers.get_all("cookie"),
            obfuscate_cookies=self._obfuscate_cookies,
            redacted_value=self._config.redacted_value,
        )

    def _extract_request_body(
        self,
        request: Request,
        _response: Response,
        _req_path: str,
        _duration_ns: int,
        _state: "_LogRecordState",
    ) -> Any:
        return self._redact_body_value(request.body)

    def _extract_response_headers(
        self,
        _request: Request,
        response: Response,
        _req_path: str,
        _duration_ns: int,
        state: "_LogRecordState",
    ) -> Any:
        return self._redact_headers_map(state.ensure_resp_headers(response))

    def _extract_response_cookies(
        self,
        _request: Request,
        response: Response,
        _req_path: str,
        _duration_ns: int,
        state: "_LogRecordState",
    ) -> Any:
        return self._redact_response_cookies_map(state.ensure_resp_headers(response))

    def _extract_response_body(
        self,
        _request: Request,
        response: Response,
        _req_path: str,
        _duration_ns: int,
        _state: "_LogRecordState",
    ) -> Any:
        return self._redact_body_value(response.body)

    def _build_record(
        self,
        request: Request,
        response: Response,
        *,
        req_path: str,
        duration_ns: int,
    ) -> dict[str, Any]:
        record: dict[str, Any] = {}
        state = _LogRecordState() if (self._needs_resp_headers or self._needs_trace) else _EMPTY_LOG_RECORD_STATE
        for key, extractor in self._field_extractors:
            value = extractor(request, response, req_path, duration_ns, state)
            if value is not _OMIT:
                record[key] = value
        return record

    def _redact_headers_map(self, headers: Sequence[tuple[str, str]]) -> dict[str, str]:
        return _redact_headers(
            headers,
            obfuscate_headers=self._obfuscate_headers,
            obfuscate_cookies=self._obfuscate_cookies,
            redacted_value=self._config.redacted_value,
        )

    def _redact_response_cookies_map(self, response_headers: Sequence[tuple[str, str]]) -> dict[str, str]:
        return _redact_response_cookies(
            response_headers,
            obfuscate_cookies=self._obfuscate_cookies,
            redacted_value=self._config.redacted_value,
        )

    def _redact_body_value(self, body: bytes | None) -> Any:
        return _redact_request_body(
            body,
            obfuscate_body_fields=self._obfuscate_body_fields,
            redacted_value=self._config.redacted_value,
        )


def build_builtin_middlewares(
    *,
    proxy_headers_config: ProxyHeadersConfig | None = None,
    allowed_hosts_config: AllowedHostsConfig | None = None,
    cors_config: CORSConfig | None = None,
    compression_config: CompressionConfig | None = None,
    request_logging_config: "RequestLoggingConfig | None" = None,
    rust_offload_active: bool | None = None,
) -> tuple[MiddlewareCallable, ...]:
    """Assemble active Python fallback middlewares in outer-to-inner parity with Rust vertebra-http."""
    offload_active = is_rust_offload_active() if rust_offload_active is None else rust_offload_active
    middlewares: list[MiddlewareCallable] = []
    if proxy_headers_config is not None and not offload_active:
        middlewares.append(ProxyHeadersMiddleware(proxy_headers_config))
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
_OMIT: object = object()

type _LogFieldExtractor = Callable[[Request, Response, str, int, "_LogRecordState"], Any]


class _LogRecordState:
    __slots__ = ("resp_headers", "trace_ctx", "trace_resolved")

    def __init__(self) -> None:
        self.resp_headers: list[tuple[str, str]] | None = None
        self.trace_ctx: TraceContext | None = None
        self.trace_resolved = False

    def ensure_resp_headers(self, response: Response) -> list[tuple[str, str]]:
        if self.resp_headers is None:
            self.resp_headers = _decode_response_headers(response.headers)
        return self.resp_headers

    def ensure_trace_context(self, request: Request, response: Response) -> TraceContext | None:
        if not self.trace_resolved:
            self.trace_ctx, self.resp_headers = RequestLoggingMiddleware._resolve_trace_context(
                request, response, self.resp_headers
            )
            self.trace_resolved = True
        return self.trace_ctx


_EMPTY_LOG_RECORD_STATE = _LogRecordState()


def _log_method(request: Request, _response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> str:
    return request.method


def _log_path(_request: Request, _response: Response, req_path: str, _dur: int, _st: _LogRecordState) -> str:
    return req_path


def _log_query(request: Request, _response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> str:
    return request.query or ""


def _log_client_ip(request: Request, _response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> str:
    proxy_client = request.state.get("proxy_client")
    if isinstance(proxy_client, tuple) and proxy_client:
        return str(proxy_client[0])
    if request.client is not None:
        return request.client[0]
    return ""


def _log_scheme(request: Request, _response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> str:
    return str(request.state.get("proxy_scheme") or request.scheme)


def _log_host(request: Request, _response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> str:
    return str(request.state.get("proxy_host") or request.host)


def _log_protocol(request: Request, _response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> str:
    return request.http_version


def _log_referer(request: Request, _response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> str:
    return request.headers.get("referer") or ""


def _log_user_agent(request: Request, _response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> str:
    return request.headers.get("user-agent") or ""


def _log_request_id(request: Request, response: Response, _req_path: str, _dur: int, st: _LogRecordState) -> Any:
    req_id_hdr = request.headers.get("x-request-id")
    if req_id_hdr is None:
        for name, val in st.ensure_resp_headers(response):
            if name.lower() == "x-request-id":
                req_id_hdr = val
                break
    return _OMIT if req_id_hdr is None else req_id_hdr


def _log_trace_id(request: Request, response: Response, _req_path: str, _dur: int, st: _LogRecordState) -> Any:
    trace_ctx = st.ensure_trace_context(request, response)
    return _OMIT if trace_ctx is None else trace_ctx.trace_id


def _log_span_id(request: Request, response: Response, _req_path: str, _dur: int, st: _LogRecordState) -> Any:
    trace_ctx = st.ensure_trace_context(request, response)
    return _OMIT if trace_ctx is None else trace_ctx.span_id


def _log_status(_request: Request, response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> int:
    return response.status


def _log_body_size(_request: Request, response: Response, _req_path: str, _dur: int, _st: _LogRecordState) -> int:
    return len(response.body)


def _log_duration_ms(_request: Request, _response: Response, _req_path: str, dur: int, _st: _LogRecordState) -> float:
    return round(dur / 1_000_000.0, 3)


def _log_duration_us(_request: Request, _response: Response, _req_path: str, dur: int, _st: _LogRecordState) -> int:
    return dur // 1_000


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


def _has_valid_host_chars(value: str) -> bool:
    return all(0x21 <= ord(ch) <= 0x7E and ch not in _INVALID_HOST_CHARS for ch in value)


def split_host_and_port(raw: str) -> tuple[str, str | None] | None:
    trimmed = raw.strip()
    if not trimmed or not _has_valid_host_chars(trimmed):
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
    return bool(host) and len(host) <= 1024 and _has_valid_host_chars(host)


def _select_forwarded_value(
    entries: Sequence[str],
    skipped: int,
    elements: list[dict[str, str]],
    target_idx: int | None,
    key: str,
) -> str | None:
    if entries:
        return entries[max(0, len(entries) - 1 - skipped)]
    return _resolve_forwarded_param(elements, target_idx, key)


def _resolve_trusted_forwarding(
    request: Request,
    trusted_networks: tuple[_IpNetwork, ...],
    trusted_proxy_hops: int | None,
) -> tuple[tuple[str, int] | None, bool, str | None]:
    """Resolve the client address, TLS flag, and host that a trusted proxy forwarded.

    The caller has already checked that the peer is trusted and that ``trusted_proxy_hops`` is
    not ``0``. Selection mirrors the trusted branch of ``CompiledProxyHeaders::apply`` in
    ``crates/vertebra-http/src/tls.rs``: walk ``X-Forwarded-For`` (or the RFC 7239 ``for``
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

    resolved_proto = _select_forwarded_value(xfp_entries, skipped, forwarded_elements, forwarded_target_idx, "proto")
    if resolved_proto is not None:
        proto_lower = resolved_proto.lower()
        if proto_lower in {"https", "wss"}:
            effective_tls = True
        elif proto_lower in {"http", "ws"}:
            effective_tls = False

    resolved_host = _select_forwarded_value(xfh_entries, skipped, forwarded_elements, forwarded_target_idx, "host")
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
        app=request.app,
        client=client,
    )
    if request.state:
        rebuilt.state.update(request.state)
    return rebuilt


def _decode_response_headers(raw_headers: list[tuple[bytes, bytes]]) -> list[tuple[str, str]]:
    return [(k.decode("latin-1"), v.decode("latin-1")) for k, v in raw_headers]


def _vary_value(headers: Sequence[tuple[str, str]], tokens: Iterable[str]) -> str:
    parts: list[str] = []
    for name, value in headers:
        if name.lower() == "vary":
            for raw_part in value.split(","):
                part = raw_part.strip()
                if part and part not in parts:
                    parts.append(part)
    covered = {part.lower() for part in parts}
    for raw_token in tokens:
        token = raw_token.strip()
        if token and "*" not in covered and token.lower() not in covered:
            parts.append(token)
            covered.add(token.lower())
    return ", ".join(parts)


def _merge_response_headers(response: Response, extra_headers: Sequence[tuple[str, str]]) -> Response:
    """Set ``extra_headers`` on ``response`` in place and return the same object.

    Mutating in place keeps a streamed handler result streaming: the dispatcher recognizes its
    placeholder response by identity.
    """
    vary_tokens: list[str] = []
    for name, value in extra_headers:
        if name.lower() == "vary":
            vary_tokens.extend(value.split(","))
        else:
            response.set_header(name, value)
    if vary_tokens:
        response.set_header("vary", _vary_value(_decode_response_headers(response.headers), vary_tokens))
    return response


@lru_cache(maxsize=64)
def _resolve_compression_backend(encoding: str, level: int) -> Callable[[bytes], bytes] | None:
    """Bind the configured codec once. Shared callables must support concurrent requests."""
    if encoding == "gzip":
        return partial(gzip.compress, compresslevel=level)
    if encoding == "br":
        brotli = import_optional("brotli") or import_optional("brotlicffi")
        return partial(brotli.compress, quality=level) if brotli else None
    zstd = import_optional("compression.zstd") or import_optional("zstandard")
    return partial(zstd.compress, level=level) if zstd else None


def _finalize_compressed_headers(headers: list[tuple[str, str]], encoding_name: str) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for name, value in headers:
        lower = name.lower()
        if lower in {"content-length", "content-encoding", "vary"}:
            continue
        if lower == "etag":
            trimmed = value.strip()
            out.append((name, f"W/{trimmed}" if trimmed.startswith('"') else value))
        else:
            out.append((name, value))
    out.append(("vary", _vary_value(headers, ("Accept-Encoding",))))
    out.append(("content-encoding", encoding_name))
    return out


def _parse_cookie_pair(
    segment: str,
    obfuscate_cookies: frozenset[str],
    redacted_value: str,
) -> tuple[str, str] | None:
    stripped = segment.strip()
    if not stripped or "=" not in stripped:
        return None
    name, val = stripped.split("=", 1)
    clean_name = name.strip()
    if not clean_name:
        return None
    return clean_name, redacted_value if clean_name.lower() in obfuscate_cookies else val.strip()


def _redact_cookie_header_value(raw_cookie: str, obfuscate_cookies: frozenset[str], redacted_value: str) -> str:
    if not obfuscate_cookies:
        return raw_cookie
    parts: list[str] = []
    for segment in raw_cookie.split(";"):
        parsed = _parse_cookie_pair(segment, obfuscate_cookies, redacted_value)
        if parsed is not None:
            parts.append(f"{parsed[0]}={parsed[1]}")
        elif stripped := segment.strip():
            parts.append(stripped)
    return "; ".join(parts)


def _redact_set_cookie_header_value(raw_set_cookie: str, obfuscate_cookies: frozenset[str], redacted_value: str) -> str:
    if not obfuscate_cookies:
        return raw_set_cookie
    first, sep, rest = raw_set_cookie.partition(";")
    parsed = _parse_cookie_pair(first, obfuscate_cookies, redacted_value)
    if parsed is not None and parsed[0].lower() in obfuscate_cookies:
        return f"{parsed[0]}={parsed[1]}{sep}{rest}"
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
            parsed = _parse_cookie_pair(segment, obfuscate_cookies, redacted_value)
            if parsed is not None:
                cookies[parsed[0]] = parsed[1]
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
        parsed = _parse_cookie_pair(value.split(";", 1)[0], obfuscate_cookies, redacted_value)
        if parsed is not None:
            cookies[parsed[0]] = parsed[1]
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


def _escape_logfmt_value(raw: str) -> str:
    escaped_chars: list[str] = []
    needs_quotes = False
    for ch in raw:
        code = ord(ch)
        if ch == "\r":
            escaped_chars.append("\\r")
            needs_quotes = True
        elif ch == "\n":
            escaped_chars.append("\\n")
            needs_quotes = True
        elif ch == "\t":
            escaped_chars.append("\\t")
            needs_quotes = True
        elif code < 0x20 or code == 0x7F:
            escaped_chars.append(f"\\x{code:02x}")
            needs_quotes = True
        elif ch == "\\":
            escaped_chars.append("\\\\")
            needs_quotes = True
        elif ch == '"':
            escaped_chars.append('\\"')
            needs_quotes = True
        else:
            if ch.isspace() or ch == "=":
                needs_quotes = True
            escaped_chars.append(ch)
    escaped = "".join(escaped_chars)
    return f'"{escaped}"' if needs_quotes else escaped


def _format_text_record(record: dict[str, Any]) -> str:
    return " ".join(
        f"{_escape_logfmt_value(str(key))}={_escape_logfmt_value(str(value))}" for key, value in record.items()
    )
