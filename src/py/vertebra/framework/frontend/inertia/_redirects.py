"""Inertia.js v3 redirect responses and 303/PRG redirect enforcement middleware."""

import urllib.parse
from collections.abc import Mapping, MutableMapping
from typing import TYPE_CHECKING, Any, Final

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework.frontend.inertia._state import (
    _pop_clear_flash_cookie,
    _pop_staged_flash_cookie,
    persist_transient_state_for_redirect,
)

if TYPE_CHECKING:
    from vertebra.framework.middleware.pipeline import NextHandler

__all__ = (
    "InertiaBack",
    "InertiaExternalRedirect",
    "InertiaRedirect",
    "InertiaRedirectMiddleware",
)


class InertiaRedirect(msgspec.Struct, frozen=True):
    """Same-origin Inertia redirect emitting 307/303 or 409 ``X-Inertia-Redirect`` for fragment targets."""

    request: Any
    """Active HTTP request used to determine method, origin, Inertia headers, and transient state."""
    redirect_to: str
    """Validated destination URL (sanitized to a safe relative or same-origin URL, falling back to ``/``)."""
    status_code: int | None = None
    """Resolved HTTP status code (409 for Inertia fragment redirects, 307 for GET, 303 for non-GET)."""
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    """Outbound HTTP headers including ``Location`` or ``X-Inertia-Redirect`` and any staged flash cookie."""
    fragment: str | None = None
    """Optional URL fragment appended to ``redirect_to``."""
    config: Any = None
    """Optional ``InertiaConfig`` used for sessionless PRG flash cookie persistence."""
    extra_set_cookie: str | None = None
    """Optional staged sessionless flash ``Set-Cookie`` header attached when ``headers`` already contains one."""

    def __post_init__(self) -> None:
        """Sanitize destination URL, resolve Inertia status/headers, and persist pending transient state."""
        resolved_config = _resolve_inertia_config(self.request, self.config)
        safe_target = _sanitize_same_origin_url(self.redirect_to, self.request, fallback="/")
        safe_target = _apply_fragment(safe_target, self.fragment)
        status, out_headers, extra_cookie = _build_redirect_headers(
            request=self.request,
            target_url=safe_target,
            requested_status=self.status_code,
            base_headers=self.headers,
            config=resolved_config,
            external=False,
        )
        msgspec.structs.force_setattr(self, "redirect_to", safe_target)
        msgspec.structs.force_setattr(self, "status_code", status)
        msgspec.structs.force_setattr(self, "headers", out_headers)
        msgspec.structs.force_setattr(self, "extra_set_cookie", extra_cookie)

    @property
    def status(self) -> int:
        """Resolved HTTP status code for this redirect."""
        return self.status_code if self.status_code is not None else 303

    @property
    def location(self) -> str:
        """Sanitized redirect destination URL."""
        return self.redirect_to

    def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]:
        """Serialize into the ``(status, headers, body)`` tuple submitted on Vertebra's fast path."""
        pairs = _header_dict_to_bytes_pairs(self.headers, self.extra_set_cookie)
        return (self.status, pairs, b"")

    def to_response(self) -> Response:
        """Materialize a native ``Response`` object for this redirect."""
        pairs = _header_dict_to_str_pairs(self.headers, self.extra_set_cookie)
        return Response(status=self.status, body=b"", headers=pairs)


class InertiaBack(msgspec.Struct, frozen=True):
    """Inertia redirect navigating back to the request ``Referer`` with safe same-origin fallback."""

    request: Any
    """Active HTTP request whose ``Referer`` header supplies the target URL when safe."""
    fallback: str = "/"
    """Fallback destination URL used when ``Referer`` is missing or unsafe."""
    status_code: int | None = None
    """Resolved HTTP status code (409 for Inertia fragment redirects, 307 for GET, 303 for non-GET)."""
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    """Outbound HTTP headers including ``Location`` or ``X-Inertia-Redirect`` and any staged flash cookie."""
    fragment: str | None = None
    """Optional URL fragment appended to the resolved back target."""
    config: Any = None
    """Optional ``InertiaConfig`` used for sessionless PRG flash cookie persistence."""
    redirect_to: str = "/"
    """Resolved sanitized destination URL computed from ``Referer`` or ``fallback``."""
    extra_set_cookie: str | None = None
    """Optional staged sessionless flash ``Set-Cookie`` header attached when ``headers`` already contains one."""

    def __post_init__(self) -> None:
        """Validate ``Referer`` and ``fallback``, resolve status/headers, and persist pending transient state."""
        resolved_config = _resolve_inertia_config(self.request, self.config)
        safe_fallback = _sanitize_same_origin_url(self.fallback, self.request, fallback="/")
        referer = _get_header(self.request, "Referer")
        safe_target = _sanitize_same_origin_url(referer, self.request, fallback=safe_fallback)
        safe_target = _apply_fragment(safe_target, self.fragment)
        status, out_headers, extra_cookie = _build_redirect_headers(
            request=self.request,
            target_url=safe_target,
            requested_status=self.status_code,
            base_headers=self.headers,
            config=resolved_config,
            external=False,
        )
        msgspec.structs.force_setattr(self, "fallback", safe_fallback)
        msgspec.structs.force_setattr(self, "redirect_to", safe_target)
        msgspec.structs.force_setattr(self, "status_code", status)
        msgspec.structs.force_setattr(self, "headers", out_headers)
        msgspec.structs.force_setattr(self, "extra_set_cookie", extra_cookie)

    @property
    def status(self) -> int:
        """Resolved HTTP status code for this redirect."""
        return self.status_code if self.status_code is not None else 303

    @property
    def location(self) -> str:
        """Sanitized back-navigation destination URL."""
        return self.redirect_to

    def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]:
        """Serialize into the ``(status, headers, body)`` tuple submitted on Vertebra's fast path."""
        pairs = _header_dict_to_bytes_pairs(self.headers, self.extra_set_cookie)
        return (self.status, pairs, b"")

    def to_response(self) -> Response:
        """Materialize a native ``Response`` object for this back redirect."""
        pairs = _header_dict_to_str_pairs(self.headers, self.extra_set_cookie)
        return Response(status=self.status, body=b"", headers=pairs)


class InertiaExternalRedirect(msgspec.Struct, frozen=True):
    """External redirect emitting 409 ``X-Inertia-Location`` for Inertia XHRs or 307/303 ``Location`` otherwise."""

    request: Any
    """Active HTTP request used to detect Inertia requests and persist transient state."""
    redirect_to: str
    """Validated destination URL (http/https or safe single-slash relative path; unsafe values fall back to ``/``)."""
    status_code: int | None = None
    """Resolved HTTP status code (409 for Inertia requests, 307 for GET, 303 for non-GET)."""
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    """Outbound HTTP headers including ``X-Inertia-Location`` or ``Location`` and any staged flash cookie."""
    config: Any = None
    """Optional ``InertiaConfig`` used for sessionless PRG flash cookie persistence."""
    extra_set_cookie: str | None = None
    """Optional staged sessionless flash ``Set-Cookie`` header attached when ``headers`` already contains one."""

    def __post_init__(self) -> None:
        """Validate the external destination URL, resolve headers, and persist pending transient state."""
        resolved_config = _resolve_inertia_config(self.request, self.config)
        safe_target = _sanitize_external_url(self.redirect_to, fallback="/")
        status, out_headers, extra_cookie = _build_redirect_headers(
            request=self.request,
            target_url=safe_target,
            requested_status=self.status_code,
            base_headers=self.headers,
            config=resolved_config,
            external=True,
        )
        msgspec.structs.force_setattr(self, "redirect_to", safe_target)
        msgspec.structs.force_setattr(self, "status_code", status)
        msgspec.structs.force_setattr(self, "headers", out_headers)
        msgspec.structs.force_setattr(self, "extra_set_cookie", extra_cookie)

    @property
    def status(self) -> int:
        """Resolved HTTP status code for this external redirect."""
        return self.status_code if self.status_code is not None else 409

    @property
    def location(self) -> str:
        """Validated external destination URL."""
        return self.redirect_to

    def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]:
        """Serialize into the ``(status, headers, body)`` tuple submitted on Vertebra's fast path."""
        pairs = _header_dict_to_bytes_pairs(self.headers, self.extra_set_cookie)
        return (self.status, pairs, b"")

    def to_response(self) -> Response:
        """Materialize a native ``Response`` object for this external redirect."""
        pairs = _header_dict_to_str_pairs(self.headers, self.extra_set_cookie)
        return Response(status=self.status, body=b"", headers=pairs)


class InertiaRedirectMiddleware:
    """Native middleware enforcing 303 redirects for Inertia PUT/PATCH/DELETE and PRG flash persistence."""

    __slots__ = ("_config",)

    def __init__(self, config: Any = None) -> None:
        """Initialize the redirect middleware with an optional ``InertiaConfig``."""
        self._config = config

    @property
    def config(self) -> Any:
        """Active ``InertiaConfig`` associated with this middleware."""
        return self._config

    async def __call__(self, request: Request, call_next: "NextHandler") -> Response:
        """Enforce Inertia 303 redirect status, persist PRG transient state, and emit flash cookies."""
        if self._config is not None:
            req_state = getattr(request, "state", None)
            if isinstance(req_state, MutableMapping):
                req_state.setdefault(_INERTIA_CONFIG_STATE_KEY, self._config)

        response = await call_next(request)

        is_inertia = _is_inertia_request(request)
        method_upper = getattr(request, "method", "GET").upper()
        if is_inertia and method_upper in _INERTIA_303_METHODS and response.status in _REWRITE_TO_303_STATUSES:
            decoded_headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in response.headers]
            response = Response(
                status=303,
                body=response.body,
                headers=decoded_headers,
                request_id=response.request_id,
            )

        is_redirect = 300 <= response.status < 400 or _is_inertia_409_redirect(response)
        if is_redirect:
            persistence = persist_transient_state_for_redirect(request, config=self._config)
            if persistence.set_cookie_header is not None:
                _append_set_cookie_if_missing(response, persistence.set_cookie_header)

        staged_cookie = _pop_staged_flash_cookie(request)
        clear_cookie = _pop_clear_flash_cookie(request)
        if staged_cookie is not None:
            _append_set_cookie_if_missing(response, staged_cookie)
        elif clear_cookie is not None:
            _append_set_cookie_if_missing(response, clear_cookie)

        return response


_INERTIA_CONFIG_STATE_KEY: Final[str] = "_inertia_config"
_INERTIA_303_METHODS: Final[frozenset[str]] = frozenset({"PUT", "PATCH", "DELETE"})
_REWRITE_TO_303_STATUSES: Final[frozenset[int]] = frozenset({301, 302, 307})


def _get_header(request: Any, name: str) -> str | None:
    """Lookup an HTTP request header case-insensitively."""
    headers = getattr(request, "headers", None)
    if headers is None:
        return None
    get_last = getattr(headers, "get_last", None)
    if callable(get_last):
        val = get_last(name.lower())
        return str(val) if val is not None else None
    if hasattr(headers, "get"):
        val = headers.get(name)
        if val is not None:
            return str(val)
        lower_name = name.lower()
        val = headers.get(lower_name)
        if val is not None:
            return str(val)
        if hasattr(headers, "items"):
            for key, item_val in headers.items():
                if str(key).lower() == lower_name:
                    return str(item_val)
    return None


def _is_inertia_request(request: Any) -> bool:
    """Return True when ``request`` carries ``X-Inertia: true``."""
    return (_get_header(request, "X-Inertia") or "").lower() == "true"


def _resolve_inertia_config(request: Any, explicit_config: Any) -> Any:
    """Resolve explicit or request-state ``InertiaConfig`` when available."""
    if explicit_config is not None:
        return explicit_config
    req_state = getattr(request, "state", None)
    if isinstance(req_state, Mapping):
        return req_state.get(_INERTIA_CONFIG_STATE_KEY)
    return None


def _has_control_chars(value: str) -> bool:
    """Return True when ``value`` contains ASCII control characters (0x00-0x1F or 0x7F)."""
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)


def _request_origin(request: Any) -> tuple[str, str] | None:
    """Extract ``(scheme, host)`` origin tuple from ``request`` when available."""
    host = getattr(request, "host", None)
    if not host:
        host = _get_header(request, "Host")
    if not host:
        return None
    scheme = getattr(request, "scheme", None) or "http"
    return str(scheme).lower(), str(host).lower()


def _sanitize_same_origin_url(url: str | None, request: Any, *, fallback: str = "/") -> str:
    """Validate a redirect URL as single-slash relative or same-origin, returning ``fallback`` if unsafe."""
    if not url:
        return fallback
    if _has_control_chars(url) or "\\" in url:
        return fallback
    if url.startswith("//"):
        return fallback
    if url.startswith("/"):
        return url

    parsed = urllib.parse.urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.netloc:
        return fallback
    origin = _request_origin(request)
    if origin is None:
        return fallback
    req_scheme, req_host = origin
    if scheme != req_scheme or parsed.netloc.lower() != req_host:
        return fallback
    return url


def _sanitize_external_url(url: str | None, *, fallback: str = "/") -> str:
    """Validate an external redirect URL allowing http/https or single-slash relative targets."""
    if not url:
        return fallback
    if _has_control_chars(url) or "\\" in url or url.startswith("//"):
        return fallback
    if url.startswith("/"):
        return url
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme.lower() in {"http", "https"} and parsed.netloc:
        return url
    return fallback


def _apply_fragment(url: str, fragment: str | None) -> str:
    """Append a validated ``fragment`` onto ``url`` when not already carrying one."""
    if not fragment:
        return url
    cleaned = fragment.lstrip("#")
    if not cleaned or _has_control_chars(cleaned) or "\\" in cleaned:
        return url
    if "#" in url:
        return url
    return f"{url}#{cleaned}"


def _build_redirect_headers(
    *,
    request: Any,
    target_url: str,
    requested_status: int | None,
    base_headers: Mapping[str, str],
    config: Any,
    external: bool,
) -> tuple[int, dict[str, str], str | None]:
    """Compute redirect status, header dictionary, and optional extra Set-Cookie header."""
    is_inertia = _is_inertia_request(request)
    method_upper = getattr(request, "method", "GET").upper()
    out_headers = dict(base_headers)

    if external and is_inertia:
        status = 409
        out_headers["X-Inertia-Location"] = target_url
    elif not external and is_inertia and "#" in target_url:
        status = 409
        out_headers["X-Inertia-Redirect"] = target_url
    else:
        status = requested_status if requested_status is not None else (307 if method_upper == "GET" else 303)
        out_headers["Location"] = target_url

    persistence = persist_transient_state_for_redirect(request, config=config)
    extra_cookie: str | None = None
    staged_cookie = persistence.set_cookie_header or _pop_staged_flash_cookie(request)
    if staged_cookie is not None:
        existing_set_cookie_key = next((k for k in out_headers if k.lower() == "set-cookie"), None)
        if existing_set_cookie_key is None:
            out_headers["Set-Cookie"] = staged_cookie
        elif out_headers[existing_set_cookie_key] != staged_cookie:
            extra_cookie = staged_cookie
        _pop_staged_flash_cookie(request)

    return status, out_headers, extra_cookie


def _header_dict_to_str_pairs(headers: Mapping[str, str], extra_set_cookie: str | None) -> list[tuple[str, str]]:
    """Convert header mapping and optional extra Set-Cookie into ``(name, value)`` string pairs."""
    pairs = list(headers.items())
    if extra_set_cookie is not None:
        pairs.append(("Set-Cookie", extra_set_cookie))
    return pairs


def _encode_header_value_latin1(value: str) -> bytes:
    """Encode an HTTP header value into latin-1, percent-encoding non-ASCII characters first."""
    if value.isascii():
        return value.encode("ascii")
    return urllib.parse.quote(value, safe="!#$&'()*+,/:;=?@[]~-._% ;\"<>").encode("ascii")


def _header_dict_to_bytes_pairs(headers: Mapping[str, str], extra_set_cookie: str | None) -> list[tuple[bytes, bytes]]:
    """Convert header mapping and optional extra Set-Cookie into latin-1 byte pairs."""
    pairs = [(k.encode("latin-1"), _encode_header_value_latin1(v)) for k, v in headers.items()]
    if extra_set_cookie is not None:
        pairs.append((b"Set-Cookie", _encode_header_value_latin1(extra_set_cookie)))
    return pairs


def _is_inertia_409_redirect(response: Response) -> bool:
    """Return True when ``response`` is a 409 Inertia redirect carrying ``X-Inertia-Redirect`` or ``X-Inertia-Location``."""
    if response.status != 409:
        return False
    for name_bytes, _ in response.headers:
        lower = name_bytes.lower()
        if lower in {b"x-inertia-redirect", b"x-inertia-location"}:
            return True
    return False


def _append_set_cookie_if_missing(response: Response, cookie_header: str) -> None:
    """Append ``Set-Cookie`` onto ``response`` unless an identical header value is already present."""
    encoded = _encode_header_value_latin1(cookie_header)
    for name_bytes, val_bytes in response.headers:
        if name_bytes.lower() == b"set-cookie" and val_bytes == encoded:
            return
    response.append_header("Set-Cookie", encoded.decode("ascii"))
