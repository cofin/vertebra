"""Opt-in browser response security headers, Content Security Policy, and per-request CSP nonces."""

import re
import secrets
import threading
import weakref
from collections.abc import Callable, Mapping, Sequence
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework.di import NamedDependency
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.validation import FrozenDict

if TYPE_CHECKING:
    from vertebra.framework.routing.router import Route

__all__ = (
    "CSPMode",
    "CSPNonce",
    "ContentSecurityPolicy",
    "SecurityHeadersConfig",
)

type CSPNonce = NamedDependency[str]

SECURITY_HEADERS_OPT_KEY: Final[str] = "security_headers"
CSP_NONCE_STATE_KEY: Final[str] = "csp_nonce"
CSP_NONCE_MANAGED_STATE_KEY: Final[str] = "_vertebra_csp_nonce_managed"


class CSPMode(StrEnum):
    """Select the browser Content-Security-Policy response-header enforcement mode."""

    ENFORCE = "enforce"
    REPORT_ONLY = "report-only"


class ContentSecurityPolicy(msgspec.Struct, frozen=True, weakref=True):
    """Immutable validated Content Security Policy supporting deterministic serialization and per-request nonces."""

    directives: Mapping[str, Sequence[str]]
    mode: CSPMode = CSPMode.ENFORCE
    nonce_directives: Sequence[str] = ()

    def __post_init__(self) -> None:
        """Validate directive names, source tokens, mode, and nonce directive membership."""
        raw_mode: Any = self.mode
        if not isinstance(raw_mode, CSPMode):
            msg = f"ContentSecurityPolicy.mode must be a CSPMode, got {type(raw_mode).__name__}"
            raise ImproperConfigurationError(msg)

        raw_directives: Any = self.directives
        if not isinstance(raw_directives, Mapping):
            msg = "ContentSecurityPolicy.directives must be a mapping of directive names to source sequences"
            raise ImproperConfigurationError(msg)

        normalized: dict[str, tuple[str, ...]] = {}
        for name, sources in raw_directives.items():
            _validate_directive(name)
            if isinstance(sources, (str, bytes)) or not isinstance(sources, Sequence):
                msg = f"CSP directive {name!r} sources must be a sequence of strings"
                raise ImproperConfigurationError(msg)
            values: list[str] = []
            for source in sources:
                _validate_source(source)
                if source not in values:
                    values.append(source)
            normalized[name] = tuple(values)

        raw_nonce_dirs: Any = self.nonce_directives
        if isinstance(raw_nonce_dirs, (str, bytes)) or not isinstance(raw_nonce_dirs, Sequence):
            msg = "ContentSecurityPolicy.nonce_directives must be a sequence of directive names"
            raise ImproperConfigurationError(msg)
        deduped_nonce = tuple(dict.fromkeys(raw_nonce_dirs))
        for name in deduped_nonce:
            _validate_directive(name)
            if name not in normalized:
                msg = f"CSP nonce directive {name!r} must also be configured in directives"
                raise ImproperConfigurationError(msg)

        sorted_directives = FrozenDict(sorted(normalized.items()))
        msgspec.structs.force_setattr(self, "directives", sorted_directives)
        msgspec.structs.force_setattr(self, "nonce_directives", deduped_nonce)
        compiled = _compile_csp_template(sorted_directives, deduped_nonce)
        obj_id = id(self)
        ref = _make_csp_template_ref(self, obj_id)
        with _CSP_TEMPLATE_LOCK:
            _CSP_TEMPLATE_CACHE[obj_id] = (ref, compiled)

    @property
    def header_name(self) -> str:
        """Standard HTTP response header name for this policy mode."""
        if self.mode is CSPMode.REPORT_ONLY:
            return "Content-Security-Policy-Report-Only"
        return "Content-Security-Policy"

    def serialize(self, *, nonce: str | None = None) -> str:
        """Serialize directives deterministically, appending ``'nonce-<nonce>'`` to configured nonce directives."""
        entry = _CSP_TEMPLATE_CACHE.get(id(self))
        if entry is not None and entry[0]() is self:
            compiled = entry[1]
        else:
            compiled = _compile_csp_template(self.directives, self.nonce_directives)
        if isinstance(compiled, str):
            return compiled
        if nonce is None or not nonce:
            msg = "Nonce-enabled CSP serialization requires a non-empty response nonce"
            raise ImproperConfigurationError(msg)
        _validate_nonce(nonce)
        return nonce.join(compiled)


class SecurityHeadersConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable configuration for static browser security response headers and optional CSP."""

    static: Mapping[str, str] = msgspec.field(default_factory=FrozenDict)
    csp: ContentSecurityPolicy | None = None

    def __post_init__(self) -> None:
        """Validate RFC 9110 header names/values and reject collisions between static headers and CSP."""
        raw_static: Any = self.static
        if not isinstance(raw_static, Mapping):
            msg = "SecurityHeadersConfig.static must be a mapping of header names to string values"
            raise ImproperConfigurationError(msg)
        raw_csp: Any = self.csp
        if raw_csp is not None and not isinstance(raw_csp, ContentSecurityPolicy):
            msg = f"SecurityHeadersConfig.csp must be a ContentSecurityPolicy or None, got {type(raw_csp).__name__}"
            raise ImproperConfigurationError(msg)

        normalized: dict[str, str] = {}
        seen: dict[str, str] = {}
        for name, value in raw_static.items():
            _validate_header(name, value)
            lower_name = name.lower()
            existing_name = seen.get(lower_name)
            if existing_name is not None and normalized[existing_name] != value:
                msg = f"Conflicting static response header {name!r}"
                raise ImproperConfigurationError(msg)
            if existing_name is None:
                seen[lower_name] = name
                normalized[name] = value

        if self.csp is not None:
            csp_lower = self.csp.header_name.lower()
            existing_name = seen.get(csp_lower)
            if existing_name is not None:
                if self.csp.nonce_directives or normalized[existing_name] != self.csp.serialize():
                    msg = f"Static response header conflicts with configured {self.csp.header_name}"
                    raise ImproperConfigurationError(msg)
                normalized.pop(existing_name)

        msgspec.structs.force_setattr(self, "static", FrozenDict(normalized))

    @classmethod
    def hardened(cls, *, csp: ContentSecurityPolicy | None = None) -> "SecurityHeadersConfig":
        """Construct the recommended opt-in hardened static browser security baseline."""
        return cls(
            static={
                "X-Content-Type-Options": "nosniff",
                "X-Frame-Options": "DENY",
                "Referrer-Policy": "no-referrer",
                "Strict-Transport-Security": "max-age=63072000; includeSubDomains",
            },
            csp=csp,
        )


def _get_or_create_csp_nonce(request: Request | None = None) -> str:
    """Return the request-scoped CSP nonce cached in ``request.state['csp_nonce']``, generating one if absent."""
    if request is None:
        return secrets.token_urlsafe(16)
    existing = request.state.get(CSP_NONCE_STATE_KEY)
    if isinstance(existing, str) and existing:
        return existing
    nonce = secrets.token_urlsafe(16)
    request.state[CSP_NONCE_STATE_KEY] = nonce
    return nonce


def build_security_headers_hook(
    default_config: SecurityHeadersConfig,
    route_lookup: "Callable[[Request], Route | None]",
) -> Callable[[Response, Request], None]:
    """Build a synchronous ``before_send`` hook applying static headers and CSP in-place."""
    default_static = tuple(default_config.static.items())
    default_csp = default_config.csp
    default_static_csp = (
        (default_csp.header_name, default_csp.serialize())
        if default_csp is not None and not default_csp.nonce_directives
        else None
    )

    def apply_security_headers(response: Response, request: Request) -> None:
        route = route_lookup(request)
        override = route.opt.get(SECURITY_HEADERS_OPT_KEY) if route is not None else None
        if override is False:
            return
        if isinstance(override, SecurityHeadersConfig):
            _apply_headers_config(response, request, tuple(override.static.items()), override.csp, None)
            return
        _apply_headers_config(response, request, default_static, default_csp, default_static_csp)

    return apply_security_headers


_DIRECTIVE_TOKEN: Final[re.Pattern[str]] = re.compile(r"^[a-z][a-z0-9-]*$")
_HEADER_TOKEN: Final[re.Pattern[str]] = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
_INVALID_NONCE_RE: Final[re.Pattern[str]] = re.compile(r"[\s';\x00-\x1f\x7f]")
_ASCII_CONTROL_LIMIT: Final[int] = 32
_ASCII_DELETE: Final[int] = 127
_CSP_TEMPLATE_CACHE: dict[int, tuple[weakref.ref[ContentSecurityPolicy], str | tuple[str, ...]]] = {}
_CSP_TEMPLATE_LOCK = threading.RLock()


def _make_csp_template_ref(policy: ContentSecurityPolicy, obj_id: int) -> weakref.ref[ContentSecurityPolicy]:
    def _evict(dead_ref: weakref.ref[ContentSecurityPolicy]) -> None:
        with _CSP_TEMPLATE_LOCK:
            current = _CSP_TEMPLATE_CACHE.get(obj_id)
            if current is not None and current[0] is dead_ref:
                del _CSP_TEMPLATE_CACHE[obj_id]

    return weakref.ref(policy, _evict)


def _compile_csp_template(
    directives: Mapping[str, Sequence[str]],
    nonce_directives: Sequence[str],
) -> str | tuple[str, ...]:
    if not nonce_directives:
        return "; ".join(" ".join((name, *sources)) for name, sources in directives.items())
    nonce_set = frozenset(nonce_directives)
    chunks: list[str] = []
    current: list[str] = []
    for idx, (name, sources) in enumerate(directives.items()):
        if idx > 0:
            current.append("; ")
        base = " ".join((name, *sources))
        if name in nonce_set:
            current.append(base)
            current.append(" 'nonce-")
            chunks.append("".join(current))
            current = ["'"]
        else:
            current.append(base)
    chunks.append("".join(current))
    return tuple(chunks)


def _apply_headers_config(
    response: Response,
    request: Request,
    static_items: tuple[tuple[str, str], ...],
    csp: ContentSecurityPolicy | None,
    static_csp: tuple[str, str] | None,
) -> None:
    for name, value in static_items:
        response.set_header_if_absent(name, value)
    if csp is not None:
        if csp.nonce_directives:
            response.set_header(csp.header_name, csp.serialize(nonce=_get_or_create_csp_nonce(request)))
        elif static_csp is not None:
            response.set_header_if_absent(static_csp[0], static_csp[1])
        else:
            response.set_header_if_absent(csp.header_name, csp.serialize())


def _validate_directive(name: object) -> None:
    if not isinstance(name, str) or _DIRECTIVE_TOKEN.fullmatch(name) is None:
        msg = f"Invalid CSP directive name {name!r}"
        raise ImproperConfigurationError(msg)


def _validate_source(source: object) -> None:
    if (
        not isinstance(source, str)
        or not source
        or ";" in source
        or any(ch.isspace() or ord(ch) < _ASCII_CONTROL_LIMIT or ord(ch) == _ASCII_DELETE for ch in source)
    ):
        msg = f"Invalid CSP source value {source!r}"
        raise ImproperConfigurationError(msg)


def _validate_nonce(nonce: str) -> None:
    if _INVALID_NONCE_RE.search(nonce) is not None:
        msg = "Invalid CSP nonce value"
        raise ImproperConfigurationError(msg)


def _validate_header(name: object, value: object) -> None:
    if not isinstance(name, str) or _HEADER_TOKEN.fullmatch(name) is None:
        msg = f"Invalid response header name {name!r}"
        raise ImproperConfigurationError(msg)
    if not isinstance(value, str) or any(ord(ch) < _ASCII_CONTROL_LIMIT or ord(ch) == _ASCII_DELETE for ch in value):
        msg = f"Invalid response header value for {name!r}"
        raise ImproperConfigurationError(msg)
