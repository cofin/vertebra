"""Response caching configuration, collision-resistant key builders, and compact binary envelopes."""

from collections.abc import Callable, Mapping, Sequence
from typing import Any, Final, Literal
from urllib.parse import parse_qsl

import msgspec

from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

__all__ = (
    "CACHE_FOREVER",
    "CacheExpiration",
    "CompiledRouteCache",
    "ResponseCacheConfig",
    "_CachedResponseEnvelope",
    "decode_cached_response",
    "default_cache_key_builder",
    "default_cache_response_filter",
    "encode_cached_response",
    "validate_cache_expiration",
    "validate_cache_key_builder",
)

type CacheExpiration = bool | int | Literal["forever"] | Callable[..., int | None]

CACHE_FOREVER: Final[Literal["forever"]] = "forever"


def _length_prefix(segment: str) -> str:
    """Return a length-prefixed framing token ``'<len>:<segment>'``."""
    return f"{len(segment)}:{segment}"


def _extract_authority(request: Any) -> str:
    """Extract lowercase ``Host`` authority from ``request`` or its headers."""
    host = getattr(request, "host", None)
    if isinstance(host, str) and host:
        return host.lower()
    headers = getattr(request, "headers", None)
    if headers is None:
        return ""
    if isinstance(headers, Mapping):
        for key, value in headers.items():
            if str(key).lower() == "host":
                return str(value).lower()
        return ""
    get_header = getattr(headers, "get", None)
    if callable(get_header):
        value = get_header("host")
        if value is None:
            value = get_header("Host")
        if value is not None:
            return str(value).lower()
    if isinstance(headers, Sequence) and not isinstance(headers, (str, bytes, bytearray)):
        for entry in headers:
            if isinstance(entry, tuple) and len(entry) == 2 and str(entry[0]).lower() == "host":
                return str(entry[1]).lower()
    return ""


def default_cache_key_builder(request: Any) -> str:
    """Build a collision-resistant ``v2:`` cache key from method, scheme, authority, path, and sorted query pairs."""
    raw_method = getattr(request, "method", "GET")
    method = ("GET" if raw_method is None else str(raw_method)).upper()
    raw_scheme = getattr(request, "scheme", None)
    scheme = ("http" if not raw_scheme else str(raw_scheme)).lower()
    authority = _extract_authority(request)
    raw_path = getattr(request, "path", "/")
    path = "/" if raw_path is None else str(raw_path)
    raw_query = getattr(request, "query", None)
    if raw_query is None:
        raw_query = getattr(request, "query_string", None)
    if isinstance(raw_query, (bytes, bytearray)):
        query = raw_query.decode("latin-1")
    elif raw_query is None:
        query = ""
    else:
        query = str(raw_query)
    sorted_pairs = sorted(parse_qsl(query, keep_blank_values=True))
    encoded_query = "".join(f"{_length_prefix(key)}{_length_prefix(value)}" for key, value in sorted_pairs)
    return (
        "v2:"
        f"{_length_prefix(method)}"
        f"{_length_prefix(scheme)}"
        f"{_length_prefix(authority)}"
        f"{_length_prefix(path)}"
        f"{_length_prefix(encoded_query)}"
    )


def default_cache_response_filter(status_code: int) -> bool:
    """Return True when ``status_code`` represents a cacheable non-error HTTP status."""
    return status_code < 400


def validate_cache_expiration(cache: CacheExpiration) -> CacheExpiration:
    """Validate a route ``cache`` setting, rejecting negative integers and unsupported values."""
    raw_cache: Any = cache
    if isinstance(raw_cache, bool):
        return raw_cache
    if isinstance(raw_cache, int):
        if raw_cache < 0:
            msg = f"Cache expiration must be >= 0 seconds, got {raw_cache}"
            raise ImproperConfigurationError(msg)
        return raw_cache
    if raw_cache == CACHE_FOREVER or callable(raw_cache):
        return cache
    msg = f"Invalid cache expiration {raw_cache!r}: expected bool, non-negative int, CACHE_FOREVER, or callable"
    raise ImproperConfigurationError(msg)


def validate_cache_key_builder(key_builder: Callable[[Any], str] | None) -> Callable[[Any], str] | None:
    """Validate an optional per-route ``cache_key_builder`` callable."""
    raw_builder: Any = key_builder
    if raw_builder is not None and not callable(raw_builder):
        msg = "Route cache_key_builder must be callable when provided"
        raise ImproperConfigurationError(msg)
    return key_builder


class ResponseCacheConfig(FrozenBaseStruct, frozen=True, kw_only=True):
    """Application-level configuration for compiled route response caching."""

    default_expiration: int = 60
    key_builder: Callable[[Any], str] = default_cache_key_builder
    store: str = "response_cache"
    cache_response_filter: Callable[[int], bool] = default_cache_response_filter

    def __post_init__(self) -> None:
        """Validate default expiration, store name, key builder, and response filter."""
        raw_expiration: Any = self.default_expiration
        if isinstance(raw_expiration, bool) or not isinstance(raw_expiration, int):
            msg = f"ResponseCacheConfig default_expiration must be an int, got {raw_expiration!r}"
            raise ImproperConfigurationError(msg)
        if raw_expiration < 0:
            msg = f"ResponseCacheConfig default_expiration must be >= 0 seconds, got {raw_expiration}"
            raise ImproperConfigurationError(msg)
        raw_store: Any = self.store
        if not isinstance(raw_store, str) or not raw_store.strip():
            msg = "ResponseCacheConfig store must be a non-empty string"
            raise ImproperConfigurationError(msg)
        raw_key_builder: Any = self.key_builder
        if not callable(raw_key_builder):
            msg = "ResponseCacheConfig key_builder must be callable"
            raise ImproperConfigurationError(msg)
        raw_filter: Any = self.cache_response_filter
        if not callable(raw_filter):
            msg = "ResponseCacheConfig cache_response_filter must be callable"
            raise ImproperConfigurationError(msg)


class _CachedResponseEnvelope(msgspec.Struct, frozen=True, array_like=True, gc=False):
    """Compact array-like MessagePack envelope for cached HTTP responses."""

    status: int
    headers: tuple[tuple[str, str], ...]
    body: bytes


class CompiledRouteCache(FrozenBaseStruct, frozen=True, kw_only=True):
    """Compiled response cache configuration and backing store bound to a registered route."""

    config: ResponseCacheConfig
    store: Any
    expiration: CacheExpiration
    key_builder: Callable[[Any], str]


def encode_cached_response(
    status: int,
    headers: Sequence[tuple[str, str]],
    body: bytes,
) -> bytes:
    """Encode response status, headers, and body into compact MessagePack bytes."""
    envelope = _CachedResponseEnvelope(
        status=status,
        headers=tuple((str(name), str(value)) for name, value in headers),
        body=bytes(body),
    )
    return encode_msgpack_bytes(envelope)


def decode_cached_response(raw: bytes | bytearray | memoryview) -> _CachedResponseEnvelope:
    """Decode MessagePack bytes into a ``_CachedResponseEnvelope``."""
    return decode_msgpack(raw, type=_CachedResponseEnvelope)
