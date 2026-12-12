"""Mounted sub-application compilation, prefix matching, lifespans, and protocol drivers for test clients."""

from __future__ import annotations

import contextlib
import inspect
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal, Protocol, cast

import msgspec

from vertebra import _vertebra
from vertebra._vertebra import Request, Response
from vertebra.framework._app import Vertebra
from vertebra.server._asgi._queues import AsgiReceive, AsgiSend
from vertebra.server._asgi._runner import AsgiLifespan
from vertebra.server._mounts import resolve_mount_target
from vertebra.server._protocol import detect_interface
from vertebra.server._responses import _to_str_header_pairs
from vertebra.server._wsgi._adapter import WsgiAdapter

__all__ = (
    "CompiledTestMount",
    "MountLifespanManager",
    "compile_test_mounts",
    "dispatch_http_mount",
    "parse_server_tuple",
    "resolve_test_mount",
)

type MountProtocol = Literal["vertebra", "asgi", "wsgi", "rsgi"]
type MountHttpResult = tuple[int, list[tuple[str, str]], bytes, list[bytes] | None]


class _NativeRouteMatchResult(Protocol):
    """Typed view of ``vertebra._vertebra.RouteMatchResult``."""

    @property
    def kind(self) -> str: ...
    @property
    def handler_id(self) -> int | None: ...
    @property
    def is_mount(self) -> bool: ...
    @property
    def mount_index(self) -> int | None: ...
    @property
    def matched_prefix_len(self) -> int | None: ...
    @property
    def params(self) -> list[tuple[str, str]]: ...
    @property
    def allowed_methods(self) -> list[str]: ...


class _NativeRouter(Protocol):
    """Typed view of ``vertebra._vertebra.Router``."""

    def add_route(self, method: str, path: str, handler_id: int) -> None: ...
    def add_mount(self, prefix: str, mount_index: int) -> None: ...
    def resolve(self, method: str, path: str) -> _NativeRouteMatchResult: ...
    def allowed_methods(self, path: str) -> list[str]: ...
    @property
    def route_count(self) -> int: ...
    @property
    def mount_count(self) -> int: ...


_NATIVE_EXT: Any = _vertebra
_NATIVE_ROUTER_CLS: Callable[[], _NativeRouter] = _NATIVE_EXT.Router
_NORMALIZE_REQUEST_PATH: Callable[[str], str] = _NATIVE_EXT.normalize_request_path


def _new_native_router() -> _NativeRouter:
    """Create a fresh PyO3 ``vertebra._vertebra.Router`` instance."""
    return _NATIVE_ROUTER_CLS()


def _normalize_request_path(path: str) -> str:
    """Normalize ``path`` following Litestar repeated-slash and trailing-slash rules."""
    return _NORMALIZE_REQUEST_PATH(path)


def _split_matched_prefix(normalized_path: str, matched_prefix_len: int) -> tuple[str, str]:
    """Split ``normalized_path`` at ``matched_prefix_len`` UTF-8 bytes into ``(concrete_prefix, child_path)``."""
    if matched_prefix_len <= 0:
        return "", normalized_path or "/"
    if normalized_path.isascii():
        return normalized_path[:matched_prefix_len], normalized_path[matched_prefix_len:] or "/"
    encoded = normalized_path.encode("utf-8")
    return encoded[:matched_prefix_len].decode("utf-8"), encoded[matched_prefix_len:].decode("utf-8") or "/"


class CompiledTestMount(msgspec.Struct, frozen=True):
    """Immutable compiled representation of one mounted sub-application."""

    prefix: str
    target: Any
    protocol: MountProtocol
    lifespan_state: dict[str, Any]
    children: tuple[CompiledTestMount, ...] = ()


def _normalize_mount_prefix(prefix: str) -> str:
    """Normalize a mount prefix to ``""`` for root or ``"/segment"`` without a trailing slash."""
    cleaned = prefix.strip()
    if not cleaned or cleaned == "/":
        return ""
    if not cleaned.startswith("/"):
        cleaned = f"/{cleaned}"
    return cleaned.rstrip("/")


def _mount_cache_key(prefix: str, raw_target: Any) -> tuple[str, Any]:
    """Return the stable cache key for a mount entry before lazy target resolution."""
    if isinstance(raw_target, str):
        return (prefix, raw_target)
    return (prefix, id(raw_target))


def compile_test_mounts(
    app: Vertebra,
    existing_mounts: Mapping[tuple[str, Any], CompiledTestMount] | None = None,
    *,
    _cache_out: dict[tuple[str, Any], CompiledTestMount] | None = None,
    _nested_caches: dict[int, dict[tuple[str, Any], CompiledTestMount]] | None = None,
) -> tuple[CompiledTestMount, ...]:
    """Resolve and sort all mounted sub-applications registered on ``app``.

    Reuses previously resolved targets and lifespan state dictionaries from
    ``existing_mounts`` so lazy ``"module:factory()"`` specs are invoked at most once across
    dispatch table refreshes.

    Args:
        app: Target ``Vertebra`` application whose ``mounts`` are compiled.
        existing_mounts: Optional mapping from ``(prefix, raw_target_or_id)`` to previously
            compiled mounts.
        _cache_out: Optional internal mapping populated with the current compile's cache keys.
        _nested_caches: Optional internal per-sub-app cache preserving nested lazy string keys.

    Returns:
        Compiled mounts sorted longest prefix first, preserving registration order on ties.

    Raises:
        ValueError: If a mount declares an unsupported protocol name or malformed target string.
        ImportError: If a lazy string mount target cannot be imported.
    """
    compiled: list[CompiledTestMount] = []
    for raw_prefix, raw_target, raw_protocol in app.mounts:
        prefix = _normalize_mount_prefix(raw_prefix)
        cache_key = _mount_cache_key(prefix, raw_target)
        prior = existing_mounts.get(cache_key) if existing_mounts is not None else None
        if prior is not None:
            target = prior.target
            lifespan_state = prior.lifespan_state
        else:
            target = (
                resolve_mount_target(raw_target, prefix=prefix or "/") if isinstance(raw_target, str) else raw_target
            )
            lifespan_state = {}

        if isinstance(target, Vertebra):
            resolved_protocol: MountProtocol = "vertebra"
        else:
            normalized_protocol = raw_protocol.strip().lower()
            if normalized_protocol == "auto":
                resolved_protocol = detect_interface(target)
            elif normalized_protocol in {"asgi", "wsgi", "rsgi"}:
                resolved_protocol = cast("Literal['asgi', 'wsgi', 'rsgi']", normalized_protocol)
            else:
                msg = f"Unsupported mount protocol {raw_protocol!r} for prefix {prefix or '/'!r}"
                raise ValueError(msg)

        if resolved_protocol == "vertebra":
            prior_child_map: dict[tuple[str, Any], CompiledTestMount] = {}
            if prior is not None:
                for child in prior.children:
                    prior_child_map[(child.prefix, id(child.target))] = child
            if _nested_caches is not None and id(target) in _nested_caches:
                prior_child_map.update(_nested_caches[id(target)])
            child_cache_out: dict[tuple[str, Any], CompiledTestMount] | None = (
                {} if _nested_caches is not None else None
            )
            children = compile_test_mounts(
                target,
                prior_child_map or None,
                _cache_out=child_cache_out,
                _nested_caches=_nested_caches,
            )
            if _nested_caches is not None and child_cache_out is not None:
                _nested_caches[id(target)] = child_cache_out
        else:
            children = ()

        entry = CompiledTestMount(
            prefix=prefix,
            target=target,
            protocol=resolved_protocol,
            lifespan_state=lifespan_state,
            children=children,
        )
        if _cache_out is not None:
            _cache_out[cache_key] = entry
        compiled.append(entry)

    compiled.sort(key=lambda item: len(item.prefix), reverse=True)
    return tuple(compiled)


def resolve_test_mount(
    mounts: Sequence[CompiledTestMount],
    path: str,
) -> tuple[CompiledTestMount, str] | None:
    """Return the most specific matching ``(mount, stripped_path)`` for ``path``, or ``None``."""
    if not mounts:
        return None
    router = _new_native_router()
    for mount_idx, mount in enumerate(mounts):
        router.add_mount(mount.prefix or "/", mount_idx)
    match = router.resolve("GET", path)
    if match.kind != "found" or not match.is_mount or match.mount_index is None:
        return None
    normalized = _normalize_request_path(path)
    _, stripped = _split_matched_prefix(normalized, match.matched_prefix_len or 0)
    return mounts[match.mount_index], stripped


def parse_server_tuple(netloc: str, scheme: str) -> tuple[str, int]:
    """Derive an ASGI/WSGI ``(hostname, port)`` tuple from request ``netloc`` and ``scheme``."""
    normalized_scheme = (scheme or "http").lower()
    parsed = urllib.parse.urlsplit(f"{normalized_scheme}://{netloc}")
    hostname = parsed.hostname or "testserver"
    default_port = 443 if normalized_scheme in {"https", "wss"} else 80
    port = parsed.port if parsed.port is not None else default_port
    return hostname, port


class MountLifespanManager:
    """Tracks mounted sub-application lifespans entered by a test client with LIFO teardown."""

    __slots__ = ("_entries",)

    def __init__(self) -> None:
        """Initialize an empty lifespan entry stack."""
        self._entries: list[tuple[Literal["vertebra", "asgi"], Any]] = []

    async def startup(self, mounts: Sequence[CompiledTestMount]) -> None:
        """Start all compiled ``Vertebra`` and ASGI mount lifespans, unwinding on failure."""
        try:
            await self._start_mounts(mounts)
        except BaseException:
            with contextlib.suppress(BaseException):
                await self.shutdown()
            raise

    async def _start_mounts(self, mounts: Sequence[CompiledTestMount]) -> None:
        """Recursively start each mount and record active teardown handles."""
        for mount in mounts:
            if mount.protocol == "vertebra":
                await mount.target.startup()
                self._entries.append(("vertebra", mount.target))
                if mount.children:
                    await self._start_mounts(mount.children)
            elif mount.protocol == "asgi":
                lifespan = AsgiLifespan(mount.target, state=mount.lifespan_state)
                started_state = await lifespan.startup()
                mount.lifespan_state.update(started_state)
                self._entries.append(("asgi", lifespan))

    async def shutdown(self) -> None:
        """Shut down all entered mount lifespans in reverse LIFO order."""
        if not self._entries:
            return
        _, handle = self._entries.pop()
        try:
            await handle.shutdown()
        finally:
            await self.shutdown()


def _path_matches_prefix(path: str, prefix: str) -> bool:
    """Return whether ``path`` begins with ``prefix`` on a segment boundary."""
    return not prefix or path == prefix or path.startswith(f"{prefix}/")


def _build_mount_request(
    request: Request,
    *,
    scheme: str,
    parent_root_path: str,
    path_params: Mapping[str, str] | None = None,
    override_path: str | None = None,
) -> Request:
    """Return ``request`` directly at root or rebuild with accumulated prefix, path, or parameters."""
    existing_params = request.path_params
    merged_params: dict[str, str] = dict(existing_params)
    if path_params:
        merged_params.update(path_params)
    needs_params_update = bool(path_params) and merged_params != existing_params
    if not parent_root_path and override_path is None and not needs_params_update:
        return request
    base_path = override_path if override_path is not None else request.raw_path.decode("latin-1")
    full_path = f"{parent_root_path}{base_path}" if parent_root_path else base_path
    if request.query:
        full_path = f"{full_path}?{request.query}"
    return Request.from_parts(
        request.method,
        full_path,
        body=request.body,
        request_id=request.request_id,
        handler_id=request.handler_id,
        headers=request.headers.items(),
        tls=(scheme.lower() == "https"),
        path_params=merged_params or None,
        client=request.client,
    )


def _error_response_tuple() -> MountHttpResult:
    """Return a fresh plain-text ``500 Internal Server Error`` mount result tuple."""
    return 500, [("content-type", "text/plain")], b"Internal Server Error", None


def _dispatch_wsgi_mount(
    mount: CompiledTestMount,
    request: Request,
    *,
    scheme: str,
    netloc: str,
    parent_root_path: str = "",
    matched_prefix: str | None = None,
    path_params: Mapping[str, str] | None = None,
    raise_server_exceptions: bool,
) -> MountHttpResult:
    """Invoke a mounted WSGI application synchronously and return normalized response parts."""
    concrete_prefix = mount.prefix if matched_prefix is None else matched_prefix
    full_root_path = f"{parent_root_path}{concrete_prefix}"
    raw_sub_path = request.raw_path.decode("latin-1")
    override_path = None if _path_matches_prefix(raw_sub_path, concrete_prefix) else request.path
    mount_request = _build_mount_request(
        request,
        scheme=scheme,
        parent_root_path=parent_root_path,
        path_params=path_params,
        override_path=override_path,
    )
    host, port = parse_server_tuple(netloc, scheme)
    try:
        response: Response = WsgiAdapter(mount.target, mount_prefix=full_root_path).handle_request(
            mount_request,
            server_name=host,
            server_port=port,
            url_scheme=scheme,
        )
    except Exception:
        if raise_server_exceptions:
            raise
        return _error_response_tuple()
    return response.status, _to_str_header_pairs(response.headers), bytes(response.body), None


async def dispatch_http_mount(
    mount: CompiledTestMount,
    request: Request,
    *,
    scheme: str,
    netloc: str,
    parent_root_path: str = "",
    matched_prefix: str | None = None,
    path_params: Mapping[str, str] | None = None,
    raise_server_exceptions: bool,
) -> MountHttpResult:
    """Dispatch an HTTP request to a compiled ASGI, WSGI, or RSGI sub-application.

    Args:
        mount: Compiled mount descriptor to invoke.
        request: Native request with path relative to the owning ``Vertebra`` app.
        scheme: Per-request URL scheme (``"http"`` or ``"https"``).
        netloc: Per-request URL authority (``host`` or ``host:port``).
        parent_root_path: Accumulated concrete mount prefix of ancestor ``Vertebra`` apps.
        matched_prefix: Concrete prefix matched by the native router for ``mount``; defaults to
            ``mount.prefix`` when omitted.
        path_params: Captured path parameters forwarded from parameterized mounts.
        raise_server_exceptions: When ``True``, re-raise unhandled sub-app exceptions;
            otherwise return a plain-text ``500`` response tuple.

    Returns:
        Tuple of ``(status_code, headers, body_bytes, optional_chunks)``.

    Raises:
        ValueError: If called with an unsupported mount protocol.
    """
    concrete_prefix = mount.prefix if matched_prefix is None else matched_prefix
    if mount.protocol == "wsgi":
        return _dispatch_wsgi_mount(
            mount,
            request,
            scheme=scheme,
            netloc=netloc,
            parent_root_path=parent_root_path,
            matched_prefix=concrete_prefix,
            path_params=path_params,
            raise_server_exceptions=raise_server_exceptions,
        )

    full_root_path = f"{parent_root_path}{concrete_prefix}"
    host, port = parse_server_tuple(netloc, scheme)

    if mount.protocol == "asgi":
        mount_request = _build_mount_request(
            request,
            scheme=scheme,
            parent_root_path=parent_root_path,
            path_params=path_params,
        )
        scope = mount_request.asgi_scope(full_root_path or None)
        scope["scheme"] = scheme
        scope["server"] = (host, port)
        scope["state"] = mount.lifespan_state.copy()
        receive = AsgiReceive(body=mount_request.body or b"")
        send = AsgiSend(request_id=mount_request.request_id)
        try:
            await mount.target(scope, receive, send)
            asgi_response = send.response
        except Exception:
            if raise_server_exceptions:
                raise
            return _error_response_tuple()
        body_bytes = (
            Path(asgi_response.file_path).read_bytes()
            if asgi_response.file_path is not None
            else bytes(asgi_response.body)
        )
        return asgi_response.status, list(asgi_response.headers), body_bytes, None

    if mount.protocol == "rsgi":
        raw_sub_path = request.raw_path.decode("latin-1")
        override_path = None if _path_matches_prefix(raw_sub_path, concrete_prefix) else request.path
        mount_request = _build_mount_request(
            request,
            scheme=scheme,
            parent_root_path=parent_root_path,
            path_params=path_params,
            override_path=override_path,
        )
        rsgi_target = getattr(mount.target, "__rsgi__", mount.target)
        client = mount_request.client
        client_addr = f"{client[0]}:{client[1]}" if client is not None else "127.0.0.1:0"
        rsgi_scope = mount_request.rsgi_scope(
            scheme=scheme,
            server=f"{host}:{port}",
            client=client_addr,
            root_path=full_root_path,
        )
        protocol = mount_request.rsgi_protocol()
        try:
            result = rsgi_target(rsgi_scope, protocol)
            if inspect.isawaitable(result):
                await result
            rsgi_response = protocol.take_response()
        except Exception:
            if raise_server_exceptions:
                raise
            return _error_response_tuple()
        body_bytes = bytes(rsgi_response.body)
        if not body_bytes and protocol.file_path is not None:
            file_bytes = Path(protocol.file_path).read_bytes()
            if protocol.file_range is not None:
                start, end = protocol.file_range
                body_bytes = file_bytes[start:end]
            else:
                body_bytes = file_bytes
        return rsgi_response.status, _to_str_header_pairs(rsgi_response.headers), body_bytes, None

    msg = f"Unsupported HTTP mount protocol {mount.protocol!r} for prefix {mount.prefix or '/'!r}"
    raise ValueError(msg)
