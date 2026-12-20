"""Shared ASGI offload middleware primitives, TrackedAsgiSend, and lifespan wrapping."""

import contextlib
import inspect
import weakref
from typing import TYPE_CHECKING, Any, cast

from vertebra.extensions.web.asgi_headers import (
    append_missing_byte_headers,
    append_missing_str_headers,
    encode_str_headers,
    set_content_length,
)
from vertebra.extensions.web.state import ensure_app_state, get_state_item, set_state_item
from vertebra.server.offload import (
    CorsOffloadSpec,
    OpenApiOffloadSpec,
    evaluate_cors_preflight,
    evaluate_cors_response_headers,
    evaluate_openapi_cache_request,
)
from vertebra.server.routing.direct import send_asgi_direct

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence

__all__ = (
    "BaseAsgiOffloadMiddleware",
    "TrackedAsgiSend",
    "is_asgi_send_started",
    "wrap_asgi_lifespan",
)

_WRAPPED_LIFESPANS: weakref.WeakSet[Any] = weakref.WeakSet()


class TrackedAsgiSend:
    """Slotted ASGI ``send`` wrapper tracking ``started`` with optional lazy CORS injection."""

    __slots__ = ("_cors_headers", "_cors_spec", "_raw_headers", "_send", "started")

    def __init__(
        self,
        send: "Callable[..., Awaitable[Any]]",
        *,
        cors_headers: "Sequence[tuple[str, str]] | None" = None,
        cors_spec: CorsOffloadSpec | None = None,
        raw_headers: Any = None,
    ) -> None:
        self._send = send
        self._cors_headers = cors_headers
        self._cors_spec = cors_spec
        self._raw_headers = raw_headers
        self.started: bool = False

    async def __call__(self, message: Any) -> None:
        """Forward ``message`` to the underlying ``send``, injecting CORS headers once on start."""
        self.started = True
        if (
            (self._cors_headers or self._cors_spec is not None)
            and isinstance(message, dict)
            and message.get("type") == "http.response.start"
        ):
            cors_headers = self._cors_headers
            if cors_headers is None and self._cors_spec is not None:
                cors_headers = evaluate_cors_response_headers(self._cors_spec, self._raw_headers)
                self._cors_headers = cors_headers
                self._cors_spec = None
            if cors_headers:
                base_hdrs: list[tuple[bytes, bytes]] = list(message.get("headers") or ())
                message = {**message, "headers": append_missing_byte_headers(base_hdrs, cors_headers)}
        await self._send(message)


def is_asgi_send_started(tracked_send: TrackedAsgiSend, raw_send: Any) -> bool:
    """Return True when either ``tracked_send`` or the underlying ``raw_send`` has started sending."""
    if tracked_send.started or bool(getattr(raw_send, "started", False)):
        return True
    send_owner = getattr(raw_send, "__self__", None)
    return bool(send_owner is not None and getattr(send_owner, "started", False))


class BaseAsgiOffloadMiddleware:
    """Shared base class for ASGI CORS preflight and OpenAPI offload middleware."""

    __slots__ = ("_next_app", "_plugin")

    def __init__(self, app: Any, *, plugin: Any) -> None:
        self._next_app = app
        self._plugin = plugin

    @staticmethod
    async def handle_cors_preflight(
        cors_spec: CorsOffloadSpec,
        raw_headers: Any,
        *,
        method: str,
        send: "Callable[..., Awaitable[Any]]",
    ) -> bool:
        """Evaluate and send a CORS preflight response when matched, returning True if handled."""
        preflight = evaluate_cors_preflight(cors_spec, raw_headers, method=method)
        if preflight is None:
            return False
        status_code, str_headers = preflight
        encoded = encode_str_headers(str_headers)
        encoded.append((b"content-length", b"0"))
        await send_asgi_direct(send, status_code, encoded, b"")
        return True

    @staticmethod
    async def handle_openapi_request(
        openapi_spec: OpenApiOffloadSpec,
        raw_headers: Any,
        *,
        method: str,
        send: "Callable[..., Awaitable[Any]]",
        cors_spec: CorsOffloadSpec | None = None,
        cors_headers: "Sequence[tuple[str, str]] | None" = None,
    ) -> None:
        """Serve an offloaded OpenAPI schema response with optional ETag 304 and CORS headers."""
        status_code, str_headers, body = evaluate_openapi_cache_request(openapi_spec, raw_headers)
        resolved_cors = (
            cors_headers
            if cors_headers is not None
            else (evaluate_cors_response_headers(cors_spec, raw_headers) if cors_spec is not None else ())
        )
        if resolved_cors:
            str_headers = append_missing_str_headers(str_headers, resolved_cors)
        payload = b"" if method == "HEAD" or status_code == 304 else body
        encoded = encode_str_headers(str_headers)
        if status_code != 304:
            set_content_length(encoded, len(openapi_spec.body))
        await send_asgi_direct(send, status_code, encoded, payload)


def wrap_asgi_lifespan(
    app: Any,
    *,
    on_enter: "Callable[[Any], None]",
    on_exit: "Callable[[Any], None] | None" = None,
    run_legacy_hooks: bool = False,
    set_lifespan_active_state: bool = False,
) -> bool:
    """Idempotently wrap ``app.router.lifespan_context`` with enter/exit callbacks."""
    router = getattr(app, "router", None)
    if router is None or not hasattr(router, "lifespan_context"):
        return False
    previous_lifespan = getattr(router, "lifespan_context", None)
    if previous_lifespan in _WRAPPED_LIFESPANS:
        return False
    state = ensure_app_state(app)
    if get_state_item(state, "_vertebra_lifespan_wrapped"):
        return False

    @contextlib.asynccontextmanager
    async def _vertebra_lifespan(target_app: Any) -> "AsyncGenerator[Any]":
        on_enter(target_app)
        if set_lifespan_active_state:
            target_state = ensure_app_state(target_app)
            set_state_item(target_state, "vertebra_lifespan_active", True)
        should_run_legacy = run_legacy_hooks and previous_lifespan is None
        if should_run_legacy:
            await _run_lifecycle_hooks(target_app, "on_startup")
        try:
            if callable(previous_lifespan):
                async with cast(
                    "contextlib.AbstractAsyncContextManager[Any]",
                    previous_lifespan(target_app),
                ) as lifespan_state:
                    on_enter(target_app)
                    yield lifespan_state
            else:
                yield None
        finally:
            try:
                if should_run_legacy:
                    await _run_lifecycle_hooks(target_app, "on_shutdown")
            finally:
                if on_exit is not None:
                    on_exit(target_app)

    _WRAPPED_LIFESPANS.add(_vertebra_lifespan)
    router.lifespan_context = _vertebra_lifespan
    set_state_item(state, "_vertebra_lifespan_wrapped", True)
    return True


async def _run_lifecycle_hooks(app: Any, attr: str) -> None:
    targets = (getattr(app, attr, None), getattr(getattr(app, "router", None), attr, None))
    seen: set[int] = set()
    for hooks in targets:
        if not hooks:
            continue
        for hook in hooks:
            hook_id = id(hook)
            if hook_id in seen or not callable(hook):
                continue
            seen.add(hook_id)
            res = hook()
            if inspect.isawaitable(res):
                await res
