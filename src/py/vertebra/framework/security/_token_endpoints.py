"""Built-in refresh and logout endpoints and DI providers registered by ``SecurityPlugin(token_pairs=...)``."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework._router import Controller, Route, Router, normalize_path
from vertebra.framework.di import Provider
from vertebra.framework.security._policy import InvalidCredentials, public
from vertebra.framework.security._surface import _find_cookie
from vertebra.framework.security.refresh_tokens import (
    RefreshRotationOutcome,
    RefreshRotationResult,
    RefreshTokenRequest,
    RefreshTokenService,
    RefreshTokenStore,
    TokenDelivery,
    TokenErrorResponse,
    TokenPair,
    TokenPairService,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig
    from vertebra.framework.security._config import TokenRouteConfig
    from vertebra.framework.security.plugin import SecurityPlugin

__all__ = ("register_token_endpoints",)

type _TokenErrorCode = Literal["invalid_request", "invalid_grant", "rate_limited", "temporarily_unavailable"]


def register_token_endpoints(
    app_config: AppConfig,
    *,
    plugin: SecurityPlugin,
    service: TokenPairService,
    routes: TokenRouteConfig | None,
) -> None:
    """Register token-pair DI providers and, when ``routes`` is set, the refresh and logout endpoints.

    Args:
        app_config: Application config receiving providers, state, and routes.
        plugin: Owning plugin supplying client-key and best-effort access verification hooks.
        service: Token-pair service backing the endpoints.
        routes: Endpoint paths and metadata, or ``None`` to register providers only.

    Raises:
        ImproperConfigurationError: When an existing POST or ANY route occupies an endpoint path.
    """
    refresh_service = service.refresh_service
    app_config.state["token_pairs"] = service
    app_config.state["refresh_tokens"] = refresh_service
    app_config.state["refresh_token_store"] = refresh_service.store
    app_config.dependencies.setdefault(
        TokenPairService,
        Provider.value(service, key=TokenPairService, scope="app"),
    )
    app_config.dependencies.setdefault(
        RefreshTokenService,
        Provider.value(refresh_service, key=RefreshTokenService, scope="app"),
    )
    app_config.dependencies.setdefault(
        RefreshTokenStore,
        Provider.value(refresh_service.store, key=RefreshTokenStore, scope="app"),
    )
    if routes is None:
        return

    occupied = _collect_occupied_post_paths(app_config.route_handlers)
    endpoints: list[tuple[str, str, Callable[[Request], Awaitable[Response]]]] = [
        (routes.refresh_path, "security.token_refresh", _make_refresh_handler(plugin, service)),
    ]
    if routes.logout_path is not None:
        endpoints.append((routes.logout_path, "security.token_logout", _make_logout_handler(plugin, service)))
    for path, _name, _handler in endpoints:
        if normalize_path(path) in occupied:
            msg = f"SecurityPlugin token_routes path {path!r} is already served by an application POST route"
            raise ImproperConfigurationError(msg)

    for path, name, handler in endpoints:
        opt: dict[str, Any] = (
            {"csrf_required": True, "csrf_exempt_cookieless": True} if plugin.csrf_middleware is not None else {}
        )
        app_config.route_handlers.append(
            Route(
                method="POST",
                path=path,
                handler=handler,
                auth=public(),
                name=name,
                tags=routes.tags,
                include_in_schema=routes.include_in_schema,
                opt=opt,
            )
        )


_OUTCOME_RESPONSES: Final[dict[RefreshRotationOutcome, tuple[int, _TokenErrorCode, bool]]] = {
    RefreshRotationOutcome.INVALID: (401, "invalid_grant", False),
    RefreshRotationOutcome.EXPIRED: (401, "invalid_grant", True),
    RefreshRotationOutcome.REPLAY_DETECTED: (401, "invalid_grant", True),
    RefreshRotationOutcome.REVOKED: (401, "invalid_grant", True),
    RefreshRotationOutcome.EPOCH_MISMATCH: (401, "invalid_grant", True),
    RefreshRotationOutcome.RATE_LIMITED: (429, "rate_limited", False),
    RefreshRotationOutcome.UNAVAILABLE: (503, "temporarily_unavailable", False),
}
_NO_STORE_HEADERS: Final[tuple[tuple[str, str], ...]] = (("cache-control", "no-store"),)
_TOKEN_SUCCESS_HEADERS: Final[tuple[tuple[str, str], ...]] = (
    ("content-type", "application/json"),
    ("cache-control", "no-store"),
    ("pragma", "no-cache"),
)
_logger = logging.getLogger(__name__)


def _make_refresh_handler(
    plugin: SecurityPlugin,
    service: TokenPairService,
) -> Callable[[Request], Awaitable[Response]]:
    async def token_refresh(request: Request) -> Response:
        """Rotate the presented refresh token and return a new token pair."""
        body = _decode_body(request)
        if body is None:
            return _error_response(400, "invalid_request")
        raw_token = service.extract_refresh_token(request, body_token=body.refresh_token)
        if raw_token is None:
            return _error_response(400, "invalid_request")
        delivery = TokenDelivery.COOKIE if service.extract_refresh_token(request) is not None else TokenDelivery.BEARER

        result = await service.refresh_pair(
            raw_token,
            client_key=plugin._client_key_for(request),
            request=request,
            set_cookies=False,
        )
        if isinstance(result, TokenPair):
            payload = service.deliver(result, delivery, request=request)
            return Response(200, encode_json_bytes(payload), headers=list(_TOKEN_SUCCESS_HEADERS))

        outcome: RefreshRotationOutcome | None = None
        retry_after: int | None = None
        if isinstance(result, RefreshRotationResult):
            status, error, clears_cookies = _OUTCOME_RESPONSES[result.outcome]
            outcome = result.outcome
            retry_after = result.retry_after
        elif isinstance(result, InvalidCredentials):
            status, error, clears_cookies = 401, "invalid_grant", True
        else:
            status, error, clears_cookies = 503, "temporarily_unavailable", True
        if clears_cookies and delivery is TokenDelivery.COOKIE:
            service.clear_cookies(request=request)
        return _error_response(status, error, outcome=outcome, retry_after=retry_after)

    return token_refresh


def _make_logout_handler(
    plugin: SecurityPlugin,
    service: TokenPairService,
) -> Callable[[Request], Awaitable[Response]]:
    cookie_config = service.cookie_config
    cookie_names = (
        (cookie_config.access_cookie_name, cookie_config.refresh_cookie_name) if cookie_config is not None else ()
    )

    async def token_logout(request: Request) -> Response:
        """Revoke the presented session's refresh family and access token."""
        body = _decode_body(request)
        if body is None:
            return _error_response(400, "invalid_request")
        cookie_lines = request.headers.get_all("cookie")
        has_token_cookie = any(_find_cookie(cookie_lines, name) is not None for name in cookie_names)
        try:
            principal = await plugin._verify_access_principal(request)
            await service.end_session(
                refresh_token=service.extract_refresh_token(request, body_token=body.refresh_token),
                principal=principal,
                request=request,
                clear_cookies=has_token_cookie,
            )
        except Exception:
            _logger.exception("Session logout failed closed due to a backend error")
            return _error_response(503, "temporarily_unavailable")
        return Response(204, None, headers=list(_NO_STORE_HEADERS))

    return token_logout


def _decode_body(request: Request) -> RefreshTokenRequest | None:
    raw_body = request.body
    if not raw_body:
        return RefreshTokenRequest()
    try:
        decoded: RefreshTokenRequest = decode_json(raw_body, type=RefreshTokenRequest)
    except msgspec.DecodeError:
        return None
    return decoded


def _error_response(
    status: int,
    error: _TokenErrorCode,
    *,
    outcome: RefreshRotationOutcome | None = None,
    retry_after: int | None = None,
) -> Response:
    headers = [("content-type", "application/json"), *_NO_STORE_HEADERS]
    if retry_after is not None:
        headers.append(("retry-after", str(retry_after)))
    body = encode_json_bytes(TokenErrorResponse(error=error, outcome=outcome))
    return Response(status, body, headers=headers)


def _collect_occupied_post_paths(route_handlers: Sequence[Any]) -> set[str]:
    occupied: set[str] = set()
    for item in route_handlers:
        routes: Sequence[Route] = ()
        if isinstance(item, Route):
            routes = (item,)
        elif isinstance(item, Router):
            routes = item.routes
        elif isinstance(item, Controller):
            routes = type(item).get_routes(item)
        elif isinstance(item, type) and issubclass(item, Controller):
            routes = item.get_routes(None)
        elif callable(item):
            attached = getattr(item, "__vertebra_routes__", None)
            if attached:
                routes = attached
        for route in routes:
            if route.method.upper() in {"POST", "ANY"}:
                occupied.add(normalize_path(route.path))
    return occupied
