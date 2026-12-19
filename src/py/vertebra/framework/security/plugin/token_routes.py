"""Token pair validation and built-in refresh and logout endpoints."""

import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Final, cast

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework.di import Provider
from vertebra.framework.routing.router import Route
from vertebra.framework.security.config import TokenCookieConfig, TokenRouteConfig
from vertebra.framework.security.policy import InvalidCredentials, public
from vertebra.framework.security.principal import Principal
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
    _clears_token_cookies,
    _TokenErrorCode,
)
from vertebra.framework.security.surface import _find_cookie
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.config import AppConfig
    from vertebra.framework.security.plugin.core import SecurityPlugin
    from vertebra.framework.security.revocation import AccessTokenRevocationStore

__all__ = (
    "TOKEN_ENDPOINT_ROUTE_NAMES",
    "register_token_endpoints",
    "validate_token_pairs",
    "validate_token_route_cookies",
)

_logger = logging.getLogger(__name__)
_TOKEN_REFRESH_ROUTE_NAME: Final[str] = "security.token_refresh"
_TOKEN_LOGOUT_ROUTE_NAME: Final[str] = "security.token_logout"
TOKEN_ENDPOINT_ROUTE_NAMES: Final[frozenset[str]] = frozenset({_TOKEN_REFRESH_ROUTE_NAME, _TOKEN_LOGOUT_ROUTE_NAME})

_OUTCOME_RESPONSES: Final[dict[RefreshRotationOutcome, tuple[int, _TokenErrorCode]]] = {
    RefreshRotationOutcome.INVALID: (401, "invalid_grant"),
    RefreshRotationOutcome.EXPIRED: (401, "invalid_grant"),
    RefreshRotationOutcome.REPLAY_DETECTED: (401, "invalid_grant"),
    RefreshRotationOutcome.REVOKED: (401, "invalid_grant"),
    RefreshRotationOutcome.EPOCH_MISMATCH: (401, "invalid_grant"),
    RefreshRotationOutcome.RATE_LIMITED: (429, "rate_limited"),
    RefreshRotationOutcome.UNAVAILABLE: (503, "temporarily_unavailable"),
}

_NO_STORE_HEADERS: Final[tuple[tuple[str, str], ...]] = (("cache-control", "no-store"),)
_JSON_CONTENT_TYPE: Final[tuple[str, str]] = ("content-type", "application/json")


def validate_token_pairs(plugin: "SecurityPlugin", service: TokenPairService, routes: TokenRouteConfig | None) -> None:
    """Reject a ``TokenPairService`` whose cookies or stores differ from what the verifiers read."""
    config = plugin._config
    if config.token_cookies != service.cookie_config and (service.cookie_config is not None or routes is not None):
        msg = "SecurityPlugin token_pairs.cookie_config must equal SecurityConfig.token_cookies"
        raise ImproperConfigurationError(msg)
    if routes is not None and config.token_cookies is not None:
        validate_token_route_cookies(plugin, routes, config.token_cookies)

    service_store = cast("object", service._revocation_store)
    if service_store is not None:
        verifier_stores: list[tuple[str, AccessTokenRevocationStore | None]] = []
        if plugin._jwt_auth is not None:
            verifier_stores.append(("jwt_auth", plugin._jwt_auth.revocation))
        if plugin._jwks_verifier is not None:
            verifier_stores.append(("jwks", plugin._jwks_verifier.revocation))
        for label, own_store in verifier_stores:
            consulted = config.revocation_store if config.revocation_store is not None else own_store
            if consulted is None:
                msg = (
                    f"SecurityPlugin {label} ignores logout revocations: token_pairs.revocation_store is set "
                    "but the verifier consults no revocation store"
                )
                raise ImproperConfigurationError(msg)
            if consulted is not service_store:
                msg = (
                    f"SecurityPlugin revocation store mismatch: token_pairs.revocation_store differs from "
                    f"the store {label} consults"
                )
                raise ImproperConfigurationError(msg)

    service_epoch_store = service.refresh_service.epoch_store
    if service_epoch_store is not None and service_epoch_store is not config.epoch_store:
        msg = (
            "SecurityPlugin epoch store mismatch: token_pairs.refresh_service.epoch_store must be "
            "SecurityConfig.epoch_store because JWT epoch checks read only SecurityConfig.epoch_store"
        )
        raise ImproperConfigurationError(msg)

    if routes is not None and plugin._jwt_auth is None and plugin._jwks_verifier is None and not config.mechanisms:
        msg = "SecurityPlugin token_routes need an access-token verifier (jwt_auth, jwks, or mechanisms)"
        raise ImproperConfigurationError(msg)


def validate_token_route_cookies(
    plugin: "SecurityPlugin", routes: TokenRouteConfig, cookies: TokenCookieConfig
) -> None:
    """Reject cookie settings that keep token cookies away from the built-in endpoints or skip CSRF."""
    if plugin._config.csrf is None:
        msg = "SecurityPlugin token_routes with SecurityConfig.token_cookies require SecurityConfig.csrf (CsrfConfig)"
        raise ImproperConfigurationError(msg)
    for endpoint_path in plugin._token_endpoint_paths:
        if not _cookie_path_matches(cookies.effective_refresh_path, endpoint_path):
            msg = (
                f"SecurityPlugin refresh cookie path {cookies.effective_refresh_path!r} does not cover "
                f"token_routes path {endpoint_path!r}"
            )
            raise ImproperConfigurationError(msg)
    logout_path = plugin._token_endpoint_paths[1] if routes.logout_path is not None else None
    if logout_path is not None and not _cookie_path_matches(cookies.path, logout_path):
        msg = (
            f"SecurityPlugin access cookie path {cookies.path!r} does not cover "
            f"token_routes logout path {logout_path!r}"
        )
        raise ImproperConfigurationError(msg)


def register_token_endpoints(
    app_config: "AppConfig",
    *,
    service: TokenPairService,
    routes: "TokenRouteConfig | None",
    client_key: Callable[[Request], str],
    verify_access: Callable[[Request], Awaitable[Principal[Any] | None]],
    csrf: bool,
) -> None:
    """Register token-pair DI providers and, when ``routes`` is set, the refresh and logout endpoints.

    Args:
        app_config: Application config receiving providers, state, and routes.
        service: Token-pair service backing the endpoints.
        routes: Endpoint paths and metadata, or ``None`` to register providers only.
        client_key: Callable returning the trusted client key used for refresh rate limiting.
        verify_access: Callable returning the principal of a valid access token, or ``None``.
        csrf: Mark both endpoints CSRF-required with the cookieless exemption.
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

    endpoints: list[tuple[str, str, Callable[[Request], Awaitable[Response]]]] = [
        (routes.refresh_path, _TOKEN_REFRESH_ROUTE_NAME, _make_refresh_handler(service, client_key)),
    ]
    if routes.logout_path is not None:
        endpoints.append((routes.logout_path, _TOKEN_LOGOUT_ROUTE_NAME, _make_logout_handler(service, verify_access)))
    csrf_opt: dict[str, Any] = {"csrf_required": True, "csrf_exempt_cookieless": True} if csrf else {}
    for path, name, handler in endpoints:
        app_config.route_handlers.append(
            Route(
                method="POST",
                path=path,
                handler=handler,
                auth=public(),
                name=name,
                tags=routes.tags,
                include_in_schema=routes.include_in_schema,
                opt=dict(csrf_opt),
            )
        )


def _cookie_path_matches(cookie_path: str, request_path: str) -> bool:
    """Return True when ``cookie_path`` path-matches ``request_path`` per RFC 6265 section 5.1.4."""
    if request_path == cookie_path:
        return True
    if not request_path.startswith(cookie_path):
        return False
    return cookie_path.endswith("/") or request_path[len(cookie_path)] == "/"


def _make_refresh_handler(
    service: TokenPairService,
    client_key: Callable[[Request], str],
) -> Callable[[Request], Awaitable[Response]]:
    async def token_refresh(request: Request) -> Response:
        """Rotate the presented refresh token and return a new token pair."""
        body = _decode_body(request)
        if body is None:
            return _error_response(400, "invalid_request")
        cookie_token = service.extract_refresh_token(request)
        body_token = (body.refresh_token or "").strip() or None
        raw_token = body_token or cookie_token
        if raw_token is None:
            return _error_response(400, "invalid_request")
        delivery = TokenDelivery.COOKIE if cookie_token is not None else TokenDelivery.BEARER
        token_from_cookie = body_token is None

        result = await service.refresh_pair(
            raw_token,
            client_key=client_key(request),
            request=request,
            set_cookies=False,
        )
        if isinstance(result, TokenPair):
            payload = service.deliver(result, delivery, request=request)
            return Response(
                200,
                encode_json_bytes(payload),
                headers=[_JSON_CONTENT_TYPE, *_NO_STORE_HEADERS, ("pragma", "no-cache")],
            )

        outcome: RefreshRotationOutcome | None = None
        retry_after: int | None = None
        status: int
        error: _TokenErrorCode
        if isinstance(result, RefreshRotationResult):
            status, error = _OUTCOME_RESPONSES[result.outcome]
            outcome = result.outcome
            retry_after = result.retry_after
        elif isinstance(result, InvalidCredentials):
            status, error = 401, "invalid_grant"
        else:
            status, error = 503, "temporarily_unavailable"
        if token_from_cookie and _clears_token_cookies(result):
            service.clear_cookies(request=request)
        return _error_response(status, error, outcome=outcome, retry_after=retry_after)

    return token_refresh


def _make_logout_handler(
    service: TokenPairService,
    verify_access: Callable[[Request], Awaitable[Principal[Any] | None]],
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
            principal = await verify_access(request)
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
    headers = [_JSON_CONTENT_TYPE, *_NO_STORE_HEADERS]
    if retry_after is not None:
        headers.append(("retry-after", str(retry_after)))
    body = encode_json_bytes(TokenErrorResponse(error=error, outcome=outcome))
    return Response(status, body, headers=headers)
