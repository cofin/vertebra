"""Vertebra — Python-first application backbone with Rust IPC primitives.

Example::

    from vertebra import Vertebra, get


    @get("/hello")
    async def hello() -> str:
        return "world"


    app = Vertebra(route_handlers=[hello])
"""

import sys
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
    from vertebra.embeddings import Embedder, VectorBatchView, VectorView
    from vertebra.framework.app import HandlerInfo, State, Vertebra, _make_handler_id
    from vertebra.framework.config import AppConfig, CrossOriginIsolationPolicy
    from vertebra.framework.di import (
        Dependency,
        DIContext,
        DIRegistry,
        NamedDependency,
        PreparedDIContext,
        Provider,
        ProviderKind,
        ProviderPlan,
        TypeDependency,
        provide,
    )
    from vertebra.framework.exceptions import (
        BadGatewayException,
        BadRequestException,
        ClientException,
        ConflictException,
        GatewayTimeoutException,
        GoneException,
        HTTPException,
        InternalServerException,
        LengthRequiredException,
        MethodNotAllowedException,
        NoRouteMatchFoundException,
        NotAcceptableException,
        NotAuthorizedException,
        NotFoundException,
        NotImplementedException,
        PayloadTooLargeException,
        PermissionDeniedException,
        PreconditionFailedException,
        RouteNameCollisionError,
        ServerException,
        ServiceUnavailableException,
        TooManyRequestsException,
        UnprocessableEntityException,
        UnsupportedMediaTypeException,
        ValidationException,
        WebSocketDisconnect,
        WebSocketException,
    )
    from vertebra.framework.middleware import (
        AllowedHostsConfig,
        CompressionConfig,
        CORSConfig,
        MiddlewareCallable,
        MiddlewareProtocol,
        NextHandler,
        ProxyHeadersConfig,
        compile_middleware_chain,
    )
    from vertebra.framework.params import (
        Body,
        BodyKwarg,
        CookieParameter,
        FromCookie,
        FromHeader,
        FromPath,
        FromQuery,
        HeaderParameter,
        JSONBody,
        KwargDefinition,
        LayerParameters,
        MsgPackBody,
        ParameterKwarg,
        PathParameter,
        QueryParameter,
        RawBody,
        RequestBody,
        SkipValidation,
        UploadFile,
    )
    from vertebra.framework.plugins import (
        CLIPlugin,
        DIPlugin,
        InitPlugin,
        OpenAPISchemaPlugin,
        PluginRegistry,
        ReceiveRoutePlugin,
        SerializationPlugin,
    )
    from vertebra.framework.problem_details import (
        ProblemDetailsConfig,
        ProblemDetailsException,
        ProblemDetailsPlugin,
    )
    from vertebra.framework.routing.procedures import (
        Procedure,
        ProcedureRouter,
        mutation,
        query,
        subscription,
    )
    from vertebra.framework.routing.response_cache import (
        CACHE_FOREVER,
        ResponseCacheConfig,
        default_cache_key_builder,
    )
    from vertebra.framework.routing.router import (
        Controller,
        ResponseSpec,
        Route,
        Router,
        WebSocketRouteOptions,
        delete,
        extract_path_params,
        get,
        handler_id,
        head,
        http_query,
        options,
        patch,
        post,
        put,
        route,
        websocket,
    )
    from vertebra.framework.routing.websocket import WebSocket
    from vertebra.framework.sessions import (
        ServerSideSessionConfig,
        Session,
        SessionPlugin,
    )
    from vertebra.framework.telemetry import (
        OpenSpanInfo,
        TelemetryConfig,
        TelemetryPlugin,
    )
    from vertebra.telemetry.logger import RequestLoggingConfig

__all__ = (
    "CACHE_FOREVER",
    "AllowedHostsConfig",
    "AppConfig",
    "BadGatewayException",
    "BadRequestException",
    "Body",
    "BodyKwarg",
    "CLIPlugin",
    "CORSConfig",
    "ClientException",
    "CompressionConfig",
    "ConflictException",
    "Controller",
    "CookieParameter",
    "CrossOriginIsolationPolicy",
    "DIContext",
    "DIPlugin",
    "DIRegistry",
    "Dependency",
    "Embedder",
    "FromCookie",
    "FromHeader",
    "FromPath",
    "FromQuery",
    "GatewayTimeoutException",
    "GoneException",
    "HTTPException",
    "HandlerInfo",
    "HeaderParameter",
    "InitPlugin",
    "InternalServerException",
    "JSONBody",
    "KwargDefinition",
    "LayerParameters",
    "LengthRequiredException",
    "MethodNotAllowedException",
    "MiddlewareCallable",
    "MiddlewareProtocol",
    "MsgPackBody",
    "NamedDependency",
    "NextHandler",
    "NoRouteMatchFoundException",
    "NotAcceptableException",
    "NotAuthorizedException",
    "NotFoundException",
    "NotImplementedException",
    "OpenAPISchemaPlugin",
    "OpenSpanInfo",
    "ParameterKwarg",
    "PathParameter",
    "PayloadTooLargeException",
    "PermissionDeniedException",
    "PluginRegistry",
    "PreconditionFailedException",
    "PreparedDIContext",
    "ProblemDetailsConfig",
    "ProblemDetailsException",
    "ProblemDetailsPlugin",
    "Procedure",
    "ProcedureRouter",
    "Provider",
    "ProviderKind",
    "ProviderPlan",
    "ProxyHeadersConfig",
    "QueryParameter",
    "RawBody",
    "RawJsonResponse",
    "RawMsgPackResponse",
    "ReceiveRoutePlugin",
    "RequestBody",
    "RequestLoggingConfig",
    "ResponseCacheConfig",
    "ResponseSpec",
    "Route",
    "RouteNameCollisionError",
    "Router",
    "SerializationPlugin",
    "ServerException",
    "ServerSideSessionConfig",
    "ServiceUnavailableException",
    "Session",
    "SessionPlugin",
    "SkipValidation",
    "State",
    "TelemetryConfig",
    "TelemetryPlugin",
    "TooManyRequestsException",
    "TypeDependency",
    "UnprocessableEntityException",
    "UnsupportedMediaTypeException",
    "UploadFile",
    "ValidationException",
    "VectorBatchView",
    "VectorView",
    "Vertebra",
    "WebSocket",
    "WebSocketDisconnect",
    "WebSocketException",
    "WebSocketRouteOptions",
    "__version__",
    "_make_handler_id",
    "compile_middleware_chain",
    "default_cache_key_builder",
    "delete",
    "extract_path_params",
    "get",
    "handler_id",
    "head",
    "http_query",
    "main_cli",
    "mutation",
    "options",
    "patch",
    "post",
    "provide",
    "put",
    "query",
    "route",
    "subscription",
    "websocket",
)

__version__ = "0.12.0"

__lazy_modules__ = [
    "vertebra.agent",
    "vertebra.build",
    "vertebra.cli",
    "vertebra.db",
    "vertebra.embeddings",
    "vertebra.extensions",
    "vertebra.framework",
    "vertebra.server",
    "vertebra.storage",
    "vertebra.supervisor",
    "vertebra.telemetry",
    "vertebra.testing",
    "vertebra.typing",
    "vertebra.utils",
]

_APP_EXPORTS = frozenset({"HandlerInfo", "State", "Vertebra", "_make_handler_id"})
_CACHE_EXPORTS = frozenset({"CACHE_FOREVER", "ResponseCacheConfig", "default_cache_key_builder"})
_CONFIG_EXPORTS = frozenset({"AppConfig", "CrossOriginIsolationPolicy"})
_EXCEPTION_EXPORTS = frozenset(
    {
        "BadGatewayException",
        "BadRequestException",
        "ClientException",
        "ConflictException",
        "GatewayTimeoutException",
        "GoneException",
        "HTTPException",
        "InternalServerException",
        "LengthRequiredException",
        "MethodNotAllowedException",
        "NoRouteMatchFoundException",
        "NotAcceptableException",
        "NotAuthorizedException",
        "NotFoundException",
        "NotImplementedException",
        "PayloadTooLargeException",
        "PermissionDeniedException",
        "PreconditionFailedException",
        "RouteNameCollisionError",
        "ServerException",
        "ServiceUnavailableException",
        "TooManyRequestsException",
        "UnprocessableEntityException",
        "UnsupportedMediaTypeException",
        "ValidationException",
        "WebSocketDisconnect",
        "WebSocketException",
    }
)
_PROBLEM_DETAILS_EXPORTS = frozenset(
    {
        "ProblemDetailsConfig",
        "ProblemDetailsException",
        "ProblemDetailsPlugin",
    }
)
_PLUGIN_EXPORTS = frozenset(
    {
        "CLIPlugin",
        "DIPlugin",
        "InitPlugin",
        "OpenAPISchemaPlugin",
        "PluginRegistry",
        "ReceiveRoutePlugin",
        "SerializationPlugin",
    }
)
_ROUTER_EXPORTS = frozenset(
    {
        "Controller",
        "ResponseSpec",
        "Route",
        "Router",
        "delete",
        "extract_path_params",
        "get",
        "handler_id",
        "head",
        "http_query",
        "options",
        "patch",
        "post",
        "put",
        "route",
        "websocket",
        "WebSocketRouteOptions",
    }
)
_WEBSOCKET_EXPORTS = frozenset({"WebSocket"})
_DI_EXPORTS = frozenset(
    {
        "DIContext",
        "DIRegistry",
        "Dependency",
        "NamedDependency",
        "PreparedDIContext",
        "Provider",
        "ProviderKind",
        "ProviderPlan",
        "TypeDependency",
        "provide",
    }
)
_PARAM_EXPORTS = frozenset(
    {
        "Body",
        "BodyKwarg",
        "CookieParameter",
        "FromCookie",
        "FromHeader",
        "FromPath",
        "FromQuery",
        "HeaderParameter",
        "JSONBody",
        "KwargDefinition",
        "LayerParameters",
        "MsgPackBody",
        "ParameterKwarg",
        "PathParameter",
        "QueryParameter",
        "RawBody",
        "RequestBody",
        "SkipValidation",
        "UploadFile",
    }
)
_PROCEDURE_EXPORTS = frozenset(
    {
        "Procedure",
        "ProcedureRouter",
        "mutation",
        "query",
        "subscription",
    }
)
_MIDDLEWARE_EXPORTS = frozenset(
    {
        "AllowedHostsConfig",
        "CORSConfig",
        "CompressionConfig",
        "MiddlewareCallable",
        "MiddlewareProtocol",
        "NextHandler",
        "ProxyHeadersConfig",
        "compile_middleware_chain",
    }
)
_SESSION_EXPORTS = frozenset({"ServerSideSessionConfig", "Session", "SessionPlugin"})
_FRAMEWORK_TELEMETRY_EXPORTS = frozenset({"OpenSpanInfo", "TelemetryConfig", "TelemetryPlugin"})
_TELEMETRY_EXPORTS = frozenset({"RequestLoggingConfig"})
_EMBEDDING_EXPORTS = frozenset({"Embedder", "VectorBatchView", "VectorView"})


def __getattr__(name: str) -> Any:
    """Lazy-load framework exports on first attribute access."""
    if name in ("RawJsonResponse", "RawMsgPackResponse"):
        from vertebra import _vertebra

        value = getattr(_vertebra, name)
        globals()[name] = value
        return value
    if name in _APP_EXPORTS:
        from vertebra.framework import app

        value = getattr(app, name)
        globals()[name] = value
        return value
    if name in _CACHE_EXPORTS:
        from vertebra.framework.routing import response_cache

        value = getattr(response_cache, name)
        globals()[name] = value
        return value
    if name in _CONFIG_EXPORTS:
        from vertebra.framework import config

        value = getattr(config, name)
        globals()[name] = value
        return value
    if name in _EXCEPTION_EXPORTS:
        from vertebra.framework import exceptions

        value = getattr(exceptions, name)
        globals()[name] = value
        return value
    if name in _PROBLEM_DETAILS_EXPORTS:
        from vertebra.framework import problem_details

        value = getattr(problem_details, name)
        globals()[name] = value
        return value
    if name in _PLUGIN_EXPORTS:
        from vertebra.framework import plugins

        value = getattr(plugins, name)
        globals()[name] = value
        return value
    if name in _ROUTER_EXPORTS:
        from vertebra.framework.routing import router

        value = getattr(router, name)
        globals()[name] = value
        return value
    if name in _WEBSOCKET_EXPORTS:
        from vertebra.framework.routing import websocket

        value = getattr(websocket, name)
        globals()[name] = value
        return value
    if name in _DI_EXPORTS:
        from vertebra.framework import di

        value = getattr(di, name)
        globals()[name] = value
        return value
    if name in _PARAM_EXPORTS:
        from vertebra.framework import params

        value = getattr(params, name)
        globals()[name] = value
        return value
    if name in _PROCEDURE_EXPORTS:
        from vertebra.framework.routing import procedures

        value = getattr(procedures, name)
        globals()[name] = value
        return value
    if name in _MIDDLEWARE_EXPORTS:
        from vertebra.framework import middleware

        value = getattr(middleware, name)
        globals()[name] = value
        return value
    if name in _SESSION_EXPORTS:
        from vertebra.framework import sessions

        value = getattr(sessions, name)
        globals()[name] = value
        return value
    if name in _FRAMEWORK_TELEMETRY_EXPORTS:
        from vertebra.framework import telemetry as framework_telemetry

        value = getattr(framework_telemetry, name)
        globals()[name] = value
        return value
    if name in _TELEMETRY_EXPORTS:
        from vertebra.telemetry import logger as telemetry_logger

        value = getattr(telemetry_logger, name)
        globals()[name] = value
        return value
    if name in _EMBEDDING_EXPORTS:
        from vertebra import embeddings

        value = getattr(embeddings, name)
        globals()[name] = value
        return value
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def main_cli() -> None:
    """Invoke the ``vtb`` CLI or fail loudly when ``vertebra-server`` is not installed."""
    try:
        from vertebra.cli import cli
    except ModuleNotFoundError as exc:
        missing_root = exc.name.split(".", 1)[0] if exc.name else None
        if missing_root in {None, "vertebra", "click", "rich_click", "rich", "yaml"}:
            sys.stderr.write("The 'vtb' CLI requires 'vertebra-server'. Install it with: pip install vertebra-server\n")
            raise SystemExit(1) from exc
        raise
    cli()


def __dir__() -> list[str]:
    """Return public export symbols and module globals for dir()."""
    return sorted(set(__all__) | set(globals().keys()))
