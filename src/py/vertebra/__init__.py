"""HTTP/gRPC server, web framework, database drivers, object storage, and asset bundler for Python.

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
    from vertebra.di import (
        Dependency,
        DIContext,
        DIRegistry,
        NamedDependency,
        PreparedDIContext,
        Provider,
        ProviderKind,
        ProviderPlan,
        TypeDependency,
        ValueGraphDivergence,
        check_divergence,
        provide,
    )
    from vertebra.embeddings import Embedder, VectorBatchView, VectorView
    from vertebra.framework.app import HandlerInfo, State, Vertebra, _make_handler_id
    from vertebra.framework.config import AppConfig, CrossOriginIsolationPolicy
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
    "ValueGraphDivergence",
    "VectorBatchView",
    "VectorView",
    "Vertebra",
    "WebSocket",
    "WebSocketDisconnect",
    "WebSocketException",
    "WebSocketRouteOptions",
    "__version__",
    "_make_handler_id",
    "check_divergence",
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

__version__ = "0.13.0"

__lazy_modules__ = [
    "vertebra.agent",
    "vertebra.build",
    "vertebra.cli",
    "vertebra.db",
    "vertebra.di",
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

_LAZY_EXPORT_MANIFEST: tuple[tuple[str, bool, tuple[str, ...]], ...] = (
    ("vertebra._vertebra", False, ("RawJsonResponse", "RawMsgPackResponse")),
    ("vertebra.framework.app", True, ("HandlerInfo", "State", "Vertebra", "_make_handler_id")),
    (
        "vertebra.framework.routing.response_cache",
        True,
        ("CACHE_FOREVER", "ResponseCacheConfig", "default_cache_key_builder"),
    ),
    ("vertebra.framework.config", True, ("AppConfig", "CrossOriginIsolationPolicy")),
    (
        "vertebra.framework.exceptions",
        True,
        (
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
        ),
    ),
    (
        "vertebra.framework.problem_details",
        True,
        ("ProblemDetailsConfig", "ProblemDetailsException", "ProblemDetailsPlugin"),
    ),
    (
        "vertebra.framework.plugins",
        True,
        (
            "CLIPlugin",
            "DIPlugin",
            "InitPlugin",
            "OpenAPISchemaPlugin",
            "PluginRegistry",
            "ReceiveRoutePlugin",
            "SerializationPlugin",
        ),
    ),
    (
        "vertebra.framework.routing.router",
        True,
        (
            "Controller",
            "ResponseSpec",
            "Route",
            "Router",
            "WebSocketRouteOptions",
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
        ),
    ),
    ("vertebra.framework.routing.websocket", True, ("WebSocket",)),
    (
        "vertebra.di",
        False,
        (
            "DIContext",
            "DIRegistry",
            "Dependency",
            "NamedDependency",
            "PreparedDIContext",
            "Provider",
            "ProviderKind",
            "ProviderPlan",
            "TypeDependency",
            "ValueGraphDivergence",
            "check_divergence",
            "provide",
        ),
    ),
    (
        "vertebra.framework.params",
        True,
        (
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
        ),
    ),
    (
        "vertebra.framework.routing.procedures",
        True,
        ("Procedure", "ProcedureRouter", "mutation", "query", "subscription"),
    ),
    (
        "vertebra.framework.middleware",
        True,
        (
            "AllowedHostsConfig",
            "CORSConfig",
            "CompressionConfig",
            "MiddlewareCallable",
            "MiddlewareProtocol",
            "NextHandler",
            "ProxyHeadersConfig",
            "compile_middleware_chain",
        ),
    ),
    ("vertebra.framework.sessions", True, ("ServerSideSessionConfig", "Session", "SessionPlugin")),
    ("vertebra.framework.telemetry", True, ("OpenSpanInfo", "TelemetryConfig", "TelemetryPlugin")),
    ("vertebra.telemetry.logger", False, ("RequestLoggingConfig",)),
    ("vertebra.embeddings", False, ("Embedder", "VectorBatchView", "VectorView")),
)

_LAZY_EXPORTS: dict[str, tuple[str, bool]] = {
    symbol: (module_name, is_server_only)
    for module_name, is_server_only, symbols in _LAZY_EXPORT_MANIFEST
    for symbol in symbols
}


def __getattr__(name: str) -> Any:
    """Lazy-load package exports on first attribute access."""
    entry = _LAZY_EXPORTS.get(name)
    if entry is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_name, is_server_only = entry
    from vertebra.utils.module_loader import import_module

    try:
        module = import_module(module_name)
    except ModuleNotFoundError as exc:
        if (
            is_server_only
            and exc.name
            and (exc.name == "vertebra.framework" or exc.name.startswith("vertebra.framework."))
        ):
            msg = (
                f"'{name}' requires 'vertebra-server' (not included in slim 'vertebra-core'). "
                "Install it with: uv add vertebra-server"
            )
            raise ModuleNotFoundError(msg, name=exc.name) from exc
        raise
    value = getattr(module, name)
    globals()[name] = value
    return value


def main_cli() -> None:
    """Invoke the ``vtb`` CLI or fail loudly when ``vertebra-server`` is not installed."""
    try:
        from vertebra.cli import cli
    except ModuleNotFoundError as exc:
        missing_root = exc.name.split(".", 1)[0] if exc.name else None
        if missing_root in {None, "vertebra", "click"}:
            sys.stderr.write(
                "The 'vtb' CLI requires 'vertebra-server'. Install it with: uv add vertebra-server (or pip install vertebra-server)\n"
            )
            raise SystemExit(1) from exc
        raise
    cli()


def __dir__() -> list[str]:
    """Return public export symbols and module globals for dir()."""
    return sorted(set(__all__) | set(globals().keys()))
