"""Vertebra — Python-first application backbone with Rust IPC primitives.

Example::

    from vertebra import Vertebra, get


    @get("/hello")
    async def hello() -> str:
        return "world"


    app = Vertebra(route_handlers=[hello])
"""

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from vertebra.embeddings import Embedder, VectorBatchView, VectorView
    from vertebra.framework._app import HandlerInfo, State, Vertebra, _make_handler_id
    from vertebra.framework._config import AppConfig, CrossOriginIsolationPolicy
    from vertebra.framework._exceptions import (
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
    from vertebra.framework._plugins import (
        CLIPlugin,
        DIPlugin,
        InitPlugin,
        OpenAPISchemaPlugin,
        PluginRegistry,
        ReceiveRoutePlugin,
        SerializationPlugin,
    )
    from vertebra.framework._router import (
        Controller,
        Route,
        Router,
        delete,
        extract_path_params,
        get,
        handler_id,
        head,
        options,
        patch,
        post,
        put,
        route,
    )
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
    )
    from vertebra.framework.problem_details import (
        ProblemDetailsConfig,
        ProblemDetailsException,
        ProblemDetailsPlugin,
    )
    from vertebra.framework.procedures import (
        Procedure,
        ProcedureRouter,
        mutation,
        query,
        subscription,
    )

__all__ = (
    "AppConfig",
    "BadGatewayException",
    "BadRequestException",
    "Body",
    "BodyKwarg",
    "CLIPlugin",
    "ClientException",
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
    "MsgPackBody",
    "NamedDependency",
    "NoRouteMatchFoundException",
    "NotAcceptableException",
    "NotAuthorizedException",
    "NotFoundException",
    "NotImplementedException",
    "OpenAPISchemaPlugin",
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
    "QueryParameter",
    "RawBody",
    "ReceiveRoutePlugin",
    "RequestBody",
    "Route",
    "RouteNameCollisionError",
    "Router",
    "SerializationPlugin",
    "ServerException",
    "ServiceUnavailableException",
    "SkipValidation",
    "State",
    "TooManyRequestsException",
    "TypeDependency",
    "UnprocessableEntityException",
    "UnsupportedMediaTypeException",
    "ValidationException",
    "VectorBatchView",
    "VectorView",
    "Vertebra",
    "WebSocketDisconnect",
    "WebSocketException",
    "__version__",
    "_make_handler_id",
    "delete",
    "extract_path_params",
    "get",
    "handler_id",
    "head",
    "mutation",
    "options",
    "patch",
    "post",
    "provide",
    "put",
    "query",
    "route",
    "subscription",
)

__version__ = "0.11.0"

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
        "Route",
        "Router",
        "delete",
        "extract_path_params",
        "get",
        "handler_id",
        "head",
        "options",
        "patch",
        "post",
        "put",
        "route",
    }
)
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
_EMBEDDING_EXPORTS = frozenset({"Embedder", "VectorBatchView", "VectorView"})


def __getattr__(name: str) -> Any:
    """Lazy-load framework exports on first attribute access."""
    if name in _APP_EXPORTS:
        from vertebra.framework import _app

        value = getattr(_app, name)
        globals()[name] = value
        return value
    if name in _CONFIG_EXPORTS:
        from vertebra.framework import _config

        value = getattr(_config, name)
        globals()[name] = value
        return value
    if name in _EXCEPTION_EXPORTS:
        from vertebra.framework import _exceptions

        value = getattr(_exceptions, name)
        globals()[name] = value
        return value
    if name in _PROBLEM_DETAILS_EXPORTS:
        from vertebra.framework import problem_details

        value = getattr(problem_details, name)
        globals()[name] = value
        return value
    if name in _PLUGIN_EXPORTS:
        from vertebra.framework import _plugins

        value = getattr(_plugins, name)
        globals()[name] = value
        return value
    if name in _ROUTER_EXPORTS:
        from vertebra.framework import _router

        value = getattr(_router, name)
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
        from vertebra.framework import procedures

        value = getattr(procedures, name)
        globals()[name] = value
        return value
    if name in _EMBEDDING_EXPORTS:
        from vertebra import embeddings

        value = getattr(embeddings, name)
        globals()[name] = value
        return value
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> list[str]:
    """Return public export symbols and module globals for dir()."""
    return sorted(set(__all__) | set(globals().keys()))
