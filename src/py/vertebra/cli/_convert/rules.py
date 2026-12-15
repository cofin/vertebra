"""Classify Litestar imports and describe migrations requiring manual changes."""

from typing import Final

from vertebra.cli._convert.models import _DiagSpec, _ImportRule

__all__ = (
    "_BODY_ROUTE_DECORATOR_NAMES",
    "_CONTROLLER_ATTR_DIAGNOSTICS",
    "_DICT_ATTRS",
    "_KW_DIAGNOSTICS",
    "_NON_BODY_MARKER_NAMES",
    "_NON_BODY_TYPE_NAMES",
    "_PARAM_LOCATION_TO_CLASS",
    "_RESERVED_PARAM_SUGGESTIONS",
    "_ROUTE_DECORATOR_NAMES",
    "_WEBSOCKET_SYMBOLS",
    "_classify_import_symbol",
    "_is_tracked_source_module",
    "_match_module_diagnostic",
)

_VERTEBRA_CORE_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "Controller",
        "Router",
        "State",
        "delete",
        "get",
        "head",
        "options",
        "patch",
        "post",
        "put",
        "route",
    }
)

_VERTEBRA_EXCEPTION_SYMBOLS: Final[frozenset[str]] = frozenset(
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

_VERTEBRA_CONFIG_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "AllowedHostsConfig",
        "CORSConfig",
        "CompressionConfig",
        "ProblemDetailsConfig",
        "ProblemDetailsException",
        "ProblemDetailsPlugin",
        "ServerSideSessionConfig",
    }
)

_VERTEBRA_TESTING_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "AsyncTestClient",
        "TestClient",
        "create_async_test_client",
        "create_test_client",
    }
)

_ECOSYSTEM_PACKAGE_MAP: Final[dict[str, str]] = {
    "litestar_autowire": "vertebra.framework.autowire",
    "litestar_email": "vertebra.framework.email",
    "litestar_htmx": "vertebra.framework.frontend.htmx",
    "litestar_mcp": "vertebra.agent.mcp",
    "litestar_queues": "vertebra.framework.queues",
    "litestar_security": "vertebra.framework.security",
    "litestar_vite": "vertebra.framework.frontend.vite",
}

_PARAM_LOCATION_TO_CLASS: Final[dict[str, str]] = {
    "cookie": "CookieParameter",
    "header": "HeaderParameter",
    "path": "PathParameter",
    "query": "QueryParameter",
}

_ROUTE_DECORATOR_NAMES: Final[frozenset[str]] = frozenset(
    {"delete", "get", "head", "options", "patch", "post", "put", "route"}
)

_BODY_ROUTE_DECORATOR_NAMES: Final[frozenset[str]] = frozenset({"patch", "post", "put"})

_NON_BODY_TYPE_NAMES: Final[frozenset[str]] = frozenset(
    {
        "JSONBody",
        "MsgPackBody",
        "MultipartBody",
        "RawBody",
        "Request",
        "RequestBody",
        "State",
        "URLEncodedBody",
        "UploadFile",
    }
)

_NON_BODY_MARKER_NAMES: Final[frozenset[str]] = frozenset(
    {
        "Body",
        "BodyKwarg",
        "CookieParameter",
        "Dependency",
        "FromCookie",
        "FromHeader",
        "FromPath",
        "FromQuery",
        "HeaderParameter",
        "NamedDependency",
        "Parameter",
        "PathParameter",
        "QueryParameter",
        "TypeDependency",
    }
)

_RESERVED_PARAM_SUGGESTIONS: Final[dict[str, str]] = {
    "body": "Annotate as `body: RawBody` or `body: RequestBody[...]` imported from `vertebra`.",
    "cookies": "Read cookies via `request: Request` (`request.cookies`) or `CookieParameter(...)`.",
    "headers": "Read headers via `request: Request` (`request.headers`) or `HeaderParameter(...)`.",
    "query": "Read query parameters via `request: Request` (`request.query_params`) or `QueryParameter(...)`.",
    "request": "Annotate explicitly as `request: Request` imported from `vertebra._vertebra`.",
    "state": "Annotate explicitly as `state: State` imported from `vertebra`.",
}

_DICT_ATTRS: Final[frozenset[str]] = frozenset(dir(dict))

_KW_DIAGNOSTICS: Final[dict[str, _DiagSpec]] = {
    "after_request": _DiagSpec(
        code="VTB206",
        severity="warning",
        message="Litestar `after_request=` hook is not supported directly on Vertebra apps or handlers.",
        suggestion="Convert request/response hooks into Vertebra middleware (`MiddlewareProtocol`).",
    ),
    "after_response": _DiagSpec(
        code="VTB206",
        severity="warning",
        message="Litestar `after_response=` hook is not supported directly on Vertebra apps or handlers.",
        suggestion="Use Vertebra middleware or background queue tasks (`vertebra.framework.queues`).",
    ),
    "before_request": _DiagSpec(
        code="VTB206",
        severity="warning",
        message="Litestar `before_request=` hook is not supported directly on Vertebra apps or handlers.",
        suggestion="Convert request hooks into Vertebra middleware (`MiddlewareProtocol`).",
    ),
    "dto": _DiagSpec(
        code="VTB301",
        severity="unconvertible",
        message="Litestar `dto=` is not supported in Vertebra.",
        suggestion="Model request payloads directly with `msgspec.Struct` and `RequestBody[...]`.",
    ),
    "lifespan": _DiagSpec(
        code="VTB203",
        severity="warning",
        message="Litestar `lifespan=` context manager list requires review in Vertebra.",
        suggestion="Migrate lifespan startup/teardown logic to `on_startup=[...]` and `on_shutdown=[...]` hooks.",
    ),
    "logging_config": _DiagSpec(
        code="VTB205",
        severity="warning",
        message="Litestar `logging_config=` kwarg requires manual wiring in Vertebra.",
        suggestion="Configure `LoggingConfig` from `vertebra.telemetry.logger` or `[tool.vertebra.logging]`.",
    ),
    "request_class": _DiagSpec(
        code="VTB304",
        severity="unconvertible",
        message="Custom `request_class=` is not supported in Vertebra.",
        suggestion="Use Vertebra's native `Request` (`vertebra._vertebra.Request`) and DI providers instead.",
    ),
    "response_cache_config": _DiagSpec(
        code="VTB303",
        severity="unconvertible",
        message="Litestar `response_cache_config=` is not supported in Vertebra.",
        suggestion="Implement caching with `vertebra.framework.stores` (`MemoryStore`, `RedisStore`, or `ValkeyStore`).",
    ),
    "response_class": _DiagSpec(
        code="VTB304",
        severity="unconvertible",
        message="Custom `response_class=` is not supported in Vertebra.",
        suggestion="Use Vertebra's native `Response` (`vertebra._vertebra.Response`).",
    ),
    "return_dto": _DiagSpec(
        code="VTB301",
        severity="unconvertible",
        message="Litestar `return_dto=` is not supported in Vertebra.",
        suggestion="Return a dedicated `msgspec.Struct` response model instead of a Litestar DTO.",
    ),
    "static_files_config": _DiagSpec(
        code="VTB204",
        severity="warning",
        message="Litestar `static_files_config=` requires manual migration in Vertebra.",
        suggestion="Serve static assets via Vertebra static mounts or `VitePlugin` (`vertebra.framework.frontend.vite`).",
    ),
    "template_config": _DiagSpec(
        code="VTB302",
        severity="unconvertible",
        message="Litestar `template_config=` is not supported in Vertebra.",
        suggestion="Render templates directly or migrate to Vertebra Inertia/Vite/HTMX responses.",
    ),
}

_CONTROLLER_ATTR_DIAGNOSTICS: Final[frozenset[str]] = frozenset(
    {
        "after_request",
        "after_response",
        "before_request",
        "dto",
        "request_class",
        "response_class",
        "return_dto",
    }
)

_UNCONVERTIBLE_MODULE_PREFIXES: Final[tuple[tuple[str, _DiagSpec], ...]] = (
    (
        "litestar.dto",
        _DiagSpec(
            code="VTB301",
            severity="unconvertible",
            message="Litestar DTO modules (`litestar.dto`) cannot be converted automatically.",
            suggestion="Replace Litestar DTOs with explicit `msgspec.Struct` input/output models.",
        ),
    ),
    (
        "litestar.template",
        _DiagSpec(
            code="VTB302",
            severity="unconvertible",
            message="Litestar template engines (`litestar.template`) cannot be converted automatically.",
            suggestion="Render templates directly with Jinja2/Mako or migrate to Vertebra Inertia/HTMX.",
        ),
    ),
    (
        "litestar.contrib.jinja",
        _DiagSpec(
            code="VTB302",
            severity="unconvertible",
            message="Litestar template engines (`litestar.contrib.jinja`) cannot be converted automatically.",
            suggestion="Render templates directly or migrate to Vertebra Inertia/HTMX.",
        ),
    ),
    (
        "litestar.contrib.mako",
        _DiagSpec(
            code="VTB302",
            severity="unconvertible",
            message="Litestar template engines (`litestar.contrib.mako`) cannot be converted automatically.",
            suggestion="Render templates directly or migrate to Vertebra Inertia/HTMX.",
        ),
    ),
    (
        "litestar.contrib.minijinja",
        _DiagSpec(
            code="VTB302",
            severity="unconvertible",
            message="Litestar template engines (`litestar.contrib.minijinja`) cannot be converted automatically.",
            suggestion="Render templates directly or migrate to Vertebra Inertia/HTMX.",
        ),
    ),
    (
        "litestar.config.response_cache",
        _DiagSpec(
            code="VTB303",
            severity="unconvertible",
            message="Litestar response cache configuration (`litestar.config.response_cache`) cannot be converted automatically.",
            suggestion="Use `vertebra.framework.stores` (`MemoryStore`, `RedisStore`, or `ValkeyStore`).",
        ),
    ),
    (
        "litestar.handlers.websocket_handlers",
        _DiagSpec(
            code="VTB306",
            severity="unconvertible",
            message="Litestar WebSocket handlers (`litestar.handlers.websocket_handlers`) cannot be converted automatically.",
            suggestion="Migrate to Vertebra realtime WebSocket or Channels handlers.",
        ),
    ),
    (
        "litestar.security.jwt",
        _DiagSpec(
            code="VTB307",
            severity="unconvertible",
            message="Litestar JWT security (`litestar.security.jwt`) cannot be converted automatically.",
            suggestion="Migrate to `vertebra.framework.security` (`SecurityPlugin` and JWT authentication policies).",
        ),
    ),
    (
        "litestar.background_tasks",
        _DiagSpec(
            code="VTB309",
            severity="unconvertible",
            message="Litestar background tasks (`litestar.background_tasks`) cannot be converted automatically.",
            suggestion="Use `vertebra.framework.queues` (`QueuePlugin`, `QueuedBackgroundTask`) or `asyncio.create_task`.",
        ),
    ),
)

_WARNING_MODULE_PREFIXES: Final[tuple[tuple[str, _DiagSpec], ...]] = (
    (
        "litestar.status_codes",
        _DiagSpec(
            code="VTB209",
            severity="warning",
            message="Litestar `litestar.status_codes` constants require manual migration.",
            suggestion="Replace `litestar.status_codes` constants with `http.HTTPStatus` or integer status codes.",
        ),
    ),
    (
        "litestar.static_files",
        _DiagSpec(
            code="VTB204",
            severity="warning",
            message="Litestar static file helpers (`litestar.static_files`) require manual migration.",
            suggestion="Configure static file serving via Vertebra static mounts or `VitePlugin`.",
        ),
    ),
    (
        "litestar.config.static_files",
        _DiagSpec(
            code="VTB204",
            severity="warning",
            message="Litestar `StaticFilesConfig` requires manual migration.",
            suggestion="Configure static file serving via Vertebra static mounts or `VitePlugin`.",
        ),
    ),
    (
        "litestar.channels.backends",
        _DiagSpec(
            code="VTB211",
            severity="warning",
            message="Litestar channel backends (`MemoryChannelsBackend`/`RedisChannelsBackend`) require manual migration.",
            suggestion="Use `ChannelsBackend.from_url(...)` or `create_channels_backend(...)` from `vertebra.framework.realtime.channels`.",
        ),
    ),
)

_SPECIAL_RESPONSE_SYMBOLS: Final[frozenset[str]] = frozenset({"File", "Redirect", "Stream", "Template"})

_WEBSOCKET_SYMBOLS: Final[frozenset[str]] = frozenset({"WebsocketListener", "websocket", "websocket_listener"})

_MIDDLEWARE_UNCONVERTIBLE_SYMBOLS: Final[frozenset[str]] = frozenset({"AbstractMiddleware", "DefineMiddleware"})

_JWT_UNCONVERTIBLE_SYMBOLS: Final[frozenset[str]] = frozenset({"JWTAuth", "JWTCookieAuth", "OAuth2PasswordBearerAuth"})

_CHANNEL_BACKEND_SYMBOLS: Final[frozenset[str]] = frozenset({"MemoryChannelsBackend", "RedisChannelsBackend"})

_ALCHEMY_PLUGIN_SYMBOLS: Final[frozenset[str]] = frozenset({"SQLAlchemyInitPlugin", "SQLAlchemyPlugin"})


def _is_tracked_source_module(module: str) -> bool:
    if module == "litestar" or module.startswith("litestar."):
        return True
    if module == "advanced_alchemy.extensions.litestar" or module.startswith("advanced_alchemy.extensions.litestar."):
        return True
    root = module.split(".")[0]
    return root in _ECOSYSTEM_PACKAGE_MAP


def _match_module_diagnostic(module: str) -> _DiagSpec | None:
    for prefix, spec in _UNCONVERTIBLE_MODULE_PREFIXES:
        if module == prefix or module.startswith(f"{prefix}."):
            return spec
    for prefix, spec in _WARNING_MODULE_PREFIXES:
        if module == prefix or module.startswith(f"{prefix}."):
            return spec
    return None


def _classify_import_symbol(module: str, name: str) -> tuple[_ImportRule | None, _DiagSpec | None]:
    root = module.split(".")[0]
    if root in _ECOSYSTEM_PACKAGE_MAP:
        if module == "litestar_vite.inertia" or module.startswith("litestar_vite.inertia."):
            return _ImportRule(module="vertebra.framework.frontend.inertia"), None
        return _ImportRule(module=_ECOSYSTEM_PACKAGE_MAP[root]), None

    if module == "advanced_alchemy.extensions.litestar" or module.startswith("advanced_alchemy.extensions.litestar."):
        if name in _ALCHEMY_PLUGIN_SYMBOLS:
            return _ImportRule(module="vertebra.extensions.alchemy", target_name="AlchemyPlugin"), None
        return None, None

    if (module == "litestar.testing" or module.startswith("litestar.testing.")) and name in _VERTEBRA_TESTING_SYMBOLS:
        if name == "TestClient":
            return _ImportRule(module="vertebra.testing", target_name="SyncTestClient"), None
        return _ImportRule(module="vertebra.testing"), None

    if module == "litestar.channels" or module.startswith("litestar.channels."):
        if name == "ChannelsPlugin":
            return _ImportRule(module="vertebra.framework.realtime.channels"), None
        if name in _CHANNEL_BACKEND_SYMBOLS or module.startswith("litestar.channels.backends"):
            return None, _DiagSpec(
                code="VTB211",
                severity="warning",
                message=f"Litestar channel backend `{name}` requires manual migration.",
                suggestion="Use `ChannelsBackend.from_url(...)` or `create_channels_backend(...)` from `vertebra.framework.realtime.channels`.",
            )

    module_diag = _match_module_diagnostic(module)
    if module_diag is not None:
        return None, module_diag

    if name in _WEBSOCKET_SYMBOLS:
        return None, _DiagSpec(
            code="VTB306",
            severity="unconvertible",
            message=f"Litestar WebSocket symbol `{name}` cannot be converted automatically.",
            suggestion="Migrate to Vertebra realtime WebSocket or Channels handlers.",
        )

    if name in _MIDDLEWARE_UNCONVERTIBLE_SYMBOLS:
        return None, _DiagSpec(
            code="VTB305",
            severity="unconvertible",
            message=f"Litestar middleware construct `{name}` cannot be converted automatically.",
            suggestion="Implement Vertebra `MiddlewareProtocol` / `MiddlewareCallable` from `vertebra`.",
        )

    if name in _JWT_UNCONVERTIBLE_SYMBOLS:
        return None, _DiagSpec(
            code="VTB307",
            severity="unconvertible",
            message=f"Litestar security class `{name}` cannot be converted automatically.",
            suggestion="Migrate to `vertebra.framework.security` (`SecurityPlugin` and authentication policies).",
        )

    if name == "UploadFile":
        return None, _DiagSpec(
            code="VTB308",
            severity="unconvertible",
            message="Litestar `UploadFile` cannot be converted automatically.",
            suggestion="Use `MultipartBody` or `await request.form()` in Vertebra.",
        )

    if name in ("BackgroundTask", "BackgroundTasks"):
        return None, _DiagSpec(
            code="VTB309",
            severity="unconvertible",
            message=f"Litestar `{name}` cannot be converted automatically.",
            suggestion="Use `vertebra.framework.queues` (`QueuePlugin`, `QueuedBackgroundTask`) or `asyncio.create_task`.",
        )

    if name == "create_static_files_router" or name == "StaticFilesConfig":
        return None, _DiagSpec(
            code="VTB204",
            severity="warning",
            message=f"Litestar `{name}` requires manual migration.",
            suggestion="Serve static files via Vertebra static mounts or `VitePlugin` (`vertebra.framework.frontend.vite`).",
        )

    if (module == "litestar.response" or module.startswith("litestar.response.")) and name in _SPECIAL_RESPONSE_SYMBOLS:
        return None, _DiagSpec(
            code="VTB210",
            severity="warning",
            message=f"Litestar response class `litestar.response.{name}` requires manual migration.",
            suggestion="Use `Response` from `vertebra._vertebra` or Vertebra's HTMX/Inertia/streaming helpers.",
        )

    return _classify_convertible_litestar_symbol(module, name)


def _classify_convertible_litestar_symbol(module: str, name: str) -> tuple[_ImportRule | None, _DiagSpec | None]:
    if name == "Litestar" and module in ("litestar", "litestar.app"):
        return _ImportRule(module="vertebra", target_name="Vertebra"), None

    if name in _VERTEBRA_CORE_SYMBOLS and (
        module
        in (
            "litestar",
            "litestar.router",
            "litestar.controller",
            "litestar.datastructures",
            "litestar.datastructures.state",
        )
        or module.startswith("litestar.handlers")
    ):
        return _ImportRule(module="vertebra"), None

    if name in ("Request", "Response") and (
        module
        in (
            "litestar",
            "litestar.connection",
            "litestar.connection.request",
            "litestar.response",
            "litestar.response.base",
        )
    ):
        return _ImportRule(module="vertebra._vertebra"), None

    if name == "Provide" and module in ("litestar.di", "litestar"):
        return _ImportRule(module="vertebra", target_name="Provider"), None

    if name in ("Body", "Dependency") and module in ("litestar.params", "litestar"):
        return _ImportRule(module="vertebra"), None

    if name == "ImproperlyConfiguredException" and module in (
        "litestar.exceptions",
        "litestar.exceptions.base_exceptions",
        "litestar",
    ):
        return _ImportRule(module="vertebra.typing", target_name="ImproperConfigurationError"), None

    if name in _VERTEBRA_EXCEPTION_SYMBOLS and (
        module in ("litestar.exceptions", "litestar") or module.startswith("litestar.exceptions.")
    ):
        return _ImportRule(module="vertebra"), None

    if name == "ServerSideSessionConfig" and (
        module in ("litestar", "litestar.middleware.session", "litestar.middleware.session.server_side")
    ):
        return _ImportRule(module="vertebra"), _DiagSpec(
            code="VTB103",
            severity="info",
            message="`ServerSideSessionConfig` requires registering `SessionPlugin(config)` in Vertebra.",
            suggestion="Import `SessionPlugin` from `vertebra` and add `SessionPlugin(config)` to `Vertebra(plugins=[...])`.",
        )

    if name in _VERTEBRA_CONFIG_SYMBOLS:
        return _ImportRule(module="vertebra"), None

    if name == "OpenAPIConfig" and module in ("litestar.openapi", "litestar.openapi.config", "litestar"):
        return _ImportRule(module="vertebra.framework.openapi"), None

    if name == "LoggingConfig" and module in ("litestar.logging", "litestar.logging.config", "litestar"):
        return _ImportRule(module="vertebra.telemetry.logger"), None

    if name == "LoggingMiddlewareConfig" and module in (
        "litestar.middleware.logging",
        "litestar.middleware",
        "litestar",
    ):
        return _ImportRule(module="vertebra", target_name="RequestLoggingConfig"), None

    if name in ("MemoryStore", "RedisStore") and (
        module in ("litestar.stores", "litestar.stores.memory", "litestar.stores.redis")
    ):
        return _ImportRule(module="vertebra.framework.stores"), None

    return None, _DiagSpec(
        code="VTB212",
        severity="warning",
        message=f"Symbol `{name}` imported from `{module}` has no automatic Vertebra mapping and was left unchanged.",
        suggestion="Review the Vertebra migration guide and replace this import manually.",
    )
