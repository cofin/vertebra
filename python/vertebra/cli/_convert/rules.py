"""Classify Litestar imports and describe migrations requiring manual changes."""

from typing import Final

from vertebra.cli._convert.models import DiagSpec, ImportRule

__all__ = ()

CONVERTED_IMPORT_SENTINEL: Final[str] = "__vertebra_converted__"

HOOK_KW_NAMES: Final[frozenset[str]] = frozenset({"after_request", "after_response", "before_request"})

_DTO_CONVERTIBLE_SYMBOLS: Final[frozenset[str]] = frozenset(
    {"DTOConfig", "DTOData", "DTOField", "DataclassDTO", "Mark", "MsgspecDTO", "RenameStrategy", "dto_field"}
)

TEMPLATE_WARNING_ENGINES: Final[frozenset[str]] = frozenset({"MakoTemplateEngine", "MiniJinjaTemplateEngine"})

CONTROLLER_HANDLED_ATTRS: Final[frozenset[str]] = frozenset(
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

_VERTEBRA_ROOT_EXCEPTION_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "HTTPException",
        "NotFoundException",
        "ValidationException",
    }
)

_VERTEBRA_FRAMEWORK_EXCEPTION_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "BadGatewayException",
        "BadRequestException",
        "ClientException",
        "ConflictException",
        "GatewayTimeoutException",
        "GoneException",
        "InternalServerException",
        "LengthRequiredException",
        "MethodNotAllowedException",
        "NoRouteMatchFoundException",
        "NotAcceptableException",
        "NotAuthorizedException",
        "NotImplementedException",
        "PayloadTooLargeException",
        "PermissionDeniedException",
        "PreconditionFailedException",
        "ServerException",
        "ServiceUnavailableException",
        "TooManyRequestsException",
        "UnprocessableEntityException",
        "UnsupportedMediaTypeException",
        "WebSocketDisconnect",
        "WebSocketException",
    }
)

_VERTEBRA_FRAMEWORK_PARAM_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "BodyKwarg",
        "CookieParameter",
        "HeaderParameter",
        "JSONBody",
        "MsgPackBody",
        "MultipartBody",
        "ParameterKwarg",
        "PathParameter",
        "QueryParameter",
        "RawBody",
        "RequestBody",
        "URLEncodedBody",
    }
)

_VERTEBRA_CONFIG_SYMBOL_MODULES: Final[dict[str, str]] = {
    "AllowedHostsConfig": "vertebra.framework.middleware",
    "CACHE_FOREVER": "vertebra.framework.routing.response_cache",
    "CORSConfig": "vertebra.framework.middleware",
    "CompressionConfig": "vertebra.framework.middleware",
    "ProblemDetailsConfig": "vertebra.framework.problem_details",
    "ProblemDetailsException": "vertebra.framework.problem_details",
    "ProblemDetailsPlugin": "vertebra.framework.problem_details",
    "ProxyHeadersConfig": "vertebra.framework.middleware",
    "ResponseCacheConfig": "vertebra.framework.routing.response_cache",
    "default_cache_key_builder": "vertebra.framework.routing.response_cache",
}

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

PARAM_LOCATION_TO_CLASS: Final[dict[str, str]] = {
    "cookie": "CookieParameter",
    "header": "HeaderParameter",
    "path": "PathParameter",
    "query": "QueryParameter",
}

ROUTE_DECORATOR_NAMES: Final[frozenset[str]] = frozenset(
    {"delete", "get", "head", "options", "patch", "post", "put", "route"}
)

BODY_ROUTE_DECORATOR_NAMES: Final[frozenset[str]] = frozenset({"patch", "post", "put"})

NON_BODY_TYPE_NAMES: Final[frozenset[str]] = frozenset(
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

NON_BODY_MARKER_NAMES: Final[frozenset[str]] = frozenset(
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

RESERVED_PARAM_SUGGESTIONS: Final[dict[str, str]] = {
    "body": "Annotate as `body: RawBody` or `body: RequestBody[...]` imported from `vertebra.framework.params`.",
    "cookies": "Read cookies via `request: Request` (`request.cookies`) or `CookieParameter(...)` from `vertebra.framework.params`.",
    "headers": "Read headers via `request: Request` (`request.headers`) or `HeaderParameter(...)` from `vertebra.framework.params`.",
    "query": "Read query parameters via `request: Request` (`request.query_params`) or `QueryParameter(...)` from `vertebra.framework.params`.",
    "request": "Annotate explicitly as `request: Request` imported from `vertebra._vertebra`.",
    "state": "Annotate explicitly as `state: State` imported from `vertebra`.",
}

DICT_ATTRS: Final[frozenset[str]] = frozenset(dir(dict))

KW_DIAGNOSTICS: Final[dict[str, DiagSpec]] = {
    "lifespan": DiagSpec(
        code="VTB203",
        severity="warning",
        message="Litestar `lifespan=` context manager list requires review in Vertebra.",
        suggestion="Migrate lifespan startup/teardown logic to `on_startup=[...]` and `on_shutdown=[...]` hooks.",
    ),
    "logging_config": DiagSpec(
        code="VTB205",
        severity="warning",
        message="Litestar `logging_config=` kwarg requires manual wiring in Vertebra.",
        suggestion="Configure `LoggingConfig` from `vertebra.telemetry.logger` or `[tool.vertebra.logging]`.",
    ),
    "static_files_config": DiagSpec(
        code="VTB204",
        severity="warning",
        message="Litestar `static_files_config=` requires manual migration in Vertebra.",
        suggestion="Serve static assets via Vertebra static mounts or `VitePlugin` (`vertebra.framework.frontend.vite`).",
    ),
}

_UNCONVERTIBLE_MODULE_PREFIXES: Final[tuple[tuple[str, DiagSpec], ...]] = (
    (
        "litestar.handlers.websocket_handlers",
        DiagSpec(
            code="VTB306",
            severity="unconvertible",
            message="Litestar WebSocket handlers (`litestar.handlers.websocket_handlers`) cannot be converted automatically.",
            suggestion="Migrate to Vertebra realtime WebSocket or Channels handlers.",
        ),
    ),
    (
        "litestar.security.jwt",
        DiagSpec(
            code="VTB307",
            severity="unconvertible",
            message="Litestar JWT security (`litestar.security.jwt`) cannot be converted automatically.",
            suggestion="Migrate to `vertebra.framework.security` (`SecurityPlugin` and JWT authentication policies).",
        ),
    ),
    (
        "litestar.background_tasks",
        DiagSpec(
            code="VTB309",
            severity="unconvertible",
            message="Litestar background tasks (`litestar.background_tasks`) cannot be converted automatically.",
            suggestion="Use `vertebra.framework.queues` (`QueuePlugin`, `QueuedBackgroundTask`) or `asyncio.create_task`.",
        ),
    ),
)

_WARNING_MODULE_PREFIXES: Final[tuple[tuple[str, DiagSpec], ...]] = (
    (
        "litestar.contrib.mako",
        DiagSpec(
            code="VTB302",
            severity="warning",
            message="Litestar Mako template engine (`litestar.contrib.mako`) requires manual engine wiring in Vertebra.",
            suggestion="Configure Mako `TemplateLookup` explicitly or migrate templates to Jinja2 / Inertia / HTMX.",
        ),
    ),
    (
        "litestar.contrib.minijinja",
        DiagSpec(
            code="VTB302",
            severity="warning",
            message="Litestar MiniJinja template engine (`litestar.contrib.minijinja`) requires manual engine wiring in Vertebra.",
            suggestion="Configure MiniJinja `Environment` explicitly or migrate templates to Jinja2 / Inertia / HTMX.",
        ),
    ),
    (
        "litestar.status_codes",
        DiagSpec(
            code="VTB209",
            severity="warning",
            message="Litestar `litestar.status_codes` constants require manual migration.",
            suggestion="Replace `litestar.status_codes` constants with `http.HTTPStatus` or integer status codes.",
        ),
    ),
    (
        "litestar.static_files",
        DiagSpec(
            code="VTB204",
            severity="warning",
            message="Litestar static file helpers (`litestar.static_files`) require manual migration.",
            suggestion="Configure static file serving via Vertebra static mounts or `VitePlugin`.",
        ),
    ),
    (
        "litestar.config.static_files",
        DiagSpec(
            code="VTB204",
            severity="warning",
            message="Litestar `StaticFilesConfig` requires manual migration.",
            suggestion="Configure static file serving via Vertebra static mounts or `VitePlugin`.",
        ),
    ),
    (
        "litestar.channels.backends",
        DiagSpec(
            code="VTB211",
            severity="warning",
            message="Litestar channel backends (`MemoryChannelsBackend`/`RedisChannelsBackend`) require manual migration.",
            suggestion="Use `ChannelsBackend.from_url(...)` or `create_channels_backend(...)` from `vertebra.framework.realtime.channels`.",
        ),
    ),
)

_SPECIAL_RESPONSE_SYMBOLS: Final[frozenset[str]] = frozenset({"File", "Redirect", "Stream"})

WEBSOCKET_SYMBOLS: Final[frozenset[str]] = frozenset({"WebsocketListener", "websocket", "websocket_listener"})

_MIDDLEWARE_UNCONVERTIBLE_SYMBOLS: Final[frozenset[str]] = frozenset({"AbstractMiddleware", "DefineMiddleware"})

_JWT_UNCONVERTIBLE_SYMBOLS: Final[frozenset[str]] = frozenset({"JWTAuth", "JWTCookieAuth", "OAuth2PasswordBearerAuth"})

_CHANNEL_BACKEND_SYMBOLS: Final[frozenset[str]] = frozenset({"MemoryChannelsBackend", "RedisChannelsBackend"})

_ALCHEMY_PLUGIN_SYMBOLS: Final[frozenset[str]] = frozenset({"SQLAlchemyInitPlugin", "SQLAlchemyPlugin"})


def is_tracked_source_module(module: str) -> bool:
    if module == "litestar" or module.startswith("litestar."):
        return True
    if module == "advanced_alchemy.extensions.litestar" or module.startswith("advanced_alchemy.extensions.litestar."):
        return True
    root = module.split(".", maxsplit=1)[0]
    return root in _ECOSYSTEM_PACKAGE_MAP


def match_module_diagnostic(module: str) -> DiagSpec | None:
    for prefix, spec in _UNCONVERTIBLE_MODULE_PREFIXES:
        if module == prefix or module.startswith(f"{prefix}."):
            return spec
    for prefix, spec in _WARNING_MODULE_PREFIXES:
        if module == prefix or module.startswith(f"{prefix}."):
            return spec
    return None


def classify_import_symbol(module: str, name: str) -> tuple[ImportRule | None, DiagSpec | None]:
    root = module.split(".", maxsplit=1)[0]
    if root in _ECOSYSTEM_PACKAGE_MAP:
        if module == "litestar_vite.inertia" or module.startswith("litestar_vite.inertia."):
            return ImportRule(module="vertebra.framework.frontend.inertia"), None
        return ImportRule(module=_ECOSYSTEM_PACKAGE_MAP[root]), None

    if module == "advanced_alchemy.extensions.litestar" or module.startswith("advanced_alchemy.extensions.litestar."):
        if name in _ALCHEMY_PLUGIN_SYMBOLS:
            return ImportRule(module="vertebra.extensions.alchemy", target_name="AlchemyPlugin"), None
        return None, None

    if (module == "litestar.testing" or module.startswith("litestar.testing.")) and name in _VERTEBRA_TESTING_SYMBOLS:
        if name == "TestClient":
            return ImportRule(module="vertebra.testing", target_name="SyncTestClient"), None
        return ImportRule(module="vertebra.testing"), None

    if module == "litestar.channels" or module.startswith("litestar.channels."):
        if name == "ChannelsPlugin":
            return ImportRule(module="vertebra.framework.realtime.channels"), None
        if name in _CHANNEL_BACKEND_SYMBOLS or module.startswith("litestar.channels.backends"):
            return None, DiagSpec(
                code="VTB211",
                severity="warning",
                message=f"Litestar channel backend `{name}` requires manual migration.",
                suggestion="Use `ChannelsBackend.from_url(...)` or `create_channels_backend(...)` from `vertebra.framework.realtime.channels`.",
            )

    module_diag = match_module_diagnostic(module)
    if module_diag is not None:
        return None, module_diag

    if name in WEBSOCKET_SYMBOLS:
        return None, DiagSpec(
            code="VTB306",
            severity="unconvertible",
            message=f"Litestar WebSocket symbol `{name}` cannot be converted automatically.",
            suggestion="Migrate to Vertebra realtime WebSocket or Channels handlers.",
        )

    if name in _MIDDLEWARE_UNCONVERTIBLE_SYMBOLS:
        return None, DiagSpec(
            code="VTB305",
            severity="unconvertible",
            message=f"Litestar middleware construct `{name}` cannot be converted automatically.",
            suggestion="Implement Vertebra `MiddlewareProtocol` / `MiddlewareCallable` from `vertebra.framework.middleware`.",
        )

    if name in _JWT_UNCONVERTIBLE_SYMBOLS:
        return None, DiagSpec(
            code="VTB307",
            severity="unconvertible",
            message=f"Litestar security class `{name}` cannot be converted automatically.",
            suggestion="Migrate to `vertebra.framework.security` (`SecurityPlugin` and authentication policies).",
        )

    if name == "UploadFile":
        return None, DiagSpec(
            code="VTB308",
            severity="unconvertible",
            message="Litestar `UploadFile` cannot be converted automatically.",
            suggestion="Use `MultipartBody` or `await request.form()` in Vertebra.",
        )

    if name in ("BackgroundTask", "BackgroundTasks"):
        return None, DiagSpec(
            code="VTB309",
            severity="unconvertible",
            message=f"Litestar `{name}` cannot be converted automatically.",
            suggestion="Use `vertebra.framework.queues` (`QueuePlugin`, `QueuedBackgroundTask`) or `asyncio.create_task`.",
        )

    if name in {"create_static_files_router", "StaticFilesConfig"}:
        return None, DiagSpec(
            code="VTB204",
            severity="warning",
            message=f"Litestar `{name}` requires manual migration.",
            suggestion="Serve static files via Vertebra static mounts or `VitePlugin` (`vertebra.framework.frontend.vite`).",
        )

    if (module == "litestar.dto" or module.startswith("litestar.dto.")) and name in _DTO_CONVERTIBLE_SYMBOLS:
        return ImportRule(module=CONVERTED_IMPORT_SENTINEL), None

    if (module == "litestar.dto" or module.startswith("litestar.dto.")) and name in (
        "AbstractDTO",
        "DTOFieldDefinition",
    ):
        return None, DiagSpec(
            code="VTB301",
            severity="warning",
            message=f"Custom Litestar DTO construct `{name}` requires manual review in Vertebra.",
            suggestion="Replace custom `AbstractDTO` decode/encode logic with `msgspec.Struct` and `RequestBody[...]`.",
        )

    if (module == "litestar.template" or module.startswith("litestar.template.")) and name == "TemplateConfig":
        return ImportRule(module=CONVERTED_IMPORT_SENTINEL), None

    if (module == "litestar.contrib.jinja" or module.startswith("litestar.contrib.jinja.")) and (
        name == "JinjaTemplateEngine"
    ):
        return ImportRule(module=CONVERTED_IMPORT_SENTINEL), None

    if (module == "litestar.response" or module.startswith("litestar.response.")) and name == "Template":
        return ImportRule(module=CONVERTED_IMPORT_SENTINEL), None

    if (module == "litestar.response" or module.startswith("litestar.response.")) and name in _SPECIAL_RESPONSE_SYMBOLS:
        return None, DiagSpec(
            code="VTB210",
            severity="warning",
            message=f"Litestar response class `litestar.response.{name}` requires manual migration.",
            suggestion="Use `Response` from `vertebra._vertebra` or Vertebra's HTMX/Inertia/streaming helpers.",
        )

    return _classify_convertible_litestar_symbol(module, name)


def _classify_convertible_litestar_symbol(module: str, name: str) -> tuple[ImportRule | None, DiagSpec | None]:
    if name in ("TemplateConfig", "Template") and module == "litestar":
        return ImportRule(module=CONVERTED_IMPORT_SENTINEL), None

    if name == "Litestar" and module in ("litestar", "litestar.app"):
        return ImportRule(module="vertebra", target_name="Vertebra"), None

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
        return ImportRule(module="vertebra"), None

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
        return ImportRule(module="vertebra._vertebra"), None

    if name == "Provide" and module in ("litestar.di", "litestar"):
        return ImportRule(module="vertebra", target_name="Provider"), None

    if name in ("Provider", "provide") and module in ("litestar.di", "litestar"):
        return ImportRule(module="vertebra"), None

    if name == "NamedDependency" and module in ("litestar.di", "litestar.params", "litestar"):
        return ImportRule(module="vertebra"), None

    if name == "TypeDependency" and module in ("litestar.di", "litestar.params", "litestar"):
        return ImportRule(module="vertebra.di"), None

    if name in ("Body", "Dependency", "FromCookie", "FromHeader", "FromPath", "FromQuery") and module in (
        "litestar.params",
        "litestar",
    ):
        return ImportRule(module="vertebra"), None

    if name in _VERTEBRA_FRAMEWORK_PARAM_SYMBOLS and module in ("litestar.params", "litestar"):
        return ImportRule(module="vertebra.framework.params"), None

    if name == "ImproperlyConfiguredException" and module in (
        "litestar.exceptions",
        "litestar.exceptions.base_exceptions",
        "litestar",
    ):
        return ImportRule(module="vertebra.typing", target_name="ImproperConfigurationError"), None

    if name in _VERTEBRA_ROOT_EXCEPTION_SYMBOLS and (
        module in ("litestar.exceptions", "litestar") or module.startswith("litestar.exceptions.")
    ):
        return ImportRule(module="vertebra"), None

    if name in _VERTEBRA_FRAMEWORK_EXCEPTION_SYMBOLS and (
        module in ("litestar.exceptions", "litestar") or module.startswith("litestar.exceptions.")
    ):
        return ImportRule(module="vertebra.framework.exceptions"), None

    if name == "ServerSideSessionConfig" and (
        module in ("litestar", "litestar.middleware.session", "litestar.middleware.session.server_side")
    ):
        return ImportRule(module="vertebra.framework.sessions"), DiagSpec(
            code="VTB103",
            severity="info",
            message="`ServerSideSessionConfig` requires registering `SessionPlugin(config)` in Vertebra.",
            suggestion="Import `SessionPlugin` from `vertebra.framework.sessions` and add `SessionPlugin(config)` to `Vertebra(plugins=[...])`.",
        )

    config_target_module = _VERTEBRA_CONFIG_SYMBOL_MODULES.get(name)
    if config_target_module is not None:
        return ImportRule(module=config_target_module), None

    if name == "OpenAPIConfig" and module in ("litestar.openapi", "litestar.openapi.config", "litestar"):
        return ImportRule(module="vertebra.framework.openapi"), None

    if name == "LoggingConfig" and module in ("litestar.logging", "litestar.logging.config", "litestar"):
        return ImportRule(module="vertebra.telemetry.logger"), None

    if name == "LoggingMiddlewareConfig" and module in (
        "litestar.middleware.logging",
        "litestar.middleware",
        "litestar",
    ):
        return ImportRule(module="vertebra.telemetry.logger", target_name="RequestLoggingConfig"), None

    if name in ("MemoryStore", "RedisStore") and (
        module in ("litestar.stores", "litestar.stores.memory", "litestar.stores.redis")
    ):
        return ImportRule(module="vertebra.framework.stores"), None

    return None, DiagSpec(
        code="VTB212",
        severity="warning",
        message=f"Symbol `{name}` imported from `{module}` has no automatic Vertebra mapping and was left unchanged.",
        suggestion="Review the Vertebra migration guide and replace this import manually.",
    )
