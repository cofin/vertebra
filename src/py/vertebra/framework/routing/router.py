"""Routing primitives, Controller class, and Router composition for the native app framework."""

import functools
import inspect
import math
import operator
import re
import types
import typing
import urllib.parse
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Final, Literal, cast
from uuid import UUID

import msgspec

from vertebra.framework.di import (
    Dependency,
    DependencyKey,
    Provider,
    coerce_dependencies,
    inspect_callable_bindings,
)
from vertebra.framework.di.core import unwrap_optional_type
from vertebra.framework.exceptions import (
    ExceptionHandler,
    NoRouteMatchFoundException,
    NotFoundException,
    RouteNameCollisionError,
    ValidationException,
)
from vertebra.framework.params import LayerParameters, ParameterKwarg, coerce_layer_parameters
from vertebra.framework.routing.procedures import Procedure
from vertebra.framework.routing.response_cache import (
    CacheExpiration,
    validate_cache_expiration,
    validate_cache_key_builder,
)
from vertebra.framework.routing.websocket import WebSocket
from vertebra.server.routing.paths import (
    _GLOBAL_PATH_CONVERTERS,
    _PARAM_TYPE_RE,
    PARAM_CONVERTERS,
    PathParamConverter,
    get_path_converter,
    normalize_path,
    register_path_converter,
    unregister_path_converter,
)
from vertebra.server.routing.paths import (
    _coerce_path_converter as _paths_coerce_path_converter,
)
from vertebra.server.routing.paths import (
    make_handler_id as _paths_make_handler_id,
)
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra._vertebra import Request
    from vertebra.framework.middleware.pipeline import MiddlewareCallable, MiddlewareInput
    from vertebra.framework.security.policy import AuthenticationPolicy
    from vertebra.framework.security.websocket import WebSocketSecurityConfig

__all__ = (
    "PARAM_CONVERTERS",
    "WEBSOCKET_METHOD",
    "Controller",
    "DependencyInput",
    "ParamSpec",
    "ParametersInput",
    "PathParamConverter",
    "ResponseSpec",
    "ResponseStatusKey",
    "ResponsesInput",
    "Route",
    "Router",
    "TypeEncodersInput",
    "WebSocketRouteOptions",
    "delete",
    "extract_path_params",
    "get",
    "get_path_converter",
    "handler_id",
    "head",
    "http_query",
    "is_servable_websocket_handler",
    "normalize_path",
    "normalize_prefix",
    "options",
    "patch",
    "post",
    "put",
    "register_path_converter",
    "route",
    "unregister_path_converter",
    "validate_websocket_options",
    "websocket",
)

type DependencyInput = Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None
type ParametersInput = LayerParameters | Sequence[ParameterKwarg] | None
type ResponseStatusKey = int | str
type ResponsesInput = Mapping[int | str, "ResponseSpec"] | None
type TypeEncodersInput = Mapping[Any, Callable[[Any], Any]] | None

WEBSOCKET_METHOD: Final = "WEBSOCKET"
_WS_METHOD_ALIAS: Final = "WS"
_RESERVED_WEBSOCKET_PREFIX: Final = "/__vertebra/ws/"
_VALID_RESPONSE_RANGE_KEYS: Final = frozenset({"1XX", "2XX", "3XX", "4XX", "5XX"})


class ResponseSpec(msgspec.Struct, frozen=True):
    """OpenAPI response specification for an HTTP status code, status range, or default response."""

    data_container: Any = None
    description: str = "Additional response"
    media_type: str | None = None
    examples: tuple[Any, ...] | dict[str, Any] | None = None
    headers: dict[str, Any] | None = None
    generate_examples: bool = False

    def __post_init__(self) -> None:
        """Validate ``media_type`` and normalize ``examples`` and ``headers`` containers."""
        if self.media_type is not None and not self.media_type.strip():
            msg = "ResponseSpec media_type must be a non-empty string when provided"
            raise ValueError(msg)
        raw_examples: Any = self.examples
        if isinstance(raw_examples, Mapping):
            msgspec.structs.force_setattr(self, "examples", dict(raw_examples))
        elif isinstance(raw_examples, Sequence) and not isinstance(raw_examples, (str, bytes, bytearray)):
            msgspec.structs.force_setattr(self, "examples", tuple(raw_examples))
        raw_headers: Any = self.headers
        if isinstance(raw_headers, Mapping):
            msgspec.structs.force_setattr(self, "headers", dict(raw_headers))


class WebSocketRouteOptions(msgspec.Struct, frozen=True, kw_only=True):
    """WebSocket-specific settings carried by a ``WEBSOCKET`` route."""

    subprotocols: tuple[str, ...] = ()
    """Server-ordered subprotocols that ``WebSocket.accept()`` selects from by default."""
    allowed_origins: tuple[str, ...] | None = None
    """Exact ``Origin`` values allowed; ``None`` requires a same-host origin when one is sent."""
    ws_security: "WebSocketSecurityConfig | None" = None
    """Connect-token and origin security enforced before the handler runs."""
    receives: Any = None
    """Type of client messages, used by codegen and AsyncAPI."""
    sends: Any = None
    """Type of server messages, used by codegen and AsyncAPI."""


class ParamSpec(msgspec.Struct, frozen=True):
    """Compiled path template parameter descriptor."""

    name: str
    """Parameter identifier declared in the URL template."""
    param_type: str
    """Normalized converter type tag (for example ``'str'``, ``'int'``, ``'uuid'``, or ``'path'``)."""
    converter: PathParamConverter | None = None
    """Optional bound custom converter for non-built-in parameter types."""


class Route(msgspec.Struct, frozen=True):
    """HTTP route definition binding method, path, handler, dependencies, guards, and layered metadata."""

    method: str
    """Uppercase HTTP verb matched by this route."""
    path: str
    """Normalized URL path template starting with ``'/'``."""
    handler: Callable[..., Any]
    """Python callable invoked when this route matches."""
    segments: tuple[str | ParamSpec, ...] = ()
    """Compiled static and parameterized path segments."""
    sync_to_thread: bool = False
    """Whether to run synchronous handler callables on the worker thread pool."""
    dependencies: dict[DependencyKey, Provider] = msgspec.field(default_factory=dict)
    """Merged dependency providers scoped to this route."""
    guards: tuple[Callable[..., Any], ...] = ()
    """Ordered outer-to-inner guard callables and ``Guard`` instances."""
    middleware: "tuple[MiddlewareCallable, ...]" = ()
    """Ordered outer-to-inner middleware callables wrapping this route."""
    tags: tuple[str, ...] = ()
    """Deduplicated OpenAPI tag labels."""
    status_code: int = 200
    """Default HTTP response status code."""
    preserve_trailing_slash: bool = False
    """Register the supplied trailing slash as part of the exact path."""
    exception_handlers: dict[int | type[Exception], ExceptionHandler] = msgspec.field(default_factory=dict)
    """Merged outer-to-inner exception handler mapping."""
    opt: dict[str, Any] = msgspec.field(default_factory=dict)
    """Merged outer-to-inner arbitrary route metadata dictionary."""
    parameters: LayerParameters = msgspec.field(default_factory=LayerParameters)
    """Merged sequence-only layer ``ParameterKwarg`` definitions."""
    type_encoders: dict[Any, Callable[[Any], Any]] = msgspec.field(default_factory=dict)
    """Merged outer-to-inner custom serializer encoder mapping."""
    name: str | None = None
    """Optional unique route name used for reverse URL resolution and OpenAPI operationId."""
    include_in_schema: bool = True
    """Whether to include this route in generated OpenAPI documentation."""
    auth: "AuthenticationPolicy | None" = None
    """Optional route-level authentication policy stored in ``opt['auth']``."""
    websocket: WebSocketRouteOptions | None = None
    """WebSocket settings; set for every ``WEBSOCKET`` route and only for those."""
    media_type: str | None = None
    """Response ``content-type`` for plain results; ``None`` infers it from the return annotation."""
    responses: dict[int | str, ResponseSpec] = msgspec.field(default_factory=dict)
    """OpenAPI additional response specifications keyed by status code, range, or ``'default'``."""
    cache: CacheExpiration = False
    """Response cache TTL policy (``False``, ``True``, seconds, ``CACHE_FOREVER``, or callable)."""
    cache_key_builder: Callable[[Any], str] | None = None
    """Optional per-route cache key builder overriding ``ResponseCacheConfig.key_builder``."""
    path_converters: dict[str, PathParamConverter] = msgspec.field(default_factory=dict)
    """Merged outer-to-inner custom path parameter converters bound to this route."""

    def __post_init__(self) -> None:
        """Normalize method, path, dependencies, metadata, and compile path segments if not pre-supplied."""
        if self.name is not None and not self.name.strip():
            msg = "Route name must be a non-empty string when provided"
            raise ValueError(msg)
        norm_method = self.method.upper()
        if norm_method == _WS_METHOD_ALIAS:
            norm_method = WEBSOCKET_METHOD
        if norm_method != self.method:
            msgspec.structs.force_setattr(self, "method", norm_method)
        if norm_method == WEBSOCKET_METHOD:
            if self.websocket is None:
                msgspec.structs.force_setattr(self, "websocket", WebSocketRouteOptions())
        elif self.websocket is not None:
            msg = f"WebSocket options require method {WEBSOCKET_METHOD!r}, not {norm_method!r}"
            raise ValueError(msg)
        norm_path = _normalize_path(self.path, preserve_trailing_slash=self.preserve_trailing_slash)
        if norm_path != self.path:
            msgspec.structs.force_setattr(self, "path", norm_path)
        if norm_method == WEBSOCKET_METHOD and norm_path.startswith(_RESERVED_WEBSOCKET_PREFIX):
            msg = f"WebSocket route path {norm_path!r} is under the reserved {_RESERVED_WEBSOCKET_PREFIX!r} prefix"
            raise ValueError(msg)
        raw_converters: Any = self.path_converters
        if raw_converters:
            msgspec.structs.force_setattr(
                self,
                "path_converters",
                {str(k).strip().lower(): v for k, v in raw_converters.items()},
            )
        elif not isinstance(raw_converters, dict):
            msgspec.structs.force_setattr(self, "path_converters", {})
        if not self.segments and norm_path != "/":
            msgspec.structs.force_setattr(
                self,
                "segments",
                _compile_path_template(norm_path, converters=self.path_converters),
            )
        raw_deps: Any = self.dependencies
        if raw_deps:
            msgspec.structs.force_setattr(self, "dependencies", coerce_dependencies(raw_deps))
        elif not isinstance(raw_deps, dict):
            msgspec.structs.force_setattr(self, "dependencies", {})
        raw_exc: Any = self.exception_handlers
        if raw_exc:
            msgspec.structs.force_setattr(self, "exception_handlers", dict(raw_exc))
        elif not isinstance(raw_exc, dict):
            msgspec.structs.force_setattr(self, "exception_handlers", {})
        raw_opt: Any = self.opt
        opt_dict = dict(raw_opt) if raw_opt else {}
        if self.auth is not None:
            if "auth" in opt_dict:
                msg = "Route cannot specify both 'auth' and opt['auth']"
                raise ImproperConfigurationError(msg)
            opt_dict["auth"] = self.auth
        elif "auth" in opt_dict:
            msgspec.structs.force_setattr(self, "auth", opt_dict["auth"])
        msgspec.structs.force_setattr(self, "opt", opt_dict)
        raw_params: Any = self.parameters
        if not isinstance(raw_params, LayerParameters):
            msgspec.structs.force_setattr(self, "parameters", coerce_layer_parameters(raw_params))
        raw_encoders: Any = self.type_encoders
        if raw_encoders:
            msgspec.structs.force_setattr(self, "type_encoders", dict(raw_encoders))
        elif not isinstance(raw_encoders, dict):
            msgspec.structs.force_setattr(self, "type_encoders", {})
        raw_middleware: Any = self.middleware
        if raw_middleware and not isinstance(raw_middleware, tuple):
            msgspec.structs.force_setattr(self, "middleware", tuple(raw_middleware))
        elif not raw_middleware and not isinstance(raw_middleware, tuple):
            msgspec.structs.force_setattr(self, "middleware", ())
        raw_responses: Any = self.responses
        if raw_responses or type(raw_responses) is not dict:
            msgspec.structs.force_setattr(self, "responses", _coerce_responses(raw_responses))
        validate_cache_expiration(self.cache)
        validate_cache_key_builder(self.cache_key_builder)
        if norm_method == WEBSOCKET_METHOD and self.cache is not False:
            msg = "WebSocket routes do not support response caching"
            raise ImproperConfigurationError(msg)

    def with_context(
        self,
        *,
        prefix: str = "",
        handler: Callable[..., Any] | None = None,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        sync_to_thread: bool | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        include_in_schema: bool | None = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration | None = None,
        cache_key_builder: Callable[[Any], str] | None = None,
        path_converters: Mapping[str, PathParamConverter] | None = None,
    ) -> "Route":
        """Return a copy of this Route merging parent prefix, dependencies, guards, middleware, and metadata."""
        normalized_prefix = normalize_prefix(prefix)
        normalized_path = _normalize_path(self.path, preserve_trailing_slash=self.preserve_trailing_slash)
        if normalized_prefix:
            new_path = normalized_prefix if normalized_path == "/" else f"{normalized_prefix}{normalized_path}"
        else:
            new_path = normalized_path

        merged_deps: dict[DependencyKey, Provider] = coerce_dependencies(dependencies)
        merged_deps.update(self.dependencies)
        merged_guards = (*tuple(guards or ()), *self.guards)
        merged_middleware = (*tuple(middleware or ()), *self.middleware)
        merged_tags = tuple(dict.fromkeys((*tags, *self.tags)))
        resolved_sync = self.sync_to_thread or bool(sync_to_thread)
        merged_exc: dict[int | type[Exception], ExceptionHandler] = (
            dict(exception_handlers) if exception_handlers else {}
        )
        merged_exc.update(self.exception_handlers)
        parent_opt = _merge_layer_auth_opt(opt, auth, layer="Route.with_context") if (opt or auth is not None) else None
        merged_opt: dict[str, Any] = {**parent_opt, **self.opt} if parent_opt else dict(self.opt)
        merged_params = self.parameters.over(parameters) if parameters else self.parameters
        merged_encoders: dict[Any, Callable[[Any], Any]] = (
            {**type_encoders, **self.type_encoders} if type_encoders else dict(self.type_encoders)
        )
        resolved_include_in_schema = (
            self.include_in_schema if include_in_schema is None else (self.include_in_schema and include_in_schema)
        )
        resolved_cache = self.cache if cache is None else cache
        resolved_key_builder = self.cache_key_builder if cache_key_builder is None else cache_key_builder
        merged_converters: dict[str, PathParamConverter] = (
            {**{str(k).strip().lower(): v for k, v in path_converters.items()}, **self.path_converters}
            if path_converters
            else dict(self.path_converters)
        )

        return Route(
            method=self.method,
            path=new_path,
            handler=handler if handler is not None else self.handler,
            segments=_compile_path_template(new_path, converters=merged_converters),
            sync_to_thread=resolved_sync,
            dependencies=merged_deps,
            guards=merged_guards,
            middleware=merged_middleware,
            tags=merged_tags,
            status_code=self.status_code,
            preserve_trailing_slash=self.preserve_trailing_slash,
            exception_handlers=merged_exc,
            opt=merged_opt,
            parameters=merged_params,
            type_encoders=merged_encoders,
            name=self.name,
            include_in_schema=resolved_include_in_schema,
            websocket=self.websocket,
            media_type=self.media_type,
            responses=dict(self.responses),
            cache=resolved_cache,
            cache_key_builder=resolved_key_builder,
            path_converters=merged_converters,
        )

    def reverse(self, **path_params: Any) -> str:
        """Format this route's path template with validated and percent-encoded path parameters."""
        expected_names = {seg.name for seg in self.segments if isinstance(seg, ParamSpec)}
        unexpected = set(path_params) - expected_names
        if unexpected:
            route_label = self.name or self.path
            msg = f"Unexpected path parameter(s) {', '.join(sorted(unexpected))} for route {route_label!r}"
            raise NoRouteMatchFoundException(msg)

        parts: list[str] = []
        for seg in self.segments:
            if isinstance(seg, str):
                parts.append(seg)
                continue
            if seg.name not in path_params or path_params[seg.name] is None:
                route_label = self.name or self.path
                msg = f"Missing required path parameter {seg.name!r} for route {route_label!r}"
                raise NoRouteMatchFoundException(msg)
            parts.append(self._format_param(seg, path_params[seg.name], converters=self.path_converters))

        result = f"/{'/'.join(parts)}" if parts else "/"
        if self.preserve_trailing_slash and self.path != "/" and self.path.endswith("/"):
            result = f"{result}/"
        return result

    @classmethod
    def _format_param(
        cls,
        spec: ParamSpec,
        value: Any,
        *,
        converters: Mapping[str, PathParamConverter] | None = None,
    ) -> str:
        """Validate and percent-encode a single path parameter value according to its ParamSpec."""
        param_type = spec.param_type
        custom = spec.converter
        if custom is None and converters is not None:
            custom = converters.get(param_type)
        if custom is None:
            custom = _GLOBAL_PATH_CONVERTERS.get(param_type)
        if custom is not None:
            return cls._format_custom_param(spec, value, custom)
        if param_type in {"int", "i64", "u64"}:
            return cls._format_int_param(spec, value)
        if param_type in {"float", "f64"}:
            return cls._format_float_param(spec, value)
        if param_type == "bool":
            return cls._format_bool_param(spec, value)
        if param_type == "uuid":
            return cls._format_uuid_param(spec, value)
        if param_type in {"str", "string"}:
            return cls._format_str_param(spec, value)
        if param_type == "path":
            return cls._format_path_param(spec, value)
        msg = f"Unsupported path parameter type {param_type!r} for {spec.name!r}"
        raise NoRouteMatchFoundException(msg)

    @classmethod
    def _format_custom_param(cls, spec: ParamSpec, value: Any, converter: PathParamConverter) -> str:
        """Format and validate a custom-typed path parameter value."""
        if converter.formatter is not None:
            try:
                raw_out: Any = converter.formatter(value)
            except (ValueError, TypeError) as exc:
                msg = f"Invalid {spec.param_type} path parameter {spec.name!r}: {value!r}"
                raise NoRouteMatchFoundException(msg) from exc
            raw = raw_out if isinstance(raw_out, str) else str(raw_out)
        else:
            raw = str(value)
        decoded = cls._decode_segment_iteratively(raw)
        if (
            not raw
            or raw in {".", ".."}
            or decoded in {".", ".."}
            or any(ch in raw or ch in decoded for ch in ("/", "\\", "\x00"))
        ):
            msg = f"Invalid {spec.param_type} path parameter {spec.name!r}: {value!r}"
            raise NoRouteMatchFoundException(msg)
        if isinstance(converter.regex, re.Pattern) and converter.regex.fullmatch(raw) is None:
            msg = f"Invalid {spec.param_type} path parameter {spec.name!r}: {value!r}"
            raise NoRouteMatchFoundException(msg)
        return urllib.parse.quote(raw, safe="")

    @staticmethod
    def _format_int_param(spec: ParamSpec, value: Any) -> str:
        """Validate and format an integer path parameter (int, i64, or u64)."""
        param_type = spec.param_type
        if isinstance(value, bool):
            msg = f"Invalid {param_type} path parameter {spec.name!r}: booleans are not valid integers"
            raise NoRouteMatchFoundException(msg)
        if isinstance(value, int):
            int_val = value
        elif isinstance(value, str):
            if not value or value != value.strip() or "_" in value:
                msg = f"Invalid {param_type} path parameter {spec.name!r}: {value!r}"
                raise NoRouteMatchFoundException(msg)
            try:
                int_val = int(value, 10)
            except ValueError as exc:
                msg = f"Invalid {param_type} path parameter {spec.name!r}: {value!r}"
                raise NoRouteMatchFoundException(msg) from exc
        else:
            msg = f"Invalid {param_type} path parameter {spec.name!r}: {value!r}"
            raise NoRouteMatchFoundException(msg)
        if param_type == "u64" and (int_val < 0 or int_val > _U64_MAX):
            msg = f"Invalid u64 path parameter {spec.name!r}: {int_val!r} out of range"
            raise NoRouteMatchFoundException(msg)
        if param_type == "i64" and (int_val < _I64_MIN or int_val > _I64_MAX):
            msg = f"Invalid i64 path parameter {spec.name!r}: {int_val!r} out of range"
            raise NoRouteMatchFoundException(msg)
        return str(int_val)

    @staticmethod
    def _format_float_param(spec: ParamSpec, value: Any) -> str:
        """Validate and format a finite floating-point path parameter (float or f64)."""
        param_type = spec.param_type
        if isinstance(value, bool):
            msg = f"Invalid {param_type} path parameter {spec.name!r}: booleans are not valid floats"
            raise NoRouteMatchFoundException(msg)
        if isinstance(value, (int, float)):
            float_val = float(value)
        elif isinstance(value, str):
            if not value or value != value.strip() or "_" in value:
                msg = f"Invalid {param_type} path parameter {spec.name!r}: {value!r}"
                raise NoRouteMatchFoundException(msg)
            try:
                float_val = float(value)
            except ValueError as exc:
                msg = f"Invalid {param_type} path parameter {spec.name!r}: {value!r}"
                raise NoRouteMatchFoundException(msg) from exc
        else:
            msg = f"Invalid {param_type} path parameter {spec.name!r}: {value!r}"
            raise NoRouteMatchFoundException(msg)
        if not math.isfinite(float_val):
            msg = f"Invalid {param_type} path parameter {spec.name!r}: non-finite float {value!r}"
            raise NoRouteMatchFoundException(msg)
        return str(float_val)

    @staticmethod
    def _format_bool_param(spec: ParamSpec, value: Any) -> str:
        """Validate and format a boolean path parameter."""
        if not isinstance(value, bool):
            msg = f"Invalid bool path parameter {spec.name!r}: {value!r}"
            raise NoRouteMatchFoundException(msg)
        return "true" if value else "false"

    @staticmethod
    def _format_uuid_param(spec: ParamSpec, value: Any) -> str:
        """Validate and format a UUID path parameter."""
        if isinstance(value, UUID):
            return str(value)
        if isinstance(value, str):
            try:
                return str(UUID(value))
            except ValueError as exc:
                msg = f"Invalid uuid path parameter {spec.name!r}: {value!r}"
                raise NoRouteMatchFoundException(msg) from exc
        msg = f"Invalid uuid path parameter {spec.name!r}: {value!r}"
        raise NoRouteMatchFoundException(msg)

    @staticmethod
    def _decode_segment_iteratively(raw: str) -> str:
        """Repeatedly percent-decode a path segment until stable (capped at 4 passes)."""
        current = raw
        for _ in range(4):
            decoded = urllib.parse.unquote(current)
            if decoded == current:
                return current
            current = decoded
        return current

    @classmethod
    def _format_str_param(cls, spec: ParamSpec, value: Any) -> str:
        """Validate and percent-encode a single-segment string path parameter."""
        raw = str(value)
        decoded = cls._decode_segment_iteratively(raw)
        if (
            not raw
            or raw in {".", ".."}
            or decoded in {".", ".."}
            or any(ch in raw or ch in decoded for ch in ("/", "\\", "\x00"))
        ):
            msg = f"Invalid string path parameter {spec.name!r}: {value!r}"
            raise NoRouteMatchFoundException(msg)
        return urllib.parse.quote(raw, safe="")

    @classmethod
    def _format_path_param(cls, spec: ParamSpec, value: Any) -> str:
        """Validate and percent-encode a multi-segment catch-all path parameter."""
        raw = str(value)
        encoded_parts: list[str] = []
        for part in raw.split("/"):
            decoded_part = cls._decode_segment_iteratively(part)
            if (
                not part
                or part in {".", ".."}
                or decoded_part in {".", ".."}
                or "/" in decoded_part
                or any(ch in part or ch in decoded_part for ch in ("\\", "\x00"))
            ):
                msg = f"Invalid path parameter {spec.name!r}: {value!r}"
                raise NoRouteMatchFoundException(msg)
            encoded_parts.append(urllib.parse.quote(part, safe=""))
        return "/".join(encoded_parts)


class Controller:
    """Declarative class grouping route and procedure methods under shared path, dependencies, and guards."""

    path: ClassVar[str] = ""
    dependencies: ClassVar[DependencyInput] = {}
    guards: ClassVar[Sequence[Callable[..., Any]]] = ()
    middleware: "ClassVar[Sequence[MiddlewareCallable]]" = ()
    tags: ClassVar[Sequence[str]] = ()
    sync_to_thread: ClassVar[bool] = False
    exception_handlers: ClassVar[Mapping[int | type[Exception], ExceptionHandler]] = {}
    opt: ClassVar[Mapping[str, Any]] = {}
    parameters: ClassVar[ParametersInput] = ()
    type_encoders: ClassVar[TypeEncodersInput] = {}
    include_in_schema: ClassVar[bool | None] = None
    auth: "ClassVar[AuthenticationPolicy | None]" = None

    @classmethod
    def get_routes(cls, instance: "Controller | None" = None) -> "tuple[Route, ...]":
        """Collect and bind all HTTP Route definitions declared on this Controller."""
        typevar_map = _resolve_controller_typevar_map(cls)
        resolved_instance, ctrl_deps = cls._resolve_binding_mode(instance, typevar_map=typevar_map)
        ctrl_params = coerce_layer_parameters(cls.parameters)
        ctrl_opt = _merge_layer_auth_opt(cls.opt, cls.auth, layer=f"Controller {cls.__qualname__}")
        collected: list[Route] = []
        for base in reversed(cls.__mro__):
            if base is object or base is Controller:
                continue
            for attr_name, raw_val in vars(base).items():
                if attr_name.startswith("_"):
                    continue
                route_defs: Sequence[Route] = getattr(raw_val, "__vertebra_routes__", ())
                if not route_defs:
                    continue
                if resolved_instance is not None:
                    bound_fn: Callable[..., Any] = getattr(resolved_instance, attr_name)
                    if typevar_map:
                        bound_fn = _specialize_bound_callable(raw_val, bound_fn, typevar_map, drop_self=True)
                else:
                    ctrl_key = f"__controller_{cls.__qualname__}__"
                    bound_fn = cls._bind_controller_method(raw_val, cls, ctrl_key, typevar_map=typevar_map)
                collected.extend(
                    route_def.with_context(
                        prefix=cls.path,
                        handler=bound_fn,
                        dependencies=ctrl_deps,
                        guards=cls.guards,
                        middleware=cls.middleware,
                        tags=cls.tags,
                        sync_to_thread=cls.sync_to_thread,
                        exception_handlers=cls.exception_handlers,
                        opt=ctrl_opt,
                        parameters=ctrl_params,
                        type_encoders=cls.type_encoders,
                        include_in_schema=cls.include_in_schema,
                    )
                    for route_def in route_defs
                )
        return tuple(collected)

    @classmethod
    def get_procedures(cls, instance: "Controller | None" = None) -> tuple[Procedure, ...]:
        """Collect and bind all RPC Procedure definitions declared on this Controller."""
        typevar_map = _resolve_controller_typevar_map(cls)
        resolved_instance, ctrl_deps = cls._resolve_binding_mode(instance, typevar_map=typevar_map)
        ctrl_opt = _merge_layer_auth_opt(cls.opt, cls.auth, layer=f"Controller {cls.__qualname__}")
        collected: list[Procedure] = []
        for base in reversed(cls.__mro__):
            if base is object or base is Controller:
                continue
            for attr_name, raw_val in vars(base).items():
                if attr_name.startswith("_") or not isinstance(raw_val, Procedure):
                    continue
                if resolved_instance is not None:
                    bound_fn = raw_val.fn.__get__(resolved_instance, cls)
                    if typevar_map:
                        bound_fn = _specialize_bound_callable(raw_val.fn, bound_fn, typevar_map, drop_self=True)
                else:
                    ctrl_key = f"__controller_{cls.__qualname__}__"
                    bound_fn = cls._bind_controller_method(raw_val.fn, cls, ctrl_key, typevar_map=typevar_map)
                proc = raw_val.with_context(
                    fn=bound_fn,
                    dependencies=ctrl_deps,
                    guards=cls.guards,
                    opt=ctrl_opt,
                )
                if typevar_map and (proc.input_type is None or proc.output_type is None):
                    inferred_in, inferred_out = Procedure._infer_procedure_types(
                        bound_fn,
                        proc.input_type,
                        proc.output_type,
                    )
                    if inferred_in is not proc.input_type or inferred_out is not proc.output_type:
                        proc = Procedure(
                            name=proc.name,
                            kind=proc.kind,
                            fn=proc.fn,
                            input_type=inferred_in,
                            output_type=inferred_out,
                            dependencies=proc.dependencies,
                            guards=proc.guards,
                            opt=proc.opt,
                        )
                collected.append(proc)
        return tuple(collected)

    @classmethod
    def _resolve_binding_mode(
        cls,
        instance: "Controller | None",
        *,
        typevar_map: Mapping[Any, Any] | None = None,
    ) -> "tuple[Controller | None, dict[DependencyKey, Provider]]":
        """Determine whether to bind to a singleton Controller instance or inject the Controller per request."""
        merged_deps = coerce_dependencies(cls.dependencies)
        if instance is not None:
            return instance, merged_deps
        effective_map = _resolve_controller_typevar_map(cls) if typevar_map is None else typevar_map
        if not effective_map or cls.__init__ is object.__init__:
            init_bindings = inspect_callable_bindings(cls)
            if all(b.has_default and b.marker is None for b in init_bindings):
                return cls(), merged_deps
            ctrl_key = f"__controller_{cls.__qualname__}__"
            merged_deps[ctrl_key] = Provider(cls, key=ctrl_key, kind="named", scope="request")
            return None, merged_deps

        init_sig, init_hints, changed = _substitute_callable_signature(
            cls.__init__,
            effective_map,
            skip_receiver=True,
            return_override=cls,
        )
        init_bindings = inspect_callable_bindings(cls, signature=init_sig, hints=init_hints)
        if all(b.has_default and b.marker is None for b in init_bindings):
            return cls(), merged_deps
        ctrl_key = f"__controller_{cls.__qualname__}__"
        if not changed:
            merged_deps[ctrl_key] = Provider(cls, key=ctrl_key, kind="named", scope="request")
            return None, merged_deps

        def _create_controller(*args: Any, **kwargs: Any) -> Controller:
            return cls(*args, **kwargs)

        _create_controller.__name__ = cls.__name__
        _create_controller.__qualname__ = cls.__qualname__
        _create_controller.__module__ = cls.__module__
        _create_controller.__doc__ = cls.__doc__
        _create_controller.__annotations__ = init_hints
        cast("Any", _create_controller).__signature__ = init_sig
        merged_deps[ctrl_key] = Provider(
            _create_controller,
            key=ctrl_key,
            kind="named",
            scope="request",
            return_type=cls,
        )
        return None, merged_deps

    @staticmethod
    def _bind_controller_method(
        raw_fn: Callable[..., Any],
        ctrl_cls: "type[Controller]",
        ctrl_dep_key: str,
        typevar_map: Mapping[Any, Any] | None = None,
    ) -> Callable[..., Any]:
        """Wrap an unbound Controller method so self is resolved via DI per request."""
        ctrl_ann: Any = Annotated[ctrl_cls, Dependency(ctrl_dep_key)]
        if typevar_map:
            new_sig, raw_annotations, changed = _substitute_callable_signature(
                raw_fn,
                typevar_map,
                self_replacement=("_controller_self", ctrl_ann),
            )
        else:
            sig = inspect.signature(raw_fn)
            params = list(sig.parameters.values())
            if params and params[0].name == "self":
                new_self_param = params[0].replace(
                    name="_controller_self",
                    annotation=ctrl_ann,
                )
                new_params = [new_self_param, *params[1:]]
            else:
                new_params = params
            new_sig = sig.replace(parameters=new_params)
            raw_annotations = dict(getattr(raw_fn, "__annotations__", {}) or {})
            raw_annotations.pop("self", None)
            raw_annotations["_controller_self"] = ctrl_ann
            changed = False

        if inspect.iscoroutinefunction(raw_fn):

            @functools.wraps(raw_fn)
            async def _async_bound(_controller_self: Any, *args: Any, **kwargs: Any) -> Any:
                return await raw_fn(_controller_self, *args, **kwargs)

            wrapper: Callable[..., Any] = _async_bound
        else:

            @functools.wraps(raw_fn)
            def _sync_bound(_controller_self: Any, *args: Any, **kwargs: Any) -> Any:
                return raw_fn(_controller_self, *args, **kwargs)

            wrapper = _sync_bound

        if changed and hasattr(wrapper, "__wrapped__"):
            delattr(wrapper, "__wrapped__")
        cast("Any", wrapper).__signature__ = new_sig
        wrapper.__annotations__ = raw_annotations
        return wrapper


class Router:
    """Group route handlers, Controllers, and sub-routers under a shared path, dependencies, and guards."""

    __slots__ = (
        "_path_converters",
        "auth",
        "dependencies",
        "exception_handlers",
        "guards",
        "include_in_schema",
        "middleware",
        "opt",
        "parameters",
        "path",
        "procedures",
        "routes",
        "tags",
        "type_encoders",
    )

    def __init__(
        self,
        path: str = "",
        *,
        route_handlers: Sequence[Any] = (),
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        include_in_schema: bool | None = None,
        auth: "AuthenticationPolicy | None" = None,
        path_converters: Sequence[PathParamConverter] | Mapping[str, PathParamConverter] | None = None,
    ) -> None:
        """Initialize a Router with optional path, route_handlers, dependencies, guards, middleware, and metadata."""
        self.path = normalize_prefix(path)
        self.dependencies: dict[DependencyKey, Provider] = coerce_dependencies(dependencies)
        self.guards: tuple[Callable[..., Any], ...] = tuple(guards) if guards else ()
        self.middleware: tuple[MiddlewareCallable, ...] = tuple(middleware) if middleware else ()
        self.tags: tuple[str, ...] = tuple(tags)
        self.exception_handlers: dict[int | type[Exception], ExceptionHandler] = (
            dict(exception_handlers) if exception_handlers else {}
        )
        self.opt: dict[str, Any] = _merge_layer_auth_opt(opt, auth, layer="Router")
        self.auth: AuthenticationPolicy | None = self.opt.get("auth")
        self.parameters: LayerParameters = coerce_layer_parameters(parameters)
        self.type_encoders: dict[Any, Callable[[Any], Any]] = dict(type_encoders) if type_encoders else {}
        self.include_in_schema: bool | None = include_in_schema
        self._path_converters: dict[str, PathParamConverter] = {}
        if isinstance(path_converters, Mapping):
            for key, conv in path_converters.items():
                raw_conv: Any = conv
                if isinstance(raw_conv, PathParamConverter):
                    self._path_converters[raw_conv.name] = raw_conv
                else:
                    self.register_param_type(str(key), raw_conv)
        elif path_converters is not None:
            for conv in path_converters:
                self.register_param_type(conv)
        self.routes: list[Route] = []
        self.procedures: list[Procedure] = []
        for item in route_handlers:
            self.register(item)

    @property
    def path_converters(self) -> dict[str, PathParamConverter]:
        """Shallow copy of custom path parameter converters registered on this Router."""
        return dict(self._path_converters)

    def register_param_type(
        self,
        name: str | PathParamConverter,
        parser: Callable[[str], Any] | None = None,
        *,
        regex: str | re.Pattern[str] | None = None,
        formatter: Callable[[Any], str] | None = None,
        openapi_schema: Mapping[str, Any] | None = None,
        on_error: Literal["not_found", "validation_error"] = "not_found",
    ) -> PathParamConverter:
        """Register a custom path parameter converter scoped to this Router."""
        converter = _coerce_path_converter(
            name,
            parser,
            regex=regex,
            formatter=formatter,
            openapi_schema=openapi_schema,
            on_error=on_error,
        )
        self._path_converters[converter.name] = converter
        return converter

    def add_route(self, target_route: Route) -> None:
        """Validate custom converters, bind Router layers, and append a Route to this Router."""
        self.routes.append(self._bind_route(target_route))

    def register(self, target: Any) -> Any:
        """Register a Route, decorated handler, Controller (class or instance), Procedure, or nested Router."""
        if isinstance(target, Route):
            self.routes.append(self._bind_route(target))
            return target

        if isinstance(target, Router):
            for route_def in target.routes:
                self.routes.append(self._bind_route(route_def))
            for proc in target.procedures:
                self.procedures.append(self._bind_procedure(proc))
            return target

        if isinstance(target, Procedure):
            self.procedures.append(self._bind_procedure(target))
            return target

        if isinstance(target, Controller):
            ctrl_cls = type(target)
            for route_def in ctrl_cls.get_routes(target):
                self.routes.append(self._bind_route(route_def))
            for proc in ctrl_cls.get_procedures(target):
                self.procedures.append(self._bind_procedure(proc))
            return target

        if isinstance(target, type) and issubclass(target, Controller):
            ctrl_type: type[Controller] = target
            for route_def in ctrl_type.get_routes(None):
                self.routes.append(self._bind_route(route_def))
            for proc in ctrl_type.get_procedures(None):
                self.procedures.append(self._bind_procedure(proc))
            return target

        routes: Sequence[Route] = getattr(target, "__vertebra_routes__", ())
        for route_def in routes:
            self.routes.append(self._bind_route(route_def))
        return target

    def query(
        self,
        path: str = "/",
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        responses: ResponsesInput = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        cache: CacheExpiration = False,
        cache_key_builder: Callable[[Any], str] | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register an HTTP QUERY handler directly on this Router and return the handler unchanged."""
        if name is not None and not name.strip():
            msg = "Route name must be a non-empty string when provided"
            raise ValueError(msg)
        validate_cache_expiration(cache)
        validate_cache_key_builder(cache_key_builder)
        normalized_path = _normalize_path(path)
        segments = _compile_path_template(normalized_path)
        coerced_deps = coerce_dependencies(dependencies)
        coerced_exc: dict[int | type[Exception], ExceptionHandler] = (
            dict(exception_handlers) if exception_handlers else {}
        )
        coerced_opt = _merge_layer_auth_opt(opt, auth, layer="Router.query")
        coerced_params = coerce_layer_parameters(parameters)
        coerced_encoders = dict(type_encoders) if type_encoders else {}
        coerced_responses = _coerce_responses(responses)
        resolved_media_type: str | None = getattr(media_type, "value", media_type)

        def decorator(handler: Callable[..., Any]) -> Callable[..., Any]:
            bound_route = self._bind_route(
                Route(
                    method="QUERY",
                    path=normalized_path,
                    handler=handler,
                    segments=segments,
                    sync_to_thread=sync_to_thread,
                    dependencies=dict(coerced_deps),
                    guards=tuple(guards) if guards else (),
                    middleware=tuple(middleware) if middleware else (),
                    tags=tuple(tags),
                    status_code=status_code,
                    media_type=resolved_media_type,
                    responses=dict(coerced_responses),
                    exception_handlers=dict(coerced_exc),
                    opt=dict(coerced_opt),
                    parameters=coerced_params,
                    type_encoders=dict(coerced_encoders),
                    name=name,
                    include_in_schema=include_in_schema,
                    cache=cache,
                    cache_key_builder=cache_key_builder,
                )
            )
            self.routes.append(bound_route)
            return handler

        return decorator

    def _bind_route(self, target_route: "Route") -> "Route":
        """Layer this Router's path, dependencies, guards, tags, and metadata around ``target_route``."""
        bound = target_route.with_context(
            prefix=self.path,
            dependencies=self.dependencies,
            guards=self.guards,
            middleware=self.middleware,
            tags=self.tags,
            exception_handlers=self.exception_handlers,
            opt=self.opt,
            parameters=self.parameters,
            type_encoders=self.type_encoders,
            include_in_schema=self.include_in_schema,
            path_converters=self._path_converters,
        )
        return _bind_route_path_converters(bound, converters=self._path_converters)

    def _bind_procedure(self, proc: Procedure) -> Procedure:
        """Layer this Router's dependencies, guards, and metadata around ``proc``."""
        return proc.with_context(
            dependencies=self.dependencies,
            guards=self.guards,
            opt=self.opt,
        )


def route(
    path: str = "/",
    *,
    http_method: str | Sequence[str],
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method for one or more HTTP methods."""
    methods = (http_method,) if isinstance(http_method, str) else tuple(http_method)
    if not methods:
        msg = "route() requires at least one HTTP method"
        raise ValueError(msg)
    if name is not None:
        if not name.strip():
            msg = "Route name must be a non-empty string when provided"
            raise ValueError(msg)
        if len(methods) > 1:
            msg = f"Route name {name!r} cannot be assigned to multiple HTTP methods {list(methods)!r}"
            raise RouteNameCollisionError(msg)
    validate_cache_expiration(cache)
    validate_cache_key_builder(cache_key_builder)
    normalized_path = _normalize_path(path)
    segments = _compile_path_template(normalized_path)
    coerced_deps = coerce_dependencies(dependencies)
    coerced_exc: dict[int | type[Exception], ExceptionHandler] = dict(exception_handlers) if exception_handlers else {}
    coerced_opt = _merge_layer_auth_opt(opt, auth, layer="route")
    coerced_params = coerce_layer_parameters(parameters)
    coerced_encoders = dict(type_encoders) if type_encoders else {}
    coerced_responses = _coerce_responses(responses)
    resolved_media_type: str | None = getattr(media_type, "value", media_type)

    def decorator(handler: Callable[..., Any]) -> Callable[..., Any]:
        _attach_routes(
            handler,
            [
                Route(
                    method=method,
                    path=normalized_path,
                    handler=handler,
                    segments=segments,
                    sync_to_thread=sync_to_thread,
                    dependencies=dict(coerced_deps),
                    guards=tuple(guards) if guards else (),
                    middleware=tuple(middleware) if middleware else (),
                    tags=tuple(tags),
                    status_code=status_code,
                    media_type=resolved_media_type,
                    responses=dict(coerced_responses),
                    exception_handlers=dict(coerced_exc),
                    opt=dict(coerced_opt),
                    parameters=coerced_params,
                    type_encoders=dict(coerced_encoders),
                    name=name,
                    include_in_schema=include_in_schema,
                    cache=cache,
                    cache_key_builder=cache_key_builder,
                )
                for method in methods
            ],
        )
        if sync_to_thread:
            cast("Any", handler).__vertebra_sync_to_thread__ = True
        return handler

    return decorator


def get(
    path: str = "/",
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method as an HTTP GET route."""
    return _route(
        "GET",
        path,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def post(
    path: str = "/",
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method as an HTTP POST route."""
    return _route(
        "POST",
        path,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def put(
    path: str = "/",
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method as an HTTP PUT route."""
    return _route(
        "PUT",
        path,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def delete(
    path: str = "/",
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method as an HTTP DELETE route."""
    return _route(
        "DELETE",
        path,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def patch(
    path: str = "/",
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method as an HTTP PATCH route."""
    return _route(
        "PATCH",
        path,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def head(
    path: str = "/",
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method as an HTTP HEAD route."""
    return _route(
        "HEAD",
        path,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def options(
    path: str = "/",
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method as an HTTP OPTIONS route."""
    return _route(
        "OPTIONS",
        path,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def http_query(
    path: str = "/",
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorate a function or Controller method as an HTTP QUERY route."""
    return _route(
        "QUERY",
        path,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def websocket(
    path: str,
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    tags: Sequence[str] = (),
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    subprotocols: Sequence[str] = (),
    allowed_origins: Sequence[str] | None = None,
    ws_security: "WebSocketSecurityConfig | None" = None,
    receives: Any = None,
    sends: Any = None,
) -> Callable[[Callable[..., Awaitable[None]]], Callable[..., Awaitable[None]]]:
    """Decorate an async function or Controller method as a WebSocket route.

    The handler must be a coroutine function with a parameter annotated as
    `WebSocket`. Path parameters, dependencies, and guards work as on HTTP routes.

    Args:
        path: URL path template.
        name: Unique route name for reverse URL resolution.
        include_in_schema: Whether codegen and AsyncAPI list the route.
        dependencies: Route-scoped dependency providers.
        guards: Guards run before the handler.
        tags: Documentation tags.
        opt: Arbitrary route metadata.
        parameters: Layer parameter declarations.
        type_encoders: Custom JSON encoders used by `WebSocket.send_json`.
        auth: Route authentication policy.
        subprotocols: Server-ordered subprotocols that `WebSocket.accept()` selects from.
        allowed_origins: Exact `Origin` values allowed instead of the same-host check.
        ws_security: Connect-token and origin security checked before the handler runs.
        receives: Type of client messages, for codegen and AsyncAPI.
        sends: Type of server messages, for codegen and AsyncAPI.

    Returns:
        Decorator that attaches the route to the handler.

    Raises:
        ValueError: `path` is under the reserved `/__vertebra/ws/` prefix.
        ImproperConfigurationError: `ws_security` sets an unsupported field or lacks a token store.
    """
    build = _websocket_route_builder(
        path,
        name=name,
        include_in_schema=include_in_schema,
        dependencies=dependencies,
        guards=guards,
        tags=tags,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        subprotocols=subprotocols,
        allowed_origins=allowed_origins,
        ws_security=ws_security,
        receives=receives,
        sends=sends,
    )

    def decorator(handler: Callable[..., Awaitable[None]]) -> Callable[..., Awaitable[None]]:
        _attach_routes(handler, [build(handler)])
        return handler

    return decorator


def is_servable_websocket_handler(handler: Callable[..., Any]) -> bool:
    """Return whether a native WebSocket route can serve ``handler``.

    A servable handler is a coroutine function, possibly wrapped in ``functools.partial``
    or bound to an instance, with a parameter annotated as Vertebra's ``WebSocket``
    (``WebSocket | None`` included). Other ``WEBSOCKET`` routes stay declarations for
    codegen and AsyncAPI.

    Args:
        handler: Route handler callable.

    Returns:
        True when the handler declares a ``WebSocket`` parameter and is async.
    """
    if not inspect.iscoroutinefunction(handler):
        return False
    try:
        signature = inspect.signature(handler, eval_str=True)
    except (NameError, SyntaxError, TypeError, ValueError):
        return False
    return any(unwrap_optional_type(param.annotation) is WebSocket for param in signature.parameters.values())


def validate_websocket_options(options: WebSocketRouteOptions) -> None:
    """Reject WebSocket route settings that native routes cannot honour.

    Args:
        options: Route WebSocket options.

    Raises:
        ImproperConfigurationError: ``ws_security`` sets ``refresh_interval`` or
            ``snapshot_refresher``, or has no ``connect_token_store``.
    """
    security = options.ws_security
    if security is None:
        return
    for field in ("refresh_interval", "snapshot_refresher"):
        if getattr(security, field) is not None:
            msg = f"WebSocket routes do not support ws_security.{field}"
            raise ImproperConfigurationError(msg)
    if security.connect_token_store is None:
        msg = "WebSocket route ws_security requires a connect_token_store"
        raise ImproperConfigurationError(msg)


def handler_id(method: str, path: str) -> int:
    """Compute the stable uint64 handler ID for a method+path pair.

    Uses FNV-1a matching the Rust implementation in route_table.rs.

    Args:
        method: HTTP method, e.g. "GET". Case-insensitive.
        path: URL path. Will be normalized to start with '/'.

    Returns:
        Stable uint64 integer.
    """
    return _make_handler_id(method, _normalize_path(path))


def extract_path_params(
    template: str,
    path: str,
    *,
    converters: Mapping[str, PathParamConverter] | None = None,
) -> dict[str, Any]:
    """Extract and coerce params from a path based on a typed template."""
    segments = _compile_path_template(_normalize_path(template), converters=converters, validate_converters=True)
    return _extract_params_from_segments(segments, _normalize_path(path), converters=converters)


def normalize_prefix(prefix: str) -> str:
    """Normalize a router prefix to start with '/' and omit trailing '/'."""
    if not prefix:
        return ""
    prefix = prefix.strip()
    if prefix == "/":
        return ""
    if not prefix.startswith("/"):
        prefix = f"/{prefix}"
    return prefix.rstrip("/")


_SUPPORTED_PARAM_TYPES = {"str", "string", "int", "i64", "u64", "float", "f64", "bool", "uuid", "path"}
_I64_MIN = -(2**63)
_I64_MAX = 2**63 - 1
_U64_MAX = 2**64 - 1
_normalize_path = normalize_path
_coerce_path_converter = _paths_coerce_path_converter


def _make_handler_id(method: str, path: str, name: str | None = None) -> int:
    return _paths_make_handler_id(method, path, name)


class _PathParamConversionError(ValueError):
    """Internal ValueError carrying converter error-mapping policy ('not_found' vs 'validation_error')."""

    def __init__(
        self,
        message: str,
        *,
        on_error: Literal["not_found", "validation_error"] = "not_found",
    ) -> None:
        super().__init__(message)
        self.on_error = on_error


def _validate_response_key(key: Any) -> str:
    """Validate an OpenAPI response status key and return its canonical wire string."""
    if isinstance(key, bool):
        msg = f"Invalid response status key {key!r}: booleans are not valid HTTP status codes"
        raise ValueError(msg)
    if isinstance(key, int):
        if 100 <= key <= 599:
            return str(key)
        msg = f"Invalid response status code {key!r}: expected an integer in 100..599"
        raise ValueError(msg)
    if isinstance(key, str):
        if key == "default" or key in _VALID_RESPONSE_RANGE_KEYS:
            return key
        if len(key) == 3 and key.isascii() and key.isdigit() and 100 <= int(key) <= 599:
            return key
        msg = f"Invalid response status key {key!r}: expected '100'..'599', '1XX'..'5XX', or 'default'"
        raise ValueError(msg)
    msg = f"Response status key must be int or str, got {type(key).__name__}"
    raise TypeError(msg)


def _coerce_responses(responses: ResponsesInput) -> dict[int | str, ResponseSpec]:
    """Validate and copy a mapping of status codes, ranges, or ``'default'`` to ResponseSpec."""
    raw_responses: Any = responses
    if raw_responses is None:
        return {}
    if not isinstance(raw_responses, Mapping):
        msg = f"responses must be a Mapping or None, got {type(raw_responses).__name__}"
        raise TypeError(msg)
    if not raw_responses:
        return {}
    coerced: dict[int | str, ResponseSpec] = {}
    seen_wire_keys: set[str] = set()
    for key, value in raw_responses.items():
        wire_key = _validate_response_key(key)
        if wire_key in seen_wire_keys:
            msg = f"Duplicate equivalent response status key {key!r} (wire key {wire_key!r})"
            raise ValueError(msg)
        raw_value: Any = value
        if not isinstance(raw_value, ResponseSpec):
            msg = f"Response entry for {key!r} must be a ResponseSpec instance, got {type(raw_value).__name__}"
            raise TypeError(msg)
        seen_wire_keys.add(wire_key)
        coerced[key] = raw_value
    return coerced


def _merge_layer_auth_opt(
    opt: Mapping[str, Any] | None,
    auth: Any,
    *,
    layer: str,
) -> dict[str, Any]:
    """Merge a layer's ``auth`` policy into ``opt['auth']``, rejecting dual declarations on the same layer."""
    merged = dict(opt) if opt else {}
    if auth is not None:
        if "auth" in merged:
            msg = f"{layer} cannot specify both 'auth' and opt['auth']"
            raise ImproperConfigurationError(msg)
        merged["auth"] = auth
    return merged


def _route(
    method: str,
    path: str,
    *,
    name: str | None = None,
    include_in_schema: bool = True,
    sync_to_thread: bool = False,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    middleware: "MiddlewareInput" = None,
    tags: Sequence[str] = (),
    status_code: int = 200,
    media_type: str | None = None,
    responses: ResponsesInput = None,
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
    cache: CacheExpiration = False,
    cache_key_builder: Callable[[Any], str] | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Construct a route decorator attaching Route metadata to the target callable."""
    return route(
        path,
        http_method=method,
        name=name,
        include_in_schema=include_in_schema,
        sync_to_thread=sync_to_thread,
        dependencies=dependencies,
        guards=guards,
        middleware=middleware,
        tags=tags,
        status_code=status_code,
        media_type=media_type,
        responses=responses,
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
        cache=cache,
        cache_key_builder=cache_key_builder,
    )


def _websocket_route_builder(
    path: str,
    *,
    name: str | None,
    include_in_schema: bool,
    dependencies: DependencyInput,
    guards: Sequence[Callable[..., Any]] | None,
    tags: Sequence[str],
    opt: Mapping[str, Any] | None,
    parameters: ParametersInput,
    type_encoders: TypeEncodersInput,
    auth: "AuthenticationPolicy | None",
    subprotocols: Sequence[str],
    allowed_origins: Sequence[str] | None,
    ws_security: "WebSocketSecurityConfig | None",
    receives: Any,
    sends: Any,
) -> "Callable[[Callable[..., Awaitable[None]]], Route]":
    """Validate WebSocket route settings and return a factory building the route for a handler."""
    options = WebSocketRouteOptions(
        subprotocols=tuple(subprotocols),
        allowed_origins=tuple(allowed_origins) if allowed_origins is not None else None,
        ws_security=ws_security,
        receives=receives,
        sends=sends,
    )
    normalized_path = _normalize_path(path)
    validate_websocket_options(options)
    coerced_deps = coerce_dependencies(dependencies)
    coerced_opt = _merge_layer_auth_opt(opt, auth, layer="websocket")
    coerced_params = coerce_layer_parameters(parameters)
    coerced_encoders = dict(type_encoders) if type_encoders else {}

    def build(handler: Callable[..., Awaitable[None]]) -> "Route":
        if not is_servable_websocket_handler(handler):
            label = getattr(handler, "__qualname__", repr(handler))
            msg = f"WebSocket handler {label} must be an async function with a parameter annotated as WebSocket"
            raise TypeError(msg)
        return Route(
            method=WEBSOCKET_METHOD,
            path=normalized_path,
            handler=handler,
            dependencies=dict(coerced_deps),
            guards=tuple(guards) if guards else (),
            tags=tuple(tags),
            opt=dict(coerced_opt),
            parameters=coerced_params,
            type_encoders=dict(coerced_encoders),
            name=name,
            include_in_schema=include_in_schema,
            websocket=options,
        )

    return build


def _split_path(path: str) -> list[str]:
    """Split a URL path into non-empty path segments."""
    if not path or path == "/":
        return []
    return [segment for segment in path.strip("/").split("/") if segment]


def _bind_route_path_converters(
    target_route: Route,
    *,
    converters: Mapping[str, PathParamConverter] | None = None,
) -> Route:
    """Validate all route path converter tags against merged registries and bind them onto ``ParamSpec`` items."""
    merged: dict[str, PathParamConverter] = (
        {**{str(k).strip().lower(): v for k, v in converters.items()}, **target_route.path_converters}
        if converters
        else dict(target_route.path_converters)
    )
    compiled_segments = _compile_path_template(
        target_route.path,
        converters=merged,
        validate_converters=True,
    )
    if compiled_segments == target_route.segments and merged == target_route.path_converters:
        return target_route
    return msgspec.structs.replace(
        target_route,
        segments=compiled_segments,
        path_converters=merged,
    )


def _compile_path_template(
    path: str,
    *,
    converters: Mapping[str, PathParamConverter] | None = None,
    validate_converters: bool = False,
) -> tuple[str | ParamSpec, ...]:
    """Compile a URL path template into static segments and ParamSpec items."""
    template_segments = _split_path(path)
    compiled: list[str | ParamSpec] = []

    for index, segment in enumerate(template_segments):
        param = _parse_param_segment(segment)
        if param is None:
            compiled.append(segment)
            continue

        name, param_type = param
        param_type = param_type.lower()
        if param_type == "path" and index != len(template_segments) - 1:
            msg = "path parameters must be the final segment"
            raise ValueError(msg)
        resolved_converter = converters.get(param_type) if converters is not None else None
        if resolved_converter is None:
            resolved_converter = _GLOBAL_PATH_CONVERTERS.get(param_type)
        if validate_converters and resolved_converter is None and param_type not in _SUPPORTED_PARAM_TYPES:
            msg = f"unsupported param type: {param_type}"
            raise ValueError(msg)
        compiled.append(ParamSpec(name=name, param_type=param_type, converter=resolved_converter))

    return tuple(compiled)


def _parse_param_segment(segment: str) -> tuple[str, str] | None:
    """Parse a '{name:type}' segment into (name, param_type) or None if static."""
    if not (segment.startswith("{") and segment.endswith("}")):
        return None

    inner = segment[1:-1].strip()
    if not inner:
        msg = "empty parameter segment"
        raise ValueError(msg)
    if "{" in inner or "}" in inner:
        msg = f"nested braces are not allowed in parameter segment {segment!r}"
        raise ValueError(msg)

    if ":" in inner:
        name, param_type = inner.split(":", 1)
        name = name.strip()
        param_type = param_type.strip()
        if not param_type or _PARAM_TYPE_RE.fullmatch(param_type) is None:
            msg = f"invalid param type: {param_type!r}"
            raise ValueError(msg)
    else:
        name, param_type = inner, "str"

    if not name:
        msg = "empty parameter name"
        raise ValueError(msg)

    return name, param_type


def _extract_params_from_segments(
    segments: tuple[str | ParamSpec, ...],
    path: str,
    *,
    converters: Mapping[str, PathParamConverter] | None = None,
) -> dict[str, Any]:
    """Extract and coerce typed path parameters from compiled path segments."""
    path_segments = _split_path(path)
    params: dict[str, Any] = {}
    seg_index = 0

    for segment in segments:
        if isinstance(segment, str):
            if seg_index >= len(path_segments) or path_segments[seg_index] != segment:
                msg = "path does not match template"
                raise ValueError(msg)
            seg_index += 1
            continue

        if segment.param_type == "path":
            remainder = "/".join(path_segments[seg_index:])
            if remainder == "" and seg_index < len(path_segments):
                msg = "path does not match template"
                raise ValueError(msg)
            params[segment.name] = remainder
            return params

        if seg_index >= len(path_segments):
            msg = "path does not match template"
            raise ValueError(msg)

        params[segment.name] = _coerce_param(
            segment.param_type,
            path_segments[seg_index],
            converter=segment.converter,
            converters=converters,
        )
        seg_index += 1

    if seg_index != len(path_segments):
        msg = "path does not match template"
        raise ValueError(msg)

    return params


def _path_remainder(value: str) -> str:
    """Return a router-matched catch-all value in the form `_extract_params_from_segments` gives."""
    if "//" in value or value.startswith("/") or value.endswith("/"):
        return "/".join(part for part in value.split("/") if part)
    return value


def _invoke_custom_converter(converter: PathParamConverter, raw: str) -> Any:
    """Validate optional regex via ``fullmatch`` and invoke ``converter.parser``."""
    if isinstance(converter.regex, re.Pattern) and converter.regex.fullmatch(raw) is None:
        msg = f"Invalid path parameter for {converter.name!r}: {raw!r}"
        raise _PathParamConversionError(msg, on_error=converter.on_error)
    try:
        return converter.parser(raw)
    except ValueError as exc:
        msg = str(exc) or f"Invalid path parameter for {converter.name!r}: {raw!r}"
        raise _PathParamConversionError(msg, on_error=converter.on_error) from exc


def _param_converter(
    param_type: str,
    *,
    converter: PathParamConverter | None = None,
    converters: Mapping[str, PathParamConverter] | None = None,
) -> Callable[[str], Any] | None:
    """Return the converter ``_coerce_param`` applies for ``param_type``, or ``None`` for text."""
    norm_type = param_type.lower()
    resolved = converter
    if resolved is None and converters is not None:
        resolved = converters.get(norm_type)
    if resolved is None:
        resolved = _GLOBAL_PATH_CONVERTERS.get(norm_type)
    if resolved is not None:
        return functools.partial(_invoke_custom_converter, resolved)
    if norm_type in {"str", "string"}:
        return None
    if norm_type == "path":
        return _path_remainder
    if norm_type in {"int", "i64", "u64"}:
        return int
    if norm_type in {"float", "f64"}:
        return float
    if norm_type == "bool":
        return _parse_bool
    if norm_type == "uuid":
        return UUID
    msg = f"unsupported param type: {norm_type}"
    raise ValueError(msg)


def _compile_path_extractor(
    segments: tuple[str | ParamSpec, ...],
    *,
    converters: Mapping[str, PathParamConverter] | None = None,
) -> "Callable[[Request], dict[str, Any]]":
    """Return a per-request path parameter extractor for one compiled route template.

    A request from the native router carries its matched values on `Request.path_params`; the
    extractor converts those without splitting the path. Requests that lack any of the
    template's names, such as synthetic or ASGI-built requests, are parsed from `path` with
    `_extract_params_from_segments`. Both give the same values and raise `NotFoundException`
    (or `ValidationException` with status 422 when configured) when a segment fails path
    converter coercion.
    """
    specs = tuple(
        (segment.name, _param_converter(segment.param_type, converter=segment.converter, converters=converters))
        for segment in segments
        if isinstance(segment, ParamSpec)
    )
    all_plain_str = all(convert is None for _, convert in specs)
    if all_plain_str and len(specs) == 1:
        name0 = specs[0][0]

        def extract_single_str(request: "Request") -> dict[str, Any]:
            matched = request.path_params
            if matched and name0 in matched:
                return matched
            try:
                return _extract_params_from_segments(segments, request.path, converters=converters)
            except ValueError as exc:
                raise NotFoundException(detail="Not Found") from exc

        return extract_single_str

    if all_plain_str and len(specs) > 1:
        names = tuple(name for name, _ in specs)
        spec_count = len(names)

        def extract_multi_str(request: "Request") -> dict[str, Any]:
            matched = request.path_params
            if matched and len(matched) >= spec_count:
                for name in names:
                    if name not in matched:
                        break
                else:
                    return matched
            try:
                return _extract_params_from_segments(segments, request.path, converters=converters)
            except ValueError as exc:
                raise NotFoundException(detail="Not Found") from exc

        return extract_multi_str

    def extract(request: "Request") -> dict[str, Any]:
        matched = request.path_params
        if matched:
            params: dict[str, Any] = {}
            for name, convert in specs:
                raw = matched.get(name)
                if raw is None:
                    break
                if convert is None:
                    params[name] = raw
                else:
                    try:
                        params[name] = convert(raw)
                    except _PathParamConversionError as exc:
                        if exc.on_error == "validation_error":
                            raise ValidationException(detail=str(exc), status_code=422) from exc
                        raise NotFoundException(detail="Not Found") from exc
                    except ValueError as exc:
                        raise NotFoundException(detail="Not Found") from exc
            else:
                return params
        try:
            return _extract_params_from_segments(segments, request.path, converters=converters)
        except _PathParamConversionError as exc:
            if exc.on_error == "validation_error":
                raise ValidationException(detail=str(exc), status_code=422) from exc
            raise NotFoundException(detail="Not Found") from exc
        except ValueError as exc:
            raise NotFoundException(detail="Not Found") from exc

    return extract


def _coerce_param(
    param_type: str,
    value: str,
    *,
    converter: PathParamConverter | None = None,
    converters: Mapping[str, PathParamConverter] | None = None,
) -> Any:
    """Coerce a raw string path segment into the declared param_type."""
    norm_type = param_type.lower()
    resolved = converter
    if resolved is None and converters is not None:
        resolved = converters.get(norm_type)
    if resolved is None:
        resolved = _GLOBAL_PATH_CONVERTERS.get(norm_type)
    if resolved is not None:
        return _invoke_custom_converter(resolved, value)
    if norm_type in {"str", "string", "path"}:
        return value
    if norm_type in {"int", "i64", "u64"}:
        return int(value)
    if norm_type in {"float", "f64"}:
        return float(value)
    if norm_type == "bool":
        return _parse_bool(value)
    if norm_type == "uuid":
        return UUID(value)
    msg = f"unsupported param type: {norm_type}"
    raise ValueError(msg)


def _parse_bool(value: str) -> bool:
    """Parse a boolean path or query parameter value."""
    value = value.strip().lower()
    if value in {"true", "1", "yes", "y", "t"}:
        return True
    if value in {"false", "0", "no", "n", "f"}:
        return False
    msg = "invalid boolean value"
    raise ValueError(msg)


def _attach_routes(handler: Callable[..., Any], routes: Sequence[Route]) -> None:
    """Attach ``routes`` to ``handler``, replacing any it already declares for the same method and path.

    Each decoration declares the handler's route afresh, so applying the same decorator again, as an
    app factory does on every call, keeps one route instead of a duplicate.
    """
    declared = {(route.method, route.path) for route in routes}
    kept = [
        route for route in getattr(handler, "__vertebra_routes__", ()) if (route.method, route.path) not in declared
    ]
    cast("Any", handler).__vertebra_routes__ = [*kept, *routes]


def _resolve_controller_typevar_map(cls: "type[Controller]") -> dict[typing.TypeVar, Any]:
    """Resolve ``__orig_bases__`` ``TypeVar`` bindings recursively across generic ``Controller`` bases."""
    resolved: dict[typing.TypeVar, Any] = {}

    def _walk(current: type[Any], current_map: Mapping[Any, Any]) -> None:
        if current is Controller or current is object:
            return
        own_orig_bases: tuple[Any, ...] = current.__dict__.get("__orig_bases__", ())
        if not own_orig_bases:
            for base in current.__bases__:
                _walk(base, {})
            return
        for orig_base in own_orig_bases:
            origin = typing.get_origin(orig_base)
            if origin is typing.Generic:
                continue
            if origin is None:
                if isinstance(orig_base, type):
                    _walk(orig_base, {})
                continue
            type_params: tuple[Any, ...] = getattr(origin, "__parameters__", ())
            type_args = typing.get_args(orig_base)
            child_map: dict[Any, Any] = {}
            for param, arg in zip(type_params, type_args, strict=False):
                resolved_arg = _substitute_controller_type_params(arg, current_map)
                child_map[param] = resolved_arg
                if resolved_arg is not param and isinstance(param, typing.TypeVar):
                    resolved.setdefault(param, resolved_arg)
            _walk(origin, child_map)

    _walk(cls, {})
    return resolved


def _substitute_controller_type_params(annotation: Any, mapping: Mapping[Any, Any]) -> Any:
    """Substitute bound ``TypeVar`` instances inside ``annotation`` while preserving wrappers and metadata."""
    if not mapping:
        return annotation
    try:
        if annotation in mapping:
            return mapping[annotation]
    except TypeError:
        pass

    origin = typing.get_origin(annotation)
    if origin is None:
        return annotation

    args = typing.get_args(annotation)
    if not args:
        return annotation

    if origin is Annotated:
        inner = args[0]
        new_inner = _substitute_controller_type_params(inner, mapping)
        if new_inner is inner:
            return annotation
        return cast("Any", Annotated)[(new_inner, *args[1:])]

    if origin is typing.Union or origin is types.UnionType:
        new_args = tuple(_substitute_controller_type_params(arg, mapping) for arg in args)
        if all(new_arg is old_arg for new_arg, old_arg in zip(new_args, args, strict=True)):
            return annotation
        try:
            return functools.reduce(operator.or_, new_args)
        except TypeError:
            return cast("Any", typing.Union)[new_args]

    if len(args) == 2 and isinstance(args[0], list):
        new_param_types = [_substitute_controller_type_params(arg, mapping) for arg in args[0]]
        new_return = _substitute_controller_type_params(args[1], mapping)
        if new_return is args[1] and all(new_p is old_p for new_p, old_p in zip(new_param_types, args[0], strict=True)):
            return annotation
        return origin[new_param_types, new_return]

    new_args = tuple(_substitute_controller_type_params(arg, mapping) for arg in args)
    if all(new_arg is old_arg for new_arg, old_arg in zip(new_args, args, strict=True)):
        return annotation
    if len(new_args) == 1:
        return origin[new_args[0]]
    return origin[new_args]


def _substitute_callable_signature(
    raw_fn: Callable[..., Any],
    typevar_map: Mapping[Any, Any],
    *,
    drop_self: bool = False,
    skip_receiver: bool = False,
    self_replacement: tuple[str, Any] | None = None,
    return_override: Any = inspect.Signature.empty,
) -> tuple[inspect.Signature, dict[str, Any], bool]:
    """Build a specialized ``Signature`` and annotations dict for ``raw_fn`` under ``typevar_map``."""
    try:
        raw_hints = typing.get_type_hints(raw_fn, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        raw_hints = dict(getattr(raw_fn, "__annotations__", {}) or {})

    sig = inspect.signature(raw_fn)
    params = list(sig.parameters.values())
    new_params: list[inspect.Parameter] = []
    new_annotations: dict[str, Any] = {}
    changed = False

    for index, param in enumerate(params):
        is_leading_receiver = index == 0 and param.kind in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        )
        if skip_receiver and is_leading_receiver:
            continue
        if drop_self and index == 0 and param.name == "self":
            continue
        if self_replacement is not None and index == 0 and param.name == "self":
            replacement_name, replacement_ann = self_replacement
            new_params.append(param.replace(name=replacement_name, annotation=replacement_ann))
            new_annotations[replacement_name] = replacement_ann
            continue

        orig_ann = raw_hints.get(param.name, param.annotation)
        if orig_ann is not inspect.Parameter.empty:
            sub_ann = _substitute_controller_type_params(orig_ann, typevar_map)
            if sub_ann is not orig_ann:
                changed = True
            new_params.append(param.replace(annotation=sub_ann))
            new_annotations[param.name] = sub_ann
        else:
            new_params.append(param)

    if return_override is not inspect.Signature.empty:
        new_annotations["return"] = return_override
        new_sig = sig.replace(parameters=new_params, return_annotation=return_override)
    else:
        orig_ret = raw_hints.get("return", sig.return_annotation)
        if orig_ret is not inspect.Signature.empty:
            sub_ret = _substitute_controller_type_params(orig_ret, typevar_map)
            if sub_ret is not orig_ret:
                changed = True
            new_annotations["return"] = sub_ret
            new_sig = sig.replace(parameters=new_params, return_annotation=sub_ret)
        else:
            new_sig = sig.replace(parameters=new_params)

    return new_sig, new_annotations, changed


def _specialize_bound_callable(
    raw_fn: Callable[..., Any],
    bound_fn: Callable[..., Any],
    typevar_map: Mapping[Any, Any],
    *,
    drop_self: bool,
) -> Callable[..., Any]:
    """Wrap ``bound_fn`` with concrete substituted ``__annotations__`` and ``__signature__`` when needed."""
    if not typevar_map:
        return bound_fn
    new_sig, new_annotations, changed = _substitute_callable_signature(
        raw_fn,
        typevar_map,
        drop_self=drop_self,
    )
    if not changed:
        return bound_fn

    if inspect.iscoroutinefunction(raw_fn):

        @functools.wraps(raw_fn)
        async def _async_specialized(*args: Any, **kwargs: Any) -> Any:
            return await bound_fn(*args, **kwargs)

        wrapper: Callable[..., Any] = _async_specialized
    else:

        @functools.wraps(raw_fn)
        def _sync_specialized(*args: Any, **kwargs: Any) -> Any:
            return bound_fn(*args, **kwargs)

        wrapper = _sync_specialized

    if hasattr(wrapper, "__wrapped__"):
        delattr(wrapper, "__wrapped__")
    wrapper.__annotations__ = new_annotations
    cast("Any", wrapper).__signature__ = new_sig
    return wrapper


if TYPE_CHECKING:
    _ = _compile_path_extractor
