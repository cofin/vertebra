"""Routing primitives, Controller class, and Router composition for the native app framework."""

import functools
import inspect
import math
import urllib.parse
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Final, cast
from uuid import UUID

import msgspec

from vertebra.framework._exceptions import (
    ExceptionHandler,
    NoRouteMatchFoundException,
    NotFoundException,
    RouteNameCollisionError,
)
from vertebra.framework._websocket import WebSocket
from vertebra.framework.di import (
    Dependency,
    DependencyKey,
    Provider,
    coerce_dependencies,
    inspect_callable_bindings,
)
from vertebra.framework.di._core import unwrap_optional_type
from vertebra.framework.params import LayerParameters, ParameterKwarg, coerce_layer_parameters
from vertebra.framework.procedures import Procedure
from vertebra.server._routing import PARAM_CONVERTERS, normalize_path
from vertebra.server._routing import make_handler_id as _make_handler_id
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra._vertebra import Request
    from vertebra.framework.middleware._types import MiddlewareCallable, MiddlewareInput
    from vertebra.framework.security._policy import AuthenticationPolicy
    from vertebra.framework.security.websocket import WebSocketSecurityConfig

__all__ = (
    "PARAM_CONVERTERS",
    "WEBSOCKET_METHOD",
    "Controller",
    "DependencyInput",
    "ParamSpec",
    "ParametersInput",
    "Route",
    "Router",
    "TypeEncodersInput",
    "WebSocketRouteOptions",
    "_compile_path_extractor",
    "_make_handler_id",
    "_merge_layer_auth_opt",
    "delete",
    "extract_path_params",
    "get",
    "handler_id",
    "head",
    "is_servable_websocket_handler",
    "normalize_path",
    "normalize_prefix",
    "options",
    "patch",
    "post",
    "put",
    "route",
    "validate_websocket_options",
    "websocket",
)

type DependencyInput = Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None
type ParametersInput = LayerParameters | Sequence[ParameterKwarg] | None
type TypeEncodersInput = Mapping[Any, Callable[[Any], Any]] | None

WEBSOCKET_METHOD: Final = "WEBSOCKET"
_WS_METHOD_ALIAS: Final = "WS"
_RESERVED_WEBSOCKET_PREFIX: Final = "/__vertebra/ws/"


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


class ParamSpec(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    """Compiled path template parameter descriptor."""

    name: str
    """Parameter identifier declared in the URL template."""
    param_type: str
    """Normalized converter type tag (for example ``'str'``, ``'int'``, ``'uuid'``, or ``'path'``)."""


class Route(msgspec.Struct, frozen=True, gc=False):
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
        if not self.segments and norm_path != "/":
            msgspec.structs.force_setattr(self, "segments", _compile_path_template(norm_path))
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

    def with_prefix(self, prefix: str) -> "Route":
        """Return a copy of this Route with a prepended URL prefix."""
        return self.with_context(prefix=prefix)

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

        return Route(
            method=self.method,
            path=new_path,
            handler=handler if handler is not None else self.handler,
            segments=_compile_path_template(new_path),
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
            parts.append(self._format_param(seg, path_params[seg.name]))

        result = f"/{'/'.join(parts)}" if parts else "/"
        if self.preserve_trailing_slash and self.path != "/" and self.path.endswith("/"):
            result = f"{result}/"
        return result

    @classmethod
    def _format_param(cls, spec: ParamSpec, value: Any) -> str:
        """Validate and percent-encode a single path parameter value according to its ParamSpec."""
        param_type = spec.param_type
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
        resolved_instance, ctrl_deps = cls._resolve_binding_mode(instance)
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
                else:
                    ctrl_key = f"__controller_{cls.__qualname__}__"
                    bound_fn = cls._bind_controller_method(raw_val, cls, ctrl_key)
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
        resolved_instance, ctrl_deps = cls._resolve_binding_mode(instance)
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
                else:
                    ctrl_key = f"__controller_{cls.__qualname__}__"
                    bound_fn = cls._bind_controller_method(raw_val.fn, cls, ctrl_key)
                collected.append(
                    raw_val.with_context(
                        fn=bound_fn,
                        dependencies=ctrl_deps,
                        guards=cls.guards,
                        opt=ctrl_opt,
                    )
                )
        return tuple(collected)

    @classmethod
    def _resolve_binding_mode(
        cls,
        instance: "Controller | None",
    ) -> "tuple[Controller | None, dict[DependencyKey, Provider]]":
        """Determine whether to bind to a singleton Controller instance or inject the Controller per request."""
        merged_deps = coerce_dependencies(cls.dependencies)
        if instance is not None:
            return instance, merged_deps
        init_bindings = inspect_callable_bindings(cls)
        if all(b.has_default and b.marker is None for b in init_bindings):
            return cls(), merged_deps
        ctrl_key = f"__controller_{cls.__qualname__}__"
        merged_deps[ctrl_key] = Provider(cls, key=ctrl_key, kind="named", scope="request")
        return None, merged_deps

    @staticmethod
    def _bind_controller_method(
        raw_fn: Callable[..., Any],
        ctrl_cls: "type[Controller]",
        ctrl_dep_key: str,
    ) -> Callable[..., Any]:
        """Wrap an unbound Controller method so self is resolved via DI per request."""
        sig = inspect.signature(raw_fn)
        params = list(sig.parameters.values())
        ctrl_ann: Any = Annotated[ctrl_cls, Dependency(ctrl_dep_key)]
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

        if inspect.iscoroutinefunction(raw_fn):

            @functools.wraps(raw_fn)
            async def _async_bound(_controller_self: Any, *args: Any, **kwargs: Any) -> Any:
                return await raw_fn(_controller_self, *args, **kwargs)

            cast("Any", _async_bound).__signature__ = new_sig
            _async_bound.__annotations__ = raw_annotations
            return _async_bound

        @functools.wraps(raw_fn)
        def _sync_bound(_controller_self: Any, *args: Any, **kwargs: Any) -> Any:
            return raw_fn(_controller_self, *args, **kwargs)

        cast("Any", _sync_bound).__signature__ = new_sig
        _sync_bound.__annotations__ = raw_annotations
        return _sync_bound


class Router:
    """Group route handlers, Controllers, and sub-routers under a shared path, dependencies, and guards."""

    __slots__ = (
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
        self.routes: list[Route] = []
        self.procedures: list[Procedure] = []
        for item in route_handlers:
            self.register(item)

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

    def _bind_route(self, target_route: "Route") -> "Route":
        """Layer this Router's path, dependencies, guards, tags, and metadata around ``target_route``."""
        return target_route.with_context(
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
        )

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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
    normalized_path = _normalize_path(path)
    segments = _compile_path_template(normalized_path)
    coerced_deps = coerce_dependencies(dependencies)
    coerced_exc: dict[int | type[Exception], ExceptionHandler] = dict(exception_handlers) if exception_handlers else {}
    coerced_opt = _merge_layer_auth_opt(opt, auth, layer="route")
    coerced_params = coerce_layer_parameters(parameters)
    coerced_encoders = dict(type_encoders) if type_encoders else {}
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
                    exception_handlers=dict(coerced_exc),
                    opt=dict(coerced_opt),
                    parameters=coerced_params,
                    type_encoders=dict(coerced_encoders),
                    name=name,
                    include_in_schema=include_in_schema,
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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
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


def extract_path_params(template: str, path: str) -> dict[str, Any]:
    """Extract and coerce params from a path based on a typed template."""
    segments = _compile_path_template(_normalize_path(template))
    return _extract_params_from_segments(segments, _normalize_path(path))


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
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
    opt: Mapping[str, Any] | None = None,
    parameters: ParametersInput = None,
    type_encoders: TypeEncodersInput = None,
    auth: "AuthenticationPolicy | None" = None,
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
        exception_handlers=exception_handlers,
        opt=opt,
        parameters=parameters,
        type_encoders=type_encoders,
        auth=auth,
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


def _compile_path_template(path: str) -> tuple[str | ParamSpec, ...]:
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
        if param_type not in _SUPPORTED_PARAM_TYPES:
            msg = f"unsupported param type: {param_type}"
            raise ValueError(msg)
        if param_type == "path" and index != len(template_segments) - 1:
            msg = "path parameters must be the final segment"
            raise ValueError(msg)
        compiled.append(ParamSpec(name=name, param_type=param_type))

    return tuple(compiled)


def _parse_param_segment(segment: str) -> tuple[str, str] | None:
    """Parse a '{name:type}' segment into (name, param_type) or None if static."""
    if not (segment.startswith("{") and segment.endswith("}")):
        return None

    inner = segment[1:-1].strip()
    if not inner:
        msg = "empty parameter segment"
        raise ValueError(msg)

    if ":" in inner:
        name, param_type = inner.split(":", 1)
        name = name.strip()
        param_type = param_type.strip()
    else:
        name, param_type = inner, "str"

    if not name:
        msg = "empty parameter name"
        raise ValueError(msg)

    return name, (param_type or "str")


def _extract_params_from_segments(segments: tuple[str | ParamSpec, ...], path: str) -> dict[str, Any]:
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

        params[segment.name] = _coerce_param(segment.param_type, path_segments[seg_index])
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


def _param_converter(param_type: str) -> Callable[[str], Any] | None:
    """Return the converter `_coerce_param` applies for `param_type`, or `None` for text."""
    if param_type in {"str", "string"}:
        return None
    if param_type == "path":
        return _path_remainder
    if param_type in {"int", "i64", "u64"}:
        return int
    if param_type in {"float", "f64"}:
        return float
    if param_type == "bool":
        return _parse_bool
    if param_type == "uuid":
        return UUID
    return functools.partial(_coerce_param, param_type)


def _compile_path_extractor(segments: tuple[str | ParamSpec, ...]) -> "Callable[[Request], dict[str, Any]]":
    """Return a per-request path parameter extractor for one compiled route template.

    A request from the native router carries its matched values on `Request.path_params`; the
    extractor converts those without splitting the path. Requests that lack any of the
    template's names, such as synthetic or ASGI-built requests, are parsed from `path` with
    `_extract_params_from_segments`. Both give the same values and raise `NotFoundException`
    when a segment fails path converter coercion.
    """
    specs = tuple(
        (segment.name, _param_converter(segment.param_type)) for segment in segments if isinstance(segment, ParamSpec)
    )
    all_plain_str = all(convert is None for _, convert in specs)
    if all_plain_str and len(specs) == 1:
        name0 = specs[0][0]

        def extract_single_str(request: "Request") -> dict[str, Any]:
            matched = request.path_params
            if matched and name0 in matched:
                return matched
            try:
                return _extract_params_from_segments(segments, request.path)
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
                return _extract_params_from_segments(segments, request.path)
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
                    except ValueError as exc:
                        raise NotFoundException(detail="Not Found") from exc
            else:
                return params
        try:
            return _extract_params_from_segments(segments, request.path)
        except ValueError as exc:
            raise NotFoundException(detail="Not Found") from exc

    return extract


def _coerce_param(param_type: str, value: str) -> Any:
    """Coerce a raw string path segment into the declared param_type."""
    if param_type in {"str", "string", "path"}:
        return value
    if param_type in {"int", "i64", "u64"}:
        return int(value)
    if param_type in {"float", "f64"}:
        return float(value)
    if param_type == "bool":
        return _parse_bool(value)
    if param_type == "uuid":
        return UUID(value)
    msg = f"unsupported param type: {param_type}"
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
