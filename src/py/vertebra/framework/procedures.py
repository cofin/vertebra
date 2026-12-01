"""Typed RPC procedures (@query, @mutation, @subscription) with DI and client codegen metadata."""

from __future__ import annotations

import dataclasses
import inspect
import threading
import typing
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec

from vertebra._vertebra import Request
from vertebra.framework.di import (
    DependencyBinding,
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    MissingProviderError,
    Provider,
    coerce_dependencies,
    inspect_callable_bindings,
)
from vertebra.framework.di._core import unwrap_optional_type
from vertebra.framework.security import PermissionDeniedError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import (
    ZeroCopyCodecRegistry,
    decode_grpc_frame,
    decode_json,
)
from vertebra.utils.text import snake_case

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence
    from pathlib import Path

__all__ = (
    "DependencyInput",
    "Procedure",
    "ProcedureKind",
    "ProcedureRouter",
    "mutation",
    "query",
    "subscription",
)

type ProcedureKind = Literal["query", "mutation", "subscription"]
type DependencyInput = Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None


class Procedure(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Typed RPC procedure definition (query, mutation, or subscription)."""

    name: str
    kind: ProcedureKind
    fn: Callable[..., Any]
    input_type: type[Any] | None = None
    output_type: type[Any] | None = None
    dependencies: dict[DependencyKey, Provider] = msgspec.field(default_factory=dict)
    guards: tuple[Callable[..., Any], ...] = ()

    def __post_init__(self) -> None:
        """Normalize declared dependencies into a key-to-Provider dictionary."""
        if self.dependencies:
            msgspec.structs.force_setattr(self, "dependencies", coerce_dependencies(self.dependencies))
        elif not isinstance(self.dependencies, dict):
            msgspec.structs.force_setattr(self, "dependencies", {})

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke the underlying procedure function directly."""
        return self.fn(*args, **kwargs)

    def with_context(
        self,
        *,
        fn: Callable[..., Any] | None = None,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
    ) -> Procedure:
        """Return a copy of this Procedure with merged parent dependencies, guards, or bound callable."""
        merged_deps = coerce_dependencies(dependencies)
        merged_deps.update(self.dependencies)
        merged_guards = (*tuple(guards or ()), *self.guards)
        return Procedure(
            name=self.name,
            kind=self.kind,
            fn=fn if fn is not None else self.fn,
            input_type=self.input_type,
            output_type=self.output_type,
            dependencies=merged_deps,
            guards=merged_guards,
        )

    @classmethod
    def decorator(
        cls,
        kind: ProcedureKind,
        *,
        name: str | None = None,
        input_type: type[Any] | None = None,
        output_type: type[Any] | None = None,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
    ) -> Callable[[Callable[..., Any]], Procedure]:
        """Construct a decorator returning a typed Procedure."""
        coerced_deps = coerce_dependencies(dependencies)

        def _dec(fn: Callable[..., Any]) -> Procedure:
            inferred_in, inferred_out = _infer_procedure_types(fn, input_type, output_type)
            return cls(
                name=name or fn.__name__,
                kind=kind,
                fn=fn,
                input_type=inferred_in,
                output_type=inferred_out,
                dependencies=dict(coerced_deps),
                guards=tuple(guards) if guards else (),
            )

        return _dec


class ProcedureRouter:
    """Registry and dispatcher for typed RPC procedures with hierarchical DI and guards."""

    __slots__ = (
        "_app_di_context",
        "_dependencies",
        "_di_registry",
        "_guards",
        "_lock",
        "_owned_app_context",
        "_prefix",
        "_procedures",
        "_registry_cache",
    )

    def __init__(
        self,
        *,
        prefix: str = "/_rpc",
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> None:
        """Initialize router with URL prefix, optional dependencies, guards, and DI runtime."""
        self._prefix = prefix.rstrip("/") or "/_rpc"
        self._dependencies: dict[DependencyKey, Provider] = coerce_dependencies(dependencies)
        self._guards: tuple[Callable[..., Any], ...] = tuple(guards) if guards else ()
        self._di_registry: DIRegistry | None = di_registry
        self._app_di_context: DIContext | None = app_di_context
        self._owned_app_context: DIContext | None = None
        self._lock: threading.Lock = threading.Lock()
        self._procedures: dict[str, Procedure] = {}
        self._registry_cache: dict[str, tuple[Procedure, DIRegistry | None, DIRegistry]] = {}

    @property
    def prefix(self) -> str:
        """Return the RPC URL prefix."""
        return self._prefix

    @property
    def dependencies(self) -> dict[DependencyKey, Provider]:
        """Return router-level dependency providers."""
        return dict(self._dependencies)

    @property
    def guards(self) -> tuple[Callable[..., Any], ...]:
        """Return router-level guard callables."""
        return self._guards

    @property
    def procedures(self) -> dict[str, Procedure]:
        """Return registered procedures keyed by name."""
        return dict(self._procedures)

    @property
    def di_registry(self) -> DIRegistry | None:
        """Return the optional base DIRegistry attached to this router."""
        return self._di_registry

    @property
    def app_di_context(self) -> DIContext | None:
        """Return the optional external app-scoped DIContext attached to this router."""
        return self._app_di_context

    async def aclose(self) -> None:
        """Close any router-owned app-scoped DIContext and unwind its teardowns."""
        with self._lock:
            owned = self._owned_app_context
            self._owned_app_context = None
        if owned is not None:
            await owned.aclose()

    def register(self, target: Any) -> Any:
        """Register a Procedure, ProcedureRouter, or Controller with procedure methods."""
        if isinstance(target, Procedure):
            return self._register_procedure(target)
        if isinstance(target, ProcedureRouter):
            for proc in target.procedures.values():
                self._register_procedure(proc)
            return target
        get_procs = getattr(target, "get_procedures", None)
        if callable(get_procs):
            for proc in cast("Iterable[Procedure]", get_procs()):
                self._register_procedure(proc)
            return target
        msg = f"ProcedureRouter.register expects a Procedure, ProcedureRouter, or Controller, got {type(target)!r}"
        raise TypeError(msg)

    def rebind_guards(self, guards: Sequence[Callable[..., Any]]) -> None:
        """Replace router-level guards and rebind every registered Procedure under the new guards.

        Each bound Procedure carries the router guards as a leading prefix ahead of its own guards, so the
        prefix is swapped while the procedure-own guards keep their order.
        """
        rebound_guards = tuple(guards)
        with self._lock:
            own_offset = len(self._guards)
            self._guards = rebound_guards
            for name, proc in self._procedures.items():
                self._procedures[name] = msgspec.structs.replace(
                    proc,
                    guards=(*rebound_guards, *proc.guards[own_offset:]),
                )
            self._registry_cache.clear()

    def _register_procedure(self, proc: Procedure) -> Procedure:
        """Bind router-level dependencies and guards to a Procedure and store it."""
        bound = proc.with_context(dependencies=self._dependencies, guards=self._guards)
        self._procedures[bound.name] = bound
        with self._lock:
            self._registry_cache.pop(bound.name, None)
        return bound

    def query(
        self,
        *,
        name: str | None = None,
        input_type: type[Any] | None = None,
        output_type: type[Any] | None = None,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
    ) -> Callable[[Callable[..., Any]], Procedure]:
        """Decorator defining and registering a query procedure on this router."""

        def _decorator(fn: Callable[..., Any]) -> Procedure:
            proc = Procedure.decorator(
                "query",
                name=name,
                input_type=input_type,
                output_type=output_type,
                dependencies=dependencies,
                guards=guards,
            )(fn)
            return self._register_procedure(proc)

        return _decorator

    def mutation(
        self,
        *,
        name: str | None = None,
        input_type: type[Any] | None = None,
        output_type: type[Any] | None = None,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
    ) -> Callable[[Callable[..., Any]], Procedure]:
        """Decorator defining and registering a mutation procedure on this router."""

        def _decorator(fn: Callable[..., Any]) -> Procedure:
            proc = Procedure.decorator(
                "mutation",
                name=name,
                input_type=input_type,
                output_type=output_type,
                dependencies=dependencies,
                guards=guards,
            )(fn)
            return self._register_procedure(proc)

        return _decorator

    def subscription(
        self,
        *,
        name: str | None = None,
        input_type: type[Any] | None = None,
        output_type: type[Any] | None = None,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
    ) -> Callable[[Callable[..., Any]], Procedure]:
        """Decorator defining and registering a subscription procedure on this router."""

        def _decorator(fn: Callable[..., Any]) -> Procedure:
            proc = Procedure.decorator(
                "subscription",
                name=name,
                input_type=input_type,
                output_type=output_type,
                dependencies=dependencies,
                guards=guards,
            )(fn)
            return self._register_procedure(proc)

        return _decorator

    def _compile_procedure_registry(
        self,
        proc: Procedure,
        base_registry: DIRegistry | None,
    ) -> DIRegistry:
        """Build or retrieve a cached frozen per-procedure DIRegistry merged with Request seed."""
        cacheable = base_registry is None or base_registry.is_frozen
        if cacheable:
            cached = self._registry_cache.get(proc.name)
            if cached is not None and cached[0] is proc and cached[1] is base_registry:
                return cached[2]

        merged = base_registry.merge() if base_registry is not None else DIRegistry()
        if Request not in merged.providers and "request" in merged.scopes:
            merged.register_seed(Request, scope="request")
        if proc.dependencies:
            merged.register_many(proc.dependencies)
        merged.freeze()

        if cacheable:
            with self._lock:
                self._registry_cache[proc.name] = (proc, base_registry, merged)
        return merged

    def _ensure_owned_app_context(self, registry: DIRegistry) -> DIContext:
        """Lazily initialize and return the router-owned app-scoped DIContext."""
        existing = self._owned_app_context
        if existing is not None:
            return existing
        with self._lock:
            if self._owned_app_context is None:
                self._owned_app_context = DIContext(registry, "app")
            return self._owned_app_context

    async def call(
        self,
        name: str,
        payload: Any = None,
        *,
        request: Any = None,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> Any:
        """Invoke a registered procedure by name with guard enforcement and DI v3 resolution."""
        if name not in self._procedures:
            msg = f"Unknown RPC procedure: {name!r}"
            raise KeyError(msg)
        proc = self._procedures[name]

        for guard in proc.guards:
            guard_res = guard(request) if request is not None else guard()
            if inspect.isawaitable(guard_res):
                guard_res = await guard_res
            if guard_res is False:
                guard_name = getattr(guard, "__name__", repr(guard))
                msg = f"Guard {guard_name} rejected procedure {name!r}"
                raise PermissionDeniedError(msg)

        coerced_payload = _coerce_procedure_payload(payload, proc.input_type, request=request)
        provided_app_ctx = app_di_context if app_di_context is not None else self._app_di_context
        base_registry = (
            di_registry
            if di_registry is not None
            else (
                self._di_registry
                if self._di_registry is not None
                else (provided_app_ctx.registry if provided_app_ctx is not None else None)
            )
        )
        proc_registry = self._compile_procedure_registry(proc, base_registry)
        bindings = proc_registry.resolve_callable_bindings(proc.fn)

        if not bindings:
            res = proc.fn() if coerced_payload is None else proc.fn(coerced_payload)
            if inspect.isawaitable(res):
                res = await res
            return res

        active_app_ctx: DIContext | None
        if provided_app_ctx is not None:
            proc_registry.check_divergence(provided_app_ctx.registry, shared_scopes=(provided_app_ctx.scope,))
            active_app_ctx = provided_app_ctx
        elif "app" in proc_registry.scopes and any(
            provider.scope == "app" for provider in proc_registry.providers.values()
        ):
            active_app_ctx = self._ensure_owned_app_context(proc_registry)
        else:
            active_app_ctx = None

        req_seeds: dict[DependencyKey, Any] | None = {Request: request} if request is not None else None
        async with (
            DIContext(proc_registry, "request", parent=active_app_ctx, seeds=req_seeds) as req_ctx,
            DIContext(proc_registry, "handler", parent=req_ctx) as handler_ctx,
        ):
            kwargs: dict[str, Any] = {}
            payload_bound = False
            for binding in bindings:
                if binding.is_variadic:
                    continue
                if binding.marker is not None:
                    dep_key = binding.dependency_key
                    if dep_key is None:
                        if binding.has_default:
                            kwargs[binding.name] = binding.default
                            continue
                        msg = (
                            f"Procedure {proc.name!r} parameter {binding.name!r} "
                            "declares a TypeDependency marker without a concrete type annotation"
                        )
                        raise DIRegistrationError(msg)
                    if dep_key in proc_registry.providers:
                        kwargs[binding.name] = await handler_ctx.solve(dep_key)
                    elif binding.has_default:
                        kwargs[binding.name] = binding.default
                    else:
                        raise MissingProviderError(
                            dep_key,
                            consumer=f"procedure {proc.name!r} parameter {binding.name!r}",
                        )
                    continue

                seed_key = _match_seed_key(binding.annotation, proc_registry.providers)
                if seed_key is not None:
                    if handler_ctx.has_seed(seed_key):
                        kwargs[binding.name] = await handler_ctx.solve(seed_key)
                    elif binding.has_default:
                        kwargs[binding.name] = binding.default
                    else:
                        kwargs[binding.name] = await handler_ctx.solve(seed_key)
                    continue

                if not payload_bound and coerced_payload is not None:
                    kwargs[binding.name] = coerced_payload
                    payload_bound = True
                elif binding.has_default:
                    kwargs[binding.name] = binding.default

            res = proc.fn(**kwargs)
            if inspect.isawaitable(res):
                res = await res
            return res

    @classmethod
    def from_proto(
        cls,
        proto_source: str | Path,
        handlers: Mapping[str, Callable[..., Any]] | None = None,
        *,
        runtime_types: Mapping[str, type[msgspec.Struct]] | None = None,
        prefix: str | None = None,
        service_name: str | None = None,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> ProcedureRouter:
        """Create a ProcedureRouter populated from a .proto v3 schema and optional handler mapping."""
        protobuf_mod = ensure_module("vertebra.build.codegen.protobuf")
        spec = protobuf_mod.ProtobufParser.parse(proto_source)
        resolved_types = (
            dict(runtime_types)
            if runtime_types is not None
            else protobuf_mod.ProtobufGenerator.load_runtime_types(proto_source)
        )
        handler_map = dict(handlers) if handlers else {}

        selected_svc_name = service_name or (next(iter(spec.services)) if spec.services else "Service")
        resolved_prefix = prefix or f"/{spec.package}.{selected_svc_name}"
        router = cls(
            prefix=resolved_prefix,
            dependencies=dependencies,
            guards=guards,
            di_registry=di_registry,
            app_di_context=app_di_context,
        )

        services_to_bind = (
            {service_name: spec.services[service_name]}
            if service_name and service_name in spec.services
            else spec.services
        )
        for svc in services_to_bind.values():
            for method in svc.methods:
                in_cls = resolved_types.get(method.input_type)
                out_cls = resolved_types.get(method.output_type)
                snake_name = snake_case(method.name)
                fn = handler_map.get(method.name) or handler_map.get(snake_name)
                if fn is None:

                    def _make_unimplemented(m_name: str) -> Callable[..., Any]:
                        async def _unimplemented(_payload: Any = None) -> Any:
                            msg = f"Unimplemented gRPC method: {m_name}"
                            raise NotImplementedError(msg)

                        return _unimplemented

                    fn = _make_unimplemented(method.name)
                kind: ProcedureKind = "subscription" if method.server_streaming else "mutation"
                proc = Procedure(
                    name=method.name,
                    kind=kind,
                    fn=fn,
                    input_type=in_cls,
                    output_type=out_cls,
                )
                router._register_procedure(proc)
                if snake_name != method.name and snake_name not in router._procedures:
                    alias_proc = Procedure(
                        name=snake_name,
                        kind=kind,
                        fn=fn,
                        input_type=in_cls,
                        output_type=out_cls,
                    )
                    router._register_procedure(alias_proc)
        return router


def query(
    *,
    name: str | None = None,
    input_type: type[Any] | None = None,
    output_type: type[Any] | None = None,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
) -> Callable[[Callable[..., Any]], Procedure]:
    """Decorator registering a read-only query RPC procedure."""
    return Procedure.decorator(
        "query",
        name=name,
        input_type=input_type,
        output_type=output_type,
        dependencies=dependencies,
        guards=guards,
    )


def mutation(
    *,
    name: str | None = None,
    input_type: type[Any] | None = None,
    output_type: type[Any] | None = None,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
) -> Callable[[Callable[..., Any]], Procedure]:
    """Decorator registering a state-mutating mutation RPC procedure."""
    return Procedure.decorator(
        "mutation",
        name=name,
        input_type=input_type,
        output_type=output_type,
        dependencies=dependencies,
        guards=guards,
    )


def subscription(
    *,
    name: str | None = None,
    input_type: type[Any] | None = None,
    output_type: type[Any] | None = None,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
) -> Callable[[Callable[..., Any]], Procedure]:
    """Decorator registering a streaming subscription RPC procedure."""
    return Procedure.decorator(
        "subscription",
        name=name,
        input_type=input_type,
        output_type=output_type,
        dependencies=dependencies,
        guards=guards,
    )


def _match_seed_key(
    annotation: Any,
    providers: Mapping[DependencyKey, Provider],
) -> DependencyKey | None:
    """Match a bare type or Optional type annotation against registered seed providers."""
    candidate = unwrap_optional_type(annotation)
    if isinstance(candidate, type):
        provider = providers.get(candidate)
        if provider is not None and provider.is_seed:
            return candidate
    return None


def _infer_procedure_types(
    fn: Callable[..., Any],
    explicit_input: type[Any] | None,
    explicit_output: type[Any] | None,
) -> tuple[type[Any] | None, type[Any] | None]:
    """Infer input_type and output_type from function annotations when not explicitly provided."""
    inferred_in = explicit_input
    inferred_out = explicit_output
    if inferred_in is None:
        bindings: tuple[DependencyBinding, ...] = inspect_callable_bindings(fn)
        for binding in bindings:
            if binding.marker is not None or unwrap_optional_type(binding.annotation) is Request:
                continue
            if inspect.isclass(binding.annotation) and (
                issubclass(binding.annotation, msgspec.Struct)
                or dataclasses.is_dataclass(binding.annotation)
                or hasattr(binding.annotation, "__pydantic_validator__")
                or hasattr(binding.annotation, "__attrs_attrs__")
                or hasattr(binding.annotation, "FromString")
            ):
                inferred_in = binding.annotation
                break
    if inferred_out is None:
        ret_ann: Any = inspect.Parameter.empty
        try:
            ret_ann = typing.get_type_hints(fn, include_extras=True).get("return", inspect.Parameter.empty)
        except Exception:
            try:
                ret_ann = inspect.signature(fn).return_annotation
            except (TypeError, ValueError):
                ret_ann = inspect.Parameter.empty
        if inspect.isclass(ret_ann):
            inferred_out = ret_ann
    return inferred_in, inferred_out


def _lookup_request_content_type(request: Any) -> str:
    """Extract the content-type header from a request object."""
    if request is None:
        return "application/json"
    headers = getattr(request, "headers", None)
    if headers is None:
        return "application/json"
    get_fn = getattr(headers, "get", None)
    if callable(get_fn):
        val = get_fn("content-type") or get_fn("Content-Type")
        if val:
            return str(val)
    return "application/json"


def _coerce_procedure_payload(
    payload: Any,
    input_type: type[Any] | None,
    *,
    request: Any = None,
) -> Any:
    """Coerce raw Request buffer, gRPC LPM frame, JSON/MsgPack bytes, or mapping payload into input_type."""
    content_type = _lookup_request_content_type(request)
    is_grpc = content_type.startswith("application/grpc")

    if payload is None and request is not None:
        bv = getattr(request, "body_view", None)
        if bv is not None and len(bv) > 0:
            plan = ZeroCopyCodecRegistry.compile(input_type)
            return plan.decode_request(request, format=content_type)
        raw_body = getattr(request, "body", None)
        if not raw_body:
            return None
        payload = raw_body

    if payload is None or input_type is None:
        if payload is not None and is_grpc and isinstance(payload, bytes | bytearray | memoryview):
            return decode_grpc_frame(payload, target_type=Any, format=content_type)
        return payload

    if isinstance(payload, input_type):
        return payload

    plan = ZeroCopyCodecRegistry.compile(input_type)
    if hasattr(payload, "decode_msgspec") or hasattr(payload, "body_view"):
        return plan.decode_request(payload, format=content_type)

    if isinstance(payload, bytes | bytearray | memoryview):
        if is_grpc:
            return decode_grpc_frame(payload, target_type=input_type, format=content_type)
        return plan.decode_buffer(payload, format=content_type)

    if isinstance(payload, str):
        return decode_json(payload, type=input_type)

    if plan.kind in ("dataclass", "attrs", "pydantic") and isinstance(payload, dict):
        return plan.hydrate_one(payload)

    return msgspec.convert(payload, type=input_type, from_attributes=True)
