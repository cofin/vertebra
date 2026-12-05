"""Typed RPC procedures (@query, @mutation, @subscription) with DI, guards, and client codegen metadata."""

from __future__ import annotations

import dataclasses
import functools
import inspect
import threading
import typing
from typing import TYPE_CHECKING, Any, Final, Literal, cast

import msgspec

from vertebra._vertebra import Request
from vertebra.framework.di import (
    DependencyBinding,
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    DIScopeError,
    MissingProviderError,
    Provider,
    coerce_dependencies,
    inspect_callable_bindings,
)
from vertebra.framework.di._core import unwrap_optional_type
from vertebra.framework.params import (
    ParamDeclaration,
    ParamKey,
    RequestParams,
    compile_request_params,
    extract_param_declaration,
)
from vertebra.framework.security import Guard, PermissionDeniedError, Principal, SecurityContext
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
type _ProcGuardArgKind = Literal[
    "request",
    "procedure",
    "state",
    "app",
    "security_context",
    "principal",
    "di_context",
    "param",
    "di",
]

_GUARD_DI_SCOPES: Final[frozenset[str]] = frozenset({"app", "request"})


class _ProcGuardArg(msgspec.Struct, frozen=True, gc=False):
    """Pre-compiled positional argument descriptor for one procedure guard parameter."""

    kind: _ProcGuardArgKind
    """Resolved injection category for this guard parameter."""
    key: Any = None
    """Associated dependency key, parameter key, seed type, or bound ``Procedure``."""
    has_default: bool = False
    """Whether the guard parameter defines a default value."""
    default: Any = None
    """Static default value when ``has_default`` is True."""
    allows_none: bool = False
    """Whether the guard parameter annotation accepts ``None``."""
    is_seed: bool = False
    """Whether the resolved DI key corresponds to a seed provider."""


class _ProcGuardPlan(msgspec.Struct, frozen=True, gc=False):
    """Pre-compiled execution plan for a single procedure guard."""

    guard: Callable[..., Any]
    """Underlying guard callable or ``Guard`` RBAC evaluator instance."""
    is_security_guard: bool = False
    """True when ``guard`` is a ``Guard`` RBAC evaluator."""
    args: tuple[_ProcGuardArg, ...] = ()
    """Compiled positional argument descriptors for callable guards."""


class Procedure(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Typed RPC procedure definition (query, mutation, or subscription)."""

    name: str
    """Public RPC procedure name."""
    kind: ProcedureKind
    """Procedure category (``'query'``, ``'mutation'``, or ``'subscription'``)."""
    fn: Callable[..., Any]
    """Underlying Python callable invoked for this procedure."""
    input_type: type[Any] | None = None
    """Optional input payload type used for decoding and schema generation."""
    output_type: type[Any] | None = None
    """Optional output payload type used for schema generation."""
    dependencies: dict[DependencyKey, Provider] = msgspec.field(default_factory=dict)
    """Merged dependency providers scoped to this procedure."""
    guards: tuple[Callable[..., Any], ...] = ()
    """Ordered outer-to-inner guard callables and ``Guard`` instances."""
    opt: dict[str, Any] = msgspec.field(default_factory=dict)
    """Merged outer-to-inner arbitrary procedure metadata dictionary."""

    def __post_init__(self) -> None:
        """Normalize declared dependencies and metadata dictionaries."""
        if self.dependencies:
            msgspec.structs.force_setattr(self, "dependencies", coerce_dependencies(self.dependencies))
        elif not isinstance(self.dependencies, dict):
            msgspec.structs.force_setattr(self, "dependencies", {})
        if self.opt:
            msgspec.structs.force_setattr(self, "opt", dict(self.opt))
        elif not isinstance(self.opt, dict):
            msgspec.structs.force_setattr(self, "opt", {})

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Invoke the underlying procedure function directly."""
        return self.fn(*args, **kwargs)

    def with_context(
        self,
        *,
        fn: Callable[..., Any] | None = None,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        opt: Mapping[str, Any] | None = None,
    ) -> Procedure:
        """Return a copy of this Procedure with merged parent dependencies, guards, opt, or bound callable."""
        merged_deps = coerce_dependencies(dependencies)
        merged_deps.update(self.dependencies)
        merged_guards = (*tuple(guards or ()), *self.guards)
        merged_opt: dict[str, Any] = {**opt, **self.opt} if opt else dict(self.opt)
        return Procedure(
            name=self.name,
            kind=self.kind,
            fn=fn if fn is not None else self.fn,
            input_type=self.input_type,
            output_type=self.output_type,
            dependencies=merged_deps,
            guards=merged_guards,
            opt=merged_opt,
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
        opt: Mapping[str, Any] | None = None,
    ) -> Callable[[Callable[..., Any]], Procedure]:
        """Construct a decorator returning a typed Procedure."""
        coerced_deps = coerce_dependencies(dependencies)
        coerced_opt = dict(opt) if opt else {}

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
                opt=dict(coerced_opt),
            )

        return _dec


class ProcedureRouter:
    """Registry and dispatcher for typed RPC procedures with hierarchical DI and compiled guards."""

    __slots__ = (
        "_app_di_context",
        "_dependencies",
        "_di_registry",
        "_guards",
        "_lock",
        "_opt",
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
        opt: Mapping[str, Any] | None = None,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> None:
        """Initialize router with URL prefix, optional dependencies, guards, metadata, and DI runtime."""
        self._prefix = prefix.rstrip("/") or "/_rpc"
        self._dependencies: dict[DependencyKey, Provider] = coerce_dependencies(dependencies)
        self._guards: tuple[Callable[..., Any], ...] = tuple(guards) if guards else ()
        self._opt: dict[str, Any] = dict(opt) if opt else {}
        self._di_registry: DIRegistry | None = di_registry
        self._app_di_context: DIContext | None = app_di_context
        self._owned_app_context: DIContext | None = None
        self._lock: threading.Lock = threading.Lock()
        self._procedures: dict[str, Procedure] = {}
        self._registry_cache: dict[
            str,
            tuple[Procedure, DIRegistry | None, DIRegistry, tuple[_ProcGuardPlan, ...], RequestParams | None],
        ] = {}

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
    def opt(self) -> dict[str, Any]:
        """Return router-level custom metadata dictionary."""
        return dict(self._opt)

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
        """Bind router-level dependencies, guards, and metadata to a Procedure and store it."""
        bound = proc.with_context(dependencies=self._dependencies, guards=self._guards, opt=self._opt)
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
        opt: Mapping[str, Any] | None = None,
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
                opt=opt,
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
        opt: Mapping[str, Any] | None = None,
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
                opt=opt,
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
        opt: Mapping[str, Any] | None = None,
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
                opt=opt,
            )(fn)
            return self._register_procedure(proc)

        return _decorator

    def _compile_procedure_plan(
        self,
        proc: Procedure,
        base_registry: DIRegistry | None,
    ) -> tuple[DIRegistry, tuple[_ProcGuardPlan, ...], RequestParams | None]:
        """Build or retrieve the cached frozen DIRegistry and compiled guard plans for ``proc``."""
        cacheable = base_registry is None or base_registry.is_frozen
        if cacheable:
            cached = self._registry_cache.get(proc.name)
            if cached is not None and cached[0] is proc and cached[1] is base_registry:
                return cached[2], cached[3], cached[4]

        merged = (
            base_registry.merge(name=f"procedure:{proc.name}")
            if base_registry is not None
            else DIRegistry(name=f"procedure:{proc.name}")
        )
        if "request" in merged.scopes:
            if Request not in merged.providers:
                merged.register_seed(Request, scope="request")
            if SecurityContext not in merged.providers:
                merged.register_seed(SecurityContext, scope="request")
            if Principal not in merged.providers:
                merged.register_seed(Principal, scope="request")
        if proc.dependencies:
            merged.register_many(proc.dependencies)
        merged.freeze()

        guard_plans, guard_param_decls, guard_di_keys = _compile_proc_guard_plans(proc, merged)
        provider_param_decls = merged.collect_request_param_declarations(guard_di_keys) if guard_di_keys else ()
        all_guard_decls = [*guard_param_decls, *provider_param_decls]
        guard_params = compile_request_params(all_guard_decls) if all_guard_decls else None

        if cacheable:
            with self._lock:
                self._registry_cache[proc.name] = (proc, base_registry, merged, guard_plans, guard_params)
        return merged, guard_plans, guard_params

    def _ensure_owned_app_context(self, registry: DIRegistry) -> DIContext:
        """Lazily initialize and return the router-owned app-scoped DIContext."""
        existing = self._owned_app_context
        if existing is not None:
            return existing
        with self._lock:
            if self._owned_app_context is None:
                self._owned_app_context = DIContext(registry, "app", allow_lazy_seeds=True)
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
        """Invoke a registered procedure by name with DI-backed guard enforcement before payload coercion."""
        if name not in self._procedures:
            msg = f"Unknown RPC procedure: {name!r}"
            raise KeyError(msg)
        proc = self._procedures[name]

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
        proc_registry, guard_plans, guard_params = self._compile_procedure_plan(proc, base_registry)
        bindings = proc_registry.resolve_callable_bindings(proc.fn)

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

        req_seeds = _build_proc_request_seeds(request, proc_registry)
        guard_validated: dict[ParamKey, Any] = (
            guard_params.extract_and_validate(request) if (guard_params is not None and request is not None) else {}
        )

        async with DIContext(
            proc_registry,
            "request",
            parent=active_app_ctx,
            seeds=req_seeds or None,
            request_params=guard_validated or None,
            allow_lazy_seeds=True,
        ) as req_ctx:
            if guard_plans:
                await _enforce_proc_guards(guard_plans, proc, request, req_ctx, guard_validated, active_app_ctx)

            coerced_payload = _coerce_procedure_payload(payload, proc.input_type, request=request)

            if not bindings:
                res = proc.fn() if coerced_payload is None else proc.fn(coerced_payload)
                if inspect.isawaitable(res):
                    res = await res
                return res

            async with DIContext(proc_registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as handler_ctx:
                kwargs: dict[str, Any] = {}
                payload_bound = False
                for binding in bindings:
                    if binding.is_variadic:
                        continue
                    unwrapped = unwrap_optional_type(binding.annotation)
                    if unwrapped is DIContext:
                        kwargs[binding.name] = handler_ctx
                        continue
                    if unwrapped is Procedure:
                        kwargs[binding.name] = proc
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
                        elif unwrapped is not binding.annotation:
                            kwargs[binding.name] = None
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
        opt: Mapping[str, Any] | None = None,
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
            opt=opt,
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
    opt: Mapping[str, Any] | None = None,
) -> Callable[[Callable[..., Any]], Procedure]:
    """Decorator registering a read-only query RPC procedure."""
    return Procedure.decorator(
        "query",
        name=name,
        input_type=input_type,
        output_type=output_type,
        dependencies=dependencies,
        guards=guards,
        opt=opt,
    )


def mutation(
    *,
    name: str | None = None,
    input_type: type[Any] | None = None,
    output_type: type[Any] | None = None,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    opt: Mapping[str, Any] | None = None,
) -> Callable[[Callable[..., Any]], Procedure]:
    """Decorator registering a state-mutating mutation RPC procedure."""
    return Procedure.decorator(
        "mutation",
        name=name,
        input_type=input_type,
        output_type=output_type,
        dependencies=dependencies,
        guards=guards,
        opt=opt,
    )


def subscription(
    *,
    name: str | None = None,
    input_type: type[Any] | None = None,
    output_type: type[Any] | None = None,
    dependencies: DependencyInput = None,
    guards: Sequence[Callable[..., Any]] | None = None,
    opt: Mapping[str, Any] | None = None,
) -> Callable[[Callable[..., Any]], Procedure]:
    """Decorator registering a streaming subscription RPC procedure."""
    return Procedure.decorator(
        "subscription",
        name=name,
        input_type=input_type,
        output_type=output_type,
        dependencies=dependencies,
        guards=guards,
        opt=opt,
    )


@functools.cache
def _app_seed_types() -> tuple[type[Any], type[Any]]:
    """Return ``(Vertebra, State)`` lazily to avoid a module-load cycle with ``_app``."""
    app_mod = ensure_module("vertebra.framework._app")
    return app_mod.Vertebra, app_mod.State


def _collect_proc_security_keys(registry: DIRegistry) -> list[DependencyKey]:
    """Return non-seed security provider keys consulted when evaluating ``Guard`` instances."""
    providers = registry.providers
    sec_prov = providers.get(SecurityContext)
    if sec_prov is not None and not sec_prov.is_seed:
        return [SecurityContext]
    named_sec_prov = providers.get("security_context")
    if named_sec_prov is not None and not named_sec_prov.is_seed:
        return ["security_context"]
    prin_prov = providers.get(Principal)
    if prin_prov is not None and not prin_prov.is_seed:
        return [Principal]
    named_prin_prov = providers.get("principal")
    if named_prin_prov is not None and not named_prin_prov.is_seed:
        return ["principal"]
    return []


def _compile_proc_guard_plans(
    proc: Procedure,
    registry: DIRegistry,
) -> tuple[tuple[_ProcGuardPlan, ...], list[ParamDeclaration], list[DependencyKey]]:
    """Compile all guards declared on ``proc`` against ``registry``."""
    if not proc.guards:
        return (), [], []
    app_cls, state_cls = _app_seed_types()
    plans: list[_ProcGuardPlan] = []
    param_decls: list[ParamDeclaration] = []
    di_keys: list[DependencyKey] = []

    for guard in proc.guards:
        if isinstance(guard, Guard):
            for sec_key in _collect_proc_security_keys(registry):
                if sec_key not in di_keys:
                    di_keys.append(sec_key)
            plans.append(_ProcGuardPlan(guard=guard, is_security_guard=True))
            continue

        guard_name = getattr(guard, "__qualname__", None) or getattr(guard, "__name__", repr(guard))
        bindings = registry.resolve_callable_bindings(guard)
        args: list[_ProcGuardArg] = []

        for position, binding in enumerate(bindings):
            if binding.is_variadic:
                msg = f"Guard {guard_name!r} cannot declare variadic parameter {binding.name!r}"
                raise DIRegistrationError(msg)

            inner = unwrap_optional_type(binding.annotation)
            allows_none = inner is not binding.annotation or binding.annotation is type(None)

            if binding.marker is not None:
                dep_key = binding.dependency_key
                if dep_key is not None and dep_key in registry.providers:
                    provider_scope = registry.providers[dep_key].scope
                    if provider_scope not in _GUARD_DI_SCOPES:
                        msg = (
                            f"Guard {guard_name!r} parameter {binding.name!r} requests {provider_scope!r}-scoped "
                            f"dependency {dep_key!r}; guards resolve only 'app' or 'request' scoped providers"
                        )
                        raise DIScopeError(msg)
                    plan = registry.get_plan(dep_key)
                    if dep_key not in di_keys:
                        di_keys.append(dep_key)
                    args.append(
                        _ProcGuardArg(
                            kind="di",
                            key=dep_key,
                            has_default=binding.has_default,
                            default=binding.default,
                            allows_none=allows_none,
                            is_seed=plan.provider.is_seed,
                        )
                    )
                    continue
                if binding.has_default:
                    args.append(_ProcGuardArg(kind="di", has_default=True, default=binding.default))
                    continue
                if dep_key is None:
                    msg = (
                        f"Guard {guard_name!r} parameter {binding.name!r} "
                        "declares a TypeDependency marker without a concrete type annotation"
                    )
                    raise DIRegistrationError(msg)
                raise MissingProviderError(dep_key, consumer=f"guard {guard_name!r} parameter {binding.name!r}")

            if inner is DIContext:
                args.append(
                    _ProcGuardArg(
                        kind="di_context",
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                    )
                )
                continue
            if inner is Request:
                args.append(
                    _ProcGuardArg(
                        kind="request",
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                    )
                )
                continue
            if inner is Procedure:
                args.append(
                    _ProcGuardArg(
                        kind="procedure",
                        key=proc,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                    )
                )
                continue
            if inner is state_cls:
                args.append(
                    _ProcGuardArg(
                        kind="state",
                        key=state_cls,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                    )
                )
                continue
            if inner is app_cls:
                args.append(
                    _ProcGuardArg(
                        kind="app",
                        key=app_cls,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                    )
                )
                continue
            if inner is SecurityContext or inner is Principal:
                for sec_key in _collect_proc_security_keys(registry):
                    if sec_key not in di_keys:
                        di_keys.append(sec_key)
                args.append(
                    _ProcGuardArg(
                        kind="security_context" if inner is SecurityContext else "principal",
                        key=inner,
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=allows_none,
                    )
                )
                continue

            param_decl = extract_param_declaration(
                binding.name,
                binding.raw_annotation,
                has_default=binding.has_default,
                default=binding.default,
                require_explicit_marker=True,
            )
            if param_decl is not None:
                param_decls.append(param_decl)
                args.append(
                    _ProcGuardArg(
                        kind="param",
                        key=param_decl.param_key,
                        has_default=param_decl.has_default,
                        default=param_decl.default,
                    )
                )
                continue

            if position == 0:
                args.append(
                    _ProcGuardArg(
                        kind="request",
                        has_default=binding.has_default,
                        default=binding.default,
                        allows_none=True,
                    )
                )
                continue
            if position == 1:
                args.append(_ProcGuardArg(kind="procedure", key=proc))
                continue

            msg = (
                f"Guard {guard_name!r} parameter {binding.name!r} has unsupported annotation "
                f"{binding.raw_annotation!r}; declare a typed Request/Procedure/DIContext/framework seed, "
                "an explicit Dependency marker, or an explicit request parameter marker"
            )
            raise DIRegistrationError(msg)

        plans.append(_ProcGuardPlan(guard=guard, args=tuple(args)))

    return tuple(plans), param_decls, di_keys


def _build_proc_request_seeds(request: Any, registry: DIRegistry) -> dict[DependencyKey, Any]:
    """Build per-call request DI seeds for Request, Principal, and SecurityContext."""
    seeds: dict[DependencyKey, Any] = {}
    if request is None:
        return seeds
    providers = registry.providers
    req_prov = providers.get(Request)
    if req_prov is not None and req_prov.is_seed:
        seeds[Request] = request
    prin_prov = providers.get(Principal)
    if prin_prov is not None and prin_prov.is_seed:
        principal = getattr(request, "principal", None)
        if principal is not None:
            seeds[Principal] = principal
    sec_prov = providers.get(SecurityContext)
    if sec_prov is not None and sec_prov.is_seed:
        sec_ctx = getattr(request, "security_context", None)
        if sec_ctx is not None:
            seeds[SecurityContext] = sec_ctx
    return seeds


async def _resolve_proc_security_context(req_ctx: DIContext, request: Any) -> SecurityContext:
    """Resolve ``SecurityContext`` for a procedure guard from ``req_ctx`` or request attributes."""
    providers = req_ctx.registry.providers
    sec_provider = providers.get(SecurityContext)
    if sec_provider is not None and (not sec_provider.is_seed or req_ctx.has_seed(SecurityContext)):
        ctx = await req_ctx.solve(SecurityContext)
        if isinstance(ctx, SecurityContext):
            return ctx
    elif "security_context" in providers:
        ctx = await req_ctx.solve("security_context")
        if isinstance(ctx, SecurityContext):
            return ctx
    else:
        prin_provider = providers.get(Principal)
        if prin_provider is not None and (not prin_provider.is_seed or req_ctx.has_seed(Principal)):
            principal = await req_ctx.solve(Principal)
            return SecurityContext(principal=principal if isinstance(principal, Principal) else None)
        if "principal" in providers:
            principal = await req_ctx.solve("principal")
            return SecurityContext(principal=principal if isinstance(principal, Principal) else None)

    existing_ctx = getattr(request, "security_context", None) if request is not None else None
    if isinstance(existing_ctx, SecurityContext):
        return existing_ctx
    existing_principal = getattr(request, "principal", None) if request is not None else None
    return SecurityContext(principal=existing_principal if isinstance(existing_principal, Principal) else None)


async def _enforce_proc_guards(
    plans: tuple[_ProcGuardPlan, ...],
    proc: Procedure,
    request: Any,
    req_ctx: DIContext,
    validated: Mapping[ParamKey, Any],
    app_ctx: DIContext | None,
) -> None:
    """Evaluate compiled procedure guard plans inside ``req_ctx``."""
    sec_ctx: SecurityContext | None = None
    seed_ctx = req_ctx if req_ctx is not None else app_ctx
    for plan in plans:
        guard = plan.guard
        if plan.is_security_guard:
            if sec_ctx is None:
                sec_ctx = await _resolve_proc_security_context(req_ctx, request)
            sec_ctx.enforce(cast("Guard", guard))
            continue
        if not plan.args:
            res = guard()
        else:
            call_args: list[Any] = []
            for arg in plan.args:
                kind = arg.kind
                if kind == "request":
                    call_args.append(request)
                elif kind == "procedure":
                    call_args.append(arg.key)
                elif kind == "di_context":
                    call_args.append(req_ctx)
                elif kind == "param":
                    if arg.key in validated:
                        call_args.append(validated[arg.key])
                    else:
                        call_args.append(arg.default if arg.has_default else None)
                elif kind == "di":
                    if arg.key is None:
                        call_args.append(arg.default)
                    elif arg.is_seed and not req_ctx.has_seed(arg.key):
                        if arg.has_default:
                            call_args.append(arg.default)
                        elif arg.allows_none:
                            call_args.append(None)
                        else:
                            call_args.append(await req_ctx.solve(arg.key))
                    else:
                        call_args.append(await req_ctx.solve(arg.key))
                elif kind == "security_context" or kind == "principal":
                    if sec_ctx is None:
                        sec_ctx = await _resolve_proc_security_context(req_ctx, request)
                    if kind == "security_context":
                        call_args.append(sec_ctx)
                    else:
                        principal = sec_ctx.principal
                        if principal is not None or arg.allows_none:
                            call_args.append(principal)
                        elif arg.has_default:
                            call_args.append(arg.default)
                        else:
                            guard_name = getattr(guard, "__name__", repr(guard))
                            msg = f"Guard {guard_name} rejected procedure {proc.name!r}"
                            raise PermissionDeniedError(msg)
                elif seed_ctx is not None and seed_ctx.has_seed(arg.key):
                    call_args.append(seed_ctx.solve_sync(arg.key))
                elif arg.has_default:
                    call_args.append(arg.default)
                elif arg.allows_none:
                    call_args.append(None)
                else:
                    guard_name = getattr(guard, "__name__", repr(guard))
                    msg = f"Guard {guard_name} argument {arg.key!r} of kind {arg.kind!r} was not provided"
                    raise DIScopeError(msg)
            res = guard(*call_args)

        if inspect.isawaitable(res):
            res = await res
        if res is False:
            guard_name = getattr(guard, "__name__", repr(guard))
            msg = f"Guard {guard_name} rejected procedure {proc.name!r}"
            raise PermissionDeniedError(msg)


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
            unwrapped = unwrap_optional_type(binding.annotation)
            if binding.marker is not None or unwrapped in (Request, DIContext, Procedure):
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
