"""Configurable Wasmtime and Component Model test doubles."""

from collections.abc import Callable, Iterator, Mapping, Sequence
from types import SimpleNamespace
from typing import Any, cast

__all__ = (
    "FakeComponent",
    "FakeComponentInstance",
    "FakeComponentLinker",
    "FakeComponentType",
    "FakeWasiConfig",
    "FakeWasmConfig",
    "FakeWasmEngine",
    "FakeWasmInstance",
    "FakeWasmInstancePre",
    "FakeWasmLinker",
    "FakeWasmModule",
    "FakeWasmStore",
    "build_fake_wasmtime_module",
)

_UNSET: Any = object()


class _BaseWasmConfig:
    """Minimal Wasmtime configuration double without epoch interruption."""

    def __init__(self, *, epoch_interruption_writes: list[bool] | None = None) -> None:
        self.consume_fuel: bool = False
        self._epoch_interruption: bool = False
        self.epoch_interruption_writes: list[bool] = (
            epoch_interruption_writes if epoch_interruption_writes is not None else []
        )


class FakeWasmConfig(_BaseWasmConfig):
    """Wasmtime configuration double with write-only ``epoch_interruption``."""

    def _set_epoch_interruption(self, value: bool) -> None:
        self._epoch_interruption = value
        self.epoch_interruption_writes.append(value)

    epoch_interruption = property(fset=_set_epoch_interruption)


class _BaseWasmEngine:
    """Minimal Wasmtime engine double without epoch increment support."""

    def __init__(
        self,
        config: _BaseWasmConfig,
        *,
        events: list[tuple[str, Any]] | None = None,
        on_increment: Callable[[], object] | None = None,
    ) -> None:
        self.config = config
        self._events = events
        self._on_increment = on_increment
        self.epoch_increments: int = 0
        if self._events is not None:
            self._events.append(("engine_init", (config.consume_fuel, config._epoch_interruption)))


class FakeWasmEngine(_BaseWasmEngine):
    """Wasmtime engine double supporting ``increment_epoch``."""

    def increment_epoch(self) -> None:
        """Record an epoch increment and invoke any registered callback."""
        self.epoch_increments += 1
        if self._events is not None:
            self._events.append(("increment_epoch", None))
        if self._on_increment is not None:
            self._on_increment()


class FakeWasmModule:
    """Wasmtime core module double exposing configurable import descriptors."""

    imports: tuple[Any, ...] = ()

    def __init__(self, engine: _BaseWasmEngine, raw: bytes) -> None:
        self.engine = engine
        self.raw = raw


class FakeWasiConfig:
    """Wasmtime WASI configuration double recording env, network, and preopen calls."""

    def __init__(self, *, events: list[tuple[str, Any]] | None = None) -> None:
        self._events = events
        self.inherited_env: bool = False
        self.inherited_network: bool | None = None
        self.preopened_dirs: list[tuple[str, str, bool]] = []
        self.env_pairs: list[tuple[str, str]] = []
        if self._events is not None:
            self._events.append(("wasi_init", None))

    def inherit_env(self) -> None:
        """Record host environment inheritance."""
        self.inherited_env = True
        if self._events is not None:
            self._events.append(("inherit_env", None))

    def inherit_network(self, allow: bool) -> None:
        """Record WASI network capability configuration."""
        self.inherited_network = allow
        if self._events is not None:
            self._events.append(("inherit_network", allow))

    def _set_env(self, pairs: Sequence[tuple[str, str]]) -> None:
        self.env_pairs = list(pairs)
        if self._events is not None:
            self._events.append(("env", self.env_pairs))

    env = property(fset=_set_env)

    def preopen_dir(self, host_path: str, guest_path: str, fs_mutable: bool = True) -> None:
        """Record a preopened directory mapping."""
        self.preopened_dirs.append((host_path, guest_path, fs_mutable))
        if self._events is not None:
            self._events.append(("preopen_dir", (host_path, guest_path, fs_mutable)))


class _BaseWasmStore:
    """Minimal Wasmtime store double with fuel and memory limits."""

    def __init__(
        self,
        engine: _BaseWasmEngine,
        *,
        events: list[tuple[str, Any]] | None = None,
        limit_failures: Iterator[int] | None = None,
    ) -> None:
        self.engine = engine
        self._events = events
        self._limit_failures = limit_failures
        self.fuel: int | None = None
        self.limits: dict[str, int] = {}
        self.epoch_deadline: int | None = None
        self.wasi_config: FakeWasiConfig | None = None
        self.wasi_http_enabled: bool = False

    def set_fuel(self, fuel: int) -> None:
        """Record the configured fuel budget."""
        self.fuel = fuel
        if self._events is not None:
            self._events.append(("set_fuel", fuel))

    def set_limits(self, *, memory_size: int, table_elements: int = -1) -> None:
        """Record the configured linear memory and table limits or raise a scripted failure."""
        if self._limit_failures is not None and next(self._limit_failures, None) is not None:
            msg = f"limits rejected {memory_size}"
            raise RuntimeError(msg)
        self.limits["memory_size"] = memory_size
        self.limits["table_elements"] = table_elements
        if self._events is not None:
            self._events.append(("set_limits", (memory_size, table_elements)))


class _EpochStoreMixin:
    """Mixin adding ``set_epoch_deadline`` to a store double."""

    epoch_deadline: int | None
    _events: list[tuple[str, Any]] | None

    def set_epoch_deadline(self, ticks: int) -> None:
        """Record the configured epoch deadline ticks."""
        self.epoch_deadline = ticks
        if self._events is not None:
            self._events.append(("set_epoch_deadline", ticks))


class _WasiStoreMixin:
    """Mixin adding ``set_wasi`` to a store double."""

    wasi_config: FakeWasiConfig | None
    _events: list[tuple[str, Any]] | None

    def set_wasi(self, wasi_cfg: FakeWasiConfig) -> None:
        """Record the attached WASI configuration."""
        self.wasi_config = wasi_cfg
        if self._events is not None:
            self._events.append(("set_wasi", wasi_cfg.inherited_env))


class _WasiHttpStoreMixin:
    """Mixin adding ``set_wasi_http`` to a store double."""

    wasi_http_enabled: bool
    _events: list[tuple[str, Any]] | None

    def set_wasi_http(self) -> None:
        """Record enabling WASI-HTTP on the store."""
        self.wasi_http_enabled = True
        if self._events is not None:
            self._events.append(("set_wasi_http", None))


class FakeWasmStore(_EpochStoreMixin, _WasiStoreMixin, _WasiHttpStoreMixin, _BaseWasmStore):
    """Full-featured Wasmtime store double supporting fuel, limits, epochs, WASI, and WASI-HTTP."""


class FakeWasmInstance:
    """Wasmtime core module instance double exposing configured exports."""

    def __init__(
        self,
        store: _BaseWasmStore,
        module: FakeWasmModule,
        imports: list[Any],
        *,
        exports: Mapping[str, Any] | None = None,
        exports_factory: Callable[[Any, Any], Mapping[str, Any]] | None = None,
        events: list[tuple[str, Any]] | None = None,
    ) -> None:
        self.store = store
        self.module = module
        self.imports = imports
        self._exports = dict(exports) if exports is not None else {}
        self._exports_factory = exports_factory
        if events is not None:
            events.append(("direct_instance", None))

    def exports(self, store: _BaseWasmStore) -> dict[str, Any]:
        """Return the export mapping for the given store."""
        if self._exports_factory is not None:
            return dict(self._exports_factory(store, self.module))
        return dict(self._exports)


class FakeWasmInstancePre:
    """Wasmtime pre-instantiated core module double."""

    def __init__(
        self,
        module: FakeWasmModule,
        *,
        exports: Mapping[str, Any] | None = None,
        exports_factory: Callable[[Any, Any], Mapping[str, Any]] | None = None,
        events: list[tuple[str, Any]] | None = None,
    ) -> None:
        self.module = module
        self._exports = exports
        self._exports_factory = exports_factory
        self._events = events

    def instantiate(self, store: _BaseWasmStore) -> FakeWasmInstance:
        """Instantiate the pre-linked module against ``store``."""
        if self._events is not None:
            self._events.append(("instance_pre_instantiate", None))
        return FakeWasmInstance(
            store,
            self.module,
            [],
            exports=self._exports,
            exports_factory=self._exports_factory,
            events=self._events,
        )


class FakeWasmLinker:
    """Wasmtime core linker double supporting WASI registration, pre-instantiation, and instantiation."""

    def __init__(
        self,
        engine: _BaseWasmEngine,
        *,
        exports: Mapping[str, Any] | None = None,
        exports_factory: Callable[[Any, Any], Mapping[str, Any]] | None = None,
        wasi_exports: Mapping[str, Any] | None = None,
        wasi_exports_factory: Callable[[Any, Any], Mapping[str, Any]] | None = None,
        events: list[tuple[str, Any]] | None = None,
    ) -> None:
        self.engine = engine
        self.defined_wasi: bool = False
        self._exports = exports
        self._exports_factory = exports_factory
        self._wasi_exports = wasi_exports if wasi_exports is not None else exports
        self._wasi_exports_factory = wasi_exports_factory if wasi_exports_factory is not None else exports_factory
        self._events = events

    def define_wasi(self) -> None:
        """Record WASI preview1 host linkage."""
        self.defined_wasi = True
        if self._events is not None:
            self._events.append(("define_wasi", None))

    def instantiate_pre(self, module: FakeWasmModule) -> FakeWasmInstancePre:
        """Pre-instantiate ``module`` using WASI exports when ``define_wasi`` was called."""
        if self._events is not None:
            self._events.append(("linker_instantiate_pre", self.defined_wasi))
        return FakeWasmInstancePre(
            module,
            exports=self._wasi_exports if self.defined_wasi else self._exports,
            exports_factory=self._wasi_exports_factory if self.defined_wasi else self._exports_factory,
            events=self._events,
        )

    def instantiate(self, store: _BaseWasmStore, module: FakeWasmModule) -> FakeWasmInstance:
        """Instantiate ``module`` against ``store`` via the linker."""
        if self._events is not None:
            self._events.append(("linker_instantiate", None))
        return FakeWasmInstance(
            store,
            module,
            [],
            exports=self._wasi_exports if self.defined_wasi else self._exports,
            exports_factory=self._wasi_exports_factory if self.defined_wasi else self._exports_factory,
            events=self._events,
        )


class FakeComponentType:
    """Component Model type descriptor double reporting component imports."""

    def __init__(
        self,
        raw: bytes = b"",
        *,
        imports_spec: Mapping[str, Any]
        | Mapping[bytes, Mapping[str, Any]]
        | Callable[[bytes], Mapping[str, Any]]
        | None = None,
    ) -> None:
        self._raw = raw
        self._imports_spec = imports_spec

    def imports(self, engine: _BaseWasmEngine) -> dict[str, Any]:
        """Return the component import mapping for ``engine``."""
        _ = engine
        spec = self._imports_spec
        if spec is None:
            return {}
        if callable(spec):
            return dict(spec(self._raw))
        if spec and isinstance(next(iter(spec)), bytes):
            by_bytes = cast("Mapping[bytes, Mapping[str, Any]]", spec)
            return dict(by_bytes[self._raw])
        by_name = cast("Mapping[str, Any]", spec)
        return dict(by_name)


class FakeComponent:
    """Component Model artifact double exposing an optional ``type`` descriptor."""

    def __init__(
        self,
        engine: _BaseWasmEngine,
        raw: bytes,
        *,
        imports_spec: Mapping[str, Any]
        | Mapping[bytes, Mapping[str, Any]]
        | Callable[[bytes], Mapping[str, Any]]
        | None = None,
        component_type: Any = _UNSET,
    ) -> None:
        self.engine = engine
        self.raw = raw
        if component_type == "missing":
            return
        if component_type is not _UNSET:
            self.type: Any = component_type
        else:
            self.type = FakeComponentType(raw, imports_spec=imports_spec)


class FakeComponentInstance:
    """Component Model instance double resolving top-level and ``iface#func`` exports."""

    def __init__(self, component_funcs: Mapping[str, Callable[..., Any]] | None = None) -> None:
        self._funcs: dict[str, Callable[..., Any]] = dict(component_funcs) if component_funcs is not None else {}

    def get_export_index(self, store: _BaseWasmStore, name: str, instance: Any = None) -> Any:
        """Resolve an export index for a top-level function, interface, or interface member."""
        _ = store
        if instance is None:
            prefix = f"{name}#"
            if any(key.startswith(prefix) for key in self._funcs):
                return ("iface", name)
            if name in self._funcs:
                return ("func", name)
            return None
        if isinstance(instance, tuple) and len(instance) == 2 and instance[0] == "iface":
            full_name = f"{instance[1]}#{name}"
            if full_name in self._funcs:
                return ("member", full_name)
        return None

    def get_func(self, store: _BaseWasmStore, name_or_index: Any) -> Callable[..., Any] | None:
        """Return the exported callable for a name or resolved export index."""
        _ = store
        if isinstance(name_or_index, str):
            return self._funcs.get(name_or_index)
        if isinstance(name_or_index, tuple) and len(name_or_index) == 2 and name_or_index[0] in {"func", "member"}:
            return self._funcs.get(name_or_index[1])
        return None


class _BaseComponentLinker:
    """Component Model linker double with WASI preview2 support."""

    def __init__(
        self,
        engine: _BaseWasmEngine,
        *,
        component_funcs: Mapping[str, Callable[..., Any]] | None = None,
        events: list[tuple[str, Any]] | None = None,
    ) -> None:
        self.engine = engine
        self.added_wasip2: bool = False
        self.added_wasi_http: bool = False
        self._component_funcs = component_funcs
        self._events = events

    def add_wasip2(self) -> None:
        """Record WASI preview2 host linkage."""
        self.added_wasip2 = True
        if self._events is not None:
            self._events.append(("add_wasip2", None))

    def instantiate(self, store: _BaseWasmStore, component: FakeComponent) -> FakeComponentInstance:
        """Instantiate ``component`` against ``store``."""
        _ = (store, component)
        if self._events is not None:
            self._events.append(("component_instantiate", None))
        return FakeComponentInstance(self._component_funcs)


class _WasiHttpComponentLinkerMixin:
    """Mixin adding ``add_wasi_http`` to a component linker double."""

    added_wasi_http: bool
    _events: list[tuple[str, Any]] | None

    def add_wasi_http(self) -> None:
        """Record WASI-HTTP host linkage."""
        self.added_wasi_http = True
        if self._events is not None:
            self._events.append(("add_wasi_http", None))


class FakeComponentLinker(_WasiHttpComponentLinkerMixin, _BaseComponentLinker):
    """Full-featured Component Model linker double supporting WASI preview2 and WASI-HTTP."""


def build_fake_wasmtime_module(
    *,
    epoch_interruption: bool = False,
    wasi: bool = False,
    wasi_http: bool = False,
    component: bool = False,
    on_increment: Callable[[], object] | None = None,
    set_limits_failures: int = 0,
    exports: Mapping[str, Any] | None = None,
    exports_factory: Callable[[Any, Any], Mapping[str, Any]] | None = None,
    linker_exports: Mapping[str, Any] | None = None,
    linker_exports_factory: Callable[[Any, Any], Mapping[str, Any]] | None = None,
    imports_spec: Sequence[Any] = (),
    component_imports: Mapping[str, Any]
    | Mapping[bytes, Mapping[str, Any]]
    | Callable[[bytes], Mapping[str, Any]]
    | None = None,
    component_type: Any = _UNSET,
    component_funcs: Mapping[str, Callable[..., Any]] | None = None,
    events: list[tuple[str, Any]] | None = None,
) -> SimpleNamespace:
    """Build a configurable drop-in ``wasmtime`` module namespace for tests.

    Args:
        epoch_interruption: Enable write-only ``Config.epoch_interruption``,
            ``Engine.increment_epoch``, and ``Store.set_epoch_deadline``.
        wasi: Expose ``WasiConfig``, ``Linker``, and ``Store.set_wasi``.
        wasi_http: Expose ``Store.set_wasi_http`` and ``component.Linker.add_wasi_http``.
        component: Expose a ``component`` sub-namespace with ``Component`` and ``Linker``.
        on_increment: Optional callback invoked on every ``Engine.increment_epoch``.
        set_limits_failures: Number of initial ``Store.set_limits`` calls that raise ``RuntimeError``.
        exports: Static export mapping for direct ``Instance.exports``.
        exports_factory: Factory producing exports for direct ``Instance.exports``.
        linker_exports: Optional override export mapping for ``Linker.instantiate``.
        linker_exports_factory: Optional factory producing exports for ``Linker.instantiate``.
        imports_spec: Tuple of import descriptors exposed on ``Module.imports``.
        component_imports: Static mapping, bytes-keyed mapping, or callable for ``Component.type.imports``.
        component_type: Override value for ``Component.type`` (use ``"missing"`` to omit the attribute).
        component_funcs: Exported component functions keyed by ``name`` or ``iface#name``.
        events: Optional list receiving ``(event_name, payload)`` tuples for lifecycle calls.

    Returns:
        A ``SimpleNamespace`` suitable for replacing ``vertebra.wasm._wasmtime`` or ``sys.modules["wasmtime"]``.
    """
    recorded_events: list[tuple[str, Any]] = events if events is not None else []
    epoch_interruption_writes: list[bool] = []
    limit_failures = iter(range(set_limits_failures))

    config_base: type[_BaseWasmConfig] = FakeWasmConfig if epoch_interruption else _BaseWasmConfig

    def _config_init(self: _BaseWasmConfig) -> None:
        _BaseWasmConfig.__init__(self, epoch_interruption_writes=epoch_interruption_writes)

    configured_config: type[Any] = type("_ConfiguredConfig", (config_base,), {"__init__": _config_init})

    engine_base: type[_BaseWasmEngine] = FakeWasmEngine if epoch_interruption else _BaseWasmEngine

    def _engine_init(self: _BaseWasmEngine, config: _BaseWasmConfig) -> None:
        _BaseWasmEngine.__init__(self, config, events=recorded_events, on_increment=on_increment)

    configured_engine: type[Any] = type("_ConfiguredEngine", (engine_base,), {"__init__": _engine_init})

    class _ConfiguredModule(FakeWasmModule):
        imports: tuple[Any, ...] = tuple(imports_spec)

    store_bases: list[type[Any]] = []
    if epoch_interruption:
        store_bases.append(_EpochStoreMixin)
    if wasi:
        store_bases.append(_WasiStoreMixin)
    if wasi_http:
        store_bases.append(_WasiHttpStoreMixin)
    store_bases.append(_BaseWasmStore)

    def _store_init(self: _BaseWasmStore, engine: _BaseWasmEngine) -> None:
        _BaseWasmStore.__init__(self, engine, events=recorded_events, limit_failures=limit_failures)

    configured_store: type[Any] = type("_ConfiguredStore", tuple(store_bases), {"__init__": _store_init})

    class _ConfiguredInstance(FakeWasmInstance):
        def __init__(self, store: _BaseWasmStore, module: FakeWasmModule, imports: list[Any]) -> None:
            super().__init__(
                store,
                module,
                imports,
                exports=exports,
                exports_factory=exports_factory,
                events=recorded_events,
            )

    namespace_kwargs: dict[str, Any] = {
        "Config": configured_config,
        "Engine": configured_engine,
        "Module": _ConfiguredModule,
        "Store": configured_store,
        "Instance": _ConfiguredInstance,
        "events": recorded_events,
        "epoch_interruption_writes": epoch_interruption_writes,
    }

    if wasi:

        class _ConfiguredWasiConfig(FakeWasiConfig):
            def __init__(self) -> None:
                super().__init__(events=recorded_events)

        effective_linker_exports = linker_exports if linker_exports is not None else exports
        effective_linker_factory = linker_exports_factory if linker_exports_factory is not None else exports_factory

        class _ConfiguredLinker(FakeWasmLinker):
            def __init__(self, engine: _BaseWasmEngine) -> None:
                super().__init__(
                    engine,
                    exports=exports,
                    exports_factory=exports_factory,
                    wasi_exports=effective_linker_exports,
                    wasi_exports_factory=effective_linker_factory,
                    events=recorded_events,
                )

        namespace_kwargs["WasiConfig"] = _ConfiguredWasiConfig
        namespace_kwargs["Linker"] = _ConfiguredLinker

    if component:

        class _ConfiguredComponent(FakeComponent):
            def __init__(self, engine: _BaseWasmEngine, raw: bytes) -> None:
                super().__init__(
                    engine,
                    raw,
                    imports_spec=component_imports,
                    component_type=component_type,
                )

        comp_linker_bases: list[type[Any]] = []
        if wasi_http:
            comp_linker_bases.append(_WasiHttpComponentLinkerMixin)
        comp_linker_bases.append(_BaseComponentLinker)

        def _comp_linker_init(self: _BaseComponentLinker, engine: _BaseWasmEngine) -> None:
            _BaseComponentLinker.__init__(
                self,
                engine,
                component_funcs=component_funcs,
                events=recorded_events,
            )

        configured_comp_linker: type[Any] = type(
            "_ConfiguredComponentLinker",
            tuple(comp_linker_bases),
            {"__init__": _comp_linker_init},
        )
        namespace_kwargs["component"] = SimpleNamespace(
            Component=_ConfiguredComponent,
            Linker=configured_comp_linker,
        )

    return SimpleNamespace(**namespace_kwargs)
