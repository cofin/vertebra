"""WebAssembly (WASI 0.2 Component Model) sandbox policy, module configuration, and plugin host."""

import inspect
import logging
import math
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal, cast, get_origin, is_typeddict

import msgspec

from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import (
    TypeCodecRegistry,
    decode_json,
    decode_msgpack,
    encode_json_into_arena,
    encode_msgpack_into_arena,
)
from vertebra.utils.validation import FrozenDict

__all__ = (
    "WASM_COMPONENT_MAGIC_HEADER",
    "WASM_MAGIC_HEADER",
    "WASMExecutionError",
    "WASMHttpEnvelope",
    "WASMHttpResponse",
    "WASMModuleConfig",
    "WASMPluginHost",
    "WASMSandboxPolicy",
)

WASM_MAGIC_HEADER: bytes = b"\x00asm\x01\x00\x00\x00"
WASM_COMPONENT_MAGIC_HEADER: bytes = b"\x00asm\x0d\x00\x01\x00"
_EPOCH_TICK_MS: int = 10
_EPOCH_IDLE_GRACE_S: float = 0.15
_DEFAULT_MAX_TABLE_ELEMENTS: int = 10_000
_WASI_IMPORT_MODULE: str = "wasi_snapshot_preview1"
_WASI_COMPONENT_IMPORT_PREFIX: str = "wasi:"
_WASI_HTTP_IMPORT_PREFIX: str = "wasi:http/"
_WASI_SOCKETS_IMPORT_PREFIX: str = "wasi:sockets/"
_logger = logging.getLogger(__name__)
_UNLOADED_WASMTIME: object = object()
_WASMTIME_LOCK = threading.Lock()
_wasmtime: Any = _UNLOADED_WASMTIME


class WASMExecutionError(RuntimeError):
    """Raised when a WebAssembly guest module traps or exceeds its fuel/memory budget."""


class WASMHttpEnvelope(msgspec.Struct, frozen=True, array_like=True):
    """Compact array-like WASI HTTP request envelope for zero-copy Wasm guest dispatch."""

    method: str
    path: str
    headers: list[tuple[str, str]] = msgspec.field(default_factory=list)
    body: bytes = b""


class WASMHttpResponse(msgspec.Struct, frozen=True, array_like=True):
    """Compact array-like WASI HTTP response envelope returned by Wasm guest handlers."""

    status: int = 200
    headers: list[tuple[str, str]] = msgspec.field(default_factory=list)
    body: bytes = b""


class WASMSandboxPolicy(msgspec.Struct, frozen=True, kw_only=True):
    """Capability-based WASI 0.2 sandbox policy for untrusted Wasm plugins and agent tools.

    ``allow_network``, ``allowed_preopen_dirs``, and ``env_vars`` widen guest privilege. A module
    registered with ``exports`` runs Python callables in-process with no WASI sandbox, so it
    rejects all three when the module is registered. A Wasmtime guest module accepts each one only
    when the installed runtime can enforce it.

    A Wasmtime guest given ``env_vars`` sees exactly those variables through WASI and none of the
    host process environment. Keys must be non-empty and contain neither ``=`` nor NUL, and values
    must not contain NUL.

    Each ``allowed_preopen_dirs`` entry must be an absolute path. Registration replaces it with its
    fully resolved path, and each call refuses to preopen a directory that no longer resolves to
    that path.

    ``max_fuel``, ``max_memory_bytes``, and ``epoch_timeout_ms`` bound resources and never grant
    privilege. A Wasmtime guest module enforces ``epoch_timeout_ms`` through epoch interruption, so
    a guest that runs past the budget traps. A Python callable registered through ``exports`` is
    never interrupted: the deadline is checked when it returns, and an overrun raises
    ``WASMExecutionError``.
    """

    max_memory_bytes: int = 64 * 1024 * 1024
    max_table_elements: int = _DEFAULT_MAX_TABLE_ELEMENTS
    max_fuel: int = 10_000_000
    epoch_timeout_ms: int = 500
    allow_network: bool = False
    allow_preopen_write: bool = False
    allowed_preopen_dirs: tuple[str, ...] = ()
    env_vars: dict[str, str] = msgspec.field(default_factory=FrozenDict)

    def __post_init__(self) -> None:
        if self.max_memory_bytes <= 0:
            msg = "max_memory_bytes must be > 0"
            raise ValueError(msg)
        if self.max_table_elements <= 0:
            msg = "max_table_elements must be > 0"
            raise ValueError(msg)
        if self.max_fuel <= 0:
            msg = "max_fuel must be > 0"
            raise ValueError(msg)
        if self.epoch_timeout_ms <= 0:
            msg = "epoch_timeout_ms must be > 0"
            raise ValueError(msg)
        for directory in self.allowed_preopen_dirs:
            if not Path(directory).is_absolute():
                msg = f"allowed_preopen_dirs entry {directory!r} must be an absolute path"
                raise ValueError(msg)
        frozen_env = FrozenDict(self.env_vars)
        for key, value in frozen_env.items():
            if not key or "=" in key or "\0" in key:
                msg = f"env_vars key {key!r} must be non-empty and contain neither '=' nor NUL"
                raise ValueError(msg)
            if "\0" in value:
                msg = f"env_vars value for {key!r} must not contain NUL"
                raise ValueError(msg)
        msgspec.structs.force_setattr(self, "env_vars", frozen_env)


class WASMModuleConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for a registered WebAssembly guest module."""

    name: str
    """Registered module name."""
    wasm_source: str | Path | bytes
    """Path to a ``.wasm`` file, or the module bytes."""
    policy: WASMSandboxPolicy | None = None
    """Sandbox policy of the module.

    ``None`` runs the module under the host policy. A policy of its own may only narrow the host
    policy when the host was given one.
    """

    def __post_init__(self) -> None:
        if isinstance(self.wasm_source, str):
            msgspec.structs.force_setattr(self, "wasm_source", Path(self.wasm_source))

    @staticmethod
    def is_component(wasm_bytes: bytes) -> bool:
        """Return True if ``wasm_bytes`` begins with the WebAssembly Component Model header."""
        return len(wasm_bytes) >= 8 and wasm_bytes[:8] == WASM_COMPONENT_MAGIC_HEADER

    @staticmethod
    def validate_binary(wasm_bytes: bytes) -> bool:
        """Return True if ``wasm_bytes`` begins with a core module or Component Model 8-byte header."""
        return len(wasm_bytes) >= 8 and wasm_bytes[:8] in (WASM_MAGIC_HEADER, WASM_COMPONENT_MAGIC_HEADER)

    def load_and_validate(self) -> bytes:
        """Load the Wasm binary from disk or memory and validate its 8-byte magic header."""
        raw = self.wasm_source.read_bytes() if isinstance(self.wasm_source, Path) else cast("bytes", self.wasm_source)
        if not self.validate_binary(raw):
            msg = f"Invalid WebAssembly binary header for module {self.name!r}"
            raise ValueError(msg)
        return raw


class WASMPluginHost:
    """Host registry and sandboxed executor for WASI 0.2 WebAssembly guest modules.

    A host policy is both the default and the ceiling for its modules. A module registered
    without a policy runs under the host policy, and a module policy that widens it raises
    ``ImproperConfigurationError`` at registration. A host created without a policy runs
    policy-less modules under ``WASMSandboxPolicy()`` and sets no ceiling.

    A guest module that imports WASI is always linked against a WASI context holding only what
    its policy grants: no environment variables beyond ``env_vars``, no preopened directories
    beyond ``allowed_preopen_dirs``, no arguments, and no host stdio. Writes to stdout and stderr
    succeed and are discarded.
    """

    __slots__ = (
        "_ceiling",
        "_close_generation",
        "_compiled_modules",
        "_compiling",
        "_default_policy",
        "_engines",
        "_host_exports",
        "_lock",
        "_modules",
        "_policies",
        "_tickers",
    )

    def __init__(self, policy: WASMSandboxPolicy | None = None) -> None:
        """Create a host whose optional policy is the default and the ceiling for its modules.

        Args:
            policy: Host sandbox policy. ``None`` sets no ceiling and runs policy-less modules
                under ``WASMSandboxPolicy()``.

        Raises:
            ImproperConfigurationError: If ``policy`` grants a widening field that no installed
                runtime can enforce.
        """
        if policy is not None:
            _require_wasi_support(policy)
            policy = msgspec.structs.replace(
                policy,
                allowed_preopen_dirs=tuple(str(Path(directory).resolve()) for directory in policy.allowed_preopen_dirs),
            )
        self._ceiling = policy
        self._default_policy = policy if policy is not None else WASMSandboxPolicy()
        self._lock = threading.Lock()
        self._modules: dict[str, WASMModuleConfig] = {}
        self._policies: dict[str, WASMSandboxPolicy] = {}
        self._host_exports: dict[tuple[str, str], Callable[..., Any]] = {}
        self._compiled_modules: dict[str, _CompiledArtifact] = {}
        self._engines: dict[tuple[bool, bool], Any] = {}
        self._tickers: dict[tuple[bool, bool], _EpochTicker] = {}
        self._compiling: dict[tuple[bool, bool], int] = {}
        self._close_generation = 0

    @property
    def registered_modules(self) -> tuple[str, ...]:
        """Return the names of all registered Wasm modules."""
        with self._lock:
            return tuple(self._modules.keys())

    def close(self) -> None:
        """Shut down all epoch ticker threads and clear host registries."""
        with self._lock:
            self._close_generation += 1
            tickers = list(self._tickers.values())
            self._tickers.clear()
            self._engines.clear()
            self._compiling.clear()
            self._compiled_modules.clear()
            self._host_exports.clear()
            self._modules.clear()
            self._policies.clear()
        for ticker in tickers:
            ticker.close()

    def unregister_module(self, name: str) -> None:
        """Remove a registered module and close any epoch ticker no longer referenced."""
        with self._lock:
            if name not in self._modules:
                msg = f"Wasm module {name!r} is not registered"
                raise KeyError(msg)
            del self._modules[name]
            self._policies.pop(name, None)
            self._clear_module_bindings(name)
            unused_tickers = self._collect_unused_tickers_locked()
        for ticker in unused_tickers:
            ticker.close()

    def register_module(
        self,
        config: WASMModuleConfig,
        *,
        exports: dict[str, Callable[..., Any]] | None = None,
    ) -> None:
        """Validate and register a WebAssembly module and its exported host/guest bindings.

        Re-registering an existing module name replaces its prior bindings atomically after
        validation and compilation succeed, clearing stale compiled artifacts or host exports.

        Args:
            config: Module configuration. A ``None`` policy inherits the host policy.
            exports: Python callables that stand in for guest exports. When given, the module
                runs in-process and no Wasmtime guest is compiled.

        Raises:
            ImproperConfigurationError: If the module policy widens the host policy, or the
                active runtime cannot enforce the effective policy.
            MissingDependencyError: If a guest module is registered without the ``wasmtime`` extra.
            WASMExecutionError: If the guest module fails to compile.
        """
        raw = config.load_and_validate()
        policy = self._effective_policy(config)
        if exports is not None:
            _validate_policy_support(policy, exports_mode=True)
            copied_exports = dict(exports)
            with self._lock:
                self._store_module(config, policy)
                self._clear_module_bindings(config.name)
                for export_name, fn in copied_exports.items():
                    self._host_exports[(config.name, export_name)] = fn
                unused_tickers = self._collect_unused_tickers_locked()
            for unused in unused_tickers:
                unused.close()
            return

        wt = _get_wasmtime()
        if wt is None:
            raise MissingDependencyError("wasmtime")

        is_component = WASMModuleConfig.is_component(raw)
        _validate_policy_support(policy, exports_mode=False, is_component=is_component)
        epoch_interruption = _has_runtime_attr(wt.Config, "epoch_interruption", instantiate_if_missing=True)
        engine_key, engine, ticker, generation = self._acquire_engine_for_compile(
            consume_fuel=True,
            epoch_interruption=epoch_interruption,
            module_name=config.name,
        )
        try:
            compiled_artifact = self._compile_artifact(
                config=config,
                policy=policy,
                raw=raw,
                is_component=is_component,
                engine=engine,
                ticker=ticker,
            )
        except BaseException:
            with self._lock:
                unused_tickers = self._release_compile_locked(engine_key, generation)
            for unused in unused_tickers:
                unused.close()
            raise
        closed_during_compile = False
        with self._lock:
            self._decrement_compile_locked(engine_key, generation)
            if self._close_generation != generation or self._engines.get(engine_key) is not engine:
                closed_during_compile = True
            else:
                self._store_module(config, policy)
                self._clear_module_bindings(config.name)
                self._compiled_modules[config.name] = compiled_artifact
            unused_tickers = self._collect_unused_tickers_locked()
        for unused in unused_tickers:
            unused.close()
        if closed_during_compile:
            msg = f"WASMPluginHost was closed while compiling module {config.name!r}"
            raise WASMExecutionError(msg)

    def get_module(self, name: str) -> WASMModuleConfig:
        """Retrieve a registered module configuration by name.

        Args:
            name: Registered module name.

        Returns:
            The configuration with ``policy`` set to the policy the module runs under.

        Raises:
            KeyError: If no module named ``name`` is registered.
        """
        with self._lock:
            if name not in self._modules:
                msg = f"Wasm module {name!r} is not registered"
                raise KeyError(msg)
            return self._modules[name]

    def call_export(
        self,
        module_name: str,
        export_name: str,
        *args: Any,
        fuel_cost: int = 100,
    ) -> Any:
        """Invoke an exported function under the module's configured fuel and memory budget."""
        policy, fn, compiled = self._lookup_call_target(module_name, export_name)
        if fn is not None:
            return self._invoke_host_export(policy, module_name, export_name, fn, *args, fuel_cost=fuel_cost)

        def _invoke(store: Any, instance: Any) -> Any:
            if compiled is not None and compiled.is_component:
                export_fn = self._resolve_component_export(instance, store, module_name, export_name)
                result = export_fn(store, *args)
                if hasattr(export_fn, "post_return"):
                    export_fn.post_return(store)
                return result
            exports_map = instance.exports(store)
            export_fn = self._resolve_export(exports_map, module_name, export_name)
            return export_fn(store, *args)

        return self._run_compiled_call(compiled, policy, module_name, export_name, _invoke)

    def call_json(
        self,
        module_name: str,
        export_name: str,
        payload: Any,
        *,
        return_type: Any = Any,
        fuel_cost: int = 100,
    ) -> Any:
        """Encode payload into the thread-local JSON arena and decode the guest response."""
        return self._call_encoded(
            module_name,
            export_name,
            payload,
            codec="json",
            return_type=return_type,
            fuel_cost=fuel_cost,
        )

    def call_msgpack(
        self,
        module_name: str,
        export_name: str,
        payload: Any,
        *,
        return_type: Any = Any,
        fuel_cost: int = 100,
    ) -> Any:
        """Encode payload into the thread-local MessagePack arena and decode the guest response."""
        return self._call_encoded(
            module_name,
            export_name,
            payload,
            codec="msgpack",
            return_type=return_type,
            fuel_cost=fuel_cost,
        )

    def dispatch_http(
        self,
        module_name: str,
        request: Any,
        *,
        export_name: str = "handle_http",
        fuel_cost: int = 100,
    ) -> WASMHttpResponse:
        """Dispatch an HTTP Request to a Wasm guest handler using a compact array_like MsgPack envelope."""
        method = str(getattr(request, "method", "GET"))
        path = str(getattr(request, "path", "/"))
        headers_obj = getattr(request, "headers", None)
        hdrs: list[tuple[str, str]] = (
            list(headers_obj.items()) if headers_obj is not None and hasattr(headers_obj, "items") else []
        )
        bv = getattr(request, "body_view", None)
        body_bytes = bytes(bv) if bv is not None else (getattr(request, "body", b"") or b"")
        envelope = WASMHttpEnvelope(method=method, path=path, headers=hdrs, body=body_bytes)
        res: WASMHttpResponse = self.call_msgpack(
            module_name,
            export_name,
            envelope,
            return_type=WASMHttpResponse,
            fuel_cost=fuel_cost,
        )
        return res

    def _acquire_engine_for_compile(
        self,
        *,
        consume_fuel: bool,
        epoch_interruption: bool,
        module_name: str,
    ) -> "tuple[tuple[bool, bool], Any, _EpochTicker | None, int]":
        """Return a shared Wasmtime engine and ticker while pinning an in-flight compile refcount."""
        wt = _get_wasmtime()
        if wt is None:
            raise MissingDependencyError("wasmtime")
        engine_key = (consume_fuel, epoch_interruption)
        with self._lock:
            start_generation = self._close_generation
            existing_engine = self._engines.get(engine_key)
            if existing_engine is not None:
                self._compiling[engine_key] = self._compiling.get(engine_key, 0) + 1
                return engine_key, existing_engine, self._tickers.get(engine_key), start_generation

        wt_cfg = wt.Config()
        wt_cfg.consume_fuel = consume_fuel
        if epoch_interruption:
            wt_cfg.epoch_interruption = True
        new_engine = wt.Engine(wt_cfg)
        new_ticker = (
            _EpochTicker(new_engine, f"vertebra-wasm-epoch-{module_name}")
            if epoch_interruption
            and hasattr(new_engine, "increment_epoch")
            and _has_runtime_attr(wt.Store, "set_epoch_deadline")
            else None
        )
        reused: tuple[tuple[bool, bool], Any, _EpochTicker | None, int] | None = None
        with self._lock:
            if self._close_generation == start_generation:
                existing_engine = self._engines.get(engine_key)
                if existing_engine is not None:
                    self._compiling[engine_key] = self._compiling.get(engine_key, 0) + 1
                    reused = (engine_key, existing_engine, self._tickers.get(engine_key), self._close_generation)
                else:
                    self._engines[engine_key] = new_engine
                    if new_ticker is not None:
                        self._tickers[engine_key] = new_ticker
                    self._compiling[engine_key] = self._compiling.get(engine_key, 0) + 1
                    return engine_key, new_engine, new_ticker, self._close_generation
        if new_ticker is not None:
            new_ticker.close()
        if reused is not None:
            return reused
        msg = f"WASMPluginHost was closed while compiling module {module_name!r}"
        raise WASMExecutionError(msg)

    def _decrement_compile_locked(self, engine_key: tuple[bool, bool], generation: int) -> None:
        if self._close_generation != generation:
            return
        remaining = self._compiling.get(engine_key, 0) - 1
        if remaining > 0:
            self._compiling[engine_key] = remaining
        else:
            self._compiling.pop(engine_key, None)

    def _release_compile_locked(self, engine_key: tuple[bool, bool], generation: int) -> "list[_EpochTicker]":
        self._decrement_compile_locked(engine_key, generation)
        return self._collect_unused_tickers_locked()

    def _collect_unused_tickers_locked(self) -> "list[_EpochTicker]":
        active_engine_ids = {id(compiled.engine) for compiled in self._compiled_modules.values()}
        active_tickers = {
            compiled.ticker for compiled in self._compiled_modules.values() if compiled.ticker is not None
        }
        unused: list[_EpochTicker] = []
        for key in list(self._engines):
            if self._compiling.get(key, 0) > 0:
                continue
            ticker = self._tickers.get(key)
            if ticker is not None:
                if ticker not in active_tickers:
                    unused.append(self._tickers.pop(key))
                    self._engines.pop(key, None)
            elif id(self._engines[key]) not in active_engine_ids:
                self._engines.pop(key, None)
        return unused

    @staticmethod
    def _compile_artifact(
        *,
        config: WASMModuleConfig,
        policy: WASMSandboxPolicy,
        raw: bytes,
        is_component: bool,
        engine: Any,
        ticker: "_EpochTicker | None",
    ) -> "_CompiledArtifact":
        wt = _get_wasmtime()
        if wt is None:
            msg = "wasmtime runtime is not loaded"
            raise RuntimeError(msg)
        instance_pre: Any = None
        component_linker: Any = None
        if is_component:
            try:
                component = wt.component.Component(engine, raw)
            except Exception as exc:
                msg = f"Failed to compile Wasm component {config.name!r}: {exc}"
                raise WASMExecutionError(msg) from exc
            import_names = _component_import_names(component, engine)
            imports_http = any(name.startswith(_WASI_HTTP_IMPORT_PREFIX) for name in import_names)
            imports_sockets = any(name.startswith(_WASI_SOCKETS_IMPORT_PREFIX) for name in import_names)
            imports_wasi = any(name.startswith(_WASI_COMPONENT_IMPORT_PREFIX) for name in import_names)
            if (imports_http or imports_sockets) and not policy.allow_network:
                msg = (
                    f"Wasm component {config.name!r} imports network WASI interfaces, "
                    "which WASMSandboxPolicy.allow_network=False forbids"
                )
                raise ImproperConfigurationError(msg)
            wasi_cls = getattr(wt, "WasiConfig", None)
            if imports_sockets and not _has_runtime_attr(wasi_cls, "inherit_network"):
                msg = (
                    f"Wasm component {config.name!r} imports wasi:sockets, which the active WASM runtime cannot enforce"
                )
                raise ImproperConfigurationError(msg)
            if imports_http and not _has_component_http_runtime():
                msg = f"Wasm component {config.name!r} imports wasi:http, which the active WASM runtime cannot enforce"
                raise ImproperConfigurationError(msg)
            if imports_wasi and not _has_component_wasi_runtime():
                msg = f"Wasm component {config.name!r} imports WASI, which the active WASM runtime cannot link"
                raise ImproperConfigurationError(msg)
            link_http = bool(policy.allow_network and _has_component_http_runtime())
            link_wasi = (
                imports_wasi
                or link_http
                or bool(policy.allowed_preopen_dirs or policy.env_vars or policy.allow_network)
            )
            component_linker = wt.component.Linker(engine)
            if link_wasi:
                component_linker.add_wasip2()
            if link_http:
                component_linker.add_wasi_http()
            artifact: Any = component
        else:
            try:
                module = wt.Module(engine, raw)
            except Exception as exc:
                msg = f"Failed to compile Wasm module {config.name!r}: {exc}"
                raise WASMExecutionError(msg) from exc
            imports_wasi = any(imported.module == _WASI_IMPORT_MODULE for imported in module.imports)
            if imports_wasi and not _has_wasi_runtime():
                msg = f"Wasm module {config.name!r} imports WASI, which the active WASM runtime cannot link"
                raise ImproperConfigurationError(msg)
            link_http = False
            link_wasi = imports_wasi or bool(policy.allowed_preopen_dirs or policy.env_vars or policy.allow_network)
            linker_cls = getattr(wt, "Linker", None)
            if _has_runtime_attr(linker_cls, "instantiate_pre"):
                linker = wt.Linker(engine)
                if link_wasi:
                    linker.define_wasi()
                try:
                    instance_pre = linker.instantiate_pre(module)
                except Exception as exc:
                    msg = f"Failed to pre-instantiate Wasm module {config.name!r}: {exc}"
                    raise WASMExecutionError(msg) from exc
            artifact = module
        return _CompiledArtifact(
            engine=engine,
            artifact=artifact,
            ticker=ticker,
            deadline_ticks=_epoch_deadline_ticks(policy.epoch_timeout_ms),
            link_wasi=link_wasi,
            is_component=is_component,
            link_http=link_http,
            instance_pre=instance_pre,
            component_linker=component_linker,
        )

    def _lookup_call_target(
        self,
        module_name: str,
        export_name: str,
    ) -> "tuple[WASMSandboxPolicy, Callable[..., Any] | None, _CompiledArtifact | None]":
        """Snapshot policy, host export callable, and compiled artifact under the registry lock."""
        with self._lock:
            if module_name not in self._modules:
                msg = f"Wasm module {module_name!r} is not registered"
                raise KeyError(msg)
            return (
                self._policies[module_name],
                self._host_exports.get((module_name, export_name)),
                self._compiled_modules.get(module_name),
            )

    def _run_compiled_call(
        self,
        compiled: "_CompiledArtifact | None",
        policy: WASMSandboxPolicy,
        module_name: str,
        export_name: str,
        runner: Callable[[Any, Any], Any],
    ) -> Any:
        """Configure a Store, WASI context, epoch deadline, and cached instantiation, then invoke ``runner``."""
        wt = _get_wasmtime()
        if compiled is None or wt is None:
            msg = f"Export {export_name!r} not found in Wasm module {module_name!r}"
            raise WASMExecutionError(msg)

        try:
            store = wt.Store(compiled.engine)
            store.set_fuel(policy.max_fuel)
            store.set_limits(
                memory_size=policy.max_memory_bytes,
                table_elements=policy.max_table_elements,
            )

            if compiled.link_wasi:
                wasi_cfg = self._build_wasi_config(module_name, policy)
                store.set_wasi(wasi_cfg)
            if compiled.link_http:
                store.set_wasi_http()

            if compiled.ticker is not None:
                store.set_epoch_deadline(compiled.deadline_ticks)
                compiled.ticker.acquire()
            try:
                if compiled.is_component:
                    instance = compiled.component_linker.instantiate(store, compiled.artifact)
                elif compiled.instance_pre is not None:
                    instance = compiled.instance_pre.instantiate(store)
                elif compiled.link_wasi:
                    linker = wt.Linker(compiled.engine)
                    linker.define_wasi()
                    instance = linker.instantiate(store, compiled.artifact)
                else:
                    instance = wt.Instance(store, compiled.artifact, [])
                return runner(store, instance)
            finally:
                if compiled.ticker is not None:
                    compiled.ticker.release()
        except WASMExecutionError:
            raise
        except Exception as exc:
            msg = f"Wasm execution failed in {module_name!r}.{export_name!r}: {exc}"
            raise WASMExecutionError(msg) from exc

    def _call_compiled_bytes(
        self,
        compiled: "_CompiledArtifact | None",
        policy: WASMSandboxPolicy,
        module_name: str,
        export_name: str,
        payload_bytes: bytes,
    ) -> Any:
        """Invoke a compiled guest export with serialized bytes, using owned-v1 linear memory when exported."""

        def _invoke(store: Any, instance: Any) -> Any:
            if compiled is not None and compiled.is_component:
                export_fn = self._resolve_component_export(instance, store, module_name, export_name)
                result = export_fn(store, payload_bytes)
                if hasattr(export_fn, "post_return"):
                    export_fn.post_return(store)
                return result
            exports_map = instance.exports(store)
            export_fn = self._resolve_export(exports_map, module_name, export_name)
            memory = _get_export_optional(exports_map, "memory")
            alloc_fn = _get_export_optional(exports_map, "alloc")
            free_fn = _get_export_optional(exports_map, "free")
            if memory is not None and callable(alloc_fn) and callable(free_fn):
                return _call_linear_memory_owned(
                    store,
                    memory,
                    alloc_fn,
                    free_fn,
                    policy,
                    export_name,
                    export_fn,
                    payload_bytes,
                )
            return export_fn(store, payload_bytes)

        return self._run_compiled_call(compiled, policy, module_name, export_name, _invoke)

    def _call_encoded(
        self,
        module_name: str,
        export_name: str,
        payload: Any,
        *,
        codec: Literal["json", "msgpack"],
        return_type: Any,
        fuel_cost: int,
    ) -> Any:
        """Encode payload into the thread-local arena, invoke host or guest export, and decode the response."""
        mv = encode_json_into_arena(payload) if codec == "json" else encode_msgpack_into_arena(payload)
        arena_buf = mv.obj
        raw_out_view: memoryview | None = None
        try:
            policy, fn, compiled = self._lookup_call_target(module_name, export_name)
            if len(mv) > policy.max_memory_bytes:
                msg = f"Wasm payload size {len(mv)} exceeds max_memory_bytes ({policy.max_memory_bytes})"
                raise WASMExecutionError(msg)

            if fn is not None:
                raw_out = self._invoke_host_export(policy, module_name, export_name, fn, mv, fuel_cost=fuel_cost)
                if isinstance(raw_out, memoryview) and raw_out.obj is arena_buf:
                    raw_out_view = raw_out
                if isinstance(raw_out, bytes | bytearray | memoryview):
                    result = TypeCodecRegistry.compile(return_type).decode_buffer(raw_out, format=codec)
                elif codec == "json" and isinstance(raw_out, str):
                    result = decode_json(raw_out, type=return_type)
                else:
                    result = _coerce_return_value(raw_out, return_type)
            else:
                raw_res = self._call_compiled_bytes(compiled, policy, module_name, export_name, bytes(mv))
                if isinstance(raw_res, bytes | bytearray | memoryview):
                    result = TypeCodecRegistry.compile(return_type).decode_buffer(raw_res, format=codec)
                elif codec == "json":
                    result = decode_json(raw_res if isinstance(raw_res, str) else str(raw_res), type=return_type)
                else:
                    result = decode_msgpack(bytes(raw_res), type=return_type)
            return _detach_arena_view(result, arena_buf, return_type)
        finally:
            if raw_out_view is not None:
                raw_out_view.release()
            mv.release()

    def _effective_policy(self, config: WASMModuleConfig) -> WASMSandboxPolicy:
        """Resolve the policy a module runs under and reject one that widens the host policy.

        Each preopen directory is replaced with its fully resolved path, so the path checked
        against the host ceiling is the path that ``call_export`` preopens. An inherited host
        policy is checked too, which catches a host directory swapped for a symlink after the
        host was created.

        Args:
            config: Module configuration being registered.

        Returns:
            The module's own policy, or the host default when it has none, with resolved
            preopen directories.

        Raises:
            ImproperConfigurationError: If a preopen directory does not exist, or the module
                policy widens the host policy.
        """
        policy = config.policy if config.policy is not None else self._default_policy
        if policy.allowed_preopen_dirs:
            resolved: list[str] = []
            for directory in policy.allowed_preopen_dirs:
                try:
                    resolved.append(str(Path(directory).resolve(strict=True)))
                except OSError as exc:
                    msg = f"Wasm module {config.name!r} preopen directory {directory!r} does not exist"
                    raise ImproperConfigurationError(msg) from exc
            policy = msgspec.structs.replace(policy, allowed_preopen_dirs=tuple(resolved))
        if self._ceiling is not None:
            widened = _widened_fields(policy, self._ceiling)
            if widened:
                fields = ", ".join(f"WASMSandboxPolicy.{name}" for name in widened)
                msg = f"Wasm module {config.name!r} policy widens the host policy: {fields}"
                raise ImproperConfigurationError(msg)
        return policy

    def _store_module(self, config: WASMModuleConfig, policy: WASMSandboxPolicy) -> None:
        """Record a registered module with the policy it runs under.

        Args:
            config: Module configuration being registered.
            policy: Effective policy of the module.
        """
        self._modules[config.name] = msgspec.structs.replace(config, policy=policy)
        self._policies[config.name] = policy

    def _clear_module_bindings(self, name: str) -> None:
        """Remove any prior compiled artifact and host-export bindings registered for ``name``."""
        self._compiled_modules.pop(name, None)
        stale_keys = [key for key in self._host_exports if key[0] == name]
        for key in stale_keys:
            del self._host_exports[key]

    def _policy(self, name: str) -> WASMSandboxPolicy:
        """Return the effective policy of a registered module.

        Args:
            name: Registered module name.

        Returns:
            The policy the module runs under.

        Raises:
            KeyError: If no module named ``name`` is registered.
        """
        with self._lock:
            if name not in self._modules:
                msg = f"Wasm module {name!r} is not registered"
                raise KeyError(msg)
            return self._policies[name]

    def _check_preopen_dir(self, module_name: str, preopen_dir: str) -> None:
        """Refuse a preopen directory that moved since registration.

        ``preopen_dir`` is the fully resolved path stored at registration. It must still resolve
        to itself and, when the host has a ceiling, sit inside a host directory. wasmtime-py opens
        preopens by path only, so this check narrows the window for a symlink swap to the time
        between the check and wasmtime opening the directory.

        Args:
            module_name: Registered module name, used in error messages.
            preopen_dir: Resolved preopen directory of the module.

        Raises:
            WASMExecutionError: If the directory is gone, resolves elsewhere, or leaves the ceiling.
        """
        stored = Path(preopen_dir)
        try:
            current = stored.resolve(strict=True)
        except OSError:
            current = None
        contained = self._ceiling is None or any(
            stored.is_relative_to(allowed) for allowed in self._ceiling.allowed_preopen_dirs
        )
        if current != stored or not contained:
            msg = (
                f"Wasm module {module_name!r} preopen directory {preopen_dir!r} no longer resolves "
                "to a directory inside its policy"
            )
            raise WASMExecutionError(msg)

    @staticmethod
    def _invoke_host_export(
        policy: WASMSandboxPolicy,
        module_name: str,
        export_name: str,
        fn: Callable[..., Any],
        *args: Any,
        fuel_cost: int,
    ) -> Any:
        """Run a Python host-export callable under the module's fuel and deadline budget.

        The callable is never interrupted. The deadline is checked when it returns,
        which matches how Wasmtime handles time spent inside host functions.

        Args:
            policy: Sandbox policy of the registered module.
            module_name: Registered module name, used in error messages.
            export_name: Export name, used in error messages.
            fn: Python callable registered through ``exports``.
            *args: Positional arguments forwarded to ``fn``.
            fuel_cost: Declared fuel cost of the call.

        Returns:
            The callable's return value.

        Raises:
            WASMExecutionError: If ``fuel_cost`` exceeds ``policy.max_fuel`` or the
                call runs longer than ``policy.epoch_timeout_ms``.
        """
        if fuel_cost > policy.max_fuel:
            msg = f"Wasm module {module_name!r} exceeded max_fuel budget ({fuel_cost} > {policy.max_fuel})"
            raise WASMExecutionError(msg)
        started_ns = time.monotonic_ns()
        result = fn(*args)
        elapsed_ns = time.monotonic_ns() - started_ns
        if elapsed_ns > policy.epoch_timeout_ms * 1_000_000:
            msg = (
                f"Wasm module {module_name!r} export {export_name!r} exceeded epoch_timeout_ms "
                f"({elapsed_ns / 1_000_000:.1f} ms > {policy.epoch_timeout_ms} ms)"
            )
            raise WASMExecutionError(msg)
        return result

    def _build_wasi_config(self, module_name: str, policy: WASMSandboxPolicy) -> Any:
        """Build an isolated ``WasiConfig`` populated solely from ``policy``."""
        wt = _get_wasmtime()
        if wt is None:
            raise MissingDependencyError("wasmtime")
        wasi_cfg = wt.WasiConfig()
        if policy.allow_network and _has_runtime_attr(wasi_cfg, "inherit_network"):
            wasi_cfg.inherit_network(True)
        if policy.env_vars:
            wasi_cfg.env = list(policy.env_vars.items())
        for index, preopen_dir in enumerate(policy.allowed_preopen_dirs):
            self._check_preopen_dir(module_name, preopen_dir)
            _preopen_wasi_dir(wasi_cfg, preopen_dir, f"/preopen/{index}", writable=policy.allow_preopen_write)
        return wasi_cfg

    @staticmethod
    def _resolve_export(exports_map: Any, module_name: str, export_name: str) -> Any:
        if export_name not in exports_map:
            msg = f"Export {export_name!r} not found in Wasm module {module_name!r}"
            raise WASMExecutionError(msg)
        return exports_map[export_name]

    @staticmethod
    def _resolve_component_export(instance: Any, store: Any, module_name: str, export_name: str) -> Any:
        """Resolve a top-level or ``iface#func`` export on an instantiated component."""
        if "#" in export_name:
            interface_name, member_name = export_name.split("#", 1)
            interface_idx = instance.get_export_index(store, interface_name)
            if interface_idx is None:
                msg = f"Export {export_name!r} not found in Wasm component {module_name!r}"
                raise WASMExecutionError(msg)
            member_idx = instance.get_export_index(store, member_name, interface_idx)
            if member_idx is None:
                msg = f"Export {export_name!r} not found in Wasm component {module_name!r}"
                raise WASMExecutionError(msg)
            export_fn = instance.get_func(store, member_idx)
        else:
            export_fn = instance.get_func(store, export_name)
        if export_fn is None:
            msg = f"Export {export_name!r} not found in Wasm component {module_name!r}"
            raise WASMExecutionError(msg)
        return export_fn


class _EpochTicker:
    """Advance one shared Wasmtime engine's epoch at a fixed tick while calls are in flight.

    The ticker thread starts on the first in-flight call, stays warm across a bounded
    idle grace window (``<= 200 ms``) so burst traffic reuses one OS thread, and exits
    when the grace window expires or ``close()`` is called.
    """

    __slots__ = ("_active", "_closed", "_cond", "_engine", "_idle_grace_s", "_name", "_thread")

    def __init__(
        self,
        engine: Any,
        name: str,
        *,
        idle_grace_s: float = _EPOCH_IDLE_GRACE_S,
    ) -> None:
        """Bind the ticker to one shared Wasmtime engine.

        Args:
            engine: Wasmtime engine compiled with epoch interruption enabled.
            name: Thread name, ``vertebra-wasm-epoch-<module name>``.
            idle_grace_s: Maximum idle grace duration in seconds before the thread exits.
        """
        self._engine = engine
        self._name = name
        self._idle_grace_s = idle_grace_s
        self._cond = threading.Condition(threading.Lock())
        self._active = 0
        self._closed = False
        self._thread: threading.Thread | None = None

    def acquire(self) -> None:
        """Register an in-flight call and start or wake the ticker thread."""
        with self._cond:
            if self._closed:
                msg = "Wasm epoch ticker is closed"
                raise WASMExecutionError(msg)
            if self._thread is None or not self._thread.is_alive():
                thread = threading.Thread(target=self._run, name=self._name, daemon=True)
                thread.start()
                self._thread = thread
            was_idle = self._active == 0
            self._active += 1
            if was_idle:
                self._cond.notify_all()

    def release(self) -> None:
        """Unregister an in-flight call."""
        with self._cond:
            if self._active > 0:
                self._active -= 1
                if self._active == 0:
                    self._cond.notify_all()

    def close(self, timeout: float = 1.0) -> None:
        """Mark the ticker closed, bump the epoch for active calls, and stop once drained."""
        with self._cond:
            self._closed = True
            has_active = self._active > 0
            self._cond.notify_all()
            thread = self._thread
        if has_active:
            self._engine.increment_epoch()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=timeout)

    def _run(self) -> None:
        """Increment the engine epoch at a fixed interval while active, then exit after idle grace."""
        tick_seconds = _EPOCH_TICK_MS / 1000
        idle_since: float | None = None
        next_tick: float | None = None
        try:
            while True:
                with self._cond:
                    if self._closed and self._active == 0:
                        if self._thread is threading.current_thread():
                            self._thread = None
                        return
                    if self._active > 0:
                        idle_since = None
                        now = time.monotonic()
                        if next_tick is None:
                            next_tick = now + tick_seconds
                        wait_s = next_tick - now
                        if wait_s > 0:
                            self._cond.wait(timeout=wait_s)
                            continue
                        next_tick = now + tick_seconds
                        should_tick = True
                    else:
                        next_tick = None
                        now = time.monotonic()
                        if idle_since is None:
                            idle_since = now
                        remaining = self._idle_grace_s - (now - idle_since)
                        if remaining <= 0:
                            if self._thread is threading.current_thread():
                                self._thread = None
                            return
                        self._cond.wait(timeout=remaining)
                        continue
                if should_tick:
                    self._engine.increment_epoch()
        finally:
            with self._cond:
                if self._thread is threading.current_thread():
                    self._thread = None


class _CompiledArtifact(msgspec.Struct, frozen=True, kw_only=True):
    """Compiled Wasmtime module or component together with its runtime linking metadata."""

    engine: Any
    artifact: Any
    ticker: _EpochTicker | None
    link_wasi: bool
    is_component: bool
    link_http: bool
    deadline_ticks: int = 0
    instance_pre: Any = None
    component_linker: Any = None


def _supports_kwarg(target: Any, method_name: str, kwarg_name: str) -> bool:
    """Return True if ``target.<method_name>`` accepts keyword argument ``kwarg_name``."""
    method = None if target is None else getattr(target, method_name, None)
    if not callable(method):
        return False
    try:
        params = inspect.signature(method).parameters
    except (TypeError, ValueError):
        return True
    param = params.get(kwarg_name)
    if param is not None and param.kind is not inspect.Parameter.POSITIONAL_ONLY:
        return True
    return any(candidate.kind == inspect.Parameter.VAR_KEYWORD for candidate in params.values())


def _epoch_deadline_ticks(epoch_timeout_ms: int) -> int:
    """Compute per-call epoch deadline ticks with one extra guard tick."""
    return math.ceil(epoch_timeout_ms / _EPOCH_TICK_MS) + 1


def _coerce_return_value(raw_out: Any, return_type: Any) -> Any:
    """Convert ``raw_out`` to ``return_type`` without invoking ``isinstance`` on generics or TypedDict."""
    if return_type is Any:
        return raw_out
    if (
        isinstance(return_type, type)
        and get_origin(return_type) is None
        and not (return_type is int and isinstance(raw_out, bool))
        and not is_typeddict(return_type)
    ):
        typing_ext = sys.modules.get("typing_extensions")
        ext_is_typeddict = getattr(typing_ext, "is_typeddict", None) if typing_ext is not None else None
        if not (callable(ext_is_typeddict) and ext_is_typeddict(return_type)) and isinstance(raw_out, return_type):
            return raw_out
    return msgspec.convert(raw_out, type=return_type)


def _get_export_optional(exports_map: Any, name: str) -> Any:
    """Return an optional named export from a Wasmtime ``InstanceExports`` or mapping."""
    if hasattr(exports_map, "get"):
        return exports_map.get(name)
    if name in exports_map:
        return exports_map[name]
    return None


def _assert_memory_range(memory: Any, store: Any, policy: WASMSandboxPolicy, ptr: int, length: int, label: str) -> None:
    """Validate that ``[ptr, ptr + length)`` lies within linear memory and ``policy.max_memory_bytes``."""
    data_len = int(memory.data_len(store))
    if data_len > policy.max_memory_bytes:
        msg = f"WebAssembly memory ({data_len}) exceeds max_memory_bytes ({policy.max_memory_bytes})"
        raise WASMExecutionError(msg)
    if ptr < 0 or length < 0 or ptr + length > data_len:
        msg = f"Invalid WebAssembly {label} memory range ({ptr}, {length})"
        raise WASMExecutionError(msg)


def _unpack_result_pointer(raw_result: Any, export_name: str) -> tuple[int, int]:
    """Unpack an ``owned-v1`` packed i64 ``(out_ptr << 32) | out_len`` return value."""
    if isinstance(raw_result, bool) or not isinstance(raw_result, int):
        msg = f"Export {export_name!r} must return a packed i64 pointer/length"
        raise WASMExecutionError(msg)
    packed = raw_result & 0xFFFF_FFFF_FFFF_FFFF
    return (packed >> 32) & 0xFFFF_FFFF, packed & 0xFFFF_FFFF


def _call_linear_memory_owned(
    store: Any,
    memory: Any,
    alloc_fn: Callable[..., Any],
    free_fn: Callable[..., Any],
    policy: WASMSandboxPolicy,
    export_name: str,
    export_fn: Callable[..., Any],
    payload_bytes: bytes,
) -> bytes:
    """Invoke a core Wasm export using the ``owned-v1`` linear-memory ABI with guaranteed cleanup."""
    in_len = len(payload_bytes)
    in_ptr = 0
    input_allocated = False
    out_ptr = 0
    out_len = 0
    should_free_out = False
    succeeded = False

    try:
        if in_len > 0:
            in_ptr = int(alloc_fn(store, in_len)) & 0xFFFF_FFFF
            _assert_memory_range(memory, store, policy, in_ptr, in_len, "input")
            input_allocated = True
            memory.write(store, payload_bytes, in_ptr)

        raw_result = export_fn(store, in_ptr, in_len)
        out_ptr, out_len = _unpack_result_pointer(raw_result, export_name)
        _assert_memory_range(memory, store, policy, out_ptr, out_len, "output")

        aliases_input = False
        if input_allocated and out_len > 0:
            in_end = in_ptr + in_len
            out_end = out_ptr + out_len
            if out_ptr < in_end and in_ptr < out_end:
                if out_ptr == in_ptr and out_len <= in_len:
                    aliases_input = True
                else:
                    msg = (
                        f"WebAssembly output range ({out_ptr}, {out_len}) partially intersects "
                        f"input range ({in_ptr}, {in_len})"
                    )
                    raise WASMExecutionError(msg)

        if out_len > 0 and not aliases_input:
            should_free_out = True

        output = b"" if out_len == 0 else bytes(memory.read(store, out_ptr, out_ptr + out_len))
        succeeded = True
        return output
    finally:
        free_error: Exception | None = None
        if should_free_out:
            try:
                free_fn(store, out_ptr, out_len)
            except Exception as exc:
                if not succeeded:
                    _logger.warning(
                        "Wasm free() failed for output buffer while unwinding %r",
                        export_name,
                        exc_info=True,
                    )
                else:
                    free_error = exc
        if input_allocated:
            try:
                free_fn(store, in_ptr, in_len)
            except Exception as exc:
                if not succeeded or free_error is not None:
                    _logger.warning(
                        "Wasm free() failed for input buffer while unwinding %r",
                        export_name,
                        exc_info=True,
                    )
                else:
                    free_error = exc
        if free_error is not None:
            raise free_error


def _get_wasmtime() -> Any | None:
    """Lazily import and cache ``wasmtime`` and ``wasmtime.component`` on first runtime use."""
    global _wasmtime
    if _wasmtime is _UNLOADED_WASMTIME:
        with _WASMTIME_LOCK:
            if _wasmtime is _UNLOADED_WASMTIME:
                mod = import_optional("wasmtime")
                if mod is not None:
                    import_optional("wasmtime.component")
                _wasmtime = mod
    return _wasmtime


def _preopen_wasi_dir(wasi_cfg: Any, host_path: str, guest_path: str, *, writable: bool) -> None:
    """Preopen ``host_path`` at sanitized ``guest_path`` with read-only permissions unless ``writable`` is True."""
    wt = _get_wasmtime()
    dir_perms_cls = None if wt is None else getattr(wt, "DirPerms", None)
    file_perms_cls = None if wt is None else getattr(wt, "FilePerms", None)
    if dir_perms_cls is not None and file_perms_cls is not None:
        dir_perms = dir_perms_cls.READ_WRITE if writable else dir_perms_cls.READ_ONLY
        file_perms = file_perms_cls.READ_WRITE if writable else file_perms_cls.READ_ONLY
        wasi_cfg.preopen_dir(host_path, guest_path, dir_perms, file_perms)
        return
    wasi_cfg.preopen_dir(host_path, guest_path, fs_mutable=writable)


def _detach_arena_view(result: Any, arena_buf: Any, return_type: Any) -> Any:
    """Copy a returned memoryview aliasing ``arena_buf`` so releasing the arena view never invalidates it."""
    if isinstance(result, memoryview) and result.obj is arena_buf:
        copied = bytes(result)
        result.release()
        return memoryview(copied) if return_type is memoryview else copied
    return result


def _has_runtime_attr(target: Any, attr: str, *, instantiate_if_missing: bool = False) -> bool:
    """Return True if ``target`` (or a zero-arg instance when requested) exposes ``attr``."""
    if target is None:
        return False
    if hasattr(target, attr):
        return True
    if instantiate_if_missing and callable(target):
        try:
            return hasattr(target(), attr)
        except (TypeError, ValueError, AttributeError, RuntimeError):
            return False
    return False


def _component_import_names(component: Any, engine: Any) -> tuple[str, ...]:
    """Return all declared import names of a compiled Component Model artifact.

    Args:
        component: Compiled ``wasmtime.component.Component`` instance.
        engine: Active ``wasmtime.Engine`` instance.

    Returns:
        Tuple of declared component import interface names.

    Raises:
        ImproperConfigurationError: If ``component.type.imports`` is unavailable or not callable.
    """
    component_type = getattr(component, "type", None)
    imports_fn = getattr(component_type, "imports", None)
    if component_type is None or not callable(imports_fn):
        msg = "Component import introspection requires wasmtime.component Component.type.imports"
        raise ImproperConfigurationError(msg)
    raw_imports: Any = imports_fn(engine)
    if isinstance(raw_imports, dict):
        return tuple(raw_imports.keys())
    return tuple(raw_imports)


def _has_wasi_runtime() -> bool:
    """Return True if the active runtime can build a WASI context and link it into a guest."""
    wt = _get_wasmtime()
    if wt is None:
        return False
    return (
        _has_runtime_attr(wt, "WasiConfig")
        and _has_runtime_attr(getattr(wt, "Linker", None), "define_wasi")
        and _has_runtime_attr(getattr(wt, "Store", None), "set_wasi")
    )


def _has_component_runtime() -> bool:
    """Return True if the active runtime exposes Component Model compilation and linking."""
    wt = _get_wasmtime()
    if wt is None:
        return False
    component_mod = getattr(wt, "component", None)
    if component_mod is None:
        return False
    linker_cls = getattr(component_mod, "Linker", None)
    return _has_runtime_attr(component_mod, "Component") and _has_runtime_attr(linker_cls, "instantiate")


def _has_component_wasi_runtime() -> bool:
    """Return True if the active runtime can link WASI 0.2 contexts into Component Model guests."""
    if not _has_component_runtime():
        return False
    wt = _get_wasmtime()
    component_mod = getattr(wt, "component", None)
    linker_cls = getattr(component_mod, "Linker", None)
    return (
        _has_runtime_attr(linker_cls, "add_wasip2")
        and _has_runtime_attr(wt, "WasiConfig")
        and _has_runtime_attr(getattr(wt, "Store", None), "set_wasi")
    )


def _has_component_http_runtime() -> bool:
    """Return True if the active runtime can link WASI HTTP into Component Model guests."""
    if not _has_component_wasi_runtime():
        return False
    wt = _get_wasmtime()
    component_mod = getattr(wt, "component", None)
    linker_cls = getattr(component_mod, "Linker", None)
    return _has_runtime_attr(linker_cls, "add_wasi_http") and _has_runtime_attr(
        getattr(wt, "Store", None), "set_wasi_http"
    )


def _check_wasi_capabilities(
    policy: WASMSandboxPolicy,
    *,
    allow_network_ok: bool,
    preopen_ok: bool,
    env_ok: bool,
) -> None:
    """Raise ImproperConfigurationError if any widening field in ``policy`` lacks runtime support."""
    if policy.allow_network and not allow_network_ok:
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.allow_network=True"
        raise ImproperConfigurationError(msg)
    if policy.allowed_preopen_dirs and not preopen_ok:
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.allowed_preopen_dirs"
        raise ImproperConfigurationError(msg)
    if policy.env_vars and not env_ok:
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.env_vars"
        raise ImproperConfigurationError(msg)


def _require_wasi_support(policy: WASMSandboxPolicy) -> None:
    """Fail closed when the active runtime cannot enforce a widening field the policy grants.

    ``allow_network=True`` needs either WASI ``WasiConfig.inherit_network`` or Component Model
    WASI HTTP support; ``allowed_preopen_dirs`` needs ``WasiConfig.preopen_dir``; ``env_vars``
    needs the ``WasiConfig.env`` setter. Each also needs either preview1 WASI linking or WASI 0.2
    component linking. Without ``wasmtime`` every widening field is rejected.

    Args:
        policy: Sandbox policy to check.

    Raises:
        ImproperConfigurationError: If the runtime cannot enforce a granted widening field.
    """
    wt = _get_wasmtime()
    wasi_cls = None if wt is None else getattr(wt, "WasiConfig", None)
    has_core_wasi = _has_wasi_runtime()
    has_any_wasi = has_core_wasi or _has_component_wasi_runtime()
    _check_wasi_capabilities(
        policy,
        allow_network_ok=(has_any_wasi and _has_runtime_attr(wasi_cls, "inherit_network"))
        or _has_component_http_runtime(),
        preopen_ok=has_any_wasi and _has_runtime_attr(wasi_cls, "preopen_dir"),
        env_ok=has_any_wasi and _has_runtime_attr(wasi_cls, "env"),
    )


def _widened_fields(policy: WASMSandboxPolicy, ceiling: WASMSandboxPolicy) -> list[str]:
    """Return the names of the fields in which ``policy`` grants more than ``ceiling``.

    A numeric limit widens when it is larger. ``allow_network`` widens when the ceiling forbids
    it. ``allowed_preopen_dirs`` widens when a directory is not inside a ceiling directory; both
    policies hold resolved paths by the time this runs. ``env_vars`` widens when it holds a key
    the ceiling does not; values of allowed keys may differ.

    Args:
        policy: Module policy being registered, with resolved preopen directories.
        ceiling: Host policy, with resolved preopen directories.

    Returns:
        Widened field names in declaration order.
    """
    checks = (
        ("max_memory_bytes", policy.max_memory_bytes > ceiling.max_memory_bytes),
        ("max_table_elements", policy.max_table_elements > ceiling.max_table_elements),
        ("max_fuel", policy.max_fuel > ceiling.max_fuel),
        ("epoch_timeout_ms", policy.epoch_timeout_ms > ceiling.epoch_timeout_ms),
        ("allow_network", policy.allow_network and not ceiling.allow_network),
        ("allow_preopen_write", policy.allow_preopen_write and not ceiling.allow_preopen_write),
        (
            "allowed_preopen_dirs",
            any(
                not any(Path(directory).is_relative_to(allowed) for allowed in ceiling.allowed_preopen_dirs)
                for directory in policy.allowed_preopen_dirs
            ),
        ),
        ("env_vars", not policy.env_vars.keys() <= ceiling.env_vars.keys()),
    )
    return [name for name, widened in checks if widened]


def _validate_policy_support(
    policy: WASMSandboxPolicy,
    *,
    exports_mode: bool = False,
    is_component: bool = False,
) -> None:
    """Fail closed with ImproperConfigurationError when a module's runtime cannot enforce its policy.

    ``allow_network=True``, non-empty ``allowed_preopen_dirs``, and non-empty ``env_vars`` widen
    guest privilege. ``exports_mode=True`` always rejects them because Python host-export callables
    run in-process outside any WASI sandbox. Core modules check preview1 WASI capabilities, while
    Component Model binaries first require ``wasmtime.component`` and then check WASI 0.2 sockets
    or HTTP capabilities.

    ``epoch_timeout_ms`` is a resource bound. Exports mode accepts any positive value and enforces
    it as a post-return deadline. Wasmtime mode rejects a non-default value unless the runtime
    exposes ``Config.epoch_interruption``, ``Engine.increment_epoch``, and
    ``Store.set_epoch_deadline``. ``max_fuel`` and ``max_memory_bytes`` are always applied and need
    no check.

    Args:
        policy: Effective sandbox policy of the module.
        exports_mode: Whether the module runs Python host-export callables instead of a Wasmtime guest.
        is_component: Whether the artifact uses the WebAssembly Component Model binary header.

    Raises:
        ImproperConfigurationError: If the module's runtime cannot enforce a requested policy field.
    """
    if exports_mode:
        widening = [
            name
            for name, requested in (
                ("allow_network", policy.allow_network),
                ("allow_preopen_write", policy.allow_preopen_write),
                ("allowed_preopen_dirs", bool(policy.allowed_preopen_dirs)),
                ("env_vars", bool(policy.env_vars)),
            )
            if requested
        ]
        if widening:
            fields = ", ".join(f"WASMSandboxPolicy.{name}" for name in widening)
            msg = (
                f"{fields} cannot apply to Python exports, which run in-process without a WASI sandbox; "
                "register a Wasmtime guest module instead"
            )
            raise ImproperConfigurationError(msg)
        return

    wt = _get_wasmtime()
    wasi_cls = None if wt is None else getattr(wt, "WasiConfig", None)
    if is_component:
        if not _has_component_runtime():
            msg = "Active WASM runtime cannot compile or link WebAssembly Component Model modules"
            raise ImproperConfigurationError(msg)
        has_comp_wasi = _has_component_wasi_runtime()
        _check_wasi_capabilities(
            policy,
            allow_network_ok=(has_comp_wasi and _has_runtime_attr(wasi_cls, "inherit_network"))
            or _has_component_http_runtime(),
            preopen_ok=has_comp_wasi and _has_runtime_attr(wasi_cls, "preopen_dir"),
            env_ok=has_comp_wasi and _has_runtime_attr(wasi_cls, "env"),
        )
    else:
        has_core_wasi = _has_wasi_runtime()
        _check_wasi_capabilities(
            policy,
            allow_network_ok=has_core_wasi and _has_runtime_attr(wasi_cls, "inherit_network"),
            preopen_ok=has_core_wasi and _has_runtime_attr(wasi_cls, "preopen_dir"),
            env_ok=has_core_wasi and _has_runtime_attr(wasi_cls, "env"),
        )

    store_cls = None if wt is None else getattr(wt, "Store", None)
    if not _supports_kwarg(store_cls, "set_limits", "table_elements"):
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.max_table_elements"
        raise ImproperConfigurationError(msg)
    config_cls = None if wt is None else getattr(wt, "Config", None)
    engine_cls = None if wt is None else getattr(wt, "Engine", None)
    if policy.epoch_timeout_ms != 500 and (
        not _has_runtime_attr(config_cls, "epoch_interruption", instantiate_if_missing=True)
        or not _has_runtime_attr(engine_cls, "increment_epoch")
        or not _has_runtime_attr(store_cls, "set_epoch_deadline")
    ):
        msg = "Active WASM runtime cannot enforce custom WASMSandboxPolicy.epoch_timeout_ms"
        raise ImproperConfigurationError(msg)
