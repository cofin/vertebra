"""WebAssembly (WASI 0.2 Component Model) sandbox policy, module configuration, and plugin host."""

import math
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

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

__all__ = (
    "WASM_MAGIC_HEADER",
    "WASMExecutionError",
    "WASMHttpEnvelope",
    "WASMHttpResponse",
    "WASMModuleConfig",
    "WASMPluginHost",
    "WASMSandboxPolicy",
)

WASM_MAGIC_HEADER: bytes = b"\x00asm\x01\x00\x00\x00"
_EPOCH_TICK_MS: int = 10
_WASI_IMPORT_MODULE: str = "wasi_snapshot_preview1"
_wasmtime = import_optional("wasmtime")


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
    max_fuel: int = 10_000_000
    epoch_timeout_ms: int = 500
    allow_network: bool = False
    allowed_preopen_dirs: tuple[str, ...] = ()
    env_vars: dict[str, str] = msgspec.field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.max_memory_bytes <= 0:
            msg = "max_memory_bytes must be > 0"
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
        for key, value in self.env_vars.items():
            if not key or "=" in key or "\0" in key:
                msg = f"env_vars key {key!r} must be non-empty and contain neither '=' nor NUL"
                raise ValueError(msg)
            if "\0" in value:
                msg = f"env_vars value for {key!r} must not contain NUL"
                raise ValueError(msg)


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
    def validate_binary(wasm_bytes: bytes) -> bool:
        """Return True if ``wasm_bytes`` begins with the canonical 8-byte WebAssembly binary header."""
        return len(wasm_bytes) >= 8 and wasm_bytes[:8] == WASM_MAGIC_HEADER

    def load_and_validate(self) -> bytes:
        """Load the Wasm binary from disk or memory and validate its 8-byte magic header."""
        if isinstance(self.wasm_source, Path):
            raw = self.wasm_source.read_bytes()
        elif isinstance(self.wasm_source, str):
            raw = Path(self.wasm_source).read_bytes()
        else:
            raw = self.wasm_source
        if not self.validate_binary(raw):
            msg = f"Invalid WebAssembly binary header for module {self.name!r}"
            raise ValueError(msg)
        return raw


class _EpochTicker:
    """Advance one Wasmtime engine's epoch at a fixed tick while calls are in flight.

    The ticker thread starts on the first in-flight call and exits on the first
    tick that finds no call in flight, so idle modules hold no thread.

    ``deadline_ticks`` is ``ceil(epoch_timeout_ms / _EPOCH_TICK_MS) + 1``. The first
    increment after a call starts can land almost at once, so the extra tick
    guarantees a call never traps before its own budget, whatever other calls
    share the engine. The trap lands at most two ticks after the budget.

    Attributes:
        deadline_ticks: Epoch deadline that each call sets on its own store.
    """

    __slots__ = ("_active", "_engine", "_lock", "_name", "_thread", "deadline_ticks")

    def __init__(self, engine: Any, name: str, epoch_timeout_ms: int) -> None:
        """Bind the ticker to one engine and one module's timeout.

        Args:
            engine: Wasmtime engine compiled with epoch interruption enabled.
            name: Thread name, ``vertebra-wasm-epoch-<module name>``.
            epoch_timeout_ms: Per-call wall-clock budget of the module in milliseconds.
        """
        self._engine = engine
        self._name = name
        self.deadline_ticks = math.ceil(epoch_timeout_ms / _EPOCH_TICK_MS) + 1
        self._lock = threading.Lock()
        self._active = 0
        self._thread: threading.Thread | None = None

    def acquire(self) -> None:
        """Register an in-flight call and start the ticker thread if none is running."""
        with self._lock:
            if self._thread is None or not self._thread.is_alive():
                thread = threading.Thread(target=self._run, name=self._name, daemon=True)
                thread.start()
                self._thread = thread
            self._active += 1

    def release(self) -> None:
        """Unregister an in-flight call."""
        with self._lock:
            self._active -= 1

    def _run(self) -> None:
        """Increment the engine epoch every tick until a tick finds no call in flight."""
        tick_seconds = _EPOCH_TICK_MS / 1000
        try:
            while True:
                time.sleep(tick_seconds)
                with self._lock:
                    if self._active == 0:
                        self._thread = None
                        return
                self._engine.increment_epoch()
        finally:
            with self._lock:
                if self._thread is threading.current_thread():
                    self._thread = None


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

    __slots__ = ("_ceiling", "_compiled_modules", "_default_policy", "_host_exports", "_modules", "_policies")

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
        self._modules: dict[str, WASMModuleConfig] = {}
        self._policies: dict[str, WASMSandboxPolicy] = {}
        self._host_exports: dict[tuple[str, str], Callable[..., Any]] = {}
        self._compiled_modules: dict[str, tuple[Any, Any, _EpochTicker | None, bool]] = {}

    @property
    def registered_modules(self) -> tuple[str, ...]:
        """Return the names of all registered Wasm modules."""
        return tuple(self._modules.keys())

    def register_module(
        self,
        config: WASMModuleConfig,
        *,
        exports: dict[str, Callable[..., Any]] | None = None,
    ) -> None:
        """Validate and register a WebAssembly module and its exported host/guest bindings.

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
            self._store_module(config, policy)
            for export_name, fn in exports.items():
                self._host_exports[(config.name, export_name)] = fn
            return

        if _wasmtime is None:
            raise MissingDependencyError("wasmtime", extra="wasmtime")

        _validate_policy_support(policy, exports_mode=False)
        wt_cfg = _wasmtime.Config()
        wt_cfg.consume_fuel = True
        epoch_interruption = _has_runtime_attr(_wasmtime.Config, "epoch_interruption", instantiate_if_missing=True)
        if epoch_interruption:
            wt_cfg.epoch_interruption = True
        engine = _wasmtime.Engine(wt_cfg)
        try:
            module = _wasmtime.Module(engine, raw)
        except Exception as exc:
            msg = f"Failed to compile Wasm module {config.name!r}: {exc}"
            raise WASMExecutionError(msg) from exc
        imports_wasi = any(imported.module == _WASI_IMPORT_MODULE for imported in module.imports)
        if imports_wasi and not _has_wasi_runtime():
            msg = f"Wasm module {config.name!r} imports WASI, which the active WASM runtime cannot link"
            raise ImproperConfigurationError(msg)
        link_wasi = imports_wasi or bool(policy.allowed_preopen_dirs or policy.env_vars or policy.allow_network)
        ticker = (
            _EpochTicker(engine, f"vertebra-wasm-epoch-{config.name}", policy.epoch_timeout_ms)
            if epoch_interruption
            and hasattr(engine, "increment_epoch")
            and _has_runtime_attr(_wasmtime.Store, "set_epoch_deadline")
            else None
        )
        self._store_module(config, policy)
        self._compiled_modules[config.name] = (engine, module, ticker, link_wasi)

    def get_module(self, name: str) -> WASMModuleConfig:
        """Retrieve a registered module configuration by name.

        Args:
            name: Registered module name.

        Returns:
            The configuration with ``policy`` set to the policy the module runs under.

        Raises:
            KeyError: If no module named ``name`` is registered.
        """
        if name not in self._modules:
            msg = f"Wasm module {name!r} is not registered"
            raise KeyError(msg)
        return self._modules[name]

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

    def _policy(self, name: str) -> WASMSandboxPolicy:
        """Return the effective policy of a registered module.

        Args:
            name: Registered module name.

        Returns:
            The policy the module runs under.

        Raises:
            KeyError: If no module named ``name`` is registered.
        """
        self.get_module(name)
        return self._policies[name]

    def call_export(
        self,
        module_name: str,
        export_name: str,
        *args: Any,
        fuel_cost: int = 100,
    ) -> Any:
        """Invoke an exported function under the module's configured fuel and memory budget."""
        policy = self._policy(module_name)
        fn = self._host_exports.get((module_name, export_name))
        if fn is not None:
            return self._invoke_host_export(policy, module_name, export_name, fn, *args, fuel_cost=fuel_cost)

        compiled = self._compiled_modules.get(module_name)
        if compiled is None or _wasmtime is None:
            msg = f"Export {export_name!r} not found in Wasm module {module_name!r}"
            raise WASMExecutionError(msg)

        engine, module, ticker, link_wasi = compiled
        try:
            store = _wasmtime.Store(engine)
            store.set_fuel(policy.max_fuel)
            store.set_limits(memory_size=policy.max_memory_bytes)
            if ticker is not None:
                store.set_epoch_deadline(ticker.deadline_ticks)

            linker = None
            if link_wasi:
                wasi_cfg = _wasmtime.WasiConfig()
                if policy.allow_network:
                    wasi_cfg.inherit_network(True)
                if policy.env_vars:
                    wasi_cfg.env = list(policy.env_vars.items())
                for preopen_dir in policy.allowed_preopen_dirs:
                    self._check_preopen_dir(module_name, preopen_dir)
                    wasi_cfg.preopen_dir(preopen_dir, preopen_dir)
                store.set_wasi(wasi_cfg)
                linker = _wasmtime.Linker(engine)
                linker.define_wasi()

            if ticker is not None:
                ticker.acquire()
            try:
                if linker is not None:
                    instance = linker.instantiate(store, module)
                else:
                    instance = _wasmtime.Instance(store, module, [])
                exports_map = instance.exports(store)
                export_fn = self._resolve_export(exports_map, module_name, export_name)
                return export_fn(store, *args)
            finally:
                if ticker is not None:
                    ticker.release()
        except WASMExecutionError:
            raise
        except Exception as exc:
            msg = f"Wasm execution failed in {module_name!r}.{export_name!r}: {exc}"
            raise WASMExecutionError(msg) from exc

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
        mv = encode_json_into_arena(payload)
        arena_buf = mv.obj
        raw_out_view: memoryview | None = None
        try:
            policy = self._policy(module_name)
            if len(mv) > policy.max_memory_bytes:
                msg = f"Wasm payload size {len(mv)} exceeds max_memory_bytes ({policy.max_memory_bytes})"
                raise WASMExecutionError(msg)

            fn = self._host_exports.get((module_name, export_name))
            if fn is not None:
                raw_out = self._invoke_host_export(policy, module_name, export_name, fn, mv, fuel_cost=fuel_cost)
                if isinstance(raw_out, memoryview) and raw_out.obj is arena_buf:
                    raw_out_view = raw_out
                if isinstance(raw_out, bytes | bytearray | memoryview | str):
                    if isinstance(raw_out, str):
                        result = decode_json(raw_out, type=return_type)
                    else:
                        plan = TypeCodecRegistry.compile(return_type)
                        result = plan.decode_buffer(raw_out, format="json")
                elif return_type is not Any and not isinstance(raw_out, return_type):
                    result = msgspec.convert(raw_out, type=return_type)
                else:
                    result = raw_out
            else:
                raw_res = self.call_export(module_name, export_name, bytes(mv), fuel_cost=fuel_cost)
                if isinstance(raw_res, bytes | bytearray | memoryview):
                    plan = TypeCodecRegistry.compile(return_type)
                    result = plan.decode_buffer(raw_res, format="json")
                else:
                    result = decode_json(raw_res if isinstance(raw_res, str) else str(raw_res), type=return_type)
            return _detach_arena_view(result, arena_buf, return_type)
        finally:
            if raw_out_view is not None:
                raw_out_view.release()
            mv.release()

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
        mv = encode_msgpack_into_arena(payload)
        arena_buf = mv.obj
        raw_out_view: memoryview | None = None
        try:
            policy = self._policy(module_name)
            if len(mv) > policy.max_memory_bytes:
                msg = f"Wasm payload size {len(mv)} exceeds max_memory_bytes ({policy.max_memory_bytes})"
                raise WASMExecutionError(msg)

            fn = self._host_exports.get((module_name, export_name))
            if fn is not None:
                raw_out = self._invoke_host_export(policy, module_name, export_name, fn, mv, fuel_cost=fuel_cost)
                if isinstance(raw_out, memoryview) and raw_out.obj is arena_buf:
                    raw_out_view = raw_out
                if isinstance(raw_out, bytes | bytearray | memoryview):
                    plan = TypeCodecRegistry.compile(return_type)
                    result = plan.decode_buffer(raw_out, format="msgpack")
                elif return_type is not Any and not isinstance(raw_out, return_type):
                    result = msgspec.convert(raw_out, type=return_type)
                else:
                    result = raw_out
            else:
                raw_res = self.call_export(module_name, export_name, bytes(mv), fuel_cost=fuel_cost)
                if isinstance(raw_res, bytes | bytearray | memoryview):
                    plan = TypeCodecRegistry.compile(return_type)
                    result = plan.decode_buffer(raw_res, format="msgpack")
                else:
                    result = decode_msgpack(bytes(raw_res), type=return_type)
            return _detach_arena_view(result, arena_buf, return_type)
        finally:
            if raw_out_view is not None:
                raw_out_view.release()
            mv.release()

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

    @staticmethod
    def _resolve_export(exports_map: Any, module_name: str, export_name: str) -> Any:
        if export_name not in exports_map:
            msg = f"Export {export_name!r} not found in Wasm module {module_name!r}"
            raise WASMExecutionError(msg)
        return exports_map[export_name]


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


def _has_wasi_runtime() -> bool:
    """Return True if the active runtime can build a WASI context and link it into a guest."""
    if _wasmtime is None:
        return False
    return (
        _has_runtime_attr(_wasmtime, "WasiConfig")
        and _has_runtime_attr(getattr(_wasmtime, "Linker", None), "define_wasi")
        and _has_runtime_attr(getattr(_wasmtime, "Store", None), "set_wasi")
    )


def _require_wasi_support(policy: WASMSandboxPolicy) -> None:
    """Fail closed when the active runtime cannot enforce a widening field the policy grants.

    ``allow_network=True`` needs ``WasiConfig.inherit_network``, ``allowed_preopen_dirs`` needs
    ``WasiConfig.preopen_dir``, and ``env_vars`` needs the ``WasiConfig.env`` setter. Each one
    also needs ``Linker.define_wasi`` and ``Store.set_wasi``. Without ``wasmtime`` every widening
    field is rejected.

    Args:
        policy: Sandbox policy to check.

    Raises:
        ImproperConfigurationError: If the runtime cannot enforce a granted widening field.
    """
    wasi_cls = None if _wasmtime is None else getattr(_wasmtime, "WasiConfig", None)
    has_wasi = _has_wasi_runtime()
    if policy.allow_network and (not has_wasi or not _has_runtime_attr(wasi_cls, "inherit_network")):
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.allow_network=True"
        raise ImproperConfigurationError(msg)
    if policy.allowed_preopen_dirs and (not has_wasi or not _has_runtime_attr(wasi_cls, "preopen_dir")):
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.allowed_preopen_dirs"
        raise ImproperConfigurationError(msg)
    if policy.env_vars and (not has_wasi or not _has_runtime_attr(wasi_cls, "env")):
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.env_vars"
        raise ImproperConfigurationError(msg)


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
        ("max_fuel", policy.max_fuel > ceiling.max_fuel),
        ("epoch_timeout_ms", policy.epoch_timeout_ms > ceiling.epoch_timeout_ms),
        ("allow_network", policy.allow_network and not ceiling.allow_network),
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


def _validate_policy_support(policy: WASMSandboxPolicy, *, exports_mode: bool = False) -> None:
    """Fail closed with ImproperConfigurationError when a module's runtime cannot enforce its policy.

    ``allow_network=True``, non-empty ``allowed_preopen_dirs``, and non-empty ``env_vars`` widen
    guest privilege. ``exports_mode=True`` always rejects them because Python host-export callables
    run in-process outside any WASI sandbox. Wasmtime mode applies ``_require_wasi_support``.

    ``epoch_timeout_ms`` is a resource bound. Exports mode accepts any positive value and enforces
    it as a post-return deadline. Wasmtime mode rejects a non-default value unless the runtime
    exposes ``Config.epoch_interruption``, ``Engine.increment_epoch``, and
    ``Store.set_epoch_deadline``. ``max_fuel`` and ``max_memory_bytes`` are always applied and need
    no check.

    Args:
        policy: Effective sandbox policy of the module.
        exports_mode: Whether the module runs Python host-export callables instead of a Wasmtime guest.

    Raises:
        ImproperConfigurationError: If the module's runtime cannot enforce a requested policy field.
    """
    if exports_mode:
        widening = [
            name
            for name, requested in (
                ("allow_network", policy.allow_network),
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

    _require_wasi_support(policy)
    store_cls = None if _wasmtime is None else getattr(_wasmtime, "Store", None)
    config_cls = None if _wasmtime is None else getattr(_wasmtime, "Config", None)
    engine_cls = None if _wasmtime is None else getattr(_wasmtime, "Engine", None)
    if policy.epoch_timeout_ms != 500 and (
        not _has_runtime_attr(config_cls, "epoch_interruption", instantiate_if_missing=True)
        or not _has_runtime_attr(engine_cls, "increment_epoch")
        or not _has_runtime_attr(store_cls, "set_epoch_deadline")
    ):
        msg = "Active WASM runtime cannot enforce custom WASMSandboxPolicy.epoch_timeout_ms"
        raise ImproperConfigurationError(msg)
