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
    encode_json_into,
    encode_msgpack_into,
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
_wasmtime = import_optional("wasmtime")


class WASMExecutionError(RuntimeError):
    """Raised when a WebAssembly guest module traps or exceeds its fuel/memory budget."""


class WASMHttpEnvelope(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """Compact array-like WASI HTTP request envelope for zero-copy Wasm guest dispatch."""

    method: str
    path: str
    headers: list[tuple[str, str]] = msgspec.field(default_factory=list)
    body: bytes = b""


class WASMHttpResponse(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """Compact array-like WASI HTTP response envelope returned by Wasm guest handlers."""

    status: int = 200
    headers: list[tuple[str, str]] = msgspec.field(default_factory=list)
    body: bytes = b""


class WASMSandboxPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Capability-based WASI 0.2 sandbox policy for untrusted Wasm plugins and agent tools.

    ``allow_network``, ``allowed_preopen_dirs``, and ``env_vars`` widen guest privilege. A module
    registered with ``exports`` runs Python callables in-process with no WASI sandbox, so it
    rejects all three when the module is registered. A Wasmtime guest module accepts each one only
    when the installed runtime can enforce it.

    A Wasmtime guest given ``env_vars`` sees exactly those variables through WASI and none of the
    host process environment. Keys must be non-empty and contain neither ``=`` nor NUL, and values
    must not contain NUL.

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
        for key, value in self.env_vars.items():
            if not key or "=" in key or "\0" in key:
                msg = f"env_vars key {key!r} must be non-empty and contain neither '=' nor NUL"
                raise ValueError(msg)
            if "\0" in value:
                msg = f"env_vars value for {key!r} must not contain NUL"
                raise ValueError(msg)


class WASMModuleConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration for a registered WebAssembly guest module."""

    name: str
    wasm_source: str | Path | bytes
    policy: WASMSandboxPolicy = msgspec.field(default_factory=WASMSandboxPolicy)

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
    """Host registry and sandboxed executor for WASI 0.2 WebAssembly guest modules."""

    __slots__ = ("_compiled_modules", "_default_policy", "_host_exports", "_modules")

    def __init__(self, policy: WASMSandboxPolicy | None = None) -> None:
        self._default_policy = policy if policy is not None else WASMSandboxPolicy()
        if _wasmtime is not None:
            _validate_policy_support(self._default_policy, exports_mode=False)
        self._modules: dict[str, WASMModuleConfig] = {}
        self._host_exports: dict[tuple[str, str], Callable[..., Any]] = {}
        self._compiled_modules: dict[str, tuple[Any, Any, _EpochTicker | None]] = {}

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
        """Validate and register a WebAssembly module and its exported host/guest bindings."""
        raw = config.load_and_validate()
        if exports is not None:
            _validate_policy_support(config.policy, exports_mode=True)
            self._modules[config.name] = config
            for export_name, fn in exports.items():
                self._host_exports[(config.name, export_name)] = fn
            return

        if _wasmtime is None:
            raise MissingDependencyError("wasmtime", extra="wasmtime")

        _validate_policy_support(config.policy, exports_mode=False)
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
        ticker = (
            _EpochTicker(engine, f"vertebra-wasm-epoch-{config.name}", config.policy.epoch_timeout_ms)
            if epoch_interruption
            and hasattr(engine, "increment_epoch")
            and _has_runtime_attr(_wasmtime.Store, "set_epoch_deadline")
            else None
        )
        self._modules[config.name] = config
        self._compiled_modules[config.name] = (engine, module, ticker)

    def get_module(self, name: str) -> WASMModuleConfig:
        """Retrieve a registered WASMModuleConfig by name."""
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
        cfg = self.get_module(module_name)
        fn = self._host_exports.get((module_name, export_name))
        if fn is not None:
            return self._invoke_host_export(cfg.policy, module_name, export_name, fn, *args, fuel_cost=fuel_cost)

        compiled = self._compiled_modules.get(module_name)
        if compiled is None or _wasmtime is None:
            msg = f"Export {export_name!r} not found in Wasm module {module_name!r}"
            raise WASMExecutionError(msg)

        engine, module, ticker = compiled
        try:
            store = _wasmtime.Store(engine)
            store.set_fuel(cfg.policy.max_fuel)
            store.set_limits(memory_size=cfg.policy.max_memory_bytes)
            if ticker is not None:
                store.set_epoch_deadline(ticker.deadline_ticks)

            linker = None
            if cfg.policy.allowed_preopen_dirs or cfg.policy.env_vars or cfg.policy.allow_network:
                wasi_cfg = _wasmtime.WasiConfig()
                if hasattr(wasi_cfg, "inherit_network"):
                    wasi_cfg.inherit_network(cfg.policy.allow_network)
                if cfg.policy.env_vars:
                    wasi_cfg.env = list(cfg.policy.env_vars.items())
                for preopen_dir in cfg.policy.allowed_preopen_dirs:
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
        """Encode payload into a reusable buffer via msgspec.json.Encoder.encode_into and decode the guest response."""
        buf = bytearray(256)
        encode_json_into(payload, buf, 0)
        mv = memoryview(buf)
        cfg = self.get_module(module_name)
        if len(mv) > cfg.policy.max_memory_bytes:
            msg = f"Wasm payload size {len(mv)} exceeds max_memory_bytes ({cfg.policy.max_memory_bytes})"
            raise WASMExecutionError(msg)

        fn = self._host_exports.get((module_name, export_name))
        if fn is not None:
            raw_out = self._invoke_host_export(cfg.policy, module_name, export_name, fn, mv, fuel_cost=fuel_cost)
            if isinstance(raw_out, bytes | bytearray | memoryview | str):
                if isinstance(raw_out, str):
                    return decode_json(raw_out, type=return_type)
                plan = TypeCodecRegistry.compile(return_type)
                return plan.decode_buffer(raw_out, format="json")
            if return_type is not Any and not isinstance(raw_out, return_type):
                return msgspec.convert(raw_out, type=return_type)
            return raw_out

        raw_res = self.call_export(module_name, export_name, bytes(mv), fuel_cost=fuel_cost)
        if isinstance(raw_res, bytes | bytearray | memoryview):
            plan = TypeCodecRegistry.compile(return_type)
            return plan.decode_buffer(raw_res, format="json")
        return decode_json(str(raw_res), type=return_type)

    def call_msgpack(
        self,
        module_name: str,
        export_name: str,
        payload: Any,
        *,
        return_type: Any = Any,
        fuel_cost: int = 100,
    ) -> Any:
        """Encode payload into a reusable buffer via msgspec.msgpack.Encoder.encode_into and decode the guest response."""
        buf = bytearray(256)
        encode_msgpack_into(payload, buf, 0)
        mv = memoryview(buf)
        cfg = self.get_module(module_name)
        if len(mv) > cfg.policy.max_memory_bytes:
            msg = f"Wasm payload size {len(mv)} exceeds max_memory_bytes ({cfg.policy.max_memory_bytes})"
            raise WASMExecutionError(msg)

        fn = self._host_exports.get((module_name, export_name))
        if fn is not None:
            raw_out = self._invoke_host_export(cfg.policy, module_name, export_name, fn, mv, fuel_cost=fuel_cost)
            if isinstance(raw_out, bytes | bytearray | memoryview):
                plan = TypeCodecRegistry.compile(return_type)
                return plan.decode_buffer(raw_out, format="msgpack")
            if return_type is not Any and not isinstance(raw_out, return_type):
                return msgspec.convert(raw_out, type=return_type)
            return raw_out

        raw_res = self.call_export(module_name, export_name, bytes(mv), fuel_cost=fuel_cost)
        if isinstance(raw_res, bytes | bytearray | memoryview):
            plan = TypeCodecRegistry.compile(return_type)
            return plan.decode_buffer(raw_res, format="msgpack")
        return decode_msgpack(bytes(raw_res), type=return_type)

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


def _validate_policy_support(policy: WASMSandboxPolicy, *, exports_mode: bool = False) -> None:
    """Fail closed with ImproperConfigurationError when the active runtime cannot enforce policy fields.

    ``allow_network=True``, non-empty ``allowed_preopen_dirs``, and non-empty ``env_vars`` widen
    guest privilege. ``exports_mode=True`` always rejects them because Python host-export callables
    run in-process outside any WASI sandbox. Wasmtime mode rejects each one unless the runtime
    exposes the WASI hooks that enforce it: ``WasiConfig.inherit_network``,
    ``WasiConfig.preopen_dir``, or the ``WasiConfig.env`` setter, plus ``Linker.define_wasi`` and
    ``Store.set_wasi``.

    ``epoch_timeout_ms`` is a resource bound. Exports mode accepts any positive value and enforces
    it as a post-return deadline. Wasmtime mode rejects a non-default value unless the runtime
    exposes ``Config.epoch_interruption``, ``Engine.increment_epoch``, and
    ``Store.set_epoch_deadline``. ``max_fuel`` and ``max_memory_bytes`` are always applied and need
    no check.

    Args:
        policy: Sandbox policy to validate.
        exports_mode: Whether the module runs Python host-export callables instead of a Wasmtime guest.

    Raises:
        ImproperConfigurationError: If the active runtime cannot enforce a requested policy field.
    """
    wasi_cls = None if _wasmtime is None else getattr(_wasmtime, "WasiConfig", None)
    linker_cls = None if _wasmtime is None else getattr(_wasmtime, "Linker", None)
    store_cls = None if _wasmtime is None else getattr(_wasmtime, "Store", None)
    config_cls = None if _wasmtime is None else getattr(_wasmtime, "Config", None)
    engine_cls = None if _wasmtime is None else getattr(_wasmtime, "Engine", None)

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

    has_wasi_link = _has_runtime_attr(linker_cls, "define_wasi") and _has_runtime_attr(store_cls, "set_wasi")

    if policy.allow_network and (not _has_runtime_attr(wasi_cls, "inherit_network") or not has_wasi_link):
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.allow_network=True"
        raise ImproperConfigurationError(msg)

    if policy.allowed_preopen_dirs and (not _has_runtime_attr(wasi_cls, "preopen_dir") or not has_wasi_link):
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.allowed_preopen_dirs"
        raise ImproperConfigurationError(msg)

    if policy.env_vars and (not _has_runtime_attr(wasi_cls, "env") or not has_wasi_link):
        msg = "Active WASM runtime cannot enforce WASMSandboxPolicy.env_vars"
        raise ImproperConfigurationError(msg)

    if policy.epoch_timeout_ms != 500 and (
        not _has_runtime_attr(config_cls, "epoch_interruption", instantiate_if_missing=True)
        or not _has_runtime_attr(engine_cls, "increment_epoch")
        or not _has_runtime_attr(store_cls, "set_epoch_deadline")
    ):
        msg = "Active WASM runtime cannot enforce custom WASMSandboxPolicy.epoch_timeout_ms"
        raise ImproperConfigurationError(msg)
