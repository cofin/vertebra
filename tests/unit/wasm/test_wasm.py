"""Unit tests for WebAssembly module configuration, sandbox policy validation, and optional bridges."""

import gc
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any, TypedDict, cast

import msgspec
import pytest

from vertebra import wasm as wasm_mod
from vertebra._vertebra import Request
from vertebra.extensions.litestar import VertebraConfig, VertebraPlugin
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.serializers import TypeCodecRegistry, decode_json, encode_json_bytes, encode_msgpack_bytes
from vertebra.wasm import (
    WASM_COMPONENT_MAGIC_HEADER,
    WASM_MAGIC_HEADER,
    WASMExecutionError,
    WASMHttpEnvelope,
    WASMHttpResponse,
    WASMModuleConfig,
    WASMPluginHost,
    WASMSandboxPolicy,
)

_ADD_WASM = bytes.fromhex("0061736d0100000001070160027f7f017f030201000707010361646400000a09010700200020016a0b")
_SPIN_WASM = bytes.fromhex(
    "0061736d0100000001040160000003020100070801047370696e00000a0901070003400c000b0b000d046e616d65030601000100016c"
)
_ENV_READER_WAT = """
(module
  (import "wasi_snapshot_preview1" "environ_sizes_get" (func $sizes (param i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "environ_get" (func $get (param i32 i32) (result i32)))
  (memory (export "memory") 1)
  (func (export "env_count") (result i32)
    (drop (call $sizes (i32.const 0) (i32.const 4)))
    (i32.load (i32.const 0)))
  (func (export "env_size") (result i32)
    (drop (call $sizes (i32.const 0) (i32.const 4)))
    (i32.load (i32.const 4)))
  (func (export "env_byte") (param $index i32) (result i32)
    (drop (call $get (i32.const 1024) (i32.const 4096)))
    (i32.load8_u (i32.add (i32.const 4096) (local.get $index)))))
"""
_STDIO_ARGS_WAT = """
(module
  (import "wasi_snapshot_preview1" "fd_write" (func $fd_write (param i32 i32 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "args_sizes_get" (func $args_sizes (param i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 64) "hello\\n")
  (func (export "say_hello") (result i32)
    (i32.store (i32.const 0) (i32.const 64))
    (i32.store (i32.const 4) (i32.const 6))
    (drop (call $fd_write (i32.const 1) (i32.const 0) (i32.const 1) (i32.const 8)))
    (i32.load (i32.const 8)))
  (func (export "argc") (result i32)
    (drop (call $args_sizes (i32.const 16) (i32.const 20)))
    (i32.load (i32.const 16))))
"""
_COMPONENT_MATH_WAT = """
(component
  (core module $m
    (func (export "add") (param i32 i32) (result i32)
      (i32.add (local.get 0) (local.get 1)))
    (func (export "mul") (param i32 i32) (result i32)
      (i32.mul (local.get 0) (local.get 1)))
  )
  (core instance $i (instantiate $m))
  (func (export "add") (param "a" s32) (param "b" s32) (result s32)
    (canon lift (core func $i "add")))
  (func $mul (param "a" s32) (param "b" s32) (result s32)
    (canon lift (core func $i "mul")))
  (instance $math (export "mul" (func $mul)))
  (export "vertebra:test/math@0.1.0" (instance $math))
)
"""
_COMPONENT_SPIN_WAT = """
(component
  (core module $m
    (func (export "spin")
      (loop $l (br $l)))
  )
  (core instance $i (instantiate $m))
  (func (export "spin")
    (canon lift (core func $i "spin")))
)
"""
_COMPONENT_MEMORY_WAT = """
(component
  (core module $m
    (memory (export "mem") 2)
    (func (export "ok") (result i32) (i32.const 1))
  )
  (core instance $i (instantiate $m))
  (func (export "ok") (result s32)
    (canon lift (core func $i "ok")))
)
"""
_COMPONENT_ENV_WAT = """
(component
  (import "wasi:cli/environment@0.2.0" (instance $env
    (export "get-environment" (func (result (list (tuple string string)))))
  ))
  (core module $libc
    (memory (export "mem") 1)
    (global $bump (mut i32) (i32.const 1024))
    (func (export "realloc") (param $old i32) (param $old_sz i32) (param $align i32) (param $new_sz i32) (result i32)
      (local $addr i32)
      (local.set $addr (global.get $bump))
      (global.set $bump (i32.and (i32.add (global.get $bump) (i32.add (local.get $new_sz) (i32.const 15))) (i32.const -16)))
      (local.get $addr))
  )
  (core instance $libc_i (instantiate $libc))
  (core func $get_env
    (canon lower (func $env "get-environment")
      (memory (core memory $libc_i "mem"))
      (realloc (core func $libc_i "realloc"))))
  (core module $m
    (import "env" "get-environment" (func $ge (param i32)))
    (import "libc" "mem" (memory 1))
    (func (export "env_count") (result i32)
      (call $ge (i32.const 0))
      (i32.load (i32.const 4)))
    (func (export "env_key_len") (param $idx i32) (result i32)
      (local $base i32)
      (call $ge (i32.const 0))
      (local.set $base (i32.add (i32.load (i32.const 0)) (i32.mul (local.get $idx) (i32.const 16))))
      (i32.load (i32.add (local.get $base) (i32.const 4))))
    (func (export "env_key_byte") (param $idx i32) (param $offset i32) (result i32)
      (local $base i32)
      (call $ge (i32.const 0))
      (local.set $base (i32.add (i32.load (i32.const 0)) (i32.mul (local.get $idx) (i32.const 16))))
      (i32.load8_u (i32.add (i32.load (local.get $base)) (local.get $offset))))
    (func (export "env_val_len") (param $idx i32) (result i32)
      (local $base i32)
      (call $ge (i32.const 0))
      (local.set $base (i32.add (i32.load (i32.const 0)) (i32.mul (local.get $idx) (i32.const 16))))
      (i32.load (i32.add (local.get $base) (i32.const 12))))
    (func (export "env_val_byte") (param $idx i32) (param $offset i32) (result i32)
      (local $base i32)
      (call $ge (i32.const 0))
      (local.set $base (i32.add (i32.load (i32.const 0)) (i32.mul (local.get $idx) (i32.const 16))))
      (i32.load8_u (i32.add (i32.load (i32.add (local.get $base) (i32.const 8))) (local.get $offset))))
  )
  (core instance $m_i (instantiate $m
    (with "env" (instance (export "get-environment" (func $get_env))))
    (with "libc" (instance $libc_i))
  ))
  (func (export "env-count") (result s32) (canon lift (core func $m_i "env_count")))
  (func (export "env-key-len") (param "idx" s32) (result s32) (canon lift (core func $m_i "env_key_len")))
  (func (export "env-key-byte") (param "idx" s32) (param "offset" s32) (result s32) (canon lift (core func $m_i "env_key_byte")))
  (func (export "env-val-len") (param "idx" s32) (result s32) (canon lift (core func $m_i "env_val_len")))
  (func (export "env-val-byte") (param "idx" s32) (param "offset" s32) (result s32) (canon lift (core func $m_i "env_val_byte")))
)
"""
_COMPONENT_HTTP_WAT = """
(component
  (import "wasi:http/outgoing-handler@0.2.0" (instance $http))
  (core module $m
    (func (export "ping") (result i32) (i32.const 1))
  )
  (core instance $i (instantiate $m))
  (func (export "ping") (result s32)
    (canon lift (core func $i "ping")))
)
"""
_COMPONENT_SOCKETS_WAT = """
(component
  (import "wasi:sockets/ip-name-lookup@0.2.0" (instance $sock))
  (core module $m
    (func (export "ping") (result i32) (i32.const 1))
  )
  (core instance $i (instantiate $m))
  (func (export "ping") (result s32)
    (canon lift (core func $i "ping")))
)
"""
_PRODUCTION_POLICY = WASMSandboxPolicy(
    max_memory_bytes=16_777_216,
    max_fuel=1_000_000,
    epoch_timeout_ms=250,
    allow_network=False,
)
_requires_wasmtime = pytest.mark.skipif(wasm_mod._get_wasmtime() is None, reason="wasmtime extra is not installed")


_UNSET: Any = object()


def build_fake_wasmtime_module(
    *,
    epoch_interruption: bool = False,
    wasi: bool = False,
    wasi_http: bool = False,
    component: bool = False,
    on_increment: Callable[[], object] | None = None,
    set_limits_failures: int = 0,
    exports: Mapping[str, Any] | None = None,
    linker_exports: Mapping[str, Any] | None = None,
    imports_spec: Sequence[Any] = (),
    component_imports: Mapping[str, Any] | Mapping[bytes, Mapping[str, Any]] | None = None,
    component_type: Any = _UNSET,
    component_funcs: Mapping[str, Callable[..., Any]] | None = None,
    events: list[tuple[str, Any]] | None = None,
) -> SimpleNamespace:
    """Build a slim drop-in ``wasmtime`` namespace covering features exercised by this module."""
    recorded: list[tuple[str, Any]] = events if events is not None else []
    epoch_writes: list[bool] = []
    limit_failures = iter(range(set_limits_failures))
    core_exports = dict(exports) if exports is not None else {}
    wasi_linker_exports = dict(linker_exports) if linker_exports is not None else core_exports
    comp_funcs = dict(component_funcs) if component_funcs is not None else {}

    class _Config:
        def __init__(self) -> None:
            self.consume_fuel = False
            self._epoch_interruption = False

    if epoch_interruption:

        def _set_epoch(self: _Config, value: bool) -> None:
            self._epoch_interruption = value
            epoch_writes.append(value)

        cast("Any", _Config).epoch_interruption = property(fset=_set_epoch)

    class _Engine:
        def __init__(self, config: _Config) -> None:
            self.config = config
            recorded.append(("engine_init", (config.consume_fuel, config._epoch_interruption)))

    if epoch_interruption:

        def _inc_epoch(self: _Engine) -> None:
            _ = self
            recorded.append(("increment_epoch", None))
            if on_increment is not None:
                on_increment()

        cast("Any", _Engine).increment_epoch = _inc_epoch

    class _Module:
        imports: tuple[Any, ...] = tuple(imports_spec)

        def __init__(self, engine: _Engine, raw: bytes) -> None:
            self.engine = engine
            self.raw = raw

    class _Store:
        def __init__(self, engine: _Engine) -> None:
            self.engine = engine

        def set_fuel(self, fuel: int) -> None:
            recorded.append(("set_fuel", fuel))

        def set_limits(self, *, memory_size: int, table_elements: int = -1) -> None:
            if next(limit_failures, None) is not None:
                msg = f"limits rejected {memory_size}"
                raise RuntimeError(msg)
            recorded.append(("set_limits", (memory_size, table_elements)))

    if epoch_interruption:

        def _set_deadline(self: _Store, ticks: int) -> None:
            _ = self
            recorded.append(("set_epoch_deadline", ticks))

        cast("Any", _Store).set_epoch_deadline = _set_deadline

    if wasi:

        def _set_wasi(self: _Store, wasi_cfg: Any) -> None:
            _ = self
            recorded.append(("set_wasi", wasi_cfg.inherited_env))

        cast("Any", _Store).set_wasi = _set_wasi

    if wasi_http:

        def _set_wasi_http(self: _Store) -> None:
            _ = self
            recorded.append(("set_wasi_http", None))

        cast("Any", _Store).set_wasi_http = _set_wasi_http

    class _Instance:
        def __init__(
            self,
            store: _Store,
            module: _Module,
            imports: list[Any],
            *,
            table: dict[str, Any] | None = None,
            event: str = "direct_instance",
        ) -> None:
            _ = (store, module, imports)
            self._table = core_exports if table is None else table
            recorded.append((event, None))

        def exports(self, _store: _Store) -> dict[str, Any]:
            return dict(self._table)

    namespace: dict[str, Any] = {
        "Config": _Config,
        "Engine": _Engine,
        "Module": _Module,
        "Store": _Store,
        "Instance": _Instance,
        "events": recorded,
        "epoch_interruption_writes": epoch_writes,
    }

    if wasi:

        class _WasiConfig:
            def __init__(self) -> None:
                self.inherited_env = False
                recorded.append(("wasi_init", None))

            def inherit_env(self) -> None:
                self.inherited_env = True
                recorded.append(("inherit_env", None))

            def inherit_network(self, allow: bool) -> None:
                recorded.append(("inherit_network", allow))

            def _set_env(self, pairs: Sequence[tuple[str, str]]) -> None:
                recorded.append(("env", list(pairs)))

            env = property(fset=_set_env)

            def preopen_dir(self, host_path: str, guest_path: str, fs_mutable: bool = True) -> None:
                recorded.append(("preopen_dir", (host_path, guest_path, fs_mutable)))

        class _InstancePre:
            def __init__(self, module: _Module, table: dict[str, Any]) -> None:
                self._module = module
                self._table = table

            def instantiate(self, store: _Store) -> _Instance:
                recorded.append(("instance_pre_instantiate", None))
                return _Instance(store, self._module, [], table=self._table)

        class _Linker:
            def __init__(self, engine: _Engine) -> None:
                self.engine = engine
                self.defined_wasi = False

            def define_wasi(self) -> None:
                self.defined_wasi = True
                recorded.append(("define_wasi", None))

            def instantiate_pre(self, module: _Module) -> _InstancePre:
                recorded.append(("linker_instantiate_pre", self.defined_wasi))
                return _InstancePre(module, wasi_linker_exports if self.defined_wasi else core_exports)

            def instantiate(self, store: _Store, module: _Module) -> _Instance:
                table = wasi_linker_exports if self.defined_wasi else core_exports
                return _Instance(store, module, [], table=table, event="linker_instantiate")

        namespace["WasiConfig"] = _WasiConfig
        namespace["Linker"] = _Linker

    if component:

        class _CompType:
            def __init__(self, raw: bytes) -> None:
                self._raw = raw

            def imports(self, _engine: _Engine) -> dict[str, Any]:
                if component_imports is None:
                    return {}
                if component_imports and isinstance(next(iter(component_imports)), bytes):
                    by_bytes = cast("Mapping[bytes, Mapping[str, Any]]", component_imports)
                    return dict(by_bytes[self._raw])
                by_name = cast("Mapping[str, Any]", component_imports)
                return dict(by_name)

        class _Component:
            def __init__(self, engine: _Engine, raw: bytes) -> None:
                self.engine = engine
                self.raw = raw
                if component_type != "missing":
                    self.type = _CompType(raw) if component_type is _UNSET else component_type

        class _CompInstance:
            def get_export_index(self, _store: _Store, name: str, instance: Any = None) -> Any:
                if instance is None:
                    if any(key.startswith(f"{name}#") for key in comp_funcs):
                        return ("iface", name)
                    return ("func", name) if name in comp_funcs else None
                full = f"{instance[1]}#{name}"
                return ("member", full) if full in comp_funcs else None

            def get_func(self, _store: _Store, index: Any) -> Callable[..., Any] | None:
                if isinstance(index, str):
                    return comp_funcs.get(index)
                if isinstance(index, tuple):
                    return comp_funcs.get(index[1])
                return None

        class _CompLinker:
            def __init__(self, engine: _Engine) -> None:
                self.engine = engine

            def add_wasip2(self) -> None:
                recorded.append(("add_wasip2", None))

            def instantiate(self, _store: _Store, _component: _Component) -> _CompInstance:
                recorded.append(("component_instantiate", None))
                return _CompInstance()

        if wasi_http:

            def _add_wasi_http(self: _CompLinker) -> None:
                _ = self
                recorded.append(("add_wasi_http", None))

            cast("Any", _CompLinker).add_wasi_http = _add_wasi_http

        namespace["component"] = SimpleNamespace(Component=_Component, Linker=_CompLinker)

    return SimpleNamespace(**namespace)


class MyStruct(msgspec.Struct):
    id: int
    data: str


def test_wasm_module_config_and_litestar_mcp_optional_dependency(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Verify WASM validation and the missing optional Litestar MCP dependency."""
    with pytest.raises(ValueError, match="max_memory_bytes must be > 0"):
        WASMSandboxPolicy(max_memory_bytes=0)
    with pytest.raises(ValueError, match="max_fuel must be > 0"):
        WASMSandboxPolicy(max_fuel=0)
    with pytest.raises(ValueError, match="epoch_timeout_ms must be > 0"):
        WASMSandboxPolicy(epoch_timeout_ms=0)
    for relative_dir in ("plugins", "./plugins", "../plugins", ""):
        with pytest.raises(ValueError, match="must be an absolute path"):
            WASMSandboxPolicy(allowed_preopen_dirs=(relative_dir,))

    wasm_bytes = WASM_MAGIC_HEADER + b"\x00\x00\x00\x00"
    wasm_file = tmp_path / "validator.wasm"
    wasm_file.write_bytes(wasm_bytes)
    cfg = WASMModuleConfig(name="validator", wasm_source=str(wasm_file), policy=WASMSandboxPolicy(max_fuel=500))
    assert isinstance(cfg.wasm_source, Path)
    assert cfg.load_and_validate() == wasm_bytes

    bad_cfg = WASMModuleConfig(name="broken", wasm_source=b"not-wasm")
    with pytest.raises(ValueError, match="Invalid WebAssembly binary header"):
        bad_cfg.load_and_validate()

    monkeypatch.setattr("vertebra.extensions.litestar.plugin.import_optional", lambda _mod: None)
    plugin = VertebraPlugin(VertebraConfig(mcp_config={"name": "demo"}))
    fake_app_config = SimpleNamespace(
        state={},
        compression_config=None,
        cors_config=None,
        before_send=[],
        route_handlers=[],
        on_app_init=[],
        plugins=[],
    )
    with pytest.raises(MissingDependencyError, match="litestar-mcp") as mcp_exc:
        plugin.on_app_init(fake_app_config)
    assert mcp_exc.value.package == "litestar-mcp"
    assert mcp_exc.value.install_package == "litestar-mcp"


def test_wasm_linear_memory_json_and_msgpack_bridge() -> None:
    """Verify WASMPluginHost.call_json, call_msgpack, and dispatch_http zero-copy buffer bridges."""
    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="echo_guest", wasm_source=WASM_MAGIC_HEADER)
    host.register_module(
        cfg,
        exports={
            "echo_json": bytes,
            "echo_mp": bytes,
            "handle_http": lambda mv: encode_msgpack_bytes(
                WASMHttpResponse(status=201, headers=[("x-wasm", "1")], body=bytes(mv))
            ),
        },
    )
    out_json = host.call_json("echo_guest", "echo_json", MyStruct(id=9, data="wasm-j"), return_type=MyStruct)
    assert out_json == MyStruct(id=9, data="wasm-j")

    out_mp = host.call_msgpack("echo_guest", "echo_mp", MyStruct(id=12, data="wasm-m"), return_type=MyStruct)
    assert out_mp == MyStruct(id=12, data="wasm-m")

    req = Request.from_parts("POST", "/wasm", body=b"hello-wasm", headers=[("x-test", "ok")])
    http_resp = host.dispatch_http("echo_guest", req)
    assert http_resp.status == 201
    assert ("x-wasm", "1") in http_resp.headers


def test_wasm_missing_dependency_error_declares_wasmtime_package(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify register_module raises MissingDependencyError naming wasmtime when _wasmtime is None."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", None)
    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="guest", wasm_source=WASM_MAGIC_HEADER)
    with pytest.raises(MissingDependencyError, match="wasmtime") as exc_info:
        host.register_module(cfg)
    assert exc_info.value.install_package == "wasmtime"


@pytest.mark.parametrize("use_minimal_wasmtime", [False, True])
@pytest.mark.parametrize(
    "policy",
    [
        WASMSandboxPolicy(allow_network=True),
        WASMSandboxPolicy(allowed_preopen_dirs=("/tmp",)),
        WASMSandboxPolicy(env_vars={"API_KEY": "test-token-placeholder"}),
    ],
)
def test_wasm_host_policy_rejects_unenforceable_widening_fields(
    monkeypatch: pytest.MonkeyPatch,
    policy: WASMSandboxPolicy,
    use_minimal_wasmtime: bool,
) -> None:
    """Verify a host policy fails closed on widening fields no runtime can enforce, with or without wasmtime."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", build_fake_wasmtime_module() if use_minimal_wasmtime else None)

    with pytest.raises(ImproperConfigurationError):
        WASMPluginHost(policy=policy)


@pytest.mark.parametrize(
    "policy",
    [
        WASMSandboxPolicy(allow_network=True),
        WASMSandboxPolicy(allowed_preopen_dirs=("/tmp",)),
        WASMSandboxPolicy(env_vars={"API_KEY": "test-token-placeholder"}),
        WASMSandboxPolicy(epoch_timeout_ms=250),
    ],
)
def test_wasm_unsupported_policy_fails_closed_on_wasmtime_register(
    monkeypatch: pytest.MonkeyPatch,
    policy: WASMSandboxPolicy,
) -> None:
    """Verify guest registration rejects policy fields the installed runtime cannot enforce."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", build_fake_wasmtime_module())

    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="wasm_guest", wasm_source=WASM_MAGIC_HEADER, policy=policy)
    with pytest.raises(ImproperConfigurationError):
        host.register_module(cfg)


@pytest.mark.parametrize("use_minimal_wasmtime", [False, True])
def test_wasm_host_policy_accepts_custom_epoch_timeout_for_exports(
    monkeypatch: pytest.MonkeyPatch,
    use_minimal_wasmtime: bool,
) -> None:
    """Verify a host policy with a custom epoch_timeout_ms serves exports modules on any runtime."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", build_fake_wasmtime_module() if use_minimal_wasmtime else None)

    host = WASMPluginHost(policy=WASMSandboxPolicy(epoch_timeout_ms=250))
    host.register_module(
        WASMModuleConfig(name="ping_guest", wasm_source=WASM_MAGIC_HEADER), exports={"ping": lambda: "pong"}
    )
    assert host.get_module("ping_guest").policy == WASMSandboxPolicy(epoch_timeout_ms=250)
    assert host.call_export("ping_guest", "ping") == "pong"


@pytest.mark.parametrize("runtime", ["absent", "minimal", "installed"])
@pytest.mark.parametrize(
    ("policy", "field"),
    [
        (WASMSandboxPolicy(allow_network=True), "allow_network"),
        (WASMSandboxPolicy(allowed_preopen_dirs=("/tmp",)), "allowed_preopen_dirs"),
        (WASMSandboxPolicy(env_vars={"API_KEY": "test-token-placeholder"}), "env_vars"),
    ],
)
def test_wasm_security_widening_policy_fails_closed_on_exports(
    monkeypatch: pytest.MonkeyPatch,
    policy: WASMSandboxPolicy,
    field: str,
    runtime: str,
) -> None:
    """Verify exports-mode registration rejects each widening field by name, whatever runtime is installed."""
    if runtime == "installed" and wasm_mod._get_wasmtime() is None:
        pytest.skip("wasmtime extra is not installed")
    if runtime != "installed":
        monkeypatch.setattr(wasm_mod, "_wasmtime", build_fake_wasmtime_module() if runtime == "minimal" else None)

    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="exports_guest", wasm_source=WASM_MAGIC_HEADER, policy=policy)
    with pytest.raises(ImproperConfigurationError, match=rf"WASMSandboxPolicy\.{field} cannot apply to Python exports"):
        host.register_module(cfg, exports={"ping": lambda: "pong"})
    assert "exports_guest" not in host.registered_modules


@pytest.mark.parametrize("use_minimal_wasmtime", [False, True])
def test_wasm_exports_mode_accepts_custom_epoch_timeout_ms(
    monkeypatch: pytest.MonkeyPatch,
    use_minimal_wasmtime: bool,
) -> None:
    """Verify exports_mode=True accepts positive custom epoch_timeout_ms and executes exports."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", build_fake_wasmtime_module() if use_minimal_wasmtime else None)

    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="exports_guest", wasm_source=WASM_MAGIC_HEADER, policy=_PRODUCTION_POLICY)
    host.register_module(cfg, exports={"ping": lambda: "pong"})
    assert host.call_export("exports_guest", "ping") == "pong"


def test_wasm_host_enforces_wasi_limits_and_epoch_ticker_idle_exit(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify WASMPluginHost configures fuel, limits, and WASI, and its epoch ticker exits once idle."""
    events: list[tuple[str, Any]] = []
    ticker_seen: list[bool] = []
    ticker_name = "vertebra-wasm-epoch-wasi_mod"

    def _run_export(_st: Any, val: int) -> int:
        ticker_seen.append(any(t.name == ticker_name for t in threading.enumerate()))
        return val * 2

    fake_wt = build_fake_wasmtime_module(
        epoch_interruption=True,
        wasi=True,
        events=events,
        exports={"ok": lambda _st, x: x + 1},
        linker_exports={
            "run": _run_export,
            "trap": lambda _st: (_ for _ in ()).throw(RuntimeError("epoch trap")),
        },
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    policy = WASMSandboxPolicy(
        max_memory_bytes=4096,
        max_fuel=5000,
        epoch_timeout_ms=150,
        allow_network=True,
        allowed_preopen_dirs=(str(tmp_path),),
        env_vars={"APP_ENV": "test-token-placeholder"},
    )
    host = WASMPluginHost(policy=policy)
    host.register_module(WASMModuleConfig(name="wasi_mod", wasm_source=WASM_MAGIC_HEADER, policy=policy))
    assert host.call_export("wasi_mod", "run", 21) == 42

    assert ("engine_init", (True, True)) in events
    assert ("set_fuel", 5000) in events
    assert ("set_limits", (4096, 10_000)) in events
    assert ("set_epoch_deadline", 16) in events
    assert ("inherit_network", True) in events
    assert ("env", [("APP_ENV", "test-token-placeholder")]) in events
    resolved_dir = str(tmp_path.resolve())
    assert ("preopen_dir", (resolved_dir, "/preopen/0", False)) in events
    assert ("set_wasi", False) in events
    assert ("define_wasi", None) in events
    assert ("linker_instantiate_pre", True) in events
    assert ("instance_pre_instantiate", None) in events
    assert not any(ev[0] == "inherit_env" for ev in events)
    assert events.index(("set_wasi", False)) < events.index(("set_epoch_deadline", 16))
    assert ticker_seen == [True]

    with pytest.raises(WASMExecutionError, match="epoch trap"):
        host.call_export("wasi_mod", "trap")

    for thread in threading.enumerate():
        if thread.name == ticker_name:
            thread.join(timeout=1.0)
    assert not any(t.name == ticker_name and t.is_alive() for t in threading.enumerate())

    events.clear()
    pure_policy = WASMSandboxPolicy(max_memory_bytes=4096, max_fuel=5000, epoch_timeout_ms=150)
    host.register_module(WASMModuleConfig(name="pure_mod", wasm_source=WASM_MAGIC_HEADER, policy=pure_policy))
    assert host.call_export("pure_mod", "ok", 10) == 11
    assert ("direct_instance", None) in events
    assert not any(ev[0] == "wasi_init" for ev in events)


@_requires_wasmtime
def test_wasm_wasmtime_mode_runs_production_policy() -> None:
    """Verify the production policy registers and runs a compiled Wasmtime guest module."""
    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="math_guest", wasm_source=_ADD_WASM, policy=_PRODUCTION_POLICY))
    assert host.call_export("math_guest", "add", 20, 22) == 42


@_requires_wasmtime
def test_wasm_wasmtime_epoch_timeout_interrupts_spinning_guest() -> None:
    """Verify epoch_timeout_ms traps a spinning Wasmtime guest before its fuel runs out."""
    host = WASMPluginHost()
    policy = WASMSandboxPolicy(max_fuel=2_000_000_000, epoch_timeout_ms=50)
    host.register_module(WASMModuleConfig(name="spin_guest", wasm_source=_SPIN_WASM, policy=policy))
    with pytest.raises(WASMExecutionError, match="interrupt"):
        host.call_export("spin_guest", "spin")


def _read_guest_environ(host: WASMPluginHost, module_name: str) -> tuple[int, bytes]:
    r"""Read the WASI environment a guest sees through its ``env_count``, ``env_size``, and ``env_byte`` exports.

    Args:
        host: Host with the ``_ENV_READER_WAT`` guest registered.
        module_name: Registered module name.

    Returns:
        The variable count and the raw ``KEY=VALUE\\0`` environment block.
    """
    count = host.call_export(module_name, "env_count")
    size = host.call_export(module_name, "env_size")
    block = bytes(host.call_export(module_name, "env_byte", index) for index in range(size))
    return count, block


@pytest.mark.parametrize(
    ("env_vars", "expected_block"),
    [
        ({"APP_MODE": "edge"}, b"APP_MODE=edge\x00"),
        ({"APP_MODE": "edge", "REGION": "eu-west", "EMPTY": ""}, b"APP_MODE=edge\x00REGION=eu-west\x00EMPTY=\x00"),
    ],
)
def test_wasm_wasmtime_guest_receives_exactly_policy_env_vars(
    monkeypatch: pytest.MonkeyPatch,
    env_vars: dict[str, str],
    expected_block: bytes,
) -> None:
    """Verify a Wasmtime WASI guest sees the policy's env_vars and none of the host environment."""
    wasm_source = pytest.importorskip("wasmtime").wat2wasm(_ENV_READER_WAT)
    monkeypatch.setenv("VERTEBRA_WASM_HOST_ONLY", "host-secret-placeholder")
    host = WASMPluginHost()
    policy = WASMSandboxPolicy(env_vars=env_vars)
    host.register_module(WASMModuleConfig(name="env_guest", wasm_source=wasm_source, policy=policy))
    assert _read_guest_environ(host, "env_guest") == (len(env_vars), expected_block)


@pytest.mark.parametrize(
    ("env_vars", "message"),
    [
        ({"": "value"}, "must be non-empty"),
        ({"APP=MODE": "edge"}, "neither '=' nor NUL"),
        ({"APP\x00MODE": "edge"}, "neither '=' nor NUL"),
        ({"APP_MODE": "ed\x00ge"}, "must not contain NUL"),
    ],
)
def test_wasm_policy_rejects_malformed_env_vars(env_vars: dict[str, str], message: str) -> None:
    """Verify WASMSandboxPolicy rejects env_vars entries that cannot form a ``KEY=VALUE`` WASI variable."""
    with pytest.raises(ValueError, match=message):
        WASMSandboxPolicy(env_vars=env_vars)


def test_wasm_wasi_guest_runs_under_default_policy() -> None:
    """Verify a WASI guest instantiates without widening fields and gets stdout but no args."""
    wasm_source = pytest.importorskip("wasmtime").wat2wasm(_STDIO_ARGS_WAT)
    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="stdio_guest", wasm_source=wasm_source))
    assert host.call_export("stdio_guest", "say_hello") == 6
    assert host.call_export("stdio_guest", "argc") == 0


def test_wasm_wasi_guest_fails_closed_without_wasi_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify registering a WASI-importing guest on a runtime without WASI linking raises at registration."""
    fake_wt = build_fake_wasmtime_module(
        imports_spec=(SimpleNamespace(module="wasi_snapshot_preview1", name="fd_write"),),
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost()
    with pytest.raises(ImproperConfigurationError, match="imports WASI"):
        host.register_module(WASMModuleConfig(name="stdio_guest", wasm_source=WASM_MAGIC_HEADER))
    assert "stdio_guest" not in host.registered_modules


def test_wasm_module_inherits_host_policy() -> None:
    """Verify a guest registered without a policy runs under the host policy, env_vars included."""
    wasm_source = pytest.importorskip("wasmtime").wat2wasm(_ENV_READER_WAT)
    host_policy = WASMSandboxPolicy(max_fuel=5_000_000, env_vars={"APP_MODE": "edge", "REGION": "eu-west"})
    host = WASMPluginHost(policy=host_policy)
    host.register_module(WASMModuleConfig(name="env_guest", wasm_source=wasm_source))
    assert host.get_module("env_guest").policy == host_policy
    assert _read_guest_environ(host, "env_guest") == (2, b"APP_MODE=edge\x00REGION=eu-west\x00")


@pytest.mark.parametrize("with_ceiling", [False, True])
def test_wasm_preopen_dirs_are_stored_resolved(tmp_path: Path, with_ceiling: bool) -> None:
    """Verify registration stores each preopen as a resolved absolute path, following symlinks."""
    wasm_source = pytest.importorskip("wasmtime").wat2wasm(_ENV_READER_WAT)
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    (tmp_path / "link").symlink_to(real_dir, target_is_directory=True)
    host = WASMPluginHost(policy=WASMSandboxPolicy(allowed_preopen_dirs=(str(tmp_path),)) if with_ceiling else None)
    policy = WASMSandboxPolicy(allowed_preopen_dirs=(f"{tmp_path}/link/../real/../link",))
    host.register_module(WASMModuleConfig(name="dir_guest", wasm_source=wasm_source, policy=policy))
    stored = host.get_module("dir_guest").policy
    assert stored is not None
    assert stored.allowed_preopen_dirs == (str(real_dir.resolve()),)
    assert host.call_export("dir_guest", "env_count") == 0


@pytest.mark.parametrize(
    ("host_dir", "module_dir"),
    [(None, "missing"), (".", "missing"), ("missing", None)],
    ids=["no-ceiling", "within-ceiling", "inherited"],
)
def test_wasm_missing_preopen_dir_is_rejected(tmp_path: Path, host_dir: str | None, module_dir: str | None) -> None:
    """Verify registration rejects a preopen directory that does not exist, whether its own or inherited."""
    pytest.importorskip("wasmtime")
    host = WASMPluginHost(
        policy=None if host_dir is None else WASMSandboxPolicy(allowed_preopen_dirs=(str(tmp_path / host_dir),))
    )
    policy = None if module_dir is None else WASMSandboxPolicy(allowed_preopen_dirs=(str(tmp_path / module_dir),))
    with pytest.raises(ImproperConfigurationError, match="does not exist"):
        host.register_module(WASMModuleConfig(name="dir_guest", wasm_source=_ADD_WASM, policy=policy))
    assert "dir_guest" not in host.registered_modules


def test_wasm_inherited_preopen_swapped_before_registration_is_rejected(tmp_path: Path) -> None:
    """Verify an inherited host directory replaced by an outside symlink before registration is rejected."""
    pytest.importorskip("wasmtime")
    host_dir = tmp_path / "host"
    outside_dir = tmp_path / "outside"
    host_dir.mkdir()
    outside_dir.mkdir()
    host = WASMPluginHost(policy=WASMSandboxPolicy(allowed_preopen_dirs=(str(host_dir),)))
    host_dir.rmdir()
    host_dir.symlink_to(outside_dir, target_is_directory=True)
    with pytest.raises(ImproperConfigurationError, match=r"WASMSandboxPolicy\.allowed_preopen_dirs"):
        host.register_module(WASMModuleConfig(name="dir_guest", wasm_source=_ADD_WASM))
    assert "dir_guest" not in host.registered_modules


@pytest.mark.parametrize("with_ceiling", [False, True])
def test_wasm_preopen_swapped_for_symlink_after_registration_is_refused(tmp_path: Path, with_ceiling: bool) -> None:
    """Verify a preopen directory replaced by a symlink pointing outside the host directory is refused at call time."""
    wasm_source = pytest.importorskip("wasmtime").wat2wasm(_ENV_READER_WAT)
    host_dir = tmp_path / "host"
    outside_dir = tmp_path / "outside"
    plugin_dir = host_dir / "plugins"
    plugin_dir.mkdir(parents=True)
    outside_dir.mkdir()
    (host_dir / "link").symlink_to(plugin_dir, target_is_directory=True)
    host = WASMPluginHost(policy=WASMSandboxPolicy(allowed_preopen_dirs=(str(host_dir),)) if with_ceiling else None)
    policy = WASMSandboxPolicy(allowed_preopen_dirs=(str(host_dir / "link"),))
    host.register_module(WASMModuleConfig(name="dir_guest", wasm_source=wasm_source, policy=policy))
    assert host.call_export("dir_guest", "env_count") == 0

    plugin_dir.rmdir()
    plugin_dir.symlink_to(outside_dir, target_is_directory=True)
    with pytest.raises(WASMExecutionError, match="no longer resolves"):
        host.call_export("dir_guest", "env_count")

    plugin_dir.unlink()
    with pytest.raises(WASMExecutionError, match="no longer resolves"):
        host.call_export("dir_guest", "env_count")


def test_wasm_module_narrows_host_policy(tmp_path: Path) -> None:
    """Verify a guest policy that stays within the host policy registers and applies its own values."""
    wasm_source = pytest.importorskip("wasmtime").wat2wasm(_ENV_READER_WAT)
    (tmp_path / "plugins").mkdir()
    host = WASMPluginHost(
        policy=WASMSandboxPolicy(
            max_fuel=5_000_000,
            allowed_preopen_dirs=(str(tmp_path),),
            env_vars={"APP_MODE": "edge", "REGION": "eu-west"},
        )
    )
    narrowed = WASMSandboxPolicy(
        max_fuel=1_000_000,
        max_memory_bytes=1_048_576,
        epoch_timeout_ms=100,
        allowed_preopen_dirs=(str(tmp_path / "plugins"),),
        env_vars={"APP_MODE": "staging"},
    )
    host.register_module(WASMModuleConfig(name="env_guest", wasm_source=wasm_source, policy=narrowed))
    assert host.get_module("env_guest").policy == narrowed
    assert _read_guest_environ(host, "env_guest") == (1, b"APP_MODE=staging\x00")


_CEILING_POLICY = WASMSandboxPolicy(
    max_memory_bytes=64 * 1024 * 1024,
    max_fuel=1_000_000,
    epoch_timeout_ms=200,
    allowed_preopen_dirs=("/srv/data",),
    env_vars={"APP_MODE": "edge"},
)


@_requires_wasmtime
@pytest.mark.parametrize("exports", [None, {"add": lambda a, b: a + b}])
@pytest.mark.parametrize(
    ("policy", "widened"),
    [
        (
            WASMSandboxPolicy(max_memory_bytes=128 * 1024 * 1024, max_fuel=100, epoch_timeout_ms=100),
            {"max_memory_bytes"},
        ),
        (WASMSandboxPolicy(max_fuel=2_000_000, epoch_timeout_ms=100), {"max_fuel"}),
        (WASMSandboxPolicy(max_fuel=100, epoch_timeout_ms=1_000), {"epoch_timeout_ms"}),
        (WASMSandboxPolicy(max_fuel=100, epoch_timeout_ms=100, allow_network=True), {"allow_network"}),
        (
            WASMSandboxPolicy(max_fuel=100, epoch_timeout_ms=100, allowed_preopen_dirs=("/usr/../etc",)),
            {"allowed_preopen_dirs"},
        ),
        (
            WASMSandboxPolicy(max_fuel=100, epoch_timeout_ms=100, env_vars={"API_KEY": "test-token-placeholder"}),
            {"env_vars"},
        ),
        (WASMSandboxPolicy(max_fuel=2_000_000, epoch_timeout_ms=1_000), {"max_fuel", "epoch_timeout_ms"}),
    ],
)
def test_wasm_module_policy_widening_host_policy_is_rejected(
    policy: WASMSandboxPolicy,
    widened: set[str],
    exports: dict[str, Callable[..., Any]] | None,
) -> None:
    """Verify registration rejects a module policy that widens the host policy and names each widened field."""
    host = WASMPluginHost(policy=_CEILING_POLICY)
    cfg = WASMModuleConfig(name="wide_guest", wasm_source=_ADD_WASM, policy=policy)
    with pytest.raises(ImproperConfigurationError, match="widens the host policy") as exc_info:
        host.register_module(cfg, exports=exports)
    named = {
        field for field in WASMSandboxPolicy.__struct_fields__ if f"WASMSandboxPolicy.{field}" in str(exc_info.value)
    }
    assert named == widened
    assert "wide_guest" not in host.registered_modules


def test_wasm_exports_epoch_timeout_fails_overrunning_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify call_export raises once an exports-mode callable returns after epoch_timeout_ms."""
    now_ns = 0

    def _monotonic_ns() -> int:
        return now_ns

    def _overrun() -> None:
        nonlocal now_ns
        now_ns += 25_000_000

    monkeypatch.setattr(wasm_mod, "time", SimpleNamespace(monotonic_ns=_monotonic_ns, monotonic=time.monotonic))
    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(name="spin_guest", wasm_source=_SPIN_WASM, policy=WASMSandboxPolicy(epoch_timeout_ms=20)),
        exports={"spin": _overrun},
    )
    with pytest.raises(WASMExecutionError, match="epoch_timeout_ms"):
        host.call_export("spin_guest", "spin")


@pytest.mark.parametrize("call_path", ["call_json", "call_msgpack"])
def test_wasm_exports_deadline_applies_to_encoded_call_paths(
    call_path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify call_json and call_msgpack enforce the exports-mode deadline."""
    now_ns = 0

    def _monotonic_ns() -> int:
        return now_ns

    def _slow_echo(mv: memoryview) -> bytes:
        nonlocal now_ns
        now_ns += 25_000_000
        return bytes(mv)

    monkeypatch.setattr(wasm_mod, "time", SimpleNamespace(monotonic_ns=_monotonic_ns, monotonic=time.monotonic))
    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(
            name="slow_guest",
            wasm_source=WASM_MAGIC_HEADER,
            policy=WASMSandboxPolicy(epoch_timeout_ms=20),
        ),
        exports={"echo": _slow_echo},
    )
    with pytest.raises(WASMExecutionError, match="epoch_timeout_ms"):
        getattr(host, call_path)("slow_guest", "echo", MyStruct(id=1, data="slow"), return_type=MyStruct)


def test_wasm_register_enables_write_only_epoch_interruption(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify register_module enables epoch interruption exposed as a setter-only Config property."""
    fake_wt = build_fake_wasmtime_module(epoch_interruption=True)
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="epoch_guest", wasm_source=WASM_MAGIC_HEADER, policy=_PRODUCTION_POLICY))
    assert fake_wt.epoch_interruption_writes == [True]


@_requires_wasmtime
def test_wasm_concurrent_calls_keep_their_own_epoch_budget() -> None:
    """Verify a later call on a shared engine is not trapped early by an earlier call's deadline."""
    host = WASMPluginHost()
    policy = WASMSandboxPolicy(max_fuel=10_000_000_000, epoch_timeout_ms=250)
    host.register_module(WASMModuleConfig(name="spin_shared", wasm_source=_SPIN_WASM, policy=policy))
    barrier = threading.Barrier(2)
    results: dict[str, tuple[float, str]] = {}

    def _spin(label: str, delay: float) -> None:
        barrier.wait()
        time.sleep(delay)
        started = time.perf_counter()
        try:
            host.call_export("spin_shared", "spin")
        except WASMExecutionError as exc:
            results[label] = (time.perf_counter() - started, str(exc))

    threads = [
        threading.Thread(target=_spin, args=("a", 0.0)),
        threading.Thread(target=_spin, args=("b", 0.1)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert set(results) == {"a", "b"}
    for elapsed, text in results.values():
        assert "interrupt" in text
        assert elapsed >= 0.25


def _register_tick_module(monkeypatch: pytest.MonkeyPatch, *, set_limits_failures: int) -> WASMPluginHost:
    """Register ``tick_mod`` on an epoch-capable fake runtime whose ``wait_tick`` export waits for an epoch tick.

    Args:
        monkeypatch: Fixture used to install the fake runtime.
        set_limits_failures: Number of initial ``Store.set_limits`` calls that raise.

    Returns:
        The host with ``tick_mod`` registered.
    """
    ticked = threading.Event()
    fake_wt = build_fake_wasmtime_module(
        epoch_interruption=True,
        on_increment=ticked.set,
        set_limits_failures=set_limits_failures,
        exports={"wait_tick": lambda _st: ticked.wait(timeout=1.0)},
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)
    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="tick_mod", wasm_source=WASM_MAGIC_HEADER, policy=_PRODUCTION_POLICY))
    return host


def _assert_ticker_ticks_then_exits(host: WASMPluginHost) -> None:
    """Assert that a ``tick_mod`` call sees an epoch tick and that the ticker thread exits once idle.

    Args:
        host: Host with ``tick_mod`` registered by ``_register_tick_module``.
    """
    ticker_name = "vertebra-wasm-epoch-tick_mod"
    assert host.call_export("tick_mod", "wait_tick") is True
    for thread in threading.enumerate():
        if thread.name == ticker_name:
            thread.join(timeout=1.0)
    assert not any(t.name == ticker_name and t.is_alive() for t in threading.enumerate())


def test_wasm_epoch_ticker_recovers_after_store_setup_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify a Store setup failure before the guest runs leaves the epoch ticker able to tick and exit."""
    host = _register_tick_module(monkeypatch, set_limits_failures=1)
    with pytest.raises(WASMExecutionError, match="limits rejected"):
        host.call_export("tick_mod", "wait_tick")
    _assert_ticker_ticks_then_exits(host)


def test_wasm_epoch_ticker_recovers_after_thread_start_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify a ticker thread that fails to start leaves no in-flight call registered."""

    class _FailingThread:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            _ = (args, kwargs)

        def start(self) -> None:
            msg = "thread start failed"
            raise RuntimeError(msg)

    host = _register_tick_module(monkeypatch, set_limits_failures=0)
    with monkeypatch.context() as patch:
        patch.setattr(
            wasm_mod,
            "threading",
            SimpleNamespace(Thread=_FailingThread, Lock=threading.Lock, current_thread=threading.current_thread),
        )
        with pytest.raises(WASMExecutionError, match="thread start failed"):
            host.call_export("tick_mod", "wait_tick")
    _assert_ticker_ticks_then_exits(host)


@pytest.mark.parametrize(
    "struct_cls",
    [WASMHttpEnvelope, WASMHttpResponse, WASMSandboxPolicy, WASMModuleConfig, wasm_mod._CompiledArtifact],
)
def test_wasm_structs_enable_gc(struct_cls: type[msgspec.Struct]) -> None:
    """Verify WASM envelope, policy, module config, and compiled artifact structs run with GC tracking enabled."""
    assert struct_cls.__struct_config__.gc is True


def test_wasm_compiled_artifact_is_gc_tracked() -> None:
    """Verify _CompiledArtifact instances storing GC-tracked Python objects are tracked by cyclic GC."""
    artifact = wasm_mod._CompiledArtifact(
        engine=[],
        artifact={},
        ticker=None,
        link_wasi=False,
        is_component=False,
        link_http=False,
    )
    assert gc.is_tracked(artifact) is True


@pytest.mark.parametrize("call_path", ["call_json", "call_msgpack"])
@pytest.mark.parametrize("echo_kind", ["direct", "subview"])
def test_wasm_arena_reuse_and_echo_memoryview_detachment(call_path: str, echo_kind: str) -> None:
    """Verify repeated calls reuse the thread-local arena and detach aliased memoryview outputs cleanly."""
    seen_arena_ids: list[int] = []

    def _echo(mv: memoryview) -> memoryview:
        seen_arena_ids.append(id(mv.obj))
        return mv if echo_kind == "direct" else mv[:]

    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(name="arena_guest", wasm_source=WASM_MAGIC_HEADER),
        exports={"echo": _echo},
    )
    caller = getattr(host, call_path)

    first = caller("arena_guest", "echo", MyStruct(id=1, data="first"), return_type=MyStruct)
    second = caller("arena_guest", "echo", MyStruct(id=2, data="second-payload"), return_type=MyStruct)
    assert first == MyStruct(id=1, data="first")
    assert second == MyStruct(id=2, data="second-payload")
    assert len(seen_arena_ids) == 2
    assert seen_arena_ids[0] == seen_arena_ids[1]

    raw_first = caller("arena_guest", "echo", MyStruct(id=3, data="mv-one"), return_type=memoryview)
    assert isinstance(raw_first, memoryview)
    first_snapshot = bytes(raw_first)
    raw_second = caller("arena_guest", "echo", MyStruct(id=4, data="mv-two-longer"), return_type=memoryview)
    assert isinstance(raw_second, memoryview)
    assert bytes(raw_first) == first_snapshot
    assert bytes(raw_first) != bytes(raw_second)
    assert id(raw_first.obj) != seen_arena_ids[0]
    assert id(raw_second.obj) != seen_arena_ids[0]
    assert len(set(seen_arena_ids)) == 1


@pytest.mark.parametrize("call_path", ["call_json", "call_msgpack"])
def test_wasm_arena_detaches_aliased_memoryview_for_any_return_type(
    monkeypatch: pytest.MonkeyPatch,
    call_path: str,
) -> None:
    """Verify an aliased memoryview returned when ``return_type is Any`` is copied to bytes and arena is unpinned."""
    seen_arena_ids: list[int] = []

    def _echo(mv: memoryview) -> memoryview:
        seen_arena_ids.append(id(mv.obj))
        return mv[:]

    class _PassthroughPlan:
        def decode_buffer(self, buf: Any, *, format: str = "json") -> Any:
            _ = format
            return buf

    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(name="alias_guest", wasm_source=WASM_MAGIC_HEADER),
        exports={"echo": _echo},
    )
    monkeypatch.setattr(TypeCodecRegistry, "compile", classmethod(lambda _cls, _t: _PassthroughPlan()))

    caller = getattr(host, call_path)
    first = caller("alias_guest", "echo", MyStruct(id=10, data="alpha"), return_type=Any)
    second = caller("alias_guest", "echo", MyStruct(id=20, data="beta-longer"), return_type=Any)
    assert isinstance(first, bytes)
    assert isinstance(second, bytes)
    assert first != second
    assert len(seen_arena_ids) == 2
    assert seen_arena_ids[0] == seen_arena_ids[1]


@pytest.mark.parametrize("call_path", ["call_json", "call_msgpack"])
def test_wasm_arena_releases_on_memory_and_timeout_errors(call_path: str) -> None:
    """Verify max_memory_bytes and epoch_timeout_ms errors release the arena view so later calls reuse it."""
    seen_arena_ids: list[int] = []
    delay = [0.0]

    def _export(mv: memoryview) -> bytes:
        seen_arena_ids.append(id(mv.obj))
        if delay[0] > 0.0:
            time.sleep(delay[0])
        return bytes(mv)

    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(
            name="bounded_guest",
            wasm_source=WASM_MAGIC_HEADER,
            policy=WASMSandboxPolicy(max_memory_bytes=64, epoch_timeout_ms=20),
        ),
        exports={"echo": _export},
    )
    caller = getattr(host, call_path)

    ok_before = caller("bounded_guest", "echo", MyStruct(id=1, data="ok"), return_type=MyStruct)
    assert ok_before == MyStruct(id=1, data="ok")

    with pytest.raises(WASMExecutionError, match="max_memory_bytes"):
        caller("bounded_guest", "echo", MyStruct(id=2, data="x" * 128), return_type=MyStruct)

    delay[0] = 0.05
    with pytest.raises(WASMExecutionError, match="epoch_timeout_ms"):
        caller("bounded_guest", "echo", MyStruct(id=3, data="slow"), return_type=MyStruct)

    delay[0] = 0.0
    ok_after = caller("bounded_guest", "echo", MyStruct(id=4, data="ok"), return_type=MyStruct)
    assert ok_after == MyStruct(id=4, data="ok")
    assert len(seen_arena_ids) == 3
    assert len(set(seen_arena_ids)) == 1


def test_wasm_call_json_decodes_str_host_export_directly() -> None:
    """Verify call_json decodes string host-export responses directly without extra bytes/str conversions."""
    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(name="str_guest", wasm_source=WASM_MAGIC_HEADER),
        exports={"echo_str": lambda mv: bytes(mv).decode("utf-8")},
    )
    result = host.call_json("str_guest", "echo_str", MyStruct(id=7, data="str-out"), return_type=MyStruct)
    assert result == MyStruct(id=7, data="str-out")


@pytest.mark.parametrize(
    ("raw", "expected_valid", "expected_component"),
    [
        (WASM_MAGIC_HEADER, True, False),
        (WASM_COMPONENT_MAGIC_HEADER, True, True),
        (b"\x00asm\x01\x00\x00", False, False),
        (b"not-wasm-header", False, False),
    ],
)
def test_wasm_component_header_detection(raw: bytes, expected_valid: bool, expected_component: bool) -> None:
    """Verify WASMModuleConfig distinguishes core modules, Component Model binaries, and invalid headers."""
    assert WASMModuleConfig.validate_binary(raw) is expected_valid
    assert WASMModuleConfig.is_component(raw) is expected_component


@_requires_wasmtime
def test_wasm_component_binary_validation_and_execution() -> None:
    """Verify Component Model binaries validate, execute top-level and iface#func exports, and enforce budgets."""
    wt = pytest.importorskip("wasmtime")
    math_bytes = bytes(wt.wat2wasm(_COMPONENT_MATH_WAT))
    spin_bytes = bytes(wt.wat2wasm(_COMPONENT_SPIN_WAT))
    mem_bytes = bytes(wt.wat2wasm(_COMPONENT_MEMORY_WAT))

    assert math_bytes[:8] == WASM_COMPONENT_MAGIC_HEADER
    assert WASMModuleConfig.validate_binary(math_bytes) is True
    assert WASMModuleConfig.is_component(math_bytes) is True

    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="comp_math", wasm_source=math_bytes, policy=_PRODUCTION_POLICY))
    assert host.call_export("comp_math", "add", 20, 22) == 42
    assert host.call_export("comp_math", "vertebra:test/math@0.1.0#mul", 6, 7) == 42

    host.register_module(
        WASMModuleConfig(
            name="comp_fuel",
            wasm_source=spin_bytes,
            policy=WASMSandboxPolicy(max_fuel=10, epoch_timeout_ms=500),
        )
    )
    with pytest.raises(WASMExecutionError, match="fuel"):
        host.call_export("comp_fuel", "spin")

    host.register_module(
        WASMModuleConfig(
            name="comp_epoch",
            wasm_source=spin_bytes,
            policy=WASMSandboxPolicy(max_fuel=2_000_000_000, epoch_timeout_ms=50),
        )
    )
    with pytest.raises(WASMExecutionError, match="interrupt"):
        host.call_export("comp_epoch", "spin")

    host.register_module(
        WASMModuleConfig(
            name="comp_mem",
            wasm_source=mem_bytes,
            policy=WASMSandboxPolicy(max_memory_bytes=65536),
        )
    )
    with pytest.raises(WASMExecutionError, match="memory"):
        host.call_export("comp_mem", "ok")


@_requires_wasmtime
@pytest.mark.parametrize(
    "missing_export",
    ["missing", "missing_iface#mul", "vertebra:test/math@0.1.0#missing"],
)
def test_wasm_component_missing_export_raises(missing_export: str) -> None:
    """Verify calling a missing top-level or namespaced component export raises WASMExecutionError."""
    wt = pytest.importorskip("wasmtime")
    math_bytes = bytes(wt.wat2wasm(_COMPONENT_MATH_WAT))

    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="comp_math", wasm_source=math_bytes, policy=_PRODUCTION_POLICY))
    with pytest.raises(WASMExecutionError, match="not found"):
        host.call_export("comp_math", missing_export)


@pytest.mark.parametrize("allow_network", [False, True])
@pytest.mark.parametrize(
    "component_type",
    ["missing", None, SimpleNamespace(), SimpleNamespace(imports="not-callable")],
)
def test_wasm_component_uninspectable_imports_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
    allow_network: bool,
    component_type: Any,
) -> None:
    """Verify component registration fails closed when Component.type.imports is missing or not callable."""
    fake_wt = build_fake_wasmtime_module(
        wasi=True,
        wasi_http=True,
        component=True,
        component_type=component_type,
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost(policy=WASMSandboxPolicy(allow_network=allow_network))
    cfg = WASMModuleConfig(name="uninspectable_comp", wasm_source=WASM_COMPONENT_MAGIC_HEADER)
    with pytest.raises(ImproperConfigurationError, match=r"Component\.type\.imports"):
        host.register_module(cfg)
    assert "uninspectable_comp" not in host.registered_modules


@pytest.mark.parametrize(
    "component_attr",
    [None, SimpleNamespace(Linker=SimpleNamespace()), SimpleNamespace(Component=object, Linker=object)],
)
def test_wasm_component_missing_component_runtime_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    component_attr: Any,
) -> None:
    """Verify registering a Component Model binary without complete wasmtime.component support fails closed."""
    fake_wt = build_fake_wasmtime_module()
    if component_attr is not None:
        fake_wt.component = component_attr
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="comp_guest", wasm_source=WASM_COMPONENT_MAGIC_HEADER)
    with pytest.raises(ImproperConfigurationError, match="Component Model"):
        host.register_module(cfg)
    assert "comp_guest" not in host.registered_modules


def _read_component_environ(host: WASMPluginHost, module_name: str) -> list[tuple[str, str]]:
    """Read key/value pairs returned by ``wasi:cli/environment@0.2.0`` inside a WASI 0.2 component."""
    count = host.call_export(module_name, "env-count")
    pairs: list[tuple[str, str]] = []
    for idx in range(count):
        k_len = host.call_export(module_name, "env-key-len", idx)
        key = bytes(host.call_export(module_name, "env-key-byte", idx, pos) for pos in range(k_len)).decode("utf-8")
        v_len = host.call_export(module_name, "env-val-len", idx)
        val = bytes(host.call_export(module_name, "env-val-byte", idx, pos) for pos in range(v_len)).decode("utf-8")
        pairs.append((key, val))
    return pairs


@_requires_wasmtime
@pytest.mark.parametrize(
    "env_vars",
    [
        {},
        {"APP_MODE": "edge"},
        {"APP_MODE": "edge", "REGION": "eu-west", "EMPTY": ""},
    ],
)
def test_wasm_component_wasi_p2_env_and_preopen_isolation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env_vars: dict[str, str],
) -> None:
    """Verify WASI 0.2 components see only policy env_vars and reject preopen symlink swaps at call time."""
    wt = pytest.importorskip("wasmtime")
    comp_bytes = bytes(wt.wat2wasm(_COMPONENT_ENV_WAT))
    monkeypatch.setenv("VERTEBRA_WASM_HOST_ONLY", "host-secret-placeholder")

    host_dir = tmp_path / "host"
    outside_dir = tmp_path / "outside"
    plugin_dir = host_dir / "plugins"
    plugin_dir.mkdir(parents=True)
    outside_dir.mkdir()
    (host_dir / "link").symlink_to(plugin_dir, target_is_directory=True)

    host = WASMPluginHost(policy=WASMSandboxPolicy(allowed_preopen_dirs=(str(host_dir),), env_vars=env_vars))
    cfg = WASMModuleConfig(
        name="comp_env",
        wasm_source=comp_bytes,
        policy=WASMSandboxPolicy(allowed_preopen_dirs=(str(host_dir / "link"),), env_vars=env_vars),
    )
    host.register_module(cfg)
    assert _read_component_environ(host, "comp_env") == list(env_vars.items())

    plugin_dir.rmdir()
    plugin_dir.symlink_to(outside_dir, target_is_directory=True)
    with pytest.raises(WASMExecutionError, match="no longer resolves"):
        host.call_export("comp_env", "env-count")


@_requires_wasmtime
@pytest.mark.parametrize(
    ("wat_source", "interface_kind"),
    [
        (_COMPONENT_HTTP_WAT, "http"),
        (_COMPONENT_SOCKETS_WAT, "sockets"),
    ],
)
def test_wasm_component_network_capability_fail_closed(wat_source: str, interface_kind: str) -> None:
    """Verify components importing wasi:http or wasi:sockets fail closed under allow_network=False."""
    wt = pytest.importorskip("wasmtime")
    comp_bytes = bytes(wt.wat2wasm(wat_source))
    host = WASMPluginHost()

    with pytest.raises(ImproperConfigurationError, match="allow_network=False"):
        host.register_module(WASMModuleConfig(name=f"net_{interface_kind}", wasm_source=comp_bytes))
    assert f"net_{interface_kind}" not in host.registered_modules


@_requires_wasmtime
def test_wasm_component_http_linking_and_core_network_rejection() -> None:
    """Verify allow_network=True links wasi:http components while core preview1 and wasi:sockets reject missing inherit_network."""
    wt = pytest.importorskip("wasmtime")
    http_bytes = bytes(wt.wat2wasm(_COMPONENT_HTTP_WAT))
    sockets_bytes = bytes(wt.wat2wasm(_COMPONENT_SOCKETS_WAT))
    host = WASMPluginHost(policy=WASMSandboxPolicy(allow_network=True))

    host.register_module(WASMModuleConfig(name="comp_http", wasm_source=http_bytes))
    assert host.call_export("comp_http", "ping") == 1

    with pytest.raises(ImproperConfigurationError, match="wasi:sockets"):
        host.register_module(WASMModuleConfig(name="comp_sockets", wasm_source=sockets_bytes))

    with pytest.raises(ImproperConfigurationError, match="allow_network=True"):
        host.register_module(WASMModuleConfig(name="core_net", wasm_source=_ADD_WASM))


def test_wasm_component_fake_runtime_wires_wasip2_and_wasi_http(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify fake component runtime invokes add_wasip2, set_wasi, add_wasi_http, and set_wasi_http when enabled."""
    events: list[tuple[str, Any]] = []
    fake_wt = build_fake_wasmtime_module(
        epoch_interruption=True,
        wasi=True,
        wasi_http=True,
        component=True,
        events=events,
        component_imports={
            "wasi:http/outgoing-handler@0.2.0": object(),
            "wasi:cli/environment@0.2.0": object(),
        },
        component_funcs={"vertebra:test/http@0.1.0#handle": lambda _st, val: f"ok:{val}"},
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    policy = WASMSandboxPolicy(
        max_memory_bytes=8192,
        max_fuel=4000,
        epoch_timeout_ms=200,
        allow_network=True,
        allowed_preopen_dirs=(str(tmp_path),),
        env_vars={"TOKEN": "test-token-placeholder"},
    )
    host = WASMPluginHost(policy=policy)
    host.register_module(WASMModuleConfig(name="fake_comp", wasm_source=WASM_COMPONENT_MAGIC_HEADER))
    assert host.call_export("fake_comp", "vertebra:test/http@0.1.0#handle", "ping") == "ok:ping"

    resolved_dir = str(tmp_path.resolve())
    assert ("inherit_network", True) in events
    assert ("env", [("TOKEN", "test-token-placeholder")]) in events
    assert ("preopen_dir", (resolved_dir, "/preopen/0", False)) in events
    assert ("set_wasi", False) in events
    assert ("add_wasip2", None) in events
    assert ("set_wasi_http", None) in events
    assert ("add_wasi_http", None) in events
    assert ("component_instantiate", None) in events


def test_wasm_reregister_clears_stale_bindings_across_modes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify re-registering a module name between host exports and compiled guests clears stale entries."""
    fake_wt = build_fake_wasmtime_module(
        exports={
            "add": lambda _st, a, b: a + b,
            "shared": lambda _st, a, b: a + b,
        }
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(name="swap_mod", wasm_source=WASM_MAGIC_HEADER),
        exports={"only_host": lambda: "host-v1", "shared": lambda a, b: a * b},
    )
    assert host.call_export("swap_mod", "only_host") == "host-v1"
    assert host.call_export("swap_mod", "shared", 3, 4) == 12

    host.register_module(
        WASMModuleConfig(name="swap_mod", wasm_source=WASM_MAGIC_HEADER),
        exports={"host_v2": lambda: "host-v2"},
    )
    assert host.call_export("swap_mod", "host_v2") == "host-v2"
    with pytest.raises(WASMExecutionError, match="not found"):
        host.call_export("swap_mod", "only_host")

    host.register_module(WASMModuleConfig(name="swap_mod", wasm_source=WASM_MAGIC_HEADER))
    assert host.call_export("swap_mod", "shared", 3, 4) == 7
    assert host.call_export("swap_mod", "add", 10, 5) == 15
    with pytest.raises(WASMExecutionError, match="not found"):
        host.call_export("swap_mod", "host_v2")

    host.register_module(
        WASMModuleConfig(name="swap_mod", wasm_source=WASM_MAGIC_HEADER),
        exports={"host_v3": lambda: "host-v3"},
    )
    assert host.call_export("swap_mod", "host_v3") == "host-v3"
    with pytest.raises(WASMExecutionError, match="not found"):
        host.call_export("swap_mod", "add", 1, 2)


def test_wasm_component_sockets_only_allow_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify WASI 0.2 components allow allow_network=True on sockets-only runtimes while rejecting wasi:http."""
    events: list[tuple[str, Any]] = []
    component_imports: dict[bytes, dict[str, Any]] = {
        WASM_COMPONENT_MAGIC_HEADER + b"sock": {"wasi:sockets/tcp@0.2.0": object()},
        WASM_COMPONENT_MAGIC_HEADER + b"http": {"wasi:http/outgoing-handler@0.2.0": object()},
    }
    fake_wt = build_fake_wasmtime_module(
        wasi=True,
        wasi_http=False,
        component=True,
        events=events,
        component_imports=component_imports,
        component_funcs={"ping": lambda _st: 1},
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost(policy=WASMSandboxPolicy(allow_network=True))
    host.register_module(WASMModuleConfig(name="sock_comp", wasm_source=WASM_COMPONENT_MAGIC_HEADER + b"sock"))
    assert host.call_export("sock_comp", "ping") == 1
    assert ("inherit_network", True) in events
    assert ("set_wasi", False) in events
    assert ("add_wasip2", None) in events

    with pytest.raises(ImproperConfigurationError, match="wasi:http"):
        host.register_module(WASMModuleConfig(name="http_comp", wasm_source=WASM_COMPONENT_MAGIC_HEADER + b"http"))
    assert "http_comp" not in host.registered_modules


_TABLE_GROW_WAT = """
(module
  (table 1 funcref)
  (func (export "grow_or_trap") (param $delta i32) (result i32)
    (local $prev i32)
    (local.set $prev (table.grow (ref.null func) (local.get $delta)))
    (if (i32.eq (local.get $prev) (i32.const -1))
      (then (unreachable)))
    (local.get $prev)))
"""

_OWNED_V1_ECHO_WAT = """
(module
  (memory (export "memory") 2)
  (global $bump (mut i32) (i32.const 1024))
  (global $free_count (mut i32) (i32.const 0))
  (func (export "alloc") (param $size i32) (result i32)
    (local $ptr i32)
    (local.set $ptr (global.get $bump))
    (global.set $bump (i32.add (global.get $bump) (i32.and (i32.add (local.get $size) (i32.const 7)) (i32.const -8))))
    (local.get $ptr))
  (func (export "free") (param $ptr i32) (param $size i32)
    (global.set $free_count (i32.add (global.get $free_count) (i32.const 1))))
  (func (export "echo") (param $in_ptr i32) (param $in_len i32) (result i64)
    (local $out_ptr i32)
    (local $idx i32)
    (local.set $out_ptr (global.get $bump))
    (global.set $bump (i32.add (global.get $bump) (i32.and (i32.add (local.get $in_len) (i32.const 7)) (i32.const -8))))
    (block $done
      (loop $copy
        (br_if $done (i32.ge_u (local.get $idx) (local.get $in_len)))
        (i32.store8
          (i32.add (local.get $out_ptr) (local.get $idx))
          (i32.load8_u (i32.add (local.get $in_ptr) (local.get $idx))))
        (local.set $idx (i32.add (local.get $idx) (i32.const 1)))
        (br $copy)))
    (i64.or
      (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
      (i64.extend_i32_u (local.get $in_len)))))
"""


@pytest.mark.parametrize("call_path", ["call_json", "call_msgpack"])
def test_wasm_generic_return_types_do_not_crash(call_path: str) -> None:
    """Verify generic and PEP 604 union return_type annotations succeed on both encoded and direct host outputs."""
    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(name="generic_guest", wasm_source=WASM_MAGIC_HEADER),
        exports={
            "echo_bytes": bytes,
            "direct_list": lambda _mv: [1, 2, 3],
            "direct_dict": lambda _mv: {"a": 1, "b": 2},
            "direct_none": lambda _mv: None,
        },
    )
    caller = getattr(host, call_path)
    assert caller("generic_guest", "echo_bytes", [10, 20], return_type=list[int]) == [10, 20]
    assert caller("generic_guest", "echo_bytes", {"k": 7}, return_type=dict[str, int] | None) == {"k": 7}
    assert caller("generic_guest", "echo_bytes", None, return_type=dict[str, int] | None) is None
    assert caller("generic_guest", "direct_list", [1], return_type=list[int]) == [1, 2, 3]
    assert caller("generic_guest", "direct_dict", {"a": 1}, return_type=dict[str, int] | None) == {"a": 1, "b": 2}
    assert caller("generic_guest", "direct_dict", {"a": 1}, return_type=dict[str, Any]) == {"a": 1, "b": 2}
    assert caller("generic_guest", "direct_none", None, return_type=dict[str, int] | None) is None


def test_wasm_policy_freezes_env_vars_and_encodes_with_msgspec() -> None:
    """Verify WASMSandboxPolicy.env_vars is a FrozenDict that rejects mutation and encodes via msgspec."""
    source = {"APP_ENV": "edge"}
    policy = WASMSandboxPolicy(env_vars=source)
    source["MUTATED"] = "yes"
    assert dict(policy.env_vars) == {"APP_ENV": "edge"}

    with pytest.raises(TypeError, match="FrozenDict"):
        policy.env_vars["X"] = "1"

    encoded = encode_json_bytes(policy)
    decoded = decode_json(encoded, type=WASMSandboxPolicy)
    assert decoded == policy
    with pytest.raises(TypeError, match="FrozenDict"):
        decoded.env_vars["Y"] = "2"


@_requires_wasmtime
def test_wasm_max_table_elements_enforced_and_widened_fields_checked(tmp_path: Path) -> None:
    """Verify max_table_elements traps table.grow exhaustion and _widened_fields catches table and write widening."""
    with pytest.raises(ValueError, match="max_table_elements must be > 0"):
        WASMSandboxPolicy(max_table_elements=0)

    wt = pytest.importorskip("wasmtime")
    table_bytes = bytes(wt.wat2wasm(_TABLE_GROW_WAT))
    host = WASMPluginHost(
        policy=WASMSandboxPolicy(
            max_table_elements=8,
            allowed_preopen_dirs=(str(tmp_path),),
            allow_preopen_write=False,
        )
    )
    host.register_module(WASMModuleConfig(name="table_guest", wasm_source=table_bytes))
    assert host.call_export("table_guest", "grow_or_trap", 4) == 1
    with pytest.raises(WASMExecutionError, match="unreachable"):
        host.call_export("table_guest", "grow_or_trap", 32)

    with pytest.raises(ImproperConfigurationError, match=r"WASMSandboxPolicy\.max_table_elements"):
        host.register_module(
            WASMModuleConfig(
                name="wide_table",
                wasm_source=_ADD_WASM,
                policy=WASMSandboxPolicy(max_table_elements=64),
            )
        )
    with pytest.raises(ImproperConfigurationError, match=r"WASMSandboxPolicy\.allow_preopen_write"):
        host.register_module(
            WASMModuleConfig(
                name="wide_write",
                wasm_source=_ADD_WASM,
                policy=WASMSandboxPolicy(allow_preopen_write=True),
            )
        )


def test_wasm_preopen_opt_in_writable_and_virtual_guest_paths(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify multiple preopens map to /preopen/0, /preopen/1 and honor opt-in allow_preopen_write."""
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    events: list[tuple[str, Any]] = []
    fake_wt = build_fake_wasmtime_module(
        wasi=True,
        events=events,
        linker_exports={"ping": lambda _st: 1},
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    ro_host = WASMPluginHost(policy=WASMSandboxPolicy(allowed_preopen_dirs=(str(dir_a), str(dir_b))))
    ro_host.register_module(WASMModuleConfig(name="ro_mod", wasm_source=WASM_MAGIC_HEADER))
    assert ro_host.call_export("ro_mod", "ping") == 1
    assert ("preopen_dir", (str(dir_a.resolve()), "/preopen/0", False)) in events
    assert ("preopen_dir", (str(dir_b.resolve()), "/preopen/1", False)) in events

    events.clear()
    rw_host = WASMPluginHost(
        policy=WASMSandboxPolicy(
            allowed_preopen_dirs=(str(dir_a),),
            allow_preopen_write=True,
        )
    )
    rw_host.register_module(WASMModuleConfig(name="rw_mod", wasm_source=WASM_MAGIC_HEADER))
    assert rw_host.call_export("rw_mod", "ping") == 1
    assert ("preopen_dir", (str(dir_a.resolve()), "/preopen/0", True)) in events


def test_wasm_shared_engine_cached_instance_pre_and_bounded_epoch_ticker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify repeated modules share one Engine, reuse InstancePre and ticker thread, and close immediately."""
    events: list[tuple[str, Any]] = []
    seen_thread_ids: list[int] = []
    ticker_name = "vertebra-wasm-epoch-mod_a"

    def _capture_ticker(_st: Any) -> int:
        seen_thread_ids.extend(
            thread.ident for thread in threading.enumerate() if thread.name == ticker_name and thread.ident is not None
        )
        return 1

    fake_wt = build_fake_wasmtime_module(
        epoch_interruption=True,
        wasi=True,
        events=events,
        exports={"run": _capture_ticker},
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="mod_a", wasm_source=WASM_MAGIC_HEADER, policy=_PRODUCTION_POLICY))
    host.register_module(WASMModuleConfig(name="mod_b", wasm_source=WASM_MAGIC_HEADER, policy=_PRODUCTION_POLICY))

    assert sum(1 for ev in events if ev[0] == "engine_init") == 1
    assert sum(1 for ev in events if ev[0] == "linker_instantiate_pre") == 2

    assert host.call_export("mod_a", "run") == 1
    assert host.call_export("mod_b", "run") == 1
    assert len(seen_thread_ids) == 2
    assert seen_thread_ids[0] == seen_thread_ids[1]
    assert sum(1 for ev in events if ev[0] == "instance_pre_instantiate") == 2

    started = time.perf_counter()
    host.close()
    assert time.perf_counter() - started < 0.2
    assert not any(t.name == ticker_name and t.is_alive() for t in threading.enumerate())
    assert host.registered_modules == ()


@_requires_wasmtime
def test_wasm_concurrent_host_registrations_and_calls() -> None:
    """Verify concurrent register_module and call_export calls under the host lock are race-free."""
    host = WASMPluginHost()
    barrier = threading.Barrier(4)
    results_lock = threading.Lock()
    results: list[tuple[int, int, int]] = []

    def _worker(idx: int) -> None:
        barrier.wait()
        name = f"worker_{idx}"
        host.register_module(WASMModuleConfig(name=name, wasm_source=_ADD_WASM, policy=_PRODUCTION_POLICY))
        local_results = [(idx, n, host.call_export(name, "add", idx, n)) for n in range(10)]
        with results_lock:
            results.extend(local_results)

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    host.close()

    assert len(results) == 40
    assert all(actual == idx + n for idx, n, actual in results)


@_requires_wasmtime
@pytest.mark.parametrize("call_path", ["call_json", "call_msgpack"])
def test_wasm_core_owned_v1_linear_memory_round_trip(call_path: str) -> None:
    """Verify core Wasm modules exporting memory/alloc/free round-trip JSON and MsgPack via owned-v1 ABI."""
    wt = pytest.importorskip("wasmtime")
    wasm_bytes = bytes(wt.wat2wasm(_OWNED_V1_ECHO_WAT))
    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="owned_echo", wasm_source=wasm_bytes, policy=_PRODUCTION_POLICY))

    caller = getattr(host, call_path)
    payload = MyStruct(id=42, data="owned-v1")
    assert caller("owned_echo", "echo", payload, return_type=MyStruct) == payload
    assert caller("owned_echo", "echo", [1, 2, 3], return_type=list[int]) == [1, 2, 3]
    host.close()


def test_wasm_core_owned_v1_frees_input_and_output_buffers_on_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify owned-v1 linear-memory ABI frees both output and input buffers via nested try/finally on error."""
    freed: list[tuple[int, int]] = []
    mem_buf = bytearray(4096)

    class _FakeMemory:
        def data_len(self, _store: Any) -> int:
            return len(mem_buf)

        def write(self, _store: Any, data: bytes, start: int) -> int:
            mem_buf[start : start + len(data)] = data
            return len(data)

        def read(self, _store: Any, start: int, stop: int) -> bytearray:
            _ = (start, stop)
            msg = "read failed"
            raise RuntimeError(msg)

    def _alloc(_store: Any, size: int) -> int:
        _ = size
        return 64

    def _free(_store: Any, ptr: int, size: int) -> None:
        freed.append((ptr, size))
        if ptr == 512:
            msg = "output free failed"
            raise RuntimeError(msg)

    def _export(_store: Any, _in_ptr: int, _in_len: int) -> int:
        return (512 << 32) | 16

    fake_wt = build_fake_wasmtime_module(
        exports={
            "memory": _FakeMemory(),
            "alloc": _alloc,
            "free": _free,
            "echo": _export,
        }
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="err_owned", wasm_source=WASM_MAGIC_HEADER))
    with pytest.raises(WASMExecutionError, match="read failed"):
        host.call_json("err_owned", "echo", {"k": "v"})

    assert freed == [(512, 16), (64, len(b'{"k":"v"}'))]


def test_wasm_epoch_ticker_drains_active_calls_on_close_and_rejects_new_acquire() -> None:
    """_EpochTicker bumps epoch on close, stays alive until active calls release, and rejects acquire()."""
    ticks = 0
    after_close: int | None = None
    tick_lock = threading.Lock()
    ticked_after_close = threading.Event()

    class _FakeEngine:
        def increment_epoch(self) -> None:
            nonlocal ticks
            with tick_lock:
                ticks += 1
                if after_close is not None and ticks > after_close:
                    ticked_after_close.set()

    ticker = wasm_mod._EpochTicker(_FakeEngine(), "test-epoch-drain")
    ticker.acquire()
    thread = ticker._thread
    assert thread is not None
    try:
        with tick_lock:
            before_close = ticks
        ticker.close(timeout=0.0)
        with tick_lock:
            assert ticks > before_close
            after_close = ticks
        with pytest.raises(WASMExecutionError, match="closed"):
            ticker.acquire()
        assert ticked_after_close.wait(timeout=5.0)
        assert thread.is_alive()
    finally:
        ticker.release()
        ticker.close(timeout=5.0)
    assert not thread.is_alive()


def test_wasm_register_module_coordinates_with_unregister_and_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """In-flight register_module keeps its shared ticker during unregister and fails cleanly on close()."""
    compile_started = threading.Event()
    release_compile = threading.Event()
    gate_module = False

    class _FakeStore:
        def __init__(self, _engine: Any) -> None:
            pass

        def set_fuel(self, _fuel: int) -> None:
            pass

        def set_limits(self, *, memory_size: int, table_elements: int = -1) -> None:
            _ = (memory_size, table_elements)

        def set_epoch_deadline(self, _ticks: int) -> None:
            pass

    class _FakeEngine:
        def __init__(self, cfg: Any) -> None:
            self.cfg = cfg

        def increment_epoch(self) -> None:
            pass

    def _make_module(engine: Any, raw: bytes) -> Any:
        if gate_module:
            compile_started.set()
            assert release_compile.wait(timeout=5.0)
        return SimpleNamespace(engine=engine, raw=raw, imports=())

    fake_wt = SimpleNamespace(
        Config=lambda: SimpleNamespace(consume_fuel=False, epoch_interruption=False),
        Engine=_FakeEngine,
        Module=_make_module,
        Store=_FakeStore,
        Instance=lambda _store, _mod, _imports: SimpleNamespace(exports=lambda _s: {}),
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost()
    threads: list[threading.Thread] = []
    try:
        host.register_module(WASMModuleConfig(name="first", wasm_source=WASM_MAGIC_HEADER))
        shared_ticker = host._compiled_modules["first"].ticker
        assert shared_ticker is not None

        gate_module = True
        errors: list[BaseException] = []

        def _register(name: str) -> None:
            try:
                host.register_module(WASMModuleConfig(name=name, wasm_source=WASM_MAGIC_HEADER))
            except (WASMExecutionError, RuntimeError, AssertionError, ValueError) as exc:
                errors.append(exc)

        t_unreg = threading.Thread(target=_register, args=("second",))
        threads.append(t_unreg)
        t_unreg.start()
        assert compile_started.wait(timeout=5.0)
        host.unregister_module("first")
        assert shared_ticker._closed is False
        release_compile.set()
        t_unreg.join(timeout=5.0)
        assert not t_unreg.is_alive()
        assert errors == []
        assert host._compiled_modules["second"].ticker is shared_ticker
        assert shared_ticker._closed is False

        compile_started.clear()
        release_compile.clear()
        t_close = threading.Thread(target=_register, args=("third",))
        threads.append(t_close)
        t_close.start()
        assert compile_started.wait(timeout=5.0)
        host.close()
        release_compile.set()
        t_close.join(timeout=5.0)
        assert not t_close.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], WASMExecutionError)
        assert "closed while compiling" in str(errors[0])
        assert "third" not in host.registered_modules
        assert bool(shared_ticker._closed) is True
    finally:
        release_compile.set()
        for thread in threads:
            if thread.is_alive():
                thread.join(timeout=5.0)
        host.close()
    for thread in threads:
        assert not thread.is_alive()


def test_wasm_close_during_engine_creation_closes_new_ticker_and_clears_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """host.close() during Engine() in _acquire_engine_for_compile raises, closes the ticker, and clears maps."""
    engine_started = threading.Event()
    release_engine = threading.Event()
    created_tickers: list[Any] = []
    orig_ticker_cls = wasm_mod._EpochTicker

    def _recording_ticker(engine: Any, name: str) -> Any:
        ticker = orig_ticker_cls(engine, name)
        created_tickers.append(ticker)
        return ticker

    class _FakeStore:
        def set_epoch_deadline(self, _ticks: int) -> None:
            pass

    class _FakeEngine:
        def __init__(self, cfg: Any) -> None:
            self.cfg = cfg
            engine_started.set()
            assert release_engine.wait(timeout=5.0)

        def increment_epoch(self) -> None:
            pass

    fake_wt = SimpleNamespace(
        Config=lambda: SimpleNamespace(consume_fuel=False, epoch_interruption=False),
        Engine=_FakeEngine,
        Store=_FakeStore,
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)
    monkeypatch.setattr(wasm_mod, "_EpochTicker", _recording_ticker)

    host = WASMPluginHost()
    errors: list[BaseException] = []

    def _acquire() -> None:
        try:
            host._acquire_engine_for_compile(consume_fuel=True, epoch_interruption=True, module_name="raced")
        except (WASMExecutionError, AssertionError, RuntimeError) as exc:
            errors.append(exc)

    worker = threading.Thread(target=_acquire)
    worker.start()
    try:
        assert engine_started.wait(timeout=5.0)
        host.close()
        release_engine.set()
        worker.join(timeout=5.0)
        assert not worker.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], WASMExecutionError)
        assert "closed while compiling" in str(errors[0])
        assert len(created_tickers) == 1
        assert created_tickers[0]._closed is True
        assert host._engines == {}
        assert host._tickers == {}
        assert host._compiling == {}
    finally:
        release_engine.set()
        if worker.is_alive():
            worker.join(timeout=5.0)
        host.close()
    assert not worker.is_alive()


def test_wasm_coerce_return_value_handles_generics_and_typed_dict() -> None:
    """_coerce_return_value converts list[int] and TypedDict without calling isinstance on them."""

    class _ItemDict(TypedDict):
        name: str
        count: int

    assert wasm_mod._coerce_return_value([1, 2, 3], list[int]) == [1, 2, 3]
    with pytest.raises(msgspec.ValidationError):
        wasm_mod._coerce_return_value(["bad"], list[int])

    assert wasm_mod._coerce_return_value({"name": "a", "count": 2}, _ItemDict) == {"name": "a", "count": 2}
    with pytest.raises(msgspec.ValidationError):
        wasm_mod._coerce_return_value({"name": "a", "count": "bad"}, _ItemDict)

    with pytest.raises(msgspec.ValidationError):
        wasm_mod._coerce_return_value(True, int)


def test_wasm_coerce_return_value_handles_typing_extensions_typed_dict() -> None:
    """_coerce_return_value converts typing_extensions.TypedDict without raising TypeError."""
    typing_ext = pytest.importorskip("typing_extensions")
    ext_item = typing_ext.TypedDict("_ExtItemDict", {"name": str, "count": int})
    assert wasm_mod._coerce_return_value({"name": "b", "count": 3}, ext_item) == {"name": "b", "count": 3}


def test_wasm_owned_v1_masks_signed_i32_input_pointer_and_fails_closed_without_table_elements(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """owned-v1 masks negative i32 alloc pointers >= 2 GiB and rejects runtimes lacking table_elements."""
    high_ptr = 0x8000_0010
    signed_ptr = high_ptr - (1 << 32)
    writes: list[tuple[int, bytes]] = []
    freed: list[tuple[int, int]] = []
    seen_in_ptrs: list[int] = []
    out_bytes = b'{"ok":true}'

    class _HighMemory:
        def data_len(self, _store: Any) -> int:
            return 0x8001_0000

        def write(self, _store: Any, data: bytes, offset: int) -> None:
            writes.append((offset, bytes(data)))

        def read(self, _store: Any, start: int, stop: int) -> bytes:
            assert (start, stop) == (128, 128 + len(out_bytes))
            return out_bytes

    def _export(_store: Any, in_ptr: int, _in_len: int) -> int:
        seen_in_ptrs.append(in_ptr)
        return (128 << 32) | len(out_bytes)

    fake_wt = build_fake_wasmtime_module(
        exports={
            "memory": _HighMemory(),
            "alloc": lambda _store, _size: signed_ptr,
            "free": lambda _store, ptr, size: freed.append((ptr, size)),
            "echo": _export,
        }
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost(policy=WASMSandboxPolicy(max_memory_bytes=0x9000_0000))
    try:
        host.register_module(WASMModuleConfig(name="high_ptr", wasm_source=WASM_MAGIC_HEADER))
        assert host.call_json("high_ptr", "echo", {"x": 1}) == {"ok": True}
        assert seen_in_ptrs == [high_ptr]
        assert writes == [(high_ptr, b'{"x":1}')]
        assert freed == [(128, len(out_bytes)), (high_ptr, len(b'{"x":1}'))]
    finally:
        host.close()

    class _LegacyStore:
        def set_limits(self, *, memory_size: int) -> None:
            _ = memory_size

    legacy_wt = SimpleNamespace(
        Config=lambda: SimpleNamespace(consume_fuel=False),
        Engine=lambda cfg: SimpleNamespace(config=cfg),
        Module=lambda engine, raw: SimpleNamespace(engine=engine, raw=raw, imports=()),
        Store=_LegacyStore,
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", legacy_wt)
    with pytest.raises(ImproperConfigurationError, match="max_table_elements"):
        WASMPluginHost().register_module(WASMModuleConfig(name="no_table_limit", wasm_source=WASM_MAGIC_HEADER))
