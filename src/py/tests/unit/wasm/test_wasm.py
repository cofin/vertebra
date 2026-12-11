"""Unit tests for WebAssembly module configuration, sandbox policy validation, and optional bridges."""

import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import msgspec
import pytest

from vertebra import wasm as wasm_mod
from vertebra._vertebra import Request
from vertebra.extensions.litestar import VertebraConfig, VertebraPlugin
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.serializers import encode_msgpack_bytes
from vertebra.wasm import (
    WASM_MAGIC_HEADER,
    WASMExecutionError,
    WASMHttpResponse,
    WASMModuleConfig,
    WASMPluginHost,
    WASMSandboxPolicy,
)

_ADD_WASM = bytes.fromhex("0061736d0100000001070160027f7f017f030201000707010361646400000a09010700200020016a0b")
_SPIN_WASM = bytes.fromhex(
    "0061736d0100000001040160000003020100070801047370696e00000a0901070003400c000b0b000d046e616d65030601000100016c"
)
_PRODUCTION_POLICY = WASMSandboxPolicy(
    max_memory_bytes=16_777_216,
    max_fuel=1_000_000,
    epoch_timeout_ms=250,
    allow_network=False,
)
_requires_wasmtime = pytest.mark.skipif(wasm_mod._wasmtime is None, reason="wasmtime extra is not installed")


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
            "echo_json": lambda mv: bytes(mv),
            "echo_mp": lambda mv: bytes(mv),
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


def test_wasm_missing_dependency_error_declares_wasmtime_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify register_module raises MissingDependencyError with extra='wasmtime' when _wasmtime is None."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", None)
    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="guest", wasm_source=WASM_MAGIC_HEADER)
    with pytest.raises(MissingDependencyError, match="wasmtime") as exc_info:
        host.register_module(cfg)
    assert exc_info.value.install_package == "vertebra-core[wasmtime]"


def _make_minimal_wasmtime() -> type:
    """Build a minimal wasmtime stand-in lacking WASI and epoch interruption hooks."""

    class _MinimalConfig:
        def __init__(self) -> None:
            self.consume_fuel = False

    class _MinimalEngine:
        def __init__(self, config: Any) -> None:
            self.config = config

    class _MinimalModule:
        def __init__(self, engine: Any, raw: bytes) -> None:
            _ = (engine, raw)

    class _MinimalStore:
        def __init__(self, engine: Any) -> None:
            self.engine = engine

        def set_fuel(self, fuel: int) -> None:
            _ = fuel

        def set_limits(self, *, memory_size: int) -> None:
            _ = memory_size

    return type(
        "_MinimalWasmtime",
        (),
        {
            "Config": _MinimalConfig,
            "Engine": _MinimalEngine,
            "Module": _MinimalModule,
            "Store": _MinimalStore,
        },
    )


@pytest.mark.parametrize(
    "policy",
    [
        WASMSandboxPolicy(allow_network=True),
        WASMSandboxPolicy(allowed_preopen_dirs=("/tmp",)),
        WASMSandboxPolicy(env_vars={"API_KEY": "test-token-placeholder"}),
        WASMSandboxPolicy(epoch_timeout_ms=250),
    ],
)
def test_wasm_unsupported_policy_fails_closed_on_host_and_wasmtime_register(
    monkeypatch: pytest.MonkeyPatch,
    policy: WASMSandboxPolicy,
) -> None:
    """Verify non-default WASMSandboxPolicy fields fail closed in exports_mode=False when unsupported."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", _make_minimal_wasmtime())

    with pytest.raises(ImproperConfigurationError):
        WASMPluginHost(policy=policy)

    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="wasm_guest", wasm_source=WASM_MAGIC_HEADER, policy=policy)
    with pytest.raises(ImproperConfigurationError):
        host.register_module(cfg)


@pytest.mark.parametrize("use_minimal_wasmtime", [False, True])
@pytest.mark.parametrize(
    "policy",
    [
        WASMSandboxPolicy(allow_network=True),
        WASMSandboxPolicy(allowed_preopen_dirs=("/tmp",)),
        WASMSandboxPolicy(env_vars={"API_KEY": "test-token-placeholder"}),
    ],
)
def test_wasm_security_widening_policy_fails_closed_on_exports(
    monkeypatch: pytest.MonkeyPatch,
    policy: WASMSandboxPolicy,
    use_minimal_wasmtime: bool,
) -> None:
    """Verify security-widening WASMSandboxPolicy fields fail closed in exports_mode=True."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", _make_minimal_wasmtime() if use_minimal_wasmtime else None)

    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="exports_guest", wasm_source=WASM_MAGIC_HEADER, policy=policy)
    with pytest.raises(ImproperConfigurationError):
        host.register_module(cfg, exports={"ping": lambda: "pong"})


@pytest.mark.parametrize("use_minimal_wasmtime", [False, True])
def test_wasm_exports_mode_accepts_custom_epoch_timeout_ms(
    monkeypatch: pytest.MonkeyPatch,
    use_minimal_wasmtime: bool,
) -> None:
    """Verify exports_mode=True accepts positive custom epoch_timeout_ms and executes exports."""
    monkeypatch.setattr(wasm_mod, "_wasmtime", _make_minimal_wasmtime() if use_minimal_wasmtime else None)

    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="exports_guest", wasm_source=WASM_MAGIC_HEADER, policy=_PRODUCTION_POLICY)
    host.register_module(cfg, exports={"ping": lambda: "pong"})
    assert host.call_export("exports_guest", "ping") == "pong"


def test_wasm_host_enforces_wasi_limits_and_epoch_ticker_idle_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify WASMPluginHost configures fuel, limits, and WASI, and its epoch ticker exits once idle."""
    events: list[tuple[str, Any]] = []
    ticker_seen: list[bool] = []
    ticker_name = "vertebra-wasm-epoch-wasi_mod"

    class _FakeConfig:
        def __init__(self) -> None:
            self.consume_fuel = False
            self.epoch_interruption = False

    class _FakeEngine:
        def __init__(self, config: _FakeConfig) -> None:
            self.config = config
            events.append(("engine_init", (config.consume_fuel, config.epoch_interruption)))

        def increment_epoch(self) -> None:
            events.append(("increment_epoch", None))

    class _FakeModule:
        def __init__(self, engine: _FakeEngine, raw: bytes) -> None:
            _ = (engine, raw)

    class _FakeWasiConfig:
        def __init__(self) -> None:
            self.inherit_env_called = False
            events.append(("wasi_init", None))

        def inherit_env(self) -> None:
            self.inherit_env_called = True
            events.append(("inherit_env", None))

        def inherit_network(self, allow: bool) -> None:
            events.append(("inherit_network", allow))

        def set_env(self, key: str, value: str) -> None:
            events.append(("set_env", (key, value)))

        def preopen_dir(self, host_path: str, guest_path: str) -> None:
            events.append(("preopen_dir", (host_path, guest_path)))

    class _FakeStore:
        def __init__(self, engine: _FakeEngine) -> None:
            self.engine = engine

        def set_fuel(self, fuel: int) -> None:
            events.append(("set_fuel", fuel))

        def set_limits(self, *, memory_size: int) -> None:
            events.append(("set_limits", memory_size))

        def set_epoch_deadline(self, ticks: int) -> None:
            events.append(("set_epoch_deadline", ticks))

        def set_wasi(self, wasi_cfg: _FakeWasiConfig) -> None:
            events.append(("set_wasi", wasi_cfg.inherit_env_called))

    class _FakeInstance:
        def __init__(self, store: _FakeStore, module: _FakeModule, imports: list[Any]) -> None:
            _ = (store, module, imports)
            events.append(("direct_instance", None))

        def exports(self, store: _FakeStore) -> dict[str, Any]:
            _ = store
            return {"ok": lambda _st, x: x + 1}

    class _FakeLinker:
        def __init__(self, engine: _FakeEngine) -> None:
            self.engine = engine

        def define_wasi(self) -> None:
            events.append(("define_wasi", None))

        def instantiate(self, store: _FakeStore, module: _FakeModule) -> _FakeInstance:
            _ = (store, module)
            events.append(("linker_instantiate", None))
            return _FakeInstance(store, module, [])

    fake_wt = type(
        "_FakeWasmtime",
        (),
        {
            "Config": _FakeConfig,
            "Engine": _FakeEngine,
            "Module": _FakeModule,
            "Store": _FakeStore,
            "WasiConfig": _FakeWasiConfig,
            "Linker": _FakeLinker,
            "Instance": _FakeInstance,
        },
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    policy = WASMSandboxPolicy(
        max_memory_bytes=4096,
        max_fuel=5000,
        epoch_timeout_ms=150,
        allow_network=True,
        allowed_preopen_dirs=("/sandbox/in",),
        env_vars={"APP_ENV": "test-token-placeholder"},
    )
    host = WASMPluginHost(policy=policy)

    def _run_export(_st: _FakeStore, val: int) -> int:
        ticker_seen.append(any(t.name == ticker_name for t in threading.enumerate()))
        return val * 2

    class _WasiInstance(_FakeInstance):
        def exports(self, store: _FakeStore) -> dict[str, Any]:
            _ = store
            return {
                "run": _run_export,
                "trap": lambda _st: (_ for _ in ()).throw(RuntimeError("epoch trap")),
            }

    def _wasi_instantiate(_self: _FakeLinker, s: _FakeStore, m: _FakeModule) -> _WasiInstance:
        events.append(("linker_instantiate", None))
        return _WasiInstance(s, m, [])

    monkeypatch.setattr(_FakeLinker, "instantiate", _wasi_instantiate)
    host.register_module(WASMModuleConfig(name="wasi_mod", wasm_source=WASM_MAGIC_HEADER, policy=policy))
    assert host.call_export("wasi_mod", "run", 21) == 42

    assert ("engine_init", (True, True)) in events
    assert ("set_fuel", 5000) in events
    assert ("set_limits", 4096) in events
    assert ("set_epoch_deadline", 16) in events
    assert ("inherit_network", True) in events
    assert ("set_env", ("APP_ENV", "test-token-placeholder")) in events
    assert ("preopen_dir", ("/sandbox/in", "/sandbox/in")) in events
    assert ("set_wasi", False) in events
    assert ("define_wasi", None) in events
    assert ("linker_instantiate", None) in events
    assert not any(ev[0] == "inherit_env" for ev in events)
    assert ticker_seen == [True]

    with pytest.raises(WASMExecutionError, match="epoch trap"):
        host.call_export("wasi_mod", "trap")

    for thread in threading.enumerate():
        if thread.name == ticker_name:
            thread.join(timeout=1.0)
    assert not any(t.name == ticker_name and t.is_alive() for t in threading.enumerate())

    events.clear()
    host.register_module(WASMModuleConfig(name="pure_mod", wasm_source=WASM_MAGIC_HEADER))
    assert host.call_export("pure_mod", "ok", 10) == 11
    assert ("direct_instance", None) in events
    assert not any(ev[0] == "wasi_init" for ev in events)


@pytest.mark.parametrize("mode", [pytest.param("wasmtime", marks=_requires_wasmtime), "exports"])
def test_wasm_production_policy_parity_across_modes(mode: str) -> None:
    """Verify one production policy registers and runs in Wasmtime mode and in exports mode."""
    host = WASMPluginHost()
    cfg = WASMModuleConfig(name="math_guest", wasm_source=_ADD_WASM, policy=_PRODUCTION_POLICY)
    if mode == "wasmtime":
        host.register_module(cfg)
    else:
        host.register_module(cfg, exports={"add": lambda a, b: a + b})
    assert host.call_export("math_guest", "add", 20, 22) == 42


@pytest.mark.parametrize("mode", [pytest.param("wasmtime", marks=_requires_wasmtime), "exports"])
def test_wasm_epoch_deadline_parity_across_modes(mode: str) -> None:
    """Verify epoch_timeout_ms stops a Wasmtime guest and fails an overrunning exports-mode callable."""
    host = WASMPluginHost()
    if mode == "wasmtime":
        policy = WASMSandboxPolicy(max_fuel=2_000_000_000, epoch_timeout_ms=50)
        host.register_module(WASMModuleConfig(name="spin_guest", wasm_source=_SPIN_WASM, policy=policy))
        expected = "interrupt"
    else:
        policy = WASMSandboxPolicy(epoch_timeout_ms=20)
        host.register_module(
            WASMModuleConfig(name="spin_guest", wasm_source=_SPIN_WASM, policy=policy),
            exports={"spin": lambda: time.sleep(0.1)},
        )
        expected = "epoch_timeout_ms"
    with pytest.raises(WASMExecutionError, match=expected):
        host.call_export("spin_guest", "spin")


@pytest.mark.parametrize("call_path", ["call_json", "call_msgpack", "dispatch_http"])
def test_wasm_exports_deadline_applies_to_all_call_paths(call_path: str) -> None:
    """Verify call_json, call_msgpack, and dispatch_http enforce the exports-mode deadline."""

    def _slow_echo(mv: memoryview) -> bytes:
        time.sleep(0.1)
        return bytes(mv)

    def _slow_http(mv: memoryview) -> bytes:
        time.sleep(0.1)
        return encode_msgpack_bytes(WASMHttpResponse(status=200, body=bytes(mv)))

    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(
            name="slow_guest",
            wasm_source=WASM_MAGIC_HEADER,
            policy=WASMSandboxPolicy(epoch_timeout_ms=20),
        ),
        exports={"echo": _slow_echo, "handle_http": _slow_http},
    )
    calls = {
        "call_json": lambda: host.call_json("slow_guest", "echo", MyStruct(id=1, data="j"), return_type=MyStruct),
        "call_msgpack": lambda: host.call_msgpack("slow_guest", "echo", MyStruct(id=2, data="m"), return_type=MyStruct),
        "dispatch_http": lambda: host.dispatch_http("slow_guest", Request.from_parts("GET", "/slow")),
    }
    with pytest.raises(WASMExecutionError, match="epoch_timeout_ms"):
        calls[call_path]()


def test_wasm_register_enables_write_only_epoch_interruption(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify register_module enables epoch interruption exposed as a setter-only Config property."""
    recorded: list[bool] = []

    def _record_epoch_interruption(_cfg: object, value: bool) -> None:
        recorded.append(value)

    class _WriteOnlyConfig:
        epoch_interruption = property(fset=_record_epoch_interruption)

        def __init__(self) -> None:
            self.consume_fuel = False

    class _EpochEngine:
        def __init__(self, config: _WriteOnlyConfig) -> None:
            self.config = config

        def increment_epoch(self) -> None:
            return None

    class _NoopModule:
        def __init__(self, engine: _EpochEngine, raw: bytes) -> None:
            _ = (engine, raw)

    class _EpochStore:
        def __init__(self, engine: _EpochEngine) -> None:
            self.engine = engine

        def set_fuel(self, fuel: int) -> None:
            _ = fuel

        def set_limits(self, *, memory_size: int) -> None:
            _ = memory_size

        def set_epoch_deadline(self, ticks: int) -> None:
            _ = ticks

    fake_wt = SimpleNamespace(Config=_WriteOnlyConfig, Engine=_EpochEngine, Module=_NoopModule, Store=_EpochStore)
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)

    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="epoch_guest", wasm_source=WASM_MAGIC_HEADER, policy=_PRODUCTION_POLICY))
    assert recorded == [True]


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
        if delay:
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


@pytest.mark.parametrize("failure", ["set_limits", "thread_start"])
def test_wasm_epoch_ticker_recovers_after_call_setup_failure(monkeypatch: pytest.MonkeyPatch, failure: str) -> None:
    """Verify a call that fails before the guest runs leaves the epoch ticker able to tick and exit once idle."""
    ticked = threading.Event()
    limits_fail = [failure == "set_limits"]
    ticker_name = "vertebra-wasm-epoch-tick_mod"

    class _TickConfig:
        def __init__(self) -> None:
            self.consume_fuel = False
            self.epoch_interruption = False

    class _TickEngine:
        def __init__(self, config: _TickConfig) -> None:
            self.config = config

        def increment_epoch(self) -> None:
            ticked.set()

    class _TickModule:
        def __init__(self, engine: _TickEngine, raw: bytes) -> None:
            _ = (engine, raw)

    class _TickStore:
        def __init__(self, engine: _TickEngine) -> None:
            self.engine = engine

        def set_fuel(self, fuel: int) -> None:
            _ = fuel

        def set_limits(self, *, memory_size: int) -> None:
            if limits_fail[0]:
                msg = f"limits rejected {memory_size}"
                raise RuntimeError(msg)

        def set_epoch_deadline(self, ticks: int) -> None:
            _ = ticks

    class _TickInstance:
        def __init__(self, store: _TickStore, module: _TickModule, imports: list[Any]) -> None:
            _ = (store, module, imports)

        def exports(self, store: _TickStore) -> dict[str, Any]:
            _ = store
            return {"wait_tick": lambda _st: ticked.wait(timeout=1.0)}

    class _FailingThread:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            _ = (args, kwargs)

        def start(self) -> None:
            msg = "thread start failed"
            raise RuntimeError(msg)

    fake_wt = SimpleNamespace(
        Config=_TickConfig, Engine=_TickEngine, Module=_TickModule, Store=_TickStore, Instance=_TickInstance
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wt)
    host = WASMPluginHost()
    host.register_module(WASMModuleConfig(name="tick_mod", wasm_source=WASM_MAGIC_HEADER, policy=_PRODUCTION_POLICY))

    if failure == "set_limits":
        with pytest.raises(WASMExecutionError, match="limits rejected"):
            host.call_export("tick_mod", "wait_tick")
        limits_fail[0] = False
    else:
        with monkeypatch.context() as patch:
            patch.setattr(
                wasm_mod,
                "threading",
                SimpleNamespace(Thread=_FailingThread, Lock=threading.Lock, current_thread=threading.current_thread),
            )
            with pytest.raises(WASMExecutionError, match="thread start failed"):
                host.call_export("tick_mod", "wait_tick")

    assert host.call_export("tick_mod", "wait_tick") is True
    for thread in threading.enumerate():
        if thread.name == ticker_name:
            thread.join(timeout=1.0)
    assert not any(t.name == ticker_name and t.is_alive() for t in threading.enumerate())
