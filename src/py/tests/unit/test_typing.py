"""Tests for the typing layer (_typing.py and typing.py)."""

import gc
import importlib
import subprocess
import sys
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import msgspec
import pytest

import vertebra._typing as vertebra_internal_typing
import vertebra.db as vertebra_db
import vertebra.storage as vertebra_storage
from vertebra import typing as vertebra_typing
from vertebra._typing import (
    BaseStruct,
    CamelizedBaseStruct,
    FrozenBaseStruct,
    FrozenCamelizedStruct,
    HandlerID,
    OptionalDependency,
    RawHeaders,
    module_available,
)
from vertebra._typing import IntegrityError as InternalIntegrityError
from vertebra._typing import LifecycleHook as InternalLifecycleHook
from vertebra._typing import ToolPolicyError as InternalPolicyError
from vertebra._typing import ToolProvider as InternalProvider
from vertebra.build.codegen.protobuf import ProtobufGenerator
from vertebra.typing import (
    HandlerID as PublicHandlerID,
)
from vertebra.typing import (
    IntegrityError,
    PreconditionError,
    Struct,
    ToolPolicyError,
    ToolProvider,
    VertebraError,
)
from vertebra.typing import (
    LifecycleHook as PublicLifecycleHook,
)
from vertebra.typing import (
    RawHeaders as PublicRawHeaders,
)
from vertebra.utils.dispatch import TypeDispatcher
from vertebra.utils.module_loader import (
    MissingDependencyError,
    ensure_module,
    ensure_numpy,
    ensure_pandas,
    import_optional,
    reset_dependency_cache,
)


def test_internal_typing_handler_id_is_int() -> None:
    assert HandlerID is int


def test_internal_typing_raw_headers_alias() -> None:
    assert RawHeaders == list[tuple[str, str]]


def test_public_typing_facade_reexports_from_internal() -> None:
    assert PublicHandlerID is int
    assert PublicRawHeaders == list[tuple[str, str]]
    assert PublicLifecycleHook is InternalLifecycleHook


def test_public_typing_facade_struct_available() -> None:
    """msgspec.Struct should be available since msgspec is installed."""
    assert Struct is msgspec.Struct


def test_public_typing_facade_missing_optional_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Accessing a type for an uninstalled package should raise."""
    monkeypatch.delattr(vertebra_typing, "Table", raising=False)
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    reset_dependency_cache("pyarrow")
    try:
        with pytest.raises(MissingDependencyError, match="pyarrow"):
            _ = vertebra_typing.Table
    finally:
        reset_dependency_cache("pyarrow")


def test_public_typing_facade_unknown_attr_raises() -> None:
    with pytest.raises(AttributeError, match="no attribute"):
        _ = vertebra_typing.NonExistentType


def test_optional_dependency_canonical_name() -> None:
    flag = OptionalDependency("msgspec")
    assert bool(flag) is True


def test_lazy_vertebra_import_and_native_server_import() -> None:
    """Bare `import vertebra` must not import heavy optional packages or server circular chains."""
    code = (
        "import sys; "
        "import vertebra; "
        "heavy = [m for m in ('pydantic', 'attrs', 'attr', 'numpy', 'orjson', 'rich', "
        "'vertebra.framework.app', 'vertebra.framework.routing.router') if m in sys.modules]; "
        "assert not heavy, f'Unexpected eager imports: {heavy}'; "
        "import vertebra.server.dispatch.batch; "
        "assert vertebra.Vertebra is not None"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


@pytest.mark.parametrize(
    ("kwargs", "expected_install", "expected_hint"),
    [
        (
            {"extra": "embeddings"},
            "vertebra-core[embeddings]",
            "Install it with: uv add vertebra-core[embeddings]",
        ),
        (
            {"install_package": "pkg", "extra": "embeddings"},
            "pkg",
            "Install it with: uv add pkg",
        ),
        (
            {},
            "x",
            "Install it with: uv add x",
        ),
    ],
)
def test_missing_dependency_error_install_hint_defaults(
    kwargs: dict[str, str],
    expected_install: str,
    expected_hint: str,
) -> None:
    """MissingDependencyError defaults install_package to vertebra-core[extra] unless overridden."""
    err = MissingDependencyError("x", **kwargs)
    assert err.install_package == expected_install
    assert err.hint == expected_hint
    assert str(err) == "Optional dependency 'x' is required but not installed."


def test_module_loader_caches_imported_modules_and_ensure_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify import_optional resolves directly via sys.modules."""
    reset_dependency_cache()
    try:
        mod1 = import_optional("json")
        assert mod1 is not None
        assert mod1 is sys.modules["json"]
        assert import_optional("json") is mod1
        assert ensure_module("json") is mod1

        monkeypatch.setitem(sys.modules, "json", None)
        assert import_optional("json") is None
        monkeypatch.undo()

        assert import_optional("vertebra_nonexistent_pkg_xyz") is None
        with pytest.raises(MissingDependencyError, match="vertebra_nonexistent_pkg_xyz") as exc_info:
            ensure_module("vertebra_nonexistent_pkg_xyz", extra="custom")
        assert exc_info.value.install_package == "vertebra-core[custom]"
        assert "vtb[" not in exc_info.value.hint

        reset_dependency_cache()
        assert import_optional("json") is mod1
    finally:
        reset_dependency_cache()


@pytest.mark.parametrize(
    ("pkg_name", "expected_install", "loader_fn"),
    [
        ("numpy", "numpy", ensure_numpy),
        ("pandas", "pandas", ensure_pandas),
    ],
)
def test_optional_array_loaders_raise_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
    pkg_name: str,
    expected_install: str,
    loader_fn: Any,
) -> None:
    """Optional numpy and pandas loaders report their package and install hint when absent."""
    monkeypatch.setitem(sys.modules, pkg_name, None)
    reset_dependency_cache(pkg_name)
    try:
        with pytest.raises(MissingDependencyError) as pkg_exc:
            loader_fn()
        assert pkg_exc.value.package == pkg_name
        assert pkg_exc.value.install_package == expected_install
    finally:
        reset_dependency_cache(pkg_name)


def test_tool_provider_contract_and_policy_error_exports() -> None:
    """Neutral tool contracts share identity and accept structural providers."""

    class Provider:
        def operations(self) -> dict[str, Any]:
            return {"read": self.read}

        def confirmation_reason(self, operation_name: str, arguments: Any) -> None:
            return None

        async def read(self) -> int:
            return 1

    assert ToolProvider is InternalProvider
    assert ToolPolicyError is InternalPolicyError
    assert isinstance(Provider(), ToolProvider)
    error = ToolPolicyError("denied")
    assert isinstance(error, VertebraError)
    assert isinstance(error, PermissionError)


def test_public_typing_imports_exceptions_and_sentinels_without_msgspec() -> None:
    """Verify vertebra.typing imports exceptions and sentinels when msgspec is absent."""
    code = (
        "import importlib.abc, sys\n"
        "class BlockMsgspec(importlib.abc.MetaPathFinder):\n"
        "    def find_spec(self, fullname, path, target=None):\n"
        "        if fullname == 'msgspec' or fullname.startswith('msgspec.'):\n"
        "            raise ModuleNotFoundError(\"No module named 'msgspec'\")\n"
        "        return None\n"
        "blocker = BlockMsgspec()\n"
        "sys.meta_path.insert(0, blocker)\n"
        "from vertebra.typing import Empty, EmptyType, IntegrityError, PreconditionError, VertebraError\n"
        "assert issubclass(PreconditionError, VertebraError)\n"
        "assert issubclass(IntegrityError, VertebraError)\n"
        "assert issubclass(IntegrityError, OSError)\n"
        "assert Empty is EmptyType.Empty\n"
        "assert 'msgspec' not in sys.modules\n"
        "sys.meta_path.remove(blocker)\n"
        "from vertebra.typing import BaseStruct, CamelizedBaseStruct, FrozenBaseStruct, FrozenCamelizedStruct, Struct\n"
        "assert issubclass(BaseStruct, Struct)\n"
        "assert issubclass(CamelizedBaseStruct, BaseStruct)\n"
        "assert issubclass(FrozenBaseStruct, Struct)\n"
        "assert issubclass(FrozenCamelizedStruct, FrozenBaseStruct)\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_storage_integrity_error_hierarchy_and_separation_from_db() -> None:
    """Verify storage IntegrityError shares identity across typing and storage without colliding with vertebra.db."""
    assert IntegrityError is InternalIntegrityError
    assert IntegrityError is vertebra_storage.IntegrityError
    assert "IntegrityError" in vertebra_typing.__all__
    assert "IntegrityError" in vertebra_storage.__all__
    assert issubclass(IntegrityError, VertebraError)
    assert issubclass(IntegrityError, OSError)
    assert issubclass(PreconditionError, VertebraError)
    assert issubclass(PreconditionError, OSError)
    integrity_cls: type[BaseException] = IntegrityError
    assert integrity_cls is not PreconditionError
    assert integrity_cls is not vertebra_db.IntegrityError
    assert not issubclass(IntegrityError, vertebra_db.DatabaseError)
    assert issubclass(vertebra_db.IntegrityError, vertebra_db.DatabaseError)
    assert not issubclass(vertebra_db.IntegrityError, OSError)

    err = IntegrityError("sha256 digest mismatch")
    assert isinstance(err, VertebraError)
    assert isinstance(err, OSError)
    assert not isinstance(err, vertebra_db.IntegrityError)


def test_optional_dependency_generation_cache_and_monkeypatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """OptionalDependency caches availability across checks and resets on cache invalidation or monkeypatching."""
    flag = OptionalDependency("json")
    reset_dependency_cache()
    try:
        assert bool(flag) is True
        gen_before = flag._cached_generation
        assert bool(flag) is True
        assert flag._cached_generation == gen_before

        monkeypatch.setitem(sys.modules, "json", None)
        reset_dependency_cache("json")
        assert bool(flag) is False
        assert flag._cached_generation > gen_before

        monkeypatch.undo()
        reset_dependency_cache("json")
        assert bool(flag) is True

        calls: list[str] = []

        def _fake_available(name: str) -> bool:
            calls.append(name)
            return False

        monkeypatch.setattr(vertebra_internal_typing, "module_available", _fake_available)
        assert bool(flag) is False
        assert calls == ["json"]
    finally:
        reset_dependency_cache()


class _SampleBaseStruct(BaseStruct):
    sample_value: list[int] = msgspec.field(default_factory=list)


class _SampleCamelizedStruct(CamelizedBaseStruct):
    sample_value: list[int] = msgspec.field(default_factory=list)


class _SampleFrozenStruct(FrozenBaseStruct, frozen=True):
    sample_value: list[int] = msgspec.field(default_factory=list)


class _SampleFrozenCamelizedStruct(FrozenCamelizedStruct, frozen=True):
    sample_value: list[int] = msgspec.field(default_factory=list)


@pytest.mark.parametrize(
    ("base_cls", "sample_cls", "expected_frozen", "expected_camel"),
    [
        (BaseStruct, _SampleBaseStruct, False, False),
        (CamelizedBaseStruct, _SampleCamelizedStruct, False, True),
        (FrozenBaseStruct, _SampleFrozenStruct, True, False),
        (FrozenCamelizedStruct, _SampleFrozenCamelizedStruct, True, True),
    ],
)
def test_base_structs_default_to_gc_tracked(
    base_cls: type[msgspec.Struct],
    sample_cls: type[msgspec.Struct],
    expected_frozen: bool,
    expected_camel: bool,
) -> None:
    """All canonical base structs default to cyclic-GC tracking with expected config flags."""
    config = base_cls.__struct_config__
    assert config.gc is True
    assert config.omit_defaults is True
    assert config.repr_omit_defaults is True
    assert config.frozen is expected_frozen

    instance = sample_cls()
    assert sample_cls.__struct_config__.gc is True
    assert gc.is_tracked(instance) is True
    encoded = msgspec.json.encode(sample_cls(sample_value=[2]))
    expected_key = b'"sampleValue"' if expected_camel else b'"sample_value"'
    assert expected_key in encoded


@pytest.mark.parametrize("use_frozen", [False, True])
def test_base_structs_collect_self_referential_cycles(use_frozen: bool) -> None:
    """Self-referential cycles through BaseStruct and FrozenBaseStruct are collected by gc.collect()."""
    if use_frozen:

        class CyclicFrozen(FrozenBaseStruct, frozen=True, weakref=True):
            payload: dict[str, Any]

        node: Any = CyclicFrozen(payload={})
        node.payload["self"] = node
    else:

        class CyclicMutable(BaseStruct, weakref=True):
            payload: Any = None

        node = CyclicMutable()
        node.payload = node

    assert gc.is_tracked(node) is True
    ref = weakref.ref(node)
    del node
    gc.collect()
    assert ref() is None


def test_frozen_base_struct_explicit_gc_false_opt_out() -> None:
    """Subclasses that explicitly pass gc=False remain untracked by the cyclic GC."""

    class AcyclicChild(FrozenBaseStruct, frozen=True, gc=False):
        x: int

    class AcyclicContainerChild(FrozenBaseStruct, frozen=True, gc=False):
        payload: dict[str, Any]

    instance = AcyclicChild(x=42)
    container_instance = AcyclicContainerChild(payload={"k": "v"})
    assert AcyclicChild.__struct_config__.gc is False
    assert gc.is_tracked(instance) is False
    assert AcyclicContainerChild.__struct_config__.gc is False
    assert gc.is_tracked(container_instance) is False


def test_concurrent_dependency_cache_and_optional_dependency_access() -> None:
    """Concurrent reads and resets of _dependency_cache and OptionalDependency remain thread-safe."""
    thread_count = 8
    iterations = 100
    barrier = threading.Barrier(thread_count)
    present_flag = OptionalDependency("json")
    absent_flag = OptionalDependency("vertebra_nonexistent_concurrent_pkg")

    def _worker(worker_id: int) -> None:
        barrier.wait()
        for step in range(iterations):
            if (worker_id + step) % 5 == 0:
                reset_dependency_cache("vertebra_nonexistent_concurrent_pkg")
            elif (worker_id + step) % 11 == 0:
                reset_dependency_cache()
            assert module_available("json") is True
            assert module_available("vertebra_nonexistent_concurrent_pkg") is False
            assert bool(present_flag) is True
            assert bool(absent_flag) is False

    try:
        with ThreadPoolExecutor(max_workers=thread_count) as pool:
            futures = [pool.submit(_worker, idx) for idx in range(thread_count)]
            for future in futures:
                future.result()
    finally:
        reset_dependency_cache()


def test_concurrent_type_dispatcher_register_get_and_clear_cache() -> None:
    """Concurrent TypeDispatcher writes, MRO lookups, and cache clears avoid errors and stale entries."""

    class Base:
        pass

    class Mid(Base):
        pass

    class Leaf(Mid):
        pass

    class Sibling(Base):
        pass

    dispatcher: TypeDispatcher[str] = TypeDispatcher()
    dispatcher.register(Base, "base-init")

    thread_count = 8
    iterations = 150
    barrier = threading.Barrier(thread_count)
    valid_handlers = {"base-init", "base-v1", "base-v2", "mid-v1", "mid-v2"}

    def _worker(worker_id: int) -> None:
        barrier.wait()
        for step in range(iterations):
            if worker_id == 0:
                dispatcher.register(Base, "base-v1" if step % 2 == 0 else "base-v2")
            elif worker_id == 1:
                dispatcher.register_all(
                    [
                        (Base, "base-v1"),
                        (Mid, "mid-v1" if step % 2 == 0 else "mid-v2"),
                    ]
                )
            elif worker_id == 2:
                dispatcher.clear_cache()
            else:
                resolved_leaf = dispatcher.get(Leaf)
                resolved_instance = dispatcher.get(Leaf())
                resolved_sibling = dispatcher.get(Sibling)
                assert resolved_leaf in valid_handlers
                assert resolved_instance in valid_handlers
                assert resolved_sibling in {"base-init", "base-v1", "base-v2"}

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(thread_count)]
        for future in futures:
            future.result()

    dispatcher.register(Mid, "mid-final")
    dispatcher.register(Base, "base-final")
    assert dispatcher.get(Leaf) == "mid-final"
    assert dispatcher.get(Leaf()) == "mid-final"
    assert dispatcher.get(Sibling) == "base-final"


def test_concurrent_lazy_typing_getattr_returns_single_identity() -> None:
    """Concurrent threads resolving lazy typing attributes observe a single class object identity."""
    code = (
        "import threading\n"
        "import vertebra._typing as mod\n"
        "barrier = threading.Barrier(8)\n"
        "results = {'BaseStruct': [], 'FrozenBaseStruct': [], 'BaseModel': []}\n"
        "lock = threading.Lock()\n"
        "def worker():\n"
        "    barrier.wait()\n"
        "    bs = mod.BaseStruct\n"
        "    fbs = mod.FrozenBaseStruct\n"
        "    bm = mod.BaseModel\n"
        "    with lock:\n"
        "        results['BaseStruct'].append(id(bs))\n"
        "        results['FrozenBaseStruct'].append(id(fbs))\n"
        "        results['BaseModel'].append(id(bm))\n"
        "threads = [threading.Thread(target=worker) for _ in range(8)]\n"
        "for t in threads:\n"
        "    t.start()\n"
        "for t in threads:\n"
        "    t.join()\n"
        "for name, ids in results.items():\n"
        "    assert len(ids) == 8 and len(set(ids)) == 1, f'{name}: {ids}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_protobuf_codegen_gc_flag_tracks_flat_primitive_vs_cyclic_messages() -> None:
    """ProtobufGenerator emits gc=False only for flat scalar primitive messages and gc=True for containers or nested messages."""
    proto_source = """
    syntax = "proto3";
    package demo.v1;

    message ScalarPing {
      string id = 1;
      int64 seq = 2;
      optional bool ok = 3;
    }

    message RepeatedPayload {
      string id = 1;
      repeated string tags = 2;
    }

    message MapPayload {
      map<string, string> labels = 1;
    }

    message NestedEnvelope {
      ScalarPing ping = 1;
    }
    """
    runtime_types = ProtobufGenerator.load_runtime_types(proto_source)
    assert runtime_types["ScalarPing"].__struct_config__.gc is False
    assert runtime_types["RepeatedPayload"].__struct_config__.gc is True
    assert runtime_types["MapPayload"].__struct_config__.gc is True
    assert runtime_types["NestedEnvelope"].__struct_config__.gc is True

    stubs = ProtobufGenerator.generate_python_stubs(proto_source)
    assert "class ScalarPing(msgspec.Struct, frozen=True, gc=False):" in stubs
    assert "class RepeatedPayload(msgspec.Struct, frozen=True):" in stubs
    assert "class MapPayload(msgspec.Struct, frozen=True):" in stubs
    assert "class NestedEnvelope(msgspec.Struct, frozen=True):" in stubs


@pytest.mark.parametrize(
    ("module_name", "symbol_name"),
    [
        ("vertebra", "Vertebra"),
        ("vertebra", "get"),
        ("vertebra.typing", "BaseStruct"),
        ("vertebra._typing", "BaseStruct"),
        ("vertebra.cli", "cli"),
        ("vertebra.framework.queues.base", "TaskEnvelope"),
        ("vertebra.extensions.sqlalchemy", "BigQueryAlembicImpl"),
        ("vertebra.extensions.sqlalchemy.dialects", "AsyncMySQLDialect"),
    ],
)
def test_pep562_lazy_exports_resolve(module_name: str, symbol_name: str) -> None:
    """PEP 562 lazy-export modules resolve documented symbols and reject unknown attributes."""
    module = importlib.import_module(module_name)
    assert getattr(module, symbol_name) is not None
    missing_attr = "__vertebra_nonexistent_lazy_export__"
    with pytest.raises(AttributeError):
        getattr(module, missing_attr)
