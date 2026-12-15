"""Tests for the typing layer (_typing.py and typing.py)."""

import ast
import gc
import subprocess
import sys
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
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
        ("numpy", "vertebra-core[numpy]", ensure_numpy),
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


_ACYCLIC_ATOMIC_TYPES: frozenset[str] = frozenset(
    {
        "builtins.None",
        "builtins.NoneType",
        "types.NoneType",
        "builtins.bool",
        "builtins.int",
        "builtins.float",
        "builtins.str",
        "builtins.bytes",
        "builtins.complex",
        "decimal.Decimal",
        "uuid.UUID",
        "datetime.datetime",
        "datetime.date",
        "datetime.time",
        "datetime.timedelta",
        "datetime.timezone",
        "zoneinfo.ZoneInfo",
        "pathlib.Path",
        "pathlib.PurePath",
        "pathlib.PosixPath",
        "pathlib.WindowsPath",
        "pathlib.PurePosixPath",
        "pathlib.PureWindowsPath",
        "ipaddress.IPv4Address",
        "ipaddress.IPv6Address",
        "ipaddress.IPv4Network",
        "ipaddress.IPv6Network",
        "ipaddress.IPv4Interface",
        "ipaddress.IPv6Interface",
        "http.HTTPStatus",
        "re.RegexFlag",
        "re.Pattern",
        "typing.Pattern",
        "msgspec.UnsetType",
        "msgspec.Raw",
    }
)

_BUILTIN_TYPE_NAMES: frozenset[str] = frozenset(
    {
        "None",
        "NoneType",
        "bool",
        "int",
        "float",
        "str",
        "bytes",
        "complex",
        "tuple",
        "frozenset",
        "list",
        "dict",
        "set",
        "object",
        "type",
    }
)

_ENUM_BASE_NAMES: frozenset[str] = frozenset(
    {
        "enum.Enum",
        "enum.IntEnum",
        "enum.StrEnum",
        "enum.Flag",
        "enum.IntFlag",
        "enum.ReprEnum",
    }
)

_SEEDED_ACYCLIC_STRUCTS: frozenset[tuple[str, str]] = frozenset(
    {
        ("vertebra.framework.security.principal", "CredentialRestrictions"),
    }
)

_ALLOWED_DEFSTRUCT_RELPATHS: frozenset[str] = frozenset(
    {
        "vertebra/build/codegen/protobuf.py",
    }
)


@dataclass(slots=True)
class _ParsedClassInfo:
    """AST metadata captured for a single class definition."""

    module_name: str
    qualname: str
    rel_path: str
    lineno: int
    bases: list[ast.expr]
    explicit_gc: bool | None
    explicit_frozen: bool | None
    has_type_params: bool
    fields: list[tuple[str, ast.expr]]


@dataclass(slots=True)
class _ParsedModuleInfo:
    """Module-level symbol table extracted from a parsed Python source file."""

    module_name: str
    rel_path: str
    is_package: bool
    classes: dict[str, _ParsedClassInfo] = field(default_factory=dict)
    all_classes: list[_ParsedClassInfo] = field(default_factory=list)
    imports: dict[str, tuple[str, str]] = field(default_factory=dict)
    module_imports: dict[str, str] = field(default_factory=dict)
    aliases: dict[str, ast.expr] = field(default_factory=dict)
    defstruct_gc_false_lines: list[int] = field(default_factory=list)


def _extract_bool_keyword(keywords: list[ast.keyword], name: str) -> bool | None:
    """Return a literal boolean keyword value on a class header or call if present."""
    for kw in keywords:
        if kw.arg == name and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, bool):
            return kw.value.value
    return None


def _is_type_expression_candidate(expr: ast.expr) -> bool:
    """Return True when an unannotated assignment RHS is a plausible type-expression alias."""
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.BitOr):
        return True
    return isinstance(expr, (ast.Subscript, ast.Name, ast.Attribute))


def _resolve_relative_module(module_name: str, is_package: bool, level: int, target: str | None) -> str:
    """Resolve a relative ``from ... import ...`` target into an absolute dotted module path."""
    if level == 0:
        return target or ""
    parts = module_name.split(".")
    base_parts = parts if is_package else parts[:-1]
    ascend = level - 1
    parent_parts = base_parts[: len(base_parts) - ascend] if ascend > 0 else base_parts
    if target:
        return ".".join([*parent_parts, target])
    return ".".join(parent_parts)


def _collect_class_fields(body: list[ast.stmt]) -> list[tuple[str, ast.expr]]:
    """Collect annotated attribute declarations directly belonging to a class body."""
    fields: list[tuple[str, ast.expr]] = []
    for stmt in body:
        if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
            fields.append((stmt.target.id, stmt.annotation))
        elif isinstance(stmt, ast.If):
            fields.extend(_collect_class_fields(stmt.body))
            fields.extend(_collect_class_fields(stmt.orelse))
    return fields


def _collect_nested_classes(
    stmts: list[ast.stmt],
    module_name: str,
    rel_path: str,
    prefix: str,
    out: list[_ParsedClassInfo],
) -> None:
    """Recursively discover classes nested inside functions or other classes."""
    for stmt in stmts:
        if isinstance(stmt, ast.ClassDef):
            qualname = f"{prefix}.{stmt.name}" if prefix else stmt.name
            out.append(
                _ParsedClassInfo(
                    module_name=module_name,
                    qualname=qualname,
                    rel_path=rel_path,
                    lineno=stmt.lineno,
                    bases=list(stmt.bases),
                    explicit_gc=_extract_bool_keyword(stmt.keywords, "gc"),
                    explicit_frozen=_extract_bool_keyword(stmt.keywords, "frozen"),
                    has_type_params=bool(getattr(stmt, "type_params", ())),
                    fields=_collect_class_fields(stmt.body),
                )
            )
            _collect_nested_classes(stmt.body, module_name, rel_path, qualname, out)
        elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            fn_prefix = f"{prefix}.{stmt.name}" if prefix else stmt.name
            _collect_nested_classes(stmt.body, module_name, rel_path, fn_prefix, out)
        elif isinstance(stmt, (ast.If, ast.For, ast.AsyncFor, ast.While, ast.With, ast.AsyncWith)):
            _collect_nested_classes(stmt.body, module_name, rel_path, prefix, out)
            _collect_nested_classes(getattr(stmt, "orelse", []), module_name, rel_path, prefix, out)
        elif isinstance(stmt, ast.Try):
            _collect_nested_classes(stmt.body, module_name, rel_path, prefix, out)
            for handler in stmt.handlers:
                _collect_nested_classes(handler.body, module_name, rel_path, prefix, out)
            _collect_nested_classes(stmt.orelse, module_name, rel_path, prefix, out)
            _collect_nested_classes(stmt.finalbody, module_name, rel_path, prefix, out)


def _index_module_statements(
    stmts: list[ast.stmt],
    info: _ParsedModuleInfo,
) -> None:
    """Populate imports, classes, and type aliases from module-level statements including TYPE_CHECKING blocks."""
    for stmt in stmts:
        if isinstance(stmt, ast.Import):
            for alias in stmt.names:
                local_name = alias.asname or alias.name.split(".")[0]
                target = alias.name if alias.asname else alias.name.split(".")[0]
                info.module_imports[local_name] = target
        elif isinstance(stmt, ast.ImportFrom):
            resolved_mod = _resolve_relative_module(info.module_name, info.is_package, stmt.level, stmt.module)
            for alias in stmt.names:
                if alias.name == "*":
                    continue
                local_name = alias.asname or alias.name
                info.imports[local_name] = (resolved_mod, alias.name)
        elif isinstance(stmt, ast.ClassDef):
            cls_info = _ParsedClassInfo(
                module_name=info.module_name,
                qualname=stmt.name,
                rel_path=info.rel_path,
                lineno=stmt.lineno,
                bases=list(stmt.bases),
                explicit_gc=_extract_bool_keyword(stmt.keywords, "gc"),
                explicit_frozen=_extract_bool_keyword(stmt.keywords, "frozen"),
                has_type_params=bool(getattr(stmt, "type_params", ())),
                fields=_collect_class_fields(stmt.body),
            )
            existing = info.classes.get(stmt.name)
            if existing is None or (not existing.fields and cls_info.fields) or cls_info.explicit_gc is False:
                info.classes[stmt.name] = cls_info
            info.all_classes.append(cls_info)
            _collect_nested_classes(stmt.body, info.module_name, info.rel_path, stmt.name, info.all_classes)
        elif isinstance(stmt, ast.TypeAlias):
            info.aliases[stmt.name.id] = stmt.value
        elif isinstance(stmt, ast.AnnAssign):
            if isinstance(stmt.target, ast.Name) and stmt.value is not None:
                ann_name = (
                    stmt.annotation.id
                    if isinstance(stmt.annotation, ast.Name)
                    else (stmt.annotation.attr if isinstance(stmt.annotation, ast.Attribute) else "")
                )
                if ann_name == "TypeAlias":
                    info.aliases[stmt.target.id] = stmt.value
        elif isinstance(stmt, ast.Assign):
            if (
                len(stmt.targets) == 1
                and isinstance(stmt.targets[0], ast.Name)
                and _is_type_expression_candidate(stmt.value)
            ):
                info.aliases[stmt.targets[0].id] = stmt.value
        elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            _collect_nested_classes(stmt.body, info.module_name, info.rel_path, stmt.name, info.all_classes)
        elif isinstance(stmt, ast.If):
            _index_module_statements(stmt.body, info)
            _index_module_statements(stmt.orelse, info)
        elif isinstance(stmt, ast.Try):
            _index_module_statements(stmt.body, info)
            for handler in stmt.handlers:
                _index_module_statements(handler.body, info)
            _index_module_statements(stmt.orelse, info)
            _index_module_statements(stmt.finalbody, info)
        elif isinstance(stmt, (ast.With, ast.AsyncWith)):
            _index_module_statements(stmt.body, info)


def _parse_module_source(module_name: str, rel_path: str, is_package: bool, source: str) -> _ParsedModuleInfo:
    """Parse Python source into a module symbol table and record defstruct(..., gc=False) calls."""
    tree = ast.parse(source, filename=rel_path)
    info = _ParsedModuleInfo(module_name=module_name, rel_path=rel_path, is_package=is_package)
    _index_module_statements(tree.body, info)

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        is_defstruct = False
        if isinstance(node.func, ast.Attribute) and node.func.attr == "defstruct":
            if isinstance(node.func.value, ast.Name) and info.module_imports.get(node.func.value.id) == "msgspec":
                is_defstruct = True
        elif isinstance(node.func, ast.Name):
            imported = info.imports.get(node.func.id)
            if imported == ("msgspec", "defstruct"):
                is_defstruct = True
        if is_defstruct and _extract_bool_keyword(node.keywords, "gc") is False:
            info.defstruct_gc_false_lines.append(node.lineno)
    return info


class _GcFalseAstAuditor:
    """Module-qualified allowlist AST auditor enforcing strictly acyclic gc=False msgspec Structs."""

    def __init__(
        self,
        modules: dict[str, _ParsedModuleInfo],
        *,
        seeded_acyclic: frozenset[tuple[str, str]] = _SEEDED_ACYCLIC_STRUCTS,
        allowed_defstruct_relpaths: frozenset[str] = _ALLOWED_DEFSTRUCT_RELPATHS,
    ) -> None:
        self._modules = modules
        self._seeded_acyclic = seeded_acyclic
        self._allowed_defstruct_relpaths = allowed_defstruct_relpaths
        self._enum_cache: dict[tuple[str, str], bool] = {}
        self._struct_cache: dict[tuple[str, str], bool] = {}
        self._gc_cache: dict[tuple[str, str], bool] = {}
        self._frozen_cache: dict[tuple[str, str], bool] = {}

    def _resolve_dotted_module(self, mod_name: str, expr: ast.expr) -> str | None:
        """Resolve an expression to a dotted module path if it refers to an imported module."""
        mod = self._modules.get(mod_name)
        if mod is None:
            return None
        if isinstance(expr, ast.Name):
            if expr.id in mod.module_imports:
                return mod.module_imports[expr.id]
            imported = mod.imports.get(expr.id)
            if imported is not None:
                candidate = f"{imported[0]}.{imported[1]}" if imported[0] else imported[1]
                if candidate in self._modules:
                    return candidate
                return candidate
            return None
        if isinstance(expr, ast.Attribute):
            parent = self._resolve_dotted_module(mod_name, expr.value)
            if parent is not None:
                return f"{parent}.{expr.attr}"
        return None

    def _resolve_name(
        self,
        mod_name: str,
        name: str,
        seen: frozenset[tuple[str, str]] = frozenset(),
    ) -> tuple[str, str, str]:
        """Resolve a symbol name in a module to (kind, target_module, target_name)."""
        key = (mod_name, name)
        if key in seen:
            return ("cycle", mod_name, name)
        next_seen = seen | {key}
        mod = self._modules.get(mod_name)
        if mod is None:
            if name in _BUILTIN_TYPE_NAMES and mod_name in {"", "builtins"}:
                return ("external", "builtins", name)
            return ("external", mod_name, name)
        if name in mod.classes:
            return ("class", mod_name, name)
        if name in mod.aliases:
            return ("alias", mod_name, name)
        if name in mod.imports:
            target_mod, target_name = mod.imports[name]
            if target_mod in self._modules:
                return self._resolve_name(target_mod, target_name, next_seen)
            return ("external", target_mod, target_name)
        if name in _BUILTIN_TYPE_NAMES:
            return ("external", "builtins", name)
        return ("unknown", mod_name, name)

    def _resolve_expr_symbol(self, mod_name: str, expr: ast.expr) -> tuple[str, str, str] | None:
        """Resolve a Name or Attribute AST node to a canonical symbol tuple."""
        if isinstance(expr, ast.Subscript):
            return self._resolve_expr_symbol(mod_name, expr.value)
        if isinstance(expr, ast.Name):
            return self._resolve_name(mod_name, expr.id)
        if isinstance(expr, ast.Attribute):
            parent_mod = self._resolve_dotted_module(mod_name, expr.value)
            if parent_mod is not None:
                if parent_mod in self._modules:
                    return self._resolve_name(parent_mod, expr.attr)
                return ("external", parent_mod, expr.attr)
        return None

    def _resolved_bases(self, cls_info: _ParsedClassInfo) -> list[tuple[str, str, str]]:
        """Resolve all base-class expressions for a class."""
        out: list[tuple[str, str, str]] = []
        for base in cls_info.bases:
            sym = self._resolve_expr_symbol(cls_info.module_name, base)
            if sym is not None:
                out.append(sym)
        return out

    def _is_enum_class(self, mod_name: str, cls_name: str, seen: frozenset[tuple[str, str]] = frozenset()) -> bool:
        """Return True if a parsed class inherits from a stdlib Enum/Flag base."""
        key = (mod_name, cls_name)
        if key in self._enum_cache:
            return self._enum_cache[key]
        if key in seen:
            return False
        mod = self._modules.get(mod_name)
        cls_info = mod.classes.get(cls_name) if mod is not None else None
        if cls_info is None:
            return False
        next_seen = seen | {key}
        result = False
        for kind, target_mod, target_name in self._resolved_bases(cls_info):
            if kind == "external" and f"{target_mod}.{target_name}" in _ENUM_BASE_NAMES:
                result = True
                break
            if kind == "class" and self._is_enum_class(target_mod, target_name, next_seen):
                result = True
                break
        self._enum_cache[key] = result
        return result

    def _is_struct_class_info(
        self,
        cls_info: _ParsedClassInfo,
        seen: frozenset[tuple[str, str]] = frozenset(),
    ) -> bool:
        """Return True if a class definition inherits from msgspec.Struct."""
        key = (cls_info.module_name, cls_info.qualname)
        if key in self._struct_cache:
            return self._struct_cache[key]
        if key in seen:
            return False
        next_seen = seen | {key}
        result = False
        for kind, target_mod, target_name in self._resolved_bases(cls_info):
            if kind == "external" and f"{target_mod}.{target_name}" == "msgspec.Struct":
                result = True
                break
            if kind == "class":
                base_mod = self._modules.get(target_mod)
                base_cls = base_mod.classes.get(target_name) if base_mod is not None else None
                if base_cls is not None and self._is_struct_class_info(base_cls, next_seen):
                    result = True
                    break
        self._struct_cache[key] = result
        return result

    def _effective_gc(
        self,
        cls_info: _ParsedClassInfo,
        seen: frozenset[tuple[str, str]] = frozenset(),
    ) -> bool:
        """Compute effective msgspec gc flag honoring explicit overrides and base inheritance."""
        if cls_info.explicit_gc is not None:
            return cls_info.explicit_gc
        key = (cls_info.module_name, cls_info.qualname)
        if key in self._gc_cache:
            return self._gc_cache[key]
        if key in seen:
            return True
        next_seen = seen | {key}
        result = True
        for kind, target_mod, target_name in self._resolved_bases(cls_info):
            if kind == "class":
                base_mod = self._modules.get(target_mod)
                base_cls = base_mod.classes.get(target_name) if base_mod is not None else None
                if base_cls is not None and self._effective_gc(base_cls, next_seen) is False:
                    result = False
                    break
        self._gc_cache[key] = result
        return result

    def _effective_frozen(
        self,
        cls_info: _ParsedClassInfo,
        seen: frozenset[tuple[str, str]] = frozenset(),
    ) -> bool:
        """Compute effective msgspec frozen flag honoring explicit overrides and base inheritance."""
        if cls_info.explicit_frozen is not None:
            return cls_info.explicit_frozen
        key = (cls_info.module_name, cls_info.qualname)
        if key in self._frozen_cache:
            return self._frozen_cache[key]
        if key in seen:
            return False
        next_seen = seen | {key}
        result = False
        for kind, target_mod, target_name in self._resolved_bases(cls_info):
            if kind == "class":
                base_mod = self._modules.get(target_mod)
                base_cls = base_mod.classes.get(target_name) if base_mod is not None else None
                if base_cls is not None and self._effective_frozen(base_cls, next_seen):
                    result = True
                    break
        self._frozen_cache[key] = result
        return result

    def _is_generic_class(
        self,
        cls_info: _ParsedClassInfo,
        seen: frozenset[tuple[str, str]] = frozenset(),
    ) -> bool:
        """Return True if a class declares PEP 695 type_params or inherits from Generic[...]."""
        if cls_info.has_type_params:
            return True
        key = (cls_info.module_name, cls_info.qualname)
        if key in seen:
            return False
        next_seen = seen | {key}
        for base in cls_info.bases:
            sym = self._resolve_expr_symbol(cls_info.module_name, base)
            if sym is None:
                continue
            kind, target_mod, target_name = sym
            if kind == "external" and f"{target_mod}.{target_name}" == "typing.Generic":
                return True
            if kind == "class" and not isinstance(base, ast.Subscript):
                base_mod = self._modules.get(target_mod)
                base_cls = base_mod.classes.get(target_name) if base_mod is not None else None
                if base_cls is not None and self._is_generic_class(base_cls, next_seen):
                    return True
        return False

    def _is_classvar_annotation(self, mod_name: str, expr: ast.expr) -> bool:
        """Return True when a field annotation is typing.ClassVar or typing.ClassVar[...]."""
        if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
            try:
                parsed = ast.parse(expr.value, mode="eval").body
            except SyntaxError:
                return False
            return self._is_classvar_annotation(mod_name, parsed)
        sym = self._resolve_expr_symbol(mod_name, expr)
        return sym is not None and sym[0] == "external" and f"{sym[1]}.{sym[2]}" == "typing.ClassVar"

    def _effective_fields(
        self,
        cls_info: _ParsedClassInfo,
        seen: frozenset[tuple[str, str]] = frozenset(),
    ) -> dict[str, tuple[str, ast.expr]]:
        """Collect inherited and own instance fields paired with their defining module namespace."""
        key = (cls_info.module_name, cls_info.qualname)
        if key in seen:
            return {}
        next_seen = seen | {key}
        collected: dict[str, tuple[str, ast.expr]] = {}
        for kind, target_mod, target_name in self._resolved_bases(cls_info):
            if kind == "class":
                base_mod = self._modules.get(target_mod)
                base_cls = base_mod.classes.get(target_name) if base_mod is not None else None
                if base_cls is not None:
                    collected.update(self._effective_fields(base_cls, next_seen))
        for field_name, ann in cls_info.fields:
            if not self._is_classvar_annotation(cls_info.module_name, ann):
                collected[field_name] = (cls_info.module_name, ann)
        return collected

    def _is_acyclic_expr(
        self,
        mod_name: str,
        expr: ast.expr,
        acyclic_structs: set[tuple[str, str]],
        alias_stack: frozenset[tuple[str, str]] = frozenset(),
    ) -> bool:
        """Return True iff the type expression is strictly acyclic under the allowlist."""
        if isinstance(expr, ast.Constant):
            if expr.value is None:
                return True
            if isinstance(expr.value, str):
                try:
                    parsed = ast.parse(expr.value, mode="eval").body
                except SyntaxError:
                    return False
                return self._is_acyclic_expr(mod_name, parsed, acyclic_structs, alias_stack)
            return False

        if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.BitOr):
            return self._is_acyclic_expr(mod_name, expr.left, acyclic_structs, alias_stack) and self._is_acyclic_expr(
                mod_name, expr.right, acyclic_structs, alias_stack
            )

        if isinstance(expr, ast.Subscript):
            origin = self._resolve_expr_symbol(mod_name, expr.value)
            if origin is None:
                return False
            kind, target_mod, target_name = origin
            full_name = f"{target_mod}.{target_name}"
            if kind == "external":
                if full_name == "typing.Literal":
                    return True
                if full_name in {"typing.Optional", "typing.Final"}:
                    return self._is_acyclic_expr(mod_name, expr.slice, acyclic_structs, alias_stack)
                if full_name in {"typing.Union", "types.UnionType"}:
                    elts = expr.slice.elts if isinstance(expr.slice, ast.Tuple) else [expr.slice]
                    return bool(elts) and all(
                        self._is_acyclic_expr(mod_name, elt, acyclic_structs, alias_stack) for elt in elts
                    )
                if full_name == "typing.Annotated":
                    inner = expr.slice.elts[0] if isinstance(expr.slice, ast.Tuple) and expr.slice.elts else expr.slice
                    return self._is_acyclic_expr(mod_name, inner, acyclic_structs, alias_stack)
                if full_name in {"builtins.tuple", "typing.Tuple"}:
                    if isinstance(expr.slice, ast.Tuple):
                        elts = expr.slice.elts
                        if len(elts) == 0:
                            return True
                        if len(elts) == 2 and isinstance(elts[1], ast.Constant) and elts[1].value is Ellipsis:
                            return self._is_acyclic_expr(mod_name, elts[0], acyclic_structs, alias_stack)
                        return all(self._is_acyclic_expr(mod_name, elt, acyclic_structs, alias_stack) for elt in elts)
                    return self._is_acyclic_expr(mod_name, expr.slice, acyclic_structs, alias_stack)
                if full_name in {"builtins.frozenset", "typing.FrozenSet"}:
                    return self._is_acyclic_expr(mod_name, expr.slice, acyclic_structs, alias_stack)
                if full_name in {"re.Pattern", "typing.Pattern"}:
                    return self._is_acyclic_expr(mod_name, expr.slice, acyclic_structs, alias_stack)
            return False

        if isinstance(expr, (ast.Name, ast.Attribute)):
            sym = self._resolve_expr_symbol(mod_name, expr)
            if sym is None:
                return False
            kind, target_mod, target_name = sym
            if kind == "external":
                return f"{target_mod}.{target_name}" in _ACYCLIC_ATOMIC_TYPES
            if kind == "class":
                if self._is_enum_class(target_mod, target_name):
                    return True
                return (target_mod, target_name) in acyclic_structs
            if kind == "alias":
                alias_key = (target_mod, target_name)
                if alias_key in alias_stack:
                    return False
                target_module = self._modules[target_mod]
                return self._is_acyclic_expr(
                    target_mod,
                    target_module.aliases[target_name],
                    acyclic_structs,
                    alias_stack | {alias_key},
                )
        return False

    def audit(self) -> list[str]:
        """Compute the least fixed point of acyclic frozen structs and return all violations."""
        acyclic_structs: set[tuple[str, str]] = set(self._seeded_acyclic)
        candidate_structs: list[_ParsedClassInfo] = [
            cls_info
            for mod in self._modules.values()
            for cls_info in mod.classes.values()
            if self._is_struct_class_info(cls_info)
            and self._effective_frozen(cls_info)
            and not self._is_generic_class(cls_info)
        ]

        changed = True
        while changed:
            changed = False
            for cls_info in candidate_structs:
                key = (cls_info.module_name, cls_info.qualname)
                if key in acyclic_structs:
                    continue
                fields = self._effective_fields(cls_info)
                if all(
                    self._is_acyclic_expr(field_mod, field_ann, acyclic_structs)
                    for field_mod, field_ann in fields.values()
                ):
                    acyclic_structs.add(key)
                    changed = True

        violations: list[str] = []
        for mod in self._modules.values():
            if mod.rel_path not in self._allowed_defstruct_relpaths:
                violations.extend(
                    f"{mod.rel_path}:{lineno}: disallowed msgspec.defstruct(..., gc=False)"
                    for lineno in mod.defstruct_gc_false_lines
                )
            for cls_info in mod.all_classes:
                if not self._is_struct_class_info(cls_info):
                    continue
                if self._effective_gc(cls_info) is not False:
                    continue
                loc = f"{cls_info.rel_path}:{cls_info.lineno} ({cls_info.module_name}.{cls_info.qualname})"
                if not self._effective_frozen(cls_info):
                    violations.append(f"{loc}: gc=False struct is not frozen")
                if self._is_generic_class(cls_info):
                    violations.append(f"{loc}: gc=False struct is generic")
                key = (cls_info.module_name, cls_info.qualname)
                if key in acyclic_structs:
                    continue
                bad_fields = [
                    f"{fname}: {ast.unparse(fann)}"
                    for fname, (fmod, fann) in self._effective_fields(cls_info).items()
                    if not self._is_acyclic_expr(fmod, fann, acyclic_structs)
                ]
                if bad_fields:
                    violations.append(f"{loc}: non-acyclic gc=False fields -> {', '.join(bad_fields)}")
                elif self._effective_frozen(cls_info) and not self._is_generic_class(cls_info):
                    violations.append(f"{loc}: gc=False struct failed acyclic fixed-point verification")
        return sorted(violations)


def _audit_package_tree(src_root: Path, package_dir: Path) -> list[str]:
    """Parse every Python module under ``package_dir`` and run the GC-safety AST auditor."""
    modules: dict[str, _ParsedModuleInfo] = {}
    for py_path in sorted(package_dir.rglob("*.py")):
        rel = py_path.relative_to(src_root)
        rel_posix = rel.as_posix()
        is_package = py_path.name == "__init__.py"
        module_name = ".".join(rel.parent.parts) if is_package else ".".join(rel.with_suffix("").parts)
        modules[module_name] = _parse_module_source(
            module_name=module_name,
            rel_path=rel_posix,
            is_package=is_package,
            source=py_path.read_text(encoding="utf-8"),
        )
    return _GcFalseAstAuditor(modules).audit()


@pytest.mark.repo_meta
def test_all_explicit_gc_false_structs_in_vertebra_are_strictly_acyclic() -> None:
    """Every explicit or inherited gc=False struct in src/py/vertebra/ must be frozen, non-generic, and acyclic."""
    src_root = Path(__file__).resolve().parents[2]
    package_dir = src_root / "vertebra"
    violations = _audit_package_tree(src_root, package_dir)
    assert violations == [], "GC-unsafe gc=False structs found:\n" + "\n".join(violations)


@pytest.mark.parametrize(
    ("case_name", "files", "expected_fragment"),
    [
        (
            "inherited_gc_false_with_dict_field",
            {
                "sample/__init__.py": "",
                "sample/mod.py": (
                    "import msgspec\n"
                    "class Base(msgspec.Struct, frozen=True, gc=False):\n"
                    "    ident: str\n"
                    "class Sub(Base, frozen=True):\n"
                    "    payload: dict[str, str]\n"
                ),
            },
            "sample.mod.Sub",
        ),
        (
            "local_type_alias_to_dict_any",
            {
                "sample/__init__.py": "",
                "sample/mod.py": (
                    "from typing import Any\n"
                    "import msgspec\n"
                    "type Metadata = dict[str, Any]\n"
                    "class Record(msgspec.Struct, frozen=True, gc=False):\n"
                    "    meta: Metadata\n"
                ),
            },
            "sample.mod.Record",
        ),
        (
            "transitive_non_acyclic_struct",
            {
                "sample/__init__.py": "",
                "sample/mod.py": (
                    "import msgspec\n"
                    "class Inner(msgspec.Struct, frozen=True):\n"
                    "    items: list[str]\n"
                    "class Outer(msgspec.Struct, frozen=True, gc=False):\n"
                    "    inner: Inner\n"
                ),
            },
            "sample.mod.Outer",
        ),
        (
            "arbitrary_mutable_class",
            {
                "sample/__init__.py": "",
                "sample/mod.py": (
                    "import msgspec\n"
                    "class MutableHandle:\n"
                    "    pass\n"
                    "class Wrapper(msgspec.Struct, frozen=True, gc=False):\n"
                    "    handle: MutableHandle\n"
                ),
            },
            "sample.mod.Wrapper",
        ),
    ],
)
def test_gc_false_ast_auditor_rejects_negative_cases(
    tmp_path: Path,
    case_name: str,
    files: dict[str, str],
    expected_fragment: str,
) -> None:
    """AST GC auditor rejects inherited gc=False dicts, cyclic aliases, transitive non-acyclic structs, and mutable classes."""
    for rel_path, content in files.items():
        target = tmp_path / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    violations = _audit_package_tree(tmp_path, tmp_path / "sample")
    assert violations, f"Expected GC-safety violation for case {case_name}"
    assert any(expected_fragment in item for item in violations), violations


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
