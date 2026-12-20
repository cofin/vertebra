"""Unit tests for vertebra.utils.uuids, config_tools, and module_loader."""

import dataclasses
import datetime
import decimal
import enum
import gc
import io
import logging
import sys
import threading
import tomllib
import types
import uuid
import weakref
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, cast

import msgspec
import pydantic
import pytest

from vertebra import typing as vertebra_typing_mod
from vertebra._typing import _FallbackBaseModel
from vertebra.typing import NUMPY_INSTALLED, CamelizedBaseStruct, MissingDependencyError
from vertebra.utils import module_loader as module_loader_mod
from vertebra.utils._weak_cache import (
    CopyOnWriteBoundedCache,
    WeakIdentityCache,
    callable_cache_target,
)
from vertebra.utils.config_tools import (
    SingletonMeta,
    find_pyproject_toml,
    get_config_val,
    get_config_val_with_aliases,
    get_env,
    get_env_with_aliases,
    is_env_set,
    parse_odbc_connection_string,
    read_pyproject_section,
)
from vertebra.utils.correlation import (
    CorrelationContext,
    CorrelationLoggerAdapter,
    correlation_context,
    get_correlation_adapter,
)
from vertebra.utils.module_loader import (
    ensure_module,
    ensure_numpy,
    ensure_pandas,
    ensure_pyarrow,
    import_optional,
    import_optional_attr,
    module_to_os_path,
    reset_dependency_cache,
)
from vertebra.utils.serializers import (
    JSONSerializer,
    MsgPackSerializer,
    decode_json,
    decode_json_lines,
    encode_json_bytes,
    encode_json_lines,
    encode_jsonl,
    to_json_builtins,
)
from vertebra.utils.serializers import _numpy as numpy_serializer_mod
from vertebra.utils.serializers import _schema as schema_serializer_mod
from vertebra.utils.serializers._numpy import numpy_array_enc_hook, reset_numpy_type_cache
from vertebra.utils.serializers._schema import (
    get_thread_json_encoder,
    get_thread_msgpack_encoder,
    is_uuid_instance,
    normalize_fallback_value,
)
from vertebra.utils.type_guards import (
    get_msgspec_rename_config,
    is_msgspec_struct,
    is_msgspec_struct_type,
    unwrap_type_alias,
)
from vertebra.utils.uuids import (
    nanoid,
    uuid3,
    uuid4,
    uuid5,
    uuid6,
    uuid7,
    uuid_from_bytes,
    uuid_from_int,
    uuid_from_string,
)

if TYPE_CHECKING:
    from vertebra.agent.core.sse_hub import StreamBody

type _Alias = int
type _NestedAlias = _Alias
type _UnresolvedAlias = StreamBody
if TYPE_CHECKING:
    _RecursiveAlias: object
else:
    type _RecursiveAlias = _RecursiveAlias


@pytest.mark.parametrize(
    ("annotation", "expected"),
    [
        pytest.param(int, int, id="plain-type"),
        pytest.param(_Alias, int, id="single-alias"),
        pytest.param(_NestedAlias, int, id="nested-alias"),
        pytest.param(_UnresolvedAlias, _UnresolvedAlias, id="unresolved-name"),
        pytest.param(_RecursiveAlias, _RecursiveAlias, id="direct-self-reference"),
    ],
)
def test_unwrap_type_alias(annotation: Any, expected: Any) -> None:
    """Alias chains stop at a concrete type or the first opaque alias."""
    assert unwrap_type_alias(annotation) is expected


class _SampleSingleton(metaclass=SingletonMeta):
    def __init__(self, label: str = "default") -> None:
        self.label = label


@pytest.fixture(
    params=[
        (
            '[tool.vertebra]\nconfig = "app.cfg"\n[tool.vertebra.workers]\nqueues = ["a", "b"]\n',
            "workers",
            {"queues": ["a", "b"]},
        ),
        (
            '[tool.vtb]\nconfig = ["one.toml", "two.toml"]\n[tool.vtb.workers]\nqueues = ["legacy"]\n',
            "workers",
            {"queues": ["legacy"]},
        ),
    ],
)
def pyproject_workspace(
    request: pytest.FixtureRequest,
    tmp_path: Path,
) -> tuple[Path, Path, str, dict[str, Any]]:
    """Create a temporary workspace containing pyproject.toml and a nested package directory."""
    toml_content, section, expected_section = request.param
    pyproject_file = tmp_path / "pyproject.toml"
    pyproject_file.write_text(toml_content, encoding="utf-8")
    nested_dir = tmp_path / "src" / "pkg"
    nested_dir.mkdir(parents=True)
    return pyproject_file, nested_dir, section, expected_section


@pytest.fixture
def port_pyproject_dir(tmp_path: Path) -> Path:
    """Create a temporary directory containing a [tool.vertebra] port configuration."""
    pyproject_file = tmp_path / "pyproject.toml"
    pyproject_file.write_text("[tool.vertebra]\nport = 9000\n", encoding="utf-8")
    return tmp_path


@pytest.fixture(
    params=[
        (ensure_pyarrow, "Table"),
        (ensure_numpy, "ndarray"),
        (ensure_pandas, "DataFrame"),
    ],
)
def optional_data_module_case(
    request: pytest.FixtureRequest,
) -> tuple[Any, str]:
    """Parameterize optional data science module loaders (pyarrow, numpy, pandas)."""
    return cast("tuple[Any, str]", request.param)


@pytest.mark.parametrize(
    ("fn", "args", "expected_version", "is_deterministic"),
    [
        (uuid3, ("vertebra.dev",), 3, True),
        (uuid5, ("vertebra.dev",), 5, True),
        (uuid4, (), 4, False),
        (uuid6, (), 6, False),
        (uuid7, (), 7, False),
    ],
)
def test_uuid_versions_and_determinism(
    fn: Any,
    args: tuple[Any, ...],
    expected_version: int,
    is_deterministic: bool,
) -> None:
    """Verify uuid3, uuid4, uuid5, uuid6, and uuid7 version bits and determinism."""
    first = fn(*args)
    second = fn(*args)
    assert isinstance(first, uuid.UUID)
    assert first.version == expected_version
    if is_deterministic:
        assert first == second
    else:
        assert first != second


def test_uuid7_monotonicity_and_conversion_helpers() -> None:
    """Verify uuid7 monotonicity, uuid_from_* helpers, and nanoid generation."""
    u7_list = [uuid7() for _ in range(200)]
    assert u7_list == sorted(u7_list)

    sample = uuid4()
    assert uuid_from_string(str(sample)) == sample
    assert uuid_from_bytes(sample.bytes) == sample
    assert uuid_from_int(sample.int) == sample

    nid = nanoid()
    assert len(nid) == 21
    assert all(ch.isalnum() or ch in {"_", "-"} for ch in nid)
    assert len(nanoid(12)) == 12
    with pytest.raises(ValueError):
        nanoid(0)


def test_import_optional_fast_paths_sys_modules_and_caches_negative_misses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify import_optional fast-paths sys.modules hits and caches negative misses."""
    reset_dependency_cache()
    synthetic_name = "_vertebra_synthetic_fastpath_mod"
    synthetic_mod = types.ModuleType(synthetic_name)
    monkeypatch.setitem(sys.modules, synthetic_name, synthetic_mod)

    availability_calls: list[str] = []
    real_module_available = module_loader_mod.module_available

    def _spy_module_available(name: str) -> bool:
        availability_calls.append(name)
        return real_module_available(name)

    monkeypatch.setattr(module_loader_mod, "module_available", _spy_module_available)
    assert import_optional(synthetic_name) is synthetic_mod
    assert synthetic_name not in availability_calls

    missing_name = "_vertebra_missing_pkg_xyz_999"
    assert import_optional(missing_name) is None
    assert import_optional(missing_name) is None
    assert availability_calls.count(missing_name) == 2
    assert real_module_available(missing_name) is False
    reset_dependency_cache()


def test_singleton_meta_reuses_instance() -> None:
    """Verify SingletonMeta returns the same instance across repeated calls."""
    first = _SampleSingleton("first")
    second = _SampleSingleton("second")
    assert first is second
    assert first.label == "first"


def test_pyproject_discovery_and_section_reading(
    pyproject_workspace: tuple[Path, Path, str, dict[str, Any]],
) -> None:
    """Verify find_pyproject_toml and read_pyproject_section."""
    pyproject_file, nested_dir, section, expected_section = pyproject_workspace
    assert find_pyproject_toml(nested_dir) == pyproject_file
    assert read_pyproject_section(section, start_path=nested_dir) == expected_section
    assert read_pyproject_section("tool", "vertebra", section, start_path=nested_dir) == expected_section


@pytest.mark.parametrize(
    ("raw_env", "type_hint", "expected"),
    [
        ("true", bool, True),
        ("0", bool, False),
        ("42", int, 42),
        ("2.5", float, 2.5),
        ("/var/run/vtb", Path, Path("/var/run/vtb")),
        ("a, b, c", list, ["a", "b", "c"]),
        ("[1, 2, 3]", list[int], [1, 2, 3]),
        ("10,20,30", list[int], [10, 20, 30]),
        ("k1=v1,k2=v2", dict, {"k1": "v1", "k2": "v2"}),
        ('{"host": "localhost", "port": 5432}', dict[str, Any], {"host": "localhost", "port": 5432}),
    ],
)
def test_get_env_and_aliases_type_coercions(
    monkeypatch: pytest.MonkeyPatch,
    raw_env: str,
    type_hint: Any,
    expected: Any,
) -> None:
    """Verify get_env, get_env_with_aliases, and is_env_set across scalar and collection types."""
    monkeypatch.delenv("VTB_PRIMARY", raising=False)
    monkeypatch.setenv("VTB_ALIAS", raw_env)

    assert is_env_set("VTB_PRIMARY") is False
    assert get_env("VTB_ALIAS", None, type_hint) == expected
    assert get_env_with_aliases("VTB_PRIMARY", ("VTB_ALIAS",), default=None, type_hint=type_hint) == expected


@pytest.mark.parametrize(
    ("raw_val", "expected"),
    [
        ("1", True),
        ("true", True),
        ("yes", True),
        ("0", False),
        ("false", False),
        ("", False),
    ],
)
def test_is_env_set_values(
    monkeypatch: pytest.MonkeyPatch,
    raw_val: str,
    expected: bool,
) -> None:
    """Verify is_env_set across truthy, falsy, and empty values."""
    monkeypatch.setenv("VTB_FLAG", raw_val)
    assert is_env_set("VTB_FLAG") is expected


def test_get_config_val_precedence(
    port_pyproject_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify get_config_val and get_config_val_with_aliases precedence order."""
    monkeypatch.delenv("VERTEBRA_PORT", raising=False)
    assert (
        get_config_val(
            "port",
            default=8000,
            env_key="VERTEBRA_PORT",
            type_hint=int,
            start_path=port_pyproject_dir,
        )
        == 9000
    )

    monkeypatch.setenv("VERTEBRA_PORT", "9100")
    assert (
        get_config_val_with_aliases(
            "port",
            env_keys=("VERTEBRA_PORT",),
            default=8000,
            type_hint=int,
            start_path=port_pyproject_dir,
        )
        == 9100
    )
    assert (
        get_config_val(
            "port",
            value=9200,
            default=8000,
            env_key="VERTEBRA_PORT",
            type_hint=int,
            start_path=port_pyproject_dir,
        )
        == 9200
    )


def test_parse_odbc_connection_string() -> None:
    """Verify parse_odbc_connection_string extracts semicolon-delimited key-value pairs."""
    odbc = parse_odbc_connection_string("Driver={ODBC Driver 18};Server=localhost,1433;Database=app;")
    assert odbc["Driver"] == "{ODBC Driver 18}"
    assert odbc["Server"] == "localhost,1433"
    assert odbc["Database"] == "app"


def test_module_loader_optional_attrs_and_os_path() -> None:
    """Verify import_optional_attr and module_to_os_path."""
    path_cls = import_optional_attr("pathlib", "Path")
    assert path_cls is Path
    assert import_optional_attr("nonexistent_vertebra_pkg_xyz", "Thing") is None

    mod_path = module_to_os_path("vertebra.utils")
    assert mod_path.is_dir()
    assert (mod_path / "module_loader.py").is_file()


def test_ensure_optional_data_modules(
    optional_data_module_case: tuple[Any, str],
) -> None:
    """Verify ensure_pyarrow, ensure_numpy, and ensure_pandas return modules or raise MissingDependencyError."""
    ensure_fn, attr_name = optional_data_module_case
    try:
        mod = ensure_fn()
        assert hasattr(mod, attr_name)
    except MissingDependencyError:
        pass


@pytest.mark.parametrize(
    "submodule_name",
    [
        "concurrency",
        "config_tools",
        "correlation",
        "dispatch",
        "humanize",
        "module_loader",
        "schema",
        "serializers",
        "text",
        "type_converters",
        "type_guards",
        "uuids",
    ],
)
def test_vertebra_utils_package_submodule_imports(submodule_name: str) -> None:
    """Verify vertebra.utils submodules import cleanly while keeping vertebra.utils thin."""
    submod = ensure_module(f"vertebra.utils.{submodule_name}")
    assert isinstance(submod, types.ModuleType)


@pytest.mark.parametrize("serializer_cls", [JSONSerializer, MsgPackSerializer])
def test_serializer_default_singleton_is_thread_safe(
    serializer_cls: type[JSONSerializer] | type[MsgPackSerializer],
) -> None:
    """Verify concurrent default() calls after cache reset return one identical singleton instance."""
    serializer_cls._default = None
    workers = 8
    barrier = threading.Barrier(workers)
    instances: list[object] = []

    def _grab() -> None:
        barrier.wait(timeout=5.0)
        instances.append(serializer_cls.default())

    threads = [threading.Thread(target=_grab) for _ in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10.0)

    assert len(instances) == workers
    assert len({id(inst) for inst in instances}) == 1


@pytest.mark.parametrize("codec", ["json", "msgpack"])
def test_serializer_typed_decoder_cache_is_bounded_and_handles_unhashable_types(codec: str) -> None:
    """Verify typed decoder caches stay bounded at <= 1024 entries and fall back on unhashable types."""
    if codec == "json":
        serializer: JSONSerializer | MsgPackSerializer = JSONSerializer()
        raw_payload: Any = b'{"value": 7}'
    else:
        serializer = MsgPackSerializer()
        raw_payload = serializer.encode_bytes({"value": 7})

    for idx in range(1100):
        dyn_struct = msgspec.defstruct(f"DynPayload{idx}", [("value", int)])
        decoded: Any = serializer.decode(raw_payload, type=dyn_struct)
        assert decoded.value == 7

    assert len(serializer._typed_decoders) <= 1024

    unhashable_annotated_type = Annotated[int, {"meta": 1}]
    if codec == "json":
        assert serializer.decode(b"42", type=unhashable_annotated_type) == 42
    else:
        assert serializer.decode(serializer.encode_bytes(42), type=unhashable_annotated_type) == 42


def test_shared_is_uuid_instance_recognizes_stdlib_and_non_uuid_values() -> None:
    """Verify shared is_uuid_instance helper handles stdlib UUID and non-UUID values cleanly."""
    assert is_uuid_instance(uuid.uuid4()) is True
    assert is_uuid_instance("not-a-uuid") is False


@pytest.mark.parametrize("should_fail", [False, True])
def test_import_optional_waits_for_concurrent_initializing_module(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    should_fail: bool,
) -> None:
    """Verify concurrent threads do not observe half-initialized sys.modules entries during import."""
    mod_name = f"_vtb_concurrent_init_{uuid.uuid4().hex}"
    entered = threading.Event()
    release = threading.Event()
    state_mod_name = f"{mod_name}_sync"
    state_mod: Any = types.ModuleType(state_mod_name)
    state_mod.entered = entered
    state_mod.release = release
    monkeypatch.setitem(sys.modules, state_mod_name, state_mod)

    tail = "raise ImportError('broken native binary')\n" if should_fail else "READY_ATTR = 'initialized'\n"
    (tmp_path / f"{mod_name}.py").write_text(
        f"import {state_mod_name} as _s\n_s.entered.set()\n_s.release.wait(timeout=5.0)\n{tail}",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    reset_dependency_cache(mod_name)

    results: list[Any] = []
    results_lock = threading.Lock()

    def _loader() -> None:
        loaded = import_optional(mod_name)
        if not should_fail:
            assert loaded is not None
            assert getattr(loaded, "READY_ATTR", None) == "initialized"
        with results_lock:
            results.append(loaded)

    t1 = threading.Thread(target=_loader)
    t2 = threading.Thread(target=_loader)
    t1.start()
    assert entered.wait(timeout=5.0)
    t2.start()
    release.set()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)

    assert len(results) == 2
    if should_fail:
        assert results == [None, None]
        assert mod_name not in sys.modules
    else:
        assert results[0] is results[1]
        assert getattr(results[0], "READY_ATTR", None) == "initialized"
    sys.modules.pop(mod_name, None)
    reset_dependency_cache(mod_name)


class _GuardSampleStruct(msgspec.Struct):
    value: int = 1


class _GuardCamelStruct(msgspec.Struct, rename="camel"):
    user_id: int = 1


@dataclasses.dataclass
class _GuardSampleDataclass:
    value: int = 1


@pytest.mark.parametrize(
    ("candidate", "expected_struct", "expected_struct_type"),
    [
        (_GuardSampleStruct, True, True),
        (_GuardSampleStruct(value=7), True, False),
        (dict, False, False),
        ({"a": 1}, False, False),
        (_GuardSampleDataclass, False, False),
        (_GuardSampleDataclass(value=7), False, False),
        (int, False, False),
        (42, False, False),
        (list[int], False, False),
        (object(), False, False),
        (None, False, False),
    ],
)
def test_msgspec_struct_type_guards(
    candidate: Any,
    expected_struct: bool,
    expected_struct_type: bool,
) -> None:
    """Verify is_msgspec_struct and is_msgspec_struct_type delegate cleanly to msgspec.inspect."""
    assert is_msgspec_struct(candidate) is expected_struct
    assert is_msgspec_struct_type(candidate) is expected_struct_type


@pytest.mark.parametrize(
    ("candidate", "expected_rename"),
    [
        (_GuardCamelStruct, "camel"),
        (_GuardCamelStruct(user_id=3), "camel"),
        (_GuardSampleStruct, None),
        (dict, None),
        (list[int], None),
        (None, None),
    ],
)
def test_get_msgspec_rename_config_handles_structs_and_non_structs(
    candidate: Any,
    expected_rename: str | None,
) -> None:
    """Verify get_msgspec_rename_config returns rename mode for Structs and None otherwise."""
    assert get_msgspec_rename_config(candidate) == expected_rename


def test_numpy_array_enc_hook_caches_types_across_repeated_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify numpy_array_enc_hook converts arrays/scalars and resolves NumPy at most once."""
    if not NUMPY_INSTALLED:
        pytest.skip("numpy is not installed in the active environment")

    np = ensure_numpy()

    reset_numpy_type_cache()
    call_count = 0

    def _counting_import_optional(name: str) -> Any:
        nonlocal call_count
        call_count += 1
        return import_optional(name)

    monkeypatch.setattr(numpy_serializer_mod, "import_optional", _counting_import_optional)
    try:
        arr = np.array([1, 2, 3])
        scalar = np.int64(42)
        sentinel = object()

        assert numpy_array_enc_hook(arr) == [1, 2, 3]
        encoded_scalar = numpy_array_enc_hook(scalar)
        assert encoded_scalar == 42
        assert type(encoded_scalar) is int
        assert numpy_array_enc_hook(sentinel) is sentinel
        assert numpy_array_enc_hook(np.array([4, 5])) == [4, 5]
        assert call_count == 1
    finally:
        reset_numpy_type_cache()


def test_numpy_array_enc_hook_skips_cache_when_numpy_not_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify NUMPY_INSTALLED=False returns the value immediately without calling import_optional."""
    reset_numpy_type_cache()
    called = False

    def _unexpected_import(name: str) -> Any:
        nonlocal called
        called = True
        return None

    monkeypatch.setattr(numpy_serializer_mod, "NUMPY_INSTALLED", False)
    monkeypatch.setattr(numpy_serializer_mod, "import_optional", _unexpected_import)
    try:
        sentinel = {"key": "value"}
        assert numpy_array_enc_hook(sentinel) is sentinel
        assert called is False
        assert numpy_serializer_mod._NumpyTypeCache.types is numpy_serializer_mod._UNLOADED_NUMPY_TYPES
    finally:
        reset_numpy_type_cache()


def test_numpy_array_enc_hook_is_thread_safe_under_concurrent_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify 8 concurrent threads resolve NumPy types once under lock and convert payloads cleanly."""
    if not NUMPY_INSTALLED:
        pytest.skip("numpy is not installed in the active environment")

    np = ensure_numpy()

    reset_numpy_type_cache()
    workers = 8
    barrier = threading.Barrier(workers)
    call_count = 0
    count_lock = threading.Lock()

    def _counting_import_optional(name: str) -> Any:
        nonlocal call_count
        with count_lock:
            call_count += 1
        return import_optional(name)

    monkeypatch.setattr(numpy_serializer_mod, "import_optional", _counting_import_optional)
    results: list[tuple[Any, Any]] = []
    results_lock = threading.Lock()

    def _worker(idx: int) -> None:
        arr = np.array([idx, idx + 1])
        scalar = np.int64(idx * 10)
        barrier.wait(timeout=5.0)
        encoded = (numpy_array_enc_hook(arr), numpy_array_enc_hook(scalar))
        with results_lock:
            results.append(encoded)

    threads = [threading.Thread(target=_worker, args=(idx,)) for idx in range(workers)]
    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10.0)
        assert len(results) == workers
        assert sorted(results) == [([idx, idx + 1], idx * 10) for idx in range(workers)]
        assert call_count == 1
    finally:
        reset_numpy_type_cache()


def test_pyproject_declares_msgspec_minimum_version() -> None:
    """Verify pyproject.toml pins msgspec>=0.23.0 in project dependencies."""
    pyproject_path = find_pyproject_toml(Path(__file__).resolve())
    assert pyproject_path is not None
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    deps: list[str] = data["project"]["dependencies"]
    assert "msgspec>=0.23.0" in deps


class _UnhashableHook:
    """Callable object defining __eq__ without __hash__ to verify uncached fallback."""

    def __eq__(self, other: object) -> bool:
        return self is other

    def __call__(self, value: Any) -> Any:
        return str(value)


class _SampleColor(enum.Enum):
    RED = "red"
    BLUE = "blue"


class _SampleRecord(CamelizedBaseStruct):
    first_name: str
    amount: decimal.Decimal
    record_id: uuid.UUID
    created_at: datetime.datetime
    record_date: datetime.date
    color: _SampleColor


class _SimpleStruct(msgspec.Struct):
    idx: int
    label: str


def test_thread_encoder_pool_keys_reuses_isolates_caps_and_handles_unhashable() -> None:
    """Verify thread-local JSON and MsgPack encoder pools key, reuse, isolate across threads, cap at 64, and fall back."""
    default_json = get_thread_json_encoder()
    assert get_thread_json_encoder() is default_json
    assert get_thread_json_encoder(decimal_format="number") is not default_json
    assert get_thread_json_encoder(uuid_format="hex") is not default_json
    assert get_thread_json_encoder(order="sorted") is not default_json
    assert get_thread_json_encoder(order="deterministic") is not default_json

    def _custom_hook(value: Any) -> Any:
        return str(value)

    hooked_json = get_thread_json_encoder(enc_hook=_custom_hook)
    assert hooked_json is not default_json
    assert get_thread_json_encoder(enc_hook=_custom_hook) is hooked_json

    default_mp = get_thread_msgpack_encoder()
    assert get_thread_msgpack_encoder() is default_mp
    assert get_thread_msgpack_encoder(decimal_format="number") is not default_mp
    assert get_thread_msgpack_encoder(uuid_format="bytes") is not default_mp
    assert get_thread_msgpack_encoder(enc_hook=_custom_hook) is not default_mp

    unhashable = _UnhashableHook()
    uncached_json_1 = get_thread_json_encoder(enc_hook=unhashable)
    uncached_json_2 = get_thread_json_encoder(enc_hook=unhashable)
    assert uncached_json_1 is not uncached_json_2
    assert get_thread_json_encoder(decimal_format=unhashable).encode(decimal.Decimal("2.5")) == b'"2.5"'

    uncached_mp_1 = get_thread_msgpack_encoder(enc_hook=unhashable)
    uncached_mp_2 = get_thread_msgpack_encoder(enc_hook=unhashable)
    assert uncached_mp_1 is not uncached_mp_2
    assert get_thread_msgpack_encoder(decimal_format=unhashable).encode(decimal.Decimal("2.5"))

    other_json_ids: list[int] = []
    other_mp_ids: list[int] = []
    cap_results: list[tuple[int, int]] = []

    def _worker() -> None:
        other_json_ids.append(id(get_thread_json_encoder()))
        other_mp_ids.append(id(get_thread_msgpack_encoder()))
        for idx in range(75):

            def _make_hook(tag: int) -> Any:
                def _hook(value: Any) -> Any:
                    return f"{tag}:{value}"

                return _hook

            get_thread_json_encoder(enc_hook=_make_hook(idx))
            get_thread_msgpack_encoder(enc_hook=_make_hook(idx))
        cap_results.append(
            (
                len(schema_serializer_mod._THREAD_ENCODER_POOL.json_encoders),
                len(schema_serializer_mod._THREAD_ENCODER_POOL.msgpack_encoders),
            ),
        )

    worker = threading.Thread(target=_worker)
    worker.start()
    worker.join(timeout=10.0)

    assert other_json_ids == [other_json_ids[0]]
    assert other_json_ids[0] != id(default_json)
    assert other_mp_ids[0] != id(default_mp)
    assert cap_results == [(64, 64)]


def test_json_serializer_decimal_uuid_formats_and_thread_local_default_encoder() -> None:
    """Verify decimal_format/uuid_format options, removal of dead _encoder/_sorted_encoder, and thread-local pool."""
    sample_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    sample_decimal = decimal.Decimal("1.5")

    default_serializer = JSONSerializer.default()
    assert default_serializer.encode_bytes(sample_decimal) == b'"1.5"'
    assert default_serializer.encode_bytes(sample_uuid) == b'"12345678-1234-5678-1234-567812345678"'
    assert not hasattr(default_serializer, "_encoder")
    assert not hasattr(default_serializer, "_sorted_encoder")
    assert schema_serializer_mod._THREAD_ENCODER_POOL.default_json_encoder is not None
    assert default_serializer.encode_sorted({"b": 1, "a": 2}) == b'{"a":2,"b":1}'

    custom_serializer = JSONSerializer(decimal_format="number", uuid_format="hex")
    assert custom_serializer.encode_bytes(sample_decimal) == b"1.5"
    assert custom_serializer.encode_bytes(sample_uuid) == b'"12345678123456781234567812345678"'
    assert custom_serializer.encode_sorted({"z": sample_decimal, "a": sample_uuid}) == (
        b'{"a":"12345678123456781234567812345678","z":1.5}'
    )

    buf = bytearray()
    custom_serializer.encode_into({"d": sample_decimal}, buf)
    assert bytes(buf) == b'{"d":1.5}'


@pytest.mark.parametrize(
    "payload",
    [
        b'{"idx":7,"label":"ok"}',
        bytearray(b'{"idx":7,"label":"ok"}'),
        memoryview(b'{"idx":7,"label":"ok"}'),
        '{"idx":7,"label":"ok"}',
    ],
)
def test_decode_json_and_get_decoder_support_zero_copy_buffers_and_str(payload: Any) -> None:
    """Verify decode_json and JSONSerializer.get_decoder accept Buffer and str inputs without intermediate copies."""
    decoded_untyped = decode_json(payload)
    assert decoded_untyped == {"idx": 7, "label": "ok"}

    decoded_typed = decode_json(payload, type=_SimpleStruct)
    assert decoded_typed == _SimpleStruct(idx=7, label="ok")

    serializer = JSONSerializer()
    compiled_struct = serializer.get_decoder(_SimpleStruct)
    compiled_any = serializer.get_decoder(Any)
    compiled_obj = serializer.get_decoder(object)
    assert compiled_struct(payload) == _SimpleStruct(idx=7, label="ok")
    assert compiled_any(payload) == {"idx": 7, "label": "ok"}
    assert compiled_obj(payload) == {"idx": 7, "label": "ok"}
    assert serializer.get_decoder(_SimpleStruct) == compiled_struct

    unhashable_target = Annotated[int, {"x": 1}]
    assert serializer.get_decoder(unhashable_target)(b"99") == 99
    assert decode_json(b"raw", decode_bytes=False) == b"raw"


def test_encode_and_decode_json_lines_round_trip_and_edge_cases() -> None:
    """Verify encode_json_lines, decode_json_lines, and encode_jsonl handle empty, blank-line, and typed payloads."""
    assert encode_json_lines([]) == b""
    assert encode_json_lines([{"a": 1}]) == b'{"a":1}\n'
    assert encode_jsonl([{"a": 1}], as_bytes=True) == b'{"a":1}'
    assert encode_jsonl([], as_bytes=True) == b""
    assert encode_jsonl([], as_bytes=False) == ""

    assert decode_json_lines("") == []
    assert decode_json_lines(b"") == []
    assert decode_json_lines('\n{"a":1}\n   \n{"a":2}\n') == [{"a": 1}, {"a": 2}]

    records = [_SimpleStruct(idx=1, label="one"), _SimpleStruct(idx=2, label="two")]
    ndjson = encode_json_lines(records)
    assert ndjson == b'{"idx":1,"label":"one"}\n{"idx":2,"label":"two"}\n'
    assert decode_json_lines(ndjson, type=_SimpleStruct) == records
    assert decode_json_lines(memoryview(ndjson), type=_SimpleStruct) == records
    assert decode_json_lines(ndjson.decode("utf-8"), type=_SimpleStruct) == records

    unhashable_target = Annotated[int, {"x": 1}]
    assert decode_json_lines(b"1\n2\n", type=unhashable_target) == [1, 2]


def test_to_json_builtins_matches_json_roundtrip_and_rejects_unsupported() -> None:
    """Verify to_json_builtins matches decode_json(encode_json_bytes(...)) and raises TypeError on unknown types."""
    record = _SampleRecord(
        first_name="Ada",
        amount=decimal.Decimal("12.34"),
        record_id=uuid.UUID("12345678-1234-5678-1234-567812345678"),
        created_at=datetime.datetime(2026, 4, 1, 12, 30, 0, tzinfo=datetime.UTC),
        record_date=datetime.date(2026, 4, 1),
        color=_SampleColor.RED,
    )
    assert to_json_builtins(record) == decode_json(encode_json_bytes(record))
    assert normalize_fallback_value(_SimpleStruct(idx=3, label="three"), format_name="JSON") == {
        "idx": 3,
        "label": "three",
    }
    assert normalize_fallback_value(decimal.Decimal("1.5"), format_name="JSON") == "1.5"

    with pytest.raises(TypeError, match="unsupported JSON value"):
        to_json_builtins(object())


class _SubDecimal(decimal.Decimal):
    """Decimal subclass for fallback normalization tests."""


class _PydanticV2DecimalModel(pydantic.BaseModel):
    """Pydantic v2 BaseModel with Decimal and custom field serializer."""

    amount: decimal.Decimal
    label: str

    @pydantic.field_serializer("label")
    def _serialize_label(self, value: str) -> str:
        return value.upper()


@pydantic.dataclasses.dataclass
class _PydanticV2DecimalDataclass:
    """Pydantic v2 dataclass with Decimal and custom field serializer."""

    amount: decimal.Decimal
    label: str

    @pydantic.field_serializer("label")
    def _serialize_label(self, value: str) -> str:
        return value.upper()


class _LegacyV1DictOnly:
    """Synthetic v1-shaped object exposing only .dict()."""

    def dict(self) -> dict[str, int]:
        """Return v1-style dictionary payload."""
        return {"a": 1}


@pytest.mark.parametrize(
    ("value", "expected_fallback", "expected_builtins"),
    [
        pytest.param(
            decimal.Decimal("12345678901234567890.1234567890"),
            "12345678901234567890.1234567890",
            "12345678901234567890.1234567890",
            id="high-precision-decimal",
        ),
        pytest.param(
            _SubDecimal("12345678901234567890.1234567890"),
            "12345678901234567890.1234567890",
            "12345678901234567890.1234567890",
            id="decimal-subclass",
        ),
        pytest.param(
            _PydanticV2DecimalModel(
                amount=decimal.Decimal("12345678901234567890.1234567890"),
                label="ok",
            ),
            {"amount": "12345678901234567890.1234567890", "label": "OK"},
            {"amount": "12345678901234567890.1234567890", "label": "OK"},
            id="pydantic-basemodel-decimal-serializer",
        ),
        pytest.param(
            _PydanticV2DecimalDataclass(
                amount=decimal.Decimal("12345678901234567890.1234567890"),
                label="ok",
            ),
            {"amount": "12345678901234567890.1234567890", "label": "OK"},
            {"amount": "12345678901234567890.1234567890", "label": "OK"},
            id="pydantic-dataclass-decimal-serializer",
        ),
    ],
)
def test_normalize_fallback_and_to_json_builtins_preserve_decimal_and_pydantic_v2(
    value: Any,
    expected_fallback: Any,
    expected_builtins: Any,
) -> None:
    """Verify Decimal, Decimal subclasses, BaseModel, and Pydantic dataclasses preserve exact decimal strings."""
    assert normalize_fallback_value(value, format_name="JSON") == expected_fallback
    assert to_json_builtins(value) == expected_builtins


@pytest.mark.parametrize(
    "v1_obj",
    [
        pytest.param(_LegacyV1DictOnly(), id="top-level-v1-dict"),
    ],
)
def test_normalize_fallback_and_to_json_builtins_reject_v1_dict_only(v1_obj: Any) -> None:
    """Verify synthetic Pydantic v1 objects exposing only .dict() raise TypeError."""
    with pytest.raises(TypeError, match="unsupported JSON value: _LegacyV1DictOnly"):
        normalize_fallback_value(v1_obj, format_name="JSON")
    with pytest.raises(TypeError, match="unsupported JSON value: _LegacyV1DictOnly"):
        to_json_builtins(v1_obj)


def test_normalize_fallback_value_uses_model_dump_when_pydantic_serializer_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify BaseModel instances without __pydantic_serializer__ fall back to model_dump(mode='json')."""
    monkeypatch.setattr(vertebra_typing_mod, "BaseModel", _FallbackBaseModel)
    instance = _FallbackBaseModel(amount=decimal.Decimal("1.5"), label="fallback")
    assert normalize_fallback_value(instance, format_name="JSON") == {
        "amount": decimal.Decimal("1.5"),
        "label": "fallback",
    }
    assert to_json_builtins(instance) == {"amount": "1.5", "label": "fallback"}


class _QuotedStrSubclass(str):
    """Test ``str`` subclass mirroring SQLAlchemy's ``quoted_name``."""

    __slots__ = ()


def test_normalize_fallback_value_coerces_str_subclasses_to_plain_str() -> None:
    """Verify ``str`` subclasses like SQLAlchemy ``quoted_name`` coerce cleanly to built-in ``str``."""
    sub = _QuotedStrSubclass("vtb_table")
    normalized = normalize_fallback_value(sub, format_name="JSON")
    assert type(normalized) is str
    assert normalized == "vtb_table"
    builtin = to_json_builtins({"table": sub})
    assert type(builtin["table"]) is str
    assert builtin == {"table": "vtb_table"}


def test_env_coercion(monkeypatch: pytest.MonkeyPatch) -> None:
    from vertebra.utils.config_tools import get_env

    monkeypatch.setenv("VERTEBRA_TEST_INT", "42")
    assert get_env("VERTEBRA_TEST_INT", 0, int) == 42

    monkeypatch.setenv("VERTEBRA_TEST_BOOL", "true")
    assert get_env("VERTEBRA_TEST_BOOL", False, bool) is True


def test_module_loader_import_string() -> None:
    from vertebra.utils.module_loader import import_string
    from vertebra.utils.serializers import encode_json

    assert import_string("vertebra.utils.serializers.encode_json") is encode_json


def test_module_available() -> None:
    from vertebra.utils.module_loader import module_available

    assert module_available("os") is True
    assert module_available("non_existent_module_xyz") is False


def test_dataclass_to_dict_exclude_empty() -> None:
    from dataclasses import dataclass

    from vertebra.typing import UNSET, Empty
    from vertebra.utils.type_guards import dataclass_to_dict

    @dataclass
    class Payload:
        name: str
        empty_val: object = Empty
        unset_val: object = UNSET
        none_val: str | None = None

    item = Payload(name="ok")
    assert dataclass_to_dict(item, exclude_empty=True) == {"name": "ok", "none_val": None}
    assert "empty_val" in dataclass_to_dict(item, exclude_empty=False)


@pytest.fixture
def _reset_correlation_context() -> Iterator[None]:
    """Ensure CorrelationContext is clean before and after each test."""
    CorrelationContext.clear()
    yield
    CorrelationContext.clear()


@pytest.fixture
def correlation_logger_adapter() -> CorrelationLoggerAdapter:
    """Provide a CorrelationLoggerAdapter bound to the test logger."""
    base_logger = logging.getLogger("vertebra.test.correlation")
    return get_correlation_adapter(base_logger)


@pytest.mark.usefixtures("_reset_correlation_context")
@pytest.mark.parametrize(
    ("headers", "expected_id"),
    [
        ({"X-Correlation-ID": "corr-123"}, "corr-123"),
        ({"x-request-id": "req-456"}, "req-456"),
        (
            {"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
            "4bf92f3577b34da6a3ce929d0e0e4736",
        ),
        ([(b"x-correlation-id", b"bytes-789")], "bytes-789"),
        ({}, None),
    ],
)
def test_correlation_context_extract_from_headers(
    headers: Any,
    expected_id: str | None,
) -> None:
    """Verify CorrelationContext.extract_from_headers across mapping and ASGI raw headers."""
    assert CorrelationContext.extract_from_headers(headers) == expected_id


@pytest.mark.usefixtures("_reset_correlation_context")
def test_correlation_context_lifecycle_and_logger_adapter(
    correlation_logger_adapter: CorrelationLoggerAdapter,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify CorrelationContext context manager, auto-generation, headers, and logger adapter."""
    assert CorrelationContext.get() is None
    assert CorrelationContext.to_headers() == {}

    generated = CorrelationContext.generate()
    assert len(generated) == 36

    with correlation_context("outer-id") as outer:
        assert outer == "outer-id"
        assert CorrelationContext.get() == "outer-id"
        assert CorrelationContext.to_headers() == {"x-correlation-id": "outer-id"}

        with CorrelationContext.context(auto_generate=True) as inner:
            assert inner is not None
            assert inner != "outer-id"
            assert CorrelationContext.get() == inner

        assert CorrelationContext.get() == "outer-id"

        with caplog.at_level(logging.INFO, logger="vertebra.test.correlation"):
            correlation_logger_adapter.info("hello correlation")
        assert len(caplog.records) == 1
        assert caplog.records[0].getMessage() == "[correlation_id=outer-id] hello correlation"
        assert getattr(caplog.records[0], "correlation_id", None) == "outer-id"

    assert CorrelationContext.get() is None


class _WeakValue:
    """Weakrefable sentinel value used to verify immediate refcount release without cyclic GC."""


class _SlottedCallable:
    """Non-weakrefable callable without a ``__weakref__`` slot."""

    __slots__ = ()

    def __call__(self) -> None:
        return None


class _MethodHost:
    """Class providing bound methods that share ``__func__`` identity across instances."""

    def handle(self) -> None:
        return None


def test_weak_identity_cache_evicts_immediately_by_refcount_without_cyclic_gc() -> None:
    """Deleting a cached callable evicts its entry and releases value references while cyclic GC is disabled."""
    cache: WeakIdentityCache[str, _WeakValue] = WeakIdentityCache()
    was_enabled = gc.isenabled()
    gc.disable()
    try:

        def _ephemeral() -> None:
            return None

        val = _WeakValue()
        target_ref = weakref.ref(_ephemeral)
        val_ref = weakref.ref(val)
        key = (id(_ephemeral), "direct")

        assert cache.set(_ephemeral, "direct", val) is True
        assert cache.get(_ephemeral, "direct") is val
        assert key in cache
        assert len(cache) == 1

        del val
        assert val_ref() is not None

        del _ephemeral
        assert target_ref() is None
        assert key not in cache
        assert len(cache) == 0
        assert val_ref() is None
    finally:
        if was_enabled:
            gc.enable()


def test_weak_identity_cache_reentrant_eviction_and_lookup_do_not_deadlock() -> None:
    """Re-entrant cache access triggered from a finalizer while holding the cache lock completes without deadlock."""
    cache: WeakIdentityCache[str, object] = WeakIdentityCache()
    reentered: list[int] = []

    def _primary() -> None:
        return None

    def _secondary() -> None:
        return None

    class _ReentrantValue:
        def __init__(self, victim: object) -> None:
            self._victim: object | None = victim

        def __del__(self) -> None:
            self._victim = None
            reentered.append(len(cache))
            _ = cache.get(_primary, "tag")

    cache.set(_secondary, "tag", "alive")
    holder = _ReentrantValue(_secondary)
    del _secondary
    assert cache.set(_primary, "tag", holder) is True
    del holder

    assert cache.set(_primary, "tag", "replaced") is True
    assert reentered
    assert cache.get(_primary, "tag") == "replaced"
    assert len(cache) == 1


def test_callable_cache_target_handles_bound_builtin_and_nonweakrefable_callables() -> None:
    """callable_cache_target normalizes bound/builtin methods and WeakIdentityCache tolerates non-weakrefable targets."""
    cache: WeakIdentityCache[str, int] = WeakIdentityCache()
    computes = 0

    def _bump() -> int:
        nonlocal computes
        computes += 1
        return computes

    host_a = _MethodHost()
    host_b = _MethodHost()
    target_a, tag_a = callable_cache_target(host_a.handle)
    target_b, tag_b = callable_cache_target(host_b.handle)
    assert target_a is target_b
    assert tag_a == tag_b == "bound"
    assert cache.get_or_compute(target_a, tag_a, _bump) == 1
    assert cache.get_or_compute(target_b, tag_b, _bump) == 1
    assert computes == 1

    buf_a = io.BytesIO(b"a")
    buf_b = io.BytesIO(b"b")
    bt_a, btag_a = callable_cache_target(buf_a.read)
    bt_b, btag_b = callable_cache_target(buf_b.read)
    assert bt_a is bt_b is io.BytesIO
    assert btag_a == btag_b == "builtin:read"
    assert cache.get_or_compute(bt_a, btag_a, _bump) == 2
    assert cache.get_or_compute(bt_b, btag_b, _bump) == 2
    assert computes == 2

    slotted = _SlottedCallable()
    st, stag = callable_cache_target(slotted)
    assert cache.set(st, stag, 99) is False
    assert cache.get_or_compute(st, stag, _bump) == 3
    assert cache.get_or_compute(st, stag, _bump) == 4


def test_cow_bounded_cache_eviction_unhashable_and_clear() -> None:
    """CopyOnWriteBoundedCache evicts oldest keys at maxsize, bypasses unhashable keys, and clears cleanly."""
    cache: CopyOnWriteBoundedCache[Any, int] = CopyOnWriteBoundedCache(maxsize=3)
    assert len(cache) == 0
    assert cache.get("missing") is None

    assert cache.set("a", 1) == 1
    assert cache.set("b", 2) == 2
    assert cache.set("c", 3) == 3
    assert len(cache) == 3
    assert "a" in cache
    assert cache["a"] == 1

    assert cache.set("b", 20) == 20
    assert len(cache) == 3
    assert "a" in cache
    assert cache.get("b") == 20

    assert cache.set("d", 4) == 4
    assert len(cache) == 3
    assert "a" not in cache
    assert cache.get("a") is None
    assert cache.get("d") == 4

    computes = 0

    def _compute() -> int:
        nonlocal computes
        computes += 1
        return computes * 10

    assert cache.get_or_compute("d", _compute) == 4
    assert computes == 0
    assert cache.get_or_compute("e", _compute) == 10
    assert computes == 1
    assert "b" not in cache
    assert cache.get("e") == 10

    unhashable_key: Any = ["not", "hashable"]
    assert cache.get(unhashable_key) is None
    assert unhashable_key not in cache
    assert cache.set(unhashable_key, 99) == 99
    assert cache.get_or_compute(unhashable_key, _compute) == 20
    assert len(cache) == 3

    cache.clear()
    assert len(cache) == 0
    assert cache.get("e") is None


def test_cow_bounded_cache_concurrent_reads_and_writes() -> None:
    """CopyOnWriteBoundedCache handles concurrent reads and writes across threads without races."""
    cache: CopyOnWriteBoundedCache[int, str] = CopyOnWriteBoundedCache(maxsize=64)
    barrier = threading.Barrier(4)

    def _make_value(k: int) -> Callable[[], str]:
        return lambda: f"v:{k}"

    def _worker(worker_id: int) -> None:
        barrier.wait(timeout=5.0)
        for idx in range(200):
            key = (worker_id * 31 + idx) % 96
            value = cache.get_or_compute(key, _make_value(key))
            assert value == f"v:{key}"
            seen = cache.get(key)
            if seen is not None:
                assert seen == f"v:{key}"

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(_worker, worker_id) for worker_id in range(4)]
        for fut in futures:
            fut.result(timeout=10.0)

    assert 0 < len(cache) <= 64
