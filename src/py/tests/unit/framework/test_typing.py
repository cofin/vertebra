"""Tests for the typing layer (_typing.py and typing.py)."""

import importlib.util
import pathlib
import subprocess
import sys
import tomllib
from typing import Any

import msgspec
import pytest

import vertebra._typing as internal_typing
import vertebra.db as vertebra_db
import vertebra.storage as vertebra_storage
from vertebra import typing as vertebra_typing
from vertebra._typing import HandlerID, LifecycleHook, OptionalDependency, RawHeaders
from vertebra._typing import IntegrityError as InternalIntegrityError
from vertebra._typing import ToolPolicyError as InternalPolicyError
from vertebra._typing import ToolProvider as InternalProvider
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
from vertebra.utils import module_loader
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


def test_internal_typing_lifecycle_hook_is_callable() -> None:
    assert LifecycleHook is not None


def test_public_typing_facade_reexports_from_internal() -> None:
    assert PublicHandlerID is int
    assert PublicRawHeaders == list[tuple[str, str]]
    assert PublicLifecycleHook is not None


def test_public_typing_facade_struct_available() -> None:
    """msgspec.Struct should be available since msgspec is installed."""
    assert Struct is msgspec.Struct


def test_public_typing_facade_missing_optional_raises() -> None:
    """Accessing a type for an uninstalled package should raise."""
    if importlib.util.find_spec("pyarrow") is not None:
        pytest.skip("pyarrow is installed")

    with pytest.raises(MissingDependencyError, match="pyarrow"):
        _ = vertebra_typing.Table


def test_public_typing_facade_unknown_attr_raises() -> None:
    with pytest.raises(AttributeError, match="no attribute"):
        _ = vertebra_typing.NonExistentType


def test_optional_dependency_canonical_name() -> None:
    flag = OptionalDependency("msgspec")
    assert bool(flag) is True


@pytest.mark.parametrize(
    "name",
    [
        "UnsetType",
        "StructStub",
        "AttrsInstanceStub",
        "NumpyArrayStub",
        "MSGSPEC_INSTALLED",
        "ORJSON_INSTALLED",
    ],
)
def test_trimmed_typing_surface_removes_dead_stubs(name: str) -> None:
    """Verify dead typing stubs and flags are removed from internal typing."""
    assert not hasattr(internal_typing, name)


def test_lazy_vertebra_import_and_native_server_import() -> None:
    """Bare `import vertebra` must not import heavy optional packages or server circular chains."""
    code = (
        "import sys; "
        "import vertebra; "
        "heavy = [m for m in ('pydantic', 'attrs', 'attr', 'numpy', 'orjson', 'rich', "
        "'vertebra.framework._app', 'vertebra.framework._router') if m in sys.modules]; "
        "assert not heavy, f'Unexpected eager imports: {heavy}'; "
        "import vertebra.server._dispatch; "
        "assert vertebra.Vertebra is not None"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


@pytest.mark.parametrize(
    "attr",
    [
        "BaseStruct",
        "CamelizedBaseStruct",
        "FrozenBaseStruct",
        "FrozenCamelizedStruct",
        "Struct",
        "VertebraError",
        "MissingDependencyError",
        "ImproperConfigurationError",
        "IntegrityError",
        "PreconditionError",
        "UnsupportedBackendError",
        "Empty",
        "EmptyType",
        "UNSET",
        "OptionalDependency",
        "module_available",
        "reset_dependency_cache",
    ],
)
def test_public_typing_facade_exports_structs_exceptions_and_sentinels(attr: str) -> None:
    """Verify vertebra.typing exports the full public typing, struct, sentinel, and exception surface."""
    assert hasattr(vertebra_typing, attr), f"Missing {attr} on vertebra.typing"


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
    """Verify import_optional resolves directly via sys.modules and _module_cache is removed."""
    reset_dependency_cache()
    try:
        assert not hasattr(vertebra_typing, "_module_cache")
        assert not hasattr(internal_typing, "_module_cache")
        assert not hasattr(module_loader, "_module_cache")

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


def test_pyproject_typing_and_coverage_policy() -> None:
    """Verify pyright pin, strict mypy overrides, and explicit coverage omissions in pyproject.toml."""
    repo_root = pathlib.Path(__file__).resolve().parents[5]
    pyproject = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))

    lint_deps = pyproject["dependency-groups"]["lint"]
    assert any(dep.startswith("pyright==") for dep in lint_deps)

    pyright_cfg = pyproject["tool"]["pyright"]
    assert pyright_cfg["pythonVersion"] == "3.12"
    assert pyright_cfg["include"] == ["src/py/vertebra"]
    assert pyright_cfg["exclude"] == ["**/__pycache__", "src/py/vertebra/server/_js/bundle"]
    assert pyright_cfg["typeCheckingMode"] == "standard"
    assert pyright_cfg["reportMissingImports"] == "error"
    assert pyright_cfg["reportMissingTypeStubs"] == "none"
    assert pyright_cfg["reportUnusedImport"] == "error"
    assert pyright_cfg["reportUnusedVariable"] == "warning"

    overrides = pyproject["tool"]["mypy"]["overrides"]
    assert not any(override.get("disallow_subclassing_any") is False for override in overrides)
    override_modules = {mod for override in overrides for mod in override.get("module", [])}
    assert "google.cloud.*" not in override_modules
    assert "dogpile" not in override_modules
    assert "dogpile.*" not in override_modules
    assert "google.cloud.sqlalchemy_spanner" in override_modules
    assert "google.cloud.sqlalchemy_spanner.*" in override_modules

    coverage_cfg = pyproject["tool"]["coverage"]
    assert "ignore_errors" not in coverage_cfg["report"]
    expected_omit = ["src/py/vertebra/server/_js/**", "src/py/tests/**"]
    assert coverage_cfg["run"]["source"] == ["src/py/vertebra"]
    assert coverage_cfg["run"]["omit"] == expected_omit
    assert coverage_cfg["report"]["omit"] == expected_omit
