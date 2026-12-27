import subprocess
import sys
from typing import Any

import pytest

import vertebra
import vertebra.framework
import vertebra.typing
import vertebra.utils.concurrency
import vertebra.utils.uuids
from vertebra.typing import MissingDependencyError, reset_dependency_cache
from vertebra.utils.module_loader import ensure_numpy, ensure_pandas


def test_framework_lazy_import_does_not_load_submodules() -> None:
    """Verify importing vertebra.framework does not eagerly import submodules or heavy extensions."""
    code = (
        "import sys, time\n"
        "t0 = time.perf_counter()\n"
        "import vertebra.framework\n"
        "duration = time.perf_counter() - t0\n"
        "forbidden = ['vertebra.framework.frontend.inertia', 'vertebra.framework.frontend.ssr', "
        "'vertebra.framework.realtime.live', 'vertebra.extensions.litestar']\n"
        "loaded = [m for m in forbidden if m in sys.modules]\n"
        "assert not loaded, f'Eagerly loaded: {loaded}'\n"
        "assert 'mcp' not in vertebra.framework.__all__, 'mcp in __all__'\n"
        "assert 'a2a' not in vertebra.framework.__all__, 'a2a in __all__'\n"
        "assert duration < 0.20, f'Import took too long: {duration}s'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, f"Subprocess failed:\n{res.stderr}\n{res.stdout}"


def test_lazy_exports_cache_and_dir() -> None:
    """Verify attribute access caches lazy exports into module __dict__."""
    app_cls = vertebra.framework.Vertebra
    assert "Vertebra" in vertebra.framework.__dict__
    assert vertebra.framework.__dict__["Vertebra"] is app_cls

    struct_cls = vertebra.typing.Struct
    assert "Struct" in vertebra.typing.__dict__
    assert vertebra.typing.__dict__["Struct"] is struct_cls


def test_framework_channels_and_stores_do_not_import_litestar_extension() -> None:
    """Verify framework.channels and framework.stores do not depend on vertebra.extensions.litestar."""
    code = (
        "import sys\n"
        "import vertebra.framework.realtime.channels\n"
        "import vertebra.framework.stores\n"
        "assert 'vertebra.extensions.litestar' not in sys.modules, "
        "'litestar extension imported by framework channels/stores'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, f"Subprocess failed:\n{res.stderr}\n{res.stdout}"


@pytest.mark.parametrize(
    ("module_name", "expected_dist", "loader_fn"),
    [
        ("numpy", "numpy", ensure_numpy),
        ("pandas", "pandas", ensure_pandas),
    ],
)
def test_optional_array_loaders_surface_install_hints(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
    expected_dist: str,
    loader_fn: Any,
) -> None:
    """ensure_numpy and ensure_pandas name the third-party package the app installs."""
    monkeypatch.setitem(sys.modules, module_name, None)
    reset_dependency_cache(module_name)
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            loader_fn()
        assert exc_info.value.install_package == expected_dist
        assert expected_dist in exc_info.value.hint
    finally:
        reset_dependency_cache(module_name)


@pytest.mark.parametrize(
    ("attr_name", "module_name", "expected_dist"),
    [
        ("BaseModel", "pydantic", "pydantic"),
        ("ndarray", "numpy", "numpy"),
        ("Table", "pyarrow", "pyarrow"),
    ],
)
def test_typing_lazy_attributes_raise_with_install_hints(
    monkeypatch: pytest.MonkeyPatch,
    attr_name: str,
    module_name: str,
    expected_dist: str,
) -> None:
    """Lazy attributes on vertebra.typing raise MissingDependencyError naming what to install."""
    monkeypatch.delitem(vertebra.typing.__dict__, attr_name, raising=False)
    monkeypatch.setitem(sys.modules, module_name, None)
    reset_dependency_cache(module_name)
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            getattr(vertebra.typing, attr_name)
        assert exc_info.value.install_package == expected_dist
        assert expected_dist in exc_info.value.hint
    finally:
        reset_dependency_cache(module_name)


def test_root_lazy_exports_resolve_all_and_surface_server_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify every symbol in vertebra.__all__ resolves, unknown names raise AttributeError, and slim-wheel hints work."""
    for name in vertebra.__all__:
        resolved = getattr(vertebra, name)
        assert resolved is not None

    missing_attr = "nonexistent_vertebra_symbol"
    with pytest.raises(AttributeError, match=f"has no attribute {missing_attr!r}"):
        getattr(vertebra, missing_attr)

    monkeypatch.delitem(vertebra.__dict__, "Vertebra", raising=False)

    def _raise_missing(module_name: str) -> Any:
        raise ModuleNotFoundError("No module named 'vertebra.framework'", name=module_name)

    monkeypatch.setattr("vertebra.utils.module_loader.import_module", _raise_missing)
    server_symbol = "Vertebra"
    with pytest.raises(ModuleNotFoundError, match="vertebra-server"):
        getattr(vertebra, server_symbol)


@pytest.mark.parametrize(
    ("import_stmt", "forbidden_modules"),
    [
        ("import vertebra.utils.module_loader", ("ast", "inspect", "pathlib")),
        (
            "import vertebra.utils.concurrency",
            (
                "vertebra.utils.concurrency._loops",
                "vertebra.utils.concurrency._pool",
                "vertebra.utils.concurrency._portal",
                "vertebra.utils.concurrency._tasks",
            ),
        ),
        (
            "import vertebra.storage",
            (
                "vertebra.storage._async",
                "vertebra.storage._sync",
                "vertebra.storage.arrow",
                "vertebra.storage.config",
            ),
        ),
    ],
    ids=["module-loader", "utils-concurrency", "storage"],
)
def test_utils_imports_remain_lazy(import_stmt: str, forbidden_modules: tuple[str, ...]) -> None:
    """Verify module_loader and utils.concurrency defer heavy modules until first use."""
    code = (
        "import sys\n"
        f"{import_stmt}\n"
        f"forbidden = {forbidden_modules!r}\n"
        "loaded = [m for m in forbidden if m in sys.modules]\n"
        "assert not loaded, f'Eagerly loaded: {loaded}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, f"Subprocess failed:\n{res.stderr}\n{res.stdout}"


def test_concurrency_lazy_exports_resolve_and_cache() -> None:
    """Verify every exported concurrency symbol resolves and caches in module __dict__."""
    for name in vertebra.utils.concurrency.__all__:
        resolved = getattr(vertebra.utils.concurrency, name)
        assert name in vertebra.utils.concurrency.__dict__
        assert vertebra.utils.concurrency.__dict__[name] is resolved
