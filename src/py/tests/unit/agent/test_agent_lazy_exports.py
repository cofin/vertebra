"""Tests for PEP 562 lazy export resolution across agent packages."""

from __future__ import annotations

import importlib
import os
import subprocess
import sys
import types
from pathlib import Path
from typing import Any

import pytest

import vertebra.agent
import vertebra.agent.mcp
import vertebra.agent.providers
from vertebra.agent._lazy import agent_lazy_exports
from vertebra.typing import MissingDependencyError

_AGENT_PACKAGES: tuple[types.ModuleType, ...] = (
    vertebra.agent,
    vertebra.agent.mcp,
    vertebra.agent.providers,
)


@pytest.mark.parametrize(
    "package",
    _AGENT_PACKAGES,
    ids=["vertebra.agent", "vertebra.agent.mcp", "vertebra.agent.providers"],
)
def test_all_exports_resolve_and_cache(package: types.ModuleType) -> None:
    """Every symbol in ``__all__`` resolves without error and caches in module globals."""
    exports = getattr(package, "__all__", ())
    assert len(exports) > 0
    for name in exports:
        value = getattr(package, name)
        assert value is not None
        assert package.__dict__[name] is value


@pytest.mark.parametrize(
    ("attr_name", "expected_module_name"),
    [
        ("tools", "vertebra.agent.tools"),
        ("a2a", "vertebra.agent.a2a"),
        ("bridges", "vertebra.agent.bridges"),
        ("mcp", "vertebra.agent.mcp"),
        ("ui", "vertebra.agent.ui"),
        ("live", "vertebra.agent.live"),
    ],
)
def test_agent_submodule_attributes_return_modules(attr_name: str, expected_module_name: str) -> None:
    """Submodule exports on ``vertebra.agent`` resolve directly to module objects."""
    submodule = getattr(vertebra.agent, attr_name)
    assert isinstance(submodule, types.ModuleType)
    assert submodule.__name__ == expected_module_name


@pytest.mark.parametrize(
    "package",
    _AGENT_PACKAGES,
    ids=["vertebra.agent", "vertebra.agent.mcp", "vertebra.agent.providers"],
)
def test_unknown_attribute_raises_attribute_error(package: types.ModuleType) -> None:
    """Unknown attribute lookups raise ``AttributeError`` rather than ``MissingDependencyError``."""
    with pytest.raises(AttributeError, match="missing"):
        _ = package.missing


@pytest.mark.parametrize(
    "package",
    _AGENT_PACKAGES,
    ids=["vertebra.agent", "vertebra.agent.mcp", "vertebra.agent.providers"],
)
def test_dir_includes_all_exports(package: types.ModuleType) -> None:
    """``dir()`` includes every public name declared in ``__all__``."""
    mod_dir = set(dir(package))
    for name in getattr(package, "__all__", ()):
        assert name in mod_dir, f"{name!r} missing from dir({package.__name__})"


@pytest.mark.parametrize(
    ("package", "attr_name", "submodule_name"),
    [
        (vertebra.agent, "a2a", "vertebra.agent.a2a"),
        (vertebra.agent, "tools", "vertebra.agent.tools"),
        (vertebra.agent.mcp, "MRTRManager", "vertebra.agent.mcp.mrtr"),
        (vertebra.agent.providers, "BedrockProvider", "vertebra.agent.providers.bedrock"),
    ],
    ids=["agent.a2a", "agent.tools", "mcp.MRTRManager", "providers.BedrockProvider"],
)
def test_missing_optional_submodule_raises_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
    package: types.ModuleType,
    attr_name: str,
    submodule_name: str,
) -> None:
    """A failed submodule import raises ``MissingDependencyError`` catchable as ``ImportError``."""
    monkeypatch.delitem(package.__dict__, attr_name, raising=False)
    monkeypatch.setitem(sys.modules, submodule_name, None)

    with pytest.raises(MissingDependencyError) as exc_info:
        getattr(package, attr_name)

    err = exc_info.value
    assert err.package == submodule_name
    assert submodule_name in str(err)
    assert isinstance(err, ImportError)
    assert isinstance(err.__cause__, ImportError)

    caught_as_import_error: ImportError | None = None
    try:
        getattr(package, attr_name)
    except ImportError as exc:
        caught_as_import_error = exc

    assert isinstance(caught_as_import_error, MissingDependencyError)
    assert caught_as_import_error.package == submodule_name


def test_agent_lazy_exports_preserves_existing_missing_dependency_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An existing ``MissingDependencyError`` raised inside a submodule propagates unchanged."""
    original_error = MissingDependencyError("custom-sdk", extra="agent")

    def fake_import_module(name: str, package: str | None = None) -> Any:
        _ = name, package
        raise original_error

    monkeypatch.setattr(importlib, "import_module", fake_import_module)
    getattr_fn, _dir_fn = agent_lazy_exports(
        "vertebra.agent._synthetic_test",
        ("CustomExport",),
        {"CustomExport": ("vertebra.agent._synthetic_missing", "CustomExport")},
    )

    with pytest.raises(MissingDependencyError) as exc_info:
        getattr_fn("CustomExport")

    assert exc_info.value is original_error
    assert exc_info.value.package == "custom-sdk"
    assert exc_info.value.install_package == "vertebra-core[agent]"


def test_agent_import_keeps_ui_and_live_subpackages_strictly_lazy() -> None:
    """Importing vertebra.agent and instantiating default AgentPlugin never loads ui or live."""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[3])
    code = (
        "import sys\n"
        "import vertebra.agent\n"
        "assert 'vertebra.agent.ui' not in sys.modules\n"
        "assert 'vertebra.agent.live' not in sys.modules\n"
        "from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig\n"
        "AgentPlugin(AgentPluginConfig(live=None))\n"
        "assert 'vertebra.agent.ui' not in sys.modules\n"
        "assert 'vertebra.agent.live' not in sys.modules\n"
        "assert vertebra.agent.Surface.__name__ == 'Surface'\n"
        "assert vertebra.agent.GeminiLiveBridge.__name__ == 'GeminiLiveBridge'\n"
        "assert 'vertebra.agent.ui' in sys.modules\n"
        "assert 'vertebra.agent.live' in sys.modules\n"
    )
    subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
