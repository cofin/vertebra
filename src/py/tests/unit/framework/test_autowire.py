"""Unit tests for AutowirePlugin controller and service discovery."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path

import pytest

from vertebra.framework._app import Vertebra
from vertebra.framework.autowire import AutowireConfig, AutowireLoader, AutowirePlugin
from vertebra.framework.di import Provider


@pytest.mark.anyio
async def test_autowire_plugin_discovers_controllers_and_services(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AutowirePlugin scans domain packages, mounts controllers, and registers snake_case services."""
    pkg_name = f"aw_domain_{uuid.uuid4().hex[:8]}"
    pkg_dir = tmp_path / pkg_name
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("", encoding="utf-8")
    (pkg_dir / "items.py").write_text(
        "\n".join(
            [
                "from vertebra.framework._router import Controller, get",
                "",
                "class SampleService:",
                "    def label(self) -> str:",
                "        return 'sample-ok'",
                "",
                "class SampleController(Controller):",
                "    path = '/sample'",
                "",
                "    @get('/items')",
                "    def list_items(self) -> list[str]:",
                "        return ['a', 'b']",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        plugin = AutowirePlugin(AutowireConfig(domain_packages=(pkg_name,)))
        app = Vertebra(plugins=[plugin])

        assert plugin in app.plugins.init
        assert app.plugins.get(AutowirePlugin) is plugin
        assert app.state["autowire_loader"] is plugin.loader
        assert isinstance(app.state["autowire_loader"], AutowireLoader)
        assert "/sample/items" in [route.path for route in app.routes]
        assert len(plugin.loader.services) == 1
        sample_service_cls = plugin.loader.services[0]
        assert sample_service_cls in app.dependencies
        assert app.dependencies[sample_service_cls].scope == "app"
        assert app.dependency_context is not None

        resolved_service = await app.dependency_context.solve(sample_service_cls)
        assert resolved_service.label() == "sample-ok"

        custom_sentinel = object()
        preserved_app = Vertebra(
            dependencies={sample_service_cls: Provider.value(custom_sentinel, key=sample_service_cls, scope="app")},
            plugins=[AutowirePlugin(AutowireConfig(domain_packages=(pkg_name,)))],
        )
        assert preserved_app.dependency_context is not None
        assert await preserved_app.dependency_context.solve(sample_service_cls) is custom_sentinel
    finally:
        for mod_name in [name for name in sys.modules if name == pkg_name or name.startswith(f"{pkg_name}.")]:
            sys.modules.pop(mod_name, None)


@pytest.mark.parametrize("state_key", ["autowire_loader", "custom_loader"])
def test_autowire_plugin_empty_domain_packages(state_key: str) -> None:
    """Verify AutowirePlugin with empty domain_packages initializes cleanly with zero discoveries."""
    plugin = AutowirePlugin(AutowireConfig(domain_packages=()), state_key=state_key)
    app = Vertebra(plugins=[plugin])

    assert plugin.config.domain_packages == ()
    assert plugin.loader.controllers == ()
    assert plugin.loader.services == ()
    assert app.state[state_key] is plugin.loader
    assert plugin in app.plugins.init
    assert app.plugins.get(AutowirePlugin) is plugin
