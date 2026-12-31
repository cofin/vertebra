"""Scoped cross-origin isolation configuration through native application entry points."""

import re
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from vertebra import Vertebra
from vertebra.cli.plugin_registry import enter_app_server_lifespan
from vertebra.framework._welcome import WelcomePageRenderer
from vertebra.framework.config import CrossOriginIsolationPolicy
from vertebra.utils.serializers import decode_json, encode_json


def test_application_normalizes_the_isolation_policy() -> None:
    """Accept the mode shorthand and validate explicit frontend and worker scopes."""
    assert Vertebra().cross_origin_isolation.mode == "off"
    assert Vertebra(cross_origin_isolation="credentialless").cross_origin_isolation.mode == "credentialless"
    policy = CrossOriginIsolationPolicy(
        mode="require-corp",
        frontend_prefix="/frontend/",
        worker_paths=("/frontend/worker.js",),
        shared_asset_prefixes=("/frontend/shared/",),
    )
    assert Vertebra(cross_origin_isolation=policy).cross_origin_isolation == policy
    assert policy.frontend_prefix == "/frontend"
    assert policy.shared_asset_prefixes == ("/frontend/shared",)


@pytest.mark.parametrize(
    "settings",
    [
        {"mode": "unknown"},
        {"frontend_prefix": "relative"},
        {"frontend_prefix": "/web/../api"},
        {"frontend_prefix": "/web%2Fhidden"},
        {"frontend_prefix": "/web?query=true"},
        {"frontend_prefix": "/web", "worker_paths": ("/outside/worker.js",)},
        {"frontend_prefix": "/web", "shared_asset_prefixes": ("/web",)},
        {"frontend_prefix": "/web", "shared_asset_prefixes": ("/outside",)},
    ],
)
def test_application_rejects_invalid_isolation_scopes(settings: dict[str, Any]) -> None:
    """Reject unsupported modes, ambiguous paths, and out-of-scope configuration."""
    with pytest.raises(ValueError):
        CrossOriginIsolationPolicy(**settings)


def test_app_lifespan_preserves_existing_offload_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Add exactly one isolation policy to the supervisor's existing offload contract."""
    inherited = {"discovery": {"/.well-known/old": "{}"}}
    monkeypatch.setenv("VERTEBRA_OFFLOAD_CONFIG", encode_json(inherited))
    with enter_app_server_lifespan(Vertebra()) as default:
        assert default is not None and decode_json(default) == inherited
    app = Vertebra(cross_origin_isolation=CrossOriginIsolationPolicy(mode="require-corp", frontend_prefix="/frontend"))
    with enter_app_server_lifespan(app) as opted_in:
        assert opted_in is not None
        assert decode_json(opted_in) == {
            **inherited,
            "cross_origin_isolation": {
                "mode": "require-corp",
                "frontend_prefix": "/frontend",
                "worker_paths": [],
                "shared_asset_prefixes": [],
            },
        }


def test_run_passes_frontend_directory_and_policy_to_native_supervisor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Launch production with a Vertebra policy using the normal CLI environment contract."""
    from vertebra.cli import run as run_module

    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    static_dir = tmp_path / "dist"
    static_dir.mkdir()
    (tmp_path / "scoped_frontend.py").write_text(
        "from vertebra import Vertebra\n"
        "from vertebra.framework.config import CrossOriginIsolationPolicy\n"
        "app = Vertebra(cross_origin_isolation=CrossOriginIsolationPolicy("
        "mode='require-corp', frontend_prefix='/site', worker_paths=('/site/worker.js',)))\n"
    )
    captured: dict[str, str] = {}

    def supervisor(*, env: dict[str, str], **_kwargs: Any) -> int:
        captured.update(env)
        return 0

    monkeypatch.setattr(run_module, "build_server_command", lambda: ["vertebra-server"])
    monkeypatch.setattr(run_module, "run_supervisor", supervisor)
    result = CliRunner().invoke(run_module.run, ["scoped_frontend:app", "--no-banner"])
    assert result.exit_code == 0, result.exception
    assert captured["VERTEBRA_STATIC_DIR"] == str(static_dir)
    plan = decode_json(captured["VERTEBRA_OFFLOAD_CONFIG"])
    assert plan["cross_origin_isolation"]["frontend_prefix"] == "/site"
    assert plan["cross_origin_isolation"]["worker_paths"] == ["/site/worker.js"]


def test_welcome_page_quickstart_renders_vertebra_import() -> None:
    """Confirm WelcomePageRenderer renders the Vertebra quickstart and omits App."""
    rendered = WelcomePageRenderer.render_html(Vertebra(debug=True))
    plain_text = re.sub(r"<[^>]+>", "", rendered)
    assert "from vertebra import Vertebra" in plain_text
    assert "app = Vertebra()" in plain_text
    assert "from vertebra import App" not in plain_text
    assert "from vertebra import App" not in rendered
