"""Tests for the Vertebra CLI banner."""

from __future__ import annotations

import io
from typing import TYPE_CHECKING, Any

import pytest

from vertebra import Vertebra
from vertebra.cli import banner, theme
from vertebra.cli._launch import ServerLaunchEnv, load_logging_pyproject_config
from vertebra.cli.banner.logos import LOGO_COMPACT, LOGO_FULL, get_logo
from vertebra.cli.banner.renderer import (
    StartupSummary,
    inspect_app_summary,
    render_banner,
    render_shutdown,
    render_startup_summary,
)
from vertebra.cli.theme import Console

if TYPE_CHECKING:
    from pathlib import Path

_LOGGING_ENV_KEYS = (
    "VERTEBRA_LOG_LEVEL",
    "VERTEBRA_LOG_FORMAT",
    "VERTEBRA_ACCESS_LOG",
    "VERTEBRA_ACCESS_LOG_FORMAT",
)

_SUMMARY = StartupSummary(
    app_path="demo:app",
    url="https://127.0.0.1:8443",
    topology="shm",
    workers=4,
    threads=2,
    interface="native",
    loop="uvloop",
    route_count=12,
    plugins=("OpenAPIPlugin",),
)

_SUMMARY_FRAGMENTS = (
    "demo:app",
    "https://127.0.0.1:8443",
    "shm",
    "4 workers",
    "2 threads",
    "native",
    "uvloop",
    "12 routes",
    "OpenAPIPlugin",
)


class _DemoPlugin:
    """Marker plugin used to verify plugin class name extraction."""


class _HandlerOnlyApp:
    """App double exposing only ``_handlers`` and a plain plugin list."""

    def __init__(self) -> None:
        self._handlers = {1: object(), 2: object()}
        self.plugins = [_DemoPlugin()]


def _make_tty_console() -> tuple[Console, io.StringIO]:
    """Create a TTY-enabled ``Console`` backed by ``StringIO``."""
    buf = io.StringIO()
    return Console(file=buf, force_terminal=True), buf


def _make_pipe_console() -> tuple[Console, io.StringIO]:
    """Create a non-TTY ``Console`` backed by ``StringIO``."""
    buf = io.StringIO()
    return Console(file=buf, force_terminal=False), buf


def test_full_logo_is_two_lines() -> None:
    """Verify the full logo spans two lines."""
    assert len(LOGO_FULL.splitlines()) == 2


def test_compact_logo_is_single_line() -> None:
    """Verify the compact logo is a single line."""
    assert "\n" not in LOGO_COMPACT
    assert LOGO_COMPACT == "▜▄▛"


@pytest.mark.parametrize(
    ("width", "expected"),
    [
        (120, LOGO_FULL),
        (80, LOGO_FULL),
        (79, LOGO_COMPACT),
        (60, LOGO_COMPACT),
    ],
)
def test_get_logo_by_width(width: int, expected: str) -> None:
    """Verify ``get_logo()`` selects full vs compact logo at the 80-column threshold."""
    assert get_logo(width) == expected


def test_banner_includes_version() -> None:
    """Verify ``render_banner()`` includes the version string."""
    vc, buf = _make_tty_console()
    render_banner(vc=vc)
    output = buf.getvalue()
    assert "v" in output


def test_banner_includes_mode() -> None:
    """Verify ``render_banner()`` includes the operating mode."""
    vc, buf = _make_tty_console()
    render_banner(mode="dev", vc=vc)
    output = buf.getvalue()
    assert "dev" in output


def test_banner_includes_host_port() -> None:
    """Verify ``render_banner()`` includes the bound host and port."""
    vc, buf = _make_tty_console()
    render_banner(host="0.0.0.0", port=3000, vc=vc)
    output = buf.getvalue()
    assert "0.0.0.0:3000" in output


def test_banner_includes_python_version() -> None:
    """Verify ``render_banner()`` includes the Python runtime version."""
    vc, buf = _make_tty_console()
    render_banner(vc=vc)
    output = buf.getvalue()
    assert "Python" in output


def test_banner_skips_non_tty() -> None:
    """Verify ``render_banner()`` produces no output in non-TTY mode."""
    vc, buf = _make_pipe_console()
    render_banner(vc=vc)
    output = buf.getvalue()
    assert output == ""


def test_banner_shows_worker_count() -> None:
    """Verify ``render_banner()`` pluralizes worker count when greater than 1."""
    vc, buf = _make_tty_console()
    render_banner(workers=4, vc=vc)
    output = buf.getvalue()
    assert "4 workers" in output


def test_banner_singular_worker() -> None:
    """Verify ``render_banner()`` uses singular worker label when count is 1."""
    vc, buf = _make_tty_console()
    render_banner(workers=1, vc=vc)
    output = buf.getvalue()
    assert "1 worker" in output
    assert "1 workers" not in output


def test_shutdown_includes_message() -> None:
    """Verify ``render_shutdown()`` prints shutdown progress and completion."""
    vc, buf = _make_tty_console()
    render_shutdown(vc=vc)
    output = buf.getvalue()
    assert "shutting down" in output
    assert "✓" in output
    assert "shutdown complete" in output


def test_shutdown_skips_non_tty() -> None:
    """Verify ``render_shutdown()`` produces no output in non-TTY mode."""
    vc, buf = _make_pipe_console()
    render_shutdown(vc=vc)
    output = buf.getvalue()
    assert output == ""


def test_shutdown_renders_plugin_blocks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``render_shutdown()`` renders registered shutdown blocks."""
    monkeypatch.setattr(theme, "_SHUTDOWN_BLOCKS", [("test-db", lambda: "connections closed")])
    vc, buf = _make_tty_console()
    render_shutdown(vc=vc)
    output = buf.getvalue()
    assert "test-db" in output
    assert "connections closed" in output


@pytest.mark.parametrize(
    ("fields", "base", "expected"),
    [
        pytest.param(
            {},
            {},
            {"VERTEBRA_LOG_LEVEL": "info", "VERTEBRA_LOG_FORMAT": "auto"},
            id="defaults",
        ),
        pytest.param(
            {"log_level": None, "log_format": None, "access_log": None},
            {"VERTEBRA_LOG_LEVEL": "debug", "VERTEBRA_LOG_FORMAT": "json", "VERTEBRA_ACCESS_LOG": "0"},
            {"VERTEBRA_LOG_LEVEL": "debug", "VERTEBRA_LOG_FORMAT": "json", "VERTEBRA_ACCESS_LOG": "0"},
            id="inherited-env-preserved",
        ),
        pytest.param(
            {"log_level": "warning", "log_format": "json", "access_log": False, "access_log_format": "combined"},
            {
                "VERTEBRA_LOG_LEVEL": "debug",
                "VERTEBRA_LOG_FORMAT": "plain",
                "VERTEBRA_ACCESS_LOG": "1",
                "VERTEBRA_ACCESS_LOG_FORMAT": "common",
            },
            {
                "VERTEBRA_LOG_LEVEL": "warning",
                "VERTEBRA_LOG_FORMAT": "json",
                "VERTEBRA_ACCESS_LOG": "0",
                "VERTEBRA_ACCESS_LOG_FORMAT": "combined",
            },
            id="explicit-fields-override",
        ),
        pytest.param(
            {"log_level": " DEBUG ", "log_format": " JSON ", "access_log": True, "access_log_format": "  "},
            {},
            {"VERTEBRA_LOG_LEVEL": "debug", "VERTEBRA_LOG_FORMAT": "json", "VERTEBRA_ACCESS_LOG": "1"},
            id="normalized-and-blank-access-format-omitted",
        ),
    ],
)
def test_launch_env_logging_vars(fields: dict[str, Any], base: dict[str, str], expected: dict[str, str]) -> None:
    """Verify ``ServerLaunchEnv.to_environ()`` resolves logging variables and preserves omitted overrides."""
    env = ServerLaunchEnv(app_path="m:app", host="127.0.0.1", port=8000, **fields).to_environ(base)
    assert {key: env[key] for key in _LOGGING_ENV_KEYS if key in env} == expected


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        pytest.param(None, {}, id="missing-pyproject"),
        pytest.param('[project]\nname = "demo"\n', {}, id="no-logging-section"),
        pytest.param('[tool.vertebra.logging]\nlevel = " DEBUG "\n', {"level": "debug"}, id="level-only"),
        pytest.param(
            '[tool.vtb.logging]\nformat = "JSON"\njson_format = false\n',
            {"log_format": "json"},
            id="vtb-fallback-format-wins",
        ),
        pytest.param("[tool.vertebra.logging]\njson_format = true\n", {"log_format": "json"}, id="json-format-true"),
        pytest.param("[tool.vertebra.logging]\njson_format = false\n", {"log_format": "plain"}, id="json-format-false"),
        pytest.param(
            '[tool.vertebra.logging]\nformat = ""\njson_format = true\n',
            {"log_format": "json"},
            id="empty-format-falls-back",
        ),
        pytest.param(
            '[tool.vertebra.logging]\naccess_log_enabled = false\naccess_log_format = " combined "\n',
            {"access_log_enabled": False, "access_log_format": "combined"},
            id="access-log-keys",
        ),
        pytest.param('[tool.vertebra.logging]\nlevel = ""\naccess_log_format = ""\n', {}, id="empty-strings-omitted"),
    ],
)
def test_load_logging_pyproject_config(tmp_path: Path, body: str | None, expected: dict[str, Any]) -> None:
    """Verify ``load_logging_pyproject_config()`` returns only explicitly declared keys."""
    if body is not None:
        (tmp_path / "pyproject.toml").write_text(body, encoding="utf-8")
    assert load_logging_pyproject_config(tmp_path) == expected


def test_inspect_app_summary_none() -> None:
    """Verify ``inspect_app_summary()`` returns an empty result without an app."""
    assert inspect_app_summary(None) == (None, ())


def test_inspect_app_summary_live_app() -> None:
    """Verify ``inspect_app_summary()`` reads route count and plugin names from a ``Vertebra`` app."""
    app = Vertebra(plugins=[_DemoPlugin()])
    route_count, plugins = inspect_app_summary(app)
    assert route_count == len(app.routes)
    assert "_DemoPlugin" in plugins


def test_inspect_app_summary_handler_fallback() -> None:
    """Verify ``inspect_app_summary()`` falls back to ``_handlers`` and accepts a plain plugin list."""
    assert inspect_app_summary(_HandlerOnlyApp()) == (2, ("_DemoPlugin",))


@pytest.mark.parametrize("fragment", _SUMMARY_FRAGMENTS)
def test_banner_tty_with_summary(fragment: str) -> None:
    """Verify ``render_banner()`` shows full runtime metadata on a TTY."""
    vc, buf = _make_tty_console()
    render_banner(vc=vc, summary=_SUMMARY)
    output = buf.getvalue()
    assert fragment in output
    assert "Python" in output


@pytest.mark.parametrize("fragment", _SUMMARY_FRAGMENTS)
def test_banner_non_tty_with_summary_is_compact(fragment: str) -> None:
    """Verify ``render_banner()`` emits a plain summary without the block logo when piped."""
    vc, buf = _make_pipe_console()
    render_banner(vc=vc, summary=_SUMMARY)
    output = buf.getvalue()
    assert fragment in output
    assert not any(char in output for char in LOGO_FULL if not char.isspace())
    assert "\x1b" not in output
    assert "Python" not in output


@pytest.mark.parametrize("tty", [True, False])
def test_startup_summary_omits_unknown_routes_and_plugins(tty: bool) -> None:
    """Verify ``render_startup_summary()`` omits optional route and plugin details when unknown."""
    vc, buf = _make_tty_console() if tty else _make_pipe_console()
    render_startup_summary(StartupSummary(app_path="demo:app", url="http://127.0.0.1:8000"), vc=vc)
    output = buf.getvalue()
    expected = ("demo:app", "http://127.0.0.1:8000", "serve", "embedded", "1 worker", "1 thread", "auto")
    assert [fragment for fragment in expected if fragment not in output] == []
    assert "routes" not in output
    assert "plugins" not in output


@pytest.mark.parametrize("log_level", ["warning", "error", "warn", "critical", " WARNING "])
@pytest.mark.parametrize("tty", [True, False])
@pytest.mark.parametrize("summary", [None, _SUMMARY])
def test_banner_suppressed_by_log_level(log_level: str, tty: bool, summary: StartupSummary | None) -> None:
    """Verify ``render_banner()`` stays silent for warning and error log levels."""
    vc, buf = _make_tty_console() if tty else _make_pipe_console()
    render_banner(vc=vc, summary=summary, log_level=log_level)
    assert buf.getvalue() == ""


def test_banner_package_exports() -> None:
    """Verify the banner package re-exports the startup summary seam."""
    assert set(banner.__all__) == {
        "StartupSummary",
        "inspect_app_summary",
        "render_banner",
        "render_shutdown",
        "render_startup_summary",
    }
    assert banner.StartupSummary is StartupSummary
    assert banner.render_startup_summary is render_startup_summary
