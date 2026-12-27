"""Unit tests for the Litestar CLI ``run`` command environment handling."""

import contextlib
import os
from collections.abc import Generator
from typing import Any, cast

import click
import pytest
from click.testing import CliRunner

import vertebra.cli.litestar as litestar_cli_mod
from vertebra.cli.litestar import build_litestar_run_command


class _ReadOnlyApp:
    """Minimal app stub exposing read-only ``debug`` and ``pdb_on_exception`` properties."""

    @property
    def debug(self) -> bool:
        """Always report debug mode disabled and forbid assignment."""
        return False

    @property
    def pdb_on_exception(self) -> bool:
        """Always report PDB mode disabled and forbid assignment."""
        return False


class _DummyPlugin:
    """Minimal plugin stub exposing ``_finalized_app``."""

    def __init__(self, app: Any) -> None:
        self._finalized_app = app


class _DummyEnv:
    """Minimal Litestar CLI environment stub."""

    def __init__(
        self,
        app: Any,
        *,
        app_path: str = "demo:app",
        debug: bool = False,
        pdb: bool = False,
    ) -> None:
        self.app = app
        self.app_path = app_path
        self.debug = debug
        self.pdb = pdb


@contextlib.contextmanager
def _noop_lifespan(*_args: Any, **_kwargs: Any) -> Generator[None]:
    """No-op lifespan context manager for CLI unit tests."""
    yield


@pytest.mark.parametrize(
    ("cli_flags", "env_debug", "env_pdb", "expected_during_factory", "expected_in_supervisor"),
    [
        (["--debug"], False, False, ("1", None), ("1", None)),
        (["--pdb"], False, False, (None, "1"), (None, "1")),
        (["--debug", "--pdb"], False, False, ("1", "1"), ("1", "1")),
        ([], True, False, (None, None), ("1", None)),
        ([], False, True, (None, None), (None, "1")),
        ([], True, True, (None, None), ("1", "1")),
    ],
    ids=[
        "flag-debug",
        "flag-pdb",
        "flag-both",
        "env-debug",
        "env-pdb",
        "env-both",
    ],
)
def test_litestar_run_sets_debug_and_pdb_env_without_mutating_app_and_restores_env(
    monkeypatch: pytest.MonkeyPatch,
    cli_flags: list[str],
    env_debug: bool,
    env_pdb: bool,
    expected_during_factory: tuple[str | None, str | None],
    expected_in_supervisor: tuple[str | None, str | None],
) -> None:
    """Flags set env before ``raw_env()`` runs, app properties stay untouched, and env restores on exit."""
    for key in ("LITESTAR_DEBUG", "LITESTAR_PDB", "LITESTAR_PORT", "LITESTAR_HOST", "LITESTAR_APP", "VERTEBRA_APP"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("LITESTAR_PORT", "9999")
    monkeypatch.setenv("LITESTAR_HOST", "0.0.0.0")
    monkeypatch.setenv("LITESTAR_APP", "initial:app")
    monkeypatch.setenv("VERTEBRA_APP", "initial_vtb:app")

    app = _ReadOnlyApp()
    observed_during_factory: list[tuple[str | None, str | None]] = []
    observed_during_supervisor: list[tuple[str | None, str | None]] = []

    def _raw_env_factory() -> _DummyEnv:
        observed_during_factory.append((os.environ.get("LITESTAR_DEBUG"), os.environ.get("LITESTAR_PDB")))
        return _DummyEnv(app, app_path="factory:app", debug=env_debug, pdb=env_pdb)

    def _fake_supervisor(**_kwargs: Any) -> int:
        observed_during_supervisor.append((os.environ.get("LITESTAR_DEBUG"), os.environ.get("LITESTAR_PDB")))
        assert os.environ.get("LITESTAR_PORT") == "8123"
        assert os.environ.get("LITESTAR_HOST") == "127.0.0.2"
        assert os.environ.get("LITESTAR_APP") == "factory:app"
        assert os.environ.get("VERTEBRA_APP") == "factory:app"
        return 0

    monkeypatch.setattr(litestar_cli_mod, "build_server_command", lambda: ["vertebra-server"])
    monkeypatch.setattr(litestar_cli_mod, "run_supervisor", _fake_supervisor)

    cmd = build_litestar_run_command(cast("Any", _DummyPlugin(app)), _noop_lifespan)
    group = click.Group("litestar")
    group.add_command(cmd)

    runner = CliRunner()
    result = runner.invoke(
        group,
        ["run", "--no-banner", "--port", "8123", "--host", "127.0.0.2", *cli_flags],
        obj=_raw_env_factory,
    )

    assert result.exit_code == 0, result.output
    assert observed_during_factory == [expected_during_factory]
    assert observed_during_supervisor == [expected_in_supervisor]
    assert app.debug is False
    assert app.pdb_on_exception is False
    assert os.environ.get("LITESTAR_DEBUG") is None
    assert os.environ.get("LITESTAR_PDB") is None
    assert os.environ.get("LITESTAR_PORT") == "9999"
    assert os.environ.get("LITESTAR_HOST") == "0.0.0.0"
    assert os.environ.get("LITESTAR_APP") == "initial:app"
    assert os.environ.get("VERTEBRA_APP") == "initial_vtb:app"


def test_litestar_run_restores_env_when_raw_env_factory_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Environment mutations made before ``raw_env()`` are reverted if the factory raises."""
    monkeypatch.delenv("LITESTAR_DEBUG", raising=False)
    monkeypatch.delenv("LITESTAR_PDB", raising=False)

    def _boom() -> _DummyEnv:
        assert os.environ.get("LITESTAR_DEBUG") == "1"
        assert os.environ.get("LITESTAR_PDB") == "1"
        msg = "boom"
        raise RuntimeError(msg)

    cmd = build_litestar_run_command(cast("Any", _DummyPlugin(_ReadOnlyApp())), _noop_lifespan)
    group = click.Group("litestar")
    group.add_command(cmd)

    runner = CliRunner()
    result = runner.invoke(group, ["run", "--no-banner", "--debug", "--pdb"], obj=_boom)

    assert result.exit_code != 0
    assert isinstance(result.exception, RuntimeError)
    assert os.environ.get("LITESTAR_DEBUG") is None
    assert os.environ.get("LITESTAR_PDB") is None
