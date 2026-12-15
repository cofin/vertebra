"""Unit tests for ``vtb convert litestar`` CLI command."""

from pathlib import Path

import pytest
from click.testing import CliRunner

from vertebra.cli import cli
from vertebra.utils.serializers import decode_json

_CONVERTIBLE_APP = (
    "from litestar import Litestar, get\n\n"
    '@get("/health")\n'
    "async def health() -> dict[str, str]:\n"
    '    return {"status": "ok"}\n\n'
    "app = Litestar(route_handlers=[health])\n"
)

_UNCONVERTIBLE_APP = (
    "from litestar import Litestar, get, websocket\n\n"
    '@websocket("/ws")\n'
    "async def ws_handler(socket: object) -> None:\n"
    "    return None\n\n"
    '@get("/health")\n'
    "async def health() -> dict[str, str]:\n"
    '    return {"status": "ok"}\n\n'
    "app = Litestar(route_handlers=[health])\n"
)


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


def test_convert_help_and_litestar_subcommand(runner: CliRunner) -> None:
    """Verify ``vtb convert`` and ``vtb convert litestar`` are wired into the root CLI."""
    root_help = runner.invoke(cli, ["--help"])
    assert root_help.exit_code == 0, root_help.output
    assert "convert" in root_help.output

    conv_help = runner.invoke(cli, ["convert", "--help"])
    assert conv_help.exit_code == 0, conv_help.output
    assert "litestar" in conv_help.output

    litestar_help = runner.invoke(cli, ["convert", "litestar", "--help"])
    assert litestar_help.exit_code == 0, litestar_help.output
    for flag in ("--dry-run", "--in-place", "--output", "--diff", "--json", "--exclude", "--strict"):
        assert flag in litestar_help.output


def test_convert_litestar_default_dry_run_and_diff(runner: CliRunner, tmp_path: Path) -> None:
    """Verify default mode is dry-run, preserves files, and emits unified diff with --diff."""
    app_file = tmp_path / "app.py"
    app_file.write_text(_CONVERTIBLE_APP, encoding="utf-8")

    result = runner.invoke(cli, ["convert", "litestar", "--diff", str(app_file)])
    assert result.exit_code == 0, result.output
    assert "--- " in result.output
    assert "+++ " in result.output
    assert "from vertebra import" in result.output or "Vertebra(" in result.output
    assert app_file.read_text(encoding="utf-8") == _CONVERTIBLE_APP


def test_convert_litestar_rejects_mutually_exclusive_mode_flags(runner: CliRunner, tmp_path: Path) -> None:
    """Verify combining --dry-run, --in-place, or --output exits with user error code 1."""
    app_file = tmp_path / "app.py"
    app_file.write_text(_CONVERTIBLE_APP, encoding="utf-8")

    for flags in (
        ["--dry-run", "--in-place"],
        ["--dry-run", "--output", str(tmp_path / "out")],
        ["--in-place", "--output", str(tmp_path / "out")],
    ):
        res = runner.invoke(cli, ["convert", "litestar", *flags, str(app_file)])
        assert res.exit_code == 1, res.output


def test_convert_litestar_in_place_and_output_modes(runner: CliRunner, tmp_path: Path) -> None:
    """Verify --output writes converted copies separately and --in-place rewrites files."""
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    app_file = src_dir / "app.py"
    skip_file = src_dir / "ignored.py"
    app_file.write_text(_CONVERTIBLE_APP, encoding="utf-8")
    skip_file.write_text(_CONVERTIBLE_APP, encoding="utf-8")

    out_dir = tmp_path / "out"
    res_out = runner.invoke(
        cli,
        ["convert", "litestar", "--output", str(out_dir), "--exclude", "ignored.py", "--json", str(src_dir)],
    )
    assert res_out.exit_code == 0, res_out.output
    payload = decode_json(res_out.output.encode("utf-8"))
    assert payload["mode"] == "output"
    assert payload["files_scanned"] == 1
    assert payload["files_written"] == 1
    assert (out_dir / "app.py").is_file()
    assert not (out_dir / "ignored.py").exists()
    assert "Vertebra" in (out_dir / "app.py").read_text(encoding="utf-8")
    assert app_file.read_text(encoding="utf-8") == _CONVERTIBLE_APP

    res_inplace = runner.invoke(cli, ["convert", "litestar", "-i", str(app_file)])
    assert res_inplace.exit_code == 0, res_inplace.output
    assert "Vertebra" in app_file.read_text(encoding="utf-8")


def test_convert_litestar_strict_exits_nonzero_on_unconvertible(runner: CliRunner, tmp_path: Path) -> None:
    """Verify --strict exits 1 when unconvertible diagnostics exist and 0 when clean."""
    bad_file = tmp_path / "bad.py"
    bad_file.write_text(_UNCONVERTIBLE_APP, encoding="utf-8")

    res_bad = runner.invoke(cli, ["convert", "litestar", "--strict", "--json", str(bad_file)])
    assert res_bad.exit_code == 1
    report = decode_json(res_bad.output.encode("utf-8"))
    assert report["unconvertible_count"] > 0

    good_file = tmp_path / "good.py"
    good_file.write_text(_CONVERTIBLE_APP, encoding="utf-8")
    res_good = runner.invoke(cli, ["convert", "litestar", "--strict", str(good_file)])
    assert res_good.exit_code == 0, res_good.output
