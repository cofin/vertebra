"""Tests for the js CLI command group."""

from __future__ import annotations

import os
import tomllib
from pathlib import Path

import pytest
from click.testing import CliRunner

from vertebra.cli import cli
from vertebra.cli.js import _parse_package_name


@pytest.fixture
def runner() -> CliRunner:
    """Return a Click CLI test runner."""
    return CliRunner()


def test_js_group_exists(runner: CliRunner) -> None:
    """Verify the JS command group is registered."""
    result = runner.invoke(cli, ["js", "--help"])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    "subcmd",
    ["add", "remove", "list", "install", "build", "generate-types", "exec"],
    ids=["add", "remove", "list", "install", "build", "generate-types", "exec"],
)
def test_js_group_has_expected_subcommands(runner: CliRunner, subcmd: str) -> None:
    """Verify the JS group has add, remove, list, install, build, generate-types, and exec."""
    result = runner.invoke(cli, ["js", "--help"])
    assert result.exit_code == 0, result.output
    assert subcmd in result.output, f"Expected subcommand {subcmd!r} in js --help"


def test_js_group_add_help(runner: CliRunner) -> None:
    """Verify ``js add --help`` displays usage."""
    result = runner.invoke(cli, ["js", "add", "--help"])
    assert result.exit_code == 0, result.output
    assert "--dev" in result.output or "-D" in result.output


def test_js_group_remove_help(runner: CliRunner) -> None:
    """Verify ``js remove --help`` displays usage."""
    result = runner.invoke(cli, ["js", "remove", "--help"])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ("react", "react"),
        ("react@18", "react"),
        ("react@18.2.0", "react"),
        ("@types/react", "@types/react"),
        ("@types/react@18", "@types/react"),
    ],
)
def test_parse_package_name(spec: str, expected: str) -> None:
    """Verify package name parsing across unscoped and scoped package specs."""
    assert _parse_package_name(spec) == expected


def test_js_add_creates_dependency(runner: CliRunner, tmp_path: Path) -> None:
    """Verify ``js add`` writes the dependency to pyproject.toml."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text("[project]\nname = 'test'\n", encoding="utf-8")

    old_cwd = os.getcwd()
    try:
        os.chdir(str(tmp_path))
        result = runner.invoke(cli, ["js", "add", "react@18"])
        assert result.exit_code == 0, result.output or ""
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
        js_deps = data.get("tool", {}).get("vtb", {}).get("js", {}).get("dependencies", [])
        assert "react@18" in js_deps
    finally:
        os.chdir(old_cwd)


def test_js_remove_removes_dependency(runner: CliRunner, tmp_path: Path) -> None:
    """Verify ``js remove`` removes the dependency from pyproject.toml."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        '[project]\nname = "test"\n\n[tool.vtb.js]\ndependencies = ["react@18"]\n',
        encoding="utf-8",
    )

    old_cwd = os.getcwd()
    try:
        os.chdir(str(tmp_path))
        result = runner.invoke(cli, ["js", "remove", "react"])
        assert result.exit_code == 0, result.output or ""
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
        js_deps = data.get("tool", {}).get("vtb", {}).get("js", {}).get("dependencies", [])
        assert "react@18" not in js_deps
    finally:
        os.chdir(old_cwd)


def test_js_install_syncs_wheel_client_without_npm_deps(runner: CliRunner, tmp_path: Path) -> None:
    """Verify ``vtb js install`` writes .vertebra/import_map.json and .vertebra/client without NPM."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text('[project]\nname = "zero-npm-app"\n', encoding="utf-8")

    old_cwd = os.getcwd()
    try:
        os.chdir(str(tmp_path))
        result = runner.invoke(cli, ["js", "install"])
        assert result.exit_code == 0, result.output or ""
        assert (tmp_path / ".vertebra" / "import_map.json").is_file()
        assert (tmp_path / ".vertebra" / "client" / "index.js").is_file()
        assert (tmp_path / ".vertebra" / "client" / "index.d.ts").is_file()
        assert (tmp_path / ".vertebra" / "client" / "package.json").is_file()
    finally:
        os.chdir(old_cwd)


def test_js_generate_types_respects_pyproject_targets_and_cli_override(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ``vtb js generate-types`` emits Valibot and other targets from pyproject.toml or --target."""
    (tmp_path / "cli_codegen_app.py").write_text(
        (
            "import msgspec\n"
            "from vertebra.framework._app import Vertebra\n\n"
            "class Book(msgspec.Struct):\n"
            "    id: int\n"
            "    title: str\n\n"
            "app = Vertebra()\n\n"
            '@app.get("/books/{book_id}")\n'
            "def get_book(book_id: int, include_meta: bool = False) -> Book:\n"
            '    return Book(id=book_id, title="Dune")\n'
        ),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        (
            '[project]\nname = "cli-codegen"\n\n'
            "[tool.vertebra]\n"
            'app = "cli_codegen_app:app"\n'
            'codegen_targets = ["valibot"]\n'
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.chdir(tmp_path)

    default_out = tmp_path / "out-config"
    res = runner.invoke(cli, ["js", "generate-types", "--output", str(default_out)])
    assert res.exit_code == 0, res.output
    assert (default_out / "schemas.valibot.ts").is_file()
    assert not (default_out / "schemas.zod.ts").exists()
    valibot_src = (default_out / "schemas.valibot.ts").read_text(encoding="utf-8")
    assert "include_meta: v.optional(v.boolean())" in valibot_src

    override_out = tmp_path / "out-override"
    res_override = runner.invoke(
        cli,
        ["js", "generate-types", "-o", str(override_out), "--target", "zod", "-t", "valibot", "-t", "openapi"],
    )
    assert res_override.exit_code == 0, res_override.output
    assert (override_out / "schemas.zod.ts").is_file()
    assert (override_out / "schemas.valibot.ts").is_file()
    assert (override_out / "openapi.json").is_file()
    assert not (override_out / "service.proto").exists()

    res_bad = runner.invoke(cli, ["js", "generate-types", "--target", "invalid"])
    assert res_bad.exit_code != 0
