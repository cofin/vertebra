"""Tests for JsConfig and BuildConfig JS section parsing."""

from pathlib import Path

import pytest

from vertebra.build import BuildConfig, JsConfig


def test_js_config_defaults_dependencies_default_empty() -> None:
    cfg = JsConfig()
    assert cfg.dependencies == ()


def test_js_config_defaults_dev_dependencies_default_empty() -> None:
    cfg = JsConfig()
    assert cfg.dev_dependencies == ()


def test_build_config_defaults_bundler_default_native() -> None:
    cfg = BuildConfig()
    assert cfg.bundler == "native"


def test_build_config_defaults_dev_port_default_none() -> None:
    cfg = BuildConfig()
    assert cfg.dev_port is None


def test_build_config_defaults_js_default_empty() -> None:
    cfg = BuildConfig()
    assert cfg.js.dependencies == ()
    assert cfg.js.dev_dependencies == ()


def test_build_config_load_loads_js_section(tmp_path: Path) -> None:
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        """\
[tool.vertebra]
bundler = "vite"

[tool.vertebra.js]
dependencies = ["react@^19", "@tanstack/router@^1"]
dev-dependencies = ["typescript@^5"]
"""
    )
    cfg = BuildConfig.load(pyproject)
    assert cfg.bundler == "vite"
    assert cfg.js.dependencies == ("react@^19", "@tanstack/router@^1")
    assert cfg.js.dev_dependencies == ("typescript@^5",)


def test_build_config_load_no_js_section(tmp_path: Path) -> None:
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        """\
[tool.vertebra]
bundler = "native"
"""
    )
    cfg = BuildConfig.load(pyproject)
    assert cfg.js.dependencies == ()
    assert cfg.js.dev_dependencies == ()


def test_build_config_load_no_vertebra_section(tmp_path: Path) -> None:
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        """\
[project]
name = "myapp"
"""
    )
    cfg = BuildConfig.load(pyproject)
    assert cfg.bundler == "native"
    assert cfg.js.dependencies == ()


def test_build_config_load_missing_file(tmp_path: Path) -> None:
    cfg = BuildConfig.load(tmp_path / "nonexistent.toml")
    assert cfg.bundler == "native"
    assert cfg.js.dependencies == ()


def test_build_config_load_hyphenated_keys(tmp_path: Path) -> None:
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        """\
[tool.vertebra.js]
dependencies = ["react@^19"]
dev-dependencies = ["vitest@^1", "@testing-library/react@^14"]
"""
    )
    cfg = BuildConfig.load(pyproject)
    assert cfg.js.dev_dependencies == ("vitest@^1", "@testing-library/react@^14")


def test_build_config_load_dev_port_parsed(tmp_path: Path) -> None:
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        """\
[tool.vertebra]
dev-port = 3000
"""
    )
    cfg = BuildConfig.load(pyproject)
    assert cfg.dev_port == 3000


def test_build_config_load_codegen_targets_variants(tmp_path: Path) -> None:
    """Verify codegen_targets defaults, normalization, empty list preservation, and validation."""
    pyproject = tmp_path / "pyproject.toml"
    assert BuildConfig().codegen_targets == ("zod",)

    pyproject.write_text('[tool.vertebra]\ncodegen-targets = ["Valibot", "zod", "valibot", "openapi"]\n')
    assert BuildConfig.load(pyproject).codegen_targets == ("valibot", "zod", "openapi")

    pyproject.write_text('[tool.vertebra]\ncodegen_targets = "valibot"\n')
    assert BuildConfig.load(pyproject).codegen_targets == ("valibot",)

    pyproject.write_text("[tool.vertebra]\ncodegen-targets = []\n")
    assert BuildConfig.load(pyproject).codegen_targets == ()

    pyproject.write_text('[tool.vertebra]\ncodegen_targets = ["yup"]\n')
    with pytest.raises(ValueError, match="Unknown codegen target"):
        BuildConfig.load(pyproject)

    pyproject.write_text("[tool.vertebra]\ncodegen_targets = [123]\n")
    with pytest.raises(ValueError, match="codegen_targets entries must be target names"):
        BuildConfig.load(pyproject)
