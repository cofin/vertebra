"""Tests for JsConfig and BuildConfig JS section parsing."""

from pathlib import Path

import pytest

from vertebra.build import (
    CODEGEN_SCHEMA_TARGETS,
    BuildConfig,
    BuildEntryConfig,
    JsConfig,
)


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


def test_codegen_schema_targets_includes_asyncapi_and_inertia(tmp_path: Path) -> None:
    """Verify asyncapi and inertia are accepted schema codegen targets."""
    assert "asyncapi" in CODEGEN_SCHEMA_TARGETS
    assert "inertia" in CODEGEN_SCHEMA_TARGETS
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text('[tool.vertebra]\ncodegen-targets = ["asyncapi", "inertia", "zod"]\n')
    assert BuildConfig.load(pyproject).codegen_targets == ("asyncapi", "inertia", "zod")


def test_build_config_load_multi_entry_and_service_worker(tmp_path: Path) -> None:
    """Verify [[tool.vertebra.entries]] and [[tool.vtb.entries]] parsing and resolved_entries."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        """\
[tool.vertebra]
entry = "src/main.ts"

[[tool.vertebra.entries]]
src = "src/sw.ts"
target = "service-worker"
output = "sw.js"
hash = false
hmr = false

[tool.vertebra.js]
tsconfig = "tsconfig.app.json"
tsgo-version = "7.0.0-dev.20250601.1"
"""
    )
    cfg = BuildConfig.load(pyproject)
    assert cfg.has_frontend is True
    assert cfg.js.tsconfig == "tsconfig.app.json"
    assert cfg.js.tsgo_version == "7.0.0-dev.20250601.1"
    assert cfg.resolved_entries == (
        BuildEntryConfig(src="src/main.ts", target="browser"),
        BuildEntryConfig(src="src/sw.ts", target="service-worker", output="sw.js", hash=False, hmr=False),
    )

    vtb_pyproject = tmp_path / "vtb.toml"
    vtb_dir = tmp_path / "vtb_project"
    vtb_dir.mkdir()
    vtb_pyproject = vtb_dir / "pyproject.toml"
    vtb_pyproject.write_text(
        """\
[[tool.vtb.entries]]
src = "src/app.ts"

[[tool.vtb.entries]]
src = "src/workers/push.ts"
target = "service-worker"
output = "workers/push.js"
"""
    )
    vtb_cfg = BuildConfig.load(vtb_dir)
    assert vtb_cfg.has_frontend is True
    assert len(vtb_cfg.resolved_entries) == 2
    assert vtb_cfg.resolved_entries[1].resolved_output == "workers/push.js"


@pytest.mark.parametrize(
    ("toml_body", "match"),
    [
        ('[[tool.vertebra.entries]]\nsrc = "../outside.ts"\n', "must not escape"),
        ('[[tool.vertebra.entries]]\nsrc = "/abs/main.ts"\n', "relative POSIX"),
        ('[[tool.vertebra.entries]]\nsrc = "src/sw.ts"\ntarget = "worker"\n', "Invalid build entry target"),
        ('[[tool.vertebra.entries]]\nsrc = "src/sw.ts"\noutput = "../sw.js"\n', "must not escape"),
        ('[[tool.vertebra.entries]]\nsrc = "src/sw.ts"\noutput = "/sw.js"\n', "relative POSIX"),
        (
            'entry = "src/main.ts"\n[[tool.vertebra.entries]]\nsrc = "src/other/main.ts"\n',
            "Duplicate build entry output path",
        ),
    ],
)
def test_build_config_rejects_invalid_entries(tmp_path: Path, toml_body: str, match: str) -> None:
    """Verify invalid entry paths, targets, outputs, and duplicate outputs raise ValueError."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(f"[tool.vertebra]\n{toml_body}", encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        BuildConfig.load(pyproject)
