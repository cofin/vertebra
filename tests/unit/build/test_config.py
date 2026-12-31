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
        ('[[tool.vertebra.entries]]\nsrc = "src/sw.ts"\ntarget = "node"\n', "Invalid build entry target"),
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


def test_build_config_html_and_frontend_root_defaults() -> None:
    """Verify default values and absence of Python js_dir compatibility alias."""
    cfg = BuildConfig()
    assert cfg.frontend_root == "."
    assert cfg.title == "Vertebra"
    assert cfg.root_id == "app"
    assert cfg.html_template is None
    assert not hasattr(cfg, "js_dir")


@pytest.mark.parametrize(
    ("key", "raw_value", "expected"),
    [
        ("frontend_root", ".", "."),
        ("frontend_root", "./", "."),
        ("frontend_root", "./frontend/", "frontend"),
        ("frontend-root", "  ./apps/web/  ", "apps/web"),
        ("js_dir", "./frontend/", "frontend"),
        ("js-dir", "client/web/", "client/web"),
    ],
)
def test_build_config_load_frontend_root_keys_and_normalization(
    tmp_path: Path,
    key: str,
    raw_value: str,
    expected: str,
) -> None:
    """Verify frontend_root, frontend-root, js_dir, and js-dir normalize into BuildConfig.frontend_root."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(f'[tool.vertebra]\n{key} = "{raw_value}"\n', encoding="utf-8")
    cfg = BuildConfig.load(pyproject)
    assert cfg.frontend_root == expected
    assert not hasattr(cfg, "js_dir")


def test_build_config_load_frontend_root_matching_aliases_allowed(tmp_path: Path) -> None:
    """Verify identical normalized values across alias keys do not raise."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        '[tool.vertebra]\nfrontend_root = "./frontend/"\njs-dir = "frontend"\n',
        encoding="utf-8",
    )
    cfg = BuildConfig.load(pyproject)
    assert cfg.frontend_root == "frontend"


@pytest.mark.parametrize(
    ("toml_body", "match"),
    [
        ('frontend_root = "web"\nfrontend-root = "client"\n', "Conflicting values for frontend_root"),
        ('frontend_root = "web"\njs_dir = "client"\n', "Conflicting values for frontend_root"),
        ('frontend-root = "web"\njs-dir = "client"\n', "Conflicting values for frontend_root"),
        ('js_dir = "web"\njs-dir = "client"\n', "Conflicting values for frontend_root"),
        ('frontend_root = ""\n', "non-empty relative path"),
        ('frontend_root = "   "\n', "non-empty relative path"),
        ('frontend_root = "/abs/frontend"\n', "relative POSIX"),
        ('frontend_root = "front\\\\end"\n', "relative POSIX"),
        ('frontend_root = "../outside"\n', "must not escape"),
        ('js_dir = "frontend/../outside"\n', "must not escape"),
        ("frontend_root = 123\n", "must be a string"),
        ("js-dir = true\n", "must be a string"),
    ],
)
def test_build_config_rejects_invalid_or_conflicting_frontend_root(
    tmp_path: Path,
    toml_body: str,
    match: str,
) -> None:
    """Verify conflicting keys, non-strings, blanks, and path escapes fail for frontend_root."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(f"[tool.vertebra]\n{toml_body}", encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        BuildConfig.load(pyproject)


@pytest.mark.parametrize(
    ("toml_body", "expected_title", "expected_root_id", "expected_template"),
    [
        ('title = "  My App  "\n', "My App", "app", None),
        ('root_id = "root"\n', "Vertebra", "root", None),
        ('root-id = "app_root:1.2-x"\n', "Vertebra", "app_root:1.2-x", None),
        ('html_template = "./templates/index.html"\n', "Vertebra", "app", "templates/index.html"),
        ('html-template = "public/shell.html"\n', "Vertebra", "app", "public/shell.html"),
        (
            'title = "Portal"\nroot-id = "portal-root"\nhtml-template = "shell.html"\n',
            "Portal",
            "portal-root",
            "shell.html",
        ),
    ],
)
def test_build_config_load_html_shell_fields(
    tmp_path: Path,
    toml_body: str,
    expected_title: str,
    expected_root_id: str,
    expected_template: str | None,
) -> None:
    """Verify title, root_id/root-id, and html_template/html-template parsing and normalization."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(f"[tool.vertebra]\n{toml_body}", encoding="utf-8")
    cfg = BuildConfig.load(pyproject)
    assert cfg.title == expected_title
    assert cfg.root_id == expected_root_id
    assert cfg.html_template == expected_template


@pytest.mark.parametrize(
    ("toml_body", "match"),
    [
        ('title = ""\n', "title must be a non-empty string"),
        ('title = "   "\n', "title must be a non-empty string"),
        ("title = 42\n", "must be a string"),
        ('root_id = ""\n', "root_id"),
        ('root_id = "   "\n', "root_id"),
        ('root_id = "123app"\n', "root_id"),
        ('root-id = "app id"\n', "root_id"),
        ('root_id = "<script>"\n', "root_id"),
        ("root_id = 99\n", "must be a string"),
        ('root_id = "app"\nroot-id = "root"\n', "Conflicting values for root_id"),
        ('html_template = ""\n', "non-empty relative path"),
        ('html_template = "."\n', "must name a file path"),
        ('html_template = "../escape.html"\n', "must not escape"),
        ('html-template = "/abs/index.html"\n', "relative POSIX"),
        ('html_template = "a\\\\b.html"\n', "relative POSIX"),
        ("html_template = false\n", "must be a string"),
        ('html_template = "a.html"\nhtml-template = "b.html"\n', "Conflicting values for html_template"),
    ],
)
def test_build_config_rejects_invalid_html_shell_fields(
    tmp_path: Path,
    toml_body: str,
    match: str,
) -> None:
    """Verify invalid, blank, non-string, or conflicting HTML shell fields raise ValueError."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(f"[tool.vertebra]\n{toml_body}", encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        BuildConfig.load(pyproject)


def test_build_config_post_init_normalizes_and_validates() -> None:
    """Verify direct BuildConfig construction normalizes frontend_root, title, and html_template."""
    cfg = BuildConfig(
        frontend_root=" ./frontend/ ",
        title="  Dashboard  ",
        root_id="mount-root",
        html_template="./public/index.html",
    )
    assert cfg.frontend_root == "frontend"
    assert cfg.title == "Dashboard"
    assert cfg.root_id == "mount-root"
    assert cfg.html_template == "public/index.html"

    with pytest.raises(ValueError, match="root_id"):
        BuildConfig(root_id="app\n")


def test_build_config_resolve_frontend_root_and_path(tmp_path: Path) -> None:
    """Verify resolve_frontend_root and resolve_frontend_path priority, fallback, and safety."""
    default_cfg = BuildConfig()
    assert default_cfg.resolve_frontend_root(tmp_path) == tmp_path.resolve()

    fe_dir = tmp_path / "frontend"
    (fe_dir / "src").mkdir(parents=True)
    fe_entry = fe_dir / "src" / "main.ts"
    fe_entry.write_text("export {};\n", encoding="utf-8")

    (tmp_path / "src").mkdir()
    root_entry = tmp_path / "src" / "main.ts"
    root_entry.write_text("export {};\n", encoding="utf-8")

    cfg = BuildConfig(frontend_root="./frontend/")
    assert cfg.resolve_frontend_root(tmp_path) == fe_dir.resolve()
    assert cfg.resolve_frontend_path(tmp_path, "src/main.ts", field_name="entry") == fe_entry.resolve()
    assert cfg.resolve_frontend_path(tmp_path, "frontend/src/main.ts", field_name="entry") == fe_entry.resolve()
    assert (
        cfg.resolve_frontend_path(tmp_path, "src/missing.ts", field_name="entry")
        == (fe_dir / "src" / "missing.ts").resolve()
    )

    uncreated_cfg = BuildConfig(frontend_root="apps/web")
    assert uncreated_cfg.resolve_frontend_root(tmp_path) == (tmp_path / "apps" / "web").resolve()


def test_build_config_resolve_frontend_rejects_symlinks_and_non_directories(tmp_path: Path) -> None:
    """Verify resolve_frontend_root and resolve_frontend_path reject symlinks and non-directory roots."""
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_file = outside / "secret.ts"
    outside_file.write_text("export {};\n", encoding="utf-8")

    project = tmp_path / "project"
    project.mkdir()
    file_as_root = project / "not-a-dir"
    file_as_root.write_text("plain file", encoding="utf-8")

    with pytest.raises(ValueError, match="directory"):
        BuildConfig(frontend_root="not-a-dir").resolve_frontend_root(project)

    with pytest.raises(ValueError, match="directory"):
        BuildConfig(frontend_root="not-a-dir/nested").resolve_frontend_root(project)

    link_root = project / "linked-frontend"
    link_root.symlink_to(outside)
    with pytest.raises(ValueError, match="symbolic links"):
        BuildConfig(frontend_root="linked-frontend").resolve_frontend_root(project)

    fe_dir = project / "frontend"
    fe_dir.mkdir()
    linked_entry = fe_dir / "escape.ts"
    linked_entry.symlink_to(outside_file)
    cfg = BuildConfig(frontend_root="frontend")
    with pytest.raises(ValueError, match="symbolic links"):
        cfg.resolve_frontend_path(project, "escape.ts", field_name="entry")

    linked_fallback = project / "fallback-link.ts"
    linked_fallback.symlink_to(outside_file)
    with pytest.raises(ValueError, match="symbolic links"):
        cfg.resolve_frontend_path(project, "fallback-link.ts", field_name="entry")

    dangling_fallback = project / "dangling.ts"
    dangling_fallback.symlink_to(outside / "missing.ts")
    with pytest.raises(ValueError, match="symbolic links"):
        cfg.resolve_frontend_path(project, "dangling.ts", field_name="entry")


def test_build_config_load_worker_entries_and_duplicate_detection(tmp_path: Path) -> None:
    """Verify [[tool.vertebra.entries]] supports target = 'worker' and detects cross-target output duplicates."""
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

[[tool.vertebra.entries]]
src = "src/workers/compute.ts"
target = "worker"
output = "workers/compute.js"
hash = true
hmr = false

[[tool.vertebra.entries]]
src = "src/workers/sync.ts"
target = "worker"
""",
        encoding="utf-8",
    )
    cfg = BuildConfig.load(pyproject)
    assert cfg.has_frontend is True
    assert cfg.resolved_entries == (
        BuildEntryConfig(src="src/main.ts", target="browser"),
        BuildEntryConfig(src="src/sw.ts", target="service-worker", output="sw.js", hash=False, hmr=False),
        BuildEntryConfig(
            src="src/workers/compute.ts",
            target="worker",
            output="workers/compute.js",
            hash=True,
            hmr=False,
        ),
        BuildEntryConfig(src="src/workers/sync.ts", target="worker"),
    )
    assert cfg.resolved_entries[2].resolved_output == "workers/compute.js"
    assert cfg.resolved_entries[3].resolved_output == "sync.js"

    dup_pyproject = tmp_path / "dup" / "pyproject.toml"
    dup_pyproject.parent.mkdir()
    dup_pyproject.write_text(
        """\
[tool.vertebra]
[[tool.vertebra.entries]]
src = "src/sw.ts"
target = "service-worker"
output = "worker.js"

[[tool.vertebra.entries]]
src = "src/worker.ts"
target = "worker"
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate build entry output path"):
        BuildConfig.load(dup_pyproject)


@pytest.mark.parametrize("key", ["codegen_targets", "codegen-targets"])
def test_build_config_load_preserves_explicit_empty_codegen_targets(tmp_path: Path, key: str) -> None:
    """Explicit empty codegen_targets disables default targets instead of falling back to defaults."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(f"[tool.vertebra]\n{key} = []\n", encoding="utf-8")
    cfg = BuildConfig.load(pyproject)
    assert cfg.codegen_targets == ()
