"""Init command for project scaffolding."""

from pathlib import Path

import click

from vertebra.cli.errors import CLIError
from vertebra.cli.theme import console

__all__ = ("init",)

_TEMPLATES: tuple[str, ...] = ("default", "web")
_DB_CHOICES: tuple[str, ...] = ("none", "sqlite", "postgres")

_GITIGNORE_CONTENT = (
    ".venv/\n"
    "__pycache__/\n"
    "*.py[cod]\n"
    ".pytest_cache/\n"
    ".mypy_cache/\n"
    ".ruff_cache/\n"
    "dist/\n"
    "node_modules/\n"
    ".vertebra/\n"
    "*.db\n"
    "*.db-shm\n"
    "*.db-wal\n"
    ".env\n"
)


def _build_dependencies(template: str, db: str) -> list[str]:
    """Build the list of Python dependencies for the requested template and database choice."""
    deps = ["vertebra-server"]
    if template == "web":
        deps.append("vertebra-bundler")
    if db == "sqlite":
        deps.extend(("vertebra-sqlite", "sqlspec"))
    elif db == "postgres":
        deps.extend(("vertebra-postgres", "sqlspec"))
    return deps


def _render_pyproject(project_name: str, template: str, db: str) -> str:
    """Render a starter ``pyproject.toml`` configured for ``uv`` and ``vtb``."""
    deps = _build_dependencies(template, db)
    deps_literal = ", ".join(f'"{dep}"' for dep in deps)
    tool_lines = [
        "[tool.uv]",
        "package = false",
        "",
        "[tool.vertebra]",
        'app = "app:app"',
    ]
    if template == "web":
        tool_lines.append('entry = "src/main.ts"')
        tool_lines.append('outdir = "dist"')
    return (
        "[project]\n"
        f'name = "{project_name}"\n'
        'version = "0.1.0"\n'
        'description = "Vertebra application"\n'
        'requires-python = ">=3.12"\n'
        f"dependencies = [{deps_literal}]\n\n"
        "[dependency-groups]\n"
        'dev = ["pytest>=8.0"]\n\n' + "\n".join(tool_lines) + "\n"
    )


def _render_app_py(project_name: str, template: str, db: str) -> str:
    """Render the starter ``app.py`` entrypoint for the requested template and database."""
    imports: list[str] = []
    if db != "none":
        imports.append("import os")
    if template == "web":
        imports.append("from pathlib import Path")
    if imports:
        imports.append("")

    if template == "web":
        imports.append("from vertebra import Response, Vertebra, get")
        imports.append("from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin")
    else:
        imports.append("from vertebra import Vertebra, get")

    if db == "sqlite":
        imports.append("from vertebra.extensions.sqlspec import SQLiteAsyncConfig, SQLSpecPlugin")
    elif db == "postgres":
        imports.append("from vertebra.extensions.sqlspec import PostgresAsyncConfig, SQLSpecPlugin")

    body_lines: list[str] = []
    if template == "web":
        body_lines.extend(
            [
                "",
                '_INDEX_HTML = Path(__file__).resolve().parent / "index.html"',
                '_DIST_DIR = Path(__file__).resolve().parent / "dist"',
                "",
                "",
                '@get("/")',
                "def index() -> Response:",
                '    """Serve the frontend HTML entry page."""',
                '    return Response(200, _INDEX_HTML.read_bytes(), headers={"content-type": "text/html; charset=utf-8"})',
            ]
        )

    body_lines.extend(
        [
            "",
            "",
            '@get("/health")',
            "def health() -> dict[str, str]:",
            '    """Health check endpoint."""',
            '    return {"status": "ok"}',
        ]
    )

    plugin_lines: list[str] = []
    if db == "sqlite":
        plugin_lines.extend(
            [
                "",
                "",
                'db_config = SQLiteAsyncConfig(path=os.environ.get("DATABASE_URL", "app.db"))',
            ]
        )
    elif db == "postgres":
        plugin_lines.extend(
            [
                "",
                "",
                "db_config = PostgresAsyncConfig(",
                '    dsn=os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/app")',
                ")",
            ]
        )

    handlers = "[index, health]" if template == "web" else "[health]"
    if template == "web" and db != "none":
        app_block = (
            "_plugins: list[SQLSpecPlugin | StaticFilesPlugin] = [SQLSpecPlugin(db_config)]\n"
            "if _DIST_DIR.is_dir():\n"
            '    _plugins.append(StaticFilesPlugin(StaticFilesConfig(path="/assets", directories=(_DIST_DIR,))))\n'
            f"app = Vertebra(route_handlers={handlers}, plugins=_plugins)"
        )
    elif template == "web":
        app_block = (
            "_plugins = (\n"
            '    [StaticFilesPlugin(StaticFilesConfig(path="/assets", directories=(_DIST_DIR,)))]\n'
            "    if _DIST_DIR.is_dir()\n"
            "    else []\n"
            ")\n"
            f"app = Vertebra(route_handlers={handlers}, plugins=_plugins)"
        )
    elif db != "none":
        app_block = f"app = Vertebra(route_handlers={handlers}, plugins=[SQLSpecPlugin(db_config)])"
    else:
        app_block = f"app = Vertebra(route_handlers={handlers})"

    sections = [
        f'"""Vertebra application entrypoint for {project_name}."""',
        "",
        "\n".join(imports),
        "\n".join(body_lines).lstrip("\n"),
    ]
    if plugin_lines:
        sections.append("\n".join(plugin_lines).lstrip("\n"))
    sections.append(app_block)
    return "\n\n".join(section for section in sections if section) + "\n"


def _render_starter_test(template: str) -> str:
    """Render a starter pytest file verifying the generated application routes."""
    lines = [
        '"""Starter tests for the generated Vertebra application."""',
        "",
        "from app import app",
        "from vertebra.testing import SyncTestClient",
        "",
        "",
        "def test_health() -> None:",
        '    """Verify GET /health returns an ok payload."""',
        "    with SyncTestClient(app) as client:",
        '        response = client.get("/health")',
        "        assert response.status_code == 200",
        '        assert response.json() == {"status": "ok"}',
    ]
    if template == "web":
        lines.extend(
            [
                "",
                "",
                "def test_index() -> None:",
                '    """Verify GET / serves the starter web page."""',
                "    with SyncTestClient(app) as client:",
                '        response = client.get("/")',
                "        assert response.status_code == 200",
                '        assert "text/html" in response.headers.get("content-type", "")',
            ]
        )
    return "\n".join(lines) + "\n"


def _write_web_assets(target_dir: Path, project_name: str) -> None:
    """Write frontend entry files so ``vtb dev`` and ``vtb build`` work immediately."""
    src_dir = target_dir / "src"
    src_dir.mkdir(parents=True, exist_ok=True)
    index_html = (
        "<!doctype html>\n"
        '<html lang="en">\n'
        "  <head>\n"
        '    <meta charset="utf-8" />\n'
        '    <meta name="viewport" content="width=device-width, initial-scale=1" />\n'
        f"    <title>{project_name}</title>\n"
        "  </head>\n"
        "  <body>\n"
        '    <main id="app"></main>\n'
        '    <script type="module" src="/assets/main.js"></script>\n'
        "  </body>\n"
        "</html>\n"
    )
    (target_dir / "index.html").write_text(index_html, encoding="utf-8")
    main_ts = (
        'const root = document.getElementById("app");\n'
        "if (root) {\n"
        f'  root.textContent = "Hello from {project_name}";\n'
        "}\n"
    )
    (src_dir / "main.ts").write_text(main_ts, encoding="utf-8")
    package_json = f'{{\n  "name": "{project_name}",\n  "private": true,\n  "type": "module"\n}}\n'
    (target_dir / "package.json").write_text(package_json, encoding="utf-8")


@click.command()
@click.argument("name")
@click.option(
    "--template",
    type=click.Choice(_TEMPLATES, case_sensitive=False),
    default="default",
    show_default=True,
    help="Project template.",
)
@click.option(
    "--db",
    type=click.Choice(_DB_CHOICES, case_sensitive=False),
    default="none",
    show_default=True,
    help="Optional database backend integration.",
)
def init(name: str, template: str, db: str) -> None:
    """Initialize a new Vertebra project."""
    normalized_template = template.lower()
    normalized_db = db.lower()
    target_dir = Path(name).resolve()
    if target_dir.exists() and any(target_dir.iterdir()):
        raise CLIError(f"Directory '{name}' already exists and is not empty")

    target_dir.mkdir(parents=True, exist_ok=True)
    project_name = target_dir.name

    (target_dir / "pyproject.toml").write_text(
        _render_pyproject(project_name, normalized_template, normalized_db),
        encoding="utf-8",
    )
    (target_dir / ".gitignore").write_text(_GITIGNORE_CONTENT, encoding="utf-8")
    (target_dir / "app.py").write_text(
        _render_app_py(project_name, normalized_template, normalized_db),
        encoding="utf-8",
    )

    tests_dir = target_dir / "tests"
    tests_dir.mkdir(parents=True, exist_ok=True)
    (tests_dir / "test_app.py").write_text(_render_starter_test(normalized_template), encoding="utf-8")

    if normalized_template == "web":
        _write_web_assets(target_dir, project_name)

    console.success(
        f"Project '{project_name}' initialized with template '{normalized_template}' and db '{normalized_db}'"
    )
