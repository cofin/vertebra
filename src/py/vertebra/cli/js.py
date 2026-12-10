"""JS/TS dependency management and frontend tooling for Vertebra.

Provides CLI commands for managing JavaScript dependencies in
pyproject.toml ``[tool.vertebra.js]`` (with ``[tool.vtb.js]`` fallback)
and running frontend build, typecheck, test, and execution tools.
"""

import logging
import subprocess
import tomllib
from pathlib import Path
from typing import Any, cast

import click

from vertebra.build import CODEGEN_SCHEMA_TARGETS, BuildConfig, BuildOrchestrator
from vertebra.build._executor import build_exec_argv
from vertebra.build._import_map import ImportMapGenerator
from vertebra.build._npm import install_js_dependencies
from vertebra.build._test_runner import JsTestRunnerKind, JsTestSuiteOutcome, run_js_test_suite
from vertebra.build._typecheck import DEFAULT_TSGO_VERSION, TypecheckConfig, run_typecheck
from vertebra.build.tauri import TauriConfig, export_tauri_spa
from vertebra.cli.errors import CLIError
from vertebra.cli.theme import console
from vertebra.utils.serializers import encode_json

__all__ = ("js",)

logger = logging.getLogger("vertebra.cli.js")


@click.group()
def js() -> None:
    """JS/TS dependency management and frontend tooling."""


@js.command()
@click.argument("packages", nargs=-1, required=True)
@click.option("--dev", "-D", is_flag=True, help="Add as dev dependency.")
def add(packages: tuple[str, ...], dev: bool) -> None:
    """Add ESM dependencies to ``[tool.vertebra.js]`` in pyproject.toml.

    PACKAGES are package names, optionally with versions (e.g., ``react@18``).
    """
    project_dir = Path.cwd()
    _, data = _read_pyproject(project_dir)
    js_section = _get_js_section(data)

    deps_key = "dev-dependencies" if dev else "dependencies"
    existing = _get_deps_list(js_section, dev=dev)

    existing_names = {_parse_package_name(p) for p in existing}
    for pkg in packages:
        pkg_name = _parse_package_name(pkg)
        if pkg_name in existing_names:
            existing = [p for p in existing if _parse_package_name(p) != pkg_name]
        existing.append(pkg)
        existing_names.add(pkg_name)

    js_section[deps_key] = existing
    if dev:
        js_section.pop("dev_dependencies", None)
    _write_pyproject_js(project_dir, js_section, data=data)

    for pkg in packages:
        console.success(f"Added {pkg}")


@js.command()
@click.argument("packages", nargs=-1, required=True)
def remove(packages: tuple[str, ...]) -> None:
    """Remove ESM dependencies from ``[tool.vertebra.js]`` in pyproject.toml.

    PACKAGES are package names to remove.
    """
    project_dir = Path.cwd()
    _, data = _read_pyproject(project_dir)
    js_section = _get_js_section(data)

    pkg_names = {_parse_package_name(p) for p in packages}

    if "dependencies" in js_section:
        js_section["dependencies"] = [p for p in js_section["dependencies"] if _parse_package_name(p) not in pkg_names]
    dev_deps = _get_deps_list(js_section, dev=True)
    if dev_deps:
        js_section["dev-dependencies"] = [p for p in dev_deps if _parse_package_name(p) not in pkg_names]
        js_section.pop("dev_dependencies", None)

    _write_pyproject_js(project_dir, js_section, data=data)

    for pkg in packages:
        console.success(f"Removed {pkg}")


@js.command(name="list")
def list_deps() -> None:
    """List ESM dependencies from ``[tool.vertebra.js]`` in pyproject.toml."""
    project_dir = Path.cwd()
    _, data = _read_pyproject(project_dir)
    js_section = _get_js_section(data)

    deps = _get_deps_list(js_section, dev=False)
    dev_deps = _get_deps_list(js_section, dev=True)

    if deps:
        console.info("Dependencies:")
        for dep in sorted(deps):
            console.step(dep)

    if dev_deps:
        console.info("Dev Dependencies:")
        for dep in sorted(dev_deps):
            console.step(f"{dep} (dev)")

    if not deps and not dev_deps:
        console.info("No dependencies found")


@js.command()
@click.option(
    "--frozen",
    is_flag=True,
    default=False,
    help="Require an existing lockfile that satisfies all declared dependencies.",
)
@click.option(
    "--offline",
    is_flag=True,
    default=False,
    help="Resolve exclusively from lockfile and local cache without network access.",
)
@click.option(
    "--registry",
    "registry_url",
    default=None,
    help="Override the npm registry base URL.",
)
@click.option(
    "--no-dev",
    "no_dev",
    is_flag=True,
    default=False,
    help="Skip dev-dependencies during installation.",
)
@click.option(
    "--lockfile",
    "lockfile_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Explicit lockfile path override.",
)
def install(
    frozen: bool,
    offline: bool,
    registry_url: str | None,
    no_dev: bool,
    lockfile_path: Path | None,
) -> None:
    """Install JS dependencies, sync the wheel-bundled @vertebra/client SDK, and generate import map."""
    project_dir = Path.cwd()

    try:
        with console.status("Installing JS dependencies and syncing @vertebra/client…"):
            result = install_js_dependencies(
                project_dir,
                frozen=frozen,
                offline=offline,
                registry_url=registry_url,
                include_dev=not no_dev,
                lockfile_path=lockfile_path,
            )
        vertebra_dir = project_dir / ".vertebra"
        out = vertebra_dir / "import_map.json"
        client_dir = vertebra_dir / "client"
        if result is not None:
            console.success(
                f"Installed {len(result.packages)} JS packages "
                f"({result.from_cache_count} cached, {result.downloaded_count} downloaded) "
                f"in {result.duration_ms}ms"
            )
            console.step(f"Lockfile: {result.lockfile_path}")
        console.success(f"Generated import map at {out}")
        if client_dir.is_dir():
            console.success(f"Synced wheel-bundled @vertebra/client to {client_dir}")
    except Exception as exc:
        raise CLIError(f"Failed to resolve dependencies: {exc}") from exc


@js.command()
@click.option(
    "--target",
    type=click.Choice(("assets", "static", "tauri")),
    default="assets",
    help="Build assets, export a static SPA, or export a Tauri SPA.",
)
@click.option("--entry", help="Select a configured frontend entry for the static or Tauri SPA.")
@click.option("--api-base-url", help="Set the static or Tauri SPA API endpoint.")
@click.option("--asset-base-url", help="Set the static SPA asset base path (defaults to ./).")
def build(target: str, entry: str | None, api_base_url: str | None, asset_base_url: str | None) -> None:
    """Build frontend assets or export a static or Tauri SPA for production."""
    project_dir = Path.cwd()
    if target == "assets" and any(value is not None for value in (entry, api_base_url, asset_base_url)):
        raise CLIError("--entry, --api-base-url, and --asset-base-url require --target static or --target tauri")
    if target == "tauri" and asset_base_url is not None:
        raise CLIError("--asset-base-url cannot be overridden with --target tauri (Tauri requires './')")

    try:
        if target == "tauri":
            tauri_cfg = TauriConfig.load(project_dir) or TauriConfig()
            with console.status("Exporting Tauri SPA…"):
                plan = export_tauri_spa(
                    project_dir,
                    tauri_config=tauri_cfg,
                    entry=entry,
                    api_base_url=api_base_url,
                )
            console.success(f"Tauri SPA exported to {plan.frontend_dist}")
            return

        orchestrator = BuildOrchestrator(project_dir)
        if target == "static":
            with console.status("Exporting static SPA…"):
                out = orchestrator.build_static(entry=entry, api_base_url=api_base_url, asset_base_url=asset_base_url)
            console.success(f"Static SPA exported to {out}")
            return
        with console.status("Building frontend…"):
            built = orchestrator.build()
        if built:
            console.success("Frontend build completed successfully")
        else:
            console.info("No frontend entry point configured — nothing to build")
    except Exception as exc:
        raise CLIError(f"Build failed: {exc}") from exc


@js.command(name="generate-types")
@click.option("--output", "-o", type=click.Path(path_type=Path), default=None, help="Output directory.")
@click.option(
    "--target",
    "-t",
    "targets",
    type=click.Choice(CODEGEN_SCHEMA_TARGETS, case_sensitive=False),
    multiple=True,
    help="Schema targets to emit (repeatable; overrides [tool.vertebra] codegen_targets).",
)
def generate_types(output: Path | None, targets: tuple[str, ...]) -> None:
    """Generate TypeScript types and validation schemas from Python route handlers."""
    project_dir = Path.cwd()

    try:
        orchestrator = BuildOrchestrator(project_dir)
        with console.status("Generating TypeScript types…"):
            out = orchestrator.codegen_only(output_dir=output, targets=targets or None)
        console.success(f"Types generated in {out}")
    except Exception as exc:
        raise CLIError(f"Type generation failed: {exc}") from exc


@js.command(name="typecheck", context_settings={"ignore_unknown_options": True})
@click.option(
    "--project",
    "-p",
    "tsconfig",
    default=None,
    help="Path to tsconfig.json (defaults to [tool.vertebra.js].tsconfig or tsconfig.json).",
)
@click.option(
    "--tsgo-bin",
    "tsgo_bin",
    default=None,
    help="Explicit path to a pre-installed tsgo binary.",
)
@click.option(
    "--tsgo-version",
    "tsgo_version",
    default=None,
    help="Override the managed tsgo release version.",
)
@click.option(
    "--offline",
    is_flag=True,
    default=False,
    help="Fail loudly if the managed tsgo binary is not already cached.",
)
@click.argument("extra_args", nargs=-1, type=click.UNPROCESSED)
def typecheck(
    tsconfig: str | None,
    tsgo_bin: str | None,
    tsgo_version: str | None,
    offline: bool,
    extra_args: tuple[str, ...],
) -> None:
    """Run managed TypeScript typechecking via ``tsgo --noEmit``."""
    project_dir = Path.cwd()
    try:
        resolved_version = tsgo_version or BuildConfig.load(project_dir).js.tsgo_version or DEFAULT_TSGO_VERSION
        config = TypecheckConfig(
            tsconfig=tsconfig,
            tsgo_version=resolved_version,
            tsgo_bin=tsgo_bin,
            offline=offline,
            extra_args=extra_args,
        )
        result = run_typecheck(project_dir, config)
    except (FileNotFoundError, RuntimeError, ValueError, OSError) as exc:
        raise CLIError(f"Typecheck failed: {exc}") from exc

    if result.stdout:
        click.echo(result.stdout, nl=not result.stdout.endswith("\n"))
    if result.stderr:
        click.echo(result.stderr, err=True, nl=not result.stderr.endswith("\n"))

    if result.exit_code != 0:
        raise SystemExit(result.exit_code)
    console.success(f"Typecheck passed in {result.duration_ms:.0f}ms ({result.tsconfig})")


@js.command(name="test")
@click.argument("paths", nargs=-1, type=click.Path(path_type=Path))
@click.option(
    "--runner",
    "runner_kind",
    type=click.Choice(["auto", "native", "bun", "node"]),
    default="auto",
    show_default=True,
    help="JavaScript test runner backend.",
)
@click.option(
    "-k",
    "--filter",
    "filter_pattern",
    default=None,
    help="Filter test cases by substring or name pattern.",
)
@click.option(
    "--bail",
    is_flag=True,
    default=False,
    help="Stop execution after the first failing test.",
)
@click.option(
    "--timeout",
    "timeout_ms",
    type=int,
    default=5000,
    show_default=True,
    help="Per-test timeout in milliseconds.",
)
@click.option(
    "-v",
    "--verbose",
    is_flag=True,
    default=False,
    help="Display passing test details and runner output.",
)
def test_cmd(
    paths: tuple[Path, ...],
    runner_kind: str,
    filter_pattern: str | None,
    bail: bool,
    timeout_ms: int,
    verbose: bool,
) -> None:
    """Run JavaScript and TypeScript tests via native QuickJS, Bun, or Node."""
    project_dir = Path.cwd()
    try:
        outcome = run_js_test_suite(
            project_dir,
            paths=paths,
            runner=cast("JsTestRunnerKind", runner_kind),
            filter_pattern=filter_pattern,
            timeout_ms=timeout_ms,
            bail=bail,
        )
    except (FileNotFoundError, RuntimeError, ValueError, ImportError, OSError) as exc:
        raise CLIError(f"JS test run failed: {exc}") from exc

    if not outcome.files:
        console.info("No JavaScript or TypeScript test files found")
        return

    _render_js_test_outcome(outcome, verbose=verbose)
    if not outcome.ok:
        raise SystemExit(1)


@js.command(name="exec", context_settings={"ignore_unknown_options": True})
@click.argument("cmd", nargs=-1, required=True, type=click.UNPROCESSED)
def exec_cmd(cmd: tuple[str, ...]) -> None:
    """Execute a JavaScript tool using local ``node_modules/.bin`` or the detected package manager.

    CMD is the command and arguments to run.
    """
    project_dir = Path.cwd()
    try:
        frontend_root = BuildConfig.load(project_dir).resolve_frontend_root(project_dir)
    except ValueError as exc:
        raise CLIError(str(exc)) from exc
    if not frontend_root.is_dir():
        raise CLIError(f"Frontend root directory does not exist: {frontend_root}")

    try:
        full_cmd = build_exec_argv(cmd, project_dir=frontend_root)
    except (RuntimeError, ValueError) as exc:
        raise CLIError(
            str(exc),
            hint="Install Node.js, Bun, pnpm, yarn, or Deno.",
        ) from exc

    try:
        result = subprocess.run(full_cmd, cwd=frontend_root, check=False)
        raise SystemExit(result.returncode)
    except FileNotFoundError:
        raise CLIError(f"Command not found: {full_cmd[0]}") from None


def _parse_package_name(spec: str) -> str:
    """Extract package name from spec like ``react@18`` or ``@scope/pkg@1.0``."""
    return ImportMapGenerator.parse_spec(spec)[0]


def _read_pyproject(project_dir: Path) -> tuple[str, dict[str, Any]]:
    """Read pyproject.toml, returning ``(raw_text, parsed_data)``."""
    pyproject = project_dir / "pyproject.toml"
    if not pyproject.exists():
        return "", {}
    content = pyproject.read_text(encoding="utf-8")
    data = tomllib.loads(content)
    return content, data


def _resolve_js_header(data: dict[str, Any]) -> str:
    """Choose ``[tool.vertebra.js]`` or ``[tool.vtb.js]`` preserving any existing table namespace."""
    tool = data.get("tool")
    if isinstance(tool, dict):
        vertebra = tool.get("vertebra")
        vtb = tool.get("vtb")
        if isinstance(vertebra, dict) and "js" in vertebra:
            return "[tool.vertebra.js]"
        if isinstance(vtb, dict) and "js" in vtb:
            return "[tool.vtb.js]"
        if isinstance(vertebra, dict):
            return "[tool.vertebra.js]"
        if isinstance(vtb, dict):
            return "[tool.vtb.js]"
    return "[tool.vertebra.js]"


def _get_js_section(data: dict[str, Any]) -> dict[str, Any]:
    """Get ``[tool.vertebra.js]`` or ``[tool.vtb.js]``, defaulting to ``[tool.vertebra.js]``."""
    tool: dict[str, Any] = data.setdefault("tool", {})
    vertebra = tool.get("vertebra")
    vtb = tool.get("vtb")
    if isinstance(vertebra, dict) and isinstance(vertebra.get("js"), dict):
        return cast("dict[str, Any]", vertebra["js"])
    if isinstance(vtb, dict) and isinstance(vtb.get("js"), dict):
        return cast("dict[str, Any]", vtb["js"])
    if isinstance(vertebra, dict):
        return cast("dict[str, Any]", vertebra.setdefault("js", {}))
    if isinstance(vtb, dict):
        return cast("dict[str, Any]", vtb.setdefault("js", {}))
    vertebra_sec: dict[str, Any] = tool.setdefault("vertebra", {})
    return cast("dict[str, Any]", vertebra_sec.setdefault("js", {}))


def _get_deps_list(js_section: dict[str, Any], *, dev: bool) -> list[str]:
    """Read dependency list for production or dev dependencies from a JS config table."""
    if not dev:
        return list(js_section.get("dependencies", []))
    raw = js_section.get("dev-dependencies")
    if raw is None:
        raw = js_section.get("dev_dependencies", [])
    return list(raw)


def _bracket_depth_delta(text: str) -> int:
    """Return the net change in ``[`` / ``]`` nesting outside TOML quoted strings and comments."""
    delta = 0
    in_double = False
    in_single = False
    escaped = False
    for ch in text:
        if in_double:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
        elif in_single:
            if ch == "'":
                in_single = False
        elif ch == "#":
            break
        elif ch == '"':
            in_double = True
        elif ch == "'":
            in_single = True
        elif ch == "[":
            delta += 1
        elif ch == "]":
            delta -= 1
    return delta


def _write_pyproject_js(
    project_dir: Path,
    js_data: dict[str, Any],
    *,
    data: dict[str, Any] | None = None,
) -> None:
    """Write updated ``[tool.vertebra.js]`` or ``[tool.vtb.js]`` section back to ``pyproject.toml``."""
    pyproject = project_dir / "pyproject.toml"
    content = pyproject.read_text(encoding="utf-8") if pyproject.exists() else ""
    parsed = data if data is not None else (tomllib.loads(content) if content else {})
    header = _resolve_js_header(parsed)

    lines: list[str] = []
    preserved_extra: list[str] = []
    if content:
        in_js_section = False
        skip_bracket_depth = 0
        for line in content.splitlines():
            stripped = line.strip()
            if stripped == header:
                in_js_section = True
                skip_bracket_depth = 0
                continue
            if in_js_section and skip_bracket_depth > 0:
                skip_bracket_depth = max(0, skip_bracket_depth + _bracket_depth_delta(line))
                continue
            if in_js_section and stripped.startswith("["):
                in_js_section = False
            if in_js_section:
                key_name = stripped.split("=", 1)[0].strip() if "=" in stripped else ""
                if key_name in {"dependencies", "dev-dependencies", "dev_dependencies"}:
                    rhs = stripped.split("=", 1)[1]
                    skip_bracket_depth = max(0, _bracket_depth_delta(rhs))
                    continue
                if stripped:
                    preserved_extra.append(line)
                continue
            lines.append(line)

    while lines and not lines[-1].strip():
        lines.pop()

    if lines:
        lines.append("")
    lines.append(header)
    for key in ("dependencies", "dev-dependencies"):
        deps = js_data.get(key, [])
        if deps:
            items = ", ".join(encode_json(d) for d in deps)
            lines.append(f"{key} = [{items}]")
    lines.extend(preserved_extra)

    pyproject.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _render_js_test_outcome(outcome: JsTestSuiteOutcome, *, verbose: bool) -> None:
    """Render structured diagnostics and summary for a completed JS test suite."""
    report = outcome.report
    if report is not None:
        for file_res in report.files:
            if file_res.file_error:
                console.error(f"{file_res.file}: {file_res.file_error}")
            for case in file_res.cases:
                label = f"{case.suite} > {case.name}" if case.suite else case.name
                if not case.passed and not case.skipped:
                    console.error(f"FAIL {label} ({case.duration_ms:.1f}ms)")
                    if case.error:
                        console.step(case.error)
                elif verbose:
                    status = "SKIP" if case.skipped else "PASS"
                    console.step(f"{status} {label} ({case.duration_ms:.1f}ms)")
    else:
        if outcome.stdout and (verbose or not outcome.ok):
            click.echo(outcome.stdout, nl=not outcome.stdout.endswith("\n"))
        if outcome.stderr:
            click.echo(outcome.stderr, err=True, nl=not outcome.stderr.endswith("\n"))

    if outcome.total > 0:
        summary = (
            f"JS tests ({outcome.runner}): {outcome.passed} passed, {outcome.failed} failed, "
            f"{outcome.skipped} skipped ({outcome.total} total) in {outcome.duration_ms:.1f}ms"
        )
    else:
        summary = f"JS tests ({outcome.runner}): {len(outcome.files)} file(s) in {outcome.duration_ms:.1f}ms"

    if outcome.ok:
        console.success(summary)
    else:
        console.error(summary)
