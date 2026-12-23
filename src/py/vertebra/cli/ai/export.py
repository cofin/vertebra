"""CLI command for exporting Vertebra apps to external AI build targets (vtb ai export)."""

from pathlib import Path

import click

from vertebra.agent.aistudio.exporter import AIStudioRuntime, export_aistudio_app
from vertebra.agent.mcp.skills import SkillCatalog, export_skill_zips
from vertebra.cli.ai._helpers import _state_attr, find_mcp_target
from vertebra.cli.plugin_registry import (
    VertebraEnv,
    app_options,
    command_app_options_provided,
    resolve_command_env,
)
from vertebra.utils.serializers import format_json

__all__ = ("export",)


@click.command("export")
@click.argument("app_target", metavar="[APP]", required=False, default=None)
@app_options
@click.option(
    "--target",
    type=click.Choice(["aistudio", "skills"], case_sensitive=False),
    default="aistudio",
    show_default=True,
    help="Target external AI build platform",
)
@click.option(
    "--exclude-skill",
    "exclude_skills",
    multiple=True,
    default=(),
    help="Skill name to exclude when using --target skills (repeatable).",
)
@click.option(
    "--runtime",
    type=click.Choice(("python", "web"), case_sensitive=False),
    default="web",
    show_default=True,
    help="Target Google AI Studio Build runtime (python for Python 3.12+, web for Node 22 + React + Vite)",
)
@click.option(
    "--out",
    "output_path",
    type=click.Path(path_type=Path),
    required=True,
    help="Destination directory path or .zip archive path",
)
@click.option(
    "--mocks/--no-mocks",
    "include_mocks",
    default=True,
    show_default=True,
    help="Include deterministic JSON Schema-derived tool mock fixtures",
)
@click.option(
    "--force",
    is_flag=True,
    default=False,
    help="Allow writing into an existing non-empty directory or overwriting an existing .zip archive",
)
@click.option(
    "--name",
    "app_name",
    default=None,
    help="Override the exported application display name",
)
@click.option(
    "--description",
    default=None,
    help="Override the exported application description",
)
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Emit export summary as JSON",
)
def export(
    ctx: click.Context,
    app_target: str | None,
    target: str,
    exclude_skills: tuple[str, ...],
    runtime: str,
    output_path: Path,
    include_mocks: bool,
    force: bool,
    app_name: str | None,
    description: str | None,
    as_json: bool,
) -> None:
    """Export a Vertebra application as a turnkey external workspace bundle."""
    if app_target is not None and command_app_options_provided(ctx):
        msg = "Pass either positional APP or '--app'/'--app-dir', not both."
        raise click.UsageError(msg)

    normalized_target = target.strip().lower()
    if normalized_target not in {"aistudio", "skills"}:
        msg = f"Unsupported export target {target!r}; expected 'aistudio' or 'skills'."
        raise click.UsageError(msg)
    if exclude_skills and normalized_target != "skills":
        msg = "--exclude-skill is only supported with --target skills."
        raise click.UsageError(msg)

    if normalized_target == "skills":
        if output_path.suffix.lower() == ".zip":
            msg = "--target skills writes one <name>.zip per skill into a directory; pass a directory path to --out."
            raise click.UsageError(msg)
        env = VertebraEnv.from_env(app_target) if app_target is not None else resolve_command_env(ctx)
        catalog = _resolve_skill_catalog(env.app)
        if catalog is None:
            msg = "No MCP SkillCatalog is configured on this application."
            raise click.ClickException(msg)
        try:
            skill_result = export_skill_zips(
                catalog,
                output_path,
                exclude_skills=exclude_skills,
                force=force,
            )
        except (FileExistsError, ValueError) as exc:
            raise click.ClickException(str(exc)) from exc
        if as_json:
            click.echo(format_json(skill_result.to_dict()))
            return
        click.echo(f"Exported {len(skill_result.skills)} skill archive(s) to {skill_result.output_dir}")
        return

    env = VertebraEnv.from_env(app_target) if app_target is not None else resolve_command_env(ctx)
    resolved_runtime = _coerce_runtime(runtime)

    try:
        result = export_aistudio_app(
            env.app,
            output_path,
            runtime=resolved_runtime,
            include_mocks=include_mocks,
            force=force,
            app_name=app_name,
            description=description,
        )
    except (FileExistsError, ValueError) as exc:
        raise click.ClickException(str(exc)) from exc

    if as_json:
        click.echo(format_json(result.to_dict()))
        return

    click.echo(
        f"Exported AI Studio ({result.runtime}) {result.format} to {result.output_path} "
        f"({len(result.files)} files, {result.tool_count} tools)"
    )


def _resolve_skill_catalog(app: object) -> SkillCatalog | None:
    if isinstance(app, SkillCatalog):
        return app
    target = find_mcp_target(app)
    if target is not None and target[0].skill_catalog is not None:
        return target[0].skill_catalog
    candidate = _state_attr(app, "skill_catalog")
    if isinstance(candidate, SkillCatalog):
        return candidate
    return None


def _coerce_runtime(raw: str) -> AIStudioRuntime:
    normalized = raw.strip().lower()
    if normalized == "python":
        return "python"
    if normalized == "web":
        return "web"
    msg = f"Unsupported AI Studio runtime {raw!r}; expected 'python' or 'web'."
    raise click.UsageError(msg)
