"""Generate pure-Markdown CLI reference documentation from vertebra.cli."""

import argparse
import importlib
import importlib.util
import re
import sys
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

import click

__all__ = ("DEFAULT_OUTPUT_PATH", "ensure_native_stub_module", "main", "render_cli_reference")

DEFAULT_OUTPUT_PATH = Path("docs/reference/cli.md")

_ENV_HINT_PATTERN = re.compile(r"\(env:\s*([A-Z0-9_]+)\)")
_LIFECYCLE_COMMANDS: tuple[str, ...] = (
    "run",
    "dev",
    "init",
    "build",
    "doctor",
    "info",
    "routes",
    "schema",
    "shell",
    "convert",
)
_JS_COMMANDS: tuple[str, ...] = (
    "js add",
    "js remove",
    "js list",
    "js install",
    "js generate-types",
    "js typecheck",
    "js test",
    "js exec",
)
_AI_COMMANDS: tuple[str, ...] = (
    "ai inspect",
    "ai call",
    "ai send",
    "ai bridge",
    "ai install",
    "ai export",
    "ai models list",
    "ai models pull",
    "ai models stage",
    "ai models warm",
)
_QUEUE_COMMANDS: tuple[str, ...] = (
    "queues status",
    "queues list",
    "queues inspect",
    "queues cancel",
    "queues retry",
    "queues purge",
)


def render_cli_reference(group: click.Group | None = None) -> str:
    """Render the complete docs/reference/cli.md Markdown document from the Click command tree.

    Args:
        group: Optional Click group to introspect. Defaults to ``vertebra.cli.cli``.

    Returns:
        Complete Markdown string for ``docs/reference/cli.md``.
    """
    root_group = group if group is not None else _load_default_cli_group()
    lines: list[str] = [
        "# CLI Reference",
        "",
        "```python",
        "from vertebra.cli import cli",
        "```",
        "",
        "Command-line interface (`vtb`) for running Vertebra applications, hot-reload development, frontend asset and TypeScript client generation, standalone vacpack binary builds, agent protocol inspection and bridging, and background task queue operations. See the [CLI Guide](../getting-started/cli.md) for interactive usage examples.",
        "",
        "## Global Usage",
        "",
        "```bash",
        "vtb [OPTIONS] COMMAND [ARGS]...",
        "```",
        "",
    ]
    global_help = _clean_text(root_group.help or "")
    if global_help:
        lines.extend([global_help, ""])

    global_options = [p for p in root_group.params if isinstance(p, click.Option) and p.name != "help"]
    if global_options:
        lines.extend(_render_options_table(global_options))
        lines.append("")

    cli_prefix = "vtb" if not root_group.name or root_group.name == "cli" else root_group.name
    flat_commands = _collect_leaf_commands(root_group, prefix=cli_prefix)
    command_map = dict(flat_commands)
    rendered_names: set[str] = set()

    sections: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("## Application Lifecycle & Inspection", _LIFECYCLE_COMMANDS),
        ("## JavaScript & Frontend Tooling", _JS_COMMANDS),
        ("## AI & Agent Protocols", _AI_COMMANDS),
        ("## Background Queues", _QUEUE_COMMANDS),
    )
    for heading, names in sections:
        present = [(f"vtb {short}", command_map[f"vtb {short}"]) for short in names if f"vtb {short}" in command_map]
        if not present:
            continue
        lines.extend([heading, ""])
        for full_name, cmd in present:
            rendered_names.add(full_name)
            lines.extend(_render_command_section(full_name, cmd))

    remaining = [(full_name, cmd) for full_name, cmd in flat_commands if full_name not in rendered_names]
    if remaining:
        lines.extend(["## Additional Commands", ""])
        for full_name, cmd in remaining:
            lines.extend(_render_command_section(full_name, cmd))

    return "\n".join(lines).rstrip() + "\n"


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for generating or verifying docs/reference/cli.md.

    Args:
        argv: Optional command-line arguments.

    Returns:
        Process exit code (0 on success, 1 when stale or missing under ``--check``).
    """
    parser = argparse.ArgumentParser(description="Generate or check docs/reference/cli.md.")
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_PATH,
        help="Target Markdown path (default: docs/reference/cli.md).",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify that the target file matches the generated CLI reference without writing.",
    )
    args = parser.parse_args(argv)
    output_path: Path = args.output
    expected = render_cli_reference()

    if args.check:
        if not output_path.is_file():
            sys.stderr.write(f"CLI reference file is missing: {output_path}\n")
            return 1
        actual = output_path.read_text(encoding="utf-8")
        if actual != expected:
            sys.stderr.write(
                f"CLI reference file is out of date: {output_path}. "
                "Run 'uv run python -m tools.docs.generate_cli_docs' to update.\n"
            )
            return 1
        sys.stdout.write(f"CLI reference is up to date: {output_path}\n")
        return 0

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(expected, encoding="utf-8")
    sys.stdout.write(f"Wrote CLI reference: {output_path}\n")
    return 0


def ensure_native_stub_module() -> None:
    """Install lightweight native extension placeholders in sys.modules when compiled extensions are absent.

    Checks ``spec.has_location`` in addition to ``spec is None`` because the
    PEP 561 stub directory ``vertebra/_vertebra/`` resolves as a namespace
    package when the compiled extension is not installed.
    """
    for mod_name in ("vertebra._vertebra", "vertebra.build._native"):
        if mod_name in sys.modules:
            continue
        spec = importlib.util.find_spec(mod_name)
        if spec is None or not spec.has_location:
            stub_mod = types.ModuleType(mod_name)
            object.__setattr__(stub_mod, "__getattr__", _make_stub_getattr())
            sys.modules[mod_name] = stub_mod


class _StubNativeBase:
    """Accept arbitrary constructor arguments when a stubbed native symbol is invoked."""

    def __init__(self, *_args: object, **_kwargs: object) -> None:
        pass


def _make_stub_getattr(
    fallback_none_attrs: frozenset[str] = frozenset(
        {
            "AsyncObjectStore",
            "SchemaDigestCache",
            "SyncObjectStore",
            "field_id",
            "handler_id",
            "state_id",
        }
    ),
) -> Callable[[str], Any]:
    """Return a module __getattr__ hook that defers optional native symbols to Python fallbacks."""

    def _getattr(attr_name: str) -> Any:
        if (attr_name.startswith("__") and attr_name.endswith("__")) or attr_name in fallback_none_attrs:
            raise AttributeError(attr_name)
        return type(attr_name, (_StubNativeBase,), {})

    return _getattr


def _load_default_cli_group() -> click.Group:
    """Build a fresh default CLI group while providing a lightweight native module placeholder in pure-Python environments."""
    ensure_native_stub_module()
    cli_mod = importlib.import_module("vertebra.cli")
    return cast("click.Group", cli_mod._build_cli())


def _collect_leaf_commands(group: click.Group, prefix: str) -> list[tuple[str, click.Command]]:
    """Recursively collect leaf Click commands in registration order."""
    collected: list[tuple[str, click.Command]] = []
    with click.Context(group) as ctx:
        for name in group.list_commands(ctx):
            subcommand = group.get_command(ctx, name)
            if subcommand is None:
                continue
            full_name = f"{prefix} {name}"
            if isinstance(subcommand, click.Group):
                collected.extend(_collect_leaf_commands(subcommand, prefix=full_name))
            else:
                collected.append((full_name, subcommand))
    return collected


def _render_command_section(full_name: str, command: click.Command) -> list[str]:
    """Render a single Click leaf command as a level-4 Markdown section."""
    arguments = [p for p in command.params if isinstance(p, click.Argument)]
    options = [p for p in command.params if isinstance(p, click.Option) and p.name != "help"]

    arg_synopsis = " ".join(_format_argument_synopsis(arg) for arg in arguments)
    opt_synopsis = " [OPTIONS]" if options else ""
    usage_line = f"{full_name}{opt_synopsis}" + (f" {arg_synopsis}" if arg_synopsis else "")

    summary = _clean_text(command.help or command.short_help or "")
    section: list[str] = [f"#### `{full_name}`", ""]
    if summary:
        section.extend([summary, ""])
    section.extend(["```bash", usage_line, "```", ""])
    if arguments:
        section.extend(_render_arguments_table(arguments))
        section.append("")
    if options:
        section.extend(_render_options_table(options))
        section.append("")
    return section


def _format_argument_synopsis(arg: click.Argument) -> str:
    """Render a positional Click argument token for the command usage block."""
    token = (arg.name or "arg").upper()
    suffix = "..." if arg.nargs == -1 else ""
    return f"<{token}>{suffix}" if arg.required else f"[{token}]{suffix}"


def _render_arguments_table(arguments: list[click.Argument]) -> list[str]:
    """Render a Markdown table for positional Click arguments."""
    rows: list[str] = ["| Argument | Type | Required | Default |", "| --- | --- | --- | --- |"]
    for arg in arguments:
        name = f"`{arg.name}`" if arg.name else "`arg`"
        type_name = f"`{_format_param_type(arg)}`"
        required = "Yes" if arg.required else "No"
        default = _format_default(arg.default, is_flag=False)
        rows.append(f"| {name} | {type_name} | {required} | {default} |")
    return rows


def _render_options_table(options: list[click.Option]) -> list[str]:
    """Render a Markdown table for Click options."""
    rows: list[str] = ["| Option | Type | Default | Description |", "| --- | --- | --- | --- |"]
    for opt in options:
        flags = ", ".join(f"`{flag}`" for flag in [*opt.opts, *opt.secondary_opts])
        type_name = "`flag`" if opt.is_flag else f"`{_format_param_type(opt)}`"
        default = _format_default(opt.default, is_flag=opt.is_flag, has_secondary=bool(opt.secondary_opts))
        description = _clean_single_line(opt.help or "")
        if opt.required:
            description = f"**Required.** {description}".strip()
        rows.append(f"| {flags} | {type_name} | {default} | {description} |")
    return rows


def _format_param_type(param: click.Parameter) -> str:
    """Return a clean human-readable type name for a Click parameter."""
    if isinstance(param.type, click.Choice):
        choices = " | ".join(str(c) for c in param.type.choices)
        return f"choice({choices})"
    type_name = getattr(param.type, "name", None) or type(param.type).__name__
    return str(type_name).lower()


def _format_default(default: object, *, is_flag: bool, has_secondary: bool = False) -> str:
    """Format a Click parameter default while filtering Click 8.3+ Sentinel.UNSET objects."""
    unset_default = "`False`" if is_flag and not has_secondary else "-"
    if default is None:
        return unset_default
    type_name = type(default).__name__
    repr_text = repr(default)
    if "Sentinel" in type_name or "UNSET" in repr_text:
        return unset_default
    if isinstance(default, bool):
        return f"`{default}`"
    if isinstance(default, (int, float)):
        return f"`{default}`"
    if isinstance(default, str):
        return f'`"{default}"`' if default else '`""`'
    return "-"


def _clean_text(text: str) -> str:
    """Normalize whitespace and format env var hints while preserving paragraphs."""
    stripped = _ENV_HINT_PATTERN.sub(r"(env: `\1`)", text.strip())
    paragraphs = [
        " ".join(line.strip() for line in block.splitlines() if line.strip()) for block in stripped.split("\n\n")
    ]
    return "\n\n".join(p for p in paragraphs if p)


def _clean_single_line(text: str) -> str:
    """Collapse newlines and escape pipes for Markdown table cells."""
    cleaned = _clean_text(text)
    single_line = " ".join(cleaned.split())
    return single_line.replace("|", "\\|")


if __name__ == "__main__":
    raise SystemExit(main())
